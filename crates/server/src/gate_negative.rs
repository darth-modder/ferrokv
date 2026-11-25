//! ADR-0010 (c) step 4e-2h: test-only engine hooks for the gate-spec §2.9
//! negative proofs, gated by the non-default `gate-negative-hooks` feature.
//!
//! The rig drives these over `CONFIG SET`:
//! - `snapshot-test-disable-counter <name>` omits a named snapshot INFO field
//!   (G4's disabled-counter proof must be an ERROR, not a zeroed pass);
//! - `snapshot-test-attach-sleep-us <n>` sleeps n µs in the BGSAVE start path
//!   after the attach burst and before the reply (G1's RTT proof);
//! - `snapshot-test-copy-step-sleep-us <n>` makes one copy step per pump call
//!   sleep n µs (G10's counter proof).
//!
//! Without the feature the names are absent from the CONFIG table, so
//! `CONFIG SET` rejects them and no field or code path is compiled in.
use super::*;

/// The mutable state of the DEBUG surface. All zero/empty by default.
#[derive(Default)]
pub(super) struct Hooks {
    attach_sleep_us: u64,
    copy_step_sleep_us: u64,
    disabled_counters: Vec<String>,
}

impl Hooks {
    /// Sleep in the BGSAVE start path after the attach burst. The copy-step
    /// delay is installed in encodings at CONFIG SET time.
    pub(super) fn sleep_attach_start(&self) {
        if self.attach_sleep_us != 0 {
            std::thread::sleep(Duration::from_micros(self.attach_sleep_us));
        }
    }

    /// Remove every INFO line whose key is one of the disabled counters. The
    /// field is omitted, never zeroed, so a rig that requires it reports ERROR.
    pub(super) fn filter_info(&self, info: String) -> String {
        if self.disabled_counters.is_empty() {
            return info;
        }
        let mut out = String::with_capacity(info.len());
        for line in info.split_inclusive("\r\n") {
            let key = line.split(':').next().unwrap_or("");
            if self.disabled_counters.iter().any(|name| name == key) {
                continue;
            }
            out.push_str(line);
        }
        out
    }
}

impl Server {
    /// Re-read the `snapshot-test-*` values after a CONFIG SET. Called from
    /// `config_set`; absent values mean the hook is off.
    pub(super) fn apply_gate_negative_config(&mut self) {
        self.gate_negative.attach_sleep_us = self
            .config
            .get(b"snapshot-test-attach-sleep-us".as_slice())
            .and_then(|value| i64v(value))
            .map_or(0, |value| value.max(0) as u64);
        self.gate_negative.copy_step_sleep_us = self
            .config
            .get(b"snapshot-test-copy-step-sleep-us".as_slice())
            .and_then(|value| i64v(value))
            .map_or(0, |value| value.max(0) as u64);
        encodings::hashtable::view::set_copy_step_sleep_us(self.gate_negative.copy_step_sleep_us);
        self.gate_negative.disabled_counters = self
            .config
            .get(b"snapshot-test-disable-counter".as_slice())
            .map(|value| String::from_utf8_lossy(value).into_owned())
            .filter(|value| !value.is_empty())
            .into_iter()
            .collect();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    static SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

    fn serial() -> std::sync::MutexGuard<'static, ()> {
        SERIAL.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn args(parts: &[&[u8]]) -> Vec<Vec<u8>> {
        parts.iter().map(|part| part.to_vec()).collect()
    }

    fn fresh_dir(name: &str) -> std::path::PathBuf {
        static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        let dir = std::env::temp_dir().join(format!(
            "ferrokv-gate-negative-{name}-{}-{n}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).expect("fresh temp dir");
        dir
    }

    fn config_set(server: &mut Server, name: &[u8], value: &[u8]) {
        let reply = server.config_set(&args(&[b"CONFIG", b"SET", name, value]));
        assert_eq!(
            reply,
            b"+OK\r\n".to_vec(),
            "CONFIG SET {} {:?}",
            String::from_utf8_lossy(name),
            String::from_utf8_lossy(value)
        );
    }

    fn info_field(server: &mut Server, field: &str) -> String {
        let reply = server.info(false, &args(&[b"INFO", b"persistence"]));
        let text = String::from_utf8_lossy(&reply);
        text.lines()
            .find_map(|line| line.strip_prefix(&format!("{field}:")))
            .unwrap_or_else(|| panic!("{field} missing in INFO persistence: {text}"))
            .to_string()
    }

    fn large_hash(db: &mut keyspace::Db, key: &[u8]) {
        let mut hash = db.hash_create(key);
        for i in 0..1200usize {
            hash.set(format!("f{i:04}").as_bytes(), &vec![b'x'; 512], -1, false);
        }
        drop(hash);
        assert_eq!(
            db.encoding(key),
            Some(keyspace::Encoding::Hashtable),
            "the test hash must be hashtable-encoded"
        );
    }

    fn tick_to_end(server: &mut Server) {
        let end = Instant::now() + Duration::from_secs(60);
        while server.snapshot.is_some() {
            assert!(Instant::now() < end, "BGSAVE did not finish");
            server.snapshot_tick(false);
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// Hook 1: the named counter disappears from INFO (it is not zeroed), while
    /// its neighbours stay. CONFIG GET reports the stored name.
    #[test]
    fn disabled_counter_is_omitted_from_info() {
        let _serial = serial();
        let mut server = Server::new();
        assert!(
            server
                .info(false, &args(&[b"INFO", b"persistence"]))
                .windows(b"snapshot_clone_bytes_peak:".len())
                .any(|w| w == b"snapshot_clone_bytes_peak:")
        );
        config_set(
            &mut server,
            b"snapshot-test-disable-counter",
            b"snapshot_clone_bytes_peak",
        );
        let reply = server.config_get(&args(&[
            b"CONFIG",
            b"GET",
            b"snapshot-test-disable-counter",
        ]));
        let text = String::from_utf8_lossy(&reply);
        assert!(text.contains("snapshot-test-disable-counter"), "{text}");
        let info = server.info(false, &args(&[b"INFO", b"persistence"]));
        let text = String::from_utf8_lossy(&info);
        assert!(
            !text.contains("snapshot_clone_bytes_peak:"),
            "the disabled counter must be omitted, not zeroed: {text}"
        );
        assert!(
            text.contains("snapshot_clone_pin_bytes_peak:"),
            "only the named counter is omitted: {text}"
        );
    }

    /// Hook 2: the BGSAVE start path (the client-visible RTT server-side part)
    /// rises by the configured sleep. The attach burst itself is not inflated.
    #[test]
    fn attach_sleep_raises_bgsave_start_cost() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("attach-sleep");
        server.snapshot_dir = dir.clone();
        let n = 80_000u64;
        config_set(
            &mut server,
            b"snapshot-test-attach-sleep-us",
            n.to_string().as_bytes(),
        );
        let started = Instant::now();
        server.start_bgsave().expect("BGSAVE start");
        let elapsed = started.elapsed();
        assert!(
            elapsed >= Duration::from_micros(n),
            "the start path slept {elapsed:?}, expected at least {n} us"
        );
        assert!(
            server.snapshot_last_start_us >= n,
            "snapshot_last_start_us includes the sleep: {}",
            server.snapshot_last_start_us
        );
        assert!(
            server.snapshot_last_attach_us < n,
            "the attach burst itself is not inflated: {}",
            server.snapshot_last_attach_us
        );
        tick_to_end(&mut server);
        assert!(server.rdb_last_bgsave_ok);

        // The control start on the same server, hook off, is below the sleep.
        config_set(&mut server, b"snapshot-test-attach-sleep-us", b"0");
        let started = Instant::now();
        server.start_bgsave().expect("control BGSAVE start");
        let control = started.elapsed();
        assert!(
            control < Duration::from_micros(n),
            "without the hook the start is below {n} us, got {control:?}"
        );
        tick_to_end(&mut server);
        assert!(server.rdb_last_bgsave_ok);
        std::fs::remove_dir_all(&dir).ok();
    }

    /// Hook 3: one copy step per pump call sleeps, so both the copy-step max
    /// and the enclosing pump-call max rise (the G10 proof).
    #[test]
    fn copy_step_sleep_raises_copy_and_pump_maxima() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("copy-step-sleep");
        server.snapshot_dir = dir.clone();
        for i in 0..2u32 {
            large_hash(server.store.db(0).expect("db0"), format!("h{i}").as_bytes());
        }
        let n = 5_000u64;
        config_set(
            &mut server,
            b"snapshot-test-copy-step-sleep-us",
            n.to_string().as_bytes(),
        );
        server.start_bgsave().expect("BGSAVE start");
        // One pump with the first head copy step paying the delay.
        let elapsed = server
            .store
            .snapshot_pump(Instant::now() + Duration::from_millis(20));
        assert!(
            elapsed >= Duration::from_micros(n),
            "the pump call includes the copy-step sleep: {elapsed:?}"
        );
        let copy_us = info_field(&mut server, "snapshot_copy_step_max_us")
            .parse::<u64>()
            .expect("copy step max");
        let pump_us = info_field(&mut server, "snapshot_pump_call_max_us")
            .parse::<u64>()
            .expect("pump call max");
        assert!(
            copy_us >= n,
            "snapshot_copy_step_max_us {copy_us} must include the {n} us step delay"
        );
        assert!(
            pump_us >= n,
            "snapshot_pump_call_max_us {pump_us} must include the {n} us step delay"
        );
        // The hook is one step per pump: a second pump pays it again, so the
        // max stays bounded by one delayed step, not a multiple.
        config_set(&mut server, b"snapshot-test-copy-step-sleep-us", b"0");
        tick_to_end(&mut server);
        assert!(server.rdb_last_bgsave_ok);
        std::fs::remove_dir_all(&dir).ok();
    }
}
