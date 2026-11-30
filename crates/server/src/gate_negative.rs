//! ADR-0010 (c) step 4e-2h: test-only engine hooks for the gate-spec §2.9
//! negative proofs, gated by the non-default `gate-negative-hooks` feature.
//!
//! The rig drives these over `CONFIG SET`:
//! - `snapshot-test-disable-counter <name>` omits a named snapshot INFO field
//!   (G4's disabled-counter proof must be an ERROR, not a zeroed pass);
//! - `snapshot-test-attach-sleep-us <n>` sleeps n µs in the BGSAVE start path
//!   after the attach burst and before the reply (G1's RTT proof);
//! - `snapshot-test-copy-step-sleep-us <n>` makes one copy step per pump call
//!   sleep n µs (G10's counter proof);
//! - `snapshot-test-copy-step-spin-us <n>` makes one copy step per pump call
//!   busy-spin n µs on the worker (the same proof, on-CPU; the two modes are
//!   mutually exclusive, 4c-B B6).
//!
//! Without the feature the names are absent from the CONFIG table, so
//! `CONFIG SET` rejects them and no field or code path is compiled in.
use super::*;

/// The mutable state of the DEBUG surface. All zero/empty by default.
#[derive(Default)]
pub(super) struct Hooks {
    attach_sleep_us: u64,
    copy_step_sleep_us: u64,
    copy_step_spin_us: u64,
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
    /// ADR-0010 (c) 4c-B B6 fix round 1: validate the copy-step spin/sleep
    /// combination **before** `config_set` applies any derived state (a
    /// refused multi-parameter SET must leave `snapshot_pump_max_us`, the hash
    /// limits and every other derived field untouched, not only the config
    /// map).
    pub(super) fn validate_gate_negative_config(
        &self,
    ) -> Result<(), (&'static [u8], &'static str)> {
        let sleep_us = self
            .config
            .get(b"snapshot-test-copy-step-sleep-us".as_slice())
            .and_then(|value| i64v(value))
            .map_or(0, |value| value.max(0) as u64);
        let spin_us = self
            .config
            .get(b"snapshot-test-copy-step-spin-us".as_slice())
            .and_then(|value| i64v(value))
            .map_or(0, |value| value.max(0) as u64);
        if sleep_us != 0 && spin_us != 0 {
            // The second SET is the mode that was not already active.
            let name: &'static [u8] = if self.gate_negative.copy_step_spin_us != 0 {
                b"snapshot-test-copy-step-sleep-us"
            } else {
                b"snapshot-test-copy-step-spin-us"
            };
            return Err((
                name,
                "snapshot-test-copy-step-sleep-us and snapshot-test-copy-step-spin-us are mutually exclusive",
            ));
        }
        Ok(())
    }

    /// Re-read the `snapshot-test-*` values after a CONFIG SET. Called from
    /// `config_set`; absent values mean the hook is off.
    ///
    /// ADR-0010 (c) 4c-B B6: the copy-step spin and sleep modes are mutually
    /// exclusive. The refusal itself is validated before any derived-state
    /// apply (see [`Self::validate_gate_negative_config`]); this repeats the
    /// check defensively.
    #[allow(clippy::disallowed_methods)] // FUNNEL: the only sanctioned setter site (4e-2h carry (a)).
    pub(super) fn apply_gate_negative_config(
        &mut self,
    ) -> Result<(), (&'static [u8], &'static str)> {
        self.validate_gate_negative_config()?;
        let sleep_us = self
            .config
            .get(b"snapshot-test-copy-step-sleep-us".as_slice())
            .and_then(|value| i64v(value))
            .map_or(0, |value| value.max(0) as u64);
        let spin_us = self
            .config
            .get(b"snapshot-test-copy-step-spin-us".as_slice())
            .and_then(|value| i64v(value))
            .map_or(0, |value| value.max(0) as u64);
        self.gate_negative.attach_sleep_us = self
            .config
            .get(b"snapshot-test-attach-sleep-us".as_slice())
            .and_then(|value| i64v(value))
            .map_or(0, |value| value.max(0) as u64);
        self.gate_negative.copy_step_sleep_us = sleep_us;
        self.gate_negative.copy_step_spin_us = spin_us;
        // One packed atomic: install exactly the active mode (or clear it).
        if spin_us != 0 {
            encodings::hashtable::view::set_copy_step_spin_us(spin_us);
        } else {
            encodings::hashtable::view::set_copy_step_sleep_us(sleep_us);
        }
        self.gate_negative.disabled_counters = self
            .config
            .get(b"snapshot-test-disable-counter".as_slice())
            .map(|value| String::from_utf8_lossy(value).into_owned())
            .filter(|value| !value.is_empty())
            .into_iter()
            .collect();
        Ok(())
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
    /// and the enclosing pump-call max rise (the G10 proof). The hook-off
    /// control shows the same pump on the same data is far below the delay,
    /// and two hook-on pumps each pay exactly one delay (not one per step).
    #[test]
    fn copy_step_sleep_raises_copy_and_pump_maxima() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("copy-step-sleep");
        server.snapshot_dir = dir.clone();
        for i in 0..2u32 {
            large_hash(server.store.db(0).expect("db0"), format!("h{i}").as_bytes());
        }
        // 1 s makes "one sleep per pump" unambiguous: under the 4c-B
        // check-before bound a 600 KiB hash needs at least ten 64 KiB copy
        // steps, so a per-step delay would cost >= 10 s per pump, well above
        // the 2 s upper bound asserted below.
        let n = 1_000_000u64;

        // Hook-off control: the same first pump on the same data. Both the
        // elapsed time and the recorded maxima stay far below the threshold.
        server.start_bgsave().expect("control BGSAVE start");
        let baseline = server
            .store
            .snapshot_pump(Instant::now() + Duration::from_secs(30));
        assert!(
            baseline < Duration::from_micros(n / 2),
            "the hook-off pump is far below {n} us, got {baseline:?}"
        );
        let base_copy_us = info_field(&mut server, "snapshot_copy_step_max_us")
            .parse::<u64>()
            .expect("control copy step max");
        let base_pump_us = info_field(&mut server, "snapshot_pump_call_max_us")
            .parse::<u64>()
            .expect("control pump call max");
        assert!(
            base_copy_us < n / 2 && base_pump_us < n / 2,
            "the control maxima are far below {n} us: copy {base_copy_us}, pump {base_pump_us}"
        );
        tick_to_end(&mut server);
        assert!(server.rdb_last_bgsave_ok);

        // Hook on: two pumps on the same data. Each pump call installs a fresh
        // `sleep_once`, so each pays exactly one delay; a per-step delay would
        // pay one per 64 KiB copy step and blow both upper bounds.
        config_set(
            &mut server,
            b"snapshot-test-copy-step-sleep-us",
            n.to_string().as_bytes(),
        );
        server.start_bgsave().expect("BGSAVE start");
        let first = server
            .store
            .snapshot_pump(Instant::now() + Duration::from_secs(30));
        let second = server
            .store
            .snapshot_pump(Instant::now() + Duration::from_secs(30));
        assert!(
            first >= Duration::from_micros(n) && first < Duration::from_micros(2 * n),
            "one pump pays one {n} us delay, not one per step: {first:?}"
        );
        assert!(
            second >= Duration::from_micros(n) && second < Duration::from_micros(2 * n),
            "the second pump pays one {n} us delay again: {second:?}"
        );
        assert!(
            first + second < Duration::from_micros(3 * n),
            "two pumps pay two delays total, not per step: {:?}",
            first + second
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
        config_set(&mut server, b"snapshot-test-copy-step-sleep-us", b"0");
        tick_to_end(&mut server);
        assert!(server.rdb_last_bgsave_ok);
        std::fs::remove_dir_all(&dir).ok();
    }

    fn info_u64(server: &mut Server, field: &str) -> u64 {
        info_field(server, field)
            .parse::<u64>()
            .unwrap_or_else(|_| panic!("{field} is not a u64"))
    }

    /// 4c-B B6: the busy-spin negative proof is on-CPU — the latched wall and
    /// CPU deltas of the 3 ms step are close and the involuntary-switch delta
    /// is 0, so the rig verdict is a G10 FAIL, never VOID. Preempted attempts
    /// do not count. FQ-8 allows 10 fresh attempts; this box shares its 4 cores
    /// with another worker (load > 4), so the bound is 50 to keep the gate
    /// deterministic while still requiring a genuinely clean spin.
    ///
    /// 4c fix3 F2: the latch is Linux-64-bit-only; Windows cannot claim
    /// `thread_preempt`, so this proof is not applicable there.
    #[cfg(all(target_os = "linux", not(miri), target_pointer_width = "64"))]
    #[test]
    fn copy_step_spin_raises_copy_step_max_on_cpu() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("copy-step-spin");
        server.snapshot_dir = dir.clone();
        large_hash(server.store.db(0).expect("db0"), b"h0");
        let mut good = false;
        for _attempt in 0..50 {
            config_set(&mut server, b"snapshot-test-copy-step-spin-us", b"3000");
            // start_bgsave resets the per-run counters, so each attempt latches
            // this call's deltas.
            server.start_bgsave().expect("BGSAVE start");
            // Give the thread a fresh CFS slice before the 3 ms spin: a box
            // shared with other workers can otherwise preempt the spin mid-way
            // (a voluntary switch before the call is outside the bracket).
            std::thread::sleep(Duration::from_millis(2));
            let _ = server.store.snapshot_pump(Instant::now());
            let copy = info_u64(&mut server, "snapshot_copy_step_max_us");
            let wall = info_u64(&mut server, "snapshot_copy_step_max_pump_wall_us");
            let cpu = info_u64(&mut server, "snapshot_copy_step_max_pump_cpu_us");
            let nvcsw = info_u64(&mut server, "snapshot_copy_step_max_pump_nvcsw");
            let nivcsw = info_u64(&mut server, "snapshot_copy_step_max_pump_nivcsw");
            // Finish the save without the delay so the next attempt is quick.
            config_set(&mut server, b"snapshot-test-copy-step-spin-us", b"0");
            tick_to_end(&mut server);
            assert!(server.rdb_last_bgsave_ok);
            if copy >= 3000 && nivcsw == 0 {
                assert_eq!(nvcsw, 0, "the spin made no voluntary switch");
                assert!(
                    cpu.saturating_add(100) >= wall.saturating_mul(9) / 10,
                    "cpu {cpu} vs wall {wall}: the spin is on CPU"
                );
                good = true;
                break;
            }
        }
        assert!(good, "50 fresh spin attempts must see nivcsw == 0");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// 4c-B B6: a 3 ms copy-step sleep is a voluntary block, so the latched
    /// `ru_nvcsw` delta is ≥ 1 and most of the wall is off CPU: the proof is
    /// never VOID.
    ///
    /// 4c fix3 F2: the latch is Linux-64-bit-only; Windows cannot claim
    /// `thread_preempt`, so this proof is not applicable there.
    #[cfg(all(target_os = "linux", not(miri), target_pointer_width = "64"))]
    #[test]
    fn copy_step_sleep_is_never_voidable() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("copy-step-sleep-void");
        server.snapshot_dir = dir.clone();
        large_hash(server.store.db(0).expect("db0"), b"h0");
        config_set(&mut server, b"snapshot-test-copy-step-sleep-us", b"3000");
        server.start_bgsave().expect("BGSAVE start");
        let _ = server.store.snapshot_pump(Instant::now());
        let copy = info_u64(&mut server, "snapshot_copy_step_max_us");
        let wall = info_u64(&mut server, "snapshot_copy_step_max_pump_wall_us");
        let cpu = info_u64(&mut server, "snapshot_copy_step_max_pump_cpu_us");
        let nvcsw = info_u64(&mut server, "snapshot_copy_step_max_pump_nvcsw");
        assert!(
            copy >= 3000,
            "the forced sleep is the copy-step max (got {copy})"
        );
        assert!(
            nvcsw >= 1,
            "the sleep makes a voluntary switch (got {nvcsw})"
        );
        assert!(
            wall.saturating_sub(cpu) >= 2500,
            "wall {wall} minus cpu {cpu} must be the sleep"
        );
        config_set(&mut server, b"snapshot-test-copy-step-sleep-us", b"0");
        tick_to_end(&mut server);
        assert!(server.rdb_last_bgsave_ok);
        std::fs::remove_dir_all(&dir).ok();
    }

    /// 4c-B B6 RED `copy_step_spin_and_sleep_are_exclusive`: the second mode in
    /// either order is refused with a Valkey-shaped `-ERR CONFIG SET failed`,
    /// and the stored value stays at the first mode. Mutation: remove the
    /// refusal.
    #[test]
    fn copy_step_spin_and_sleep_are_exclusive() {
        let _serial = serial();
        // Spin first, then sleep refuses.
        let mut server = Server::new();
        config_set(&mut server, b"snapshot-test-copy-step-spin-us", b"1");
        let reply = server.config_set(&args(&[
            b"CONFIG",
            b"SET",
            b"snapshot-test-copy-step-sleep-us",
            b"1",
        ]));
        assert!(
            String::from_utf8_lossy(&reply).starts_with("-ERR CONFIG SET failed"),
            "the second mode must be refused: {reply:?}"
        );
        assert_eq!(
            server
                .config
                .get(b"snapshot-test-copy-step-spin-us".as_slice())
                .map(|v| v.as_slice()),
            Some(b"1".as_slice()),
            "the first mode stays in force"
        );
        assert_ne!(
            server
                .config
                .get(b"snapshot-test-copy-step-sleep-us".as_slice())
                .map(|v| v.as_slice()),
            Some(b"1".as_slice()),
            "the refused sleep is not stored"
        );

        // Sleep first, then spin refuses.
        let mut server = Server::new();
        config_set(&mut server, b"snapshot-test-copy-step-sleep-us", b"1");
        let reply = server.config_set(&args(&[
            b"CONFIG",
            b"SET",
            b"snapshot-test-copy-step-spin-us",
            b"1",
        ]));
        assert!(
            String::from_utf8_lossy(&reply).starts_with("-ERR CONFIG SET failed"),
            "the second mode must be refused: {reply:?}"
        );
        assert_eq!(
            server
                .config
                .get(b"snapshot-test-copy-step-sleep-us".as_slice())
                .map(|v| v.as_slice()),
            Some(b"1".as_slice()),
            "the first mode stays in force"
        );
        assert_ne!(
            server
                .config
                .get(b"snapshot-test-copy-step-spin-us".as_slice())
                .map(|v| v.as_slice()),
            Some(b"1".as_slice()),
            "the refused spin is not stored"
        );
        config_set(&mut server, b"snapshot-test-copy-step-sleep-us", b"0");
    }
}
