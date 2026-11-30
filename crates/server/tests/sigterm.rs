//! SIGTERM/SIGINT graceful shutdown over the real server binary (ADR-0010 (c)
//! step 4 sigterm). Linux only: the tests send real POSIX signals.
//!
//! The gate rig stops engines with SIGTERM and requires rc 0, matching
//! valkey-9.1.2's `sigShutdownHandler`/`prepareForShutdown`. These tests are
//! the RED baseline: without the handler the process dies by signal and every
//! `status.code() == Some(0/1)` assertion fails.
#![cfg(unix)]
use std::fs::File;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::os::unix::fs::MetadataExt;
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

unsafe extern "C" {
    fn kill(pid: i32, sig: i32) -> i32;
}

const SIGINT: i32 = 2;
const SIGTERM: i32 = 15;

struct Server {
    child: Child,
    port: u16,
    dir: PathBuf,
    log: Option<PathBuf>,
}

/// A fresh per-run directory: pid and wall-clock nanoseconds make a repeated
/// pid (or a parallel run) collide neither with an earlier run's files nor its
/// leftover `dump.rdb` directory. `Drop` removes exactly this directory.
fn unique_dir(name: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!(
        "ferrokv-sigterm-{name}-{}-{nanos}",
        std::process::id()
    ))
}

impl Server {
    fn start(name: &str, extra: &[&str]) -> Self {
        Self::build(name, extra, None, false, true)
    }

    fn start_with_dump(name: &str, extra: &[&str], dump: &[u8]) -> Self {
        Self::build_prepared(name, extra, false, false, |dir| {
            std::fs::write(dir.join("dump.rdb"), dump)
        })
    }

    fn start_with_aof(name: &str, extra: &[&str], aof: &[u8]) -> Self {
        Self::build_prepared(name, extra, false, false, |dir| {
            let aof_dir = dir.join("appendonlydir");
            std::fs::create_dir_all(&aof_dir)?;
            std::fs::write(
                aof_dir.join("appendonly.aof.manifest"),
                b"file appendonly.aof.1.incr.aof seq 1 type i\n",
            )?;
            std::fs::write(aof_dir.join("appendonly.aof.1.incr.aof"), aof)
        })
    }

    fn start_with_log(name: &str, extra: &[&str]) -> Self {
        Self::build(name, extra, None, true, true)
    }

    fn build(
        name: &str,
        extra: &[&str],
        dump: Option<&[u8]>,
        capture_log: bool,
        wait_ready: bool,
    ) -> Self {
        Self::build_prepared(name, extra, capture_log, wait_ready, |dir| match dump {
            Some(dump) => std::fs::write(dir.join("dump.rdb"), dump),
            None => Ok(()),
        })
    }

    fn build_prepared(
        name: &str,
        extra: &[&str],
        capture_log: bool,
        wait_ready: bool,
        prepare: impl Fn(&Path) -> std::io::Result<()>,
    ) -> Self {
        let dir = unique_dir(name);
        for _ in 0..10 {
            std::fs::create_dir_all(&dir).unwrap();
            prepare(&dir).unwrap();
            let port = {
                let listener = TcpListener::bind("127.0.0.1:0").unwrap();
                listener.local_addr().unwrap().port()
            };
            let log_path = dir.join("server.log");
            let stderr = if capture_log {
                Stdio::from(File::create(&log_path).unwrap())
            } else {
                Stdio::null()
            };
            let child = Command::new(env!("CARGO_BIN_EXE_server"))
                .args(["--port", &port.to_string(), "--dir"])
                .arg(&dir)
                .args(["--loglevel", "warning"])
                .args(extra)
                .stdout(Stdio::null())
                .stderr(stderr)
                .spawn()
                .unwrap();
            let mut server = Self {
                child,
                port,
                dir: dir.clone(),
                log: capture_log.then_some(log_path),
            };
            if !wait_ready {
                return server;
            }
            if server.wait_ready() {
                return server;
            }
            let _ = server.child.kill();
            let _ = server.child.wait();
        }
        panic!("server did not start on an uncontested port after 10 tries");
    }

    /// Start through `ferro-server-wrapper.py`, the config-file entry point the
    /// Valkey suite uses. This exercises startup directives read from a file
    /// (the wrapper forwards only the names in its TAKEN set).
    fn start_from_config(name: &str, options: &[(&str, &str)]) -> Self {
        let dir = unique_dir(name);
        let wrapper = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../testkit/valkey-suite/ferro-server-wrapper.py");
        for _ in 0..10 {
            std::fs::create_dir_all(&dir).unwrap();
            let port = {
                let listener = TcpListener::bind("127.0.0.1:0").unwrap();
                listener.local_addr().unwrap().port()
            };
            let config = dir.join("ferro.conf");
            let mut text = format!(
                "port {port}\nbind 127.0.0.1\ndir {}\nloglevel warning\n",
                dir.display()
            );
            for (key, value) in options {
                text.push_str(&format!("{key} {value}\n"));
            }
            std::fs::write(&config, text).unwrap();
            let child = Command::new("python3")
                .arg("-I")
                .arg(&wrapper)
                .arg(&config)
                .env("FERRO_BIN", env!("CARGO_BIN_EXE_server"))
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap();
            let mut server = Self {
                child,
                port,
                dir: dir.clone(),
                log: None,
            };
            if server.wait_ready() {
                return server;
            }
            let _ = server.child.kill();
            let _ = server.child.wait();
        }
        panic!("wrapper did not start a server on an uncontested port after 10 tries");
    }

    fn wait_ready(&mut self) -> bool {
        let expected = self.dir.to_string_lossy().into_owned().into_bytes();
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            if self.child.try_wait().unwrap().is_some() {
                return false;
            }
            if let Ok(mut client) = Client::connect(self.port) {
                // The port probe races a parallel test: only accept the
                // listener whose `dir` is this test's unique directory.
                let reply = client.cmd(&[b"CONFIG", b"GET", b"dir"]);
                if reply
                    .windows(expected.len())
                    .any(|window| window == expected)
                {
                    return true;
                }
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        false
    }

    fn client(&self) -> Client {
        Client::connect(self.port).expect("connect")
    }

    fn signal(&self, sig: i32) {
        // SAFETY: `kill` takes this live child's pid and a valid signal number;
        // the process is reaped below by `wait`.
        assert_eq!(unsafe { kill(self.child.id() as i32, sig) }, 0);
    }

    fn wait_exit(&mut self, timeout: Duration) -> std::process::ExitStatus {
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                return status;
            }
            if Instant::now() >= deadline {
                let _ = self.child.kill();
                let _ = self.child.wait();
                panic!(
                    "server did not exit within {timeout:?}{}",
                    self.log
                        .as_ref()
                        .map(|_| format!("\nserver log:\n{}", self.log_text()))
                        .unwrap_or_default()
                );
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    fn dump(&self) -> PathBuf {
        self.dir.join("dump.rdb")
    }

    fn temp_files(&self) -> Vec<PathBuf> {
        std::fs::read_dir(&self.dir)
            .unwrap()
            .flatten()
            .map(|entry| entry.path())
            .filter(|path| {
                path.file_name()
                    .is_some_and(|name| name.to_string_lossy().contains(".tmp-"))
            })
            .collect()
    }

    fn set_keys(&self, count: usize) {
        let mut client = self.client();
        for i in 0..count {
            assert_eq!(
                client.cmd(&[b"SET", format!("k{i}").as_bytes(), b"v"]),
                b"+OK\r\n"
            );
        }
    }

    /// Many separate records rather than one huge value: the writer's abort
    /// check runs between queued records/chunks, so a delayed save built from
    /// these stays interruptible.
    fn set_many_values(&self, count: usize, value: &[u8]) {
        let mut client = self.client();
        for i in 0..count {
            client.send(&[b"SET", format!("big{i}").as_bytes(), value]);
        }
        for _ in 0..count {
            assert_eq!(client.read_reply(), b"+OK\r\n");
        }
    }

    fn get_value(&self, key: &str) -> Vec<u8> {
        let mut client = self.client();
        client.cmd(&[b"GET", key.as_bytes()])
    }

    fn ping(&self) -> bool {
        self.client().cmd(&[b"PING"]) == b"+PONG\r\n"
    }

    fn wait_for_temp(&self) -> bool {
        self.wait_for(|server| !server.temp_files().is_empty())
    }

    fn wait_for(&self, predicate: impl Fn(&Self) -> bool) -> bool {
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            if predicate(self) {
                return true;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        false
    }

    fn log_text(&self) -> String {
        let path = self.log.as_ref().expect("server started with log capture");
        std::fs::read_to_string(path).unwrap_or_default()
    }

    fn wait_for_log(&self, needle: &str) -> bool {
        self.wait_for(|server| server.log_text().contains(needle))
    }

    fn dump_inode(&self) -> Option<u64> {
        std::fs::metadata(self.dump()).ok().map(|meta| meta.ino())
    }

    fn alive(&mut self) -> bool {
        self.child.try_wait().unwrap().is_none()
    }
}

/// An RDB with `keys` distinct one-byte strings. The loader visits them one by
/// one, so a large count makes the synchronous startup load long enough to
/// deliver a shutdown signal while it runs.
fn giant_dump(keys: usize) -> Vec<u8> {
    let mut body = b"VALKEY080".to_vec();
    // SELECTDB 0.
    body.extend_from_slice(&[0xfe, 0x00]);
    for i in 0..keys {
        body.push(0x00); // RDB_TYPE_STRING.
        keyspace::snapshot_stream::rdb_raw_string(&mut body, format!("k{i}").as_bytes());
        keyspace::snapshot_stream::rdb_raw_string(&mut body, b"v");
    }
    body.push(0xff);
    let crc = keyspace::snapshot_stream::crc64(0, &body);
    body.extend_from_slice(&crc.to_le_bytes());
    body
}

/// An AOF increment file with `sets` SET commands. The loader replays them one
/// by one, so a large count keeps the synchronous startup load open long
/// enough to deliver a shutdown signal while it runs.
fn giant_aof(sets: usize) -> Vec<u8> {
    let command = b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n";
    let mut body = Vec::with_capacity(command.len() * sets);
    for _ in 0..sets {
        body.extend_from_slice(command);
    }
    body
}

/// Wait until the child has `path` open: at that point the startup load is
/// running (the file is closed before the listener starts). Linux only.
#[cfg(target_os = "linux")]
fn wait_for_open_dump(pid: u32, path: &Path) -> bool {
    let deadline = Instant::now() + Duration::from_secs(30);
    while Instant::now() < deadline {
        if let Ok(entries) = std::fs::read_dir(format!("/proc/{pid}/fd")) {
            for entry in entries.flatten() {
                if std::fs::read_link(entry.path()).is_ok_and(|target| target == path) {
                    return true;
                }
            }
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    false
}

/// Wait until the child has installed the SIGTERM/SIGINT handlers
/// (`/proc/<pid>/status`, `SigCgt`). The handler is installed before the startup
/// load, so after this returns a signal is guaranteed to be latched rather than
/// killing the process by default. Linux only.
#[cfg(target_os = "linux")]
fn wait_for_signal_handlers(pid: u32) -> bool {
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if let Ok(status) = std::fs::read_to_string(format!("/proc/{pid}/status"))
            && let Some(mask) = status
                .lines()
                .find_map(|line| line.strip_prefix("SigCgt:"))
                .and_then(|value| u64::from_str_radix(value.trim(), 16).ok())
        {
            let sigint = 1u64 << (SIGINT - 1);
            let sigterm = 1u64 << (SIGTERM - 1);
            if mask & sigint != 0 && mask & sigterm != 0 {
                return true;
            }
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    false
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        // Only this run's own directory (hash_rdb.rs precedent); never a glob
        // or the shared temp parent.
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

struct Client {
    stream: TcpStream,
}

impl Client {
    fn connect(port: u16) -> std::io::Result<Self> {
        let stream = TcpStream::connect(("127.0.0.1", port))?;
        stream.set_read_timeout(Some(Duration::from_secs(30)))?;
        Ok(Self { stream })
    }

    fn send(&mut self, parts: &[&[u8]]) {
        let mut request = format!("*{}\r\n", parts.len()).into_bytes();
        for part in parts {
            request.extend(format!("${}\r\n", part.len()).into_bytes());
            request.extend_from_slice(part);
            request.extend_from_slice(b"\r\n");
        }
        self.stream.write_all(&request).unwrap();
    }

    fn cmd(&mut self, parts: &[&[u8]]) -> Vec<u8> {
        self.send(parts);
        self.read_reply()
    }

    fn read_byte(&mut self) -> u8 {
        let mut byte = [0u8; 1];
        let n = self.stream.read(&mut byte).unwrap();
        assert_ne!(n, 0, "server closed the connection");
        byte[0]
    }

    fn read_line_raw(&mut self) -> Vec<u8> {
        let mut line = Vec::new();
        loop {
            let byte = self.read_byte();
            line.push(byte);
            if line.ends_with(b"\r\n") {
                line.truncate(line.len() - 2);
                return line;
            }
        }
    }

    fn read_reply(&mut self) -> Vec<u8> {
        let marker = self.read_byte();
        match marker {
            b'+' | b'-' | b':' => {
                let mut out = vec![marker];
                out.extend(self.read_line_raw());
                out.extend_from_slice(b"\r\n");
                out
            }
            b'$' => {
                let length: i64 = String::from_utf8(self.read_line_raw())
                    .unwrap()
                    .parse()
                    .unwrap();
                let mut out = vec![b'$'];
                if length < 0 {
                    out.extend_from_slice(b"-1\r\n");
                    return out;
                }
                out.extend_from_slice(length.to_string().as_bytes());
                out.extend_from_slice(b"\r\n");
                for _ in 0..length + 2 {
                    out.push(self.read_byte());
                }
                out
            }
            b'*' => {
                let count: i64 = String::from_utf8(self.read_line_raw())
                    .unwrap()
                    .parse()
                    .unwrap();
                let mut out = vec![b'*'];
                if count < 0 {
                    out.extend_from_slice(b"-1\r\n");
                    return out;
                }
                out.extend_from_slice(count.to_string().as_bytes());
                out.extend_from_slice(b"\r\n");
                for _ in 0..count {
                    out.extend(self.read_reply());
                }
                out
            }
            other => panic!("unexpected RESP marker {other:?}"),
        }
    }
}

fn config_set(server: &Server, name: &str, value: &str) -> Vec<u8> {
    let mut client = server.client();
    client.cmd(&[b"CONFIG", b"SET", name.as_bytes(), value.as_bytes()])
}

fn config_get(server: &Server, name: &str) -> Vec<u8> {
    let mut client = server.client();
    client.cmd(&[b"CONFIG", b"GET", name.as_bytes()])
}

#[test]
fn sigterm_with_empty_save_exits_zero_without_a_dump() {
    let mut server = Server::start("nosave", &["--save", ""]);
    server.set_keys(5);
    server.signal(SIGTERM);
    let status = server.wait_exit(Duration::from_secs(10));
    assert_eq!(
        status.code(),
        Some(0),
        "SIGTERM must exit 0 (got {status:?})"
    );
    assert_eq!(status.signal(), None, "SIGTERM must not kill the process");
    assert!(
        !server.dump().exists(),
        "save \"\" must not write a dump on shutdown"
    );
}

#[test]
fn sigterm_with_save_points_writes_a_dump_and_exits_zero() {
    let mut server = Server::start("save", &["--save", "1 1"]);
    server.set_keys(5);
    server.signal(SIGTERM);
    let status = server.wait_exit(Duration::from_secs(15));
    assert_eq!(
        status.code(),
        Some(0),
        "SIGTERM must exit 0 (got {status:?})"
    );
    assert!(
        server.dump().exists(),
        "configured save points must write the final dump"
    );
}

#[test]
fn sigterm_during_bgsave_aborts_cleanly_and_leaves_no_temp() {
    let mut server = Server::start_with_log("bgsave", &["--save", ""]);
    server.set_keys(20);
    // The delay is per 64 KiB chunk, so 4 MiB in many records keeps the
    // BGSAVE open for many chunks instead of the ~100 ms a handful of tiny
    // keys gave. Separate records also keep the abort between chunks prompt.
    server.set_many_values(256, &vec![b'x'; 16 * 1024]);
    {
        let mut client = server.client();
        assert_eq!(client.cmd(&[b"SAVE"]), b"+OK\r\n");
    }
    let before = server.dump_inode();
    assert_eq!(
        config_set(&server, "rdb-key-save-delay", "100000"),
        b"+OK\r\n"
    );
    {
        let mut client = server.client();
        assert_eq!(client.cmd(&[b"BGSAVE"]), b"+Background saving started\r\n");
    }
    assert!(server.wait_for_temp(), "BGSAVE did not create a temp file");

    server.signal(SIGTERM);
    let status = server.wait_exit(Duration::from_secs(15));
    assert_eq!(
        status.code(),
        Some(0),
        "SIGTERM must exit 0 (got {status:?})"
    );
    assert!(
        server
            .log_text()
            .contains("There is a child saving an .rdb. Killing it!"),
        "shutdown must log that it killed the active BGSAVE: {}",
        server.log_text()
    );
    assert!(
        server.temp_files().is_empty(),
        "the aborted writer left a temp file: {:?}",
        server.temp_files()
    );
    assert_eq!(
        server.dump_inode(),
        before,
        "the aborted BGSAVE must not replace the existing dump (same inode)"
    );
}

/// S1: `rdb-key-save-delay` is 10 s per chunk, the Valkey Tcl value. The
/// writer's sleep is sliced, so SIGTERM is noticed within one slice and the
/// writer join finishes well under 2 s; an unbounded sleep used to hold this
/// for the full 10 s.
#[test]
fn sigterm_during_bgsave_with_a_long_delay_exits_within_two_seconds() {
    let mut server = Server::start("bgsave-long-delay", &["--save", ""]);
    server.set_many_values(256, &vec![b'x'; 16 * 1024]);
    assert_eq!(
        config_set(&server, "rdb-key-save-delay", "10000000"),
        b"+OK\r\n"
    );
    {
        let mut client = server.client();
        assert_eq!(client.cmd(&[b"BGSAVE"]), b"+Background saving started\r\n");
    }
    assert!(server.wait_for_temp(), "BGSAVE did not create a temp file");

    let started = Instant::now();
    server.signal(SIGTERM);
    let status = server.wait_exit(Duration::from_secs(2));
    assert_eq!(
        status.code(),
        Some(0),
        "SIGTERM must exit 0 (got {status:?})"
    );
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "a 10 s per-chunk delay must not hold shutdown (took {:?})",
        started.elapsed()
    );
    assert!(
        server.temp_files().is_empty(),
        "the aborted writer left a temp file: {:?}",
        server.temp_files()
    );
}

#[test]
fn a_second_sigint_exits_immediately_and_cleans_up() {
    let mut server = Server::start_with_log("insist", &["--save", "1 1"]);
    // The delay is per 64 KiB chunk. 32 MiB in many 16 KiB records is many
    // hundreds of chunks, so at 100 ms per chunk this save stays open for far
    // more than 5 s: long enough to prove the save window is still open when
    // the second SIGINT lands, even when the whole suite runs concurrently.
    // Separate records (rather than one huge value) keep the writer's abort
    // check between chunks, so the insist path stays prompt.
    server.set_many_values(2048, &vec![b'x'; 16 * 1024]);
    assert_eq!(
        config_set(&server, "rdb-key-save-delay", "100000"),
        b"+OK\r\n"
    );
    server.signal(SIGINT);
    assert!(
        server.wait_for_temp(),
        "the signal-driven final save did not create a temp file"
    );
    // Start the clock after the temp file exists, so the sample is a full five
    // seconds of an open save. 2048 x 16 KiB at 100 ms per 64 KiB chunk is
    // 512 chunks, about 51 s, so the second signal below is guaranteed to
    // interrupt an active save rather than race its end.
    let started = Instant::now();
    while started.elapsed() < Duration::from_secs(5) {
        assert!(
            server.alive(),
            "server exited before the second SIGINT; the save window was not open"
        );
        assert!(
            !server.temp_files().is_empty(),
            "the save window closed before the second SIGINT"
        );
        assert!(
            !server.dump().exists(),
            "the save published the dump before the second SIGINT"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    let second = Instant::now();
    server.signal(SIGINT);
    let status = server.wait_exit(Duration::from_secs(10));
    assert_eq!(
        status.code(),
        Some(1),
        "the second SIGINT must exit 1 (got {status:?})"
    );
    assert!(
        second.elapsed() < Duration::from_secs(15),
        "the second SIGINT must not wait for the slow save (took {:?})",
        second.elapsed()
    );
    assert!(
        server.temp_files().is_empty(),
        "the insisted exit left a temp file: {:?}",
        server.temp_files()
    );
    assert!(
        !server.dump().exists(),
        "an insisted exit must not publish a partial dump"
    );
}

#[test]
fn a_save_failure_on_signal_keeps_serving_and_a_later_sigterm_exits() {
    let mut server = Server::start_with_log("savefail", &["--save", "1 1"]);
    server.set_keys(5);
    // A directory at the destination makes the final rename fail
    // (rdb.c:rdbSaveIo / durable_replace).
    std::fs::create_dir(server.dump()).unwrap();
    server.signal(SIGTERM);
    assert!(
        server.wait_for_log("Error trying to save the DB, can't exit."),
        "the failed save must log Valkey's error line: {}",
        server.log_text()
    );
    assert!(
        server.alive(),
        "a failed final save must cancel the shutdown, not exit"
    );
    assert!(
        server.ping(),
        "the server must keep serving after a failed final save"
    );
    assert_eq!(
        server.get_value("k0"),
        b"$1\r\nv\r\n",
        "the in-memory data must be kept"
    );
    assert!(server.temp_files().is_empty(), "no temp file may be left");

    // Fix the destination and retry: the next SIGTERM saves and exits 0.
    std::fs::remove_dir(server.dump()).unwrap();
    server.signal(SIGTERM);
    let status = server.wait_exit(Duration::from_secs(15));
    assert_eq!(
        status.code(),
        Some(0),
        "a later SIGTERM with the dir fixed must exit 0 (got {status:?})"
    );
    assert!(
        server.dump().is_file(),
        "the later SIGTERM must write the dump"
    );
}

/// S3: a BGSAVE is active when SIGTERM arrives, the final save then fails (the
/// destination is a directory) and the shutdown is cancelled. The server keeps
/// serving, a later BGSAVE succeeds, and INFO reports a consistent completed
/// save rather than a phantom in-progress or failed one.
#[test]
fn bgsave_at_signal_time_then_a_failed_final_save_keeps_serving_and_info_consistent() {
    let mut server = Server::start_with_log("bgsave-savefail", &["--save", "1 1"]);
    server.set_many_values(256, &vec![b'x'; 16 * 1024]);
    assert_eq!(
        config_set(&server, "rdb-key-save-delay", "100000"),
        b"+OK\r\n"
    );
    {
        let mut client = server.client();
        assert_eq!(client.cmd(&[b"BGSAVE"]), b"+Background saving started\r\n");
    }
    assert!(server.wait_for_temp(), "BGSAVE did not create a temp file");
    // The final save cannot replace this directory (the active BGSAVE's temp
    // file is unaffected).
    std::fs::create_dir(server.dump()).unwrap();

    server.signal(SIGTERM);
    assert!(
        server.wait_for_log("Error trying to save the DB, can't exit."),
        "the failed final save must cancel the shutdown: {}",
        server.log_text()
    );
    assert!(
        server.alive(),
        "a failed final save after an active BGSAVE must not exit"
    );
    assert!(
        server.ping(),
        "the server must keep serving after the cancel"
    );
    assert!(
        server.temp_files().is_empty(),
        "the aborted BGSAVE left a temp file: {:?}",
        server.temp_files()
    );

    std::fs::remove_dir(server.dump()).unwrap();
    assert_eq!(config_set(&server, "rdb-key-save-delay", "0"), b"+OK\r\n");
    {
        let mut client = server.client();
        assert_eq!(client.cmd(&[b"BGSAVE"]), b"+Background saving started\r\n");
    }
    assert!(
        server.wait_for(|server| {
            if !server.dump().is_file() {
                return false;
            }
            let mut client = server.client();
            let info =
                String::from_utf8_lossy(&client.cmd(&[b"INFO", b"persistence"])).into_owned();
            info.contains("rdb_bgsave_in_progress:0") && info.contains("rdb_last_bgsave_status:ok")
        }),
        "a later BGSAVE must finish and INFO must report ok: {}",
        server.log_text()
    );
}

#[test]
fn a_save_failure_on_signal_with_force_exits_zero() {
    let mut server = Server::start("saveforce", &["--save", "1 1"]);
    server.set_keys(5);
    std::fs::create_dir(server.dump()).unwrap();
    // valkey-9.1.2 server.c:finishShutdown logs "Exit anyway." under
    // SHUTDOWN_FORCE and still returns C_OK.
    assert_eq!(
        config_set(&server, "shutdown-on-sigterm", "force"),
        b"+OK\r\n"
    );
    server.signal(SIGTERM);
    let status = server.wait_exit(Duration::from_secs(15));
    assert_eq!(
        status.code(),
        Some(0),
        "force must exit 0 even when the save fails (got {status:?})"
    );
    assert!(server.temp_files().is_empty(), "no temp file may be left");
}

/// S4: repeated `--save` accumulates, exactly as reading the same option from
/// repeated config lines does (only the first resets the list).
#[test]
fn save_cli_accumulates_repeated_values() {
    let server = Server::start("cli-save-repeat", &["--save", "900 1", "--save", "300 10"]);
    let reply = String::from_utf8_lossy(&config_get(&server, "save")).into_owned();
    assert!(
        reply.contains("900 1 300 10"),
        "repeated --save must accumulate: {reply:?}"
    );
}

/// S4: `--save` followed by another flag, and a trailing `--save`, both mean
/// `save ""` (server.c:7594-7609); the following flag is not consumed.
#[test]
fn save_cli_following_flag_or_end_is_an_empty_save() {
    let empty = b"*2\r\n$4\r\nsave\r\n$0\r\n\r\n".to_vec();
    let server = Server::start("cli-save-flag", &["--save", "--appendonly", "yes"]);
    assert_eq!(
        config_get(&server, "save"),
        empty,
        r#"--save followed by --appendonly must reset to save """#
    );

    let server = Server::start("cli-save-end", &["--save"]);
    assert_eq!(
        config_get(&server, "save"),
        empty,
        r#"--save at the end must reset to save """#
    );
}

/// S4: with more than one value argument Valkey does not re-split each
/// argument, so `--save "900 1" "300 10"` is rejected by `strtoll`.
#[test]
fn save_cli_rejects_two_value_arguments() {
    let mut server = Server::build(
        "cli-save-reject",
        &["--save", "900 1", "300 10"],
        None,
        false,
        false,
    );
    let status = server.wait_exit(Duration::from_secs(3));
    assert!(
        !status.success(),
        "--save with two space-containing arguments must be rejected (got {status:?})"
    );
}

#[test]
fn shutdown_on_sigterm_cli_flag_is_honoured() {
    // Old spelling without the flag wrote the dump because the flag was
    // silently ignored; the NOSAVE flag must suppress it.
    let mut server = Server::start(
        "cli-term",
        &["--save", "1 1", "--shutdown-on-sigterm", "nosave", "now"],
    );
    server.set_keys(5);
    server.signal(SIGTERM);
    let status = server.wait_exit(Duration::from_secs(10));
    assert_eq!(
        status.code(),
        Some(0),
        "--shutdown-on-sigterm must exit 0 (got {status:?})"
    );
    assert!(
        !server.dump().exists(),
        "shutdown-on-sigterm nosave must suppress the final dump"
    );
}

#[test]
fn shutdown_on_sigint_cli_flag_is_honoured() {
    let mut server = Server::start(
        "cli-int",
        &["--save", "1 1", "--shutdown-on-sigint", "nosave"],
    );
    server.set_keys(5);
    server.signal(SIGINT);
    let status = server.wait_exit(Duration::from_secs(10));
    assert_eq!(
        status.code(),
        Some(0),
        "--shutdown-on-sigint must exit 0 (got {status:?})"
    );
    assert!(
        !server.dump().exists(),
        "shutdown-on-sigint nosave must suppress the final dump"
    );
}

#[test]
fn shutdown_on_sigterm_config_file_is_honoured() {
    let mut server = Server::start_from_config(
        "conf-term",
        &[("save", "1 1"), ("shutdown-on-sigterm", "nosave now")],
    );
    server.set_keys(5);
    server.signal(SIGTERM);
    let status = server.wait_exit(Duration::from_secs(10));
    assert_eq!(
        status.code(),
        Some(0),
        "config-file shutdown-on-sigterm must exit 0 (got {status:?})"
    );
    assert!(
        !server.dump().exists(),
        "config-file shutdown-on-sigterm nosave must suppress the dump"
    );
}

#[test]
fn ready_to_exit_is_logged_at_warning_level() {
    let mut server = Server::start_with_log("bye", &["--save", ""]);
    server.set_keys(1);
    server.signal(SIGTERM);
    let status = server.wait_exit(Duration::from_secs(10));
    assert_eq!(
        status.code(),
        Some(0),
        "SIGTERM must exit 0 (got {status:?})"
    );
    assert!(
        server.log_text().contains("ready to exit, bye bye..."),
        "server.c:finishShutdown logs this at LL_WARNING, so it must survive          --loglevel warning: {}",
        server.log_text()
    );
}

/// S5: `SHUTDOWN` with no arguments saves when save points are configured,
/// and honours NOSAVE.
#[test]
fn shutdown_command_saves_when_save_points_are_configured() {
    let mut server = Server::start("shutdown-cmd", &["--save", "1 1"]);
    server.set_keys(5);
    {
        let mut client = server.client();
        assert_eq!(client.cmd(&[b"SHUTDOWN"]), b"+OK\r\n");
    }
    let status = server.wait_exit(Duration::from_secs(15));
    assert_eq!(status.code(), Some(0), "SHUTDOWN must exit 0");
    assert!(
        server.dump().is_file(),
        "SHUTDOWN with save points must write the final dump"
    );

    let mut server = Server::start("shutdown-cmd-nosave", &["--save", "1 1"]);
    server.set_keys(5);
    {
        let mut client = server.client();
        assert_eq!(client.cmd(&[b"SHUTDOWN", b"NOSAVE"]), b"+OK\r\n");
    }
    let status = server.wait_exit(Duration::from_secs(15));
    assert_eq!(status.code(), Some(0), "SHUTDOWN NOSAVE must exit 0");
    assert!(
        !server.dump().exists(),
        "SHUTDOWN NOSAVE must not write a dump"
    );
}

/// S5: a failed save returns Valkey's SHUTDOWN error and keeps the server
/// serving; a later SHUTDOWN after the destination is fixed exits 0.
#[test]
fn shutdown_command_save_failure_returns_the_valkey_error_and_keeps_serving() {
    let mut server = Server::start_with_log("shutdown-cmd-fail", &["--save", "1 1"]);
    server.set_keys(5);
    std::fs::create_dir(server.dump()).unwrap();
    {
        let mut client = server.client();
        assert_eq!(
            client.cmd(&[b"SHUTDOWN"]),
            b"-ERR Errors trying to SHUTDOWN. Check logs.\r\n"
        );
    }
    assert!(server.alive(), "a failed SHUTDOWN must not exit");
    assert!(server.ping(), "the server must keep serving");
    assert_eq!(server.get_value("k0"), b"$1\r\nv\r\n");
    assert!(
        server
            .log_text()
            .contains("Error trying to save the DB, can't exit."),
        "the failed SHUTDOWN must log Valkey's error: {}",
        server.log_text()
    );

    std::fs::remove_dir(server.dump()).unwrap();
    {
        let mut client = server.client();
        assert_eq!(client.cmd(&[b"SHUTDOWN"]), b"+OK\r\n");
    }
    let status = server.wait_exit(Duration::from_secs(15));
    assert_eq!(status.code(), Some(0), "the retried SHUTDOWN must exit 0");
    assert!(server.dump().is_file(), "the retried SHUTDOWN must save");
}

#[cfg(target_os = "linux")]
#[test]
fn sigterm_during_startup_load_takes_the_nosave_path() {
    // A large dump makes the synchronous startup load long enough to signal
    // while it is running; 2M keys take well over the 2 s bound when loaded to
    // completion, so a prompt exit proves the load stopped early. With save
    // points configured, the only way this SIGTERM exits 0 without replacing
    // dump.rdb is the loading NOSAVE path (server.c:prepareForShutdown).
    let dump = giant_dump(2_000_000);
    let mut server = Server::start_with_dump("loadsig", &["--save", "1 1"], &dump);
    let pid = server.child.id();
    assert!(
        wait_for_signal_handlers(pid),
        "the server did not install the SIGTERM/SIGINT handlers"
    );
    assert!(
        wait_for_open_dump(pid, &server.dump()),
        "the startup load never opened the dump"
    );
    let before = server.dump_inode();
    server.signal(SIGTERM);
    let status = server.wait_exit(Duration::from_secs(2));
    assert_eq!(
        status.code(),
        Some(0),
        "SIGTERM during loading must exit 0 (got {status:?})"
    );
    assert_eq!(status.signal(), None, "SIGTERM must not kill the process");
    assert_eq!(
        server.dump_inode(),
        before,
        "a signal during loading must take NOSAVE, not rewrite the dump"
    );
    assert!(
        server.temp_files().is_empty(),
        "the loading NOSAVE path must not create a temp file"
    );
}

/// Submit SIGINT while a slow final save is still running; the destination is
/// a directory, so a save that ran to completion would fail on the rename. The
/// insist aborts the writer before that rename (the same path as the plain
/// insist test), exits 1 and leaves the destination untouched. This is the
/// end-to-end counterpart of the platform test that a cancel keeps the
/// second-SIGINT flag.
#[test]
fn a_second_sigint_during_a_slow_final_save_exits_one_without_waiting() {
    let mut server = Server::start_with_log("savefail-insist", &["--save", "1 1"]);
    server.set_many_values(2048, &vec![b'x'; 16 * 1024]);
    assert_eq!(
        config_set(&server, "rdb-key-save-delay", "100000"),
        b"+OK\r\n"
    );
    // A directory at the destination makes the final rename fail
    // (rdb.c:rdbSaveIo / durable_replace).
    std::fs::create_dir(server.dump()).unwrap();
    server.signal(SIGTERM);
    assert!(
        server.wait_for_temp(),
        "the signal-driven final save did not create a temp file"
    );
    server.signal(SIGINT);
    let status = server.wait_exit(Duration::from_secs(15));
    assert_eq!(
        status.code(),
        Some(1),
        "SIGINT during the failed save must exit 1 (got {status:?})"
    );
    assert!(
        server.temp_files().is_empty(),
        "the insisted exit left a temp file: {:?}",
        server.temp_files()
    );
    assert!(
        server.dump().is_dir(),
        "the failed save must not replace the destination"
    );
}

/// A SIGTERM during an AOF startup load takes the NOSAVE path: the signal is
/// latched by the AOF loader, so no final RDB dump is written even though
/// save points are configured.
#[cfg(target_os = "linux")]
#[test]
fn sigterm_during_aof_startup_load_takes_the_nosave_path() {
    // 2M complete SET commands (~60 MiB) keep the replay open long enough for
    // the /proc open-file probe to see it and deliver SIGTERM; loading them all
    // takes well over 2 s, so a prompt exit proves the replay stopped early.
    let aof = giant_aof(2_000_000);
    let mut server =
        Server::start_with_aof("aofload", &["--appendonly", "yes", "--save", "1 1"], &aof);
    let pid = server.child.id();
    assert!(
        wait_for_signal_handlers(pid),
        "the server did not install the SIGTERM/SIGINT handlers"
    );
    let incr = server
        .dir
        .join("appendonlydir")
        .join("appendonly.aof.1.incr.aof");
    assert!(
        wait_for_open_dump(pid, &incr),
        "the startup load never opened the AOF increment file"
    );
    server.signal(SIGTERM);
    let status = server.wait_exit(Duration::from_secs(2));
    assert_eq!(
        status.code(),
        Some(0),
        "SIGTERM during the AOF load must exit 0 (got {status:?})"
    );
    assert_eq!(status.signal(), None, "SIGTERM must not kill the process");
    assert!(
        !server.dump().exists(),
        "a signal during AOF loading must take NOSAVE, not write a dump"
    );
    assert!(
        server.temp_files().is_empty(),
        "the AOF loading NOSAVE path must not create a temp file"
    );
}

/// S2: a second SIGINT while the startup load is still running is the insist
/// case and exits 1 promptly, rather than finishing the load first.
#[cfg(target_os = "linux")]
#[test]
fn a_second_sigint_during_startup_load_exits_one() {
    // Two same-type signals can coalesce if the target does not run between
    // them, so retry a few times; each failed attempt exits promptly on the
    // first signal.
    for attempt in 0..10 {
        let dump = giant_dump(2_000_000);
        let mut server =
            Server::start_with_dump(&format!("loadinsist{attempt}"), &["--save", "1 1"], &dump);
        let pid = server.child.id();
        assert!(
            wait_for_signal_handlers(pid),
            "the server did not install the SIGTERM/SIGINT handlers"
        );
        assert!(
            wait_for_open_dump(pid, &server.dump()),
            "the startup load never opened the dump"
        );
        // SAFETY: `kill` takes this live child's pid and valid signal numbers;
        // the child is reaped by `wait_exit` or `Drop`. The second call may
        // race a fast exit, so its result is intentionally ignored.
        unsafe {
            kill(pid as i32, SIGINT);
            kill(pid as i32, SIGINT);
        }
        let status = server.wait_exit(Duration::from_secs(5));
        if status.code() == Some(1) {
            assert_eq!(status.signal(), None);
            return;
        }
        assert_eq!(
            status.code(),
            Some(0),
            "an attempt must exit 0 or 1 (got {status:?})"
        );
    }
    panic!("a second SIGINT during the load never took the insist path");
}
