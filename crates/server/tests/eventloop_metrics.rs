//! ADR-0010 (c) 4b: the real network loop advances the event-loop metrics.
//! Spawns the server binary (so `network::run` is the code under test), drives
//! traffic over a real socket, and reads `INFO stats` / `INFO persistence`.
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

struct Server {
    child: Child,
    port: u16,
    dir: std::path::PathBuf,
}

impl Server {
    fn start() -> Self {
        let dir = std::path::Path::new(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("ferrokv-eventloop-{}", std::process::id()));
        for _ in 0..10 {
            std::fs::create_dir_all(&dir).unwrap();
            let port = {
                let l = TcpListener::bind("127.0.0.1:0").unwrap();
                l.local_addr().unwrap().port()
            };
            let child = Command::new(env!("CARGO_BIN_EXE_server"))
                .args(["--port", &port.to_string(), "--dir"])
                .arg(&dir)
                .args(["--enable-debug-command", "yes"])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap();
            let mut server = Self {
                child,
                port,
                dir: dir.clone(),
            };
            if server.is_ours(&dir) {
                return server;
            }
        }
        panic!("server did not start on an uncontested port after 10 tries");
    }

    fn is_ours(&mut self, dir: &std::path::Path) -> bool {
        let want = dir.to_str().unwrap();
        let start = Instant::now();
        loop {
            if self.child.try_wait().unwrap().is_some() {
                return false;
            }
            if start.elapsed() > Duration::from_secs(20) {
                return false;
            }
            let Ok(s) = TcpStream::connect(("127.0.0.1", self.port)) else {
                std::thread::sleep(Duration::from_millis(20));
                continue;
            };
            s.set_nodelay(true).unwrap();
            s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
            let mut c = Conn { s, buf: Vec::new() };
            let reply = c.call(&["CONFIG", "GET", "dir"]);
            return reply.contains(want);
        }
    }

    fn client(&self) -> Conn {
        let s = TcpStream::connect(("127.0.0.1", self.port)).unwrap();
        s.set_nodelay(true).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        Conn { s, buf: Vec::new() }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

struct Conn {
    s: TcpStream,
    buf: Vec<u8>,
}

impl Conn {
    fn call(&mut self, args: &[&str]) -> String {
        let mut out = format!("*{}\r\n", args.len());
        for arg in args {
            out.push_str(&format!("${}\r\n{}\r\n", arg.len(), arg));
        }
        self.s.write_all(out.as_bytes()).unwrap();
        self.read_reply()
    }

    fn read_line(&mut self) -> String {
        loop {
            if let Some(pos) = self.buf.windows(2).position(|w| w == b"\r\n") {
                let line = self.buf[..pos].to_vec();
                self.buf.drain(..pos + 2);
                return String::from_utf8_lossy(&line).into_owned();
            }
            let mut chunk = [0u8; 4096];
            let n = self.s.read(&mut chunk).unwrap();
            assert!(n > 0, "server closed the connection");
            self.buf.extend_from_slice(&chunk[..n]);
        }
    }

    fn fill(&mut self, n: usize) {
        while self.buf.len() < n {
            let mut chunk = [0u8; 4096];
            let got = self.s.read(&mut chunk).unwrap();
            assert!(got > 0, "server closed the connection");
            self.buf.extend_from_slice(&chunk[..got]);
        }
    }

    fn read_reply(&mut self) -> String {
        let line = self.read_line();
        if let Some(rest) = line.strip_prefix('$') {
            let len: usize = rest.parse().unwrap();
            self.fill(len + 2);
            let body = String::from_utf8_lossy(&self.buf[..len]).into_owned();
            self.buf.drain(..len + 2);
            return body;
        }
        if let Some(rest) = line.strip_prefix('*') {
            let count: usize = rest.parse().unwrap();
            let mut parts = Vec::with_capacity(count);
            for _ in 0..count {
                parts.push(self.read_reply());
            }
            return parts.join("\n");
        }
        line
    }
}

fn field(info: &str, name: &str) -> u64 {
    info.lines()
        .find_map(|line| line.strip_prefix(&format!("{name}:")))
        .unwrap_or_else(|| panic!("{name} missing in INFO:\n{info}"))
        .trim()
        .parse()
        .unwrap_or_else(|_| panic!("{name} is not a number in INFO:\n{info}"))
}

#[test]
fn real_network_loop_advances_eventloop_metrics() {
    let server = Server::start();
    let mut c = server.client();
    assert_eq!(c.call(&["PING"]), "+PONG");
    // Several event-loop iterations with real command work.
    for _ in 0..50 {
        assert_eq!(c.call(&["PING"]), "+PONG");
    }
    // A slow command makes the cumulative duration unambiguously non-zero.
    assert_eq!(c.call(&["DEBUG", "SLEEP", "0.005"]), "+OK");
    let stats = c.call(&["INFO", "stats"]);
    let cycles = field(&stats, "eventloop_cycles");
    let duration = field(&stats, "eventloop_duration_sum");
    assert!(cycles > 1, "the real loop completed iterations: {cycles}");
    assert!(
        duration > 0,
        "the cumulative iteration time advances: {duration}"
    );
    assert!(
        stats.contains("eventloop_last_iter_us:"),
        "T_last is exposed by the real loop"
    );
    let persistence = c.call(&["INFO", "persistence"]);
    assert!(
        persistence.contains("snapshot_iter_hist:"),
        "the per-run iteration histogram is exposed"
    );
    assert!(
        persistence.contains("snapshot_iter_median_us:"),
        "the median is computed from the histogram"
    );
}

/// ADR-0010 (c) 4b fix2 M-A: the loop-tail `record_snapshot_iter_activity`
/// drain (`network.rs`) is exercised by the real network loop. A BGSAVE of a
/// hashtable-encoded hash runs while a client sends `DEBUG SLEEP` traffic,
/// which drives the executor wait-loop pump. Guard-removed (the loop-tail
/// drain), `snapshot_iter_pump_capture_max_us` and `snapshot_t_last_work_us`
/// stay 0 and this test fails.
#[test]
fn real_network_loop_bgsave_observability_during_debug_sleep() {
    let server = Server::start();
    let mut c = server.client();
    // Large enough that the save is still in progress while we poll, and
    // guaranteed hashtable-encoded.
    let value = "x".repeat(8 * 1024);
    let fields: Vec<String> = (0..4_000).map(|i| format!("f{i:05}")).collect();
    for chunk in fields.chunks(100) {
        let mut args: Vec<&str> = Vec::with_capacity(2 + chunk.len() * 2);
        args.push("HSET");
        args.push("big");
        for field in chunk {
            args.push(field);
            args.push(&value);
        }
        let reply = c.call(&args);
        assert!(
            reply.starts_with(':'),
            "HSET of a hashtable hash failed: {reply:?}"
        );
    }
    assert_eq!(c.call(&["OBJECT", "ENCODING", "big"]), "hashtable");

    assert_eq!(
        c.call(&["BGSAVE"]),
        "+Background saving started",
        "BGSAVE starts an async save"
    );

    let start = Instant::now();
    let mut saw_active = false;
    let mut saw_work_t_last = false;
    let persistence = loop {
        // DEBUG SLEEP blocks the executor in the wait loop, which pumps the
        // open clones: this is the traffic that drives the counters.
        assert_eq!(c.call(&["DEBUG", "SLEEP", "0.001"]), "+OK");
        // A PING iteration has command work but (almost) no pump, so the next
        // INFO observes a positive pump-exclusive `T_last` for it.
        assert_eq!(c.call(&["PING"]), "+PONG");
        let stats = c.call(&["INFO", "stats"]);
        let persistence = c.call(&["INFO", "persistence"]);
        if field(&persistence, "rdb_bgsave_in_progress") == 1 {
            saw_active = true;
            let t_last_work = field(&stats, "snapshot_t_last_work_us");
            let last_iter = field(&stats, "eventloop_last_iter_us");
            if t_last_work > 0 && t_last_work <= last_iter {
                saw_work_t_last = true;
            }
        }
        if field(&persistence, "snapshot_clone_done_us") > 0 {
            break persistence;
        }
        assert!(
            start.elapsed() < Duration::from_secs(120),
            "the BGSAVE never completed: persistence=\n{persistence}"
        );
    };

    assert!(saw_active, "the save was observed in progress");
    assert!(
        saw_work_t_last,
        "a pump-exclusive T_last (0 < t_last_work <= T_last) was seen during the save"
    );
    assert!(
        field(&persistence, "snapshot_iter_pump_capture_max_us") > 0,
        "the loop-tail drain folded this iteration's pump/capture into the max"
    );
    let clone_done = field(&persistence, "snapshot_clone_done_us");
    assert!(clone_done > 0, "the clone window completed");
    let pump_at_done = field(&persistence, "snapshot_pump_us_at_clone_done");
    assert!(
        pump_at_done <= clone_done,
        "pump time at clone-done ({pump_at_done} us) is within the clone window ({clone_done} us)"
    );
}
