//! `io-threads` parity (ADR-0010 (c) step 4). FerroKV has no I/O threads, so
//! the config reports the truthful count 1, refuses CONFIG SET, and only
//! accepts `--io-threads 1` at startup. Spawns the real binary so the CLI
//! validation and the network CONFIG surface are both exercised.
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

struct Server {
    child: Child,
    port: u16,
    dir: PathBuf,
}

fn unique_dir(name: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!(
        "ferrokv-io-threads-{name}-{}-{nanos}",
        std::process::id()
    ))
}

impl Server {
    fn start(name: &str, extra: &[&str]) -> Self {
        for _ in 0..10 {
            let dir = unique_dir(name);
            std::fs::create_dir_all(&dir).unwrap();
            let port = {
                let listener = TcpListener::bind("127.0.0.1:0").unwrap();
                listener.local_addr().unwrap().port()
            };
            let child = Command::new(env!("CARGO_BIN_EXE_server"))
                .args(["--port", &port.to_string(), "--dir"])
                .arg(&dir)
                .args(["--loglevel", "warning"])
                .args(extra)
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap();
            let mut server = Self { child, port, dir };
            if server.is_ours() {
                return server;
            }
            let _ = server.child.kill();
            let _ = server.child.wait();
        }
        panic!("server did not start on an uncontested port after 10 tries");
    }

    fn is_ours(&mut self) -> bool {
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
            s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
            let mut c = Conn { s, buf: Vec::new() };
            return c.call(&["PING"]) == "+PONG";
        }
    }

    fn client(&self) -> Conn {
        let s = TcpStream::connect(("127.0.0.1", self.port)).unwrap();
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

#[test]
fn config_get_reports_io_threads_one() {
    let server = Server::start("get", &[]);
    let reply = server.client().call(&["CONFIG", "GET", "io-threads"]);
    assert_eq!(reply, "io-threads\n1");
}

#[test]
fn config_set_io_threads_is_refused_as_immutable() {
    let server = Server::start("set", &[]);
    let reply = server.client().call(&["CONFIG", "SET", "io-threads", "4"]);
    assert_eq!(
        reply,
        "-ERR CONFIG SET failed (possibly related to argument 'io-threads') - can't set immutable config"
    );
}

#[test]
fn config_get_io_threads_matches_glob() {
    let server = Server::start("glob", &[]);
    let reply = server.client().call(&["CONFIG", "GET", "io-*"]);
    assert_eq!(reply, "io-threads\n1");
}

#[test]
fn cli_accepts_io_threads_one() {
    let server = Server::start("cli-one", &["--io-threads", "1"]);
    let mut c = server.client();
    assert_eq!(c.call(&["PING"]), "+PONG");
    assert_eq!(c.call(&["CONFIG", "GET", "io-threads"]), "io-threads\n1");
}

#[test]
fn cli_refuses_io_threads_four() {
    let dir = unique_dir("cli-four");
    std::fs::create_dir_all(&dir).unwrap();
    let port = {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap().port()
    };
    let mut child = Command::new(env!("CARGO_BIN_EXE_server"))
        .args(["--port", &port.to_string(), "--dir"])
        .arg(&dir)
        .args(["--io-threads", "4"])
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if Instant::now() > deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("--io-threads 4 was silently accepted; the server kept running");
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    let mut stderr = String::new();
    child
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut stderr)
        .unwrap();
    let _ = std::fs::remove_dir_all(&dir);
    assert!(
        !status.success(),
        "--io-threads 4 must refuse startup (status {status}): {stderr}"
    );
    assert!(
        stderr.contains("FerroKV has no I/O threads; io-threads must be 1"),
        "startup error must explain the deviation, got: {stderr}"
    );
}
