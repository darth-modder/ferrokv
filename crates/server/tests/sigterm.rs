//! SIGTERM/SIGINT graceful shutdown over the real server binary (ADR-0010 (c)
//! step 4 sigterm). Linux only: the tests send real POSIX signals.
//!
//! The gate rig stops engines with SIGTERM and requires rc 0, matching
//! valkey-9.1.2's `sigShutdownHandler`/`prepareForShutdown`. These tests are
//! the RED baseline: without the handler the process dies by signal and every
//! `status.code() == Some(0/1)` assertion fails.
#![cfg(unix)]
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

unsafe extern "C" {
    fn kill(pid: i32, sig: i32) -> i32;
}

const SIGINT: i32 = 2;
const SIGTERM: i32 = 15;

struct Server {
    child: Child,
    port: u16,
    dir: PathBuf,
}

impl Server {
    fn start(name: &str, extra: &[&str]) -> Self {
        let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("ferrokv-sigterm-{name}-{}", std::process::id()));
        for _ in 0..10 {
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
            let mut server = Self {
                child,
                port,
                dir: dir.clone(),
            };
            if server.wait_ready() {
                return server;
            }
            let _ = server.child.kill();
            let _ = server.child.wait();
        }
        panic!("server did not start on an uncontested port after 10 tries");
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
                panic!("server did not exit within {timeout:?}");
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

    fn wait_for_temp(&self) -> bool {
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            if !self.temp_files().is_empty() {
                return true;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        false
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

struct Client {
    stream: TcpStream,
}

impl Client {
    fn connect(port: u16) -> std::io::Result<Self> {
        let stream = TcpStream::connect(("127.0.0.1", port))?;
        stream.set_read_timeout(Some(Duration::from_secs(5)))?;
        Ok(Self { stream })
    }

    fn cmd(&mut self, parts: &[&[u8]]) -> Vec<u8> {
        let mut request = format!("*{}\r\n", parts.len()).into_bytes();
        for part in parts {
            request.extend(format!("${}\r\n", part.len()).into_bytes());
            request.extend_from_slice(part);
            request.extend_from_slice(b"\r\n");
        }
        self.stream.write_all(&request).unwrap();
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
    let mut server = Server::start("bgsave", &["--save", ""]);
    server.set_keys(20);
    {
        let mut client = server.client();
        assert_eq!(client.cmd(&[b"SAVE"]), b"+OK\r\n");
    }
    let before = std::fs::read(server.dump()).unwrap();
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
        server.temp_files().is_empty(),
        "the aborted writer left a temp file: {:?}",
        server.temp_files()
    );
    assert_eq!(
        std::fs::read(server.dump()).unwrap(),
        before,
        "the aborted BGSAVE must not replace the existing dump"
    );
}

#[test]
fn a_second_sigint_exits_immediately_and_cleans_up() {
    let mut server = Server::start("insist", &["--save", "1 1"]);
    server.set_keys(100);
    assert_eq!(
        config_set(&server, "rdb-key-save-delay", "100000"),
        b"+OK\r\n"
    );
    server.signal(SIGINT);
    assert!(
        server.wait_for_temp(),
        "the signal-driven final save did not create a temp file"
    );
    let started = Instant::now();
    server.signal(SIGINT);
    let status = server.wait_exit(Duration::from_secs(10));
    assert_eq!(
        status.code(),
        Some(1),
        "the second SIGINT must exit 1 (got {status:?})"
    );
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "the second SIGINT must not wait for the slow save"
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
fn a_save_failure_on_signal_exits_one() {
    let mut server = Server::start("savefail", &["--save", "1 1"]);
    server.set_keys(5);
    // A directory at the destination makes the final rename fail
    // (rdb.c:rdbSaveIo / durable_replace).
    std::fs::create_dir(server.dump()).unwrap();
    server.signal(SIGTERM);
    let status = server.wait_exit(Duration::from_secs(15));
    assert_eq!(
        status.code(),
        Some(1),
        "a failed final save must exit 1 (got {status:?})"
    );
    assert!(server.temp_files().is_empty(), "no temp file may be left");
}
