//! Field-expiry parity with real Valkey 9.1.2: the same command sequences run
//! against FerroKV and Valkey must give the same replies. Covers the
//! lazy-expiry rejections (HPERSIST/HEXPIRE return -2, never resurrect) and
//! the HINCRBY/HINCRBYFLOAT TTL preservation. Linux-only (spawns both
//! servers); skipped when no valkey-server binary is found.
//!
//! `VALKEY_SERVER` names the valkey-server binary, defaulting to the
//! reference tree next to this worktree.
#![cfg(target_os = "linux")]
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

struct Proc {
    child: Child,
    port: u16,
    dir: PathBuf,
}

impl Proc {
    fn start(bin: &Path, valkey: bool, name: &str) -> Self {
        for _ in 0..10 {
            if let Some(p) = Self::try_start(bin, valkey, name) {
                return p;
            }
        }
        panic!("server did not start on an uncontested port after 10 tries");
    }
    fn try_start(bin: &Path, valkey: bool, name: &str) -> Option<Self> {
        let port = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!(
            "hexpire-parity-{name}-{}-{}",
            std::process::id(),
            port
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let mut cmd = Command::new(bin);
        cmd.args(["--port", &port.to_string(), "--dir"])
            .arg(&dir)
            .args(["--enable-debug-command", "yes"]);
        if valkey {
            cmd.args(["--save", "", "--appendonly", "no", "--bind", "127.0.0.1"]);
        }
        let child = cmd
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let mut p = Self { child, port, dir };
        let start = Instant::now();
        loop {
            if let Ok(Some(_)) = p.child.try_wait() {
                let _ = p.child.wait();
                return None;
            }
            if start.elapsed() > Duration::from_secs(30) {
                return None;
            }
            if TcpStream::connect(("127.0.0.1", port)).is_ok() {
                break;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        let want = p.dir.to_str().unwrap().to_owned();
        if p.text(&["CONFIG", "GET", "dir"]).contains(&want) {
            Some(p)
        } else {
            None
        }
    }
    fn call(&self, args: &[&[u8]]) -> Vec<u8> {
        let mut s = TcpStream::connect(("127.0.0.1", self.port)).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
        let mut out = format!("*{}\r\n", args.len()).into_bytes();
        for a in args {
            out.extend(format!("${}\r\n", a.len()).into_bytes());
            out.extend_from_slice(a);
            out.extend_from_slice(b"\r\n");
        }
        s.write_all(&out).unwrap();
        let mut buf = Vec::new();
        let mut tmp = [0u8; 65536];
        loop {
            let n = s.read(&mut tmp).unwrap();
            assert!(n > 0, "closed");
            buf.extend_from_slice(&tmp[..n]);
            if complete(&buf) {
                return buf;
            }
        }
    }
    fn text(&self, args: &[&str]) -> String {
        let a: Vec<&[u8]> = args.iter().map(|s| s.as_bytes()).collect();
        String::from_utf8_lossy(&self.call(&a)).into_owned()
    }
}

/// Is `buf` one whole RESP reply?
fn complete(buf: &[u8]) -> bool {
    fn one(b: &[u8]) -> Option<usize> {
        let nl = b.windows(2).position(|w| w == b"\r\n")?;
        let n: i64 = std::str::from_utf8(&b[1..nl])
            .ok()?
            .parse()
            .ok()
            .or(Some(0))?;
        match b[0] {
            b'+' | b'-' | b':' => Some(nl + 2),
            b'$' if n < 0 => Some(nl + 2),
            b'$' => (b.len() >= nl + 2 + n as usize + 2).then_some(nl + 2 + n as usize + 2),
            b'*' => {
                let mut at = nl + 2;
                for _ in 0..n.max(0) {
                    at += one(b.get(at..)?)?;
                }
                Some(at)
            }
            _ => Some(b.len()),
        }
    }
    !buf.is_empty() && one(buf) == Some(buf.len())
}

impl Drop for Proc {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn valkey_binary() -> Option<PathBuf> {
    if let Ok(v) = std::env::var("VALKEY_SERVER") {
        let p = PathBuf::from(v);
        if p.is_file() {
            return Some(p);
        }
    }
    let p = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../../reference/valkey-9.1.2/src/valkey-server");
    p.is_file().then_some(p)
}

fn both() -> Option<(Proc, Proc)> {
    let valkey = valkey_binary()?;
    let ferro = Proc::start(Path::new(env!("CARGO_BIN_EXE_server")), false, "ferro");
    let real = Proc::start(&valkey, true, "valkey");
    for p in [&ferro, &real] {
        assert_eq!(
            p.text(&["DEBUG", "SET-ACTIVE-EXPIRE", "0"]).trim(),
            "+OK",
            "disable active expiry"
        );
    }
    Some((ferro, real))
}

fn assert_same(ferro: &Proc, real: &Proc, args: &[&str]) {
    let (f, r) = (ferro.text(args), real.text(args));
    assert_eq!(
        f,
        r,
        "parity for {}: ferro={f:?} valkey={r:?}",
        args.join(" ")
    );
}

/// HPERSIST and the HEXPIRE family return -2 for a lazy-expired field and
/// never resurrect it; HDEL deletes nothing.
#[test]
fn lazy_expired_fields_are_missing_on_both() {
    let Some((ferro, real)) = both() else {
        eprintln!("no valkey-server binary: skipping the parity cross-check");
        return;
    };
    for p in [&ferro, &real] {
        assert_eq!(
            p.text(&["HSETEX", "h", "PX", "50", "FIELDS", "1", "f", "v"])
                .trim(),
            ":1"
        );
    }
    // Definitely expired on both clocks before any read.
    std::thread::sleep(Duration::from_millis(300));
    for args in [
        vec!["HPERSIST", "h", "FIELDS", "1", "f"],
        vec!["HEXPIRE", "h", "100", "FIELDS", "1", "f"],
        vec!["HEXPIRE", "h", "100", "XX", "FIELDS", "1", "f"],
        vec!["HPEXPIRE", "h", "100", "FIELDS", "1", "f"],
        vec!["HGET", "h", "f"],
        vec!["HEXISTS", "h", "f"],
        vec!["HDEL", "h", "f"],
        vec!["HGETDEL", "h", "FIELDS", "1", "f"],
    ] {
        assert_same(&ferro, &real, &args);
    }
    assert_eq!(
        ferro.text(&["HPERSIST", "h", "FIELDS", "1", "f"]).trim(),
        "*1\r\n:-2"
    );
    assert_eq!(ferro.text(&["HDEL", "h", "f"]).trim(), ":0");
}

/// HINCRBY/HINCRBYFLOAT keep a live field's TTL on both servers.
#[test]
fn hincrby_keeps_live_ttl_on_both() {
    let Some((ferro, real)) = both() else {
        eprintln!("no valkey-server binary: skipping the parity cross-check");
        return;
    };
    for p in [&ferro, &real] {
        assert_eq!(p.text(&["HSET", "h", "f", "1"]).trim(), ":1");
        assert_eq!(
            p.text(&["HEXPIRE", "h", "100000", "FIELDS", "1", "f"])
                .trim(),
            "*1\r\n:1"
        );
    }
    assert_same(&ferro, &real, &["HINCRBY", "h", "f", "1"]);
    assert_same(&ferro, &real, &["HINCRBYFLOAT", "h", "f", "1.5"]);
    for p in [&ferro, &real] {
        let ttl: i64 = p
            .text(&["HPTTL", "h", "FIELDS", "1", "f"])
            .trim_start_matches("*1\r\n:")
            .trim_end()
            .parse()
            .unwrap();
        assert!(ttl > 0, "live TTL survives HINCRBY/HINCRBYFLOAT: {ttl}");
    }
}

/// HEXPIRE with a past time (ASAP) counts expired fields on both servers
/// (t_hash.c:1952 `server.stat_expiredfields++` per field).
#[test]
fn asap_hexpire_counts_expired_fields_on_both() {
    let Some((ferro, real)) = both() else {
        eprintln!("no valkey-server binary: skipping the parity cross-check");
        return;
    };
    fn expired(p: &Proc) -> i64 {
        p.text(&["INFO", "stats"])
            .lines()
            .find_map(|l| {
                let l = l.trim();
                let (_, v) = l.split_once(':')?;
                (l.starts_with("expired_fields") || l.starts_with("expired_subkeys"))
                    .then(|| v.trim().parse().ok())?
            })
            .expect("expired-fields counter in INFO stats")
    }
    for p in [&ferro, &real] {
        assert_eq!(
            p.text(&["HSET", "h", "a", "1", "b", "2", "c", "3"]).trim(),
            ":3"
        );
    }
    for (args, n) in [
        (vec!["HEXPIRE", "h", "0", "FIELDS", "1", "a"], 1),
        (vec!["HEXPIRE", "h", "0", "FIELDS", "2", "b", "c"], 2),
    ] {
        let (fb, rb) = (expired(&ferro), expired(&real));
        assert_same(&ferro, &real, &args);
        assert_eq!(expired(&ferro) - fb, n, "ferrokv ASAP counts {n}");
        assert_eq!(expired(&real) - rb, n, "valkey ASAP counts {n}");
    }
}
