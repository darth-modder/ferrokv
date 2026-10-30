//! DUMP of a hashtable-encoded set, RESTOREd cross-server: FerroKV's DUMP of
//! a 600-member set must load in real Valkey 9.1.2 with an equal
//! `DEBUG DIGEST`. Covers the P1-3a fix3 item 3. Byte equality of the two
//! DUMPs is NOT asserted: member order follows the per-process hash seed in
//! both servers, so even two Valkey instances emit different bytes for the
//! same set (A/A control in the registers note: two 9.1.2 instances, 600
//! members, both hashtable, equal-length DUMPs that differ). `VALKEY_SERVER`
//! names a valkey-server 9.1.2 binary (and its version is asserted); without
//! it the test is skipped. Linux-only, like the other cross-check files.
#![cfg(not(windows))]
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
        // Same bind(0)-then-spawn race as in blocking.rs: another test's server can
        // take the probed port, and plain `connect` would reach the stranger.
        // Verify the listener is ours (`CONFIG GET dir` must name this test's
        // unique `--dir`); on a mismatch, or when our child already exited (its
        // bind lost), retry on a fresh port. Bounded: 10 tries.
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
        let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("dump-hset-{name}-{}", std::process::id()));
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
            // A server that cannot start exits instead of listening: report at
            // once so the retry loop picks a new port without waiting out the
            // deadline.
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
        // Connected — but possibly to another test's server that won the bind race.
        // `CONFIG GET dir` names this test's unique `--dir` only on ours.
        let want = p.dir.to_str().unwrap().to_owned();
        if p.text(&["CONFIG", "GET", "dir"]).contains(&want) {
            Some(p)
        } else {
            None // `p` drops here: kills and reaps the child, removes the dir.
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

/// The bulk-string payload of `DUMP key` (RESP framing stripped).
fn dump_payload(p: &Proc, key: &str) -> Vec<u8> {
    let dump = p.call(&[b"DUMP", key.as_bytes()]);
    let hdr_end = dump.iter().position(|&b| b == b'\n').unwrap() + 1;
    dump[hdr_end..dump.len() - 2].to_vec()
}

/// Same 600 members on both sides (past the listpack limits: hashtable on
/// both). Returns the member strings for the order-independent cross-check.
fn write_big_set(p: &Proc, key: &str) -> Vec<String> {
    let members: Vec<String> = (0..600).map(|i| format!("hset-{i:04}-mmmm")).collect();
    let mut args: Vec<String> = vec!["SADD".into(), key.into()];
    args.extend(members.clone());
    let reply = p.text(&args.iter().map(String::as_str).collect::<Vec<_>>());
    assert!(reply.starts_with(":600"), "SADD {key}: {reply:?}");
    assert_eq!(
        p.text(&["OBJECT", "ENCODING", key]).trim(),
        "$9\r\nhashtable",
        "{key} must stay hashtable"
    );
    members
}

#[test]
fn dump_hashtable_set_restore_matches_digest() {
    let Ok(valkey) = std::env::var("VALKEY_SERVER") else {
        eprintln!("VALKEY_SERVER not set: skipping the Valkey cross-check");
        return;
    };
    let ferro = Proc::start(Path::new(env!("CARGO_BIN_EXE_server")), false, "hf");
    let valkey_proc = Proc::start(Path::new(&valkey), true, "hv");
    let info = valkey_proc.text(&["INFO", "server"]);
    assert!(
        info.contains("valkey_version:9.1.2"),
        "VALKEY_SERVER is not Valkey 9.1.2"
    );
    let members = write_big_set(&ferro, "bigset");
    write_big_set(&valkey_proc, "bigset");
    let f_dump = dump_payload(&ferro, "bigset");
    let v_dump = dump_payload(&valkey_proc, "bigset");
    // Documented nondeterminism: two processes never serialize a hashtable
    // set identically (per-process hash seed), so byte equality is impossible
    // even Valkey-vs-Valkey. The RESTORE+digest below is the real assertion.
    assert_ne!(
        f_dump, v_dump,
        "hashtable-set DUMPs must differ across processes (seed order)"
    );
    // RESTORE FerroKV's DUMP into Valkey under a fresh key (checksum
    // validation off, as in set_dump.rs: the bytes cross implementations).
    valkey_proc.text(&["DEBUG", "SET-SKIP-CHECKSUM-VALIDATION", "1"]);
    let reply = valkey_proc.call(&[b"RESTORE", b"bigset-f", b"0", &f_dump]);
    assert_eq!(reply, b"+OK\r\n".to_vec(), "Valkey RESTORE of our DUMP");
    // Same members, then the same digest: the set survived the crossing.
    // (Raw RESP: *600, then ($len, member) pairs: members are lines 2, 4, ...).
    let mut got: Vec<String> = valkey_proc
        .text(&["SMEMBERS", "bigset-f"])
        .lines()
        .skip(2)
        .step_by(2)
        .map(str::to_string)
        .collect();
    got.sort();
    let mut want = members;
    want.sort();
    assert_eq!(got, want, "cross-restored members");
    assert_eq!(
        valkey_proc.text(&["SCARD", "bigset-f"]),
        ":600\r\n",
        "cross-restored SCARD"
    );
    // Same single key on both sides now: drop Valkey's original and rename
    // the restored copy onto its name, then the whole-DB digests must match
    // (and be non-empty, so the comparison is not vacuous).
    assert!(valkey_proc.text(&["DEL", "bigset"]).starts_with(":1"));
    assert_eq!(
        valkey_proc.text(&["RENAME", "bigset-f", "bigset"]),
        "+OK\r\n"
    );
    let (df, dv) = (
        ferro.text(&["DEBUG", "DIGEST"]),
        valkey_proc.text(&["DEBUG", "DIGEST"]),
    );
    eprintln!("digest ferro {df:?} valkey {dv:?}");
    assert_ne!(
        dv,
        "+0000000000000000000000000000000000000000000000000000000000000000\r\n"
    );
    assert_eq!(df, dv, "DEBUG DIGEST after the crossing");
}
