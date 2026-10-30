//! Set (and listpack-hash) DUMP parity with real Valkey 9.1.2: the same
//! SADD/HSET sequences must produce byte-identical DUMP payloads, with
//! `rdbcompression` on and off. Covers the P1-3a fix2 MEDIUM: intset and
//! listpack sets (and listpack hashes) went through `rdbSaveRawString`, which
//! LZF-compresses blobs above 20 bytes when compression is on (rdb.c:933-941).
//! `VALKEY_SERVER` names a valkey-server 9.1.2 binary; without it the test is
//! skipped. The datasets are sized so both sides pick the same encoding and so
//! the blobs are LZF-effective (the `on` payloads carry the 0xC3 LZF marker
//! and are much shorter than the `off` ones).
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
            .join(format!("set-dump-{name}-{}", std::process::id()));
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

/// Same logical data on both sides: an intset set (300 int64s sharing high
/// bytes, so the blob is LZF-effective), a listpack set (100 repetitive
/// members) and a small listpack hash. Both sides must pick the packed
/// encoding, or the comparison is meaningless.
fn write_datasets(p: &Proc) {
    let mut args: Vec<String> = vec!["SADD".into(), "sset".into()];
    for i in 0..300 {
        args.push(((1i64 << 60) + i).to_string());
    }
    let reply = p.text(&args.iter().map(String::as_str).collect::<Vec<_>>());
    assert!(reply.starts_with(":300"), "SADD sset: {reply:?}");
    assert_eq!(
        p.text(&["OBJECT", "ENCODING", "sset"]).trim(),
        "$6\r\nintset",
        "sset must stay intset"
    );
    let mut args: Vec<String> = vec!["SADD".into(), "lset".into()];
    for i in 0..100 {
        args.push(format!("member-{i:04}-aaaa"));
    }
    let reply = p.text(&args.iter().map(String::as_str).collect::<Vec<_>>());
    assert!(reply.starts_with(":100"), "SADD lset: {reply:?}");
    assert_eq!(
        p.text(&["OBJECT", "ENCODING", "lset"]).trim(),
        "$8\r\nlistpack",
        "lset must stay listpack"
    );
    let mut hargs: Vec<String> = vec!["HSET".into(), "lhash".into()];
    for i in 0..20 {
        hargs.push(format!("field-{i:03}-aaaa"));
        hargs.push(format!("value-{i:03}-bbbb"));
    }
    let reply = p.text(&hargs.iter().map(String::as_str).collect::<Vec<_>>());
    assert!(reply.starts_with(":20"), "HSET lhash: {reply:?}");
    assert_eq!(
        p.text(&["OBJECT", "ENCODING", "lhash"]).trim(),
        "$8\r\nlistpack",
        "lhash must stay listpack"
    );
}

#[test]
fn set_and_listpack_hash_dump_matches_valkey_compression_on_and_off() {
    let Ok(valkey) = std::env::var("VALKEY_SERVER") else {
        eprintln!("VALKEY_SERVER not set: skipping the Valkey cross-check");
        return;
    };
    let ferro = Proc::start(Path::new(env!("CARGO_BIN_EXE_server")), false, "df");
    let valkey_proc = Proc::start(Path::new(&valkey), true, "dv");
    write_datasets(&ferro);
    write_datasets(&valkey_proc);
    // Compression on: both sides default to `rdbcompression yes` (C default,
    // config.c; FerroKV default since P1-3a fix2).
    for p in [&ferro, &valkey_proc] {
        assert!(
            p.text(&["CONFIG", "GET", "rdbcompression"]).contains("yes"),
            "rdbcompression must default to yes"
        );
    }
    let mut on = Vec::new();
    for key in ["sset", "lset", "lhash"] {
        let f = dump_payload(&ferro, key);
        let v = dump_payload(&valkey_proc, key);
        assert_eq!(
            f, v,
            "DUMP {key} with compression on must be byte-identical"
        );
        on.push((key, f));
    }
    // Every blob must actually exercise the LZF path (0xC3 marker): without
    // compression engaged the test would pass trivially on the raw path.
    for (key, payload) in &on {
        assert!(
            payload.contains(&0xc3),
            "DUMP {key} with compression on must carry an LZF blob"
        );
    }
    // Compression off: CONFIG SET applies to DUMP on both sides (C reads
    // `server.rdb_compression` in `rdbSaveRawString`).
    for p in [&ferro, &valkey_proc] {
        assert!(
            p.text(&["CONFIG", "SET", "rdbcompression", "no"])
                .starts_with("+OK"),
            "CONFIG SET rdbcompression no"
        );
    }
    for key in ["sset", "lset", "lhash"] {
        let f = dump_payload(&ferro, key);
        let v = dump_payload(&valkey_proc, key);
        assert_eq!(
            f, v,
            "DUMP {key} with compression off must be byte-identical"
        );
    }
    // The off payloads must differ from the on ones (proves the two
    // modes were actually compared), and they must cross-RESTORE: each side
    // loads the other's LZF payload to the same members.
    for (key, on_payload) in &on {
        let off = dump_payload(&ferro, key);
        assert_ne!(&off, on_payload, "DUMP {key} off must differ from on");
    }
    for (tag, payload) in on {
        ferro.text(&["DEBUG", "SET-SKIP-CHECKSUM-VALIDATION", "1"]);
        valkey_proc.text(&["DEBUG", "SET-SKIP-CHECKSUM-VALIDATION", "1"]);
        let f_key = format!("x-{tag}-f");
        let v_key = format!("x-{tag}-v");
        let f_reply = ferro.call(&[b"RESTORE", f_key.as_bytes(), b"0", &payload]);
        let v_reply = valkey_proc.call(&[b"RESTORE", v_key.as_bytes(), b"0", &payload]);
        assert_eq!(f_reply, b"+OK\r\n".to_vec(), "FerroKV RESTORE {tag}");
        assert_eq!(v_reply, b"+OK\r\n".to_vec(), "Valkey RESTORE {tag}");
        if tag == "lhash" {
            assert_eq!(
                ferro.text(&["HLEN", &f_key]),
                valkey_proc.text(&["HLEN", &v_key]),
                "cross-restored HLEN {tag}"
            );
            assert_eq!(
                ferro.text(&["HGET", &f_key, "field-001-aaaa"]),
                valkey_proc.text(&["HGET", &v_key, "field-001-aaaa"]),
                "cross-restored HGET {tag}"
            );
        } else {
            assert_eq!(
                ferro.text(&["SCARD", &f_key]),
                valkey_proc.text(&["SCARD", &v_key]),
                "cross-restored SCARD {tag}"
            );
            assert_eq!(
                ferro.text(&["SISMEMBER", &f_key, "x"]),
                valkey_proc.text(&["SISMEMBER", &v_key, "x"]),
                "cross-restored SISMEMBER {tag}"
            );
        }
    }
}
