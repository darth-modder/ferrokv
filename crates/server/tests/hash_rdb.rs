//! Hash RDB cross-load in both directions: FerroKV saves a dump holding a listpack
//! hash (type 16) and a hashtable hash (type 4), Valkey loads it; Valkey saves the
//! same logical data, FerroKV loads it. `DEBUG DIGEST` must match both ways (the
//! hash digest XORs per-field digests, so table order does not matter), and
//! `valkey-check-rdb` must accept FerroKV's file. `VALKEY_SERVER` names a
//! valkey-server 9.1.2 binary; without it the cross-checks are skipped. Loading
//! the legacy hash types 9 (ZIPMAP) and 13 (ZIPLIST) is covered by the Tcl
//! `integration/convert-zipmap-hash-on-load` and
//! `integration/convert-ziplist-hash-on-load` suites in the gate.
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
    fn start(bin: &Path, valkey: bool, name: &str, rdb: Option<&[u8]>) -> Self {
        // Same bind(0)-then-spawn race as in blocking.rs: another test's server can
        // take the probed port, and plain `connect` would reach the stranger.
        // Verify the listener is ours (`CONFIG GET dir` must name this test's
        // unique `--dir`); on a mismatch, or when our child already exited (its
        // bind lost, or the fixture refused to load), retry on a fresh port.
        // Bounded: 10 tries.
        for _ in 0..10 {
            if let Some(p) = Self::try_start(bin, valkey, name, rdb) {
                return p;
            }
        }
        panic!("server did not start on an uncontested port after 10 tries");
    }
    fn try_start(bin: &Path, valkey: bool, name: &str, rdb: Option<&[u8]>) -> Option<Self> {
        let port = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("hash-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        if let Some(rdb) = rdb {
            std::fs::write(dir.join("dump.rdb"), rdb).unwrap();
        }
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
            // A server that cannot load the file exits instead of listening; a child
            // that lost the bind race exits the same way: report at once so the
            // retry loop picks a new port without waiting out the deadline.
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
    fn save_rdb(&self) -> Vec<u8> {
        // port of valkey-9.1.2: SAVE is synchronous; the dump is complete on reply.
        let reply = self.text(&["SAVE"]);
        assert!(reply.starts_with("+OK"), "SAVE failed: {reply:?}");
        let path = self.dir.join("dump.rdb");
        let start = Instant::now();
        loop {
            if let Ok(rdb) = std::fs::read(&path)
                && !rdb.is_empty()
            {
                return rdb;
            }
            assert!(start.elapsed() < Duration::from_secs(30), "no dump.rdb");
            std::thread::sleep(Duration::from_millis(50));
        }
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

/// The shared logical dataset: a small hash (listpack on both sides) and a big
/// hash (hashtable on both sides).
fn write_dataset(p: &Proc) {
    assert!(
        p.text(&["HSET", "hsmall", "a", "1", "b", "2"])
            .starts_with(":2")
    );
    let mut args: Vec<String> = vec!["HSET".into(), "hbig".into()];
    for i in 0..600 {
        args.push(format!("f{i}"));
        args.push(format!("v{i}"));
    }
    let reply = p.text(&args.iter().map(String::as_str).collect::<Vec<_>>());
    assert!(reply.starts_with(":600"), "HSET hbig: {reply:?}");
    assert_eq!(
        p.text(&["OBJECT", "ENCODING", "hsmall"]).trim(),
        "$8\r\nlistpack"
    );
    assert_eq!(
        p.text(&["OBJECT", "ENCODING", "hbig"]).trim(),
        "$9\r\nhashtable"
    );
}

fn digests(p: &Proc) -> (String, String) {
    (p.text(&["DBSIZE"]), p.text(&["DEBUG", "DIGEST"]))
}

#[test]
fn ferro_saves_hashes_valkey_loads_and_digests_match() {
    let Ok(valkey) = std::env::var("VALKEY_SERVER") else {
        eprintln!("VALKEY_SERVER not set: skipping the Valkey cross-check");
        return;
    };
    let ferro = Proc::start(Path::new(env!("CARGO_BIN_EXE_server")), false, "xf", None);
    write_dataset(&ferro);
    let rdb = ferro.save_rdb();
    // valkey-check-rdb acceptance of FerroKV's file (sibling of valkey-server).
    let check = Path::new(&valkey).with_file_name("valkey-check-rdb");
    if check.exists() {
        let out = Command::new(&check)
            .arg(ferro.dir.join("dump.rdb"))
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "valkey-check-rdb rejected the dump: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    } else {
        eprintln!("no valkey-check-rdb next to VALKEY_SERVER: skipping acceptance");
    }
    let v = Proc::start(Path::new(&valkey), true, "xv", Some(&rdb));
    assert_eq!(
        v.text(&["OBJECT", "ENCODING", "hsmall"]).trim(),
        "$8\r\nlistpack"
    );
    assert_eq!(
        v.text(&["OBJECT", "ENCODING", "hbig"]).trim(),
        "$9\r\nhashtable"
    );
    let (nf, df) = digests(&ferro);
    let (nv, dv) = digests(&v);
    eprintln!("dbsize ferro {nf:?} valkey {nv:?}; digest ferro {df:?} valkey {dv:?}");
    assert_eq!(nf, nv, "DBSIZE");
    assert_ne!(
        dv,
        "+0000000000000000000000000000000000000000000000000000000000000000\r\n"
    );
    assert_eq!(df, dv, "DEBUG DIGEST");
    // Spot-check values both ways (order-independent: single fields).
    for (k, f, want) in [
        ("hbig", "f0", "v0"),
        ("hbig", "f599", "v599"),
        ("hsmall", "a", "1"),
    ] {
        assert_eq!(ferro.text(&["HGET", k, f]), v.text(&["HGET", k, f]));
        assert!(ferro.text(&["HGET", k, f]).contains(want));
    }
}

#[test]
fn valkey_saves_hashes_ferro_loads_and_digests_match() {
    let Ok(valkey) = std::env::var("VALKEY_SERVER") else {
        eprintln!("VALKEY_SERVER not set: skipping the Valkey cross-check");
        return;
    };
    let v = Proc::start(Path::new(&valkey), true, "vx", None);
    write_dataset(&v);
    let rdb = v.save_rdb();
    let f = Proc::start(
        Path::new(env!("CARGO_BIN_EXE_server")),
        false,
        "fx",
        Some(&rdb),
    );
    assert_eq!(
        f.text(&["OBJECT", "ENCODING", "hsmall"]).trim(),
        "$8\r\nlistpack"
    );
    assert_eq!(
        f.text(&["OBJECT", "ENCODING", "hbig"]).trim(),
        "$9\r\nhashtable"
    );
    let (nv, dv) = digests(&v);
    let (nf, df) = digests(&f);
    eprintln!("dbsize valkey {nv:?} ferro {nf:?}; digest valkey {dv:?} ferro {df:?}");
    assert_eq!(nv, nf, "DBSIZE");
    assert_ne!(
        dv,
        "+0000000000000000000000000000000000000000000000000000000000000000\r\n"
    );
    assert_eq!(dv, df, "DEBUG DIGEST");
    assert_eq!(f.text(&["HLEN", "hbig"]).trim(), ":600");
    assert_eq!(f.text(&["HGET", "hbig", "f599"]).trim(), "$4\r\nv599");
}

/// One shared far-future absolute expiry (ms) for both sides of a cross-load
/// comparison. It must be shared: two independent `SystemTime::now()` calls
/// differ by tens of ms, and HEXPIREAT stores absolute expiries, so HTTL
/// comparisons across independently-created datasets would be racy.
fn far_future_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
        + 30 * 86_400_000
}

/// Volatile dataset: a hashtable hash where most fields carry a far-future
/// absolute expiry and one field is already expired (lazy-expired, hidden but
/// unreclaimed on the source). Absolute expiries survive the RDB round trip
/// unchanged, so both sides must agree on DIGEST, HTTL and HLEN.
fn write_volatile_dataset(p: &Proc) -> i64 {
    let far_future = far_future_ms();
    write_volatile_dataset_at(p, far_future);
    far_future
}

fn write_volatile_dataset_at(p: &Proc, far_future: i64) {
    assert!(p.text(&["HSET", "hvol", "f0", "v0"]).starts_with(":1"));
    let mut args: Vec<String> = vec!["HSET".into(), "hvol".into()];
    for i in 1..10 {
        args.push(format!("f{i}"));
        args.push(format!("v{i}"));
    }
    assert!(
        p.text(&args.iter().map(String::as_str).collect::<Vec<_>>())
            .starts_with(":9")
    );
    assert!(p.text(&["HSET", "hvol", "fdead", "gone"]).starts_with(":1"));
    let mut args: Vec<String> = vec![
        "HEXPIREAT".into(),
        "hvol".into(),
        far_future.to_string(),
        "FIELDS".into(),
        "10".into(),
    ];
    for i in 0..10 {
        args.push(format!("f{i}"));
    }
    let reply = p.text(&args.iter().map(String::as_str).collect::<Vec<_>>());
    assert!(reply.starts_with("*10"), "HEXPIREAT far-future: {reply:?}");
    let reply = p.text(&["HEXPIREAT", "hvol", "1", "FIELDS", "1", "fdead"]);
    assert!(reply.starts_with("*1"), "HEXPIREAT past: {reply:?}");
    assert_eq!(
        p.text(&["OBJECT", "ENCODING", "hvol"]).trim(),
        "$9\r\nhashtable"
    );
}

/// The bulk-string payload of `DUMP key` (RESP framing stripped).
fn dump_payload(p: &Proc, key: &str) -> Vec<u8> {
    let dump = p.call(&[b"DUMP", key.as_bytes()]);
    let hdr_end = dump.iter().position(|&b| b == b'\n').unwrap() + 1;
    dump[hdr_end..dump.len() - 2].to_vec()
}

fn volatile_digests(p: &Proc) -> (String, String, String, String) {
    (
        p.text(&["DEBUG", "DIGEST"]),
        // Absolute expiry, not the relative HTTL: the two servers are read at
        // different instants (see valkey_saves_volatile_hash_ferro_loads...).
        p.text(&["HPEXPIRETIME", "hvol", "FIELDS", "2", "f0", "fdead"]),
        p.text(&["HLEN", "hvol"]),
        p.text(&["HEXISTS", "hvol", "fdead"]),
    )
}

#[test]
fn ferro_saves_volatile_hash_valkey_loads_and_digests_match() {
    let Ok(valkey) = std::env::var("VALKEY_SERVER") else {
        eprintln!("VALKEY_SERVER not set: skipping the Valkey cross-check");
        return;
    };
    let ferro = Proc::start(Path::new(env!("CARGO_BIN_EXE_server")), false, "vf", None);
    write_volatile_dataset(&ferro);
    // The DUMP of a volatile hash is a HASH_2 (type 22) payload (rdb.c:1014-1020).
    assert_eq!(dump_payload(&ferro, "hvol")[0], 22, "DUMP must be HASH_2");
    let rdb = ferro.save_rdb();
    let check = Path::new(&valkey).with_file_name("valkey-check-rdb");
    if check.exists() {
        let out = Command::new(&check)
            .arg(ferro.dir.join("dump.rdb"))
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "valkey-check-rdb rejected the HASH_2 dump: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    } else {
        eprintln!("no valkey-check-rdb next to VALKEY_SERVER: skipping acceptance");
    }
    let v = Proc::start(Path::new(&valkey), true, "vv", Some(&rdb));
    assert_eq!(
        v.text(&["OBJECT", "ENCODING", "hvol"]).trim(),
        "$9\r\nhashtable"
    );
    let (df, tf, lf, ef) = volatile_digests(&ferro);
    let (dv, tv, lv, ev) = volatile_digests(&v);
    eprintln!("digest ferro {df:?} valkey {dv:?}; httl {tf:?} vs {tv:?}; hlen {lf:?} vs {lv:?}");
    assert_eq!(df, dv, "DEBUG DIGEST");
    assert_eq!(tf, tv, "HPEXPIRETIME");
    assert_eq!(lf, lv, "HLEN");
    assert_eq!(ef, ev, "HEXISTS fdead");
    assert!(
        ef.contains("-2") || ef.contains(":0"),
        "dead field hidden: {ef:?}"
    );
    assert!(lf.contains("10"), "ten live fields: {lf:?}");
}

#[test]
fn valkey_saves_volatile_hash_ferro_loads_and_digests_match() {
    let Ok(valkey) = std::env::var("VALKEY_SERVER") else {
        eprintln!("VALKEY_SERVER not set: skipping the Valkey cross-check");
        return;
    };
    let v = Proc::start(Path::new(&valkey), true, "vxv", None);
    write_volatile_dataset(&v);
    let rdb = v.save_rdb();
    let f = Proc::start(
        Path::new(env!("CARGO_BIN_EXE_server")),
        false,
        "vxf",
        Some(&rdb),
    );
    assert_eq!(
        f.text(&["OBJECT", "ENCODING", "hvol"]).trim(),
        "$9\r\nhashtable"
    );
    let (nv, dv, tv, lv) = (
        v.text(&["DBSIZE"]),
        v.text(&["DEBUG", "DIGEST"]),
        // HPEXPIRETIME, not HTTL: HTTL is relative and is read at different
        // instants on the two servers, so it can differ by one unit across a
        // boundary (ci 3ab62c6: 1794851547837 vs ...836). The absolute expiry
        // comes from the same RDB and must match exactly.
        v.text(&["HPEXPIRETIME", "hvol", "FIELDS", "2", "f0", "fdead"]),
        v.text(&["HLEN", "hvol"]),
    );
    let (nf, df, tf, lf) = (
        f.text(&["DBSIZE"]),
        f.text(&["DEBUG", "DIGEST"]),
        f.text(&["HPEXPIRETIME", "hvol", "FIELDS", "2", "f0", "fdead"]),
        f.text(&["HLEN", "hvol"]),
    );
    eprintln!("digest valkey {dv:?} ferro {df:?}; hpexpiretime {tv:?} vs {tf:?}");
    assert_eq!(nv, nf, "DBSIZE");
    assert_eq!(dv, df, "DEBUG DIGEST");
    assert_eq!(tv, tf, "HPEXPIRETIME");
    assert_eq!(lv, lf, "HLEN");
}

#[test]
fn hash_rdb_type_22_restores_like_valkey() {
    // HASH_2 (E5 step 4): the DUMP of a volatile hash is a type-22 payload and
    // RESTORE accepts it. Replies, HTTL and DIGEST-VALUE must match Valkey's.
    let ferro = Proc::start(Path::new(env!("CARGO_BIN_EXE_server")), false, "x22", None);
    // One shared absolute expiry for both datasets: cross-comparing HTTL of
    // independently-created datasets would be racy (each SystemTime::now()
    // differs by tens of ms, and HEXPIREAT stores absolute time).
    let far_future = far_future_ms();
    write_volatile_dataset_at(&ferro, far_future);
    let payload = dump_payload(&ferro, "hvol");
    assert_eq!(payload[0], 22, "expected a HASH_2 dump");
    ferro.text(&["DEBUG", "SET-SKIP-CHECKSUM-VALIDATION", "1"]);
    let f_reply = ferro.call(&[b"RESTORE", b"k22", b"0", &payload]);
    assert_eq!(f_reply, b"+OK\r\n".to_vec(), "RESTORE type 22");
    if let Ok(valkey) = std::env::var("VALKEY_SERVER") {
        let v = Proc::start(Path::new(&valkey), true, "v22", None);
        write_volatile_dataset_at(&v, far_future);
        let v_payload = dump_payload(&v, "hvol");
        assert_eq!(v_payload[0], 22, "Valkey DUMP must be HASH_2 too");
        v.text(&["DEBUG", "SET-SKIP-CHECKSUM-VALIDATION", "1"]);
        let v_reply = v.call(&[b"RESTORE", b"k22", b"0", &v_payload]);
        eprintln!("RESTORE type 22 ferro {f_reply:?} valkey {v_reply:?}");
        assert_eq!(v_reply, b"+OK\r\n".to_vec(), "Valkey RESTORE type 22");
        // Cross-RESTORE: each side loads the other's payload to the same digest.
        let f_reply2 = ferro.call(&[b"RESTORE", b"k22v", b"0", &v_payload]);
        let v_reply2 = v.call(&[b"RESTORE", b"k22f", b"0", &payload]);
        assert_eq!(f_reply2, v_reply2, "cross RESTORE must match");
        assert_eq!(
            ferro.text(&["DEBUG", "DIGEST-VALUE", "k22v"]),
            v.text(&["DEBUG", "DIGEST-VALUE", "k22f"]),
            "cross-restored digest"
        );
        // Same absolute expiry on both sides; allow ±1s for the command-RTT
        // gap straddling the (t + 500) / 1000 rounding edge.
        fn httl_seconds(reply: &str) -> i64 {
            // Reply shape: "*1\r\n:<n>\r\n".
            reply
                .rfind(':')
                .and_then(|i| reply[i + 1..].trim().parse().ok())
                .unwrap_or(-999_999)
        }
        let f_ttl = httl_seconds(&ferro.text(&["HTTL", "k22v", "FIELDS", "1", "f0"]));
        let v_ttl = httl_seconds(&v.text(&["HTTL", "k22f", "FIELDS", "1", "f0"]));
        assert!(
            (f_ttl - v_ttl).abs() <= 1,
            "cross-restored HTTL within 1s: ferro={f_ttl} valkey={v_ttl}"
        );
    }
}
