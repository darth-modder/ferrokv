//! A Redis 6.2-style RDB (`REDIS0009`; list types 10 = LIST_ZIPLIST and 14 = LIST_QUICKLIST with
//! ziplist nodes) built byte by byte, loaded by the real server binary at startup and by RESTORE.
//! The ziplist blobs come from `encodings::ziplist::build`, which the encodings-oracle tests
//! prove byte-identical to Valkey 9.1.2's own `ziplistPush`. When `VALKEY_SERVER` names a
//! valkey-server 9.1.2 binary, the same file is loaded by Valkey and `DEBUG DIGEST` must match;
//! `ZIPLIST_FIXTURE_DIR` adds every `*.rdb` in a directory (for example the C-built ones the
//! oracle tests write) to that comparison.
#![cfg(not(windows))]
use encodings::ziplist::{self, Entry};
use keyspace::snapshot_stream::{crc64, rdb_length, rdb_raw_string};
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
    fn start(bin: &Path, valkey: bool, name: &str, rdb: &[u8]) -> Self {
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
    fn try_start(bin: &Path, valkey: bool, name: &str, rdb: &[u8]) -> Option<Self> {
        let port = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("ziplist-{name}-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("dump.rdb"), rdb).unwrap();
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

fn body(code: u8, key: &[u8], f: impl FnOnce(&mut Vec<u8>)) -> Vec<u8> {
    let mut o = vec![code];
    rdb_raw_string(&mut o, key);
    f(&mut o);
    o
}

/// Redis 6.2.x header: REDIS0009 and the aux fields it writes.
fn redis62_rdb(entries: &[Vec<u8>]) -> Vec<u8> {
    let mut o = b"REDIS0009".to_vec();
    for (k, v) in [
        ("redis-ver", "6.2.6"),
        ("redis-bits", "\u{0}"),
        ("ctime", "1700000000"),
        ("used-mem", "1048576"),
        ("aof-preamble", "0"),
    ] {
        o.push(250);
        rdb_raw_string(&mut o, k.as_bytes());
        if k == "redis-bits" {
            o.extend_from_slice(&[0xC0, 64]); // integer-encoded 64
        } else {
            rdb_raw_string(&mut o, v.as_bytes());
        }
    }
    o.push(254);
    rdb_length(&mut o, 0);
    o.push(251);
    rdb_length(&mut o, entries.len());
    rdb_length(&mut o, 0);
    for e in entries {
        o.extend_from_slice(e);
    }
    o.push(255);
    let crc = crc64(0, &o);
    o.extend_from_slice(&crc.to_le_bytes());
    o
}

fn s(x: &str) -> Entry<'_> {
    Entry::Str(x.as_bytes())
}

fn fixture() -> (Vec<u8>, Vec<(&'static str, Vec<String>)>) {
    let long = "x".repeat(300);
    let mixed: Vec<Entry> = vec![
        s("a"),
        s("b"),
        Entry::Int(1),
        Entry::Int(300),
        s("hello world"),
        Entry::Int(-5),
        s(&long),
        Entry::Int(i64::MAX),
        Entry::Int(-8_388_608),
    ];
    let mixed_txt: Vec<String> = [
        "a",
        "b",
        "1",
        "300",
        "hello world",
        "-5",
        &long,
        "9223372036854775807",
        "-8388608",
    ]
    .iter()
    .map(|x| x.to_string())
    .collect();
    // A larger list as one ziplist (type 10): converts to a quicklist.
    let big: Vec<String> = (0..500).map(|i| format!("element-number-{i:04}")).collect();
    let big_entries: Vec<Entry> = big.iter().map(|x| s(x)).collect();
    // Quicklist v1 (type 14) with three ziplist nodes and one empty node.
    let n1: Vec<Entry> = (0..100).map(Entry::Int).collect();
    let n3: Vec<Entry> = vec![s("tail-a"), s("tail-b"), Entry::Int(77_777)];
    let ql_txt: Vec<String> = (0..100)
        .map(|i| i.to_string())
        .chain(["x".repeat(200)])
        .chain(["tail-a".into(), "tail-b".into(), "77777".into()])
        .collect();
    let x200 = "x".repeat(200);
    let n2 = [s(&x200)];
    // A node with more entries than a modern node can count (65535): split on load.
    let many: Vec<Entry> = (0..70_000).map(|i| Entry::Int(i % 1000)).collect();
    let many_txt: Vec<String> = (0..70_000).map(|i| (i % 1000).to_string()).collect();
    let mut entries = vec![
        body(10, b"zl:small", |o| {
            rdb_raw_string(o, &ziplist::build(&mixed))
        }),
        body(10, b"zl:big", |o| {
            rdb_raw_string(o, &ziplist::build(&big_entries))
        }),
        body(14, b"ql:v1", |o| {
            rdb_length(o, 4);
            for node in [
                ziplist::build(&n1),
                ziplist::build(&n2),
                ziplist::build(&[]),
                ziplist::build(&n3),
            ] {
                rdb_raw_string(o, &node);
            }
        }),
        body(14, b"ql:many", |o| {
            rdb_length(o, 1);
            rdb_raw_string(o, &ziplist::build(&many));
        }),
        body(14, b"ql:one", |o| {
            rdb_length(o, 1);
            rdb_raw_string(o, &ziplist::build(&[s("only"), Entry::Int(5)]));
        }),
        body(0, b"plain", |o| rdb_raw_string(o, b"value")),
        // An empty ziplist list is an empty key: skipped.
        body(10, b"zl:empty", |o| rdb_raw_string(o, &ziplist::build(&[]))),
    ];
    // An expiring list (EXPIRETIME_MS in the far future).
    let mut with_expire = vec![252];
    with_expire.extend_from_slice(&4_102_444_800_000i64.to_le_bytes());
    with_expire.extend(body(10, b"zl:ttl", |o| {
        rdb_raw_string(o, &ziplist::build(&[s("t1"), s("t2")]))
    }));
    entries.push(with_expire);
    let expect = vec![
        ("zl:small", mixed_txt),
        ("zl:big", big),
        ("ql:v1", ql_txt),
        ("ql:many", many_txt),
        ("zl:ttl", vec!["t1".into(), "t2".into()]),
        ("ql:one", vec!["only".into(), "5".into()]),
    ];
    (redis62_rdb(&entries), expect)
}

fn lrange(p: &Proc, key: &str) -> Vec<String> {
    let r = p.call(&[b"LRANGE", key.as_bytes(), b"0", b"-1"]);
    let mut out = Vec::new();
    let mut at = r.windows(2).position(|w| w == b"\r\n").unwrap() + 2;
    while at < r.len() {
        let nl = at + r[at..].windows(2).position(|w| w == b"\r\n").unwrap();
        let n: usize = std::str::from_utf8(&r[at + 1..nl])
            .unwrap()
            .parse()
            .unwrap();
        out.push(String::from_utf8_lossy(&r[nl + 2..nl + 2 + n]).into_owned());
        at = nl + 2 + n + 2;
    }
    out
}

#[test]
fn a_redis_62_dump_with_ziplist_lists_loads_at_startup() {
    let (rdb, expect) = fixture();
    let f = Proc::start(
        Path::new(env!("CARGO_BIN_EXE_server")),
        false,
        "startup",
        &rdb,
    );
    for (key, want) in &expect {
        assert_eq!(&lrange(&f, key), want, "{key}");
        assert_eq!(f.text(&["TYPE", key]), "+list\r\n");
    }
    assert_eq!(f.text(&["LLEN", "zl:small"]), ":9\r\n");
    // Type 10 stays a quicklist however small (rdb.c does not convert it); type 14 with one
    // small node is converted to a listpack.
    assert_eq!(
        f.text(&["OBJECT", "ENCODING", "zl:ttl"]),
        "$9\r\nquicklist\r\n"
    );
    assert_eq!(
        f.text(&["OBJECT", "ENCODING", "ql:one"]),
        "$8\r\nlistpack\r\n"
    );
    assert_eq!(
        f.text(&["OBJECT", "ENCODING", "zl:big"]),
        "$9\r\nquicklist\r\n"
    );
    assert_eq!(f.text(&["EXISTS", "zl:empty"]), ":0\r\n");
    assert_eq!(f.text(&["GET", "plain"]), "$5\r\nvalue\r\n");
    assert!(f.text(&["TTL", "zl:ttl"]).starts_with(":"));
    // The loaded lists behave like any other (the 70000-entry node was split into two).
    assert_eq!(f.text(&["LPUSH", "ql:many", "new"]), ":70001\r\n");
    assert_eq!(f.text(&["RPOP", "ql:v1"]), "$5\r\n77777\r\n");
    // A server restart through SAVE and reload keeps them (DEBUG RELOAD).
    let before = f.text(&["DEBUG", "DIGEST"]);
    assert_eq!(f.text(&["DEBUG", "RELOAD"]), "+OK\r\n");
    assert_eq!(f.text(&["DEBUG", "DIGEST"]), before);
}

#[test]
fn restore_accepts_ziplist_list_payloads() {
    let (rdb, _) = fixture();
    let f = Proc::start(
        Path::new(env!("CARGO_BIN_EXE_server")),
        false,
        "restore",
        &rdb,
    );
    // DUMP payload = type byte, body, 2-byte RDB version, CRC64 (a Redis 6.2 version: 9).
    let payload = |code: u8, f: &dyn Fn(&mut Vec<u8>)| {
        let mut o = vec![code];
        f(&mut o);
        o.extend_from_slice(&9u16.to_le_bytes());
        let crc = crc64(0, &o);
        o.extend_from_slice(&crc.to_le_bytes());
        o
    };
    let zl = ziplist::build(&[s("p"), Entry::Int(2), s("q")]);
    let p10 = payload(10, &|o| rdb_raw_string(o, &zl));
    assert_eq!(f.call(&[b"RESTORE", b"r10", b"0", &p10]), b"+OK\r\n");
    assert_eq!(lrange(&f, "r10"), ["p", "2", "q"]);
    let p14 = payload(14, &|o| {
        rdb_length(o, 2);
        rdb_raw_string(o, &zl);
        rdb_raw_string(o, &zl);
    });
    assert_eq!(f.call(&[b"RESTORE", b"r14", b"0", &p14]), b"+OK\r\n");
    assert_eq!(lrange(&f, "r14"), ["p", "2", "q", "p", "2", "q"]);
    // Hostile payloads are refused with an error and the server keeps running.
    let mut bad = zl.clone();
    bad[11] = 0xff; // first entry's prevlen byte -> not a valid chain
    for blob in [
        bad.clone(),
        zl[..zl.len() - 1].to_vec(),
        vec![],
        vec![0; 11],
    ] {
        let p = payload(10, &|o| rdb_raw_string(o, &blob));
        let r = f.call(&[b"RESTORE", b"bad", b"0", &p]);
        assert!(
            r.starts_with(b"-"),
            "{blob:?}: {}",
            String::from_utf8_lossy(&r)
        );
        let p = payload(14, &|o| {
            rdb_length(o, 1);
            rdb_raw_string(o, &blob);
        });
        let r = f.call(&[b"RESTORE", b"bad", b"0", &p]);
        // An empty blob is a bad node; the others fail validation.
        assert!(
            r.starts_with(b"-"),
            "{blob:?}: {}",
            String::from_utf8_lossy(&r)
        );
    }
    assert_eq!(f.text(&["EXISTS", "bad"]), ":0\r\n");
    assert_eq!(f.text(&["PING"]), "+PONG\r\n");
}

#[test]
fn a_corrupt_ziplist_in_a_startup_dump_stops_the_server_like_valkey() {
    let (rdb, _) = fixture();
    // Break the zlbytes of the first ziplist (type 10) and fix the CRC so only the ziplist check fails.
    let mut bad = redis62_rdb(&[body(10, b"k", |o| {
        let mut zl = ziplist::build(&[s("a"), s("b")]);
        zl[8] = 9; // zllen says 9, there are 2
        rdb_raw_string(o, &zl)
    })]);
    assert_ne!(bad, rdb);
    let port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let dir =
        Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("ziplist-bad-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("dump.rdb"), &bad).unwrap();
    bad.clear();
    let st = Command::new(env!("CARGO_BIN_EXE_server"))
        .args(["--port", &port.to_string(), "--dir"])
        .arg(&dir)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .unwrap();
    let _ = std::fs::remove_dir_all(&dir);
    assert!(!st.success(), "a corrupt dump must stop the server");
}

#[test]
fn valkey_loads_the_same_files_and_the_digests_match() {
    let Ok(valkey) = std::env::var("VALKEY_SERVER") else {
        eprintln!("VALKEY_SERVER not set: skipping the Valkey cross-check");
        return;
    };
    let mut files: Vec<(String, Vec<u8>)> = vec![("generated".into(), fixture().0)];
    if let Ok(dir) = std::env::var("ZIPLIST_FIXTURE_DIR") {
        let mut names: Vec<_> = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p.extension().is_some_and(|x| x == "rdb"))
            .collect();
        names.sort();
        for p in names {
            files.push((
                p.file_name().unwrap().to_string_lossy().into_owned(),
                std::fs::read(&p).unwrap(),
            ));
        }
    }
    for (name, rdb) in files {
        let f = Proc::start(Path::new(env!("CARGO_BIN_EXE_server")), false, "xf", &rdb);
        let v = Proc::start(Path::new(&valkey), true, "xv", &rdb);
        let (df, dv) = (f.text(&["DEBUG", "DIGEST"]), v.text(&["DEBUG", "DIGEST"]));
        let keys = |p: &Proc| p.text(&["DBSIZE"]);
        eprintln!(
            "{name}: dbsize ferro {} valkey {}; digest ferro {} valkey {}",
            keys(&f).trim(),
            keys(&v).trim(),
            df.trim(),
            dv.trim()
        );
        assert_eq!(keys(&f), keys(&v), "{name}");
        assert_ne!(
            dv,
            "+00000000000000000000000000000000000000000000000000000000000000000\r\n"
        );
        assert_eq!(df, dv, "{name}: DEBUG DIGEST");
        for k in ["zl:small", "zl:big", "ql:v1", "ql:many", "zl:ttl", "ql:one"] {
            assert_eq!(
                f.text(&["DEBUG", "DIGEST-VALUE", k]),
                v.text(&["DEBUG", "DIGEST-VALUE", k]),
                "{name} {k}"
            );
            assert_eq!(
                f.text(&["OBJECT", "ENCODING", k]),
                v.text(&["OBJECT", "ENCODING", k]),
                "{name} {k} encoding"
            );
        }
        drop(v);
    }
}

// dump.tcl: "RESTORE key with future RDB version, strict/relaxed version check" and the
// `DEBUG set-skip-checksum-validation` the corrupt-dump tests use.
#[test]
fn rdb_version_check_and_skip_checksum_validation_follow_valkey() {
    let f = Proc::start(
        Path::new(env!("CARGO_BIN_EXE_server")),
        false,
        "versioncheck",
        &redis62_rdb(&[]),
    );
    // "bar" as a string, RDB version 222, valid CRC64 (the payload dump.tcl uses).
    let future = b"\x00\x03bar\xde\x00\x0fYUza\xd3\xec\xe0";
    let wrong = b"DUMP payload version or checksum are wrong";
    let r = f.call(&[b"RESTORE", b"foo", b"0", future, b"REPLACE"]);
    assert!(String::from_utf8_lossy(&r).contains(&*String::from_utf8_lossy(wrong)));
    assert_eq!(
        f.text(&["CONFIG", "SET", "rdb-version-check", "relaxed"]),
        "+OK\r\n"
    );
    assert_eq!(
        f.call(&[b"RESTORE", b"foo", b"0", future, b"REPLACE"]),
        b"+OK\r\n"
    );
    assert_eq!(f.text(&["GET", "foo"]), "$3\r\nbar\r\n");
    assert_eq!(
        f.text(&["CONFIG", "SET", "rdb-version-check", "strict"]),
        "+OK\r\n"
    );
    assert!(
        f.text(&["CONFIG", "SET", "rdb-version-check", "bogus"])
            .starts_with('-')
    );
    // A bad CRC is refused until the checksum check is switched off; the version stays checked.
    let mut bad_crc = b"\x00\x03bar\x09\x00".to_vec();
    bad_crc.extend_from_slice(&[0u8; 8]);
    let r = f.call(&[b"RESTORE", b"crc", b"0", &bad_crc]);
    assert!(r.starts_with(b"-ERR DUMP payload version or checksum are wrong"));
    assert_eq!(
        f.text(&["DEBUG", "SET-SKIP-CHECKSUM-VALIDATION", "1"]),
        "+OK\r\n"
    );
    assert_eq!(f.call(&[b"RESTORE", b"crc", b"0", &bad_crc]), b"+OK\r\n");
    let r = f.call(&[b"RESTORE", b"v", b"0", future, b"REPLACE"]);
    assert!(r.starts_with(b"-ERR DUMP payload version"));
    assert_eq!(
        f.text(&["DEBUG", "SET-SKIP-CHECKSUM-VALIDATION", "0"]),
        "+OK\r\n"
    );
    assert!(
        f.call(&[b"RESTORE", b"crc2", b"0", &bad_crc])
            .starts_with(b"-ERR DUMP")
    );
}
