//! RDB file LZF for packed blobs: FerroKV saves with `rdbcompression` on and
//! off, Valkey 9.1.2 loads both files, and `DEBUG DIGEST` matches both ways.
//! Covers the P1-3a fix3 item 2: intset/listpack/hashtable sets, listpack and
//! hashtable hashes, and listpack/quicklist lists used to pass
//! `compress=false` on the file path (`rdb_save`), while C compresses them
//! whenever `rdbcompression yes` and the blob is above 20 bytes
//! (`rdbSaveObject` → `rdbSaveRawString`). Byte equality with Valkey's own
//! save is NOT asserted: Valkey's LZF table is uninitialised (`INIT_HTAB 0`),
//! so its compressed bytes are nondeterministic; the digest proves logical
//! equality and `valkey-check-rdb` proves file validity. `VALKEY_SERVER`
//! names a valkey-server 9.1.2 binary (and its version is asserted); without
//! it the cross-checks are skipped. Linux-only: the harness spawns real
//! servers, like the other cross-check files.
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
            .join(format!("rdbcomp-{name}-{}", std::process::id()));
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
    #[allow(clippy::too_many_arguments)]
    fn start_with_args(bin: &Path, name: &str, extra: &[&str]) -> Self {
        for _ in 0..10 {
            let port = TcpListener::bind("127.0.0.1:0")
                .unwrap()
                .local_addr()
                .unwrap()
                .port();
            let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
                .join(format!("rdbcomp-{name}-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();
            let mut cmd = Command::new(bin);
            cmd.args(["--port", &port.to_string(), "--dir"])
                .arg(&dir)
                .args(["--enable-debug-command", "yes"])
                .args(extra);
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
                    break;
                }
                if start.elapsed() > Duration::from_secs(30) {
                    break;
                }
                if TcpStream::connect(("127.0.0.1", port)).is_ok() {
                    break;
                }
                std::thread::sleep(Duration::from_millis(20));
            }
            let want = p.dir.to_str().unwrap().to_owned();
            if p.child.try_wait().unwrap().is_none()
                && p.text(&["CONFIG", "GET", "dir"]).contains(&want)
            {
                return p;
            }
        }
        panic!("server did not start on an uncontested port after 10 tries");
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

/// The shared logical dataset: every packed-blob class the file path used to
/// write uncompressed. Both sides must pick the packed encoding, or the
/// comparison is meaningless.
fn write_dataset(p: &Proc) {
    // intset set (int64s sharing high bytes: small and LZF-effective).
    // Member 195 is skipped: (1<<60)+195 holds byte 0xC3, which would trip
    // the no-LZF scan of the `off` file below (that scan must see no 0xC3
    // at all, so the dataset must not contain the byte as data either).
    let mut args: Vec<String> = vec!["SADD".into(), "sset".into()];
    for i in (0..300).filter(|i| *i != 195) {
        args.push(((1i64 << 60) + i).to_string());
    }
    let reply = p.text(&args.iter().map(String::as_str).collect::<Vec<_>>());
    assert!(reply.starts_with(":299"), "SADD sset: {reply:?}");
    // listpack set (100 repetitive members).
    let mut args: Vec<String> = vec!["SADD".into(), "lset".into()];
    for i in 0..100 {
        args.push(format!("member-{i:04}-aaaa"));
    }
    let reply = p.text(&args.iter().map(String::as_str).collect::<Vec<_>>());
    assert!(reply.starts_with(":100"), "SADD lset: {reply:?}");
    // hashtable set (600 string members: past the listpack limits).
    let mut args: Vec<String> = vec!["SADD".into(), "hset".into()];
    for i in 0..600 {
        args.push(format!("hset-member-{i:04}-zzzz"));
    }
    let reply = p.text(&args.iter().map(String::as_str).collect::<Vec<_>>());
    assert!(reply.starts_with(":600"), "SADD hset: {reply:?}");
    // listpack hash (20 small fields).
    let mut hargs: Vec<String> = vec!["HSET".into(), "lhash".into()];
    for i in 0..20 {
        hargs.push(format!("field-{i:03}-aaaa"));
        hargs.push(format!("value-{i:03}-bbbb"));
    }
    let reply = p.text(&hargs.iter().map(String::as_str).collect::<Vec<_>>());
    assert!(reply.starts_with(":20"), "HSET lhash: {reply:?}");
    // hashtable hash with big compressible values (600 fields: past the
    // listpack limits, each value ~90 repetitive bytes for the LZF path).
    let mut hargs: Vec<String> = vec!["HSET".into(), "hhash".into()];
    for i in 0..600 {
        hargs.push(format!("f{i}"));
        hargs.push(format!("value-{i:03}-{}", "b".repeat(80)));
    }
    let reply = p.text(&hargs.iter().map(String::as_str).collect::<Vec<_>>());
    assert!(reply.starts_with(":600"), "HSET hhash: {reply:?}");
    // listpack list (10 repetitive members).
    let mut args: Vec<String> = vec!["RPUSH".into(), "llist".into()];
    for i in 0..10 {
        args.push(format!("list-element-{i:02}-cccccccc"));
    }
    let reply = p.text(&args.iter().map(String::as_str).collect::<Vec<_>>());
    assert!(reply.starts_with(":10"), "RPUSH llist: {reply:?}");
    // quicklist list (9 x 4000B: multiple raw nodes, LZF-effective on save).
    let mut args: Vec<String> = vec!["RPUSH".into(), "qlist".into()];
    for _ in 0..9 {
        args.push("q".repeat(4000));
    }
    let reply = p.text(&args.iter().map(String::as_str).collect::<Vec<_>>());
    assert!(reply.starts_with(":9"), "RPUSH qlist: {reply:?}");
    for (key, enc) in [
        ("sset", "$6\r\nintset"),
        ("lset", "$8\r\nlistpack"),
        ("hset", "$9\r\nhashtable"),
        ("lhash", "$8\r\nlistpack"),
        ("hhash", "$9\r\nhashtable"),
        ("llist", "$8\r\nlistpack"),
        ("qlist", "$9\r\nquicklist"),
    ] {
        assert_eq!(
            p.text(&["OBJECT", "ENCODING", key]).trim(),
            enc,
            "{key} must stay {enc}"
        );
    }
}

/// `true` once this server reports itself as Valkey 9.1.2 (the pinned
/// reference): the oracle gate and these files compare against exactly it.
fn assert_valkey_912(p: &Proc, name: &str) {
    let info = p.text(&["INFO", "server"]);
    assert!(
        info.contains("valkey_version:9.1.2"),
        "{name} is not Valkey 9.1.2: {info:?}"
    );
}

fn check_rdb(path: &Path, valkey_bin: &str, what: &str) {
    let check = Path::new(valkey_bin).with_file_name("valkey-check-rdb");
    if !check.exists() {
        eprintln!("no valkey-check-rdb next to VALKEY_SERVER: skipping acceptance of {what}");
        return;
    }
    let out = Command::new(&check).arg(path).output().unwrap();
    assert!(
        out.status.success(),
        "valkey-check-rdb rejected {what}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

fn digests(p: &Proc) -> (String, String) {
    (p.text(&["DBSIZE"]), p.text(&["DEBUG", "DIGEST"]))
}

#[test]
fn ferro_saves_packed_blobs_valkey_loads_and_digests_match_both_modes() {
    let Ok(valkey) = std::env::var("VALKEY_SERVER") else {
        eprintln!("VALKEY_SERVER not set: skipping the Valkey cross-check");
        return;
    };
    let ferro = Proc::start(Path::new(env!("CARGO_BIN_EXE_server")), false, "cf", None);
    write_dataset(&ferro);
    // The file path reads the live config: on by default (C default).
    assert!(
        ferro
            .text(&["CONFIG", "GET", "rdbcompression"])
            .contains("yes"),
        "rdbcompression must default to yes"
    );
    let on = ferro.save_rdb();
    // Our LZF is deterministic (zeroed tables): the on-file must carry real
    // LZF blobs (0xC3). Valkey's own bytes are NOT compared: its LZF table is
    // uninitialised, so its output is nondeterministic.
    assert!(
        on.contains(&0xc3),
        "rdbcompression on must LZF packed blobs"
    );
    check_rdb(
        &ferro.dir.join("dump.rdb"),
        &valkey,
        "rdbcompression-on file",
    );
    let v_on = Proc::start(Path::new(&valkey), true, "cv-on", Some(&on));
    assert_valkey_912(&v_on, "VALKEY_SERVER");
    let (nf, df) = digests(&ferro);
    let (nv, dv) = digests(&v_on);
    eprintln!("on: dbsize ferro {nf:?} valkey {nv:?}; digest ferro {df:?} valkey {dv:?}");
    assert_eq!(nf, nv, "DBSIZE (on)");
    assert_ne!(
        dv,
        "+0000000000000000000000000000000000000000000000000000000000000000\r\n"
    );
    assert_eq!(df, dv, "DEBUG DIGEST (on)");
    drop(v_on);
    // Off: CONFIG SET takes effect on the next SAVE (the `yes` roundtrip also
    // proves the config now accepts both values, like C).
    assert!(
        ferro
            .text(&["CONFIG", "SET", "rdbcompression", "no"])
            .starts_with("+OK")
    );
    let off = ferro.save_rdb();
    // No LZF anywhere: strip the 9-byte EOF+CRC64 trailer first (the CRC is
    // arbitrary bytes and could contain 0xC3 by chance).
    assert!(
        !off[..off.len() - 9].contains(&0xc3),
        "rdbcompression off must write no LZF blobs"
    );
    assert!(
        off.len() > on.len(),
        "off file must exceed the LZFeed on file"
    );
    check_rdb(
        &ferro.dir.join("dump.rdb"),
        &valkey,
        "rdbcompression-off file",
    );
    let v_off = Proc::start(Path::new(&valkey), true, "cv-off", Some(&off));
    let (nv, dv) = digests(&v_off);
    eprintln!("off: dbsize ferro {nf:?} valkey {nv:?}; digest ferro {df:?} valkey {dv:?}");
    assert_eq!(nf, nv, "DBSIZE (off)");
    assert_eq!(df, dv, "DEBUG DIGEST (off)");
    drop(v_off);
    // Back on: the roundtrip through `yes`.
    assert!(
        ferro
            .text(&["CONFIG", "SET", "rdbcompression", "yes"])
            .starts_with("+OK")
    );
    let on2 = ferro.save_rdb();
    assert!(on2.contains(&0xc3), "rdbcompression yes must LZF again");
    check_rdb(
        &ferro.dir.join("dump.rdb"),
        &valkey,
        "rdbcompression-yes file",
    );
    let v_on2 = Proc::start(Path::new(&valkey), true, "cv-yes", Some(&on2));
    let (nv, dv) = digests(&v_on2);
    assert_eq!(nf, nv, "DBSIZE (yes)");
    assert_eq!(df, dv, "DEBUG DIGEST (yes)");
}

#[test]
fn rdbcompression_no_flag_disables_file_compression() {
    let Ok(valkey) = std::env::var("VALKEY_SERVER") else {
        eprintln!("VALKEY_SERVER not set: skipping the Valkey cross-check");
        return;
    };
    // `--rdbcompression no` must reach the config (it used to be validated
    // and then dropped, silently saving compressed files).
    let ferro = Proc::start_with_args(
        Path::new(env!("CARGO_BIN_EXE_server")),
        "cf-flag",
        &["--rdbcompression", "no"],
    );
    assert!(
        ferro
            .text(&["CONFIG", "GET", "rdbcompression"])
            .contains("no"),
        "CLI --rdbcompression no must stick"
    );
    write_dataset(&ferro);
    let off = ferro.save_rdb();
    assert!(
        !off[..off.len() - 9].contains(&0xc3),
        "CLI --rdbcompression no must write no LZF blobs"
    );
    check_rdb(&ferro.dir.join("dump.rdb"), &valkey, "CLI-flag off file");
    let v = Proc::start(Path::new(&valkey), true, "cv-flag", Some(&off));
    assert_valkey_912(&v, "VALKEY_SERVER");
    let (nf, df) = digests(&ferro);
    let (nv, dv) = digests(&v);
    assert_eq!(nf, nv, "DBSIZE (CLI flag)");
    assert_eq!(df, dv, "DEBUG DIGEST (CLI flag)");
}
