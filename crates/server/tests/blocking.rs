//! Blocking list commands over real sockets against the server binary: fairness, timeouts,
//! CLIENT UNBLOCK, MULTI, disconnects and the INFO counters (works on Linux and Windows).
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
    fn start(name: &str) -> Self {
        Self::start_with(name, &[])
    }
    fn start_with(name: &str, extra: &[&str]) -> Self {
        let dir = std::path::Path::new(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("ferrokv-blocking-{name}-{}", std::process::id()));
        // The port probe (`bind(0)` then drop) races parallel test servers: another
        // test's server can take the port before ours binds, and then plain
        // `connect` happily reaches the stranger (e.g. a `DBSIZE` from the wrong
        // server). So after connecting, verify the listener is ours (`CONFIG GET
        // dir` must name this test's unique `--dir`); on a mismatch, or when our
        // child already exited (its bind lost), kill it and retry on a fresh port.
        // Bounded: 10 tries.
        for _ in 0..10 {
            std::fs::create_dir_all(&dir).unwrap();
            let port = {
                let l = TcpListener::bind("127.0.0.1:0").unwrap();
                l.local_addr().unwrap().port()
            };
            let child = Command::new(env!("CARGO_BIN_EXE_server"))
                .args(["--port", &port.to_string(), "--dir"])
                .arg(&dir)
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
            if server.is_ours(&dir) {
                return server;
            }
            // Not ours (or never came up): `server` drops here, which kills and
            // reaps the child and removes the dir; the next try recreates it.
        }
        panic!("server did not start on an uncontested port after 10 tries");
    }
    /// True when the listener on `self.port` is this test's server: it answers and
    /// `CONFIG GET dir` names this test's unique `--dir`. False when our child
    /// already exited (its bind lost the race) or a stranger answered.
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
    fn send(&mut self, args: &[&str]) {
        let mut out = format!("*{}\r\n", args.len()).into_bytes();
        for a in args {
            out.extend(format!("${}\r\n{}\r\n", a.len(), a).into_bytes());
        }
        self.s.write_all(&out).unwrap();
    }
    fn fill(&mut self) {
        let mut tmp = [0u8; 4096];
        let n = self.s.read(&mut tmp).expect("read (timed out?)");
        assert!(n > 0, "connection closed");
        self.buf.extend_from_slice(&tmp[..n]);
    }
    fn line(&mut self) -> String {
        loop {
            if let Some(p) = self.buf.windows(2).position(|w| w == b"\r\n") {
                let l = String::from_utf8_lossy(&self.buf[..p]).into_owned();
                self.buf.drain(..p + 2);
                return l;
            }
            self.fill();
        }
    }
    /// One reply flattened to text: arrays as `[a b]`, nil as `nil`.
    fn reply(&mut self) -> String {
        let l = self.line();
        match l.as_bytes()[0] {
            b'+' | b'-' | b':' => l,
            b'$' => {
                let n: i64 = l[1..].parse().unwrap();
                if n < 0 {
                    return "nil".into();
                }
                while self.buf.len() < n as usize + 2 {
                    self.fill();
                }
                let v = String::from_utf8_lossy(&self.buf[..n as usize]).into_owned();
                self.buf.drain(..n as usize + 2);
                v
            }
            b'*' => {
                let n: i64 = l[1..].parse().unwrap();
                if n < 0 {
                    return "nil".into();
                }
                let items: Vec<String> = (0..n).map(|_| self.reply()).collect();
                format!("[{}]", items.join(" "))
            }
            _ => panic!("bad reply {l}"),
        }
    }
    fn call(&mut self, args: &[&str]) -> String {
        self.send(args);
        self.reply()
    }
    fn nothing_pending(&mut self, wait_ms: u64) -> bool {
        self.s
            .set_read_timeout(Some(Duration::from_millis(wait_ms)))
            .unwrap();
        let mut tmp = [0u8; 16];
        let r = self.s.read(&mut tmp);
        self.s
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        matches!(r, Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock || e.kind() == std::io::ErrorKind::TimedOut)
    }
}

fn info_field(c: &mut Conn, name: &str) -> String {
    let text = c.call(&["INFO", "clients"]);
    text.lines()
        .find_map(|l| l.strip_prefix(&format!("{name}:")).map(str::to_owned))
        .unwrap_or_default()
}

fn wait_blocked(c: &mut Conn, n: &str) {
    let start = Instant::now();
    while info_field(c, "blocked_clients") != n {
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "blocked_clients never reached {n}"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

#[test]
fn blocked_clients_are_served_first_come_first_served() {
    let server = Server::start("fifo");
    let mut admin = server.client();
    let mut waiters: Vec<Conn> = (0..3).map(|_| server.client()).collect();
    for (i, w) in waiters.iter_mut().enumerate() {
        w.send(&["BLPOP", "k", "0"]);
        wait_blocked(&mut admin, &(i + 1).to_string());
    }
    assert_eq!(admin.call(&["RPUSH", "k", "a", "b", "c", "d"]), ":4");
    for (w, want) in waiters.iter_mut().zip(["a", "b", "c"]) {
        assert_eq!(w.reply(), format!("[k {want}]"));
    }
    assert_eq!(admin.call(&["LRANGE", "k", "0", "-1"]), "[d]");
    assert_eq!(info_field(&mut admin, "blocked_clients"), "0");
    assert_eq!(info_field(&mut admin, "total_blocking_keys"), "0");
    assert_eq!(info_field(&mut admin, "clients_in_timeout_table"), "0");
}

#[test]
fn a_pipelined_push_serves_before_the_next_command_runs() {
    let server = Server::start("batch");
    let mut admin = server.client();
    let mut waiter = server.client();
    waiter.send(&["BLPOP", "k", "0"]);
    wait_blocked(&mut admin, "1");
    // RPUSH a then LPUSH b in one batch: the waiter is served after the first command.
    admin.send(&["RPUSH", "k", "a"]);
    admin.send(&["LPUSH", "k", "b"]);
    assert_eq!(admin.reply(), ":1");
    assert_eq!(admin.reply(), ":1");
    assert_eq!(waiter.reply(), "[k a]");
    assert_eq!(admin.call(&["LRANGE", "k", "0", "-1"]), "[b]");
}

#[test]
fn timeouts_fire_close_to_their_deadline_and_zero_blocks_forever() {
    let server = Server::start("timeout");
    let mut admin = server.client();
    let mut c = server.client();
    let start = Instant::now();
    assert_eq!(c.call(&["BLPOP", "k", "0.1"]), "nil");
    let took = start.elapsed();
    assert!(took >= Duration::from_millis(95), "{took:?}");
    assert!(took < Duration::from_millis(400), "{took:?}");
    let mut forever = server.client();
    forever.send(&["BRPOP", "k", "0"]);
    wait_blocked(&mut admin, "1");
    assert!(forever.nothing_pending(300));
    assert_eq!(info_field(&mut admin, "clients_in_timeout_table"), "0");
    assert_eq!(admin.call(&["LPUSH", "k", "x"]), ":1");
    assert_eq!(forever.reply(), "[k x]");
    // Timeout errors.
    assert_eq!(c.call(&["BLPOP", "k", "-1"]), "-ERR timeout is negative");
    assert_eq!(
        c.call(&["BLPOP", "k", "abc"]),
        "-ERR timeout is not a float or out of range"
    );
    assert_eq!(
        c.call(&["BLPOP", "k", "1e30"]),
        "-ERR timeout is out of range"
    );
}

#[test]
fn client_unblock_times_out_or_errors_the_target() {
    let server = Server::start("unblock");
    let mut admin = server.client();
    let mut a = server.client();
    let mut b = server.client();
    let id_a = a.call(&["CLIENT", "ID"])[1..].to_owned();
    let id_b = b.call(&["CLIENT", "ID"])[1..].to_owned();
    a.send(&["BLPOP", "k", "0"]);
    b.send(&["BLMPOP", "0", "1", "k", "LEFT"]);
    wait_blocked(&mut admin, "2");
    let list = admin.call(&["CLIENT", "LIST"]);
    assert!(
        list.lines()
            .any(|l| l.contains(&format!("id={id_a} ")) && l.contains("flags=b ")),
        "{list}"
    );
    assert_eq!(admin.call(&["CLIENT", "UNBLOCK", &id_a]), ":1");
    assert_eq!(a.reply(), "nil");
    assert_eq!(admin.call(&["CLIENT", "UNBLOCK", &id_b, "ERROR"]), ":1");
    assert_eq!(b.reply(), "-UNBLOCKED client unblocked via CLIENT UNBLOCK");
    assert_eq!(admin.call(&["CLIENT", "UNBLOCK", &id_a]), ":0");
    assert_eq!(
        admin.call(&["CLIENT", "UNBLOCK", &id_a, "BAD"]),
        "-ERR CLIENT UNBLOCK reason should be TIMEOUT or ERROR"
    );
    // An unblocked client keeps working.
    assert_eq!(a.call(&["PING"]), "+PONG");
    assert_eq!(info_field(&mut admin, "blocked_clients"), "0");
}

#[test]
fn blocking_commands_inside_multi_do_not_block() {
    let server = Server::start("multi");
    let mut c = server.client();
    assert_eq!(c.call(&["MULTI"]), "+OK");
    assert_eq!(c.call(&["BLPOP", "k", "0"]), "+QUEUED");
    assert_eq!(
        c.call(&["BLMOVE", "k", "d", "LEFT", "LEFT", "0"]),
        "+QUEUED"
    );
    assert_eq!(c.call(&["BRPOPLPUSH", "k", "d", "0"]), "+QUEUED");
    assert_eq!(c.call(&["BLMPOP", "0", "1", "k", "LEFT"]), "+QUEUED");
    assert_eq!(c.call(&["EXEC"]), "[nil nil nil nil]");
    assert_eq!(c.call(&["RPUSH", "k", "1"]), ":1");
    assert_eq!(c.call(&["MULTI"]), "+OK");
    assert_eq!(c.call(&["BLPOP", "k", "0"]), "+QUEUED");
    assert_eq!(c.call(&["EXEC"]), "[[k 1]]");
}

#[test]
fn a_disconnected_blocked_client_leaves_nothing_behind() {
    let server = Server::start("disconnect");
    let mut admin = server.client();
    {
        let mut c = server.client();
        c.send(&["BLPOP", "k", "30"]);
        wait_blocked(&mut admin, "1");
        assert_eq!(info_field(&mut admin, "clients_in_timeout_table"), "1");
        assert_eq!(info_field(&mut admin, "total_blocking_keys"), "1");
    }
    wait_blocked(&mut admin, "0");
    assert_eq!(info_field(&mut admin, "clients_in_timeout_table"), "0");
    assert_eq!(info_field(&mut admin, "total_blocking_keys"), "0");
    // The element stays in the list: nobody was served.
    assert_eq!(admin.call(&["RPUSH", "k", "v"]), ":1");
    assert_eq!(admin.call(&["LLEN", "k"]), ":1");
}

#[test]
fn blmove_serves_a_chain_of_waiters_and_replicates_as_lmove() {
    let server = Server::start("chain");
    let mut admin = server.client();
    let mut mover = server.client();
    let mut tail = server.client();
    tail.send(&["BLPOP", "dst", "0"]);
    mover.send(&["BLMOVE", "src", "dst", "LEFT", "LEFT", "0"]);
    wait_blocked(&mut admin, "2");
    assert_eq!(admin.call(&["RPUSH", "src", "x"]), ":1");
    assert_eq!(mover.reply(), "x");
    assert_eq!(tail.reply(), "[dst x]");
    assert_eq!(admin.call(&["EXISTS", "src", "dst"]), ":0");
}

#[test]
fn wrong_type_and_type_changes_keep_clients_blocked() {
    let server = Server::start("types");
    let mut admin = server.client();
    let mut c = server.client();
    assert_eq!(admin.call(&["SET", "s", "v"]), "+OK");
    assert_eq!(
        c.call(&["BLPOP", "s", "0"]),
        "-WRONGTYPE Operation against a key holding the wrong kind of value"
    );
    c.send(&["BLPOP", "k", "0"]);
    wait_blocked(&mut admin, "1");
    // A string at the key does not serve the client, nor does FLUSHALL or DEL wake it.
    assert_eq!(admin.call(&["SET", "k", "str"]), "+OK");
    assert_eq!(admin.call(&["FLUSHALL"]), "+OK");
    assert_eq!(admin.call(&["DEL", "k"]), ":0");
    assert!(c.nothing_pending(100));
    assert_eq!(info_field(&mut admin, "blocked_clients"), "1");
    assert_eq!(admin.call(&["RPUSH", "other", "v"]), ":1");
    assert_eq!(admin.call(&["RENAME", "other", "k"]), "+OK");
    assert_eq!(c.reply(), "[k v]");
}

#[test]
fn commands_pipelined_behind_a_blocking_command_wait_for_its_reply() {
    let server = Server::start("pipeline");
    let mut admin = server.client();
    let mut c = server.client();
    c.send(&["BLPOP", "k", "0"]);
    c.send(&["PING"]);
    c.send(&["BLPOP", "k", "0"]);
    wait_blocked(&mut admin, "1");
    assert!(c.nothing_pending(100));
    assert_eq!(admin.call(&["RPUSH", "k", "1", "2"]), ":2");
    assert_eq!(c.reply(), "[k 1]");
    assert_eq!(c.reply(), "+PONG");
    assert_eq!(c.reply(), "[k 2]");
}

#[test]
fn a_blocking_command_postponed_by_client_pause_blocks_after_the_unpause() {
    let server = Server::start("pause");
    let mut admin = server.client();
    let mut c = server.client();
    assert_eq!(admin.call(&["CLIENT", "PAUSE", "100000", "WRITE"]), "+OK");
    c.send(&["BLPOP", "k", "0.3"]);
    wait_blocked(&mut admin, "1");
    assert_eq!(info_field(&mut admin, "total_blocking_keys"), "0");
    assert_eq!(admin.call(&["CLIENT", "UNPAUSE"]), "+OK");
    // Re-executed after the unpause: it now waits on the key, then times out.
    assert_eq!(c.reply(), "nil");
}

#[test]
fn watch_aborts_exec_when_a_blocked_client_is_served_into_the_key() {
    let server = Server::start("watch");
    let mut admin = server.client();
    let mut mover = server.client();
    let mut watcher = server.client();
    mover.send(&["BRPOPLPUSH", "src", "dst", "0"]);
    wait_blocked(&mut admin, "1");
    assert_eq!(watcher.call(&["WATCH", "dst"]), "+OK");
    assert_eq!(admin.call(&["RPUSH", "src", "x"]), ":1");
    assert_eq!(mover.reply(), "x");
    assert_eq!(watcher.call(&["MULTI"]), "+OK");
    assert_eq!(watcher.call(&["PING"]), "+QUEUED");
    assert_eq!(watcher.call(&["EXEC"]), "nil");
}

#[test]
fn debug_reload_with_a_client_postponed_by_pause_does_not_crash() {
    // A postponed client is in the blocked table but has no key list; the post-load scan of
    // ready keys must not index the (never-built) per-database tables.
    let server = Server::start_with("pause-reload", &["--enable-debug-command", "yes"]);
    let mut admin = server.client();
    let mut c = server.client();
    assert_eq!(admin.call(&["CLIENT", "PAUSE", "5000", "WRITE"]), "+OK");
    c.send(&["LPUSH", "k", "v"]);
    wait_blocked(&mut admin, "1");
    assert_eq!(admin.call(&["DEBUG", "RELOAD"]), "+OK");
    assert_eq!(admin.call(&["CLIENT", "UNPAUSE"]), "+OK");
    assert_eq!(c.reply(), ":1");
    assert_eq!(admin.call(&["LRANGE", "k", "0", "-1"]), "[v]");
}

#[test]
fn client_pause_zero_pauses_nothing() {
    // The end time 0 is not in the future: Valkey's updatePausedActions clears it at once.
    let server = Server::start("pause-zero");
    let mut admin = server.client();
    let mut c = server.client();
    assert_eq!(admin.call(&["CLIENT", "PAUSE", "0", "WRITE"]), "+OK");
    assert_eq!(c.call(&["SET", "x", "1"]), "+OK");
    assert_eq!(info_field(&mut admin, "paused_actions"), "none");
    assert_eq!(info_field(&mut admin, "paused_timeout_milliseconds"), "0");
    assert_eq!(admin.call(&["CLIENT", "PAUSE", "0", "ALL"]), "+OK");
    assert_eq!(c.call(&["GET", "x"]), "1");
}

#[test]
fn info_reports_the_remaining_pause_time() {
    let server = Server::start("pause-info");
    let mut admin = server.client();
    assert_eq!(admin.call(&["CLIENT", "PAUSE", "60000", "WRITE"]), "+OK");
    assert_eq!(info_field(&mut admin, "paused_actions"), "write");
    let left: i64 = info_field(&mut admin, "paused_timeout_milliseconds")
        .parse()
        .unwrap();
    assert!(left > 50_000 && left <= 60_000, "{left}");
    assert_eq!(admin.call(&["CLIENT", "UNPAUSE"]), "+OK");
}

fn debug_server(name: &str) -> Server {
    Server::start_with(name, &["--enable-debug-command", "yes"])
}

/// Sets `x` with a 1 ms ttl, lets it go stale and keeps active expiry off, so the key is
/// logically expired but still in the keyspace.
fn make_stale(c: &mut Conn, key: &str) {
    assert_eq!(c.call(&["DEBUG", "SET-ACTIVE-EXPIRE", "0"]), "+OK");
    assert_eq!(c.call(&["SET", key, "foo", "PX", "1"]), "+OK");
    std::thread::sleep(Duration::from_millis(5));
}

#[test]
fn watching_a_stale_key_does_not_fail_exec_when_it_is_lazily_deleted() {
    // multi.tcl "Delete WATCHed stale keys should not fail EXEC"
    let server = debug_server("watch-lazy");
    let mut c = server.client();
    make_stale(&mut c, "x");
    assert_eq!(c.call(&["WATCH", "x"]), "+OK");
    assert_eq!(c.call(&["EXISTS", "x"]), ":0");
    assert_eq!(c.call(&["MULTI"]), "+OK");
    assert_eq!(c.call(&["PING"]), "+QUEUED");
    assert_eq!(c.call(&["EXEC"]), "[+PONG]");
}

#[test]
fn flushdb_while_watching_a_stale_key_does_not_fail_exec() {
    // multi.tcl "FLUSHDB while watching stale keys should not fail EXEC"
    let server = debug_server("watch-flush");
    let mut c = server.client();
    make_stale(&mut c, "x");
    assert_eq!(c.call(&["WATCH", "x"]), "+OK");
    assert_eq!(c.call(&["FLUSHDB"]), "+OK");
    assert_eq!(c.call(&["MULTI"]), "+OK");
    assert_eq!(c.call(&["PING"]), "+QUEUED");
    assert_eq!(c.call(&["EXEC"]), "[+PONG]");
}

#[test]
fn swapdb_does_not_touch_watched_stale_keys_but_touches_live_ones() {
    // multi.tcl "SWAPDB does not touch watched stale keys" and the non-existing variant
    let server = debug_server("watch-swap");
    let mut c = server.client();
    assert_eq!(c.call(&["SELECT", "1"]), "+OK");
    make_stale(&mut c, "x");
    assert_eq!(c.call(&["WATCH", "x"]), "+OK");
    assert_eq!(c.call(&["SWAPDB", "0", "1"]), "+OK"); // stale key replaced with no key
    assert_eq!(c.call(&["MULTI"]), "+OK");
    assert_eq!(c.call(&["PING"]), "+QUEUED");
    assert_eq!(c.call(&["EXEC"]), "[+PONG]");
    // A missing key replaced with a stale key is no change either.
    assert_eq!(c.call(&["FLUSHALL"]), "+OK");
    assert_eq!(c.call(&["SELECT", "0"]), "+OK");
    make_stale(&mut c, "x");
    assert_eq!(c.call(&["SELECT", "1"]), "+OK");
    assert_eq!(c.call(&["WATCH", "x"]), "+OK");
    assert_eq!(c.call(&["SWAPDB", "0", "1"]), "+OK");
    assert_eq!(c.call(&["MULTI"]), "+OK");
    assert_eq!(c.call(&["PING"]), "+QUEUED");
    assert_eq!(c.call(&["EXEC"]), "[+PONG]");
    // A live key replaced by another key still aborts the transaction.
    assert_eq!(c.call(&["FLUSHALL"]), "+OK");
    assert_eq!(c.call(&["SELECT", "0"]), "+OK");
    assert_eq!(c.call(&["SET", "y", "1"]), "+OK");
    assert_eq!(c.call(&["WATCH", "y"]), "+OK");
    assert_eq!(c.call(&["SWAPDB", "0", "1"]), "+OK");
    assert_eq!(c.call(&["MULTI"]), "+OK");
    assert_eq!(c.call(&["PING"]), "+QUEUED");
    assert_eq!(c.call(&["EXEC"]), "nil");
}

fn client_list_line(c: &mut Conn, id: &str) -> String {
    let all = c.call(&["CLIENT", "LIST"]);
    all.lines()
        .find(|l| l.starts_with(&format!("id={id} ")))
        .unwrap_or_default()
        .to_owned()
}

#[test]
fn a_touched_watcher_drops_its_watches_and_shows_the_d_flag_until_exec() {
    let server = Server::start("watch-dirty");
    let mut admin = server.client();
    let mut w = server.client();
    let id = w.call(&["CLIENT", "ID"]).trim_start_matches(':').to_owned();
    assert_eq!(w.call(&["WATCH", "a", "b"]), "+OK");
    assert_eq!(info_field(&mut admin, "watching_clients"), "1");
    assert_eq!(info_field(&mut admin, "total_watched_keys"), "2");
    assert!(client_list_line(&mut admin, &id).contains(" watch=2 "));
    assert_eq!(admin.call(&["SET", "a", "1"]), "+OK");
    // multi.c:touchWatchedKey unwatches every key of the touched client.
    assert_eq!(info_field(&mut admin, "watching_clients"), "0");
    assert_eq!(info_field(&mut admin, "total_watched_keys"), "0");
    let line = client_list_line(&mut admin, &id);
    assert!(
        line.contains(" flags=d ") && line.contains(" watch=0 "),
        "{line}"
    );
    assert_eq!(w.call(&["MULTI"]), "+OK");
    assert_eq!(w.call(&["EXEC"]), "nil");
    assert!(client_list_line(&mut admin, &id).contains(" flags=N "));
}

#[test]
fn watch_inside_multi_is_a_rejected_call() {
    let server = Server::start("watch-rejected");
    let mut c = server.client();
    assert_eq!(c.call(&["MULTI"]), "+OK");
    assert_eq!(
        c.call(&["WATCH", "k"]),
        "-ERR Command 'watch' not allowed inside a transaction"
    );
    assert_eq!(
        c.call(&["MULTI"]),
        "-ERR Command 'multi' not allowed inside a transaction"
    );
    assert!(c.call(&["EXEC"]).starts_with("-EXECABORT"));
    let stats = c.call(&["INFO", "commandstats"]);
    assert!(
        stats.contains(
            "cmdstat_watch:calls=0,usec=0,usec_per_call=0.00,rejected_calls=1,failed_calls=0"
        ),
        "{stats}"
    );
}

#[test]
fn client_pause_write_pauses_active_and_lazy_expiry() {
    // expire.c:463 and 1029: nothing is deleted (or propagated) while the pause lasts.
    let server = Server::start("pause-expiry");
    let mut admin = server.client();
    assert_eq!(admin.call(&["SET", "x", "v", "PX", "50"]), "+OK");
    assert_eq!(admin.call(&["CLIENT", "PAUSE", "60000", "WRITE"]), "+OK");
    std::thread::sleep(Duration::from_millis(400));
    // The key reads as missing (lazy path) but is still in the keyspace, and the active cycle
    // did not touch it.
    assert_eq!(admin.call(&["GET", "x"]), "nil");
    assert_eq!(admin.call(&["DBSIZE"]), ":1");
    let stats = admin.call(&["INFO", "stats"]);
    assert!(stats.contains("expired_keys:0\r\n"), "{stats}");
    assert_eq!(admin.call(&["CLIENT", "UNPAUSE"]), "+OK");
    let start = Instant::now();
    while admin.call(&["DBSIZE"]) != ":0" {
        assert!(start.elapsed() < Duration::from_secs(5), "never expired");
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn client_no_touch_stops_reads_from_refreshing_the_idle_time() {
    let server = Server::start("no-touch");
    let mut admin = server.client();
    let mut c = server.client();
    assert_eq!(admin.call(&["SET", "s", "v"]), "+OK");
    assert_eq!(admin.call(&["RPUSH", "l", "a"]), ":1");
    std::thread::sleep(Duration::from_millis(2100));
    assert_eq!(c.call(&["CLIENT", "NO-TOUCH", "ON"]), "+OK");
    assert_eq!(c.call(&["GET", "s"]), "v");
    assert_eq!(c.call(&["LRANGE", "l", "0", "-1"]), "[a]");
    let idle = |admin: &mut Conn, k: &str| -> i64 {
        admin
            .call(&["OBJECT", "IDLETIME", k])
            .trim_start_matches(':')
            .parse()
            .unwrap()
    };
    assert!(idle(&mut admin, "s") >= 2);
    assert!(idle(&mut admin, "l") >= 2);
    // Control: without NO-TOUCH the same reads refresh the key.
    assert_eq!(c.call(&["CLIENT", "NO-TOUCH", "OFF"]), "+OK");
    assert_eq!(c.call(&["GET", "s"]), "v");
    assert_eq!(c.call(&["LRANGE", "l", "0", "-1"]), "[a]");
    // The LRU clock has 1 s resolution, so a second boundary between the GET and OBJECT
    // IDLETIME reads 1 (seen under the parallel jemalloc nextest run); still below the >= 2
    // the NO-TOUCH half proved.
    assert!(idle(&mut admin, "s") <= 1);
    assert!(idle(&mut admin, "l") <= 1);
}

#[test]
fn sort_forms_that_are_not_ported_say_so_and_out_of_range_scores_are_rejected() {
    let server = Server::start("sort");
    let mut c = server.client();
    assert_eq!(c.call(&["RPUSH", "l", "3", "1", "2"]), ":3");
    let unsupported = "-ERR SORT with BY or GET, or on a set or sorted set, is not supported yet";
    assert_eq!(c.call(&["SORT", "l", "BY", "w_*"]), unsupported);
    assert_eq!(c.call(&["SORT", "l", "GET", "#"]), unsupported);
    assert_eq!(c.call(&["SORT", "l", "BY"]), "-ERR syntax error");
    assert_eq!(c.call(&["SADD", "s", "b", "a"]), ":2");
    assert_eq!(c.call(&["SORT", "s", "ALPHA"]), unsupported);
    assert_eq!(c.call(&["SORT", "l"]), "[1 2 3]");
    // sort.c: strtod ERANGE is "can't be converted into double"; the literal inf is fine.
    let range = "-ERR One or more scores can't be converted into double";
    assert_eq!(c.call(&["RPUSH", "big", "1e400"]), ":1");
    assert_eq!(c.call(&["SORT", "big"]), range);
    assert_eq!(c.call(&["RPUSH", "tiny", "1e-400"]), ":1");
    assert_eq!(c.call(&["SORT", "tiny"]), range);
    assert_eq!(c.call(&["RPUSH", "ok", "inf", "-1e300", "0e-400"]), ":3");
    assert_eq!(c.call(&["SORT", "ok"]), "[-1e300 0e-400 inf]");
}
