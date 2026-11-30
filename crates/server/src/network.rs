// Copyright (c) 2006-2020, Redis Ltd. All rights reserved.
// Copyright (c) 2024-present, Valkey contributors. All rights reserved.
use super::aof::{Aof, FsyncPolicy, Options};
use super::propagation;
use super::{
    Client, Decoder, Duration, Events, Instant, Interest, Poll, Server, TcpListener, Token,
};
use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::net::SocketAddr;

pub(super) const READ_BUFFER_SIZE: usize = 16 * 1024;
pub(super) const OUTPUT_BUFFER_LIMIT: usize = 1024 * 1024 * 1024;

pub(super) fn can_buffer_reply(queued: usize, incoming: usize, limit: usize) -> bool {
    queued
        .checked_add(incoming)
        .is_some_and(|total| total <= limit)
}

pub(super) fn read_once<R: Read>(reader: &mut R, buffer: &mut [u8]) -> io::Result<usize> {
    reader.read(buffer)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ClientInterest {
    Readable,
    ReadableWritable,
    Writable,
}

impl ClientInterest {
    fn mio(self) -> Interest {
        match self {
            Self::Readable => Interest::READABLE,
            Self::ReadableWritable => Interest::READABLE | Interest::WRITABLE,
            Self::Writable => Interest::WRITABLE,
        }
    }
}

fn client_interest(close_after_reply: bool, pending_output: bool) -> ClientInterest {
    if close_after_reply {
        ClientInterest::Writable
    } else if pending_output {
        ClientInterest::ReadableWritable
    } else {
        ClientInterest::Readable
    }
}

fn should_reregister(current: Option<ClientInterest>, desired: ClientInterest) -> bool {
    current != Some(desired)
}

/// Executes the commands buffered for `c` until the buffer runs dry, the client blocks or is
/// closing. Returns true when the connection must be closed (output limit exceeded).
///
/// After every command the keys it made ready are served (`processCommand` calls
/// `handleClientsBlockedOnKeys` after `call`).
fn run_commands(server: &mut Server, c: &mut Client) -> bool {
    let mut executed = 0usize;
    loop {
        // A blocked client's input is only buffered (`processInputBuffer`).
        if c.blocking.state.is_some() {
            return false;
        }
        if executed.is_multiple_of(16) {
            server.prefetch_pipeline(&c.decoder, c.db);
        }
        executed += 1;
        // A command postponed by CLIENT PAUSE runs before the buffered input.
        let next = match c.blocking.pending.take() {
            Some(cmd) => Ok(Some(cmd)),
            None => c.decoder.next_command(),
        };
        match next {
            Ok(Some(cmd)) => {
                let r = server.process_command(c, cmd);
                if !can_buffer_reply(c.output.len(), r.len(), OUTPUT_BUFFER_LIMIT) {
                    return true;
                }
                if !r.is_empty() {
                    let end = c.output.len() + r.len();
                    c.output.extend(r);
                    c.held.push((end, server.reply_tag()));
                }
                if server.blocked.has_ready_keys() {
                    server.handle_clients_blocked_on_keys();
                }
                if c.close_after_reply {
                    return false;
                }
            }
            Ok(None) => return false,
            Err(e) => {
                let mut r = vec![b'-'];
                if let Some(m) = e.wire_message() {
                    m.write_to(&mut r)
                } else {
                    r.extend(b"ERR Protocol error")
                }
                r.extend(b"\r\n");
                c.output.extend(r);
                c.held.push((c.output.len(), server.reply_tag()));
                c.close_after_reply = true;
                return false;
            }
        }
    }
}

/// Read one ready client to `WouldBlock` and run its commands.
/// port of valkey-9.1.2 networking.c:readQueryFromClient (the readable half).
fn read_and_run(server: &mut Server, c: &mut Client) -> bool {
    let mut buf = [0; READ_BUFFER_SIZE];
    loop {
        match read_once(
            c.socket.as_mut().expect("network clients have sockets"),
            &mut buf,
        ) {
            Ok(0) => return true,
            Ok(n) => {
                if c.decoder.push_commands(&buf[..n]).is_err() {
                    return true;
                }
                if run_commands(server, c) {
                    return true;
                }
                if c.close_after_reply {
                    break;
                }
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) => return true,
        }
    }
    false
}

/// Processes the buffered input of clients that were just unblocked.
///
/// port of valkey-9.1.2 blocked.c:processUnblockedClients
fn process_unblocked_clients(
    server: &mut Server,
    client_interests: &mut HashMap<usize, ClientInterest>,
) {
    while let Some(token) = server.blocked.unblocked.pop_front() {
        let Some(mut c) = server.clients.remove(&token) else {
            continue;
        };
        c.blocking.unblocked = false;
        if c.blocking.state.is_none() && !c.close_after_reply && run_commands(server, &mut c) {
            client_interests.remove(&token);
            if c.replica {
                server.replica_count = server.replica_count.saturating_sub(1);
            }
            server.client_disconnected(&mut c);
            continue;
        }
        server.clients.insert(token, c);
    }
}

pub(super) fn run() -> io::Result<()> {
    // port of valkey-9.1.2 server.c:setupSignalHandlers (installed before the
    // dataset load, like initServer).
    platform::signals::install();
    let mut addr: SocketAddr = "127.0.0.1:6379".parse().unwrap();
    let mut aof_options = Options::default();
    let mut appendonly = false;
    let mut dbfilename = String::from("dump.rdb");
    let mut protected_options: Vec<(String, String)> = Vec::new();
    let mut snapshot_slice_us = 20;
    let mut snapshot_min_duty_pct = 5;
    let mut snapshot_clone_attach = true;
    let mut snapshot_writer_cpu = None;
    let mut snapshot_reader_cpu = None;
    let mut hash_max_listpack_entries: Option<i64> = None;
    let mut hash_max_listpack_value: Option<i64> = None;
    // `--io-threads N` (config.c:standardConfig). FerroKV has no I/O threads:
    // only the truthful count 1 is accepted. Values outside Valkey's 1..=256
    // keep Valkey's parse/range wording; an in-range value above 1 is refused
    // because it could not be honoured.
    let mut io_threads: Option<Vec<u8>> = None;
    // `--save "900 1 ..."` / `--save ""` (config.c:setConfigSaveOption);
    // repeated `--save` accumulates, an empty one resets.
    let mut save_points: Option<Vec<(i64, i64)>> = None;
    // `--shutdown-on-sigint` / `--shutdown-on-sigterm` (config.c:standardConfig).
    let mut shutdown_on_sigint: Option<Vec<u8>> = None;
    let mut shutdown_on_sigterm: Option<Vec<u8>> = None;
    let mut it = std::env::args().skip(1).peekable();
    while let Some(a) = it.next() {
        match a.as_str() {
            "--bind" => {
                let host = it.next().unwrap_or_else(|| "127.0.0.1".into());
                addr = format!("{host}:{}", addr.port()).parse().unwrap_or(addr)
            }
            "--port" => {
                if let Some(p) = it.next().and_then(|x| x.parse().ok()) {
                    addr.set_port(p)
                }
            }
            "--dir" => {
                if let Some(path) = it.next() {
                    aof_options.dir = path.into();
                }
            }
            "--dbfilename" => {
                dbfilename = it.next().ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidInput, "dbfilename needs a value")
                })?;
                super::config::is_valid_dbfilename(dbfilename.as_bytes())
                    .map_err(|message| io::Error::new(io::ErrorKind::InvalidInput, message))?;
            }
            "--enable-debug-command" | "--enable-protected-configs" => {
                let value = it
                    .next()
                    .map(|v| v.to_ascii_lowercase())
                    .filter(|v| matches!(v.as_str(), "no" | "yes" | "local"));
                let Some(value) = value else {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!("{a} must be one of no, yes, local"),
                    ));
                };
                protected_options.push((a[2..].to_string(), value));
            }
            // port of valkey-9.1.2 config.c:standardConfig (loglevel)
            "--loglevel" => {
                let value = it.next().map(|v| v.to_ascii_lowercase()).filter(|v| {
                    matches!(
                        v.as_str(),
                        "debug" | "verbose" | "notice" | "warning" | "nothing"
                    )
                });
                let Some(value) = value else {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "loglevel must be one of debug, verbose, notice, warning, nothing",
                    ));
                };
                protected_options.push((a[2..].to_string(), value));
            }
            "--rdbcompression" => {
                if !it.next().is_some_and(|v| v.eq_ignore_ascii_case("no")) {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "rdbcompression only supports no",
                    ));
                }
                // Only `no` differs from the compiled-in default (`yes`): store
                // it so CONFIG GET and the RDB file encoder see it (previously
                // the flag was validated and then dropped).
                protected_options.push(("rdbcompression".to_string(), "no".to_string()));
            }
            "--rdbchecksum" => {
                if !it.next().is_some_and(|v| v.eq_ignore_ascii_case("yes")) {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "rdbchecksum must be yes",
                    ));
                }
            }
            "--snapshot-slice-us" => {
                let Some(value) = it
                    .next()
                    .and_then(|v| v.parse::<u64>().ok())
                    .filter(|v| *v > 0)
                else {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "invalid snapshot-slice-us",
                    ));
                };
                snapshot_slice_us = value;
            }
            // `--snapshot-clone-attach yes|no` (M8): the operator rollback for
            // the copy-on-write clone snapshot; `no` is the 2a-iii attach-off
            // path (no clones, the save still succeeds).
            "--snapshot-clone-attach" => {
                let Some(value) = it
                    .next()
                    .map(|v| v.to_ascii_lowercase())
                    .filter(|v| matches!(v.as_str(), "no" | "yes"))
                else {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "snapshot-clone-attach must be yes or no",
                    ));
                };
                snapshot_clone_attach = value == "yes";
            }
            "--snapshot-min-duty-pct" => {
                let Some(value) = it
                    .next()
                    .and_then(|v| v.parse::<u64>().ok())
                    .filter(|v| *v <= 100)
                else {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "invalid snapshot-min-duty-pct",
                    ));
                };
                snapshot_min_duty_pct = value;
            }
            // `--snapshot-writer-cpu N` pins the RDB writer thread (`snapshot-writer`) to CPU N;
            // in the `snapshot-thread` build it also pins the traversal thread
            // (`snapshot-traversal`) unless `--snapshot-reader-cpu` names another CPU.
            // Linux and Windows (processor group 0); a no-op elsewhere.
            "--snapshot-writer-cpu" => {
                let Some(value) = it.next().and_then(|v| v.parse::<usize>().ok()) else {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "invalid snapshot-writer-cpu",
                    ));
                };
                snapshot_writer_cpu = Some(value);
            }
            "--snapshot-reader-cpu" => {
                let Some(value) = it.next().and_then(|v| v.parse::<usize>().ok()) else {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "invalid snapshot-reader-cpu",
                    ));
                };
                snapshot_reader_cpu = Some(value);
            }
            "--appendonly" => {
                appendonly = it
                    .next()
                    .is_some_and(|value| value.eq_ignore_ascii_case("yes"));
            }
            "--appendfsync" => {
                let value = it.next().ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidInput, "appendfsync needs a value")
                })?;
                aof_options.fsync = FsyncPolicy::parse(value.as_bytes()).ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidInput, "invalid appendfsync")
                })?;
            }
            "--appenddirname" => {
                if let Some(value) = it.next() {
                    aof_options.dirname = value;
                }
            }
            "--appendfilename" => {
                if let Some(value) = it.next() {
                    aof_options.filename = value;
                }
            }
            #[cfg(feature = "negctl")]
            "--aof-test-disable-barrier" => {
                aof_options.barrier_disabled = it
                    .next()
                    .is_some_and(|value| value.eq_ignore_ascii_case("yes"));
            }
            "--aof-load-truncated" => {
                aof_options.load_truncated = it
                    .next()
                    .is_some_and(|value| value.eq_ignore_ascii_case("yes"));
            }
            "--aof-use-rdb-preamble"
                if !it
                    .next()
                    .is_some_and(|value| value.eq_ignore_ascii_case("no")) =>
            {
                return Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    "only AOF-format base files are supported",
                ));
            }
            "--aof-use-rdb-preamble" => {}
            // port of valkey-9.1.2 config.c (hash-max-listpack-entries/value, with
            // their hash-max-ziplist-* aliases): startup overrides for the RDB
            // load and conversion limits, applied to the keyspace below.
            "--hash-max-listpack-entries" | "--hash-max-ziplist-entries" => {
                let Some(value) = it
                    .next()
                    .and_then(|v| v.parse::<i64>().ok())
                    .filter(|v| *v >= 0)
                else {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "hash-max-listpack-entries must be a non-negative integer",
                    ));
                };
                hash_max_listpack_entries = Some(value);
            }
            "--hash-max-listpack-value" | "--hash-max-ziplist-value" => {
                let Some(value) = it
                    .next()
                    .and_then(|v| v.parse::<i64>().ok())
                    .filter(|v| *v >= 0)
                else {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "hash-max-listpack-value must be a non-negative integer",
                    ));
                };
                hash_max_listpack_value = Some(value);
            }
            "--io-threads" => {
                let Some(raw) = it.next() else {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "io-threads needs a value",
                    ));
                };
                let Some(value) = super::string2ll(raw.as_bytes()) else {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "argument couldn't be parsed into an integer",
                    ));
                };
                if !(1..=256).contains(&value) {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "argument must be between 1 and 256 inclusive",
                    ));
                }
                if value != 1 {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "FerroKV has no I/O threads; io-threads must be 1",
                    ));
                }
                io_threads = Some(value.to_string().into_bytes());
            }
            "--save" => {
                // server.c:7594-7609: `--save` followed by another `--flag`,
                // or `--save` at the end, is `save ""`; it does not consume
                // the next flag. Following non-flag words are value
                // arguments. `setConfigSaveOption` resets on the empty value
                // and appends otherwise, so repeated `--save` accumulates.
                let mut words: Vec<String> = Vec::new();
                if let Some(first) = it.next_if(|next| !next.starts_with("--")) {
                    words.push(first);
                    while let Some(next) = it.peek() {
                        if next.starts_with("--") {
                            break;
                        }
                        words.push(it.next().expect("peeked argument"));
                    }
                }
                let values: Vec<&[u8]> = words.iter().map(String::as_bytes).collect();
                let canonical = super::config::canonical_save_points_args(&values)
                    .map_err(|message| io::Error::new(io::ErrorKind::InvalidInput, message))?;
                let points = super::config::parse_save_points(&canonical)
                    .expect("canonical save points parse");
                if points.is_empty() {
                    save_points = Some(Vec::new());
                } else {
                    save_points.get_or_insert_with(Vec::new).extend(points);
                }
            }
            // The MULTI_ARG_CONFIG startup grammar: `--shutdown-on-sigterm
            // "nosave now"` and the word-separated
            // `--shutdown-on-sigterm nosave now` both work (server.c's
            // command-line-to-config-string path and config.c:
            // loadServerConfigFromString's MULTI_ARG_CONFIG branch). Note this
            // is not the CONFIG SET grammar: there a MULTI_ARG value is one
            // quoted argument (config.c:configSetCommand rejects odd argc).
            "--shutdown-on-sigint" | "--shutdown-on-sigterm" => {
                let mut value = it.next().ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidInput, format!("{a} needs a value"))
                })?;
                while let Some(next) = it.peek() {
                    if next.starts_with("--") {
                        break;
                    }
                    value.push(' ');
                    value.push_str(next);
                    it.next();
                }
                let canonical = super::config::canonical_shutdown_flags(value.as_bytes())
                    .map_err(|message| io::Error::new(io::ErrorKind::InvalidInput, message))?;
                if a == "--shutdown-on-sigint" {
                    shutdown_on_sigint = Some(canonical);
                } else {
                    shutdown_on_sigterm = Some(canonical);
                }
            }
            _ => {}
        }
    }
    let mut server = Server::new();
    server.snapshot_dir = aof_options.dir.clone();
    server.config.insert(
        b"dir".to_vec(),
        server
            .snapshot_dir
            .to_string_lossy()
            .into_owned()
            .into_bytes(),
    );
    for (name, value) in protected_options {
        server.config.insert(name.into_bytes(), value.into_bytes());
    }
    server
        .config
        .insert(b"dbfilename".to_vec(), dbfilename.into_bytes());
    if let Some(points) = save_points {
        server
            .config
            .insert(b"save".to_vec(), super::config::save_points_text(&points));
    }
    if let Some(value) = io_threads {
        server.config.insert(b"io-threads".to_vec(), value);
    }
    if let Some(value) = shutdown_on_sigint {
        server.config.insert(b"shutdown-on-sigint".to_vec(), value);
    }
    if let Some(value) = shutdown_on_sigterm {
        server.config.insert(b"shutdown-on-sigterm".to_vec(), value);
    }
    server.snapshot_slice_us = snapshot_slice_us;
    server.config.insert(
        b"snapshot-slice-us".to_vec(),
        snapshot_slice_us.to_string().into_bytes(),
    );
    server.snapshot_min_duty_pct = snapshot_min_duty_pct;
    server.config.insert(
        b"snapshot-min-duty-pct".to_vec(),
        snapshot_min_duty_pct.to_string().into_bytes(),
    );
    server.clone_attach = snapshot_clone_attach;
    server.config.insert(
        b"snapshot-clone-attach".to_vec(),
        if snapshot_clone_attach {
            b"yes".as_slice()
        } else {
            b"no".as_slice()
        }
        .to_vec(),
    );
    server.snapshot_writer_cpu = snapshot_writer_cpu;
    server.snapshot_reader_cpu = snapshot_reader_cpu;
    // Startup hash limits: the config map carries them for CONFIG GET, and the
    // keyspace uses them for conversions and RDB loads from now on.
    if let Some(n) = hash_max_listpack_entries {
        server.config.insert(
            b"hash-max-listpack-entries".to_vec(),
            n.to_string().into_bytes(),
        );
        keyspace::hash::set_max_listpack_entries(n);
    }
    if let Some(n) = hash_max_listpack_value {
        server.config.insert(
            b"hash-max-listpack-value".to_vec(),
            n.to_string().into_bytes(),
        );
        keyspace::hash::set_max_listpack_value(n);
    }
    server.port = addr.port();
    server.capture_propagation = false;
    for (name, value) in [
        (
            b"appendonly".as_slice(),
            if appendonly {
                b"yes".as_slice()
            } else {
                b"no".as_slice()
            },
        ),
        (
            b"appendfsync",
            match aof_options.fsync {
                FsyncPolicy::Always => b"always".as_slice(),
                FsyncPolicy::Everysec => b"everysec".as_slice(),
                FsyncPolicy::No => b"no".as_slice(),
            },
        ),
        (b"appenddirname", aof_options.dirname.as_bytes()),
        (b"appendfilename", aof_options.filename.as_bytes()),
        (
            b"aof-load-truncated",
            if aof_options.load_truncated {
                b"yes".as_slice()
            } else {
                b"no".as_slice()
            },
        ),
    ] {
        server.config.insert(name.to_vec(), value.to_vec());
    }
    if appendonly {
        server.aof = Some(Aof::open(&aof_options, &mut server)?);
    } else {
        server.load_startup_rdb()?;
    }
    // A signal that arrived during the synchronous load (or stopped it early)
    // is consumed here: `signal_during_load` forces NOSAVE, and a second SIGINT
    // is the immediate exit 1. The listener is never started in that case.
    if platform::signals::pending() != 0 {
        let sig = platform::signals::pending();
        let immediate = platform::signals::immediate_exit_requested();
        if let Some(code) = server.shutdown_on_signal(sig, immediate) {
            std::process::exit(code);
        }
    }
    let mut listener = TcpListener::bind(addr)?;
    let mut poll = Poll::new()?;
    poll.registry()
        .register(&mut listener, Token(0), Interest::READABLE)?;
    let mut events = Events::with_capacity(1024);
    let mut client_interests = HashMap::new();
    loop {
        // port of valkey-9.1.2 server.c:serverCron's `shutdown_asap` check: the
        // handler only set a flag; the shutdown itself happens here, on the
        // event-loop thread, so it can save and join the snapshot writer.
        if platform::signals::pending() != 0 {
            let sig = platform::signals::pending();
            let immediate = platform::signals::immediate_exit_requested();
            // `None` means a failed final save cancelled the shutdown
            // (server.c:finishShutdown's `error:` path): keep serving.
            if let Some(code) = server.shutdown_on_signal(sig, immediate) {
                std::process::exit(code);
            }
        }
        let mut poll_timeout = if server.snapshot_steps_inline() {
            Duration::ZERO
        } else if server.snapshot_active() {
            Duration::from_millis(1)
        } else {
            Duration::from_millis(100)
        };
        // Wake up for the earliest blocked-client deadline (a client times out once the clock
        // is past it, timeout.c:handleBlockedClientsTimeout).
        if let Some(deadline) = server.next_block_deadline() {
            let wait = (deadline - crate::unix_ms() + 1).max(0) as u64;
            poll_timeout = poll_timeout.min(Duration::from_millis(wait));
        }
        match poll.poll(&mut events, Some(poll_timeout)) {
            Ok(()) => {}
            // `poll(2)` is never restarted after a signal handler runs, so a
            // SIGTERM/SIGINT surfaces as EINTR. The loop head consumes it.
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        }
        // ADR-0010 (c) 4b: the iteration's active time starts when poll
        // returns (Valkey's `afterSleep` sets `server.el_start` there), so the
        // poll wait is excluded. `snapshot_tick` reads the previous iteration's
        // duration as `eventloop_last_iter_us` (the plain `T_last` for 4c).
        let iter_start = Instant::now();
        server.update_cached_time();
        let ready: Vec<_> = events
            .iter()
            .map(|e| (e.token(), e.is_readable(), e.is_writable()))
            .collect();
        let idle = ready.is_empty();
        for (token, rd, _) in ready {
            if token == Token(0) {
                loop {
                    match listener.accept() {
                        Ok((mut s, peer)) => {
                            let id = server.next_token;
                            server.next_token += 1;
                            let t = Token(id);
                            let _ = s.set_nodelay(true);
                            poll.registry().register(&mut s, t, Interest::READABLE)?;
                            client_interests.insert(id, ClientInterest::Readable);
                            server.clients.insert(
                                id,
                                Client {
                                    socket: Some(s),
                                    decoder: Decoder::default(),
                                    db: 0,
                                    output: Vec::new(),
                                    written: 0,
                                    held: Vec::new(),
                                    id: server.next_id,
                                    name: None,
                                    connected_at: crate::unix_ms() / 1000,
                                    last_interaction: crate::unix_ms() / 1000,
                                    resp: 2,
                                    lib_name: None,
                                    lib_ver: None,
                                    commands_processed: 0,
                                    last_command: "",
                                    replica: false,
                                    close_after_reply: false,
                                    transaction: None,
                                    transaction_dirty: false,
                                    multi_state: false,
                                    mstate_flags: 0,
                                    is_local: peer.ip().is_loopback(),
                                    blocking: super::blocked::ClientBlocking::with_token(id),
                                },
                            );
                            server.total_connections_received += 1;
                            server.next_id += 1
                        }
                        Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                        Err(e) => return Err(e),
                    }
                }
                continue;
            }
            let Some(mut c) = server.clients.remove(&token.0) else {
                continue;
            };
            let close = if rd && !c.close_after_reply {
                read_and_run(&mut server, &mut c)
            } else {
                false
            };
            if close {
                client_interests.remove(&token.0);
                if c.replica {
                    server.replica_count = server.replica_count.saturating_sub(1);
                }
                server.client_disconnected(&mut c);
                continue;
            }
            server.clients.insert(token.0, c);
        }

        // port of valkey-9.1.2 blocked.c:blockedBeforeSleep
        server.handle_blocked_clients_timeout();
        server.handle_clients_blocked_on_keys();
        process_unblocked_clients(&mut server, &mut client_interests);

        // Phase 3 ordering: consume every ready client, cross one durability
        // barrier, then release queued replies to all clients.
        server.durability();
        // ADR-0010 (c) 4b: whether a run was active when this iteration ran
        // its tick. The per-iteration (pump + capture) drain happens at the
        // loop tail, so expiry and rehash captures below land here too.
        let had_run = server.snapshot_active();
        server.snapshot_tick(idle);
        let client_tokens: Vec<_> = server.clients.keys().copied().collect();
        for id in client_tokens {
            let Some(mut c) = server.clients.remove(&id) else {
                continue;
            };
            let token = Token(id);
            let mut close = false;
            if !c.output.is_empty() {
                let release_end =
                    propagation::releasable_end(&c.held, server.fsynced_offset, c.written);
                while c.written < release_end {
                    match c
                        .socket
                        .as_mut()
                        .expect("network clients have sockets")
                        .write(&c.output[c.written..release_end])
                    {
                        Ok(0) => {
                            close = true;
                            break;
                        }
                        Ok(n) => c.written += n,
                        Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                        Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                        Err(_) => {
                            close = true;
                            break;
                        }
                    }
                }
            }
            c.held
                .retain(|(end, off)| *off > server.fsynced_offset || *end > c.written);
            if c.written == c.output.len() {
                c.output.clear();
                c.written = 0;
                c.held.clear()
            }
            if close || (c.close_after_reply && c.output.is_empty()) {
                client_interests.remove(&id);
                if c.replica {
                    server.replica_count = server.replica_count.saturating_sub(1);
                }
                server.client_disconnected(&mut c);
                continue;
            }
            let interest = client_interest(c.close_after_reply, !c.output.is_empty());
            let current = client_interests.get(&id).copied();
            if should_reregister(current, interest) {
                // Valkey 9.1.2 networking.c:3348-3385 installs the write
                // handler only when direct writes leave replies pending;
                // networking.c:3100-3107 removes it after the queue drains.
                poll.registry().reregister(
                    c.socket.as_mut().expect("network clients have sockets"),
                    token,
                    interest.mio(),
                )?;
                client_interests.insert(id, interest);
            }
            server.clients.insert(token.0, c);
        }
        if server.shutdown {
            server.finish_shutdown();
            return Ok(());
        }
        if (server.expire_time_limit_exit || server.expire_stale_ratio >= 0.25)
            && server.last_fast_expire.elapsed() >= Duration::from_millis(2)
        {
            // Valkey 9.1.2 server.c:beforeSleep runs the bounded fast
            // expire.c:activeExpireCycle between event-loop iterations.
            server.expire_cycle(false);
            server.last_fast_expire = Instant::now();
        }
        if server.last_slow_expire.elapsed() >= Duration::from_millis(100) {
            // Valkey 9.1.2 server.c:databasesCron runs slow expiry and
            // incrementally rehashes both key and expires indexes.
            server.expire_cycle(true);
            server.last_slow_expire = Instant::now();
            let started = Instant::now();
            for _ in 0..super::DB_COUNT {
                let remaining = 1_000u64.saturating_sub(started.elapsed().as_micros() as u64);
                if remaining == 0 {
                    break;
                }
                let i = server.rehash_db_cursor;
                server.rehash_db_cursor = (i + 1) % super::DB_COUNT;
                server
                    .store
                    .db(i as u32)
                    .expect("database index")
                    .rehash_microseconds(remaining);
            }
            // Valkey 9.1.2 server.c:serverCron samples the instantaneous
            // event-loop metrics every 100 ms; this is FerroKV's 100 ms cron.
            server.sample_instantaneous_metrics();
        }
        // ADR-0010 (c) 4b: one completed event-loop iteration. Recorded last so
        // the next `snapshot_tick` sees it as `T_last`.
        server.update_eventloop_metrics(iter_start.elapsed().as_micros() as u64);
        // Drain the per-iteration snapshot activity after every timed region
        // (tick pump, expiry, rehash, this iteration's commands).
        server.record_snapshot_iter_activity(had_run);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[test]
    fn read_once_never_reads_past_the_event_buffer() {
        let mut input = Cursor::new(b"one event".to_vec());
        let mut buffer = [0; 4];
        assert_eq!(read_once(&mut input, &mut buffer).unwrap(), 4);
        assert_eq!(&buffer, b"one ");
    }

    #[test]
    fn output_buffer_limit_rejects_growth_beyond_configured_cap() {
        assert!(can_buffer_reply(4, 4, 8));
        assert!(!can_buffer_reply(4, 5, 8));
        assert!(!can_buffer_reply(usize::MAX, 1, usize::MAX));
    }

    #[test]
    fn client_interest_changes_only_when_pending_write_state_changes() {
        assert_eq!(client_interest(false, false), ClientInterest::Readable);
        assert_eq!(
            client_interest(false, true),
            ClientInterest::ReadableWritable
        );
        assert_eq!(client_interest(true, true), ClientInterest::Writable);
        assert!(!should_reregister(
            Some(ClientInterest::ReadableWritable),
            ClientInterest::ReadableWritable
        ));
        assert!(should_reregister(
            Some(ClientInterest::Readable),
            ClientInterest::ReadableWritable
        ));
        assert!(should_reregister(
            Some(ClientInterest::ReadableWritable),
            ClientInterest::Readable
        ));
        assert!(should_reregister(None, ClientInterest::Readable));
    }
}
