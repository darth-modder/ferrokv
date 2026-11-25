//! End-to-end tests against an in-process synthetic RESP server.

use loadgen::{Mode, RunConfig, Spec, run};
use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

type Delay = Arc<dyn Fn(usize, usize) -> Duration + Send + Sync>;

fn spawn_server(connections: usize, delay: Delay) -> (String, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind synthetic server");
    let addr = listener.local_addr().unwrap().to_string();
    let handle = thread::spawn(move || {
        let mut joins = Vec::new();
        for index in 0..connections {
            let (stream, _) = listener.accept().expect("accept");
            let delay = Arc::clone(&delay);
            joins.push(thread::spawn(move || serve(stream, index, delay)));
        }
        for join in joins {
            let _ = join.join();
        }
    });
    (addr, handle)
}

fn serve(mut stream: TcpStream, connection: usize, delay: Delay) {
    let read_side = stream.try_clone().expect("clone stream");
    let mut reader = BufReader::new(read_side);
    let mut request = 0usize;
    while let Ok(Some(args)) = read_command(&mut reader) {
        let wait = delay(connection, request);
        if !wait.is_zero() {
            thread::sleep(wait);
        }
        request += 1;
        let name = String::from_utf8_lossy(&args[0]).to_ascii_uppercase();
        let reply: &[u8] = if name == "HGET" {
            b"$8\r\nabcdefgh\r\n"
        } else if name == "SISMEMBER" {
            b":1\r\n"
        } else {
            b":0\r\n"
        };
        if stream.write_all(reply).is_err() {
            break;
        }
    }
}

/// Read one RESP array-of-bulk-strings command; `Ok(None)` on a clean EOF.
fn read_command<R: BufRead>(r: &mut R) -> std::io::Result<Option<Vec<Vec<u8>>>> {
    let mut line = Vec::new();
    if r.read_until(b'\n', &mut line)? == 0 {
        return Ok(None);
    }
    let text = String::from_utf8_lossy(&line);
    let text = text.trim_end();
    let count: usize = text
        .strip_prefix('*')
        .and_then(|n| n.parse().ok())
        .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidData, "not an array"))?;
    let mut args = Vec::with_capacity(count);
    for _ in 0..count {
        let mut header = Vec::new();
        r.read_until(b'\n', &mut header)?;
        let header = String::from_utf8_lossy(&header);
        let len: usize = header
            .trim_end()
            .strip_prefix('$')
            .and_then(|n| n.parse().ok())
            .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidData, "not a bulk"))?;
        let mut buf = vec![0u8; len + 2];
        r.read_exact(&mut buf)?;
        buf.truncate(len);
        args.push(buf);
    }
    Ok(Some(args))
}

fn spec() -> Spec {
    Spec::parse(
        r#"{"type":"hash","keys":["k"],"entries_per_key":1000,"hget_value_bytes":8,"field_bytes":8,"value_bytes":8,
            "ops":[{"cmd":"HGET","weight":9},{"cmd":"HSET","weight":1}]}"#,
    )
    .expect("spec")
}

fn config(addr: String, mode: Mode, duration_ms: u64, warmup_ms: u64) -> RunConfig {
    RunConfig {
        addr,
        mode,
        clients: 1,
        pipeline: 1,
        rate: 0.0,
        duration: Duration::from_millis(duration_ms),
        warmup: Duration::from_millis(warmup_ms),
        seed: 7,
        window: Duration::from_millis(100),
        start_file: None,
        stop_file: None,
        segments_file: None,
        exit_file: None,
        records_file: None,
        late_threshold: Duration::from_millis(1),
        over_threshold: None,
        hscan_count: None,
        hscan_key: None,
        new_keys_pct: None,
        new_key_prefix: None,
        rep: 0,
    }
}

#[test]
fn closed_loop_drives_a_synthetic_server() {
    let (addr, server) = spawn_server(2, Arc::new(|_, _| Duration::ZERO));
    let mut cfg = config(addr, Mode::Closed, 300, 50);
    cfg.clients = 2;
    cfg.pipeline = 4;
    let summary = run(&cfg, &spec()).expect("run");
    server.join().expect("server join");

    assert_eq!(summary.errors, 0, "{:?}", summary.error_samples);
    assert!(summary.requests > 0);
    assert_eq!(summary.overall.count, summary.requests);
    assert!(!summary.windows.is_empty());
    assert!(summary.throughput_ops_s > 0.0);
    assert_eq!(summary.mode, Mode::Closed);
}

#[test]
fn open_loop_latency_is_measured_from_due_time_not_completion() {
    // The first request stalls for 200 ms. Requests scheduled during the
    // stall are due before the stall ends; a completion-relative timer would
    // report them as ~1 ms, a due-time timer reports the queueing.
    let stall = Arc::new(|_conn: usize, request: usize| {
        if request == 0 {
            Duration::from_millis(250)
        } else {
            Duration::from_millis(1)
        }
    });
    let (addr, server) = spawn_server(1, stall);
    let mut cfg = config(addr, Mode::Open, 400, 50);
    cfg.rate = 20.0;
    let summary = run(&cfg, &spec()).expect("run");
    server.join().expect("server join");

    assert_eq!(summary.errors, 0, "{:?}", summary.error_samples);
    assert!(summary.requests > 5);
    assert!(
        summary.overall.max_ms >= 150.0,
        "max {} did not see the stall",
        summary.overall.max_ms
    );
    assert!(summary.overall.p99_ms > 100.0);
    // The window containing the stall must report a median well above the
    // 1 ms service time: a completion-relative timer would report ~1 ms for
    // every sample (keyboard/stopwatch coordinated omission).
    let worst_window_median = summary
        .windows
        .iter()
        .map(|(_, stats)| stats.p50_ms)
        .fold(0.0, f64::max);
    assert!(
        worst_window_median > 20.0,
        "no window median captured queue time: {worst_window_median}"
    );
}

#[test]
fn late_requests_uses_send_lag_not_due_lag() {
    // A server stall inflates due_lag (queueing) but not send_lag (the
    // loadgen's own schedule slip, which waits for the previous completion).
    // v6 G3 / 4e-1 item 7: late_requests must follow send_lag, never due_lag.
    let stall = Arc::new(|_conn: usize, request: usize| {
        if request == 0 {
            Duration::from_millis(250)
        } else {
            Duration::from_millis(1)
        }
    });
    let (addr, server) = spawn_server(1, stall);
    let mut cfg = config(addr, Mode::Open, 400, 50);
    cfg.rate = 20.0;
    let summary = run(&cfg, &spec()).expect("run");
    server.join().expect("server join");

    assert!(summary.requests > 5);
    assert!(
        summary.due_lag.max_ms >= 150.0,
        "due_lag did not see the stall: {}",
        summary.due_lag.max_ms
    );
    assert_eq!(
        summary.late_requests, 0,
        "late_requests counted the server stall (due_lag, not send_lag)"
    );
}

#[test]
fn open_loop_due_latency_grows_when_the_server_cannot_keep_up() {
    // 5 ms of service per request at a 1 ms schedule: backlog grows, and the
    // due-time latency in later windows must exceed the earlier ones.
    let (addr, server) = spawn_server(1, Arc::new(|_, _| Duration::from_millis(5)));
    let mut cfg = config(addr, Mode::Open, 300, 20);
    cfg.rate = 1000.0;
    let summary = run(&cfg, &spec()).expect("run");
    server.join().expect("server join");

    assert_eq!(summary.errors, 0, "{:?}", summary.error_samples);
    assert!(summary.requests > 5);
    let first = summary.windows.first().expect("first window");
    let last = summary.windows.last().expect("last window");
    assert!(
        last.1.p50_ms > first.1.p50_ms,
        "p50 did not grow: first {} last {}",
        first.1.p50_ms,
        last.1.p50_ms
    );
    assert!(
        summary.overall.max_ms > 100.0,
        "max {} did not accumulate the backlog",
        summary.overall.max_ms
    );
}

#[test]
fn stop_file_ends_the_run_early() {
    let (addr, server) = spawn_server(1, Arc::new(|_, _| Duration::from_millis(1)));
    let base = std::env::var_os("TMPDIR")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(std::env::temp_dir);
    let dir = base.join(format!(
        "loadgen-stop-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let stop = dir.join("stop");
    let mut cfg = config(addr, Mode::Closed, 10_000, 0);
    cfg.stop_file = Some(stop.clone());
    let stopper = thread::spawn(move || {
        thread::sleep(Duration::from_millis(150));
        std::fs::write(&stop, b"stop").unwrap();
    });
    let summary = run(&cfg, &spec()).expect("run");
    stopper.join().unwrap();
    server.join().expect("server join");
    // The brief forbids deletes in tooling; the stop file is left in the
    // system temp directory for the host to reap.
    assert_eq!(summary.errors, 0);
    assert!(
        summary.elapsed_s < 5.0,
        "stop file ignored: {} s",
        summary.elapsed_s
    );
}
