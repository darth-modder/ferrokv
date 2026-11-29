//! Opus's 4e-1 probes, kept as regression tests.
//!
//! Every test in this file fails at head a9079ff (round-1 fix) and passes
//! after the round-2 fixes: tail drain, due/send window attribution,
//! zero-count windows, reply semantics, and percentile <= max.

use loadgen::{Histogram, Mode, RunConfig, Spec, run};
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
            joins.push(thread::spawn(move || serve(stream, index, delay, false)));
        }
        for join in joins {
            let _ = join.join();
        }
    });
    (addr, handle)
}

fn serve(mut stream: TcpStream, connection: usize, delay: Delay, nil_hget: bool) {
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
            if nil_hget {
                b"$-1\r\n"
            } else {
                b"$8\r\nabcdefgh\r\n"
            }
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
        out_file: None,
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
fn probe_open_loop_drops_overdue_requests_at_end() {
    // rate 100/s, 300 ms measured: 30 requests are due. Request 15 (due
    // 150 ms) stalls 400 ms past the end. Every due request must be recorded.
    let (addr, server) = spawn_server(
        1,
        Arc::new(|_, r| {
            if r == 15 {
                Duration::from_millis(400)
            } else {
                Duration::from_micros(200)
            }
        }),
    );
    let mut cfg = config(addr, Mode::Open, 300, 0);
    cfg.rate = 100.0;
    let s = run(&cfg, &spec()).expect("run");
    drop(server);
    assert_eq!(s.requests, 30, "tail drop: {}", s.to_json());
}

#[test]
fn probe_open_loop_windows_by_completion_not_due() {
    // Stall 250 ms on the request due at 100 ms; run 1 s so it catches up.
    // The stall belongs to the 100 ms window, not the 300 ms completion window.
    let (addr, server) = spawn_server(
        1,
        Arc::new(|_, r| {
            if r == 10 {
                Duration::from_millis(250)
            } else {
                Duration::from_micros(200)
            }
        }),
    );
    let mut cfg = config(addr, Mode::Open, 1000, 0);
    cfg.rate = 100.0;
    let s = run(&cfg, &spec()).expect("run");
    server.join().unwrap();
    let w = s
        .windows
        .iter()
        .find(|(t, _)| (*t - 100.0).abs() < 0.5)
        .expect("window at 100 ms");
    assert!(
        w.1.count > 0 && w.1.max_ms >= 200.0,
        "stall not attributed to the due window: {}",
        s.to_json()
    );
    for (t, stats) in &s.windows {
        assert!(
            stats.p99_ms <= stats.max_ms,
            "p99 > max at {t} ms: {}",
            s.to_json()
        );
    }
}

#[test]
fn probe_error_and_nil_replies() {
    // HGET -> $-1 for every request: a nil is a missing field, not success.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let h = thread::spawn(move || {
        let (st, _) = listener.accept().unwrap();
        serve(st, 0, Arc::new(|_, _| Duration::ZERO), true);
    });
    let cfg = config(addr, Mode::Closed, 200, 0);
    let s = run(&cfg, &spec()).expect("run");
    h.join().unwrap();
    assert!(s.requests > 0);
    assert!(
        s.errors > 0,
        "nil replies counted as success: {}",
        s.to_json()
    );
}

#[test]
fn probe_closed_loop_zero_windows_omitted() {
    let (addr, server) = spawn_server(
        1,
        Arc::new(|_, r| {
            if r == 50 {
                Duration::from_millis(350)
            } else {
                Duration::from_micros(500)
            }
        }),
    );
    let cfg = config(addr, Mode::Closed, 800, 0);
    let s = run(&cfg, &spec()).expect("run");
    server.join().unwrap();
    assert_eq!(
        s.windows.len(),
        8,
        "window series not contiguous: {}",
        s.to_json()
    );
    assert!(
        s.windows.iter().any(|(_, stats)| stats.count == 0),
        "empty windows omitted: {}",
        s.to_json()
    );
}

#[test]
fn probe_percentile_above_max() {
    for &ns in &[1_010u64, 12_345, 999_999, 123_456_789] {
        let mut h = Histogram::new();
        h.record(ns);
        for &p in &[50.0, 90.0, 99.0, 99.9] {
            assert!(
                h.percentile_ns(p) <= h.max_ns(),
                "p{p} {} above max {} for {ns}",
                h.percentile_ns(p),
                h.max_ns()
            );
        }
    }
}
