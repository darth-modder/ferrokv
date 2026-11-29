//! The r6 acceptance tests (rig-design §9 r6 and the v7 loadgen additions).
//!
//! Beyond the original r6 set, this file carries the r6fix1 regressions:
//! start-file rate validation (H1), the measure-start file (H2), the R8w
//! HSTRLEN/BGSAVE-op contract (H3), per-segment rules and expected-missing
//! scoping (M1/M2), partitioned set members (M3), the end-to-end segment and
//! open-loop aggregate checks (M8), one-record set writes (M9), and the low
//! severity fixes exercised through the public surface.

use loadgen::{
    CalibrationOutcome, Mode, RunConfig, Spec, Summary, classify_file, read_records, run, wire,
};
use std::collections::HashSet;
use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

type Responder = Arc<dyn Fn(&[Vec<u8>], usize) -> (Vec<u8>, Duration) + Send + Sync>;

fn spawn_server(connections: usize, responder: Responder) -> (String, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind synthetic server");
    let addr = listener.local_addr().unwrap().to_string();
    let handle = thread::spawn(move || {
        let mut joins = Vec::new();
        for _ in 0..connections {
            let (stream, _) = listener.accept().expect("accept");
            let responder = Arc::clone(&responder);
            joins.push(thread::spawn(move || serve(stream, responder)));
        }
        for join in joins {
            let _ = join.join();
        }
    });
    (addr, handle)
}

fn serve(mut stream: TcpStream, responder: Responder) {
    let read_side = stream.try_clone().expect("clone stream");
    let mut reader = BufReader::new(read_side);
    let mut request = 0usize;
    while let Ok(Some(args)) = read_command(&mut reader) {
        let (reply, delay) = responder(&args, request);
        if !delay.is_zero() {
            busy_wait(delay);
        }
        request += 1;
        if stream.write_all(&reply).is_err() {
            break;
        }
    }
}

fn busy_wait(target: Duration) {
    let start = Instant::now();
    while start.elapsed() < target {
        std::hint::spin_loop();
    }
}

fn read_command<R: BufRead>(r: &mut R) -> std::io::Result<Option<Vec<Vec<u8>>>> {
    let mut line = Vec::new();
    if r.read_until(b'\n', &mut line)? == 0 {
        return Ok(None);
    }
    let text = String::from_utf8_lossy(&line);
    let count: usize = text
        .trim_end()
        .strip_prefix('*')
        .and_then(|n| n.parse().ok())
        .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidData, "not an array"))?;
    let mut args = Vec::with_capacity(count);
    for _ in 0..count {
        let mut header = Vec::new();
        r.read_until(b'\n', &mut header)?;
        let len: usize = String::from_utf8_lossy(&header)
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

fn hash_responder(delay: Duration) -> Responder {
    Arc::new(move |args: &[Vec<u8>], _| {
        let name = String::from_utf8_lossy(&args[0]).to_ascii_uppercase();
        let reply: &[u8] = match name.as_str() {
            "HGET" => b"$8\r\nabcdefgh\r\n",
            "HSET" => b":0\r\n",
            _ => b":0\r\n",
        };
        (reply.to_vec(), delay)
    })
}

fn scratch_dir(tag: &str) -> PathBuf {
    // Runtime TMPDIR or CARGO_TARGET_TMPDIR, never the system temp directory
    // silently (review M7).
    loadgen::scratch_dir(tag).expect("test scratch base")
}

fn spec_hash() -> Spec {
    Spec::parse(
        r#"{"type":"hash","keys":["k"],"entries_per_key":1000,"hget_value_bytes":8,
            "ops":[{"cmd":"HGET","weight":9},{"cmd":"HSET","weight":1}]}"#,
    )
    .unwrap()
}

fn base_config(addr: String) -> RunConfig {
    RunConfig {
        addr,
        mode: Mode::Closed,
        clients: 1,
        pipeline: 1,
        rate: 0.0,
        duration: Duration::from_millis(10_000),
        warmup: Duration::ZERO,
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

fn run_with_stop(config: RunConfig, spec: &Spec, stop_after: Duration) -> Summary {
    let stop = config.stop_file.clone().expect("stop file");
    let stopper = thread::spawn(move || {
        thread::sleep(stop_after);
        std::fs::write(&stop, b"stop").expect("write stop file");
    });
    let summary = run(&config, spec).expect("run");
    stopper.join().expect("stopper");
    summary
}

fn write_file(path: &Path, body: &str) {
    std::fs::write(path, body).expect("write file");
}

/// Build a segments file without format-string brace escaping.
fn segments_json(
    segments: &[(&str, &str, u64, u64)],
    first_write_after_ns: Option<u64>,
    expected_missing: Option<(u64, Vec<u32>)>,
) -> String {
    let mut body = String::from("{\"segments\":{");
    for (index, (name, rule, start, end)) in segments.iter().enumerate() {
        if index > 0 {
            body.push(',');
        }
        body.push_str(&format!(
            "\"{name}\":{{\"rule\":\"{rule}\",\"start_ns\":{start},\"end_ns\":{end}}}"
        ));
    }
    body.push('}');
    if let Some(first) = first_write_after_ns {
        body.push_str(&format!(",\"first_write_after_ns\":{first}"));
    }
    if let Some((after, keys)) = expected_missing {
        let keys = keys
            .iter()
            .map(u32::to_string)
            .collect::<Vec<_>>()
            .join(",");
        body.push_str(&format!(
            ",\"expected_missing\":{{\"after_ns\":{after},\"keys\":[{keys}]}}"
        ));
    }
    body.push('}');
    body
}

fn now_mono() -> u64 {
    loadgen::anchor::now_mono_ns().expect("CLOCK_MONOTONIC")
}

#[test]
fn segments_are_exact_and_offline_aggregate_matches_online() {
    let dir = scratch_dir("segments");
    let stop = dir.join("stop");
    let segments = dir.join("segments.json");
    let records = dir.join("records.bin");
    write_file(
        &segments,
        r#"{"segments":{"all":{"rule":"save","start_ns":0,"end_ns":1000000000000000000}},"first_write_after_ns":0}"#,
    );
    let (addr, server) = spawn_server(1, hash_responder(Duration::ZERO));
    let mut config = base_config(addr);
    config.stop_file = Some(stop);
    config.segments_file = Some(segments.clone());
    config.records_file = Some(records.clone());
    let summary = run_with_stop(config, &spec_hash(), Duration::from_millis(250));
    server.join().expect("server join");

    assert_eq!(summary.stop_reason, loadgen::StopReason::StopFile);
    assert_eq!(summary.reply_errors, 0, "{:?}", summary.error_samples);
    assert!(summary.requests > 0);
    assert!(summary.anchor_mono_ns > 0);
    assert!(summary.boot_id.is_some());

    let online = summary.segments.clone().expect("online segments");
    assert_eq!(online.len(), 1);
    assert_eq!(online[0].name, "all");
    assert_eq!(online[0].count, summary.requests);

    // First write per key: every measured HSET after the reply is eligible.
    let first = summary.first_write.clone().expect("first write");
    assert_eq!(first.per_key.len(), 1);
    assert_eq!(first.per_key[0].key_index, 0);
    assert!(first.first_write_ms.is_some());

    // The offline aggregate reads the very same records + segments + anchor.
    let records_on_disk = read_records(&records).expect("read records");
    assert_eq!(records_on_disk.len() as u64, summary.requests);
    let segments_on_disk = loadgen::SegmentsFile::read(&segments).expect("read segments");
    let offline = classify_file(&records, &segments_on_disk, summary.anchor_mono_ns, true)
        .expect("offline aggregate");
    assert_eq!(offline.segments.len(), online.len());
    for (offline, online) in offline.segments.iter().zip(online.iter()) {
        assert_eq!(offline.count, online.count);
        assert_eq!(offline.start_ns, online.start_ns);
        assert_eq!(offline.end_ns, online.end_ns);
        // Online classifies from exact ns and offline from rounded us, so the
        // maxima can differ by less than one microsecond.
        let diff = (offline.max_overlap_ms.unwrap() - online.max_overlap_ms.unwrap()).abs();
        assert!(diff < 0.001, "overlap max differs by {diff} ms");
    }
    let offline_first = offline.first_write.expect("offline first write");
    assert_eq!(offline_first.per_key.len(), first.per_key.len());
    for (offline, online) in offline_first.per_key.iter().zip(first.per_key.iter()) {
        assert_eq!(offline.key_index, online.key_index);
        assert_eq!(offline.send_ns, online.send_ns);
    }
    assert_eq!(offline.reply_errors, summary.reply_errors);
    let sha = summary.records_sha256.expect("records sha");
    assert_eq!(sha.len(), 64);
    assert_eq!(
        loadgen::sha256::hex_encode(&loadgen::sha256::digest(
            &std::fs::read(&records).expect("records bytes")
        )),
        sha
    );
}

#[test]
fn wrongtype_is_a_reply_error_not_a_transport_error() {
    let (addr, server) = spawn_server(
        1,
        Arc::new(|_: &[Vec<u8>], _| {
            (
                b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n".to_vec(),
                Duration::ZERO,
            )
        }),
    );
    let mut config = base_config(addr);
    config.duration = Duration::from_millis(150);
    let summary = run(&config, &spec_hash()).expect("run");
    server.join().expect("server join");
    assert!(summary.requests > 0);
    assert!(summary.reply_errors > 0, "{summary:?}");
    assert_eq!(summary.transport_errors, 0);
    assert_eq!(summary.errors, summary.reply_errors);
    assert!(
        summary
            .error_samples
            .iter()
            .any(|sample| sample.contains("WRONGTYPE"))
    );
}

fn set_rewrite_spec(entries: u64) -> Spec {
    Spec::parse(&format!(
        r#"{{"type":"set","keys":["k"],"entries_per_key":{entries},"hget_value_bytes":8,
            "ops":[{{"cmd":"SETREWRITE","weight":1}}]}}"#
    ))
    .unwrap()
}

#[test]
fn set_write_is_one_logical_request_and_one_record() {
    let dir = scratch_dir("sets");
    let records = dir.join("records.bin");
    let seen = Arc::new(Mutex::new(Vec::new()));
    let seen_server = Arc::clone(&seen);
    let (addr, server) = spawn_server(
        1,
        Arc::new(move |args: &[Vec<u8>], _| {
            let name = String::from_utf8_lossy(&args[0]).to_ascii_uppercase();
            seen_server.lock().unwrap().push(name.clone());
            let reply: &[u8] = match name.as_str() {
                "SREM" => b":1\r\n",
                "SADD" => b":1\r\n",
                _ => b":1\r\n",
            };
            (reply.to_vec(), Duration::ZERO)
        }),
    );
    let mut config = base_config(addr);
    config.duration = Duration::from_millis(150);
    config.records_file = Some(records.clone());
    let summary = run(&config, &set_rewrite_spec(100)).expect("run");
    server.join().expect("server join");

    assert_eq!(summary.reply_errors, 0, "{:?}", summary.error_samples);
    assert!(summary.requests >= 2);
    let commands = seen.lock().unwrap();
    // Every logical request is exactly one SREM+SADD pair.
    assert_eq!(commands.len() as u64, summary.requests * 2);
    for pair in commands.chunks(2) {
        assert_eq!(pair[0], "SREM");
        assert_eq!(pair[1], "SADD");
    }
    // M9: one record per logical request, and it is a write.
    let records = read_records(&records).expect("records");
    assert_eq!(records.len() as u64, summary.requests);
    assert!(records.iter().all(|record| record.is_write()));
}

#[test]
fn sadd_after_srem_must_reply_one() {
    let (addr, server) = spawn_server(
        1,
        Arc::new(|args: &[Vec<u8>], _| {
            let name = String::from_utf8_lossy(&args[0]).to_ascii_uppercase();
            match name.as_str() {
                "SREM" => (b":1\r\n".to_vec(), Duration::ZERO),
                // The SADD after SREM is expected to re-add: :0 is an error.
                _ => (b":0\r\n".to_vec(), Duration::ZERO),
            }
        }),
    );
    let mut config = base_config(addr);
    config.duration = Duration::from_millis(120);
    let summary = run(&config, &set_rewrite_spec(100)).expect("run");
    server.join().expect("server join");
    assert!(summary.reply_errors > 0, "{summary:?}");
    assert_eq!(summary.transport_errors, 0);
}

// The HSCAN tests busy-wait servers; run them one at a time so the fixed
// round-trip overhead stays small.
static HSCAN_LOCK: Mutex<()> = Mutex::new(());

fn hscan_server(
    per_count_us: u64,
    base_us: u64,
) -> (String, thread::JoinHandle<()>, Arc<AtomicBool>) {
    // Cursor sequence 0 -> 1 -> ... -> 4 -> 0; verify each request carries the
    // cursor the previous reply returned.
    let state = Arc::new(Mutex::new(0u64));
    let ok = Arc::new(AtomicBool::new(true));
    let state_server = Arc::clone(&state);
    let ok_server = Arc::clone(&ok);
    let (addr, handle) = spawn_server(
        1,
        Arc::new(move |args: &[Vec<u8>], request: usize| {
            let mut next = state_server.lock().unwrap();
            let expected = if *next == 0 {
                b"0".to_vec()
            } else {
                next.to_string().into_bytes()
            };
            if request == 0 {
                if args[2] != b"0" {
                    ok_server.store(false, Ordering::SeqCst);
                }
            } else if args[2] != expected {
                ok_server.store(false, Ordering::SeqCst);
            }
            let count: u64 = String::from_utf8_lossy(&args[6]).parse().unwrap();
            *next = (*next + 1) % 5;
            let cursor = if *next == 0 {
                b"0".to_vec()
            } else {
                next.to_string().into_bytes()
            };
            let reply = format!(
                "*2\r\n${}\r\n{}\r\n*0\r\n",
                cursor.len(),
                String::from_utf8_lossy(&cursor)
            );
            (
                reply.into_bytes(),
                Duration::from_micros(base_us + per_count_us * count),
            )
        }),
    );
    (addr, handle, ok)
}

#[test]
fn hscan_loop_follows_the_cursor() {
    let _guard = HSCAN_LOCK.lock().unwrap();
    let (addr, server, cursor_ok) = hscan_server(5, 50);
    let mut config = base_config(addr);
    config.mode = Mode::Hscan;
    config.hscan_count = Some(20);
    config.hscan_key = Some(b"adr10:hash:one".to_vec());
    config.duration = Duration::from_millis(200);
    let summary = run(&config, &spec_hash()).expect("run");
    server.join().expect("server join");
    assert_eq!(summary.reply_errors, 0, "{:?}", summary.error_samples);
    assert!(summary.requests > 0);
    assert_eq!(summary.hscan_count, Some(20));
    assert!(cursor_ok.load(Ordering::SeqCst), "cursor was not followed");
}

#[test]
fn hscan_calibration_converges_on_a_known_per_count_cost() {
    let _guard = HSCAN_LOCK.lock().unwrap();
    let (addr, server, _ok) = hscan_server(100, 0);
    let calibration = loadgen::calibrate_hscan(&addr, b"k", 10_000.0, 200, 2).expect("calibrate");
    server.join().expect("server join");
    let CalibrationOutcome::Calibrated(calibration) = calibration else {
        panic!("expected a calibrated COUNT");
    };
    // 100 us * c = 10 ms at c = 100; the fixed round trip is ~3%.
    assert!((90..=100).contains(&calibration.count), "{calibration:?}");
    assert!(
        (calibration.mean_us - 10_000.0).abs() <= 1_500.0,
        "{calibration:?}"
    );
}

// --------------------------------------------------------------------------
// H1: the open-loop rate may come from --rate or the start file.
// --------------------------------------------------------------------------

#[test]
fn start_file_supplies_the_open_loop_rate() {
    let dir = scratch_dir("start-rate");
    let start = dir.join("start.json");
    write_file(&start, r#"{"rate":250.0}"#);
    let stop = dir.join("stop");
    let (addr, server) = spawn_server(1, hash_responder(Duration::ZERO));
    let mut config = base_config(addr);
    config.mode = Mode::Open;
    config.rate = 0.0;
    config.start_file = Some(start);
    config.stop_file = Some(stop);
    let summary = run_with_stop(config, &spec_hash(), Duration::from_millis(200));
    server.join().expect("server join");
    assert_eq!(summary.rate, Some(250.0));
    assert!(summary.requests > 0);
    assert_eq!(summary.reply_errors, 0);
}

#[test]
fn open_loop_without_any_positive_rate_is_an_error() {
    let dir = scratch_dir("start-no-rate");
    let start = dir.join("start.json");
    write_file(&start, r#"{"not_rate":1}"#);
    let mut config = base_config("127.0.0.1:1".to_string());
    config.mode = Mode::Open;
    config.rate = 0.0;
    config.start_file = Some(start);
    let error = run(&config, &spec_hash()).expect_err("no rate anywhere");
    assert!(error.contains("positive --rate"), "{error}");
}

// --------------------------------------------------------------------------
// H2: the measure-start file is written when warm-up ends.
// --------------------------------------------------------------------------

#[test]
fn measure_start_file_is_written_at_the_end_of_warm_up() {
    let dir = scratch_dir("measure-start");
    let out = dir.join("summary.json");
    let stop = dir.join("stop");
    let (addr, server) = spawn_server(1, hash_responder(Duration::ZERO));
    let mut config = base_config(addr);
    config.warmup = Duration::from_millis(40);
    config.duration = Duration::from_millis(500);
    config.stop_file = Some(stop);
    config.out_file = Some(out.clone());
    let summary = run_with_stop(config, &spec_hash(), Duration::from_millis(200));
    server.join().expect("server join");

    let path = PathBuf::from(format!("{}.measure_start.json", out.display()));
    let text = std::fs::read_to_string(&path).expect("measure_start file");
    let doc = loadgen::json::parse(&text).expect("measure json");
    let measure_start_ns = doc
        .get("measure_start_ns")
        .and_then(loadgen::json::Json::as_u64)
        .expect("measure_start_ns");
    assert_eq!(measure_start_ns, summary.measure_start_ns);
    assert_eq!(
        doc.get("anchor_mono_ns")
            .and_then(loadgen::json::Json::as_u64),
        Some(summary.anchor_mono_ns)
    );
    assert!(measure_start_ns > summary.anchor_mono_ns);
    assert!(doc.get("boot_id").is_some());
}

// --------------------------------------------------------------------------
// H3: R8w prep asserts HSTRLEN; the bgsave-op mode uses one connection.
// --------------------------------------------------------------------------

#[test]
fn r8w_prep_asserts_hstrlen_for_both_fields() {
    let (addr, server) = spawn_server(
        1,
        Arc::new(|args: &[Vec<u8>], _| {
            let name = String::from_utf8_lossy(&args[0]).to_ascii_uppercase();
            match name.as_str() {
                "HSET" => (b":2\r\n".to_vec(), Duration::ZERO),
                "HSTRLEN" => (b":64\r\n".to_vec(), Duration::ZERO),
                _ => (b":0\r\n".to_vec(), Duration::ZERO),
            }
        }),
    );
    let report = wire::execute(&addr, b"k", 1, 0, 64, false).expect("prep");
    server.join().expect("server join");
    assert_eq!(report.field_lengths, vec![64, 64]);
    assert_eq!(report.reply, ":2");

    let (addr, server) = spawn_server(
        1,
        Arc::new(|args: &[Vec<u8>], _| {
            let name = String::from_utf8_lossy(&args[0]).to_ascii_uppercase();
            match name.as_str() {
                "HSET" => (b":2\r\n".to_vec(), Duration::ZERO),
                // Wrong length for the second field.
                "HSTRLEN" => (b":63\r\n".to_vec(), Duration::ZERO),
                _ => (b":0\r\n".to_vec(), Duration::ZERO),
            }
        }),
    );
    let error = wire::execute(&addr, b"k", 1, 0, 64, false).expect_err("HSTRLEN mismatch");
    server.join().expect("server join");
    assert!(error.contains("HSTRLEN"), "{error}");
}

#[test]
fn r8w_bgsave_op_uses_one_connection_and_times_the_op() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let seen_server = Arc::clone(&seen);
    let (addr, server) = spawn_server(
        1,
        Arc::new(move |args: &[Vec<u8>], _| {
            let name = String::from_utf8_lossy(&args[0]).to_ascii_uppercase();
            seen_server.lock().unwrap().push(name.clone());
            let reply: &[u8] = match name.as_str() {
                "BGSAVE" => b"+Background saving started\r\n",
                "HSET" => b":0\r\n",
                _ => b":0\r\n",
            };
            (reply.to_vec(), Duration::ZERO)
        }),
    );
    let report = wire::execute_bgsave_op(&addr, b"k", 1, 0, 64).expect("bgsave op");
    server.join().expect("server join");
    // One connection served both commands in order: BGSAVE then the op.
    assert_eq!(*seen.lock().unwrap(), vec!["BGSAVE", "HSET"]);
    assert!(report.bgsave_reply.contains("Background saving started"));
    assert_eq!(report.op_reply, ":0");
    assert!(report.bgsave_reply_ns >= report.bgsave_send_ns);
    assert!(report.op_send_ns >= report.bgsave_reply_ns);
    assert!(report.op_reply_ns >= report.op_send_ns);
    assert!(report.op_latency_ms >= 0.0);
    assert!(report.to_json().contains("\"bgsave_reply_ns\""));
}

// --------------------------------------------------------------------------
// M2: expected_missing is scoped to the listed keys, until the first recreate.
// --------------------------------------------------------------------------

fn missing_spec() -> Spec {
    Spec::parse(
        r#"{"type":"hash","keys":["a","b"],"entries_per_key":1000,"hget_value_bytes":8,
            "ops":[{"cmd":"HGET","weight":1},{"cmd":"HSET","weight":1}]}"#,
    )
    .unwrap()
}

fn responder_for_keys(
    a_reply: &'static [u8],
    a_hset: &'static [u8],
    b_reply: &'static [u8],
    b_hset: &'static [u8],
) -> Responder {
    Arc::new(move |args: &[Vec<u8>], _| {
        let name = String::from_utf8_lossy(&args[0]).to_ascii_uppercase();
        let key = &args[1];
        let (get, set) = if key == b"a" {
            (a_reply, a_hset)
        } else {
            (b_reply, b_hset)
        };
        let reply = if name == "HGET" { get } else { set };
        (reply.to_vec(), Duration::ZERO)
    })
}

#[test]
fn expected_missing_is_scoped_to_listed_keys() {
    let dir = scratch_dir("missing-keys");
    let segments = dir.join("segments.json");
    let after = now_mono();
    write_file(
        &segments,
        &format!(
            r#"{{"segments":{{"all":{{"rule":"save","start_ns":0,"end_ns":1000000000000000000}}}},"expected_missing":{{"after_ns":{after},"keys":[0]}}}}"#
        ),
    );
    // Key "a" (index 0) is healthy; key "b" (index 1) is missing. Only key 0
    // is listed, so b's nil/recreate must still be an error.
    let (addr, server) = spawn_server(
        1,
        responder_for_keys(b"$8\r\nabcdefgh\r\n", b":0\r\n", b"$-1\r\n", b":1\r\n"),
    );
    let mut config = base_config(addr);
    config.duration = Duration::from_millis(150);
    config.segments_file = Some(segments);
    let summary = run(&config, &missing_spec()).expect("run");
    server.join().expect("server join");
    assert!(summary.reply_errors > 0, "{summary:?}");
    assert_eq!(summary.expected_missing, 0, "{summary:?}");
}

#[test]
fn expected_missing_stops_after_the_first_recreate() {
    let dir = scratch_dir("missing-recreate");
    let segments = dir.join("segments.json");
    let after = now_mono();
    write_file(
        &segments,
        &format!(
            r#"{{"segments":{{"all":{{"rule":"save","start_ns":0,"end_ns":1000000000000000000}}}},"expected_missing":{{"after_ns":{after},"keys":[0]}}}}"#
        ),
    );
    // Key "a" is deleted forever: HGET nil and HSET always recreates (:1).
    // The first recreate is expected; every later nil/:1 is an error again.
    let (addr, server) = spawn_server(
        1,
        responder_for_keys(b"$-1\r\n", b":1\r\n", b"$8\r\nabcdefgh\r\n", b":0\r\n"),
    );
    let mut config = base_config(addr);
    config.duration = Duration::from_millis(150);
    config.segments_file = Some(segments);
    let summary = run(&config, &missing_spec()).expect("run");
    server.join().expect("server join");
    assert!(summary.expected_missing > 0, "{summary:?}");
    assert!(
        summary.reply_errors > 0,
        "errors after the recreate were suppressed: {summary:?}"
    );
}

#[test]
fn expected_missing_does_not_suppress_before_the_threshold() {
    let dir = scratch_dir("missing-before");
    let segments = dir.join("segments.json");
    let far_future = now_mono() + 1_000_000_000_000_000;
    write_file(
        &segments,
        &format!(
            r#"{{"segments":{{"all":{{"rule":"save","start_ns":0,"end_ns":1000000000000000000}}}},"expected_missing":{{"after_ns":{far_future},"keys":[0]}}}}"#
        ),
    );
    let (addr, server) = spawn_server(
        1,
        responder_for_keys(b"$-1\r\n", b":1\r\n", b"$8\r\nabcdefgh\r\n", b":0\r\n"),
    );
    let mut config = base_config(addr);
    config.duration = Duration::from_millis(120);
    config.segments_file = Some(segments);
    let summary = run(&config, &missing_spec()).expect("run");
    server.join().expect("server join");
    assert_eq!(summary.expected_missing, 0);
    assert!(summary.reply_errors > 0, "{summary:?}");
}

// --------------------------------------------------------------------------
// M3: set members are partitioned per connection.
// --------------------------------------------------------------------------

#[test]
fn partitioned_set_writes_have_no_reply_errors_with_many_clients() {
    let (addr, server) = {
        // The dataset starts with every member present: track the members
        // currently removed instead of the members present.
        let removed: Arc<Mutex<HashSet<Vec<u8>>>> = Arc::new(Mutex::new(HashSet::new()));
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let addr = listener.local_addr().unwrap().to_string();
        let handle = thread::spawn(move || {
            let mut joins = Vec::new();
            for _ in 0..8 {
                let (stream, _) = listener.accept().expect("accept");
                let removed = Arc::clone(&removed);
                joins.push(thread::spawn(move || {
                    let mut stream = stream;
                    let read_side = stream.try_clone().unwrap();
                    let mut reader = BufReader::new(read_side);
                    while let Ok(Some(args)) = read_command(&mut reader) {
                        let name = String::from_utf8_lossy(&args[0]).to_ascii_uppercase();
                        let member = args[2].clone();
                        let reply: &[u8] = {
                            let mut removed = removed.lock().unwrap();
                            match name.as_str() {
                                "SREM" => {
                                    // Present unless already removed.
                                    if removed.insert(member) {
                                        b":1\r\n"
                                    } else {
                                        b":0\r\n"
                                    }
                                }
                                "SADD" => {
                                    if removed.remove(&member) {
                                        b":1\r\n"
                                    } else {
                                        b":0\r\n"
                                    }
                                }
                                "SISMEMBER" => {
                                    if removed.contains(&member) {
                                        b":0\r\n"
                                    } else {
                                        b":1\r\n"
                                    }
                                }
                                _ => b":0\r\n",
                            }
                        };
                        if stream.write_all(reply).is_err() {
                            break;
                        }
                    }
                }));
            }
            for join in joins {
                let _ = join.join();
            }
        });
        (addr, handle)
    };
    let stop_dir = scratch_dir("partition");
    let stop = stop_dir.join("stop");
    let mut config = base_config(addr);
    config.clients = 8;
    config.duration = Duration::from_millis(400);
    config.stop_file = Some(stop);
    let summary = run_with_stop(config, &set_rewrite_spec(64), Duration::from_millis(250));
    server.join().expect("server join");
    assert_eq!(summary.reply_errors, 0, "{:?}", summary.error_samples);
    assert_eq!(summary.transport_errors, 0);
    assert!(summary.requests > 0);
}

// --------------------------------------------------------------------------
// M8: end-to-end nosave/save segments, boundary membership, first write and
// the offline open-loop aggregate.
// --------------------------------------------------------------------------

#[test]
fn end_to_end_segments_first_write_and_open_loop_aggregate() {
    let dir = scratch_dir("e2e");
    let segments = dir.join("segments.json");
    let records = dir.join("records.bin");
    let stop = dir.join("stop");
    let t = now_mono();
    let nosave_start = t + 5_000_000;
    let nosave_end = t + 105_000_000;
    let save_start = nosave_end;
    let save_end = t + 205_000_000;
    write_file(
        &segments,
        &segments_json(
            &[
                ("nosave", "nosave", nosave_start, nosave_end),
                ("save", "save", save_start, save_end),
            ],
            Some(save_start),
            None,
        ),
    );
    let (addr, server) = spawn_server(1, hash_responder(Duration::from_millis(2)));
    let mut config = base_config(addr);
    config.duration = Duration::from_secs(2);
    config.stop_file = Some(stop);
    config.segments_file = Some(segments.clone());
    config.records_file = Some(records.clone());
    let summary = run_with_stop(config, &spec_hash(), Duration::from_millis(300));
    server.join().expect("server join");

    assert_eq!(summary.stop_reason, loadgen::StopReason::StopFile);
    assert_eq!(summary.reply_errors, 0, "{:?}", summary.error_samples);
    let online = summary.segments.clone().expect("segments");
    let nosave = online.iter().find(|s| s.name == "nosave").expect("nosave");
    let save = online.iter().find(|s| s.name == "save").expect("save");
    assert!(nosave.count > 0, "{nosave:?}");
    assert!(save.count > 0, "{save:?}");
    // Both rules produce a max that includes replies inside the window.
    assert!(nosave.max_overlap_ms.unwrap() > 0.0, "{nosave:?}");
    assert!(save.max_overlap_ms.unwrap() > 0.0, "{save:?}");

    let first = summary.first_write.clone().expect("first write");
    assert!(!first.per_key.is_empty());
    assert!(
        first
            .per_key
            .iter()
            .all(|write| write.send_ns >= save_start),
        "a write before first_write_after_ns was used"
    );

    let on_disk = loadgen::SegmentsFile::read(&segments).expect("segments on disk");
    let offline = classify_file(&records, &on_disk, summary.anchor_mono_ns, true).expect("offline");
    for name in ["nosave", "save"] {
        let a = online.iter().find(|s| s.name == name).unwrap();
        let b = offline.segments.iter().find(|s| s.name == name).unwrap();
        assert_eq!(a.count, b.count, "{name} count");
    }
    let offline_first = offline.first_write.expect("offline first write");
    let online_first = summary.first_write.expect("online first write");
    assert_eq!(offline_first.per_key.len(), online_first.per_key.len());
    for (offline, online) in offline_first
        .per_key
        .iter()
        .zip(online_first.per_key.iter())
    {
        assert_eq!(offline.key_index, online.key_index);
        assert_eq!(offline.send_ns, online.send_ns);
    }
}

#[test]
fn open_loop_offline_aggregate_reads_the_stream_back() {
    let dir = scratch_dir("open-aggregate");
    let segments = dir.join("segments.json");
    let records = dir.join("records.bin");
    let stop = dir.join("stop");
    let t = now_mono();
    write_file(
        &segments,
        &segments_json(&[("all", "save", t, t + 1_000_000_000_000)], None, None),
    );
    let (addr, server) = spawn_server(1, hash_responder(Duration::ZERO));
    let mut config = base_config(addr);
    config.mode = Mode::Open;
    config.rate = 500.0;
    config.duration = Duration::from_secs(2);
    config.stop_file = Some(stop);
    config.segments_file = Some(segments.clone());
    config.records_file = Some(records.clone());
    let summary = run_with_stop(config, &spec_hash(), Duration::from_millis(200));
    server.join().expect("server join");
    assert!(summary.requests > 0);
    let on_disk = loadgen::SegmentsFile::read(&segments).expect("segments");
    let offline =
        classify_file(&records, &on_disk, summary.anchor_mono_ns, false).expect("offline");
    assert_eq!(offline.segments[0].count, summary.requests);
    assert_eq!(offline.segments[0].max_overlap_ms, None);
    assert!(offline.first_write.is_none());
}

// --------------------------------------------------------------------------
// L7: a client that died of an error makes stop_reason Error.
// --------------------------------------------------------------------------

#[test]
fn transport_error_wins_over_the_stop_file() {
    let dir = scratch_dir("stop-error");
    let stop = dir.join("stop");
    write_file(&stop, "stop");
    let mut config = base_config("127.0.0.1:1".to_string());
    config.stop_file = Some(stop);
    config.duration = Duration::from_millis(50);
    let summary = run(&config, &spec_hash()).expect("run returns the summary");
    assert!(summary.transport_errors > 0);
    assert_eq!(summary.stop_reason, loadgen::StopReason::Error);
}
