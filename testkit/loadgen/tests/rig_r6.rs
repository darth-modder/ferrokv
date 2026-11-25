//! The r6 acceptance tests (rig-design §9 r6 and the v7 loadgen additions):
//! synthetic-server segment exactness, offline aggregate == online, first
//! write per key, WRONGTYPE -> reply_errors, SREM/SADD reply semantics, the
//! HSCAN cursor loop and calibration, and expected_missing.

use loadgen::{Mode, RunConfig, Spec, Summary, read_records, run};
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
    // Prefer Cargo's target tmp dir (inside the workspace, not /tmp).
    let base = option_env!("CARGO_TARGET_TMPDIR")
        .map(PathBuf::from)
        .unwrap_or_else(std::env::temp_dir);
    let dir = base.join(format!(
        "loadgen-r6-{tag}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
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

fn write_segments(path: &Path, body: &str) {
    std::fs::write(path, body).expect("write segments");
}

#[test]
fn segments_are_exact_and_offline_aggregate_matches_online() {
    let dir = scratch_dir("segments");
    let stop = dir.join("stop");
    let segments = dir.join("segments.json");
    let records = dir.join("records.bin");
    write_segments(
        &segments,
        r#"{"segments":{"all":[0,1000000000000000000]},"first_write_after_ns":0}"#,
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
    let offline = loadgen::classify(
        &records_on_disk,
        &segments_on_disk,
        summary.anchor_mono_ns,
        true,
    );
    assert_eq!(offline.segments, online);
    assert_eq!(offline.first_write, summary.first_write);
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

fn set_rewrite_spec() -> Spec {
    Spec::parse(
        r#"{"type":"set","keys":["k"],"entries_per_key":100,"hget_value_bytes":8,
            "ops":[{"cmd":"SETREWRITE","weight":1}]}"#,
    )
    .unwrap()
}

#[test]
fn srem_then_sadd_reply_semantics_and_both_are_writes() {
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
    let summary = run(&config, &set_rewrite_spec()).expect("run");
    server.join().expect("server join");

    assert_eq!(summary.reply_errors, 0, "{:?}", summary.error_samples);
    assert_eq!(summary.requests % 2, 0, "{summary:?}");
    assert!(summary.requests >= 2);
    let commands = seen.lock().unwrap();
    assert_eq!(commands[0], "SREM");
    assert_eq!(commands[1], "SADD");
    for pair in commands.chunks(2) {
        assert_eq!(pair[0], "SREM");
        assert_eq!(pair[1], "SADD");
    }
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
    let summary = run(&config, &set_rewrite_spec()).expect("run");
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
    // 100 us * c = 10 ms at c = 100; the fixed round trip is ~3%.
    assert!((90..=100).contains(&calibration.count), "{calibration:?}");
    assert!(
        (calibration.mean_us - 10_000.0).abs() <= 1_500.0,
        "{calibration:?}"
    );
}

#[test]
fn expected_missing_suppresses_nil_and_recreate_after_the_threshold() {
    let dir = scratch_dir("missing");
    let without = dir.join("without.json");
    let with = dir.join("with.json");
    let records = dir.join("records.bin");
    write_segments(
        &without,
        r#"{"segments":{"all":[0,1000000000000000000]},"first_write_after_ns":0}"#,
    );
    write_segments(
        &with,
        r#"{"segments":{"all":[0,1000000000000000000]},"first_write_after_ns":0,"expected_missing_after_ns":0}"#,
    );
    let (addr, server) = spawn_server(
        2,
        Arc::new(|args: &[Vec<u8>], _| {
            let name = String::from_utf8_lossy(&args[0]).to_ascii_uppercase();
            match name.as_str() {
                // The key is gone: HGET nil, HSET recreates a small hash.
                "HGET" => (b"$-1\r\n".to_vec(), Duration::ZERO),
                _ => (b":1\r\n".to_vec(), Duration::ZERO),
            }
        }),
    );

    let mut first = base_config(addr.clone());
    first.duration = Duration::from_millis(120);
    first.segments_file = Some(without);
    let before = run(&first, &spec_hash()).expect("run without expected_missing");
    assert!(before.reply_errors > 0, "{before:?}");
    assert_eq!(before.expected_missing, 0);

    let mut second = base_config(addr);
    second.duration = Duration::from_millis(120);
    second.segments_file = Some(with);
    second.records_file = Some(records.clone());
    let after = run(&second, &spec_hash()).expect("run with expected_missing");
    server.join().expect("server join");
    assert_eq!(after.reply_errors, 0, "{:?}", after.error_samples);
    assert!(after.expected_missing > 0, "{after:?}");
    let records = read_records(&records).expect("records");
    assert!(
        records.iter().any(|record| record.was_expected_missing()),
        "no record carried the expected-missing flag"
    );
}
