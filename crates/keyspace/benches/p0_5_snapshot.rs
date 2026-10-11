use alloc_acct::{AccountedAllocator, Category, category_bytes, set_thread_slot};
use hdrhistogram::Histogram;
use keyspace::Db;
use keyspace::snapshot_stream::{StreamHandle, visit, writer};
use std::hint::black_box;
use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

#[global_allocator]
static ALLOC: AccountedAllocator = AccountedAllocator;

const BASELINE_SECS: u64 = 3;
const BUFFER_LIMIT: usize = 8 * 1024 * 1024;
const MEM_FLOOR_BYTES: u64 = 1_000_000_000;

/// Set by the 1 Hz memory watcher thread when `MemAvailable` falls below the floor. Checked
/// by the pacing loop and the preload, so `/proc/meminfo` is never read on the hot path.
static MEM_LOW: AtomicBool = AtomicBool::new(false);
/// CPU to pin snapshot writer threads to, or -1 for none (`--pin`).
static WRITER_CPU: std::sync::atomic::AtomicI32 = std::sync::atomic::AtomicI32::new(-1);

fn key(i: usize) -> [u8; 16] {
    let mut out = [b'0'; 16];
    let mut n = i;
    for b in out.iter_mut().rev() {
        let x = n & 15;
        *b = b"0123456789abcdef"[x];
        n >>= 4;
    }
    out
}
fn value(i: usize, version: u32) -> [u8; 100] {
    let mut out = [b'x'; 100];
    out[..8].copy_from_slice(&(i as u64).to_le_bytes());
    out[8..12].copy_from_slice(&version.to_le_bytes());
    out
}
fn random(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}
fn available() -> io::Result<u64> {
    let info = std::fs::read_to_string("/proc/meminfo")?;
    let kb = info
        .lines()
        .find_map(|s| {
            s.strip_prefix("MemAvailable:")?
                .split_whitespace()
                .next()?
                .parse::<u64>()
                .ok()
        })
        .ok_or_else(|| io::Error::other("MemAvailable missing"))?;
    Ok(kb * 1024)
}

/// Average CPU MHz across online CPUs, from `/proc/cpuinfo`.
fn cpu_mhz() -> Option<f64> {
    let info = std::fs::read_to_string("/proc/cpuinfo").ok()?;
    let mut sum = 0.0;
    let mut n = 0u32;
    for line in info.lines() {
        if let Some(rest) = line.strip_prefix("cpu MHz")
            && let Some(v) = rest.split(':').nth(1)
            && let Ok(mhz) = v.trim().parse::<f64>()
        {
            sum += mhz;
            n += 1;
        }
    }
    (n > 0).then_some(sum / f64::from(n))
}

/// One-minute load average, first field of `/proc/loadavg`.
fn load1() -> Option<f64> {
    std::fs::read_to_string("/proc/loadavg")
        .ok()?
        .split_whitespace()
        .next()?
        .parse()
        .ok()
}

/// Background hygiene threads: a 1 Hz memory watcher that flips [`MEM_LOW`], and a 5 s
/// MHz/load sampler that writes to the run log (stderr). Stops when `stop` is set.
fn start_watchers(stop: Arc<AtomicBool>) -> Vec<std::thread::JoinHandle<()>> {
    let mem_stop = stop.clone();
    let mem = std::thread::Builder::new()
        .name("mem-watch".into())
        .spawn(move || {
            while !mem_stop.load(Ordering::Relaxed) {
                match available() {
                    Ok(bytes) if bytes < MEM_FLOOR_BYTES => {
                        MEM_LOW.store(true, Ordering::Relaxed);
                    }
                    _ => {}
                }
                std::thread::sleep(Duration::from_secs(1));
            }
        })
        .expect("spawn mem watcher");
    let sample_stop = stop;
    let sampler = std::thread::Builder::new()
        .name("sample-log".into())
        .spawn(move || {
            let start = Instant::now();
            while !sample_stop.load(Ordering::Relaxed) {
                std::thread::sleep(Duration::from_secs(5));
                eprintln!(
                    "sample,t_s={:.0},mhz={:.0},load1={:.2},mem_available_bytes={}",
                    start.elapsed().as_secs_f64(),
                    cpu_mhz().unwrap_or(f64::NAN),
                    load1().unwrap_or(f64::NAN),
                    available().unwrap_or(0),
                );
            }
        })
        .expect("spawn sampler");
    vec![mem, sampler]
}

#[cfg(target_os = "linux")]
fn pin_current_thread(cpu: usize) {
    // SAFETY: cpu_set_t is plain data; CPU_ZERO/CPU_SET write within it and
    // sched_setaffinity(0, ..) refers to the calling thread with a size that matches.
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        libc::CPU_ZERO(&mut set);
        libc::CPU_SET(cpu, &mut set);
        let _ = libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &set);
    }
}

/// Pin the snapshot writer thread by finding its TID under `/proc/self/task`.
#[cfg(target_os = "linux")]
fn pin_writer(cpu: usize) {
    if let Ok(entries) = std::fs::read_dir("/proc/self/task") {
        for entry in entries.flatten() {
            let comm = entry.path().join("comm");
            if std::fs::read_to_string(comm).is_ok_and(|s| s.trim() == "snapshot-writer") {
                if let Ok(tid) = entry.file_name().to_string_lossy().parse::<i32>() {
                    // SAFETY: as in pin_current_thread, but for an explicit thread id.
                    unsafe {
                        let mut set: libc::cpu_set_t = std::mem::zeroed();
                        libc::CPU_ZERO(&mut set);
                        libc::CPU_SET(cpu, &mut set);
                        let _ = libc::sched_setaffinity(
                            tid,
                            std::mem::size_of::<libc::cpu_set_t>(),
                            &set,
                        );
                    }
                }
                return;
            }
        }
    }
}

#[cfg(not(target_os = "linux"))]
fn pin_current_thread(_cpu: usize) {}

#[cfg(not(target_os = "linux"))]
fn pin_writer(_cpu: usize) {}
struct Stats {
    hist: Histogram<u64>,
    ops: u64,
    secs: f64,
    peak: usize,
    duration: f64,
}
type SnapshotOutput = (StreamHandle, Vec<u32>, PathBuf);
fn run(
    db: &mut Db,
    versions: &mut [u32],
    seed: &mut u64,
    rate: Option<f64>,
    snapshot: Option<(PathBuf, u64)>,
) -> io::Result<(Stats, Option<SnapshotOutput>)> {
    let mut hist =
        Histogram::<u64>::new_with_bounds(1, 60_000_000_000, 3).map_err(io::Error::other)?;
    let mut handle = None;
    let mut expected = None;
    let mut path = None;
    let mut traversing = false;
    let mut budget = 0;
    if let Some((p, b)) = snapshot {
        let (sink, h) = writer(&p, BUFFER_LIMIT)?;
        let cpu = WRITER_CPU.load(Ordering::Relaxed);
        if cpu >= 0 {
            pin_writer(cpu as usize);
        }
        expected = Some(versions.to_vec());
        path = Some(p);
        db.start_snapshot(sink);
        handle = Some(h);
        traversing = true;
        budget = b;
    }
    let start = Instant::now();
    let mut next_traverse = start;
    let mut next_due = start;
    let mut ops = 0u64;
    let mut peak = 0usize;
    loop {
        if let Some(r) = rate {
            let interval = Duration::from_secs_f64(1.0 / r);
            if ops != 0 {
                next_due += interval;
            }
            while Instant::now() < next_due {
                std::hint::spin_loop();
            }
        }
        let op_start = if rate.is_some() {
            next_due
        } else {
            Instant::now()
        };
        if traversing && Instant::now() >= next_traverse {
            traversing = db.snapshot_step_budget(Duration::from_micros(budget));
            next_traverse = Instant::now() + Duration::from_millis(1);
            if !traversing {
                drop(db.finish_snapshot());
            }
        }
        let i = random(seed) as usize % versions.len();
        let k = key(i);
        if random(seed).is_multiple_of(10) {
            versions[i] = versions[i].wrapping_add(1);
            db.set(&k, &value(i, versions[i]), None);
        } else {
            black_box(db.get(&k));
        }
        let latency = Instant::now()
            .duration_since(op_start)
            .as_nanos()
            .min(60_000_000_000) as u64;
        hist.record(latency.max(1)).map_err(io::Error::other)?;
        ops += 1;
        if ops.is_multiple_of(4096) {
            peak = peak.max(category_bytes(Category::SnapshotBuffer));
        }
        if handle.is_some() && MEM_LOW.load(Ordering::Relaxed) {
            db.abort_snapshot();
            return Err(io::Error::other(
                "MemAvailable fell below 1 GB; cell aborted",
            ));
        }
        if let Some(h) = &handle {
            if !traversing && h.is_finished() {
                break;
            }
        } else if start.elapsed() >= Duration::from_secs(BASELINE_SECS) {
            break;
        }
    }
    let secs = start.elapsed().as_secs_f64();
    let peak = peak.max(handle.as_ref().map_or(0, StreamHandle::peak_bytes));
    Ok((
        Stats {
            hist,
            ops,
            secs,
            peak,
            duration: secs,
        },
        handle.map(|h| (h, expected.expect("expected"), path.expect("path"))),
    ))
}
fn verify(path: &PathBuf, expected: &[u32]) -> io::Result<()> {
    let mut seen = vec![0u8; expected.len().div_ceil(8)];
    let mut count = 0;
    visit(path, |r| {
        if r.db != 0 || r.key.len() != 16 || r.expire.is_some() {
            return Err(io::Error::other("bad metadata"));
        }
        let text = std::str::from_utf8(&r.key).map_err(io::Error::other)?;
        let i = usize::from_str_radix(text, 16).map_err(io::Error::other)?;
        if i >= expected.len() {
            return Err(io::Error::other("unexpected key"));
        }
        let slot = &mut seen[i / 8];
        let mask = 1 << (i % 8);
        if *slot & mask != 0 {
            return Err(io::Error::other("duplicate key"));
        }
        *slot |= mask;
        if r.value != value(i, expected[i]) {
            return Err(io::Error::other("value differs from T"));
        }
        count += 1;
        Ok(())
    })?;
    if count != expected.len() {
        return Err(io::Error::other("missing keys"));
    }
    Ok(())
}
fn emit(dataset: &str, mode: &str, rep: u32, budget: u64, phase: &str, s: &Stats, verified: &str) {
    println!(
        "{dataset},{mode},{rep},{budget},{phase},{},{:.6},{:.1},{},{},{},{},{},{:.6},{verified}",
        s.ops,
        s.secs,
        s.ops as f64 / s.secs,
        s.hist.value_at_quantile(0.50),
        s.hist.value_at_quantile(0.99),
        s.hist.value_at_quantile(0.999),
        s.hist.max(),
        s.peak,
        s.duration
    );
}
/// Remove `--pin <executor_cpu>[,<writer_cpu>]` from `args` and return the parsed CPUs.
fn take_pin(args: &mut Vec<String>) -> Option<(usize, Option<usize>)> {
    let pos = args.iter().position(|a| a == "--pin")?;
    if pos + 1 >= args.len() {
        return None;
    }
    let spec = args[pos + 1].clone();
    args.drain(pos..=pos + 1);
    let mut it = spec.split(',');
    let exec = it.next()?.trim().parse::<usize>().ok()?;
    let writer = it.next().and_then(|s| s.trim().parse::<usize>().ok());
    Some((exec, writer))
}

fn main() -> io::Result<()> {
    set_thread_slot(0);
    let mut args: Vec<String> = std::env::args().collect();
    if let Some((exec, writer)) = take_pin(&mut args) {
        pin_current_thread(exec);
        if let Some(w) = writer {
            WRITER_CPU.store(w as i32, Ordering::Relaxed);
        }
        eprintln!("pinned executor_cpu={exec} writer_cpu={writer:?}");
    }
    let stop = Arc::new(AtomicBool::new(false));
    let watchers = start_watchers(stop.clone());
    let result = if args.get(1).is_some_and(|arg| arg == "--stall") {
        stall(&args)
    } else {
        run_bench(&args)
    };
    stop.store(true, Ordering::Relaxed);
    for watcher in watchers {
        let _ = watcher.join();
    }
    result
}

fn run_bench(args: &[String]) -> io::Result<()> {
    if args.len() != 6 {
        return Err(io::Error::other(
            "usage: p0_5_snapshot KEYS REPS BUDGET_US OUTPUT_DIR DATASET [--pin E[,W]]",
        ));
    }
    let n: usize = args[1].parse().map_err(io::Error::other)?;
    let reps: u32 = args[2].parse().map_err(io::Error::other)?;
    let budget: u64 = args[3].parse().map_err(io::Error::other)?;
    let out = PathBuf::from(&args[4]);
    std::fs::create_dir_all(&out)?;
    let dataset = &args[5];
    let mut db = Db::new();
    let mut versions = vec![0u32; n];
    for i in 0..n {
        db.set(&key(i), &value(i, 0), None);
        if i % 100_000 == 0 && MEM_LOW.load(Ordering::Relaxed) {
            return Err(io::Error::other("preload aborted: MemAvailable below 1 GB"));
        }
    }
    eprintln!(
        "loaded keys={} entry_bytes={} table_bytes={}",
        n,
        db.memory().entry,
        db.memory().table
    );
    let mut seed = 0x2314_8765_abcd_ef01;
    println!(
        "dataset,mode,rep,budget_us,phase,ops,seconds,ops_per_s,p50_ns,p99_ns,p999_ns,max_ns,peak_buffer_bytes,snapshot_seconds,verified"
    );
    for rep in 1..=reps {
        let (cal, _) = run(&mut db, &mut versions, &mut seed, None, None)?;
        let max_rate = cal.ops as f64 / cal.secs;
        for (mode, rate, baseline) in [
            ("max", None, cal),
            (
                "fixed70",
                Some(max_rate * 0.7),
                run(
                    &mut db,
                    &mut versions,
                    &mut seed,
                    Some(max_rate * 0.7),
                    None,
                )?
                .0,
            ),
        ] {
            emit(dataset, mode, rep, budget, "baseline", &baseline, "na");
            let path = out.join(format!("{dataset}-{mode}-rep{rep}-b{budget}.kss"));
            let (snap, output) = run(
                &mut db,
                &mut versions,
                &mut seed,
                rate,
                Some((path.clone(), budget)),
            )?;
            let (handle, expected, _) = output.expect("snapshot");
            handle.wait()?;
            verify(&path, &expected)?;
            emit(dataset, mode, rep, budget, "snapshot", &snap, "yes");
            std::fs::remove_file(path)?;
        }
    }
    Ok(())
}

fn stall(args: &[String]) -> io::Result<()> {
    if args.len() != 5 {
        return Err(io::Error::other(
            "usage: p0_5_snapshot --stall KEYS REPS OUTPUT_DIR",
        ));
    }
    let n: usize = args[2].parse().map_err(io::Error::other)?;
    let reps: u32 = args[3].parse().map_err(io::Error::other)?;
    let out = PathBuf::from(&args[4]);
    std::fs::create_dir_all(&out)?;
    let mut db = Db::new();
    for i in 0..n {
        db.set(&key(i), &value(i, 0), None);
        if i % 100_000 == 0 && MEM_LOW.load(Ordering::Relaxed) {
            return Err(io::Error::other("preload aborted: MemAvailable below 1 GB"));
        }
    }
    for mb in [16, 64, 128, 256] {
        let name = format!("large-{mb}");
        db.set(name.as_bytes(), &vec![b'a'; mb * 1024 * 1024], None);
    }
    println!("rep,size_mib,set_stall_ms,effective_serialize_mib_s,peak_buffer_bytes");
    for rep in 1..=reps {
        for mb in [16, 64, 128, 256] {
            if MEM_LOW.load(Ordering::Relaxed) {
                return Err(io::Error::other(
                    "stall cell aborted: MemAvailable below 1 GB",
                ));
            }
            let path = out.join(format!("stall-{mb}-rep{rep}.kss"));
            let (sink, handle) = writer(&path, BUFFER_LIMIT)?;
            let cpu = WRITER_CPU.load(Ordering::Relaxed);
            if cpu >= 0 {
                pin_writer(cpu as usize);
            }
            db.start_snapshot(sink);
            let name = format!("large-{mb}");
            let replacement = vec![b'b'; mb * 1024 * 1024];
            let start = Instant::now();
            db.set(name.as_bytes(), &replacement, None);
            let elapsed = start.elapsed().as_secs_f64();
            let peak = handle.peak_bytes();
            drop(db.abort_snapshot());
            let _ = handle.wait();
            println!(
                "{rep},{mb},{:.3},{:.1},{peak}",
                elapsed * 1000.0,
                mb as f64 / elapsed
            );
        }
    }
    Ok(())
}
