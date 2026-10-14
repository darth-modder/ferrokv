use alloc_acct::{AccountedAllocator, Category, category_bytes, set_thread_slot};
use hdrhistogram::Histogram;
use keyspace::snapshot_stream::{StreamHandle, visit, writer};
use keyspace::{Db, Record, SnapshotSink};
use std::collections::HashMap;
use std::hint::black_box;
use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

#[global_allocator]
static ALLOC: AccountedAllocator = AccountedAllocator;

const BASELINE_SECS: u64 = 3;
/// Calibration run length. A short burst understates sustained capacity (D1: ~10.5%), so
/// "70%" would really be ~63%. 30 s is long enough that `max_rate` means sustained capacity.
const CALIBRATION_SECS: u64 = 30;
const BUFFER_LIMIT: usize = 8 * 1024 * 1024;
const MEM_FLOOR_BYTES: u64 = 1_000_000_000;
/// Width of each recorded histogram interval. Base-first baseline runs are merged down to
/// the snapshot's window at this granularity, so matching does not depend on pair order.
const INTERVAL_SECS: f64 = 0.25;
/// Two-sided in-run scaling-frequency skew threshold (about 5%).
const MHZ_SKEW: f64 = 0.95;

/// Set by the 1 Hz memory watcher thread when `MemAvailable` falls below the floor. Checked
/// by the pacing loop and the preload, so `/proc/meminfo` is never read on the hot path.
static MEM_LOW: AtomicBool = AtomicBool::new(false);
/// CPU to pin snapshot writer threads to, or -1 for none (`--pin`).
static WRITER_CPU: std::sync::atomic::AtomicI32 = std::sync::atomic::AtomicI32::new(-1);
/// Pinned executor CPU (`--pin`), or -1 when unpinned. `scaling_cur_freq` is read for this
/// CPU so the MHz check reflects the core the benchmark actually runs on.
static EXEC_CPU: std::sync::atomic::AtomicI32 = std::sync::atomic::AtomicI32::new(-1);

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

/// Instantaneous scaling frequency (MHz) of the pinned executor CPU, read from its
/// `scaling_cur_freq`. Falls back to cpu0 when the benchmark is not pinned.
fn cpu_scaling_mhz() -> Option<f64> {
    let cpu = EXEC_CPU.load(Ordering::Relaxed).max(0);
    let read = |n: i32| {
        std::fs::read_to_string(format!(
            "/sys/devices/system/cpu/cpu{n}/cpufreq/scaling_cur_freq"
        ))
    };
    read(cpu)
        .or_else(|_| read(0))
        .ok()?
        .trim()
        .parse::<f64>()
        .ok()
        .map(|khz| khz / 1000.0)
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

fn swap_used() -> Option<u64> {
    let info = std::fs::read_to_string("/proc/meminfo").ok()?;
    let field = |name: &str| -> Option<u64> {
        info.lines().find_map(|line| {
            line.strip_prefix(name)?
                .split_whitespace()
                .next()?
                .parse::<u64>()
                .ok()
        })
    };
    Some((field("SwapTotal:")? - field("SwapFree:")?) * 1024)
}

fn quiet_before(rep: u32, mode: &str) -> io::Result<(f64, u64)> {
    let deadline = Instant::now() + Duration::from_secs(600);
    loop {
        let load = load1().ok_or_else(|| io::Error::other("load average unavailable"))?;
        let swap = swap_used().ok_or_else(|| io::Error::other("swap usage unavailable"))?;
        let mhz = cpu_scaling_mhz().ok_or_else(|| io::Error::other("CPU MHz unavailable"))?;
        let mem = available()?;
        eprintln!(
            "pre_rep,rep={rep},mode={mode},load1={load:.2},swap_bytes={swap},mhz={mhz:.0},mem_available_bytes={mem}"
        );
        if mem < MEM_FLOOR_BYTES {
            return Err(io::Error::other("MemAvailable below 1 GB"));
        }
        if load < 0.5 {
            return Ok((mhz, swap));
        }
        if Instant::now() >= deadline {
            return Err(io::Error::other(
                "machine did not become quiet within 10 minutes",
            ));
        }
        std::thread::sleep(Duration::from_secs(10));
    }
}

/// Two-sided throttle check: reject a pair when either run's in-run median MHz is more than
/// ~5% below the other's, on the pinned executor CPU. The idle pre-run rule is gone: idle
/// frequency is noise.
fn mhz_skewed(a: f64, b: f64) -> bool {
    let ok = |x: f64| x.is_finite() && x > 0.0;
    ok(a) && ok(b) && (a < b * MHZ_SKEW || b < a * MHZ_SKEW)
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
                    cpu_scaling_mhz().unwrap_or(f64::NAN),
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
        assert_eq!(
            libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &set),
            0,
            "pin executor CPU"
        );
    }
}

/// Pin the snapshot writer thread by finding its TID under `/proc/self/task`.
#[cfg(target_os = "linux")]
fn pin_writer(cpu: usize) {
    for _ in 0..100 {
        if let Ok(entries) = std::fs::read_dir("/proc/self/task") {
            for entry in entries.flatten() {
                let comm = entry.path().join("comm");
                if std::fs::read_to_string(comm).is_ok_and(|s| s.trim() == "snapshot-writer") {
                    let tid = entry
                        .file_name()
                        .to_string_lossy()
                        .parse::<i32>()
                        .expect("numeric writer TID");
                    // SAFETY: as in pin_current_thread, but for an explicit thread id.
                    unsafe {
                        let mut set: libc::cpu_set_t = std::mem::zeroed();
                        libc::CPU_ZERO(&mut set);
                        libc::CPU_SET(cpu, &mut set);
                        assert_eq!(
                            libc::sched_setaffinity(
                                tid,
                                std::mem::size_of::<libc::cpu_set_t>(),
                                &set,
                            ),
                            0,
                            "pin writer CPU"
                        );
                    }
                    return;
                }
            }
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    panic!("snapshot-writer TID not found for CPU pinning");
}

#[cfg(not(target_os = "linux"))]
fn pin_current_thread(_cpu: usize) {}

#[cfg(not(target_os = "linux"))]
fn pin_writer(_cpu: usize) {}
fn new_hist() -> Histogram<u64> {
    Histogram::<u64>::new_with_bounds(1, 60_000_000_000, 3).expect("histogram bounds")
}

/// One completed recording interval (nominally [`INTERVAL_SECS`] long) of a run.
struct Interval {
    hist: Histogram<u64>,
    ops: u64,
    secs: f64,
}

struct Stats {
    hist: Histogram<u64>,
    ops: u64,
    secs: f64,
    peak: usize,
    duration: f64,
    duty: f64,
    cpu_mhz_median: f64,
    cpu_mhz_min: f64,
    intervals: Vec<Interval>,
}

impl Stats {
    /// Merge the first `k` intervals into a view covering a common window. Snapshot and
    /// baseline are truncated to the same interval count, so pair matching is independent
    /// of which run happened first.
    fn windowed(&self, k: usize) -> Stats {
        let k = k.min(self.intervals.len());
        let mut hist = new_hist();
        let mut ops = 0u64;
        let mut secs = 0.0;
        for interval in &self.intervals[..k] {
            hist += &interval.hist;
            ops += interval.ops;
            secs += interval.secs;
        }
        Stats {
            hist,
            ops,
            secs,
            peak: self.peak,
            duration: secs,
            duty: self.duty,
            cpu_mhz_median: self.cpu_mhz_median,
            cpu_mhz_min: self.cpu_mhz_min,
            intervals: Vec::new(),
        }
    }
}
struct DiscardSink;
impl SnapshotSink for DiscardSink {
    fn record(&mut self, _record: Record) {}
    fn record_raw(
        &mut self,
        _db: u32,
        _key: &[u8],
        _value: keyspace::ValueRef<'_>,
        _expire: Option<i64>,
    ) {
    }
}
type SnapshotOutput = (StreamHandle, Vec<u32>, PathBuf);
fn run(
    db: &mut Db,
    versions: &mut [u32],
    seed: &mut u64,
    rate: Option<f64>,
    snapshot: Option<(PathBuf, u64, f64)>,
    discard_sink: bool,
    baseline_seconds: f64,
) -> io::Result<(Stats, Option<SnapshotOutput>)> {
    let mut handle = None;
    let mut expected = None;
    let mut path = None;
    let mut traversing = false;
    let mut budget = 0;
    let mut floor = 0.0;
    if let Some((p, b, f)) = snapshot {
        if discard_sink {
            db.start_snapshot(Box::new(DiscardSink));
        } else {
            let (sink, h) = writer(&p, BUFFER_LIMIT)?;
            let cpu = WRITER_CPU.load(Ordering::Relaxed);
            if cpu >= 0 {
                pin_writer(cpu as usize);
            }
            expected = Some(versions.to_vec());
            path = Some(p);
            db.start_snapshot(sink);
            handle = Some(h);
        }
        traversing = true;
        budget = b;
        floor = f;
    }
    let start = Instant::now();
    let mut intervals: Vec<Interval> = Vec::new();
    let mut cur = new_hist();
    let mut cur_ops = 0u64;
    let mut next_interval = INTERVAL_SECS;
    // False once the measurement window closes. The open-loop tail is still served (so no
    // due op is dropped) but is not recorded, so its latency and time are not double-counted.
    let mut measuring = true;
    let mut next_due = start;
    let mut batch_left = 0usize;
    let mut traversal_ns = 0u128;
    let mut ops = 0u64;
    let mut peak = 0usize;
    let mut next_sample = Duration::from_secs(1);
    let mut last_sample_ops = 0u64;
    let mut last_sample_secs = 0.0;
    let mut first3_ops = None;
    let mut mhz_samples = Vec::new();
    // Set once the measurement window closes (writer finished, or the fixed baseline time
    // elapsed). The open-loop loop then keeps serving until every op due before this instant
    // has been recorded, so the tail is not silently dropped.
    let mut window_end: Option<Instant> = None;
    loop {
        if window_end.is_some() && rate.is_none() {
            break;
        }
        if let Some(r) = rate {
            if batch_left == 0 {
                batch_left = 64 + (random(seed) % 193) as usize;
                if ops != 0 {
                    let u = ((random(seed) >> 11) as f64 + 1.0) / ((1u64 << 53) as f64 + 1.0);
                    next_due += Duration::from_secs_f64((-u.ln()) * batch_left as f64 / r);
                }
                if let Some(end) = window_end
                    && next_due > end
                {
                    break;
                }
            }
            while Instant::now() < next_due {
                if traversing {
                    let now = Instant::now();
                    let deadline = (now + Duration::from_micros(budget)).min(next_due);
                    let before = Instant::now();
                    traversing = db.snapshot_step_slice(deadline, 3);
                    traversal_ns += before.elapsed().as_nanos();
                    if !traversing {
                        if handle.as_ref().is_some_and(StreamHandle::failed) {
                            return Err(io::Error::other("snapshot writer failed"));
                        }
                        drop(db.finish_snapshot());
                    }
                } else {
                    std::hint::spin_loop();
                }
            }
        }
        let op_start = if rate.is_some() {
            next_due
        } else {
            Instant::now()
        };
        if traversing && (traversal_ns as f64) < floor * start.elapsed().as_nanos() as f64 {
            let before = Instant::now();
            traversing = db.snapshot_step_slice(before + Duration::from_micros(budget), 3);
            traversal_ns += before.elapsed().as_nanos();
            if !traversing {
                if handle.as_ref().is_some_and(StreamHandle::failed) {
                    return Err(io::Error::other("snapshot writer failed"));
                }
                drop(db.finish_snapshot());
            }
        }
        let i = random(seed) as usize % versions.len();
        let k = key(i);
        if random(seed).is_multiple_of(10) {
            versions[i] = versions[i].wrapping_add(1);
            db.set(&k, &value(i, versions[i]), None);
        } else {
            black_box(db.get_ref(&k));
        }
        let latency = Instant::now()
            .duration_since(op_start)
            .as_nanos()
            .min(60_000_000_000) as u64;
        if measuring {
            cur.record(latency.max(1)).map_err(io::Error::other)?;
            cur_ops += 1;
            ops += 1;
            let elapsed = start.elapsed().as_secs_f64();
            while elapsed >= next_interval {
                intervals.push(Interval {
                    hist: std::mem::replace(&mut cur, new_hist()),
                    ops: cur_ops,
                    secs: INTERVAL_SECS,
                });
                cur_ops = 0;
                next_interval += INTERVAL_SECS;
            }
        }
        if rate.is_some() {
            batch_left -= 1;
        }
        if ops.is_multiple_of(4096) {
            peak = peak.max(category_bytes(Category::SnapshotBuffer));
            let elapsed = start.elapsed().as_secs_f64();
            if first3_ops.is_none() && elapsed >= 3.0 {
                first3_ops = Some((ops, elapsed));
                eprintln!(
                    "first3,ops={ops},seconds={elapsed:.3},ops_per_s={:.1}",
                    ops as f64 / elapsed
                );
            }
            if start.elapsed() >= next_sample {
                let mhz = cpu_scaling_mhz().unwrap_or(f64::NAN);
                eprintln!(
                    "timeline,t_s={elapsed:.3},ops_per_s={:.1},cpu_mhz={:.0},ops={ops}",
                    (ops - last_sample_ops) as f64 / (elapsed - last_sample_secs),
                    mhz,
                );
                if mhz.is_finite() {
                    mhz_samples.push(mhz);
                }
                last_sample_ops = ops;
                last_sample_secs = elapsed;
                next_sample += Duration::from_secs(1);
            }
        }
        if (handle.is_some() || discard_sink) && MEM_LOW.load(Ordering::Relaxed) {
            db.abort_snapshot();
            return Err(io::Error::other(
                "MemAvailable fell below 1 GB; cell aborted",
            ));
        }
        let window_closed = if let Some(h) = &handle {
            !traversing && h.is_finished()
        } else if discard_sink {
            !traversing
        } else {
            start.elapsed().as_secs_f64() >= baseline_seconds
        };
        if window_closed && window_end.is_none() {
            window_end = Some(Instant::now());
            // From here the fixed-rate loop may still serve the open-loop tail; that time and
            // those ops are outside the measured window.
            measuring = false;
        }
    }
    let secs = window_end.map_or_else(
        || start.elapsed().as_secs_f64(),
        |end| (end - start).as_secs_f64(),
    );
    if cur_ops > 0 {
        let covered = intervals.len() as f64 * INTERVAL_SECS;
        intervals.push(Interval {
            hist: cur,
            ops: cur_ops,
            secs: (secs - covered).max(0.0),
        });
    }
    let mut hist = new_hist();
    for interval in &intervals {
        hist += &interval.hist;
    }
    let peak = peak.max(handle.as_ref().map_or(0, StreamHandle::peak_bytes));
    mhz_samples.sort_by(f64::total_cmp);
    let median_mhz = mhz_samples
        .get(mhz_samples.len() / 2)
        .copied()
        .unwrap_or(f64::NAN);
    let min_mhz = mhz_samples.first().copied().unwrap_or(f64::NAN);
    Ok((
        Stats {
            hist,
            ops,
            secs,
            peak,
            duration: secs,
            duty: traversal_ns as f64 / (secs * 1e9),
            cpu_mhz_median: median_mhz,
            cpu_mhz_min: min_mhz,
            intervals,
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
#[allow(clippy::too_many_arguments)] // one CSV row carries the complete cell identity
fn emit(
    dataset: &str,
    mode: &str,
    rep: u32,
    budget: u64,
    floor: f64,
    phase: &str,
    s: &Stats,
    verified: &str,
) {
    println!(
        "{dataset},{mode},{rep},{budget},{floor:.3},{phase},{},{:.6},{:.1},{},{},{},{},{},{:.6},{:.3},{:.0},{:.0},{verified}",
        s.ops,
        s.secs,
        s.ops as f64 / s.secs,
        s.hist.value_at_quantile(0.50),
        s.hist.value_at_quantile(0.99),
        s.hist.value_at_quantile(0.999),
        s.hist.max(),
        s.peak,
        s.duration,
        s.duty * 100.0,
        s.cpu_mhz_median,
        s.cpu_mhz_min,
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
        EXEC_CPU.store(exec as i32, Ordering::Relaxed);
        if let Some(w) = writer {
            WRITER_CPU.store(w as i32, Ordering::Relaxed);
        }
        eprintln!("pinned executor_cpu={exec} writer_cpu={writer:?}");
    }
    let stop = Arc::new(AtomicBool::new(false));
    let watchers = start_watchers(stop.clone());
    let result = if args.get(1).is_some_and(|arg| arg == "--diagnose") {
        diagnose(&args)
    } else if args.get(1).is_some_and(|arg| arg == "--stall") {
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
    if args.len() != 7 {
        return Err(io::Error::other(
            "usage: p0_5_snapshot KEYS REPS SLICE_US FLOOR OUTPUT_DIR DATASET [--pin E[,W]]",
        ));
    }
    let n: usize = args[1].parse().map_err(io::Error::other)?;
    let reps: u32 = args[2].parse().map_err(io::Error::other)?;
    let budget: u64 = args[3].parse().map_err(io::Error::other)?;
    let floor: f64 = args[4].parse().map_err(io::Error::other)?;
    if !(1..=50).contains(&budget) || !(0.05..=1.0).contains(&floor) {
        return Err(io::Error::other("slice must be 1..50 us and floor >= 0.05"));
    }
    let out = PathBuf::from(&args[5]);
    std::fs::create_dir_all(&out)?;
    let dataset = &args[6];
    let selected_modes = std::env::var("P0_5_MODES").ok();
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
        "dataset,mode,rep,slice_us,floor,phase,ops,seconds,ops_per_s,p50_ns,p99_ns,p999_ns,max_ns,peak_buffer_bytes,snapshot_seconds,duty_pct,cpu_mhz_median,cpu_mhz_min,verified"
    );
    let mut rep = 1;
    let mut attempts = 0;
    // Snapshot window length per mode from the last valid pair, so a baseline that runs
    // first can be given the same window length.
    let mut prev_snap_secs: HashMap<String, f64> = HashMap::new();
    while rep <= reps {
        attempts += 1;
        if attempts > reps * 5 {
            return Err(io::Error::other("too many discarded repetitions"));
        }
        let (cal_mhz, _) = quiet_before(rep, "calibration")?;
        let (cal, _) = run(
            &mut db,
            &mut versions,
            &mut seed,
            None,
            None,
            false,
            CALIBRATION_SECS as f64,
        )?;
        let max_rate = cal.ops as f64 / cal.secs;
        eprintln!(
            "calibration,rep={rep},seconds={:.3},ops={},ops_per_s={:.1},mhz={cal_mhz:.0}",
            cal.secs, cal.ops, max_rate
        );
        let mut rows = Vec::new();
        let mut discard = false;
        for (mode, rate) in [
            ("max", None),
            ("fixed50", Some(max_rate * 0.5)),
            ("fixed70", Some(max_rate * 0.7)),
            ("fixed90", Some(max_rate * 0.9)),
        ] {
            if selected_modes
                .as_ref()
                .is_some_and(|selected| !selected.split(',').any(|m| m == mode))
            {
                continue;
            }
            // Alternate which run goes first. The baseline always runs for ~1.5x the expected
            // snapshot window and the pair is then merged down to a common interval count, so
            // matching does not depend on order.
            let snapshot_first = rep % 2 == 1;
            let paired_seed = seed;
            let path = out.join(format!("{dataset}-{mode}-rep{rep}-b{budget}.kss"));
            let (snap, baseline, pre_snap_mhz, pre_base_mhz, swap_before) = if snapshot_first {
                let (pre_snap_mhz, swap) = quiet_before(rep, &format!("{mode}:snapshot"))?;
                let (snap, output) = run(
                    &mut db,
                    &mut versions,
                    &mut seed,
                    rate,
                    Some((path.clone(), budget, floor)),
                    false,
                    BASELINE_SECS as f64,
                )?;
                let (handle, expected, _) = output.expect("snapshot");
                handle.wait()?;
                verify(&path, &expected)?;
                std::fs::remove_file(&path)?;
                seed = paired_seed;
                let (pre_base_mhz, _) = quiet_before(rep, &format!("{mode}:baseline"))?;
                let baseline = run(
                    &mut db,
                    &mut versions,
                    &mut seed,
                    rate,
                    None,
                    false,
                    (snap.secs * 1.5).max(BASELINE_SECS as f64),
                )?
                .0;
                (snap, baseline, pre_snap_mhz, pre_base_mhz, swap)
            } else {
                let (pre_base_mhz, swap) = quiet_before(rep, &format!("{mode}:baseline"))?;
                // Size the baseline from this mode's previous snapshot window. With the
                // alternating order, rep 2 base-first always has rep 1's snapshot to go on;
                // the throwaway-snapshot path (buggy seed/quiet) is gone.
                let target = prev_snap_secs
                    .get(mode)
                    .copied()
                    .filter(|d| *d > 0.0)
                    .unwrap_or(BASELINE_SECS as f64);
                let baseline = run(
                    &mut db,
                    &mut versions,
                    &mut seed,
                    rate,
                    None,
                    false,
                    (target * 1.5).max(BASELINE_SECS as f64),
                )?
                .0;
                seed = paired_seed;
                let (pre_snap_mhz, _) = quiet_before(rep, &format!("{mode}:snapshot"))?;
                let (snap, output) = run(
                    &mut db,
                    &mut versions,
                    &mut seed,
                    rate,
                    Some((path.clone(), budget, floor)),
                    false,
                    BASELINE_SECS as f64,
                )?;
                let (handle, expected, _) = output.expect("snapshot");
                handle.wait()?;
                verify(&path, &expected)?;
                std::fs::remove_file(&path)?;
                (snap, baseline, pre_snap_mhz, pre_base_mhz, swap)
            };
            let mhz_after = cpu_scaling_mhz().unwrap_or(0.0);
            let load_after = load1().unwrap_or(f64::NAN);
            let swap_after = swap_used().unwrap_or(u64::MAX);
            eprintln!(
                "post_rep,rep={rep},mode={mode},load1={load_after:.2},swap_bytes={swap_after},mhz={mhz_after:.0}"
            );
            // Merge only the intervals inside the snapshot's actual duration. The idle
            // pre-run rule is dropped; throttle detection is the two-sided in-run median at
            // ~5%, logged as a ratio.
            let matched = snap.secs.min(baseline.secs);
            let k = (matched / INTERVAL_SECS).floor() as usize;
            let baseline_w = baseline.windowed(k);
            let snap_w = snap.windowed(k);
            let throttled = mhz_skewed(snap.cpu_mhz_median, baseline.cpu_mhz_median);
            let mhz_ratio = if baseline.cpu_mhz_median > 0.0 {
                snap.cpu_mhz_median / baseline.cpu_mhz_median
            } else {
                f64::NAN
            };
            let order = if snapshot_first {
                "snap_first"
            } else {
                "base_first"
            };
            eprintln!(
                "paired,rep={rep},mode={mode},order={order},snap_window_s={:.3},baseline_window_s={:.3},matched_intervals={k},matched_seconds={:.3},snap_pre_mhz={pre_snap_mhz:.0},baseline_pre_mhz={pre_base_mhz:.0},snap_med_mhz={:.0},baseline_med_mhz={:.0},mhz_ratio={mhz_ratio:.3},throttled={throttled}",
                snap.secs,
                baseline.secs,
                k as f64 * INTERVAL_SECS,
                snap.cpu_mhz_median,
                baseline.cpu_mhz_median,
            );
            if throttled {
                eprintln!(
                    "discard,rep={rep},mode={mode},reason=throttling,mhz_ratio={mhz_ratio:.3}"
                );
                discard = true;
                break;
            }
            if k == 0 {
                eprintln!(
                    "discard,rep={rep},mode={mode},reason=window_too_short,snap_window_s={:.3}",
                    snap.secs
                );
                discard = true;
                break;
            }
            if snap.secs > baseline.secs {
                eprintln!(
                    "discard,rep={rep},mode={mode},reason=window_mismatch,snap_window_s={:.3},baseline_window_s={:.3}",
                    snap.secs, baseline.secs
                );
                discard = true;
                break;
            }
            if swap_after > swap_before.saturating_add(64 * 1024 * 1024) {
                eprintln!("discard,rep={rep},mode={mode},reason=swap_growth");
                discard = true;
                break;
            }
            prev_snap_secs.insert(mode.to_string(), snap.secs);
            rows.push((mode, baseline_w, snap_w));
        }
        if discard {
            continue;
        }
        for (mode, baseline, snap) in &rows {
            emit(
                dataset, mode, rep, budget, floor, "baseline", baseline, "na",
            );
            emit(dataset, mode, rep, budget, floor, "snapshot", snap, "yes");
        }
        rep += 1;
    }
    Ok(())
}

fn diagnose(args: &[String]) -> io::Result<()> {
    if args.len() != 7 {
        return Err(io::Error::other(
            "usage: p0_5_snapshot --diagnose baseline|snapshot|discard KEYS SECONDS SLICE_US OUTPUT_DIR [--pin E[,W]]",
        ));
    }
    let kind = args[2].as_str();
    if !matches!(kind, "baseline" | "snapshot" | "discard") {
        return Err(io::Error::other("unknown diagnostic kind"));
    }
    let n: usize = args[3].parse().map_err(io::Error::other)?;
    let seconds: f64 = args[4].parse().map_err(io::Error::other)?;
    let budget: u64 = args[5].parse().map_err(io::Error::other)?;
    let out = PathBuf::from(&args[6]);
    std::fs::create_dir_all(&out)?;
    let mut db = Db::new();
    let mut versions = vec![0u32; n];
    for i in 0..n {
        db.set(&key(i), &value(i, 0), None);
        if i % 100_000 == 0 && MEM_LOW.load(Ordering::Relaxed) {
            return Err(io::Error::other("preload aborted: MemAvailable below 1 GB"));
        }
    }
    eprintln!(
        "diagnostic_loaded,kind={kind},keys={n},entry_bytes={},table_bytes={}",
        db.memory().entry,
        db.memory().table
    );
    let _ = quiet_before(1, kind)?;
    let mut seed = 0x2314_8765_abcd_ef01;
    let snapshot = (kind != "baseline").then(|| (out.join("diagnostic.kss"), budget, 0.05));
    let (stats, output) = run(
        &mut db,
        &mut versions,
        &mut seed,
        None,
        snapshot,
        kind == "discard",
        seconds,
    )?;
    if let Some((handle, expected, path)) = output {
        handle.wait()?;
        verify(&path, &expected)?;
        std::fs::remove_file(path)?;
    }
    println!("kind,ops,seconds,ops_per_s,p50_ns,p99_ns,p999_ns,max_ns,duty_pct,peak_buffer_bytes");
    println!(
        "{kind},{},{:.6},{:.1},{},{},{},{},{:.3},{}",
        stats.ops,
        stats.secs,
        stats.ops as f64 / stats.secs,
        stats.hist.value_at_quantile(0.5),
        stats.hist.value_at_quantile(0.99),
        stats.hist.value_at_quantile(0.999),
        stats.hist.max(),
        stats.duty * 100.0,
        stats.peak,
    );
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
    println!("rep,size_mib,hook_ms,replace_ms,set_stall_ms,peak_buffer_bytes");
    for rep in 1..=reps {
        let _ = quiet_before(rep, "stall")?;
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
            let (hook, replace) = db.set_timed(name.as_bytes(), &replacement, None);
            let elapsed = start.elapsed().as_secs_f64();
            let peak = handle.peak_bytes();
            drop(db.abort_snapshot());
            let _ = handle.wait();
            println!(
                "{rep},{mb},{:.3},{:.3},{:.3},{peak}",
                hook.as_secs_f64() * 1000.0,
                replace.as_secs_f64() * 1000.0,
                elapsed * 1000.0
            );
        }
    }
    Ok(())
}
