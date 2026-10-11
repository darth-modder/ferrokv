#![forbid(unsafe_code)]
use alloc_acct::AccountedAllocator;
use hashbrown::HashMap;
use keyspace::{Db, Record, SnapshotSink};
use std::io::{BufWriter, Write};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
static MAX_CRON_NS: AtomicU64 = AtomicU64::new(0);

#[global_allocator]
static ALLOC: AccountedAllocator = AccountedAllocator;
struct DiscardSink;
impl SnapshotSink for DiscardSink {
    fn record(&mut self, _record: Record) {}
}
fn key(i: usize) -> Vec<u8> {
    format!("{i:016x}").into_bytes()
}
fn cpu_mhz() -> f64 {
    std::fs::read_to_string("/proc/cpuinfo")
        .expect("cpuinfo")
        .lines()
        .find(|line| line.starts_with("cpu MHz"))
        .and_then(|line| line.split(':').nth(1))
        .expect("cpu MHz")
        .trim()
        .parse()
        .expect("MHz number")
}
fn percentiles(label: &str, mut ns: Vec<u32>) {
    if let Ok(prefix) = std::env::var("P04_RAW_PREFIX") {
        let file =
            std::fs::File::create(format!("{prefix}-{label}.bin")).expect("raw latency file");
        let mut writer = BufWriter::new(file);
        for value in &ns {
            writer
                .write_all(&value.to_le_bytes())
                .expect("write latency");
        }
        writer.flush().expect("flush latency");
    }
    ns.sort_unstable();
    let n = ns.len();
    let p = |q: f64| {
        ns[((n as f64 * q).ceil() as usize)
            .saturating_sub(1)
            .min(n - 1)]
    };
    println!(
        "{label},count={n},p50_ns={},p99_ns={},p999_ns={},max_ns={}",
        p(0.5),
        p(0.99),
        p(0.999),
        ns[n - 1]
    );
}
fn cron(db: &mut Db, last: &mut Instant) {
    if last.elapsed() >= Duration::from_millis(1) {
        let started = Instant::now();
        db.rehash_microseconds(1_000);
        MAX_CRON_NS.fetch_max(
            started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
            Ordering::Relaxed,
        );
        *last = Instant::now();
    }
}
fn run_db(n: usize, snapshot: bool) {
    let mut db = Db::new();
    if snapshot {
        db.start_snapshot(Box::new(DiscardSink));
    }
    let mut times = Vec::with_capacity(n);
    let mut last = Instant::now();
    let mut growth_mhz = [0.0, 0.0];
    let mut growth_resize_max_ns = 0u64;
    let mut growth_resize_count = 0usize;
    for i in 0..n {
        if i == n / 10 {
            growth_mhz[0] = cpu_mhz();
        }
        if i == n * 9 / 10 {
            growth_mhz[1] = cpu_mhz();
        }
        let k = key(i);
        let table_before = db.memory().table;
        let start = Instant::now();
        db.set(&k, b"abcdefghijklmnop", None);
        let elapsed = start.elapsed().as_nanos().min(u32::MAX as u128) as u32;
        times.push(elapsed);
        if db.memory().table.abs_diff(table_before) >= 1_048_576 {
            growth_resize_count += 1;
            growth_resize_max_ns = growth_resize_max_ns.max(elapsed as u64);
        }
        cron(&mut db, &mut last);
    }
    percentiles(
        if snapshot {
            "snapshot_growth"
        } else {
            "growth"
        },
        times,
    );
    println!(
        "growth_freq10_mhz={} growth_freq90_mhz={} cron_max_ns={} resize_op_count={} resize_op_max_ns={}",
        growth_mhz[0],
        growth_mhz[1],
        MAX_CRON_NS.swap(0, Ordering::Relaxed),
        growth_resize_count,
        growth_resize_max_ns
    );
    if snapshot {
        db.abort_snapshot();
    }
    while db.rehashing() {
        db.rehash_microseconds(1_000);
    }
    let mut times = Vec::with_capacity(n);
    let mut delete_mhz = [0.0, 0.0];
    let mut delete_resize_max_ns = 0u64;
    let mut delete_resize_count = 0usize;
    for i in 0..n {
        if i == n / 10 {
            delete_mhz[0] = cpu_mhz();
        }
        if i == n * 9 / 10 {
            delete_mhz[1] = cpu_mhz();
        }
        let k = key(i);
        let table_before = db.memory().table;
        let start = Instant::now();
        assert!(db.delete(&k));
        let elapsed = start.elapsed().as_nanos().min(u32::MAX as u128) as u32;
        times.push(elapsed);
        if db.memory().table.abs_diff(table_before) >= 1_048_576 {
            delete_resize_count += 1;
            delete_resize_max_ns = delete_resize_max_ns.max(elapsed as u64);
        }
        cron(&mut db, &mut last);
    }
    percentiles(
        if snapshot {
            "snapshot_delete"
        } else {
            "mass_delete"
        },
        times,
    );
    println!(
        "delete_freq10_mhz={} delete_freq90_mhz={} cron_max_ns={} resize_op_count={} resize_op_max_ns={}",
        delete_mhz[0],
        delete_mhz[1],
        MAX_CRON_NS.swap(0, Ordering::Relaxed),
        delete_resize_count,
        delete_resize_max_ns
    );
}
fn run_hashbrown(n: usize) {
    let mut map = HashMap::<Vec<u8>, Vec<u8>>::new();
    let mut times = Vec::with_capacity(n);
    let mut hashbrown_mhz = [0.0, 0.0];
    let mut resize_max_ns = 0u64;
    let mut resize_count = 0usize;
    for i in 0..n {
        if i == n / 10 {
            hashbrown_mhz[0] = cpu_mhz();
        }
        if i == n * 9 / 10 {
            hashbrown_mhz[1] = cpu_mhz();
        }
        let k = key(i);
        let capacity_before = map.capacity();
        let start = Instant::now();
        map.insert(k, b"abcdefghijklmnop".to_vec());
        let elapsed = start.elapsed().as_nanos().min(u32::MAX as u128) as u32;
        times.push(elapsed);
        if map.capacity() != capacity_before {
            resize_count += 1;
            resize_max_ns = resize_max_ns.max(elapsed as u64);
        }
    }
    percentiles("hashbrown_growth", times);
    println!(
        "hashbrown_freq10_mhz={} hashbrown_freq90_mhz={} resize_op_count={} resize_op_max_ns={}",
        hashbrown_mhz[0], hashbrown_mhz[1], resize_count, resize_max_ns
    );
    std::hint::black_box(map.len());
}
fn main() {
    let args: Vec<_> = std::env::args().collect();
    assert_eq!(args.len(), 3, "usage: p0_4_latency PHASE N");
    let n: usize = args[2].parse().expect("N");
    println!(
        "protocol=Benchmark Protocol v1 phase={} n={} allocator={}",
        args[1],
        n,
        if cfg!(feature = "jemalloc") {
            "jemalloc-lg3"
        } else if cfg!(feature = "mimalloc") {
            "mimalloc"
        } else {
            "system"
        }
    );
    println!(
        "jemalloc_background_thread={:?} dismiss={}",
        alloc_acct::jemalloc_background_thread(),
        cfg!(all(target_os = "linux", not(feature = "no-dismiss")))
    );
    match args[1].as_str() {
        "growth" => run_db(n, false),
        "snapshot" => run_db(n, true),
        "hashbrown" => run_hashbrown(n),
        _ => panic!("unknown phase"),
    }
}
