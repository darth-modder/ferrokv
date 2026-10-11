#![forbid(unsafe_code)]
use alloc_acct::{AccountedAllocator, used_bytes};
use keyspace::Db;
use std::alloc::Layout;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

#[global_allocator]
static ALLOC: AccountedAllocator = AccountedAllocator;

fn rss_bytes() -> usize {
    let status = std::fs::read_to_string("/proc/self/status").expect("proc status");
    let line = status
        .lines()
        .find(|s| s.starts_with("VmRSS:"))
        .expect("VmRSS");
    line.split_whitespace()
        .nth(1)
        .expect("RSS value")
        .parse::<usize>()
        .expect("RSS number")
        * 1024
}
fn main() {
    let args: Vec<String> = std::env::args().collect();
    assert_eq!(args.len(), 3, "usage: p0_4_mem CASE COUNT");
    let case = args[1].as_str();
    assert!(["a", "b", "c", "a_num"].contains(&case));
    let n: usize = args[2].parse().expect("count");
    let value: &[u8] = match case {
        "a" | "b" => b"abcdefghijklmnop",
        "a_num" => b"1234567890123456",
        _ => b"xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx",
    };
    assert_eq!(value.len(), if case == "c" { 100 } else { 16 });
    let ttl = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_millis() as i64
        + 3_600_000;
    let class_24 = alloc_acct::usable_size(Layout::from_size_align(24, 8).expect("layout"));
    let class_48 = alloc_acct::usable_size(Layout::from_size_align(48, 8).expect("layout"));
    let before = used_bytes();
    let rss_before = rss_bytes();
    let mut db = Db::new();
    let start = Instant::now();
    let mut last_cron = start;
    for i in 0..n {
        let key = format!("{i:016x}");
        db.set(
            key.as_bytes(),
            value,
            if case == "b" && i % 2 == 0 {
                Some(ttl)
            } else {
                None
            },
        );
        if last_cron.elapsed() >= Duration::from_millis(1) {
            db.rehash_microseconds(1_000);
            last_cron = Instant::now();
        }
    }
    while db.rehashing() {
        db.rehash_microseconds(1_000);
    }
    let mem = db.memory();
    let after = used_bytes();
    let rss_after = rss_bytes();
    println!(
        "protocol=Benchmark Protocol v1 case={case} n={n} allocator={} before={before} after={after} delta={} entry={} table={} expires_index={} version_metadata={} rss_before={rss_before} rss_after={rss_after} elapsed_ms={} class_24={class_24} class_48={class_48}",
        if cfg!(feature = "jemalloc") {
            "jemalloc-lg3"
        } else if cfg!(feature = "mimalloc") {
            "mimalloc"
        } else {
            "system"
        },
        after.saturating_sub(before),
        mem.entry,
        mem.table,
        mem.expires_index,
        mem.version_metadata,
        start.elapsed().as_millis()
    );
    std::hint::black_box(&db);
}
