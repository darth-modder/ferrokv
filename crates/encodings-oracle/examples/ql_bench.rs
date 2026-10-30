//! Micro-benchmark of quicklist push and pop with no view attached (ADR-0008 perf sanity:
//! the only added work is one `B_SHARED` bit test per listpack write). Best of 9 runs.
//! `cargo run --release -p encodings-oracle --example ql_bench`
use encodings::quicklist::{End, Quicklist};
use std::time::Instant;

fn run(fill: i32, depth: i32, n: usize, val: &[u8]) -> (f64, f64) {
    let mut ql = Quicklist::new(fill, depth);
    let t = Instant::now();
    for i in 0..n {
        if i % 2 == 0 {
            ql.push_tail(val).unwrap();
        } else {
            ql.push_head(val).unwrap();
        }
    }
    let push = t.elapsed().as_nanos() as f64 / n as f64;
    let t = Instant::now();
    for i in 0..n {
        let _ = ql.pop_with(if i % 2 == 0 { End::Head } else { End::Tail }, |_| ());
    }
    let pop = t.elapsed().as_nanos() as f64 / n as f64;
    assert_eq!(ql.count(), 0);
    (push, pop)
}

fn main() {
    let val = vec![b'x'; 100];
    for (fill, depth) in [(-2, 0), (-2, 1), (-5, 0)] {
        let (mut bp, mut bq) = (f64::MAX, f64::MAX);
        for _ in 0..9 {
            let (p, q) = run(fill, depth, 1_000_000, &val);
            bp = bp.min(p);
            bq = bq.min(q);
        }
        println!("fill {fill} depth {depth}: push {bp:.1} ns/op, pop {bq:.1} ns/op");
    }
}

// Size-class allocators: the quicklist queries the block's size class, so AccountedAllocator
// must be the global allocator.
#[cfg(any(feature = "jemalloc", feature = "mimalloc"))]
alloc_acct::install_global_allocator!();
