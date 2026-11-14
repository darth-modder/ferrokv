//! ADR-0010 (c) step 3-i / MED-1 / T9: a store's safe pump must never touch
//! another store's clone.
//!
//! This is Opus's P1b probe (step2b scratch) with its final assertion inverted,
//! plus the non-vacuity half: two `KvStore`s on one thread, a live
//! `HashWrite` + `TableMut` on store A's attached table, then the safe
//! `&mut` pump of store B. Store B's pump must leave A's clone untouched; then
//! A's own pump (after the handle is dropped) must copy it.
//!
//! Guard: the `st.owner == owner` head selection in `view::pump` (MED-1).
//! Unscoped, store B's pump copies store A's attached table while A's
//! `TableMut` is live, and the first assertion fails.
#![allow(clippy::disallowed_methods)]
use keyspace::KvStore;
use keyspace::hash::HashWriteLookup;
use keyspace::snapshot_stream::writer_rdb_with_cap;
use std::time::{Duration, Instant};

// The jemalloc/mimalloc runs query block size classes, which is only defined
// for blocks from AccountedAllocator, so the test binary installs it globally
// like the sibling integration crates; under Miri (or without those features)
// the macro is a no-op.
#[cfg(all(any(feature = "jemalloc", feature = "mimalloc"), not(miri)))]
alloc_acct::install_global_allocator!();

fn unique_dir(name: &str) -> std::path::PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let dir = std::env::temp_dir().join(format!(
        "ferrokv-two-store-{name}-{}-{nanos}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).expect("create test dir");
    dir
}

#[test]
fn two_store_pump_scoped() {
    let dir = unique_dir("scoped");
    // Miri: a small but still attachable (> 64 KiB) table keeps the
    // interpreter bounded; the shape is identical.
    let (fields, value_len) = if cfg!(miri) {
        (8, 16 * 1024)
    } else {
        (1200, 512)
    };
    let mut store_a = KvStore::new();
    let mut store_b = KvStore::new();
    {
        let db = store_a.db(0).expect("db0");
        let mut h = db.hash_create(b"h");
        for i in 0..fields {
            h.set(
                format!("f{i:04}").as_bytes(),
                &vec![b'x'; value_len],
                -1,
                false,
            );
        }
    }
    let mut counts = [(0usize, 0usize); 16];
    counts[0] = (1, 0);
    let (sink_a, handle_a) =
        writer_rdb_with_cap(dir.join("a.rdb"), 512 << 20, 1 << 20, counts, None).unwrap();
    let run_a = keyspace::new_run();
    store_a.db(0).expect("db0").start_snapshot_run(
        sink_a,
        keyspace::DEFAULT_CLONE_MAX_BYTES,
        &run_a,
    );
    // Precondition: A's clone is open and nothing has pumped it yet.
    assert_eq!(keyspace::run_open(run_a.id()), 1, "A's clone of h is open");
    let (started0, open0) = encodings::hashtable::view::debug_run_copy_started(run_a.id());
    assert_eq!(started0, 0, "nothing has pumped A's clone yet");
    assert_eq!(open0, 1);

    let mut hw = match store_a
        .db(0)
        .expect("db0")
        .lookup_hash_write_unless_due(b"h", |_| false)
    {
        HashWriteLookup::Hash(hw) => hw,
        _ => panic!("hash missing"),
    };
    let tm = hw.table();

    // The triggering op: SAFE `&mut self` pump of a DIFFERENT store while A's
    // write handle is live.
    let spent_b = store_b.snapshot_pump(Instant::now() + Duration::from_millis(20));
    let (started_b, open_b) = encodings::hashtable::view::debug_run_copy_started(run_a.id());
    assert_eq!(
        started_b, 0,
        "MED-1: store B's safe pump must not copy store A's attached table (spent {spent_b:?})"
    );
    assert_eq!(open_b, 1, "A's clone is still open after B's pump");

    let _ = &tm;
    drop(hw);

    // Non-vacuity: A's own pump does copy the clone.
    store_a.snapshot_pump(Instant::now());
    let (started_a, _) = encodings::hashtable::view::debug_run_copy_started(run_a.id());
    assert!(
        started_a >= 1,
        "non-vacuity: store A's own pump copies A's clone"
    );

    store_a.db(0).expect("db0").abort_snapshot();
    keyspace::abort_all();
    let _ = handle_a.wait();
    assert_eq!(keyspace::open_count(), 0, "every clone is closed");
    std::fs::remove_dir_all(&dir).expect("remove the test dir");
}
