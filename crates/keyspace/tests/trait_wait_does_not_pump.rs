//! H2 (Opus final 2b P1): the public safe `SnapshotSink::wait_not_hard_blocked`
//! must never pump. This integration test is a separate crate, exactly like a
//! downstream user: it holds a live keyspace write handle (`HashWrite` +
//! `TableMut`) on the attached table and calls the trait method while an
//! over-cap slot is held behind the unsealed clone.
//!
//! Guard: the non-pumping loop in `StreamSink::wait_not_hard_blocked` (and its
//! `park_not_hard_blocked` forward). Restoring the old pumping forward
//! (`self.shared.wait_not_hard_blocked()`) credits `take_pump_ns()` and seals
//! the clone, so both assertions below fail.
#![allow(clippy::disallowed_methods)]
use keyspace::hash::HashWriteLookup;
use keyspace::snapshot_stream::{Acquire, writer_rdb_with_cap};
use keyspace::{KvStore, SnapshotSink};
use std::time::{Duration, Instant};

// The jemalloc/mimalloc runs query block size classes, which is only defined for blocks
// from AccountedAllocator, so the test binary installs it globally like the lib tests;
// under Miri (or without those features) the macro is a no-op.
#[cfg(all(any(feature = "jemalloc", feature = "mimalloc"), not(miri)))]
alloc_acct::install_global_allocator!();

fn unique_dir(name: &str) -> std::path::PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let dir = std::env::temp_dir().join(format!(
        "ferrokv-trait-wait-{name}-{}-{nanos}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).expect("create test dir");
    dir
}

#[test]
fn trait_wait_not_hard_blocked_never_pumps_with_a_live_write_handle() {
    let dir = unique_dir("no-pump");
    // Miri: a small table keeps the interpreter bounded; the shape (live write
    // handle + trait wait on a held over-cap slot) is identical.
    let (fields, value_len) = if cfg!(miri) {
        (8, 16 * 1024)
    } else {
        (1200, 512)
    };
    let mut store = KvStore::new();
    let db = store.db(0).expect("db0");
    {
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
    let run = keyspace::new_run();
    #[allow(clippy::disallowed_methods)] // FUNNEL TEST: direct start-of-save attach (2b H2).
    db.start_snapshot_run(sink_a, keyspace::DEFAULT_CLONE_MAX_BYTES, &run);
    assert_eq!(keyspace::run_open(run.id()), 1, "the clone of h is open");
    let (started0, _) = encodings::hashtable::view::debug_run_copy_started(run.id());
    assert_eq!(started0, 0, "nothing copied yet");

    let (sink_b, handle_b) =
        writer_rdb_with_cap(dir.join("b.rdb"), 512 << 20, 1024, counts, None).unwrap();
    let slot = match sink_b.try_acquire_slot() {
        Acquire::Got(s) => s,
        _ => panic!("slot must be free"),
    };
    // A live keyspace write handle on the attached table.
    let mut hw = match db.lookup_hash_write_unless_due(b"h", |_| false) {
        HashWriteLookup::Hash(hw) => hw,
        _ => panic!("hash missing"),
    };
    let tm = hw.table();
    keyspace::snapshot_stream::set_test_wait_deadline(Some(
        Instant::now() + Duration::from_millis(50),
    ));
    assert_eq!(
        keyspace::run_open(run.id()),
        1,
        "clone still open right before the call"
    );
    let _ = keyspace::take_pump_ns();
    // PUBLIC SAFE CALL from a downstream crate, write handle live:
    let released = SnapshotSink::wait_not_hard_blocked(&*sink_b);
    let pump_ns = keyspace::take_pump_ns();
    let open_after = keyspace::run_open(run.id());
    keyspace::snapshot_stream::set_test_wait_deadline(None);
    eprintln!("H2 trait wait: pump_ns={pump_ns} run_open_after={open_after} released={released}");
    assert_eq!(
        pump_ns, 0,
        "the public safe trait wait must not pump (a live write handle defeats I14)"
    );
    assert_eq!(
        open_after, 1,
        "the unsealed clone stayed open: the trait call ran no copy"
    );
    assert!(
        !released,
        "the deadline ended the non-pumping park loop (the slot is still held by us)"
    );
    let (started1, open1) = encodings::hashtable::view::debug_run_copy_started(run.id());
    assert_eq!(
        (started1, open1),
        (0, 1),
        "no clone copy started during the trait wait"
    );
    // The `TableMut` value stayed live across the call (the point of the
    // test); its last use lets the `HashWrite` borrow end, and `HashWrite`
    // has a destructor so dropping it ends the store borrow.
    let _ = &tm;
    drop(hw);
    drop(slot);
    let db = store.db(0).expect("db0");
    assert!(db.snapshot_present(), "the snapshot was not aborted");
    db.abort_snapshot();
    keyspace::abort_all();
    drop(sink_b);
    let _ = handle_a.wait();
    let _ = handle_b.wait();
    std::fs::remove_dir_all(&dir).ok();
}
