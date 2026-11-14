//! ADR-0010 (c) step 3-i / MED-1 residual / Q1(a): a `Db` moved out of its
//! store by safe `mem::swap` makes `KvStore::snapshot_pump` refuse.
//!
//! Shape: store A attaches its table; a Db swap puts that Db into store B, so
//! store A now holds a foreign (owner B) Db while A's attached table lives
//! outside it with no `&mut` witness. A live `TableMut` is taken through store
//! B's `&mut` on the moved Db. `store_a.snapshot_pump` must refuse: abort every
//! clone thread-wide, log once, return `ZERO`, and copy nothing.
//!
//! Guard: the `db.owner != self.owner` refusal in `KvStore::snapshot_pump`.
//! With it removed, store A's scoped pump copies its own (owner A) clone while
//! the foreign store holds the live `TableMut`; the assertions below fail and
//! the message reports the copy.
#![allow(clippy::disallowed_methods)]
use keyspace::KvStore;
use keyspace::hash::HashWriteLookup;
use keyspace::snapshot_stream::writer_rdb_with_cap;
use std::time::{Duration, Instant};

#[cfg(all(any(feature = "jemalloc", feature = "mimalloc"), not(miri)))]
alloc_acct::install_global_allocator!();

fn unique_dir(name: &str) -> std::path::PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let dir = std::env::temp_dir().join(format!(
        "ferrokv-swapped-db-{name}-{}-{nanos}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).expect("create test dir");
    dir
}

#[test]
fn swapped_in_foreign_db_refuses_pump() {
    let dir = unique_dir("refuse");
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
    assert_eq!(keyspace::run_open(run_a.id()), 1, "A's clone of h is open");
    let (started0, _) = encodings::hashtable::view::debug_run_copy_started(run_a.id());
    assert_eq!(started0, 0, "nothing has pumped A's clone yet");

    // Safe code moves A's Db (owner A, with the attached table) into store B.
    std::mem::swap(store_a.db(0).expect("A db0"), store_b.db(0).expect("B db0"));
    // Store A now holds a foreign (owner B) Db, so its own attached table with
    // a live handle lives outside it. Take the live handle through store B.
    let mut hw = match store_b
        .db(0)
        .expect("moved db0")
        .lookup_hash_write_unless_due(b"h", |_| false)
    {
        HashWriteLookup::Hash(hw) => hw,
        _ => panic!("moved hash missing"),
    };
    let tm = hw.table();

    let before = keyspace::debug_pump_refusals();
    let spent = store_a.snapshot_pump(Instant::now());
    let (started, open) = encodings::hashtable::view::debug_run_copy_started(run_a.id());
    // L7: assert the state the claim is about first, before the timing proxy
    // (`spent == ZERO`), so a guard-removed run names the copy/abort failure.
    assert_eq!(started, 0, "Q1(a): the refusal must copy nothing");
    assert_eq!(
        keyspace::open_count(),
        0,
        "Q1(a): the refusal aborts every clone on the thread"
    );
    assert_eq!(
        spent,
        Duration::ZERO,
        "Q1(a): a store holding a foreign Db must refuse to pump; the unchecked \
         pump copied {started} clone(s) and left {open} open"
    );
    assert_eq!(
        keyspace::debug_pump_refusals() - before,
        1,
        "Q1(a): the refusal is recorded (and logs once)"
    );

    let _ = &tm;
    drop(hw);
    // The snapshot lives in the moved Db (now store B's db0): finish it and
    // join the writer. `abort_all` above already closed the clone.
    store_b.db(0).expect("moved db0").abort_snapshot();
    keyspace::abort_all();
    let _ = handle_a.wait();
    std::fs::remove_dir_all(&dir).expect("remove the test dir");
}
