//! ADR-0010 (c) step 3-i / MED-1 / I14 half 2: a marked (attached) table may
//! not be MOVEd/RENAMEd into another store on the same thread.
//!
//! This is Opus's P1 probe as a test: store A attaches `h`, then the SAFE
//! `take_object` / `set_owned_object` pair (the MOVE/RENAME primitives) moves
//! the table into store B. The install-side owner check (`Db::set_object` via
//! `view::clone_owner`) must abort the in-flight save (bump the counter, log
//! once, `abort_all`) and then install the now-unmarked table. Without it,
//! store A's pump copies the table while store B holds a live write handle on
//! it (the P1 violation).
//!
//! The second test is the control: a same-store move (Db 0 -> Db 1 of store A)
//! is unchanged -- the clone stays open under owner A, the table stays marked,
//! and A's own pump copies it.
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
        "ferrokv-cross-store-{name}-{}-{nanos}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).expect("create test dir");
    dir
}

fn big_table(store: &mut KvStore) {
    let (fields, value_len) = if cfg!(miri) {
        (8, 16 * 1024)
    } else {
        (1200, 512)
    };
    let db = store.db(0).expect("db0");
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

fn marked(db: &mut keyspace::Db, key: &[u8]) -> bool {
    let obj = db.object(key).expect("installed table");
    // SAFETY: a Hash/Set hashtable value is its live table; the pointer is only
    // read for the marker tag.
    unsafe {
        encodings::hashtable::view::hashtable_is_marked(
            obj.as_ptr() as *const encodings::hashtable::Hashtable
        )
    }
}

#[test]
fn cross_store_move_refuses() {
    let dir = unique_dir("refuse");
    let mut store_a = KvStore::new();
    let mut store_b = KvStore::new();
    big_table(&mut store_a);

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
    // Anti-vacuity: A's clone is open, its table is marked, and nothing pumped.
    assert_eq!(keyspace::run_open(run_a.id()), 1, "A's clone of h is open");
    assert_eq!(keyspace::open_count(), 1, "exactly A's clone is open");
    assert!(
        marked(store_a.db(0).expect("A db0"), b"h"),
        "precondition: A's table is attached (marked)"
    );
    let (started0, open0) = encodings::hashtable::view::debug_run_copy_started(run_a.id());
    assert_eq!((started0, open0), (0, 1), "nothing pumped A's clone yet");

    // SAFE cross-store move of the attached table (MOVE/RENAME primitives).
    let aborts0 = keyspace::debug_cross_store_move_aborts();
    keyspace::snapshot_stream::set_test_wait_deadline(Some(
        Instant::now() + Duration::from_secs(5),
    ));
    let obj = store_a
        .db(0)
        .expect("A db0")
        .take_object(b"h")
        .expect("take h");
    store_b
        .db(0)
        .expect("B db0")
        .set_owned_object(b"h", obj, None);

    // Observe every state BEFORE any assertion can skip teardown (a bounded RED:
    // with the owner check removed this must fail on the counter, not hang).
    let aborts = keyspace::debug_cross_store_move_aborts() - aborts0;
    let installed_marked = marked(store_b.db(0).expect("B db0"), b"h");
    let open_after = keyspace::open_count();
    let (started, _) = encodings::hashtable::view::debug_run_copy_started(run_a.id());
    // Step 5: a HashWrite through store B succeeds on the installed table.
    let write_created = {
        let mut hw = match store_b
            .db(0)
            .expect("B db0")
            .lookup_hash_write_unless_due(b"h", |_| false)
        {
            HashWriteLookup::Hash(hw) => hw,
            _ => panic!("moved hash missing"),
        };
        let created = hw.set(b"after", b"v", -1, false).created;
        drop(hw);
        created
    };

    // Teardown (the decision's order): abort the traversal, then the writer,
    // still under the 5 s wait deadline set above.
    let _ = store_a.db(0).expect("A db0").abort_snapshot();
    keyspace::abort_all();
    let writer = handle_a.wait();
    keyspace::snapshot_stream::set_test_wait_deadline(None);
    drop(store_b);
    let _ = std::fs::remove_dir_all(&dir);

    // Assertions in the decision's order.
    assert_eq!(
        aborts, 1,
        "the install-side owner check aborted the cross-store move"
    );
    assert!(
        !installed_marked,
        "the installed table is no longer attached"
    );
    assert_eq!(open_after, 0, "the abort closed A's open clone");
    assert_eq!(started, 0, "the cross-store move never pumped A's clone");
    assert!(
        write_created,
        "a HashWrite::set through store B succeeds on the installed table"
    );
    assert!(writer.is_err(), "A's writer ended aborted");
}

#[test]
fn same_store_move_does_not_abort() {
    let dir = unique_dir("same");
    let mut store_a = KvStore::new();
    big_table(&mut store_a);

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

    // SAFE same-store move: Db 0 -> Db 1 of store A.
    let aborts0 = keyspace::debug_cross_store_move_aborts();
    let obj = store_a
        .db(0)
        .expect("A db0")
        .take_object(b"h")
        .expect("take h");
    store_a
        .db(1)
        .expect("A db1")
        .set_owned_object(b"h", obj, None);
    let aborts = keyspace::debug_cross_store_move_aborts() - aborts0;
    let owner_open = encodings::hashtable::view::open_count_for(store_a.owner());
    let installed_marked = marked(store_a.db(1).expect("A db1"), b"h");
    let (started0, open0) = encodings::hashtable::view::debug_run_copy_started(run_a.id());

    // A's own pump copies the moved-clone-bearing table.
    store_a.snapshot_pump(Instant::now());
    let (started1, open1) = encodings::hashtable::view::debug_run_copy_started(run_a.id());

    let _ = store_a.db(0).expect("A db0").abort_snapshot();
    keyspace::abort_all();
    let _ = handle_a.wait();
    let _ = std::fs::remove_dir_all(&dir);

    assert_eq!(aborts, 0, "a same-store move is not a cross-store abort");
    assert!(
        installed_marked,
        "the clone (and its marker) travels with a same-store move"
    );
    assert_eq!(
        owner_open, 1,
        "A's clone stays open under owner A after the move"
    );
    assert_eq!(
        (started0, open0),
        (0, 1),
        "nothing pumped the moved table before A's own pump"
    );
    assert!(
        started1 >= 1 || open1 == 0,
        "A's own pump copies (or copies and seals) the moved table: started={started1} open={open1}"
    );
    assert_eq!(keyspace::open_count(), 0, "teardown closed every clone");
}
