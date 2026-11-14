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

/// `debug_cross_store_move_aborts` is process-global: under libtest's in-process
/// harness (`cargo test`, `cargo miri test`) the control could observe the other
/// test's abort, so the two tests take this lock.
static SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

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
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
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
    // The install-side guard closes A's clone here, before any pump. Without it
    // this is 1: A's clone of `h` is still open while store B owns the table.
    let run_open_after = keyspace::run_open(run_a.id());

    // Discriminating pump: take B's LIVE write handle and table witness on the
    // moved table, then run A's SAFE pump. With the install-side guard A's run
    // is already closed and this pump has nothing to copy; without it A would
    // copy the table while B holds the live `TableMut` (the P1 violation).
    let (started, write_created) = {
        let mut hw = match store_b
            .db(0)
            .expect("B db0")
            .lookup_hash_write_unless_due(b"h", |_| false)
        {
            HashWriteLookup::Hash(hw) => hw,
            _ => panic!("moved hash missing"),
        };
        let (started, _open) = {
            let _tm = hw.table();
            let _spent = store_a.snapshot_pump(Instant::now() + Duration::from_millis(20));
            encodings::hashtable::view::debug_run_copy_started(run_a.id())
        };
        // Step 5: a HashWrite through store B succeeds on the installed table.
        let created = hw.set(b"after", b"v", -1, false).created;
        drop(hw);
        (started, created)
    };

    // Drive A's save to its natural end -- NO `abort_snapshot`: the install-side
    // guard already aborted it, so `finish_snapshot` takes the failed sink and
    // the writer must report "clone aborted" without committing a dump.
    let t0 = Instant::now();
    let mut finished = false;
    while t0.elapsed() < Duration::from_secs(8) {
        store_a.snapshot_pump(Instant::now() + Duration::from_millis(1));
        let db = store_a.db(0).expect("A db0");
        db.snapshot_step();
        if db.finish_snapshot().is_some() {
            finished = true;
            break;
        }
        if !db.snapshot_present() {
            break;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    let present = store_a.db(0).expect("A db0").snapshot_present();
    let writer = handle_a.wait();
    keyspace::snapshot_stream::set_test_wait_deadline(None);
    let rdb_exists = dir.join("a.rdb").exists();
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
    assert_eq!(
        run_open_after, 0,
        "the install-side abort closed A's clone before any pump"
    );
    assert_eq!(started, 0, "A's pump never copied the moved table");
    assert!(
        write_created,
        "a HashWrite::set through store B succeeds on the installed table"
    );
    assert!(finished, "A's save drove to its natural end");
    assert!(!present, "A's snapshot was taken down by the writer abort");
    let err = writer.expect_err("A's writer ended aborted, not Ok");
    assert!(
        err.to_string().contains("clone aborted"),
        "the writer reports the install-side abort: {err}"
    );
    assert!(!rdb_exists, "no RDB file is committed at A's target path");
}

#[test]
fn same_store_move_does_not_abort() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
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
