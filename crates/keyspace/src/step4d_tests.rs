//! ADR-0010 (c) step 4d correctness rows, compiled in **both** builds
//! (`#[cfg(test)]`, no `snapshot-thread` gate):
//!
//! - G7: real field expiry (active and lazy) and intset conversion of an
//!   attached table during a save (dump = pre-image, pin 0 afterwards).
//! - G5: a value-table forced expansion above the 500% HARD fill under an open
//!   clone (dump = pre-image; the forced expansion happens at the same element
//!   count and fill as the C oracle's AVOID path).
//! - §2.2: the start-of-save prune of inert (`unmarked`, ≤ 32 KiB) index entries.
//!
//! The harness mirrors `clone_stream_tests::run_g7` and uses the public
//! `Db::start_snapshot_run`; that path is shared by both cargo feature builds.
#![allow(clippy::disallowed_methods)] // FUNNEL TEST: direct start-of-save attach in G7/G5/prune.

use super::*;
use crate::hash::ExpireFlag;
use crate::lazyfree;
use crate::snapshot_stream::writer_rdb_with_cap;
use alloc_acct::{Category, category_bytes};
use encodings::hashtable as ht;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::{Duration, Instant};

fn deadline() -> Instant {
    let secs = if cfg!(miri) {
        crate::MIRI_WAIT_SECS
    } else {
        120
    };
    Instant::now() + Duration::from_secs(secs)
}

fn artifact(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join("ferro-step4d-tests");
    std::fs::create_dir_all(&dir).expect("create test scratch directory");
    static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    dir.join(format!(
        "{name}-{}-{n}-{:016x}.rdb",
        std::process::id(),
        crate::test_seed_unique()
    ))
}

fn counts_for(n: usize) -> [(usize, usize); 16] {
    let mut counts = [(0, 0); 16];
    counts[0] = (n, 0);
    counts
}

struct Expected {
    db: u32,
    key: Vec<u8>,
    value: crate::rdb_probe::DumpValue,
    expire: Option<i64>,
    type_byte: u8,
}

fn hash_type_byte(map: &BTreeMap<Vec<u8>, (Vec<u8>, Option<i64>)>) -> u8 {
    if map.values().any(|(_, expiry)| expiry.is_some()) {
        crate::hash::RDB_TYPE_HASH_2
    } else {
        crate::hash::RDB_TYPE_HASH
    }
}

fn assert_dump_preimage(dump: &[u8], expected: &[Expected]) {
    let (by_key, _) = crate::rdb_probe::records_by_key(dump).expect("parse the dump sequentially");
    assert_eq!(
        by_key.len(),
        expected.len(),
        "dump has a record for a (db, key) outside the pre-image"
    );
    for want in expected {
        let id = (want.db, want.key.clone());
        let recs = by_key
            .get(&id)
            .unwrap_or_else(|| panic!("no record for pre-image key {:?}", want.key));
        assert_eq!(recs.len(), 1, "key {:?} appears once", want.key);
        assert_eq!(recs[0].db, want.db);
        assert_eq!(&recs[0].value, &want.value, "key {:?} content", want.key);
        assert_eq!(recs[0].expire, want.expire, "key {:?} TTL", want.key);
        assert_eq!(
            recs[0].type_byte, want.type_byte,
            "key {:?} frozen RDB type byte",
            want.key
        );
    }
}

fn make_hash(db: &mut Db, key: &[u8], fields: usize, big: bool) {
    let mut h = db.hash_create(key);
    for i in 0..fields {
        let value = if big && i == 0 {
            vec![b'v'; 70 * 1024]
        } else {
            format!("value-{i}").into_bytes()
        };
        h.set(format!("f{i}").as_bytes(), &value, -1, false);
    }
}

fn make_set(db: &mut Db, key: &[u8], members: usize, big: bool) {
    let first = if big {
        vec![b's'; 70 * 1024]
    } else {
        b"m0".to_vec()
    };
    let mut w = db.set_create_for_add(key, &first, members);
    for i in 0..members {
        let m = if big && i == 0 {
            vec![b's'; 70 * 1024]
        } else if big && i == 1 {
            vec![b't'; 70 * 1024]
        } else {
            format!("m{i}").into_bytes()
        };
        w.add(&m);
    }
}

fn drive_to_finish(store: &mut KvStore, run: &view::Run) {
    let end = deadline();
    loop {
        let scan_done = { store.db(0).expect("db").snapshot_scan_finished() };
        if scan_done && view::run_open(run.id()) == 0 {
            break;
        }
        assert!(Instant::now() < end, "clone never finished");
        store.snapshot_pump(Instant::now() + Duration::from_millis(20));
        if !store.db(0).expect("db").snapshot_scan_finished() {
            store.db(0).expect("db").snapshot_step();
        }
    }
    loop {
        if store.db(0).expect("db").finish_snapshot().is_some() {
            break;
        }
        assert!(Instant::now() < end, "finish never completed");
        std::thread::yield_now();
    }
}

fn wait_charges_zero(run: &view::Run) {
    let end = deadline();
    while run.bytes() != 0 {
        assert!(Instant::now() < end, "run charges never drained");
        std::thread::yield_now();
    }
    while run.pin() != 0 {
        assert!(Instant::now() < end, "run pin never drained");
        std::thread::yield_now();
    }
}

/// The G7 harness: build a large hash `h` and set `s`, optionally prepare them
/// (`pre`), capture the pre-image records, attach, apply `op`, finish, and
/// assert the dump holds each pre-image exactly once with the run balanced.
fn run_g7(name: &str, pre: impl FnOnce(&mut Db), op: impl FnOnce(&mut KvStore)) {
    let _serial = lazyfree::SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let _bio = lazyfree::BioGuard::new();
    lazyfree::ensure_started();
    let path = artifact(name);
    let mut store = KvStore::new();
    make_hash(store.db(0).expect("db"), b"h", 4, true);
    make_set(store.db(0).expect("db"), b"s", 4, true);
    pre(store.db(0).expect("db"));
    let expected_hash = crate::rdb_probe::expected_hash(store.db(0).expect("db"), b"h");
    let expected_set = crate::rdb_probe::expected_set(store.db(0).expect("db"), b"s");
    let hash_type = hash_type_byte(&expected_hash);
    let expire_h = store.db(0).expect("db").expire(b"h");
    let expire_s = store.db(0).expect("db").expire(b"s");
    let baseline = category_bytes(Category::SnapshotBuffer);
    let (sink, handle) =
        writer_rdb_with_cap(&path, 8 << 20, 512 << 20, counts_for(2), None).expect("rdb writer");
    let run = view::new_run();
    store
        .db(0)
        .expect("db")
        .start_snapshot_run(sink, DEFAULT_CLONE_MAX_BYTES, &run);
    op(&mut store);
    drive_to_finish(&mut store, &run);
    handle.wait().expect("dump commits");
    assert!(lazyfree::drain(Duration::from_secs(if cfg!(miri) {
        crate::MIRI_WAIT_SECS
    } else {
        60
    })));
    wait_charges_zero(&run);
    let dump = std::fs::read(&path).expect("dump");
    assert_dump_preimage(
        &dump,
        &[
            Expected {
                db: 0,
                key: b"h".to_vec(),
                value: crate::rdb_probe::DumpValue::Hash(expected_hash),
                expire: expire_h,
                type_byte: hash_type,
            },
            Expected {
                db: 0,
                key: b"s".to_vec(),
                value: crate::rdb_probe::DumpValue::Set(expected_set),
                expire: expire_s,
                type_byte: 2,
            },
        ],
    );
    assert_eq!(run.bytes(), 0, "charges balance");
    assert_eq!(run.pin(), 0, "{name}: pin balances");
    assert_eq!(view::open_count(), 0, "{name}: no open clone");
    assert_eq!(
        category_bytes(Category::SnapshotBuffer),
        baseline,
        "{name}: SnapshotBuffer baseline"
    );
    let _ = std::fs::remove_file(&path);
}

const FIELD_EXPIRY: i64 = 4_000_000_000_000;

/// G7: a real field expiry driven by **active** expiry (`remove_expired`) on
/// an attached hash during a save. The dump is the pre-image (the field is
/// still present with its expiry) and the pin is 0 afterwards.
///
/// Guard: the field delete's funnelled `pop` (`touch` captures the chain
/// before the entry is unlinked). RED: make `touch_cold` return before
/// `touch_slot`; the dump loses the expired field.
#[test]
fn g7_field_expiry_active_after_attach() {
    run_g7(
        "g7-field-expiry-active",
        |db| {
            let mut h = db.hash_write(b"h").expect("hash").expect("live");
            assert_eq!(
                h.set_expire(b"f0", FIELD_EXPIRY, ExpireFlag::Always),
                crate::hash::SetExpireResult::Successful
            );
        },
        |store| {
            let mut w = store
                .db(0)
                .expect("db")
                .hash_write(b"h")
                .expect("hash")
                .expect("live");
            let removed = w.remove_expired(FIELD_EXPIRY + 1, 64);
            assert_eq!(removed, vec![b"f0".to_vec()], "active expiry reclaimed f0");
        },
    );
}

/// G7: a real field expiry driven by **lazy** expiry: an HSET over the expired
/// field (the write path finds it under `ignore_ttl`, reports the lazy expiry,
/// and replaces it) on an attached hash during a save. The dump is the
/// pre-image (the old value with its expiry) and the pin is 0 afterwards.
///
/// Guard: the `Replace` probe's `EntryMut` mint (`touch` captures before
/// `entry_update` frees the old entry). RED: make `touch_cold` return before
/// `touch_slot`; the dump sees the post-image value.
#[test]
fn g7_field_expiry_lazy_after_attach() {
    run_g7(
        "g7-field-expiry-lazy",
        |db| {
            let mut h = db.hash_write(b"h").expect("hash").expect("live");
            assert_eq!(
                h.set_expire(b"f0", FIELD_EXPIRY, ExpireFlag::Always),
                crate::hash::SetExpireResult::Successful
            );
        },
        |store| {
            crate::hash::with_hash_now(FIELD_EXPIRY + 1, || {
                let mut w = store
                    .db(0)
                    .expect("db")
                    .hash_write(b"h")
                    .expect("hash")
                    .expect("live");
                let out = w.set(b"f0", b"post-image", -1, false);
                assert!(out.expired_overwritten, "lazy expiry reclaimed f0");
                assert!(out.created, "an expired overwrite counts as a creation");
            });
        },
    );
}

/// G7: intset conversion of an attached set during a save. The set is a
/// hashtable over 64 KiB at attach (two huge members); the op deletes the
/// non-integer members, adds integers, and converts to an intset, so the old
/// hashtable is released through `adopt` (pin) while the clone still owes the
/// pre-image. The dump is the pre-image and the pin returns to 0.
///
/// Guard: `ObjWrite::convert` frees the old marked table through `release` →
/// `adopt`, and the reclaim walk decrements the pin per entry. RED: drop the
/// `pin.shrink(bytes)` in `queue_entries`; the seal-time pin assertion fails.
#[test]
fn g7_intset_conversion_after_attach() {
    run_g7(
        "g7-intset-conversion",
        |_| {},
        |store| {
            let mut w = store
                .db(0)
                .expect("db")
                .set_write(b"s")
                .expect("set")
                .expect("live");
            assert!(w.add(b"7"));
            let first_huge = vec![b's'; 70 * 1024];
            let second_huge = vec![b't'; 70 * 1024];
            assert!(w.remove(&first_huge), "drop the first huge member");
            assert!(w.remove(&second_huge), "drop the second huge member");
            assert!(w.remove(b"m2"));
            assert!(w.remove(b"m3"));
            assert!(w.add(b"9"));
            w.maybe_convert_to_intset();
            assert_eq!(
                w.encoding(),
                Encoding::Intset,
                "the attached set converted to an intset during the save"
            );
        },
    );
}

// ---------------------------------------------------------------------------
// G5: a value-table forced expansion above the 500% HARD fill under an open
// clone. The hashtable starts at one bucket (capacity 7) with four fields (one
// of them 70 KiB, so the table is attached). Under AVOID a resize is forced
// once the fill would exceed 500%, i.e. at the 36th entry (36 * 100 > 7 * 500).
// ---------------------------------------------------------------------------

fn hash_table_ptr(db: &mut Db, key: &[u8]) -> *const ht::Hashtable {
    let entry = db.keys.get(key).expect("hash entry");
    assert!(!entry.is_string(), "hash value is a table");
    entry.value_ptr().as_ptr() as *const ht::Hashtable
}

/// G5: the value-table expansion storm under an open clone. The clone is
/// attached at four entries (capacity 7); inserting fresh fields forces the
/// 500% expansion while the clone is open. The dump must be the pre-image.
///
/// The forced expansion is asserted at the same element count and fill as the
/// C oracle (`g5_forced_expansion_and_max_chain_match_c_under_avoid` in
/// `crates/encodings-oracle/tests/hashtable_oracle.rs`): 36 entries at a
/// capacity of 7 (514%), which is seed-independent. Q10's max-chain equality is
/// proven by that oracle test with byte-identical seeds on both sides; this
/// keyspace test cannot align a seed because the server seeds the hashtable
/// process-wide (and reseeding would race parallel tests).
#[test]
fn g5_value_table_expansion_storm_under_clone() {
    let _serial = lazyfree::SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let _bio = lazyfree::BioGuard::new();
    lazyfree::ensure_started();
    let path = artifact("g5-storm");
    let mut store = KvStore::new();
    make_hash(store.db(0).expect("db"), b"h", 4, true);
    let expected = crate::rdb_probe::expected_hash(store.db(0).expect("db"), b"h");
    let baseline = category_bytes(Category::SnapshotBuffer);

    let db = store.db(0).expect("db");
    let ht0 = hash_table_ptr(db, b"h");
    // SAFETY: the hash is live and unreachable to a writer here.
    let initial = unsafe { ht::hashtable_get_stats_ht(ht0, 0, false).size };
    // SAFETY: the hash is live.
    assert!(
        !unsafe { ht::is_rehashing(ht0) },
        "the attach table is settled"
    );
    assert_eq!(initial, 7, "one bucket, seven slots");

    let (sink, handle) =
        writer_rdb_with_cap(&path, 8 << 20, 512 << 20, counts_for(1), None).expect("rdb writer");
    let run = view::new_run();
    store
        .db(0)
        .expect("db")
        .start_snapshot_run(sink, DEFAULT_CLONE_MAX_BYTES, &run);
    assert!(view::open_count() > 0, "the 70 KiB table is attached");

    let mut forced: Option<(usize, usize, usize)> = None;
    for i in 4..80 {
        let capacity_before = {
            let db = store.db(0).expect("db");
            let table = hash_table_ptr(db, b"h");
            // SAFETY: the hash is live between writes.
            unsafe { ht::hashtable_get_stats_ht(table, 0, false).size }
        };
        {
            let mut w = store
                .db(0)
                .expect("db")
                .hash_write(b"h")
                .expect("hash")
                .expect("live");
            w.set(
                format!("f{i}").as_bytes(),
                format!("value-{i}").as_bytes(),
                -1,
                false,
            );
        }
        let db = store.db(0).expect("db");
        let table = hash_table_ptr(db, b"h");
        // SAFETY: the hash is live between writes.
        let (used, capacity_after) = unsafe {
            (
                ht::hashtable_size(table),
                ht::hashtable_get_stats_ht(table, 0, false).size,
            )
        };
        if capacity_after > capacity_before && forced.is_none() {
            forced = Some((used, capacity_before, capacity_after));
        }
        if forced.is_some() {
            break;
        }
    }
    let (used, capacity, grown) = forced.expect("a forced expansion above the HARD fill limit");
    assert_eq!(used, 36, "the forced expansion is at 36 entries");
    assert_eq!(capacity, 7, "the pre-expansion capacity is one bucket");
    assert!(grown > capacity, "the table grew");
    assert!(
        used * 100 > capacity * 500,
        "the fill is above the 500% HARD"
    );

    drive_to_finish(&mut store, &run);
    handle.wait().expect("dump commits");
    assert!(lazyfree::drain(Duration::from_secs(if cfg!(miri) {
        crate::MIRI_WAIT_SECS
    } else {
        60
    })));
    wait_charges_zero(&run);
    let dump = std::fs::read(&path).expect("dump");
    assert_dump_preimage(
        &dump,
        &[Expected {
            db: 0,
            key: b"h".to_vec(),
            value: crate::rdb_probe::DumpValue::Hash(expected),
            expire: None,
            type_byte: crate::hash::RDB_TYPE_HASH,
        }],
    );
    assert_eq!(run.bytes(), 0, "charges balance");
    assert_eq!(run.pin(), 0, "pin balances");
    assert_eq!(view::open_count(), 0, "no open clone");
    assert_eq!(
        category_bytes(Category::SnapshotBuffer),
        baseline,
        "SnapshotBuffer baseline"
    );
    let _ = std::fs::remove_file(&path);
}

// ---------------------------------------------------------------------------
// §2.2 prune: the start-of-save walk drops inert (unmarked, ≤ 32 KiB) entries.
// ---------------------------------------------------------------------------

/// §2.2: a table that shrank below 32 KiB while attached stays indexed after
/// its clone seals (the M1 belt walks the index), so it is inert. The next
/// start-of-save walk prunes it: `large_index_charged` drops to 0.
///
/// Guard: the inert collection/removal folded into `Db::attach_large`. RED:
/// drop it; the inert entry survives the second save and the assertion fails. A
/// marked entry must never be pruned, so the test also checks the index is
/// retained while the clone is still open.
#[test]
fn prune_removes_inert_unmarked_entry_at_save_start() {
    let _serial = lazyfree::SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let _bio = lazyfree::BioGuard::new();
    lazyfree::ensure_started();
    let mut store = KvStore::new();
    let payload = vec![b'v'; 4 * 1024];
    {
        let mut h = store.db(0).expect("db").hash_create(b"h");
        for i in 0..40 {
            h.set(format!("f{i:02}").as_bytes(), &payload, -1, false);
        }
    }
    let db = store.db(0).expect("db");
    assert!(
        db.large.contains(b"h".as_slice()),
        "the big hash is indexed"
    );
    db.debug_check_large_index();
    let indexed_before = store.large_index_bytes();
    assert!(indexed_before > 0, "the index is charged");

    // Attach, then shrink the table below 32 KiB while it is marked.
    let path = artifact("prune-first");
    let (sink, handle) =
        writer_rdb_with_cap(&path, 8 << 20, 512 << 20, counts_for(1), None).expect("rdb writer");
    let run = view::new_run();
    store
        .db(0)
        .expect("db")
        .start_snapshot_run(sink, DEFAULT_CLONE_MAX_BYTES, &run);
    assert!(view::open_count() > 0, "the table attached");
    {
        let mut w = store
            .db(0)
            .expect("db")
            .hash_write(b"h")
            .expect("hash")
            .expect("live");
        for i in 0..39 {
            assert!(w.delete(format!("f{i:02}").as_bytes()).deleted);
        }
    }
    let db = store.db(0).expect("db");
    assert!(db.contains(b"h"), "the key survives");
    assert!(
        db.keys.get(b"h").expect("entry").allocation_bytes() <= 32 * 1024,
        "the table is at or below 32 KiB"
    );
    assert!(
        db.large.contains(b"h".as_slice()),
        "a marked table stays indexed after shrinking (the M1 belt walks it)"
    );
    db.debug_check_large_index();

    drive_to_finish(&mut store, &run);
    handle.wait().expect("dump commits");
    assert!(lazyfree::drain(Duration::from_secs(if cfg!(miri) {
        crate::MIRI_WAIT_SECS
    } else {
        60
    })));
    wait_charges_zero(&run);
    let _ = std::fs::remove_file(&path);
    assert_eq!(view::open_count(), 0, "the first clone sealed");
    let db = store.db(0).expect("db");
    assert!(
        db.large.contains(b"h".as_slice()),
        "the inert entry survives the seal (no size crossing after it)"
    );
    db.debug_check_large_index();

    let before_prune = store.large_index_bytes();
    assert_eq!(
        before_prune, indexed_before,
        "the inert entry still costs its key charge"
    );

    // The second start-of-save walk prunes the inert entry.
    let path2 = artifact("prune-second");
    let (sink2, handle2) =
        writer_rdb_with_cap(&path2, 8 << 20, 512 << 20, counts_for(1), None).expect("rdb writer");
    let run2 = view::new_run();
    store
        .db(0)
        .expect("db")
        .start_snapshot_run(sink2, DEFAULT_CLONE_MAX_BYTES, &run2);
    let after_prune = store.large_index_bytes();
    let db = store.db(0).expect("db");
    assert!(
        !db.large.contains(b"h".as_slice()),
        "the prune dropped the inert entry"
    );
    assert_eq!(
        after_prune,
        before_prune - (b"h".len() + std::mem::size_of::<Box<[u8]>>()),
        "large_index_charged dropped by exactly the inert key's charge"
    );
    db.debug_check_large_index();
    drive_to_finish(&mut store, &run2);
    handle2.wait().expect("second dump commits");
    assert!(lazyfree::drain(Duration::from_secs(if cfg!(miri) {
        crate::MIRI_WAIT_SECS
    } else {
        60
    })));
    wait_charges_zero(&run2);
    assert_eq!(view::open_count(), 0, "the second clone sealed");
    let _ = std::fs::remove_file(&path2);
}

/// A marked entry at or below 32 KiB must NOT be pruned (the M1 belt walks the
/// index). The table shrinks below 32 KiB while attached, then the folded
/// start-of-save walk (`Db::attach_large`) is driven directly with a fresh run:
/// the marked entry is kept and the charge is unchanged.
///
/// Guard: the `hashtable_is_marked` skip in the folded loop of
/// `Db::attach_large`. RED: drop the skip; the marked entry is collected as
/// inert and removed, and the assertion fails.
#[test]
fn prune_keeps_marked_entry() {
    let _serial = lazyfree::SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let _bio = lazyfree::BioGuard::new();
    lazyfree::ensure_started();
    let mut store = KvStore::new();
    let payload = vec![b'v'; 4 * 1024];
    {
        let mut h = store.db(0).expect("db").hash_create(b"h");
        for i in 0..40 {
            h.set(format!("f{i:02}").as_bytes(), &payload, -1, false);
        }
    }
    let path = artifact("prune-marked");
    let (sink, handle) =
        writer_rdb_with_cap(&path, 8 << 20, 512 << 20, counts_for(1), None).expect("rdb writer");
    let run = view::new_run();
    store
        .db(0)
        .expect("db")
        .start_snapshot_run(sink, DEFAULT_CLONE_MAX_BYTES, &run);
    assert!(view::open_count() > 0, "the table attached");
    {
        let mut w = store
            .db(0)
            .expect("db")
            .hash_write(b"h")
            .expect("hash")
            .expect("live");
        for i in 0..39 {
            assert!(w.delete(format!("f{i:02}").as_bytes()).deleted);
        }
    }
    let charged = store.large_index_bytes();
    assert!(charged > 0, "the marked table is still indexed");
    {
        let db = store.db(0).expect("db");
        assert!(
            db.keys.get(b"h").expect("entry").allocation_bytes() <= 32 * 1024,
            "the table is at or below 32 KiB"
        );
        // Drive the folded start-of-save walk directly while the table is marked.
        // The fresh run owns nothing, so its guard's abort is a no-op for the
        // open clone.
        let probe_run = view::new_run();
        let (_batch, guard) = db.attach_large(&probe_run, 1);
        drop(guard);
        assert!(
            db.large.contains(b"h".as_slice()),
            "the prune must not drop a marked entry"
        );
        db.debug_check_large_index();
    }
    assert_eq!(
        store.large_index_bytes(),
        charged,
        "the marked entry keeps its charge"
    );
    drive_to_finish(&mut store, &run);
    handle.wait().expect("dump commits");
    assert!(lazyfree::drain(Duration::from_secs(if cfg!(miri) {
        crate::MIRI_WAIT_SECS
    } else {
        60
    })));
    wait_charges_zero(&run);
    assert_eq!(view::open_count(), 0);
    let _ = std::fs::remove_file(&path);
}
