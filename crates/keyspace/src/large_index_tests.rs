//! ADR-0010 (c) step 2a-i: the `Db.large` key index, the vset tier, and the
//! Db-side C1 abort path (attach is unreachable from production).
//!
//! These tests drive the index through the ordinary keyspace APIs and use the
//! test-hooks `debug_check_large_index` after every operation. The
//! `flush_async_with_moved_marked_table` RED attaches a table directly with a
//! test `Run` (the 2a-ii `start_snapshot_run` does not exist yet), so the
//! module carries the sanctioned clippy allow for `view::attach_in`.
#![allow(clippy::disallowed_methods)]

use super::*;
use crate::hash;
use crate::lazyfree;
use encodings::hashtable::Hashtable;
use encodings::hashtable::view;

const BIG: usize = 70 * 1024;

fn hset(db: &mut Db, key: &[u8], field: &[u8], value: &[u8]) {
    match db.key_type(key) {
        Some(ObjType::Hash) => {
            db.hash_write(key)
                .unwrap()
                .unwrap()
                .set(field, value, -1, false);
        }
        Some(_) => {
            db.delete(key);
            db.hash_create(key).set(field, value, -1, false);
        }
        None => {
            db.hash_create(key).set(field, value, -1, false);
        }
    }
}

fn hdel(db: &mut Db, key: &[u8], field: &[u8]) {
    if let Ok(Some(mut w)) = db.hash_write(key) {
        let _ = w.delete(field);
    }
}

fn sadd(db: &mut Db, key: &[u8], member: &[u8]) {
    match db.key_type(key) {
        Some(ObjType::Set) => {
            db.set_write(key).unwrap().unwrap().add(member);
        }
        Some(_) => {
            db.delete(key);
            db.set_create_for_add(key, member, 1).add(member);
        }
        None => {
            db.set_create_for_add(key, member, 1).add(member);
        }
    }
}

fn srem(db: &mut Db, key: &[u8], member: &[u8]) {
    if let Ok(Some(mut w)) = db.set_write(key) {
        let _ = w.remove(member);
    }
}

fn rename(db: &mut Db, src: &[u8], dst: &[u8]) {
    if let Some(obj) = db.take_object(src) {
        db.set_owned_object(dst, obj, None);
    } else if let Some(v) = db.get(src) {
        db.set(dst, &v, None);
        db.delete(src);
    }
}

fn big(fill: u8, n: usize) -> Vec<u8> {
    vec![fill; n]
}

/// A > 96 KiB hashtable hash installed through `set_owned_object` must be in
/// the index. Guard: the `set_object` note. With it dropped the check fails
/// right after the install.
#[test]
fn index_missed_install() {
    let mut src = Db::new();
    {
        let mut h = src.hash_create(b"h");
        for i in 0..40 {
            h.set(
                format!("f{i:02}").as_bytes(),
                &big(b'v', 4 * 1024),
                -1,
                false,
            );
        }
    }
    let entry = src.keys.get(b"h").expect("hash");
    assert!(entry.allocation_bytes() > 96 * 1024);
    let obj = src.take_object(b"h").expect("move the hash");
    let mut dst = Db::new();
    dst.set_owned_object(b"moved", obj, None);
    dst.debug_check_large_index();
}

/// Deleting or moving an indexed key removes it from the index. Guard: the
/// first-statement removal in `remove_entry` (and the `take_object` removal
/// before `detach_value`). With it removed the key stays indexed after it
/// has gone, and the invariant check fails with "holds a key that no longer
/// exists" (map A7's native discrimination; the Miri form would remove via
/// `old.key()` after `destroy`).
#[test]
fn index_remove_after_retire() {
    let mut db = Db::new();
    {
        let mut h = db.hash_create(b"h");
        for i in 0..40 {
            h.set(
                format!("f{i:02}").as_bytes(),
                &big(b'v', 4 * 1024),
                -1,
                false,
            );
        }
    }
    db.debug_check_large_index();
    assert!(db.large.contains(b"h".as_slice()));
    assert!(db.delete(b"h"));
    db.debug_check_large_index();
    assert!(!db.large.contains(b"h".as_slice()));

    // RENAME / MOVE go through take_object + set_object.
    {
        let mut h = db.hash_create(b"src");
        for i in 0..40 {
            h.set(
                format!("f{i:02}").as_bytes(),
                &big(b'v', 4 * 1024),
                -1,
                false,
            );
        }
    }
    db.debug_check_large_index();
    rename(&mut db, b"src", b"dst");
    db.debug_check_large_index();
    assert!(!db.large.contains(b"src".as_slice()));
    assert!(db.large.contains(b"dst".as_slice()));
}

/// The REMOVAL edge (Opus §D #9 / L-9): the proptest only checks the index is
/// a superset, so a regression that never removes on a downward crossing of
/// 32 KiB would pass it. Start with an indexed hashtable hash, shrink it below
/// 32 KiB while keeping the key, and assert the key is gone from `large`.
/// A hash never converts back to a listpack, so this is the encoding-preserving
/// downward-crossing path; a small write below `LOW` must not re-hash it, and
/// growing above `HIGH` must re-add it.
///
/// Guard: the remove branch of `note_large`. With it removed the key stays
/// indexed after the table reached its small size.
#[test]
fn index_removes_on_downward_crossing() {
    let mut db = Db::new();
    {
        let mut h = db.hash_create(b"h");
        for i in 0..40 {
            h.set(
                format!("f{i:02}").as_bytes(),
                &big(b'v', 4 * 1024),
                -1,
                false,
            );
        }
    }
    db.debug_check_large_index();
    assert!(
        db.large.contains(b"h".as_slice()),
        "the big hash is indexed"
    );

    // Leave one 4 KiB field: still a hashtable hash, well below the 32 KiB
    // removal edge.
    for i in 0..39 {
        hdel(&mut db, b"h", format!("f{i:02}").as_bytes());
    }
    assert!(db.contains(b"h"), "the key still exists");
    assert_eq!(db.key_type(b"h"), Some(ObjType::Hash));
    assert_eq!(db.encoding(b"h"), Some(Encoding::Hashtable));
    assert!(
        !db.large.contains(b"h".as_slice()),
        "an indexed table that shrinks below 32 KiB must be removed"
    );
    db.debug_check_large_index();

    // A write below LOW must not hash the key again (crossing-only note).
    hset(&mut db, b"h", b"small", b"x");
    assert!(
        !db.large.contains(b"h".as_slice()),
        "a small write must not re-index the key"
    );

    // Growing past HIGH re-adds it.
    for i in 0..40 {
        hset(
            &mut db,
            b"h",
            format!("g{i:02}").as_bytes(),
            &big(b'w', 4 * 1024),
        );
    }
    assert!(
        db.large.contains(b"h".as_slice()),
        "crossing HIGH upward re-indexes the key"
    );
    db.debug_check_large_index();
}

/// C1 (Fable §2): a marked table MOVEd into a Db whose `clone_run` is (in the
/// old design) `None` must not reach `submit_tables`. Attach directly with a
/// test run, MOVE the table into another Db, then FLUSHDB ASYNC.
///
/// Guard: `view::abort_all()` on the flush path. With both calls removed the
/// `open_count() == 0` debug assertion fires before `submit_tables`; in a
/// release build the marked table would reach bio and abort the process.
#[test]
fn flush_async_with_moved_marked_table() {
    // The bio worker and its counters are process-global: hold the lazyfree
    // serial lock for the whole test and join the worker on every exit path.
    let _serial = lazyfree::SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let _shutdown = lazyfree::BioGuard::new();
    lazyfree::ensure_started();
    let mut src = Db::new();
    {
        let mut h = src.hash_create(b"h");
        for i in 0..600 {
            h.set(format!("f{i:04}").as_bytes(), b"v", -1, false);
        }
    }
    let run = view::new_run();
    let owner = view::new_owner();
    {
        let entry = src.keys.get(b"h").expect("hash");
        let ht = entry.value_ptr().as_ptr() as *mut Hashtable;
        // SAFETY: the table is live and owned by `src`; the test holds no
        // write handle across the attach, and the clone is aborted below.
        let inbox = unsafe {
            view::attach_in(
                ht,
                &run,
                owner,
                view::CloneHead {
                    type_byte: hash::RDB_TYPE_HASH,
                    len: 600,
                    with_expiry: false,
                },
            )
        };
        assert_eq!(view::run_open(run.id()), 1);
        let _ = inbox;
    }
    let mut dst = Db::new();
    let obj = src.take_object(b"h").expect("marked hash moves");
    dst.set_owned_object(b"moved", obj, None);
    dst.flush_async();
    assert_eq!(view::open_count(), 0, "flush_async aborts the moved clone");
    assert_eq!(view::run_open(run.id()), 0);
    assert!(dst.large.is_empty(), "the flushed Db starts empty");
    let bound = if cfg!(miri) {
        std::time::Duration::from_secs(crate::MIRI_WAIT_SECS)
    } else {
        std::time::Duration::from_secs(5)
    };
    let _ = lazyfree::drain(bound);
}

/// M1 / FU-1C-RUNBYTES: build a hash with `n` volatile fields, attach it to a
/// fresh `Run`, and drop the owning `Db` on this thread. The drop must adopt
/// the marked table (inline destroy), not abort it, so the run stays open.
fn attach_marked_hash_then_drop_db(
    n: usize,
) -> (view::Run, view::Owner, std::sync::Arc<view::CloneInbox>) {
    let mut a = Db::new();
    {
        let mut h = a.hash_create(b"h");
        for i in 0..n {
            h.set(
                format!("f{i:04}").as_bytes(),
                b"v",
                4_000_000_000_000 + i as i64,
                false,
            );
        }
    }
    let run = view::new_run();
    let owner = view::new_owner();
    let inbox = {
        let entry = a.keys.get(b"h").expect("hash");
        let ht = entry.value_ptr().as_ptr() as *mut Hashtable;
        // SAFETY: the table is live and owned by `a`; the test holds no write
        // handle across the attach. `Db::drop` below adopts it, so the clone
        // outlives the Db and is pumped to a seal.
        unsafe {
            view::attach_in(
                ht,
                &run,
                owner,
                view::CloneHead {
                    type_byte: hash::RDB_TYPE_HASH_2,
                    len: n,
                    with_expiry: true,
                },
            )
        }
    };
    assert_eq!(view::run_open(run.id()), 1);
    drop(a);
    (run, owner, inbox)
}

/// Pump the adopted clone to its seal and drain every queued item. Returns the
/// number of fields decoded from the pre-image.
fn pump_adopted_hash_to_seal(
    owner: view::Owner,
    run: &view::Run,
    inbox: &view::CloneInbox,
) -> usize {
    let mut got = 0usize;
    for _ in 0..100_000 {
        while let Some(item) = inbox.pop() {
            view::for_each_hash_item(item.data(), true, |_, _, x| {
                assert!(x.unwrap() >= 4_000_000_000_000);
                got += 1;
            });
        }
        if view::run_open(run.id()) == 0 {
            break;
        }
        // SAFETY: no write handle is live; the attached table was adopted by
        // the dropped Db on this thread.
        unsafe {
            view::pump(
                owner,
                std::time::Instant::now() + std::time::Duration::from_millis(50),
                view::PumpSource::Tick,
            );
        }
    }
    while let Some(item) = inbox.pop() {
        view::for_each_hash_item(item.data(), true, |_, _, _| got += 1);
    }
    got
}

/// M1 (Opus probe): a `Db` dropped while holding a marked table of a live run
/// adopts it locally, so the run stays open and the clone seals instead of
/// aborting. Guard: `Db::drop` calls the snapshot-only abort; with the
/// thread-wide `view::abort_all()` the run closes under the drop.
#[test]
fn drop_db_with_marked_table_adopts() {
    let _serial = lazyfree::SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let _shutdown = lazyfree::BioGuard::new();
    lazyfree::ensure_started();
    let n = 100usize;
    let (run, owner, inbox) = attach_marked_hash_then_drop_db(n);
    assert_eq!(
        view::run_open(run.id()),
        1,
        "Db::drop must adopt the marked table, not abort the run"
    );
    assert!(run.pin() > 0, "the adopted table is pinned");
    let got = pump_adopted_hash_to_seal(owner, &run, &inbox);
    assert_eq!(view::run_open(run.id()), 0);
    assert!(inbox.is_sealed(), "the clone sealed");
    assert!(!inbox.is_aborted(), "the clone was not aborted");
    assert_eq!(got, n, "every field of the pre-image");
}

/// M1 / FU-1C-RUNBYTES (Opus probe): the adopted table's charges (bytes and
/// pin) both balance to 0 once the clone seals and the bio drain runs.
/// Guard: the pin decrement in `Charge::drop`/`shrink`; removing it leaves the
/// pin above 0 after the table job runs.
#[test]
fn drop_db_with_marked_table_pin_and_bytes_balance() {
    let _serial = lazyfree::SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let _shutdown = lazyfree::BioGuard::new();
    lazyfree::ensure_started();
    let n = 100usize;
    let (run, owner, inbox) = attach_marked_hash_then_drop_db(n);
    assert!(run.pin() > 0, "the adopted table is pinned");
    assert!(run.bytes() >= run.pin(), "the pin is part of the bytes");
    let got = pump_adopted_hash_to_seal(owner, &run, &inbox);
    assert_eq!(got, n, "every field of the pre-image");
    lazyfree::shutdown();
    assert_eq!(run.bytes(), 0, "charges balance after the bio drain");
    assert_eq!(run.pin(), 0, "the pin balances after the bio drain");
}

/// C1 (Fable §2.4): dropping an unrelated scratch `Db` on the same thread must
/// not abort a live clone run. Guard: `Db::drop` calls the snapshot-only
/// abort; with the thread-wide `view::abort_all()` the run closes under it.
///
/// The run is a test `Run` attached directly (the 2a-ii
/// `start_snapshot_run` does not exist yet); after the scratch drop the clone
/// must still seal normally.
#[test]
fn drop_scratch_db_keeps_other_run_open() {
    let _serial = lazyfree::SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let _shutdown = lazyfree::BioGuard::new();
    lazyfree::ensure_started();

    let mut a = Db::new();
    {
        let mut h = a.hash_create(b"h");
        for i in 0..600 {
            h.set(format!("f{i:04}").as_bytes(), b"v", -1, false);
        }
    }
    let run = view::new_run();
    let owner = view::new_owner();
    let inbox = {
        let entry = a.keys.get(b"h").expect("hash");
        let ht = entry.value_ptr().as_ptr() as *mut Hashtable;
        // SAFETY: the table is live and owned by `a`; the test holds no write
        // handle across the attach, and the clone is pumped to a seal below.
        unsafe {
            view::attach_in(
                ht,
                &run,
                owner,
                view::CloneHead {
                    type_byte: hash::RDB_TYPE_HASH,
                    len: 600,
                    with_expiry: false,
                },
            )
        }
    };
    assert_eq!(view::run_open(run.id()), 1);

    // Drop a separate scratch Db on the same thread.
    {
        let scratch = Db::new();
        drop(scratch);
    }
    assert_eq!(
        view::run_open(run.id()),
        1,
        "dropping a scratch Db must not abort the live run"
    );

    // The clone must still seal correctly (pump it to completion).
    for _ in 0..10_000 {
        if view::run_open(run.id()) == 0 {
            break;
        }
        // SAFETY: no write handle is live; the attached table belongs to `a`.
        unsafe {
            view::pump(
                owner,
                std::time::Instant::now() + std::time::Duration::from_millis(50),
                view::PumpSource::Tick,
            );
        }
        while inbox.pop().is_some() {}
    }
    assert_eq!(view::run_open(run.id()), 0, "the live clone still seals");
    assert!(inbox.is_sealed(), "the clone sealed, it was not aborted");
    assert!(!inbox.is_aborted());
}

/// M-e / the `vset_payload_inline_on_executor` RED: a hash with > 64 volatile
/// fields detaches its vset payload and submits it to bio on DEL, so the
/// executor does not pay an O(vset) free. Guard: the `submit_vset` call in
/// `free_hash_table`; with it removed the test-hook counter stays 0.
#[test]
fn vset_payload_to_bio() {
    // The bio worker, its counters and its shutdown are process-global: hold
    // the lazyfree serial lock like the other counter tests.
    let _serial = lazyfree::SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    lazyfree::ensure_started();
    let mut db = Db::new();
    {
        let mut h = db.hash_create(b"h");
        for i in 0..70 {
            h.set(
                format!("f{i:02}").as_bytes(),
                b"v",
                10_000 + i as i64,
                false,
            );
        }
    }
    let before = lazyfree::vset_jobs_done();
    db.set_allow_async(false);
    assert!(db.delete(b"h"));
    // `drain` only waits for entry jobs; shutdown drains the whole queue and
    // joins the worker, so the counter is exact.
    lazyfree::shutdown();
    assert!(
        lazyfree::vset_jobs_done() > before,
        "a large vset payload must be freed on the bio thread"
    );
}

/// M-e / map §D #11 (`vset_payload_inline_on_bio`): a hash with > 64 volatile
/// fields freed on the bio thread must drop its detached vset payload there,
/// not re-enqueue it. Guard: the `is_bio_thread()` branch in
/// `free_hash_table`; without it the bio worker would submit a
/// `Job::VsetPayload` and `vset_jobs_done` would advance.
#[test]
fn vset_payload_inline_on_bio() {
    let _serial = lazyfree::SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let _shutdown = lazyfree::BioGuard::new();
    lazyfree::ensure_started();
    let mut db = Db::new();
    {
        let mut h = db.hash_create(b"h");
        for i in 0..70 {
            h.set(
                format!("f{i:02}").as_bytes(),
                b"v",
                10_000 + i as i64,
                false,
            );
        }
    }
    let before_vset = lazyfree::vset_jobs_done();
    let before_freed = lazyfree::freed();
    // Async DEL hands the entry to the bio worker; freeing it there is what
    // runs `free_hash_table` on the bio thread.
    db.set_allow_async(true);
    assert!(db.delete(b"h"));
    db.set_allow_async(false);
    // Shutdown drains the queue and joins the worker, so both counters are
    // settled and exact.
    lazyfree::shutdown();
    assert!(
        lazyfree::freed() > before_freed,
        "the entry must be freed on the bio thread"
    );
    assert_eq!(
        lazyfree::vset_jobs_done(),
        before_vset,
        "a vset payload freed on bio must not re-enqueue another job"
    );
}

#[cfg(test)]
mod proptest_index {
    use super::*;
    use proptest::prelude::*;
    use proptest::test_runner::Config;

    fn value_for(size_class: u8) -> Vec<u8> {
        match size_class {
            0..=5 => vec![b'v'; 8],
            6 => vec![b'v'; 40 * 1024],
            _ => vec![b'v'; BIG],
        }
    }

    fn apply(db0: &mut Db, db1: &mut Db, op: (u8, u8, u8, u8)) {
        let (kind, key, field, size_class) = op;
        let k = format!("k{key}").into_bytes();
        let f = format!("f{field}").into_bytes();
        let v = value_for(size_class);
        match kind % 10 {
            0 | 1 => hset(db0, &k, &f, &v),
            2 => hdel(db0, &k, &f),
            3 => sadd(db0, &k, &v),
            4 => srem(db0, &k, &v),
            5 => {
                db0.delete(&k);
            }
            6 => {
                let dst = format!("r{key}").into_bytes();
                rename(db0, &k, &dst);
            }
            7 => {
                // MOVE: the object leaves db0's index and enters db1's.
                let dst = format!("m{key}").into_bytes();
                let obj = db0.take_object(&k);
                if let Some(obj) = obj {
                    db1.set_owned_object(&dst, obj, None);
                }
            }
            8 => {
                db0.set(&k, b"small", None);
            }
            _ => {
                db0.set_expire(&k, Some(1_000_000 + field as i64));
            }
        }
    }

    proptest! {
        #![proptest_config(Config {
            cases: if cfg!(miri) { 2 } else { 64 },
            ..Config::default()
        })]

        #[test]
        fn index_stays_sound(
            ops in proptest::collection::vec(
                (0u8..10, 0u8..6, 0u8..10, 0u8..8),
                if cfg!(miri) { 40 } else { 2000 }..=if cfg!(miri) { 40 } else { 2000 },
            )
        ) {
            let mut db0 = Db::new();
            let mut db1 = Db::new();
            for op in ops {
                apply(&mut db0, &mut db1, op);
                db0.debug_check_large_index();
                db1.debug_check_large_index();
            }
        }
    }
}

/// ADR-0010 (c) 4c-B B5 (FQ-7): the hand-declared `encodings` `Rusage` layout
/// matches `libc::rusage`, and the two constants match. Guard: a wrong field
/// order or size would misread `ru_nvcsw`/`ru_nivcsw` in the latch.
#[cfg(all(target_os = "linux", not(miri), target_pointer_width = "64"))]
#[test]
fn preempt_rusage_layout_matches_libc() {
    use std::mem::{offset_of, size_of};
    use view::preempt::{
        CLOCK_THREAD_CPUTIME_ID, N_IVCSW, N_VCSW, RUSAGE_THREAD, Rusage, Timespec,
    };

    assert_eq!(size_of::<Rusage>(), size_of::<libc::rusage>());
    // 4c fix round 1 item 12: the `Timespec` layout is checked too.
    assert_eq!(size_of::<Timespec>(), size_of::<libc::timespec>());
    let longs_off = offset_of!(Rusage, longs);
    let word = size_of::<i64>();
    assert_eq!(
        longs_off + N_VCSW * word,
        offset_of!(libc::rusage, ru_nvcsw),
        "ru_nvcsw offset"
    );
    assert_eq!(
        longs_off + N_IVCSW * word,
        offset_of!(libc::rusage, ru_nivcsw),
        "ru_nivcsw offset"
    );
    assert_eq!(RUSAGE_THREAD, libc::RUSAGE_THREAD);
    assert_eq!(CLOCK_THREAD_CPUTIME_ID, libc::CLOCK_THREAD_CPUTIME_ID);
}
