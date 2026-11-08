//! Writer-streamed spine views on the default (scheme C) build (ADR-0008 step 4).
//!
//! The executor attaches a view (spine copy, mark, tag) and enqueues a `Chunk::View` for the
//! writer thread, with no whole-value encode on the event loop; the writer streams the view
//! while the executor keeps mutating, under the same unshare/orphan protocol as the thread
//! build. These tests run only without `snapshot-thread`.
//!
//! The orphan counters are process-global; every test holds `Config` (a process-wide lock)
//! and the check script runs one process per test (nextest). Under Miri the sizes shrink.
use super::*;
use crate::list_tests::{Config, push_all};
use crate::snapshot_stream::{self, writer_rdb_with_cap};
use crate::test_value as tv;
use alloc_acct::{Category, category_bytes};
use encodings::quicklist as qlist;
use encodings::quicklist::End;
use std::cell::RefCell;
use std::path::PathBuf;
use std::rc::Rc;

#[derive(Default)]
struct Counts {
    views: usize,
    whole_large: usize,
}

// The default snapshot threshold (matches `DEFAULT_CLONE_MAX_BYTES`; a literal keeps the
// timing tests on the pre-step-4 API so they run red there, not just fail to compile).
const CLONE_MAX: usize = 65_536;

/// A sink that observes which path each record took: `record_streamed` (a writer-streamed
/// view, dropped at once so its slot closes) versus any whole-value encode of a record above
/// `clone_max`. The timing guard fails on the pre-step-4 code, which whole-encodes large
/// lists through `record_raw`.
struct Counting {
    counts: Rc<RefCell<Counts>>,
    clone_max: usize,
}
impl SnapshotSink for Counting {
    fn record(&mut self, record: Record) {
        if record.value.len() > self.clone_max {
            self.counts.borrow_mut().whole_large += 1;
        }
    }
    fn record_raw(
        &mut self,
        _db: u32,
        _key: &[u8],
        value: ValueRef<'_>,
        _expire: Option<i64>,
    ) -> snapshot_stream::SinkRecord {
        if matches!(value, ValueRef::Object(_)) {
            self.counts.borrow_mut().whole_large += 1;
        }
        snapshot_stream::SinkRecord::Admitted
    }
    fn record_encoded(
        &mut self,
        _db: u32,
        _key: &[u8],
        _expire: Option<i64>,
        encoded: Vec<u8>,
        _slot: Option<snapshot_stream::OverCapSlot>,
    ) {
        if encoded.len() > self.clone_max {
            self.counts.borrow_mut().whole_large += 1;
        }
    }
    fn record_streamed(
        &mut self,
        record: Box<dyn StreamedRecord>,
    ) -> snapshot_stream::StreamedStatus {
        self.counts.borrow_mut().views += 1;
        drop(record);
        snapshot_stream::StreamedStatus::Admitted
    }
}

/// A large quicklist under the default snapshot threshold.
fn big_list(db: &mut Db, key: &[u8], nodes: usize, elem: usize) {
    let items: Vec<Vec<u8>> = (0..nodes * 40)
        .map(|i| vec![key[0].wrapping_add(i as u8); elem])
        .collect();
    push_all(db, key, &items, End::Tail);
    assert_eq!(db.encoding(key), Some(Encoding::Quicklist));
}

/// The BGSAVE reply and the first write after it must not whole-encode a list above
/// `clone_max` on the executor (red on the pre-step-4 code: `record_raw` whole-encodes it,
/// so `whole_large` is 1 and `views` is 0).
#[test]
fn snapshot_step_and_first_write_never_encode_a_large_list_whole() {
    let _cfg = Config::set(-2, 0);
    // Aborted snapshots hand queued views/buffers to the bio thread; join it at
    // test end so Miri sees no live thread.
    let _bio = crate::lazyfree::BioGuard::new();
    let mut db = Db::new();
    big_list(&mut db, b"big", 15, 200);
    // The list must exceed the default threshold.
    assert!(
        db.memory().entry > CLONE_MAX,
        "the list must exceed the default clone threshold"
    );
    let counts = Rc::new(RefCell::new(Counts::default()));
    db.start_snapshot(Box::new(Counting {
        counts: counts.clone(),
        clone_max: CLONE_MAX,
    }));
    // The BGSAVE reply: the traversal attaches the view, with no whole-value encode.
    // (One step covers the table; it attaches and may finish at once.)
    while db.snapshot_step() {}
    assert_eq!(counts.borrow().views, 1, "the reply attached no view");
    assert_eq!(
        counts.borrow().whole_large,
        0,
        "the BGSAVE reply whole-encoded a large list"
    );
    // The first write after the reply mutates the visited list in place.
    push_all(&mut db, b"big", &[vec![b'h'; 300]], End::Head);
    let mut w = db.list_write(b"big").unwrap().unwrap();
    w.replace_at_index(3, &vec![b'r'; 450]).unwrap();
    w.pop(End::Tail);
    drop(w);
    assert_eq!(
        counts.borrow().whole_large,
        0,
        "a write after BGSAVE whole-encoded a large list"
    );
    while db.snapshot_step() {}
    db.finish_snapshot().expect("snapshot finished");
    assert_eq!(counts.borrow().views, 1, "exactly one view was attached");
    assert_eq!(counts.borrow().whole_large, 0);
}

/// Every write hook (DEL, overwrite, RENAME/MOVE, EXPIRE/PERSIST) attaches a view for its
/// large list instead of whole-encoding it, and the data stays correct.
#[test]
fn write_hooks_attach_views_instead_of_encoding_whole() {
    let _cfg = Config::set(-2, 0);
    // Aborted snapshots hand queued views/buffers to the bio thread; join it at
    // test end so Miri sees no live thread.
    let _bio = crate::lazyfree::BioGuard::new();
    let mut db = Db::new();
    for key in [&b"del"[..], b"over", b"ren", b"exp"] {
        big_list(&mut db, key, 15, 200);
    }
    let counts = Rc::new(RefCell::new(Counts::default()));
    db.start_snapshot(Box::new(Counting {
        counts: counts.clone(),
        clone_max: CLONE_MAX,
    }));
    assert!(db.delete(b"del"));
    db.set(b"over", b"small", None);
    let obj = db.take_object(b"ren").expect("rename source");
    db.set_owned_object(b"renamed", obj, None);
    assert!(db.set_expire(b"exp", Some(4_000_000_000_000)));
    assert!(db.set_expire(b"exp", None));
    assert_eq!(counts.borrow().views, 4, "one view per write hook");
    assert_eq!(counts.borrow().whole_large, 0);
    while db.snapshot_step() {}
    db.finish_snapshot().expect("snapshot finished");
    assert_eq!(counts.borrow().whole_large, 0);
    assert!(db.delete(b"renamed"));
}

fn artifact(name: &str) -> PathBuf {
    let dir =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../../artifacts/p1-1d4/test-files");
    std::fs::create_dir_all(&dir).expect("create test artifact directory");
    // Unique per call and per Miri seed: the many-seeds mode runs each seed as a separate
    // interpreter in one host process, so statics restart at 0 in every seed and only the
    // clock tells them apart.
    static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    dir.join(format!(
        "{name}-{}-{n}-{nanos}-{:016x}.rdb",
        std::process::id(),
        crate::test_seed_unique()
    ))
}

fn counts_for(n: usize) -> [(usize, usize); 16] {
    let mut counts = [(0, 0); 16];
    counts[0] = (n, 0);
    counts
}

/// Drives a default-build snapshot to completion against a live writer without parking: the
/// finish reports "still active" while views are open and the server retries on the next tick.
fn finish_with_writer(db: &mut Db) {
    let started = std::time::Instant::now();
    loop {
        if db.finish_snapshot().is_some() {
            return;
        }
        assert!(
            started.elapsed()
                < std::time::Duration::from_secs(if cfg!(miri) {
                    crate::MIRI_WAIT_SECS
                } else {
                    120
                }),
            "finish_snapshot never stopped reporting still-active"
        );
        std::thread::yield_now();
    }
}

/// The executor mutates the list (unshare plus orphan) while the writer streams its view: the
/// dump holds the pre-image, the peak buffered memory stays bounded (no whole-value buffer),
/// and every slot and orphan is gone at the end. The writer is held inside the view while the
/// storm runs, so the overlap is forced: the dump can only match the pre-image when the
/// mark/unshare protocol kept every shared leaf alive.
#[test]
fn miri_two_thread_executor_mutates_while_writer_streams_view() {
    let _cfg = Config::set(-2, 0);
    // Aborted snapshots hand queued views/buffers to the bio thread; join it at
    // test end so Miri sees no live thread.
    let _bio = crate::lazyfree::BioGuard::new();
    let (count, elem, clone_max) = if cfg!(miri) {
        // Still a quicklist (over one 8 KiB fill--2 node) and over `clone_max`, but small.
        (120usize, 200usize, 1024usize)
    } else {
        (320_000usize, 200usize, 4096usize)
    };
    let orphans0 = qlist::orphan_bytes();
    let buffer0 = category_bytes(Category::SnapshotBuffer);
    let totals0 = qlist::orphan_totals();
    let mut db = Db::new();
    // Deterministic incompressible filler: the RDB file path compresses
    // packed blobs when `rdbcompression` is on (like C), so a repetitive
    // fixture would shrink below `clone_max` and the view-path assertion
    // would be vacuous. xorshift64* by index is incompressible yet
    // reproducible.
    let items: Vec<Vec<u8>> = (0..count)
        .map(|i| {
            let mut x = 0x9E37_79B9_7F4A_7C15u64 ^ (i as u64).wrapping_mul(0xBF58_476D_1CE4_E5C9);
            (0..elem)
                .map(|_| {
                    x ^= x >> 12;
                    x ^= x << 25;
                    x ^= x >> 27;
                    x.wrapping_mul(0x2545_F491_4F6C_DD1D).to_be_bytes()[0]
                })
                .collect()
        })
        .collect();
    push_all(&mut db, b"big", &items, End::Tail);
    drop(items);
    assert_eq!(db.encoding(b"big"), Some(Encoding::Quicklist));
    let expected =
        snapshot_stream::encode_object_record(BlobFormat::Rdb, b"big", None, &mut |out| {
            db.object(b"big").unwrap().rdb_save(out)
        });
    assert!(
        expected.len() > clone_max,
        "the record must take the view path"
    );
    let path = artifact("default-two-thread");
    let (sink, handle) =
        writer_rdb_with_cap(&path, 8 << 20, 512 << 20, counts_for(1), None).expect("writer");
    // Hold the writer inside the view: it streams the first piece, then waits, so the
    // storm below provably overlaps the live view instead of racing it.
    handle.test_hold_in_view(true);
    db.start_snapshot_with_clone_max(sink, clone_max);
    // The traversal attaches the view; the writer starts streaming it.
    while db.snapshot_views_attached() == 0 && db.snapshot_step() {}
    assert_eq!(
        db.snapshot_views_attached(),
        1,
        "the traversal attached no view"
    );
    assert!(db.snapshot_views_pending());
    // The writer is provably inside the view once the estimate is queued and the head is
    // out; the open-view count stays live through the shared counter.
    let open_views = db
        .snapshot_open_views_shared()
        .expect("the snapshot is active");
    let started = std::time::Instant::now();
    while handle.test_view_estimate() == 0 || handle.written_bytes() < 64 {
        assert!(
            started.elapsed()
                < std::time::Duration::from_secs(if cfg!(miri) {
                    crate::MIRI_WAIT_SECS
                } else {
                    120
                }),
            "the writer never entered the view"
        );
        std::thread::yield_now();
    }
    assert_eq!(
        open_views.load(Ordering::Acquire),
        1,
        "the view is live while the storm runs"
    );
    // The storm mutates the live list while the writer holds the spine copy.
    for round in 0..20usize {
        push_all(&mut db, b"big", &[vec![b'h'; 300]], End::Head);
        let mut w = db.list_write(b"big").unwrap().unwrap();
        let n = w.len() as i64;
        w.replace_at_index((round as i64 * n) / 21, &vec![b'r'; 450])
            .unwrap();
        w.pop(End::Tail);
        drop(w);
    }
    assert_eq!(db.snapshot_views_attached(), 1, "exactly one view");
    // Release the writer, then drain: the dump must equal the pre-image recorded above.
    handle.test_hold_in_view(false);
    while db.snapshot_step() {}
    finish_with_writer(&mut db);
    assert!(
        !db.snapshot_views_pending(),
        "no view is open once the dump commits"
    );
    let peak_memory = handle.peak_memory_bytes();
    handle.wait().expect("the dump commits");
    assert_eq!(
        open_views.load(Ordering::Relaxed),
        0,
        "open_views reached 0"
    );
    assert!(
        peak_memory < 4 << 20,
        "peak buffered memory {peak_memory} B: the record was buffered, not streamed"
    );
    let bytes = std::fs::read(&path).expect("dump");
    assert!(
        bytes
            .windows(expected.len())
            .any(|w| w == expected.as_slice()),
        "the streamed record equals the pre-image record"
    );
    drop(db);
    assert_eq!(
        qlist::orphan_bytes(),
        orphans0,
        "orphan bytes did not return"
    );
    assert_eq!(category_bytes(Category::SnapshotBuffer), buffer0);
    let (created, freed) = qlist::orphan_totals();
    assert_eq!(created - totals0.0, freed - totals0.1, "orphans leaked");
    assert!(created > totals0.0, "the storm made no orphan");
    std::fs::remove_file(path).expect("remove dump");
}

/// A new snapshot restarts the orphan high-water mark: two snapshots in a row, the
/// second (with no orphans of its own) must observe a reset peak, not the first run's.
#[test]
fn snapshot_orphan_peak_resets_on_each_snapshot() {
    let _cfg = Config::set(-2, 0);
    // Aborted snapshots hand queued views/buffers to the bio thread; join it at
    // test end so Miri sees no live thread.
    let _bio = crate::lazyfree::BioGuard::new();
    let mut db = Db::new();
    big_list(&mut db, b"big", 15, 200);
    // First snapshot: attach the view, then mutate the live list so unshare builds
    // orphans and the peak rises above the resting baseline.
    let path1 = artifact("peak-reset-1");
    let (sink1, handle1) =
        writer_rdb_with_cap(&path1, 8 << 20, 512 << 20, counts_for(1), None).expect("writer");
    db.start_snapshot_with_clone_max(sink1, 4096);
    while db.snapshot_views_attached() == 0 && db.snapshot_step() {}
    assert_eq!(db.snapshot_views_attached(), 1);
    // Mutate nodes that predate the attach (spread across the list, as the race test
    // does): unshare copies the marked leaves and the old ones become slot orphans.
    // Pushing only at the head would touch fresh private nodes and orphan nothing.
    for round in 0..10usize {
        push_all(&mut db, b"big", &[vec![b'h'; 300]], End::Head);
        let mut w = db.list_write(b"big").unwrap().unwrap();
        let n = w.len() as i64;
        w.replace_at_index((round as i64 * n) / 11, &vec![b'r'; 450])
            .unwrap();
        w.pop(End::Tail);
        drop(w);
    }
    while db.snapshot_step() {}
    finish_with_writer(&mut db);
    handle1.wait().expect("the dump commits");
    let peak1 = qlist::orphan_bytes_peak();
    assert!(
        peak1 > qlist::orphan_bytes(),
        "the first snapshot made no orphan (peak {peak1})"
    );
    std::fs::remove_file(path1).expect("remove dump");
    // Second snapshot on a small keyspace: the peak restarts at the current value.
    db.set(b"tiny", b"v", None);
    assert!(db.delete(b"big"));
    let path2 = artifact("peak-reset-2");
    let (sink2, handle2) =
        writer_rdb_with_cap(&path2, 8 << 20, 512 << 20, counts_for(1), None).expect("writer");
    db.start_snapshot_with_clone_max(sink2, 4096);
    assert_eq!(
        qlist::orphan_bytes_peak(),
        qlist::orphan_bytes(),
        "the peak must reset when the second snapshot begins"
    );
    while db.snapshot_step() {}
    finish_with_writer(&mut db);
    handle2.wait().expect("the dump commits");
    assert!(
        qlist::orphan_bytes_peak() <= peak1,
        "the second run must not inherit the first run's peak"
    );
    std::fs::remove_file(path2).expect("remove dump");
}

/// A big incompressible value object (the zset/skiplist test encoding): a non-list object
/// over the hard cap, for the over-cap *object* branch of `record_raw`
/// (acquire-before-encode, `Busy` retry, token in the queued chunk). The whole-record
/// over-cap gate tests in `tests/snapshot_stream.rs` use strings (`#![forbid(unsafe_code)]`
/// blocks `set_object` there), so the object branch is pinned here, where `unsafe` is
/// allowed. Large lists take the writer-streamed view path instead (pinned by the race
/// and digest tests above), never this branch.
#[cfg(miri)]
const OBJECT_FILL: usize = 2000;
#[cfg(not(miri))]
const OBJECT_FILL: usize = 9000;
fn push_big_object(db: &mut Db, key: &[u8]) {
    tv::register();
    let mut x = 0x9e37_79b9u32.wrapping_add((key.len() as u32).wrapping_mul(0x85eb_ca6b));
    let bytes: Vec<u8> = (0..25 * OBJECT_FILL)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 17;
            x ^= x >> 5;
            (x % 251) as u8
        })
        .collect();
    // SAFETY: `tv::make` returns a live object of the registered layout, owned by nobody.
    unsafe { db.set_object(key, tv::TY, tv::ENC, tv::make(&bytes), None) };
}

/// Two over-cap objects commit through the production gates (`Db` step, not by driving the
/// sink directly): the first is admitted alone and the second waits for the writer to
/// release the slot, so both commit and accumulation stays bounded to one over-cap
/// record. No view is attached (objects never take the view path).
#[test]
fn production_gates_admit_over_cap_objects_one_at_a_time() {
    use std::sync::{Arc, Mutex};
    use std::time::Duration;
    let _cfg = Config::set(-2, 0);
    // Aborted snapshots hand queued views/buffers to the bio thread; join it at
    // test end so Miri sees no live thread.
    let _bio = crate::lazyfree::BioGuard::new();
    tv::register();
    let before = category_bytes(Category::SnapshotBuffer);
    let mut db = Db::new();
    for key in [b"big1".as_slice(), b"big2".as_slice()] {
        push_big_object(&mut db, key);
    }
    let mut counts = [(0, 0); 16];
    counts[0] = (2, 0);
    let path = artifact("production-over-cap-objects");
    let (sink, handle) =
        writer_rdb_with_cap(&path, 1 << 20, 16 << 10, counts, None).expect("writer");
    handle.test_hold_writer(true);
    let handle = Arc::new(Mutex::new(handle));
    // The writer is held, so the second over-cap record must wait (not fail) until the
    // releaser lets the writer drain the first.
    let releaser = {
        let handle = Arc::clone(&handle);
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(300));
            let handle = handle.lock().unwrap();
            assert!(
                !handle.failed(),
                "a waiting second record must not trip the cap"
            );
            handle.test_hold_writer(false);
        })
    };
    db.start_snapshot(sink);
    // Admit the first over-cap object via one forced slice, then the gate must hold.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    assert!(db.snapshot_step_slice_forced(deadline, usize::MAX, false));
    assert!(
        db.snapshot_hard_blocked(),
        "one over-cap object in flight hard-blocks"
    );
    // Mutating the unvisited over-cap object goes through the `record_raw` *object*
    // branch (acquire-before-encode plus the hook's `Busy` retry): the slot is held, so
    // the hook waits until the releaser frees the writer. Deleting both keys is order
    // independent: the visited one is a no-op (already versioned), the unvisited one
    // records its pre-image through the object branch.
    assert!(db.delete(b"big1"));
    assert!(db.delete(b"big2"));
    // Non-blocking finish: the snapshot stays active while blocked; retry until done.
    // The releaser frees the writer after 300 ms; the gate waits instead of failing.
    let start = std::time::Instant::now();
    loop {
        // Miri runs ~100x slower: the native bound stays tight, Miri gets headroom. A
        // real hang still fails via this bound.
        assert!(
            start.elapsed()
                < Duration::from_secs(if cfg!(miri) {
                    crate::MIRI_WAIT_SECS
                } else {
                    30
                }),
            "snapshot did not complete after release"
        );
        if db.snapshot_hard_blocked() {
            std::thread::sleep(Duration::from_millis(5));
            continue;
        }
        let mut stepped = false;
        while db.snapshot_step_slice_forced(
            std::time::Instant::now() + Duration::from_secs(10),
            usize::MAX,
            false,
        ) {
            stepped = true;
            if db.snapshot_hard_blocked() {
                break;
            }
        }
        if db.snapshot_hard_blocked() {
            std::thread::sleep(Duration::from_millis(5));
            continue;
        }
        if !stepped {
            match db.finish_snapshot() {
                Some(_s) => break,
                None => {
                    std::thread::sleep(Duration::from_millis(5));
                    continue;
                }
            }
        }
    }
    releaser.join().expect("releaser");
    let handle = match Arc::try_unwrap(handle) {
        Ok(h) => h.into_inner().expect("unpoisoned"),
        Err(_) => panic!("the releaser still holds the handle"),
    };
    assert_eq!(
        db.snapshot_views_attached(),
        0,
        "objects take the over-cap object path, never the view path"
    );
    // At most one over-cap record is ever in flight: native objects are ~225 KiB (two
    // would peak at ~450 KiB), Miri objects ~50 KiB. Two at once would peak at twice the
    // value either way.
    let one_record_peak = if cfg!(miri) { 100 << 10 } else { 400 << 10 };
    assert!(
        handle.over_cap_bytes_peak() < one_record_peak,
        "at most one over-cap record is ever in flight, got {}",
        handle.over_cap_bytes_peak()
    );
    assert_eq!(handle.recorded_keys(), 2, "both records are counted");
    handle.wait().expect("both over-cap objects commit");
    let bytes = std::fs::read(&path).expect("dump");
    for key in [b"big1".to_vec(), b"big2".to_vec()] {
        assert!(
            bytes.windows(key.len()).any(|w| w == key.as_slice()),
            "both large objects are in the dump"
        );
    }
    drop(db);
    assert_eq!(category_bytes(Category::SnapshotBuffer), before);
    let _ = std::fs::remove_file(path);
}

/// A sink that reports back-pressure on demand. `finish_snapshot` must return "still
/// active" (`None`) while back-pressured instead of spinning on the no-progress step:
/// the poll bound fails a spinning `finish_snapshot` instead of hanging the test.
struct Backpressured {
    polls: Rc<RefCell<usize>>,
}
impl SnapshotSink for Backpressured {
    fn record(&mut self, _record: Record) {}
    fn backpressured(&self) -> bool {
        let mut polls = self.polls.borrow_mut();
        *polls += 1;
        assert!(*polls < 10_000, "finish_snapshot spun while back-pressured");
        true
    }
}

/// `finish_snapshot` returns "still active" while back-pressured: the traversal leaves the
/// large list unvisited and the step makes no progress, so the finish must retry on the
/// next tick, never spin on the caller's thread.
#[test]
fn finish_snapshot_returns_none_while_back_pressured() {
    let _cfg = Config::set(-2, 0);
    // The abort below can leave a queued chunk for the bio thread.
    let _bio = crate::lazyfree::BioGuard::new();
    let mut db = Db::new();
    big_list(&mut db, b"big", 15, 200);
    db.start_snapshot_with_clone_max(
        Box::new(Backpressured {
            polls: Rc::new(RefCell::new(0)),
        }),
        4096,
    );
    // The traversal meets the large list while back-pressured: leave it unvisited.
    assert!(db.snapshot_step(), "still active while back-pressured");
    let started = std::time::Instant::now();
    assert!(
        db.finish_snapshot().is_none(),
        "finish must stay still-active while back-pressured, not spin"
    );
    assert!(
        started.elapsed() < std::time::Duration::from_secs(20),
        "finish parked instead of returning at once"
    );
    db.abort_snapshot();
}

/// `finish_snapshot` returns "still active" when a step makes no progress on a live view
/// of a previous snapshot: the entry keeps its old tag (never overwritten, I1), the new
/// run's open-view count stays 0, and the finish must retry on the next tick instead of
/// spinning. The stale tag is built by hand (a foreign slot, kept alive outside any
/// snapshot), so no writer thread or timing is involved.
#[test]
fn finish_snapshot_returns_none_on_a_live_view_of_a_previous_snapshot() {
    use std::ptr::NonNull;
    let _cfg = Config::set(-2, 0);
    // Aborted snapshots hand queued views/buffers to the bio thread; join it at
    // test end so Miri sees no live thread.
    let _bio = crate::lazyfree::BioGuard::new();
    let mut db = Db::new();
    big_list(&mut db, b"big", 15, 200);
    assert_eq!(db.encoding(b"big"), Some(Encoding::Quicklist));
    // A stale tag: a spine view attached outside any snapshot, owned here (its own
    // counter, so the new run's `open_views` stays 0 while the tag is live).
    let foreign = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let ptr = {
        let obj = db.object(b"big").expect("list");
        obj.as_ptr()
    };
    // SAFETY: the entry is live and the test mutates nothing while the view is held.
    let stale = unsafe {
        crate::list::attach_view(
            NonNull::new(ptr as *mut u8).expect("non-null"),
            b"big",
            None,
            0,
            &foreign,
        )
    };
    assert_eq!(foreign.load(Ordering::Acquire), 1);
    db.start_snapshot_with_clone_max(Box::new(VecSink(Vec::new())), 4096);
    // The traversal meets the still-tagged list and leaves it unvisited.
    assert!(db.snapshot_step(), "still active on a live foreign tag");
    let started = std::time::Instant::now();
    assert!(
        db.finish_snapshot().is_none(),
        "finish must stay still-active on a no-progress live view, not spin"
    );
    assert!(
        started.elapsed() < std::time::Duration::from_secs(20),
        "finish parked instead of returning at once"
    );
    // Releasing the stale tag lets the next tick attach and commit.
    drop(stale);
    assert_eq!(foreign.load(Ordering::Acquire), 0);
    while db.snapshot_step() {}
    db.finish_snapshot().expect("snapshot finished");
}

/// A fixture for the abort tests: a large list, a real writer held inside the next view,
/// and a snapshot whose traversal attached it. The writer handle stays usable across the
/// abort (it is joined only in `settled`, with a bound), and the open-view count is
/// observed through the shared counter: after `abort_snapshot`/`flush` the `Db::snapshot`
/// is gone, so polling it would be vacuous.
struct HeldView {
    db: Db,
    handle: Option<snapshot_stream::StreamHandle>,
    open_views: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    path: PathBuf,
    orphans0: usize,
    buffer0: usize,
    totals0: (usize, usize),
}
fn held_view_fixture(name: &str) -> HeldView {
    let _cfg = Config::set(-2, 0);
    let orphans0 = qlist::orphan_bytes();
    let buffer0 = category_bytes(Category::SnapshotBuffer);
    let totals0 = qlist::orphan_totals();
    let mut db = Db::new();
    big_list(&mut db, b"big", 15, 200);
    let path = artifact(name);
    let (sink, handle) =
        writer_rdb_with_cap(&path, 8 << 20, 512 << 20, counts_for(1), None).expect("writer");
    handle.test_hold_in_view(true);
    db.start_snapshot_with_clone_max(sink, 4096);
    while db.snapshot_views_attached() == 0 && db.snapshot_step() {}
    assert_eq!(
        db.snapshot_views_attached(),
        1,
        "the traversal attached no view"
    );
    // The writer holds the view once the estimate is queued and the head is out.
    let started = std::time::Instant::now();
    while handle.test_view_estimate() == 0 || handle.written_bytes() < 64 {
        assert!(
            started.elapsed().as_secs() < 120,
            "the writer never took the view"
        );
        std::thread::yield_now();
    }
    assert!(db.snapshot_views_pending());
    let open_views = db
        .snapshot_open_views_shared()
        .expect("the snapshot is active");
    assert_eq!(
        open_views.load(Ordering::Acquire),
        1,
        "the view is live before the abort"
    );
    HeldView {
        db,
        handle: Some(handle),
        open_views,
        path,
        orphans0,
        buffer0,
        totals0,
    }
}
impl HeldView {
    /// Bounded wait on the shared counter: the abort drops the queued view and the writer
    /// drops the held one between two nodes, so the count reaches 0.
    fn views_closed(&self) {
        let started = std::time::Instant::now();
        while self.open_views.load(Ordering::Acquire) != 0 {
            assert!(
                started.elapsed()
                    < std::time::Duration::from_secs(if cfg!(miri) {
                        crate::MIRI_WAIT_SECS
                    } else {
                        120
                    }),
                "abort returned with a view still open"
            );
            std::thread::yield_now();
        }
    }
    fn settled(mut self) {
        let handle = self.handle.take().unwrap();
        handle.test_hold_in_view(false);
        // Bounded join in a helper thread: a regression where the abort stops signalling
        // the writer must fail the test instead of hanging it in `wait` forever.
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _ = tx.send(handle.wait());
        });
        let outcome = rx
            .recv_timeout(std::time::Duration::from_secs(if cfg!(miri) {
                crate::MIRI_WAIT_SECS
            } else {
                60
            }))
            .expect("the writer must return within the bound after abort");
        assert!(outcome.is_err(), "an aborted snapshot reports an error");
        self.views_closed();
        assert_eq!(
            self.open_views.load(Ordering::Acquire),
            0,
            "open_views reached 0 after the join"
        );
        drop(std::mem::take(&mut self.db));
        assert_eq!(qlist::orphan_bytes(), self.orphans0);
        assert_eq!(category_bytes(Category::SnapshotBuffer), self.buffer0);
        let (created, freed) = qlist::orphan_totals();
        assert_eq!(created - self.totals0.0, freed - self.totals0.1);
        let _ = std::fs::remove_file(&self.path);
    }
}

/// Abort during a writer-held view: bounded return, no event-loop park, no leak. The queued
/// view is dropped by the abort; the held one is dropped by the writer between two nodes.
#[test]
fn miri_two_thread_abort_with_a_writer_held_view_closes_it() {
    // The abort hands the queued view to the bio thread; join it at test end.
    let _bio = crate::lazyfree::BioGuard::new();
    // (The fixture holds `Config`; taking it twice would deadlock the shared mutex.)
    let mut f = held_view_fixture("abort-held");
    // `abort_snapshot` never waits for the writer (it marks, drops and wakes), so this
    // returns at once; the elapsed bound fails a regression that parks instead of
    // hanging the test binary.
    let started = std::time::Instant::now();
    f.db.abort_snapshot();
    assert!(
        started.elapsed() < std::time::Duration::from_secs(20),
        "abort_snapshot parked instead of returning at once"
    );
    f.settled();
}

/// FLUSHALL during a writer-held view: the same bounded abort through `Db::flush`.
#[test]
fn miri_two_thread_flush_during_a_writer_held_view() {
    // The flush aborts first, so the queued view goes to the bio thread; join it.
    let _bio = crate::lazyfree::BioGuard::new();
    // (The fixture holds `Config`; taking it twice would deadlock the shared mutex.)
    let mut f = held_view_fixture("flush-held");
    // As above: `flush` aborts without waiting for the writer.
    let started = std::time::Instant::now();
    f.db.flush();
    assert!(
        started.elapsed() < std::time::Duration::from_secs(20),
        "flush parked instead of returning at once"
    );
    f.settled();
}

/// A BGSAVE of a large list (LZF and PLAIN nodes, compression depth 1) under a write storm:
/// the dump must load in Valkey 9.1.2 with a matching DEBUG DIGEST of the pre-image.
#[cfg(all(not(miri), target_os = "linux"))]
#[test]
fn digest_under_a_write_storm_matches_the_pre_image() {
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::process::{Child, Command};
    use std::time::{Duration, Instant};
    const EXPIRE_MS: i64 = 4_102_444_800_000;
    let _cfg = Config::set(-2, 1);
    // Aborted snapshots hand queued views/buffers to the bio thread; join it at
    // test end so Miri sees no live thread.
    let _bio = crate::lazyfree::BioGuard::new();
    let orphans0 = qlist::orphan_bytes();
    let buffer0 = category_bytes(Category::SnapshotBuffer);
    let totals0 = qlist::orphan_totals();
    // Deterministic elements: repetitive (LZF-compressible packed nodes) and large
    // deterministic blobs (PLAIN nodes, one element per node).
    let lzf_items: Vec<Vec<u8>> = (0..4000).map(|i| vec![b'a' + (i % 4) as u8; 200]).collect();
    let plain_items: Vec<Vec<u8>> = (0..8)
        .map(|i| {
            let mut x = 0x9e37_79b9u32.wrapping_add((i as u32).wrapping_mul(0x85eb_ca6b));
            (0..20_000)
                .map(|_| {
                    x ^= x << 13;
                    x ^= x >> 17;
                    x ^= x << 5;
                    (x % 251) as u8
                })
                .collect()
        })
        .collect();
    // FerroKV: the pre-image data in database 0.
    let mut store = KvStore::new();
    let db0 = store.db(0).unwrap();
    push_all(db0, b"big", &lzf_items, End::Tail);
    push_all(db0, b"plain", &plain_items, End::Tail);
    db0.set(b"s1", b"v1", None);
    assert!(db0.set_expire(b"big", Some(EXPIRE_MS)));
    assert_eq!(db0.encoding(b"big"), Some(Encoding::Quicklist));
    assert_eq!(db0.encoding(b"plain"), Some(Encoding::Quicklist));
    let mut counts = [(0, 0); 16];
    counts[0] = (3, 1);
    let dump_path = artifact("storm-digest");
    let (sink, handle) =
        writer_rdb_with_cap(&dump_path, 8 << 20, 512 << 20, counts, None).expect("writer");
    store
        .db(0)
        .unwrap()
        .start_snapshot_with_clone_max(sink, 4096);
    // The storm: every mutating cell (LPUSH/RPUSH/LPOP/RPOP/LSET/LINSERT/LREM/LTRIM/LMOVE
    // and DEL/RENAME/MOVE/EXPIRE) interleaved with traversal slices. Whatever runs first
    // freezes the pre-image; every later write mutates the visited live list.
    let storm_round = |db: &mut Db, round: usize| {
        push_all(db, b"big", &[vec![b'h'; 300]], End::Head);
        push_all(db, b"big", &[vec![b't'; 300]], End::Tail);
        let mut w = db.list_write(b"big").unwrap().unwrap();
        let n = w.len() as i64;
        let at = (round as i64 * 7919) % n.max(1);
        w.replace_at_index(at, &vec![b'r'; 450]).unwrap();
        w.insert_at(at, &[b'm'; 100], true).unwrap();
        w.pop(End::Head);
        w.pop(End::Tail);
        w.remove_equal(&[b'm'; 100], 1, false);
        if round.is_multiple_of(4) && w.len() > 10 {
            w.del_range(0, 1);
        }
        drop(w);
        // LMOVE big -> plain (pop tail, push head) and back.
        let mut w = db.list_write(b"big").unwrap().unwrap();
        let moved = w.pop(End::Tail);
        drop(w);
        if let Some(elem) = moved {
            let mut w = db.list_write(b"plain").unwrap().unwrap();
            w.push(End::Head, &elem).unwrap();
            drop(w);
            let mut w = db.list_write(b"plain").unwrap().unwrap();
            let back = w.pop(End::Head);
            drop(w);
            if let Some(elem) = back {
                push_all(db, b"big", &[elem], End::Tail);
            }
        }
        // DEL / overwrite / RENAME / MOVE / EXPIRE / PERSIST across the small keys and
        // the plain list.
        db.set(b"s1", format!("v{round}").as_bytes(), None);
        let obj = db.take_object(b"plain");
        if let Some(obj) = obj {
            db.set_owned_object(format!("ren{round}").as_bytes(), obj, None);
            let back = db.take_object(format!("ren{round}").as_bytes());
            if let Some(back) = back {
                db.set_owned_object(b"plain", back, None);
            }
        }
        let _ = db.set_expire(b"big", Some(EXPIRE_MS + round as i64));
        let _ = db.set_expire(b"big", None);
        let _ = db.delete(format!("gone{round}").as_bytes());
        db.set(format!("gone{round}").as_bytes(), b"x", None);
    };
    for round in 0..30usize {
        storm_round(store.db(0).unwrap(), round);
        let db = store.db(0).unwrap();
        while db.snapshot_views_attached() == 0 && db.snapshot_step() {}
        let _ = db.snapshot_step();
    }
    {
        let db = store.db(0).unwrap();
        while db.snapshot_step() {}
        finish_with_writer(db);
    }
    handle.wait().expect("the dump commits");
    assert!(
        !store.db(0).unwrap().snapshot_views_pending(),
        "no view is open once the dump commits"
    );
    // valkey-check-rdb from the read-only Valkey 9.1.2 reference.
    let vsrc =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../../reference/valkey-9.1.2/src");
    let check = vsrc.join("valkey-check-rdb");
    assert!(check.exists(), "missing {}", check.display());
    let out = Command::new(&check)
        .arg(&dump_path)
        .output()
        .expect("run valkey-check-rdb");
    assert!(
        out.status.success(),
        "valkey-check-rdb failed: {} {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    // Minimal RESP client (only + - : $ replies; no arrays needed here).
    struct Resp;
    impl Resp {
        fn read_line(s: &mut TcpStream) -> Vec<u8> {
            let mut line = Vec::new();
            let mut b = [0u8; 1];
            loop {
                s.read_exact(&mut b).expect("read");
                if b[0] == b'\n' {
                    assert!(line.pop() == Some(b'\r'));
                    return line;
                }
                line.push(b[0]);
            }
        }
        fn cmd(s: &mut TcpStream, args: &[&[u8]]) -> String {
            let mut req = format!("*{}\r\n", args.len()).into_bytes();
            for a in args {
                req.extend_from_slice(format!("${}\r\n", a.len()).as_bytes());
                req.extend_from_slice(a);
                req.extend_from_slice(b"\r\n");
            }
            s.write_all(&req).expect("write");
            let line = Self::read_line(s);
            match line[0] {
                b'+' => String::from_utf8(line[1..].to_vec()).expect("utf8"),
                b':' => String::from_utf8(line[1..].to_vec()).expect("utf8"),
                b'$' => {
                    let n: i64 = std::str::from_utf8(&line[1..])
                        .expect("int")
                        .parse()
                        .expect("n");
                    assert!(n >= 0, "unexpected nil reply");
                    let mut buf = vec![0u8; n as usize + 2];
                    s.read_exact(&mut buf).expect("bulk");
                    assert!(buf.ends_with(b"\r\n"));
                    buf.truncate(n as usize);
                    String::from_utf8(buf).expect("utf8")
                }
                b'-' => panic!("server error: {}", String::from_utf8_lossy(&line[1..])),
                _ => panic!("unexpected reply: {}", String::from_utf8_lossy(&line)),
            }
        }
    }
    fn free_port() -> u16 {
        let l = TcpListener::bind("127.0.0.1:0").expect("bind");
        l.local_addr().expect("addr").port()
    }
    // Kills only the PID it started, even when the test unwinds.
    struct Guard(Option<Child>);
    impl Drop for Guard {
        fn drop(&mut self) {
            if let Some(mut c) = self.0.take() {
                let _ = c.kill();
                let _ = c.wait();
            }
        }
    }
    /// One attempt to boot a throwaway server: `None` when the child exits before answering
    /// PING (a port the bind lost in the `free_port` TOCTOU race, or a bad binary), or when
    /// a stranger answers (another test won the port; it answers PING too), so the
    /// caller can retry on a fresh port instead of failing the test intermittently.
    fn try_start_valkey(vsrc: &std::path::Path, port: u16, dir: &PathBuf) -> Option<Guard> {
        std::fs::create_dir_all(dir).expect("dir");
        let log = dir.join("log");
        let mut child: Child = Command::new(vsrc.join("valkey-server"))
            .args([
                "--port",
                &port.to_string(),
                "--bind",
                "127.0.0.1",
                "--dir",
                dir.to_str().expect("dir"),
                "--save",
                "",
                "--appendonly",
                "no",
                "--enable-debug-command",
                "yes",
                "--logfile",
                log.to_str().expect("log"),
            ])
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .expect("spawn valkey-server");
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            if Instant::now() > deadline {
                let _ = child.kill();
                let _ = child.wait();
                return None;
            }
            if let Ok(Some(_)) = child.try_wait() {
                let _ = child.wait();
                return None;
            }
            if let Ok(mut s) = TcpStream::connect(("127.0.0.1", port)) {
                s.set_read_timeout(Some(Duration::from_secs(20)))
                    .expect("timeout");
                if Resp::cmd(&mut s, &[b"PING"]) == "PONG" {
                    // Another test's server can hold this port, and it answers PING
                    // too: `INFO server` carries the process id, so only our child
                    // matches. On a mismatch kill ours and retry on a fresh port.
                    if Resp::cmd(&mut s, &[b"INFO", b"server"])
                        .contains(&format!("process_id:{}", child.id()))
                    {
                        break;
                    }
                    let _ = child.kill();
                    let _ = child.wait();
                    return None;
                }
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        Some(Guard(Some(child)))
    }
    /// Boot a throwaway server on a fresh port, retrying the bind race (bounded: 10 tries).
    fn start_valkey_retry(vsrc: &std::path::Path, dir: &PathBuf) -> (u16, Guard) {
        for _ in 0..10 {
            let port = free_port();
            if let Some(guard) = try_start_valkey(vsrc, port, dir) {
                return (port, guard);
            }
        }
        panic!("valkey-server did not start after 10 ports");
    }
    let workdir =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../../artifacts/p1-1d4/test-files");
    static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let tag = format!(
        "{}-{n}-{nanos}-{:016x}",
        std::process::id(),
        crate::test_seed_unique()
    );
    let v1dir = workdir.join(format!("storm-v1-{tag}"));
    let v2dir = workdir.join(format!("storm-v2-{tag}"));
    let server_bin = vsrc.clone();
    // V1 holds the pre-image data (reference DEBUG DIGEST).
    let (port1, mut g1) = start_valkey_retry(&server_bin, &v1dir);
    let digest1 = {
        let mut s = TcpStream::connect(("127.0.0.1", port1)).expect("connect");
        s.set_read_timeout(Some(Duration::from_secs(20)))
            .expect("timeout");
        Resp::cmd(
            &mut s,
            &[b"CONFIG", b"SET", b"list-max-listpack-size", b"-2"],
        );
        Resp::cmd(&mut s, &[b"CONFIG", b"SET", b"list-compress-depth", b"1"]);
        Resp::cmd(&mut s, &[b"SELECT", b"0"]);
        for chunk in lzf_items.chunks(300) {
            let mut args: Vec<&[u8]> = vec![b"RPUSH", b"big"];
            args.extend(chunk.iter().map(Vec::as_slice));
            Resp::cmd(&mut s, &args);
        }
        for chunk in plain_items.chunks(4) {
            let mut args: Vec<&[u8]> = vec![b"RPUSH", b"plain"];
            args.extend(chunk.iter().map(Vec::as_slice));
            Resp::cmd(&mut s, &args);
        }
        Resp::cmd(&mut s, &[b"SET", b"s1", b"v1"]);
        Resp::cmd(
            &mut s,
            &[b"PEXPIREAT", b"big", EXPIRE_MS.to_string().as_bytes()],
        );
        Resp::cmd(&mut s, &[b"DEBUG", b"DIGEST"])
    };
    if let Some(mut c) = g1.0.take() {
        let _ = c.kill();
        let _ = c.wait();
    }
    // V2 loads the FerroKV dump.
    std::fs::create_dir_all(&v2dir).expect("v2dir");
    std::fs::copy(&dump_path, v2dir.join("dump.rdb")).expect("copy dump");
    let (port2, mut g2) = start_valkey_retry(&server_bin, &v2dir);
    let digest2 = {
        let mut s = TcpStream::connect(("127.0.0.1", port2)).expect("connect");
        s.set_read_timeout(Some(Duration::from_secs(20)))
            .expect("timeout");
        Resp::cmd(&mut s, &[b"DEBUG", b"DIGEST"])
    };
    if let Some(mut c) = g2.0.take() {
        let _ = c.kill();
        let _ = c.wait();
    }
    assert_eq!(
        digest2, digest1,
        "Valkey loaded from the stormed dump must match the pre-image digest"
    );
    drop(store);
    assert_eq!(qlist::orphan_bytes(), orphans0);
    assert_eq!(category_bytes(Category::SnapshotBuffer), buffer0);
    let (created, freed) = qlist::orphan_totals();
    assert_eq!(created - totals0.0, freed - totals0.1);
    assert!(created > totals0.0, "the storm made no orphan");
    let _ = std::fs::remove_file(&dump_path);
    let _ = std::fs::remove_dir_all(&v1dir);
    let _ = std::fs::remove_dir_all(&v2dir);
}

/// UNLINK of a large list while the writer holds its view: the unlink returns at once (the
/// value goes to the bio thread), the dump still holds the pre-image, and every slot and
/// orphan is gone at the end (`open_views` 0, orphans back to baseline, one `lazyfreed`).
#[test]
fn lazyfree_unlink_large_list_while_writer_holds_view() {
    let _serial = crate::lazyfree::SERIAL
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let _shutdown = crate::lazyfree::BioGuard::new();
    #[cfg(not(miri))]
    let _cfg = Config::set(-2, 0);
    #[cfg(miri)]
    let _cfg = Config::set(1, 0);
    let (nodes, elem, clone_max) = if cfg!(miri) {
        // 70 nodes of tiny elements (fill 1 above), still over the lazyfree threshold.
        (70usize, 16usize, 256usize)
    } else {
        (70usize, 9000usize, 4096usize)
    };
    let orphans0 = qlist::orphan_bytes();
    let totals0 = qlist::orphan_totals();
    let freed0 = crate::lazyfree::freed();
    let mut db = Db::new();
    // Deterministic incompressible filler (see above): a repetitive fixture
    // would shrink below `clone_max` once the file path compresses, and the
    // view-path assertion would be vacuous.
    let items: Vec<Vec<u8>> = (0..nodes)
        .map(|i| {
            let mut x = 0x9E37_79B9_7F4A_7C15u64 ^ (i as u64).wrapping_mul(0xBF58_476D_1CE4_E5C9);
            (0..elem)
                .map(|_| {
                    x ^= x >> 12;
                    x ^= x << 25;
                    x ^= x >> 27;
                    x.wrapping_mul(0x2545_F491_4F6C_DD1D).to_be_bytes()[0]
                })
                .collect()
        })
        .collect();
    push_all(&mut db, b"big", &items, End::Tail);
    drop(items);
    assert_eq!(db.encoding(b"big"), Some(Encoding::Quicklist));
    assert!(
        db.free_effort_of(b"big").expect("list") > crate::lazyfree::LAZYFREE_THRESHOLD,
        "the list must be over the lazyfree threshold"
    );
    let expected =
        snapshot_stream::encode_object_record(BlobFormat::Rdb, b"big", None, &mut |out| {
            db.object(b"big").unwrap().rdb_save(out)
        });
    assert!(
        expected.len() > clone_max,
        "the record must take the view path"
    );
    let path = artifact("lazyfree-unlink-view");
    let (sink, handle) =
        writer_rdb_with_cap(&path, 8 << 20, 512 << 20, counts_for(1), None).expect("writer");
    handle.test_hold_in_view(true);
    db.start_snapshot_with_clone_max(sink, clone_max);
    while db.snapshot_views_attached() == 0 && db.snapshot_step() {}
    assert_eq!(
        db.snapshot_views_attached(),
        1,
        "the traversal attached no view"
    );
    let open_views = db.snapshot_open_views_shared().expect("snapshot active");
    let started = std::time::Instant::now();
    while handle.test_view_estimate() == 0 || handle.written_bytes() < 64 {
        assert!(
            started.elapsed()
                < std::time::Duration::from_secs(if cfg!(miri) {
                    crate::MIRI_WAIT_SECS
                } else {
                    120
                }),
            "the writer never entered the view"
        );
        std::thread::yield_now();
    }
    assert_eq!(open_views.load(Ordering::Acquire), 1, "the view is live");
    // UNLINK while the view is open: unlinked at once, freed on the bio thread.
    db.set_allow_async(true);
    assert!(db.delete(b"big"));
    db.set_allow_async(false);
    assert!(!db.contains(b"big"), "the key must be gone on return");
    // Deterministic cross-thread ordering: wait for the bio thread while the writer is
    // still held, then assert the freed leaves orphaned into the open slot. Without this
    // the writer resume races the bio free and a `B_SHARED` regression could slip
    // through (the writer might only touch the leaf after the bio is done).
    assert!(
        crate::lazyfree::drain(std::time::Duration::from_secs(if cfg!(miri) {
            crate::MIRI_WAIT_SECS
        } else {
            60
        })),
        "bio thread did not drain while the writer was held"
    );
    assert!(
        crate::lazyfree::wait_for_freed(
            freed0,
            1,
            std::time::Duration::from_secs(if cfg!(miri) {
                crate::MIRI_WAIT_SECS
            } else {
                60
            })
        ),
        "bio thread did not free the unlinked list while the writer was held"
    );
    assert!(
        qlist::orphan_bytes() > orphans0,
        "the bio free must orphan the shared leaves into the held view"
    );
    // Release the writer and drain both the snapshot and the bio thread.
    handle.test_hold_in_view(false);
    while db.snapshot_step() {}
    finish_with_writer(&mut db);
    assert!(
        crate::lazyfree::drain(std::time::Duration::from_secs(if cfg!(miri) {
            crate::MIRI_WAIT_SECS
        } else {
            60
        })),
        "bio thread did not drain"
    );
    assert!(
        crate::lazyfree::wait_for_freed(
            freed0,
            1,
            std::time::Duration::from_secs(if cfg!(miri) {
                crate::MIRI_WAIT_SECS
            } else {
                60
            })
        ),
        "bio thread did not free the unlinked list"
    );
    assert!(!db.snapshot_views_pending());
    handle.wait().expect("the dump commits");
    let bytes = std::fs::read(&path).expect("dump");
    assert!(
        bytes
            .windows(expected.len())
            .any(|w| w == expected.as_slice()),
        "the streamed record equals the pre-image record"
    );
    assert_eq!(
        open_views.load(Ordering::Relaxed),
        0,
        "open_views reached 0"
    );
    assert_eq!(
        qlist::orphan_bytes(),
        orphans0,
        "orphan bytes did not return"
    );
    let (created, freed) = qlist::orphan_totals();
    assert_eq!(created - totals0.0, freed - totals0.1, "orphans leaked");
    assert!(created > totals0.0, "the drop made no orphan");
    drop(db);
    let _ = std::fs::remove_file(&path);
}

/// Abort while a queued view holds ~1x list of orphans: the abort must hand the view to
/// the bio thread instead of freeing its orphans on the event loop. The writer is held so
/// the view stays queued (the writer cannot have taken it); `sync_views` delta 0 proves no
/// view — and so no orphan — was freed on the calling thread, and `open_views` 0 plus the
/// orphan/baseline checks prove everything was freed later on the bio thread.
#[test]
fn abort_queued_view_with_orphans_frees_on_bio_thread() {
    let _serial = crate::lazyfree::SERIAL
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let _shutdown = crate::lazyfree::BioGuard::new();
    #[cfg(not(miri))]
    let _cfg = Config::set(-2, 0);
    #[cfg(miri)]
    let _cfg = Config::set(1, 0);
    let (nodes, elem, clone_max) = if cfg!(miri) {
        (70usize, 16usize, 256usize)
    } else {
        (70usize, 9000usize, 4096usize)
    };
    let orphans0 = qlist::orphan_bytes();
    let totals0 = qlist::orphan_totals();
    let buffer0 = category_bytes(Category::SnapshotBuffer);
    let mut db = Db::new();
    let items: Vec<Vec<u8>> = (0..nodes).map(|i| vec![(i % 251) as u8; elem]).collect();
    push_all(&mut db, b"big", &items, End::Tail);
    drop(items);
    assert_eq!(db.encoding(b"big"), Some(Encoding::Quicklist));
    let path = artifact("abort-queued-view-bio");
    let (sink, handle) =
        writer_rdb_with_cap(&path, 8 << 20, 512 << 20, counts_for(1), None).expect("writer");
    // Hold the writer so the attached view stays queued instead of being taken.
    handle.test_hold_writer(true);
    db.start_snapshot_with_clone_max(sink, clone_max);
    while db.snapshot_views_attached() == 0 && db.snapshot_step() {}
    assert_eq!(
        db.snapshot_views_attached(),
        1,
        "the traversal attached no view"
    );
    let open_views = db.snapshot_open_views_shared().expect("snapshot active");
    assert_eq!(open_views.load(Ordering::Acquire), 1, "the view is live");
    // Mutate the live list while the view is queued: unshare copies the shared leaves
    // and the old ones become orphans of the queued slot (~1x the list).
    for round in 0..20usize {
        push_all(&mut db, b"big", &[vec![b'h'; 300]], End::Head);
        let mut w = db.list_write(b"big").unwrap().unwrap();
        let n = w.len() as i64;
        w.replace_at_index((round as i64 * n) / 21, &vec![b'r'; 450])
            .unwrap();
        w.pop(End::Tail);
        drop(w);
    }
    let orphans_queued = qlist::orphan_bytes();
    assert!(
        orphans_queued > orphans0,
        "the storm made no orphan while the view was queued"
    );
    let sync0 = crate::lazyfree::sync_views();
    // Abort with the writer still held: the queued view must go to the bio thread, so no
    // view drop — and no orphan free — runs on this thread.
    db.abort_snapshot();
    assert_eq!(
        crate::lazyfree::sync_views() - sync0,
        0,
        "the abort freed a queued view on the calling thread"
    );
    // Release the writer (it sees the abort and fails) and wait for the bio thread to
    // close the slot: `open_views` falls only after the slot closes.
    handle.test_hold_writer(false);
    let started = std::time::Instant::now();
    while open_views.load(Ordering::Acquire) != 0 {
        assert!(
            started.elapsed()
                < std::time::Duration::from_secs(if cfg!(miri) {
                    crate::MIRI_WAIT_SECS
                } else {
                    60
                }),
            "the bio thread never closed the aborted view"
        );
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    // Bounded join of the writer: it must observe the abort instead of hanging.
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let _ = tx.send(handle.wait());
    });
    let outcome = rx
        .recv_timeout(std::time::Duration::from_secs(if cfg!(miri) {
            crate::MIRI_WAIT_SECS
        } else {
            60
        }))
        .expect("the writer must return after the abort");
    assert!(outcome.is_err(), "an aborted snapshot reports an error");
    assert_eq!(
        open_views.load(Ordering::Relaxed),
        0,
        "open_views reached 0"
    );
    let started = std::time::Instant::now();
    while qlist::orphan_bytes() != orphans0 {
        assert!(
            started.elapsed()
                < std::time::Duration::from_secs(if cfg!(miri) {
                    crate::MIRI_WAIT_SECS
                } else {
                    60
                }),
            "orphan bytes did not return after the bio free"
        );
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    assert_eq!(category_bytes(Category::SnapshotBuffer), buffer0);
    let (created, freed) = qlist::orphan_totals();
    assert_eq!(created - totals0.0, freed - totals0.1, "orphans leaked");
    assert!(created > totals0.0, "the queued view held no orphan");
    drop(db);
    let _ = std::fs::remove_file(&path);
}

/// FLUSHALL ASYNC with a writer-held view: the abort runs first (same path as the sync
/// flush), the tables swap at once, and the bio thread frees both the tables and the
/// aborted views. No crash, `open_views` 0, orphans back to baseline, frees settle.
#[test]
fn flush_async_with_writer_held_view_empties_and_frees_on_bio() {
    let _serial = crate::lazyfree::SERIAL
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let _shutdown = crate::lazyfree::BioGuard::new();
    #[cfg(not(miri))]
    let _cfg = Config::set(-2, 0);
    #[cfg(miri)]
    let _cfg = Config::set(1, 0);
    let (nodes, elem, clone_max) = if cfg!(miri) {
        (70usize, 16usize, 256usize)
    } else {
        (70usize, 9000usize, 4096usize)
    };
    let orphans0 = qlist::orphan_bytes();
    let totals0 = qlist::orphan_totals();
    let buffer0 = category_bytes(Category::SnapshotBuffer);
    let freed0 = crate::lazyfree::freed();
    let mut db = Db::new();
    let items: Vec<Vec<u8>> = (0..nodes).map(|i| vec![(i % 251) as u8; elem]).collect();
    push_all(&mut db, b"big", &items, End::Tail);
    drop(items);
    db.set(b"s", b"v", None);
    assert_eq!(db.encoding(b"big"), Some(Encoding::Quicklist));
    let path = artifact("flush-async-view");
    let (sink, handle) =
        writer_rdb_with_cap(&path, 8 << 20, 512 << 20, counts_for(2), None).expect("writer");
    handle.test_hold_in_view(true);
    db.start_snapshot_with_clone_max(sink, clone_max);
    while db.snapshot_views_attached() == 0 && db.snapshot_step() {}
    assert_eq!(
        db.snapshot_views_attached(),
        1,
        "the traversal attached no view"
    );
    let open_views = db.snapshot_open_views_shared().expect("snapshot active");
    let started = std::time::Instant::now();
    while handle.test_view_estimate() == 0 || handle.written_bytes() < 64 {
        assert!(
            started.elapsed()
                < std::time::Duration::from_secs(if cfg!(miri) {
                    crate::MIRI_WAIT_SECS
                } else {
                    120
                }),
            "the writer never entered the view"
        );
        std::thread::yield_now();
    }
    assert_eq!(open_views.load(Ordering::Acquire), 1, "the view is live");
    // FLUSHALL ASYNC aborts the snapshot first, then swaps empty tables at once.
    db.flush_async();
    assert!(db.is_empty(), "the tables must be swapped on return");
    assert!(!db.snapshot_views_pending(), "the abort took the snapshot");
    // Release the writer and drain both the snapshot writer and the bio thread.
    handle.test_hold_in_view(false);
    let started = std::time::Instant::now();
    while open_views.load(Ordering::Acquire) != 0 {
        assert!(
            started.elapsed()
                < std::time::Duration::from_secs(if cfg!(miri) {
                    crate::MIRI_WAIT_SECS
                } else {
                    60
                }),
            "open_views never reached 0 after FLUSHALL ASYNC"
        );
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    assert!(
        crate::lazyfree::drain(std::time::Duration::from_secs(if cfg!(miri) {
            crate::MIRI_WAIT_SECS
        } else {
            60
        })),
        "bio thread did not drain"
    );
    assert!(
        crate::lazyfree::wait_for_freed(
            freed0,
            2,
            std::time::Duration::from_secs(if cfg!(miri) {
                crate::MIRI_WAIT_SECS
            } else {
                60
            })
        ),
        "bio thread did not free the flushed tables"
    );
    assert_eq!(
        open_views.load(Ordering::Relaxed),
        0,
        "open_views reached 0"
    );
    assert_eq!(
        qlist::orphan_bytes(),
        orphans0,
        "orphan bytes did not return"
    );
    assert_eq!(category_bytes(Category::SnapshotBuffer), buffer0);
    let (created, freed) = qlist::orphan_totals();
    assert_eq!(created - totals0.0, freed - totals0.1, "orphans leaked");
    drop(db);
    let _ = std::fs::remove_file(&path);
}

/// A BGSAVE of a small (listpack) and a large (hashtable, above `clone_max`, on the
/// record-before-write path) hash under a write storm: the dump must load in Valkey
/// 9.1.2 with a matching DEBUG DIGEST of the pre-image. Mirrors
/// `digest_under_a_write_storm_matches_the_pre_image` for the hash type.
// LOW-5: a default-build hash larger than the snapshot hard cap. The
// record-before-write path (E6) must survive writes to an over-cap volatile
// hash mid-snapshot, and the dump must carry HASH_2.
#[cfg(all(not(miri), target_os = "linux"))]
#[test]
fn big_volatile_hash_records_before_write_under_snapshot() {
    use crate::KvStore;
    use crate::hash::{EXPIRY_NONE, ExpireFlag};
    use std::process::Command;
    let _bio = crate::lazyfree::BioGuard::new();
    let mut store = KvStore::new();
    {
        let db = store.db(0).unwrap();
        let mut w = db.hash_create(b"big");
        // ~1500 fields x ~100 B values: well over the 64 KiB clone cap.
        for i in 0..1500 {
            let f = format!("f{i:04}").into_bytes();
            let v = vec![b'v'; 100];
            w.set(&f, &v, EXPIRY_NONE, false);
        }
        // Every third field carries a far-future expiry (volatile tracking).
        for i in (0..1500).step_by(3) {
            let f = format!("f{i:04}").into_bytes();
            assert_eq!(
                w.set_expire(&f, 9_999_999_999_999, ExpireFlag::Always),
                crate::hash::SetExpireResult::Successful
            );
        }
        let volatile_now = w.has_volatile();
        assert!(volatile_now);
    }
    {
        // The server's write tail syncs the volatile index after every hash
        // command (`dbUpdateObjectWithVolatileItemsTracking`); raw keyspace
        // users do the same explicitly.
        let has = store
            .db(0)
            .unwrap()
            .hash_write(b"big")
            .unwrap()
            .unwrap()
            .has_volatile();
        store.db(0).unwrap().update_volatile_tracking(b"big", has);
        let db = store.db(0).unwrap();
        assert!(db.has_volatile(b"big"));
        let bytes = db.hash_ref(b"big").unwrap().unwrap().alloc_bytes();
        assert!(
            bytes > 64 * 1024,
            "the hash must exceed the clone cap, got {bytes}"
        );
    }
    let dump_path = artifact("hash-big-volatile");
    let (sink, handle) =
        writer_rdb_with_cap(&dump_path, 8 << 20, 512 << 20, counts_for(1), None).expect("writer");
    {
        let db = store.db(0).unwrap();
        db.start_snapshot_with_clone_max(sink, 4096);
        // Writes to the unvisited over-cap hash take record-before-write.
        let mut w = db.hash_write(b"big").unwrap().unwrap();
        for i in 0..10 {
            w.set(format!("new{i}").as_bytes(), b"x", EXPIRY_NONE, false);
        }
        for i in 0..5 {
            w.delete(format!("f{i:04}").as_bytes());
        }
        drop(w);
        while db.snapshot_step() {}
        finish_with_writer(db);
    }
    handle.wait().expect("the dump commits");
    // The live hash reflects every write; volatile tracking survived.
    {
        let db = store.db(0).unwrap();
        let h = db.hash_ref(b"big").unwrap().unwrap();
        for i in 0..10 {
            assert!(h.exists(format!("new{i}").as_bytes()));
        }
        for i in 0..5 {
            assert!(!h.exists(format!("f{i:04}").as_bytes()));
        }
        assert!(db.has_volatile(b"big"));
    }
    // valkey-check-rdb from the read-only Valkey 9.1.2 reference.
    let vsrc =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../../reference/valkey-9.1.2/src");
    let check = vsrc.join("valkey-check-rdb");
    assert!(check.exists(), "missing {}", check.display());
    let out = Command::new(&check)
        .arg(&dump_path)
        .output()
        .expect("run valkey-check-rdb");
    assert!(
        out.status.success(),
        "valkey-check-rdb failed: {} {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

#[cfg(all(not(miri), target_os = "linux"))]
#[test]
fn hash_digest_under_a_write_storm_matches_the_pre_image() {
    use crate::KvStore;
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::process::{Child, Command};
    use std::time::{Duration, Instant};
    let _cfg = Config::set(-2, 1);
    // Aborted snapshots hand queued views/buffers to the bio thread; join it at
    // test end so Miri sees no live thread.
    let _bio = crate::lazyfree::BioGuard::new();
    // Deterministic fields: a small hash (listpack) and a large one (hashtable).
    let small: Vec<(Vec<u8>, Vec<u8>)> = (0..8)
        .map(|i| (format!("sf{i}").into_bytes(), format!("sv{i}").into_bytes()))
        .collect();
    let big: Vec<(Vec<u8>, Vec<u8>)> = (0..2000)
        .map(|i| {
            (
                format!("f{i:04}").into_bytes(),
                format!("v{i:04}").into_bytes(),
            )
        })
        .collect();
    // FerroKV: the pre-image data in database 0.
    let mut store = KvStore::new();
    {
        let db = store.db(0).unwrap();
        let mut w = db.hash_create(b"hsmall");
        let (f, v): (Vec<&[u8]>, Vec<&[u8]>) = (
            small.iter().map(|(f, _)| f.as_slice()).collect(),
            small.iter().map(|(_, v)| v.as_slice()).collect(),
        );
        w.try_convert(&f, &v);
        for (f, v) in &small {
            w.set(f, v, encodings::entry::EXPIRY_NONE, false);
        }
        drop(w);
        for chunk in big.chunks(200) {
            let (f, v): (Vec<&[u8]>, Vec<&[u8]>) = (
                chunk.iter().map(|(f, _)| f.as_slice()).collect(),
                chunk.iter().map(|(_, v)| v.as_slice()).collect(),
            );
            if db.hash_write(b"hbig").unwrap().is_none() {
                let mut w = db.hash_create(b"hbig");
                w.try_convert(&f, &v);
                for (f, v) in chunk {
                    w.set(f, v, encodings::entry::EXPIRY_NONE, false);
                }
            } else {
                let mut w = db.hash_write(b"hbig").unwrap().unwrap();
                w.try_convert(&f, &v);
                for (f, v) in chunk {
                    w.set(f, v, encodings::entry::EXPIRY_NONE, false);
                }
            }
        }
    }
    assert_eq!(
        store.db(0).unwrap().encoding(b"hsmall"),
        Some(Encoding::Listpack)
    );
    assert_eq!(
        store.db(0).unwrap().encoding(b"hbig"),
        Some(Encoding::Hashtable)
    );
    let mut counts = [(0, 0); 16];
    counts[0] = (2, 0);
    let dump_path = artifact("hash-storm-digest");
    let (sink, handle) =
        writer_rdb_with_cap(&dump_path, 8 << 20, 512 << 20, counts, None).expect("writer");
    store
        .db(0)
        .unwrap()
        .start_snapshot_with_clone_max(sink, 4096);
    // The storm: HSET new/overwrite fields, HDEL fields, on both hashes. Whatever runs
    // first freezes the pre-image; every later write mutates the visited live hash.
    let storm_round = |db: &mut Db, round: usize| {
        let mut w = db.hash_write(b"hbig").unwrap().unwrap();
        for i in 0..10 {
            w.set(
                format!("new{round}-{i}").as_bytes(),
                b"x",
                encodings::entry::EXPIRY_NONE,
                false,
            );
            w.set(
                format!("f{:04}", (round * 131 + i * 17) % 2000).as_bytes(),
                b"overwritten",
                encodings::entry::EXPIRY_NONE,
                false,
            );
        }
        for i in 0..5 {
            w.delete(format!("f{:04}", (round * 57 + i * 31) % 2000).as_bytes());
        }
        drop(w);
        let mut w = db.hash_write(b"hsmall").unwrap().unwrap();
        w.set(
            format!("s{round}").as_bytes(),
            b"y",
            encodings::entry::EXPIRY_NONE,
            false,
        );
        if round.is_multiple_of(3) {
            w.delete(format!("sf{}", round % 8).as_bytes());
        }
        drop(w);
    };
    for round in 0..30usize {
        storm_round(store.db(0).unwrap(), round);
        let db = store.db(0).unwrap();
        while db.snapshot_views_attached() == 0 && db.snapshot_step() {}
        let _ = db.snapshot_step();
    }
    {
        let db = store.db(0).unwrap();
        while db.snapshot_step() {}
        finish_with_writer(db);
    }
    handle.wait().expect("the dump commits");
    assert!(
        !store.db(0).unwrap().snapshot_views_pending(),
        "no view is open once the dump commits"
    );
    // valkey-check-rdb from the read-only Valkey 9.1.2 reference.
    let vsrc =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../../reference/valkey-9.1.2/src");
    let check = vsrc.join("valkey-check-rdb");
    assert!(check.exists(), "missing {}", check.display());
    let out = Command::new(&check)
        .arg(&dump_path)
        .output()
        .expect("run valkey-check-rdb");
    assert!(
        out.status.success(),
        "valkey-check-rdb failed: {} {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    // Minimal RESP client (only + - : $ replies; no arrays needed here).
    struct Resp;
    impl Resp {
        fn read_line(s: &mut TcpStream) -> Vec<u8> {
            let mut line = Vec::new();
            let mut b = [0u8; 1];
            loop {
                s.read_exact(&mut b).expect("read");
                if b[0] == b'\n' {
                    assert!(line.pop() == Some(b'\r'));
                    return line;
                }
                line.push(b[0]);
            }
        }
        fn cmd(s: &mut TcpStream, args: &[&[u8]]) -> String {
            let mut req = format!("*{}\r\n", args.len()).into_bytes();
            for a in args {
                req.extend_from_slice(format!("${}\r\n", a.len()).as_bytes());
                req.extend_from_slice(a);
                req.extend_from_slice(b"\r\n");
            }
            s.write_all(&req).expect("write");
            let line = Self::read_line(s);
            match line[0] {
                b'+' => String::from_utf8(line[1..].to_vec()).expect("utf8"),
                b':' => String::from_utf8(line[1..].to_vec()).expect("utf8"),
                b'$' => {
                    let n: i64 = std::str::from_utf8(&line[1..])
                        .expect("int")
                        .parse()
                        .expect("n");
                    assert!(n >= 0, "unexpected nil reply");
                    let mut buf = vec![0u8; n as usize + 2];
                    s.read_exact(&mut buf).expect("bulk");
                    assert!(buf.ends_with(b"\r\n"));
                    buf.truncate(n as usize);
                    String::from_utf8(buf).expect("utf8")
                }
                b'-' => panic!("server error: {}", String::from_utf8_lossy(&line[1..])),
                _ => panic!("unexpected reply: {}", String::from_utf8_lossy(&line)),
            }
        }
    }
    fn free_port() -> u16 {
        let l = TcpListener::bind("127.0.0.1:0").expect("bind");
        l.local_addr().expect("addr").port()
    }
    // Kills only the PID it started, even when the test unwinds.
    struct Guard(Option<Child>);
    impl Drop for Guard {
        fn drop(&mut self) {
            if let Some(mut c) = self.0.take() {
                let _ = c.kill();
                let _ = c.wait();
            }
        }
    }
    /// One attempt to boot a throwaway server: `None` when the child exits before answering
    /// PING (a port the bind lost in the `free_port` TOCTOU race, or a bad binary), or when
    /// a stranger answers (another test won the port; it answers PING too), so the
    /// caller can retry on a fresh port instead of failing the test intermittently.
    fn try_start_valkey(vsrc: &std::path::Path, port: u16, dir: &PathBuf) -> Option<Guard> {
        std::fs::create_dir_all(dir).expect("dir");
        let log = dir.join("log");
        let mut child: Child = Command::new(vsrc.join("valkey-server"))
            .args([
                "--port",
                &port.to_string(),
                "--bind",
                "127.0.0.1",
                "--dir",
                dir.to_str().expect("dir"),
                "--save",
                "",
                "--appendonly",
                "no",
                "--enable-debug-command",
                "yes",
                "--logfile",
                log.to_str().expect("log"),
            ])
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .expect("spawn valkey-server");
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            if Instant::now() > deadline {
                let _ = child.kill();
                let _ = child.wait();
                return None;
            }
            if let Ok(Some(_)) = child.try_wait() {
                let _ = child.wait();
                return None;
            }
            if let Ok(mut s) = TcpStream::connect(("127.0.0.1", port)) {
                s.set_read_timeout(Some(Duration::from_secs(20)))
                    .expect("timeout");
                if Resp::cmd(&mut s, &[b"PING"]) == "PONG" {
                    // Another test's server can hold this port, and it answers PING
                    // too: `INFO server` carries the process id, so only our child
                    // matches. On a mismatch kill ours and retry on a fresh port.
                    if Resp::cmd(&mut s, &[b"INFO", b"server"])
                        .contains(&format!("process_id:{}", child.id()))
                    {
                        break;
                    }
                    let _ = child.kill();
                    let _ = child.wait();
                    return None;
                }
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        Some(Guard(Some(child)))
    }
    /// Boot a throwaway server on a fresh port, retrying the bind race (bounded: 10 tries).
    fn start_valkey_retry(vsrc: &std::path::Path, dir: &PathBuf) -> (u16, Guard) {
        for _ in 0..10 {
            let port = free_port();
            if let Some(guard) = try_start_valkey(vsrc, port, dir) {
                return (port, guard);
            }
        }
        panic!("valkey-server did not start after 10 ports");
    }
    let workdir =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../../artifacts/p1-1d4/test-files");
    static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let tag = format!(
        "{}-{n}-{nanos}-{:016x}",
        std::process::id(),
        crate::test_seed_unique()
    );
    let v1dir = workdir.join(format!("hash-storm-v1-{tag}"));
    let v2dir = workdir.join(format!("hash-storm-v2-{tag}"));
    let server_bin = vsrc.clone();
    // V1 holds the pre-image data (reference DEBUG DIGEST).
    let (port1, mut g1) = start_valkey_retry(&server_bin, &v1dir);
    let digest1 = {
        let mut s = TcpStream::connect(("127.0.0.1", port1)).expect("connect");
        s.set_read_timeout(Some(Duration::from_secs(20)))
            .expect("timeout");
        Resp::cmd(&mut s, &[b"SELECT", b"0"]);
        for chunk in small.chunks(4) {
            let mut args: Vec<&[u8]> = vec![b"HSET", b"hsmall"];
            for (f, v) in chunk {
                args.push(f);
                args.push(v);
            }
            Resp::cmd(&mut s, &args);
        }
        for chunk in big.chunks(200) {
            let mut args: Vec<&[u8]> = vec![b"HSET", b"hbig"];
            for (f, v) in chunk {
                args.push(f);
                args.push(v);
            }
            Resp::cmd(&mut s, &args);
        }
        Resp::cmd(&mut s, &[b"DEBUG", b"DIGEST"])
    };
    if let Some(mut c) = g1.0.take() {
        let _ = c.kill();
        let _ = c.wait();
    }
    // V2 loads the FerroKV dump.
    std::fs::create_dir_all(&v2dir).expect("v2dir");
    std::fs::copy(&dump_path, v2dir.join("dump.rdb")).expect("copy dump");
    let (port2, mut g2) = start_valkey_retry(&server_bin, &v2dir);
    let digest2 = {
        let mut s = TcpStream::connect(("127.0.0.1", port2)).expect("connect");
        s.set_read_timeout(Some(Duration::from_secs(20)))
            .expect("timeout");
        Resp::cmd(&mut s, &[b"DEBUG", b"DIGEST"])
    };
    if let Some(mut c) = g2.0.take() {
        let _ = c.kill();
        let _ = c.wait();
    }
    assert_eq!(
        digest2, digest1,
        "Valkey loaded from the stormed hash dump must match the pre-image digest"
    );
    drop(store);
    let _ = std::fs::remove_file(&dump_path);
    let _ = std::fs::remove_dir_all(&v1dir);
    let _ = std::fs::remove_dir_all(&v2dir);
}
