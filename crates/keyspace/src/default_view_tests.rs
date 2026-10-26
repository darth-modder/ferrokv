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
    dir.join(format!("{name}-{}-{n}-{nanos}.rdb", std::process::id()))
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
            started.elapsed() < std::time::Duration::from_secs(if cfg!(miri) { 60 } else { 120 }),
            "finish_snapshot never stopped reporting still-active"
        );
        std::thread::yield_now();
    }
}

/// The executor mutates the list (unshare plus orphan) while the writer streams its view: the
/// dump holds the pre-image, the peak buffered memory stays bounded (no whole-value buffer),
/// and every slot and orphan is gone at the end.
#[test]
fn miri_two_thread_executor_mutates_while_writer_streams_view() {
    let _cfg = Config::set(-2, 0);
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
    let items: Vec<Vec<u8>> = (0..count).map(|i| vec![b'a' + (i % 20) as u8; elem]).collect();
    push_all(&mut db, b"big", &items, End::Tail);
    drop(items);
    assert_eq!(db.encoding(b"big"), Some(Encoding::Quicklist));
    let expected = snapshot_stream::encode_object_record(
        BlobFormat::Rdb,
        b"big",
        None,
        &mut |out| db.object(b"big").unwrap().rdb_save(out),
    );
    assert!(
        expected.len() > clone_max,
        "the record must take the view path"
    );
    let path = artifact("default-two-thread");
    let (sink, handle) =
        writer_rdb_with_cap(&path, 8 << 20, 512 << 20, counts_for(1), None).expect("writer");
    db.start_snapshot_with_clone_max(sink, clone_max);
    // The traversal attaches the view; the writer starts streaming it.
    while db.snapshot_views_attached() == 0 && db.snapshot_step() {}
    assert_eq!(db.snapshot_views_attached(), 1, "the traversal attached no view");
    assert!(db.snapshot_views_pending());
    // The storm mutates the live list while the writer reads the spine copy.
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
    while db.snapshot_step() {}
    finish_with_writer(&mut db);
    assert!(
        !db.snapshot_views_pending(),
        "no view is open once the dump commits"
    );
    let peak_memory = handle.peak_memory_bytes();
    handle.wait().expect("the dump commits");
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
    assert_eq!(qlist::orphan_bytes(), orphans0, "orphan bytes did not return");
    assert_eq!(category_bytes(Category::SnapshotBuffer), buffer0);
    let (created, freed) = qlist::orphan_totals();
    assert_eq!(created - totals0.0, freed - totals0.1, "orphans leaked");
    assert!(created > totals0.0, "the storm made no orphan");
    std::fs::remove_file(path).expect("remove dump");
}
