//! Real-code tests of writer-streamed views (ADR-0008 step 5b): the reader or the executor hands a
//! view to the sink's writer thread, which streams its nodes into the output; the view is read on
//! a third thread, a record far above the hard buffer cap streams without hitting it, and an abort
//! reaches a view the writer holds.
//!
//! The orphan counters are process-global; every test holds `Config` (a process-wide lock) and the
//! check script runs one process per test (nextest).
use super::*;
use crate::Encoding;
use crate::list_tests::{Config, push_all};
use crate::snapshot_stream::{crc64, encode_object_record, writer_rdb_thread_capped};
use crate::{BlobFormat, Db};
use alloc_acct::category_bytes;
use encodings::quicklist as qlist;
use encodings::quicklist::End;
use std::path::PathBuf;

fn artifact(name: &str) -> PathBuf {
    let dir =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../../artifacts/p1-1d5b/test-files");
    std::fs::create_dir_all(&dir).expect("create test artifact directory");
    // Unique per call and per Miri seed: the many-seeds mode runs each seed as a separate
    // interpreter in one host process, so statics restart at 0 in every seed and only the
    // clock tells them apart.
    static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let n = format!("{n}-{nanos}");
    dir.join(format!("{name}-{}-{n}.rdb", std::process::id()))
}

fn counts() -> [(usize, usize); 16] {
    let mut counts = [(0, 0); 16];
    counts[0] = (3, 1);
    counts
}

#[derive(Clone, Copy)]
enum Claimant {
    /// The reader claims the list and hands its view to the writer; the executor writes after.
    Reader,
    /// The executor claims it with its first write (the reader starts later).
    Executor,
}

/// The list size in bytes the tests dump, and the hard cap that is far below it.
const fn sizes() -> (usize, usize, usize) {
    if cfg!(miri) {
        (300, 100, 4 << 10)
    } else {
        (200_000, 100, 4 << 20)
    }
}

/// A dump of one list whose RDB record is larger than the hard cap, while the executor rewrites
/// the list: the record in the file equals the pre-image record built the old way, the checksum
/// covers it, nothing near the record's size was ever buffered, and every slot and orphan is gone.
fn dump_a_record_above_the_cap(claimant: Claimant) {
    let _cfg = Config::set(-2, 0);
    let (count, elem, hard_cap) = sizes();
    let orphans0 = qlist::orphan_bytes();
    let buffer0 = category_bytes(Category::SnapshotBuffer);
    let totals0 = qlist::orphan_totals();
    let mut db = Db::new();
    let items: Vec<Vec<u8>> = (0..count)
        .map(|i| vec![b'a' + (i % 20) as u8; elem])
        .collect();
    push_all(&mut db, b"big", &items, End::Tail);
    drop(items);
    db.set(b"str", b"value", None);
    push_all(&mut db, b"small", &[b"x".to_vec()], End::Tail);
    let expire = 4_000_000_000_000;
    assert!(db.set_expire(b"big", Some(expire)));
    assert_eq!(db.encoding(b"big"), Some(Encoding::Quicklist));
    let expected = encode_object_record(BlobFormat::Rdb, b"big", Some(expire), &mut |out| {
        db.object(b"big").unwrap().rdb_save(out)
    });
    assert!(
        expected.len() > 2 * hard_cap,
        "the record ({} B) must exceed the hard cap ({hard_cap} B)",
        expected.len()
    );

    let path = artifact(match claimant {
        Claimant::Reader => "above-cap-reader",
        Claimant::Executor => "above-cap-executor",
    });
    let (sink, handle) =
        writer_rdb_thread_capped(&path, 64 << 10, hard_cap, counts(), None).expect("writer");
    let control = ThreadControl::with_clone_max(sink, 4096);
    let view = db.start_thread_snapshot(control.clone());
    let storm = |db: &mut Db| {
        for round in 0..20usize {
            push_all(db, b"big", &[vec![b'h'; 300]], End::Head);
            let mut w = db.list_write(b"big").unwrap().unwrap();
            let n = w.len() as i64;
            w.replace_at_index((round as i64 * n) / 21, &vec![b'r'; 450])
                .unwrap();
            w.pop(End::Tail);
        }
    };
    let reader = match claimant {
        Claimant::Reader => {
            let reader = spawn(vec![view], control.clone(), None).unwrap();
            while control.views_attached() == 0 {
                std::thread::yield_now();
            }
            storm(&mut db);
            reader
        }
        Claimant::Executor => {
            storm(&mut db);
            assert_eq!(
                control.views_attached(),
                1,
                "the executor attached the view"
            );
            spawn(vec![view], control.clone(), None).unwrap()
        }
    };
    while !reader.is_scan_done() {
        std::thread::yield_now();
    }
    assert!(!control.is_aborted(), "unexpected abort");
    db.end_thread_snapshot();
    reader.stop();
    reader.join().unwrap();
    let peak = handle.peak_bytes();
    let peak_memory = handle.peak_memory_bytes();
    let (result, written) = handle.wait_counted();
    result.expect("the dump commits");

    let bytes = std::fs::read(&path).expect("dump");
    assert_eq!(written, bytes.len());
    assert_eq!(
        u64::from_le_bytes(bytes[bytes.len() - 8..].try_into().unwrap()),
        crc64(0, &bytes[..bytes.len() - 8]),
        "the checksum covers the streamed record"
    );
    assert!(
        bytes
            .windows(expected.len())
            .any(|w| w == expected.as_slice()),
        "the streamed record equals the pre-image record"
    );
    assert!(
        peak >= expected.len(),
        "peak {peak} B misses the {} B streamed record: views are not counted",
        expected.len()
    );
    assert!(
        peak_memory < hard_cap,
        "peak buffered memory {peak_memory} B vs cap {hard_cap} B: the record was buffered"
    );
    assert_eq!(control.open_views(), 0, "a view slot is still open");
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

/// Orphan bytes hold back-pressure even with nothing queued (red: `backpressured` ignored
/// orphans, so an empty sink with a small limit stayed unblocked while megabytes of orphans
/// were still held).
#[test]
fn orphans_hold_back_pressure_with_nothing_queued() {
    use crate::snapshot_stream::writer_rdb;
    let _cfg = Config::set(-2, 0);
    let mut db = Db::new();
    let items: Vec<Vec<u8>> = (0..600).map(|i| vec![b'a' + (i % 20) as u8; 200]).collect();
    push_all(&mut db, b"a", &items, End::Tail);
    let path = artifact("orphan-backpressure");
    let (sink, handle) =
        writer_rdb_thread_capped(&path, 1 << 20, 512 << 20, counts(), None).expect("writer");
    let control = ThreadControl::with_clone_max(sink, 4096);
    let view = db.start_thread_snapshot(control.clone());
    let reader = spawn(vec![view], control.clone(), None).unwrap();
    // Attach a view and orphan leaves into its slot.
    push_all(&mut db, b"a", &[vec![b'h'; 300]], End::Head);
    {
        let mut w = db.list_write(b"a").unwrap().unwrap();
        w.replace_at_index(3, &vec![b'r'; 450]).unwrap();
    }
    assert!(qlist::orphan_bytes() > 0, "the storm made no orphan");
    // An empty sink with limit 1 is blocked by the orphan bytes alone.
    let probe_path = artifact("orphan-backpressure-probe");
    let (mut probe_sink, probe_handle) =
        writer_rdb(&probe_path, 1, [(0, 0); 16], None).expect("probe writer");
    assert!(
        probe_sink.backpressured(),
        "orphan bytes must hold back-pressure"
    );
    probe_sink.finish(true);
    probe_handle.wait().expect("probe writer");
    let _ = std::fs::remove_file(probe_path);
    db.abort_thread_snapshot();
    reader.stop();
    let _ = reader.join();
    let _ = handle.wait();
    let _ = std::fs::remove_file(path);
}

/// The writer thread reads the view the reader claimed (Miri: the read path on a third thread).
#[test]
fn miri_two_thread_a_view_larger_than_the_hard_cap_streams_from_the_writer_reader_claims() {
    dump_a_record_above_the_cap(Claimant::Reader);
}

/// As above for a view the executor attached and pushed to the reader.
#[test]
fn miri_two_thread_a_view_larger_than_the_hard_cap_streams_from_the_writer_executor_claims() {
    dump_a_record_above_the_cap(Claimant::Executor);
}

/// A fixture for the abort tests: a list, a real writer and a control, no reader yet.
struct Fixture {
    db: Db,
    control: Arc<ThreadControl>,
    handle: Option<snapshot_stream::StreamHandle>,
    path: PathBuf,
    orphans0: usize,
    buffer0: usize,
    totals0: (usize, usize),
}
fn fixture(name: &str) -> Fixture {
    let orphans0 = qlist::orphan_bytes();
    let buffer0 = category_bytes(Category::SnapshotBuffer);
    let totals0 = qlist::orphan_totals();
    let mut db = Db::new();
    let items: Vec<Vec<u8>> = (0..600).map(|i| vec![b'a' + (i % 20) as u8; 200]).collect();
    push_all(&mut db, b"a", &items, End::Tail);
    assert_eq!(db.encoding(b"a"), Some(Encoding::Quicklist));
    let path = artifact(name);
    let (sink, handle) =
        writer_rdb_thread_capped(&path, 1 << 20, 512 << 20, counts(), None).expect("writer");
    let control = ThreadControl::with_clone_max(sink, 4096);
    Fixture {
        db,
        control,
        handle: Some(handle),
        path,
        orphans0,
        buffer0,
        totals0,
    }
}
impl Fixture {
    /// `abort_and_wait` on a helper thread with a deadline, so a regression fails instead of
    /// hanging (unwinding would run `Db::drop`, which calls the same function).
    fn abort_with_a_deadline(&mut self) {
        let self_ = self;
        let (tx, rx) = std::sync::mpsc::channel();
        let control = self_.control.clone();
        let waiter = std::thread::spawn(move || {
            control.abort_and_wait();
            let _ = tx.send(());
        });
        if rx.recv_timeout(std::time::Duration::from_secs(20)).is_err() {
            std::mem::forget(std::mem::take(&mut self_.db));
            panic!("abort_and_wait did not return with a view queued in or held by the writer");
        }
        waiter.join().unwrap();
        self_.db.abort_thread_snapshot();
    }
    /// An executor write that claims `a`, attaches a view and pushes it, then orphans a leaf.
    fn touch_a(&mut self) {
        push_all(&mut self.db, b"a", &[vec![b'h'; 300]], End::Head);
        let mut w = self.db.list_write(b"a").unwrap().unwrap();
        w.replace_at_index(3, &vec![b'r'; 450]).unwrap();
        drop(w);
        assert_eq!(self.control.views_attached(), 1, "a view was attached");
    }
    fn settled(mut self) {
        assert_eq!(self.control.open_views(), 0, "a view slot is still open");
        drop(std::mem::take(&mut self.db));
        assert_eq!(qlist::orphan_bytes(), self.orphans0);
        assert_eq!(category_bytes(Category::SnapshotBuffer), self.buffer0);
        let (created, freed) = qlist::orphan_totals();
        assert_eq!(created - self.totals0.0, freed - self.totals0.1);
        assert!(created > self.totals0.0, "the test made no orphan");
        let _ = std::fs::remove_file(&self.path);
    }
}

/// FLUSHALL-style abort with a view in the writer's queue (the writer is held, so it never got to
/// it): `abort_and_wait` finishes the sink, which drops the queued view, and returns with the slot
/// closed. Before step 5b the reader freed it; nobody now frees it until the sink is finished.
#[test]
fn miri_two_thread_abort_with_a_view_queued_in_the_writer_closes_it() {
    let _cfg = Config::set(-2, 0);
    let mut f = fixture("abort-queued");
    let handle = f.handle.take().unwrap();
    handle.test_hold_writer(true);
    let view = f.db.start_thread_snapshot(f.control.clone());
    let reader = spawn(vec![view], f.control.clone(), None).unwrap();
    f.touch_a();
    // The reader drains the retire queue into the sink's queue (the writer is held); the
    // estimate is the sink's own count of the views queued.
    let started = std::time::Instant::now();
    while handle.test_view_estimate() == 0 {
        assert!(
            started.elapsed().as_secs() < 120,
            "the view never reached the writer's queue"
        );
        std::thread::yield_now();
    }
    assert_eq!(
        f.control.open_views(),
        1,
        "the view is in the writer's queue"
    );
    f.abort_with_a_deadline();
    assert_eq!(
        f.control.open_views(),
        0,
        "abort_and_wait returned with a view open"
    );
    handle.test_hold_writer(false);
    reader.stop();
    assert!(reader.join().is_err());
    assert!(
        handle.wait().is_err(),
        "an aborted snapshot reports an error"
    );
    f.settled();
}

/// The same abort with the view in the writer's hands, between two nodes: `abort_and_wait` waits
/// for the writer to see the abort and drop it (the slot stays open until then, I2), and returns
/// with nothing open. Not a timing test: the writer is held inside the view by the test hook.
#[test]
fn miri_two_thread_abort_with_a_view_held_by_the_writer_waits_for_it() {
    let _cfg = Config::set(-2, 0);
    let mut f = fixture("abort-held");
    let handle = f.handle.take().unwrap();
    handle.test_hold_in_view(true);
    let view = f.db.start_thread_snapshot(f.control.clone());
    let reader = spawn(vec![view], f.control.clone(), None).unwrap();
    f.touch_a();
    // The view leaves the retire queue and the sink's queue: the writer holds it. `written_bytes`
    // passes the prefix once the first piece is out.
    while !f.control.retired.lock().unwrap().views.is_empty() {
        std::thread::yield_now();
    }
    let started = std::time::Instant::now();
    while handle.test_view_estimate() == 0 || handle.written_bytes() < 64 {
        assert!(
            started.elapsed().as_secs() < 120,
            "the writer never took the view"
        );
        std::thread::yield_now();
    }
    assert_eq!(
        f.control.open_views(),
        1,
        "the slot is open while the writer holds the view"
    );
    f.abort_with_a_deadline();
    assert_eq!(
        f.control.open_views(),
        0,
        "abort_and_wait returned with a view open"
    );
    reader.stop();
    assert!(reader.join().is_err());
    assert!(handle.wait().is_err());
    f.settled();
}

/// The writer-held abort with the reader already gone: `abort_and_wait` must still wait for
/// the writer-held view instead of returning with the slot open (red: the `reader_exited`
/// branch dropped the queued views and broke out while the writer still held one).
#[test]
fn miri_two_thread_abort_with_writer_held_view_after_reader_exit_waits() {
    use std::sync::atomic::Ordering;
    let _cfg = Config::set(-2, 0);
    let mut f = fixture("abort-held-reader-gone");
    let handle = f.handle.take().unwrap();
    handle.test_hold_in_view(true);
    let view = f.db.start_thread_snapshot(f.control.clone());
    let reader = spawn(vec![view], f.control.clone(), None).unwrap();
    f.touch_a();
    while !f.control.retired.lock().unwrap().views.is_empty() {
        std::thread::yield_now();
    }
    let started = std::time::Instant::now();
    while handle.test_view_estimate() == 0 || handle.written_bytes() < 64 {
        assert!(
            started.elapsed().as_secs() < 120,
            "the writer never took the view"
        );
        std::thread::yield_now();
    }
    assert_eq!(
        f.control.open_views(),
        1,
        "the slot is open while the writer holds the view"
    );
    // The reader is gone (its exit was recorded) while the writer still holds the view.
    f.control.scan_done.store(true, Ordering::Release);
    f.control.reader_exited.store(true, Ordering::Release);
    f.abort_with_a_deadline();
    assert_eq!(
        f.control.open_views(),
        0,
        "abort_and_wait returned with a writer-held view open"
    );
    reader.stop();
    assert!(reader.join().is_err());
    assert!(handle.wait().is_err());
    f.settled();
}

/// A normal finish: `finish_sink(true)` runs after the writer has written every queued view, so
/// the view of a list written during the snapshot is in the file (I7 across the writer).
#[test]
fn miri_two_thread_finish_waits_for_the_writer_to_write_the_queued_view() {
    let _cfg = Config::set(-2, 0);
    let mut f = fixture("finish-queued");
    let handle = f.handle.take().unwrap();
    let expected = encode_object_record(BlobFormat::Rdb, b"a", None, &mut |out| {
        f.db.object(b"a").unwrap().rdb_save(out)
    });
    handle.test_hold_writer(true);
    let view = f.db.start_thread_snapshot(f.control.clone());
    let reader = spawn(vec![view], f.control.clone(), None).unwrap();
    f.touch_a();
    while !reader.is_scan_done() {
        std::thread::yield_now();
    }
    f.db.end_thread_snapshot();
    reader.stop(); // the reader's final drain, then finish_sink(true)
    handle.test_hold_writer(false);
    reader.join().unwrap();
    handle.wait().expect("the dump commits");
    let bytes = std::fs::read(&f.path).expect("dump");
    assert!(
        bytes
            .windows(expected.len())
            .any(|w| w == expected.as_slice()),
        "the queued view was written before the trailer"
    );
    f.settled();
}
