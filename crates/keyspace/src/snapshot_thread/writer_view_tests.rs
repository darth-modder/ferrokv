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
use crate::snapshot_stream::{crc64, encode_object_record, writer_rdb, writer_rdb_thread_capped};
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
    dir.join(format!(
        "{name}-{}-{n}-{:016x}.rdb",
        std::process::id(),
        crate::test_seed_unique()
    ))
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

/// How many storm rounds run while the reader is provably parked (see [`GatedSink`]).
const GATED_STORM_ROUNDS: usize = 5;

/// Deterministic storm gate (TEST ONLY): a [`SnapshotSink`] wrapper that holds the snapshot
/// *reader* in `wait_output` through output-sink backpressure while the executor runs storm
/// rounds, then releases it.
///
/// The gate is set before `spawn`, so the reader parks at its first `wait_output` (ahead of
/// every serialisation). The gate alone does not keep `scan_done` false: a test must call
/// [`wait_reader_parked`] after `spawn` and before its first executor write, so the reader is
/// provably inside `wait_output` and every gated round overlaps a live scan, whatever the
/// scheduler does. Only the two pressure
/// probes (`backpressured`/`reader_backpressured`) consult the gate; every other method
/// delegates to the real writer sink, so the dump, the digest and the slot accounting are
/// unchanged. The executor never consults these probes on its write or read path (only the
/// retire limit and the over-cap slot gate it), so the storm itself is never held back.
struct GatedSink {
    inner: Box<dyn SnapshotSink + Send>,
    gate: std::sync::Arc<std::sync::atomic::AtomicBool>,
    /// Reader probes made while the gate was set (see [`GatedSink::new`]).
    probes: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}
impl GatedSink {
    /// Wrap `inner` behind a gate, returning the shared count of reader probes made while
    /// the gate is set. A non-zero count proves the reader is parked in `wait_output`: it
    /// cannot return from there while the gate is set.
    fn new(
        inner: Box<dyn SnapshotSink + Send>,
        gate: std::sync::Arc<std::sync::atomic::AtomicBool>,
    ) -> (Self, std::sync::Arc<std::sync::atomic::AtomicUsize>) {
        let probes = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        (
            Self {
                inner,
                gate,
                probes: probes.clone(),
            },
            probes,
        )
    }
}
impl SnapshotSink for GatedSink {
    fn record(&mut self, record: crate::Record) {
        self.inner.record(record);
    }
    fn record_streamed(
        &mut self,
        record: Box<dyn crate::StreamedRecord>,
    ) -> crate::snapshot_stream::StreamedStatus {
        self.inner.record_streamed(record)
    }
    fn blob_format(&self) -> crate::BlobFormat {
        self.inner.blob_format()
    }
    fn record_encoded(
        &mut self,
        db: u32,
        key: &[u8],
        expire: Option<i64>,
        encoded: Vec<u8>,
        slot: Option<crate::snapshot_stream::OverCapSlot>,
    ) {
        self.inner.record_encoded(db, key, expire, encoded, slot);
    }
    fn hard_cap(&self) -> usize {
        self.inner.hard_cap()
    }
    fn try_acquire_slot(&self) -> crate::snapshot_stream::Acquire {
        self.inner.try_acquire_slot()
    }
    fn record_raw(
        &mut self,
        db: u32,
        key: &[u8],
        value: crate::ValueRef<'_>,
        expire: Option<i64>,
    ) -> crate::snapshot_stream::SinkRecord {
        self.inner.record_raw(db, key, value, expire)
    }
    fn backpressured(&self) -> bool {
        self.gate.load(std::sync::atomic::Ordering::Acquire) || self.inner.backpressured()
    }
    fn hard_blocked(&self) -> bool {
        self.inner.hard_blocked()
    }
    fn wait_not_hard_blocked(&self) -> bool {
        self.inner.wait_not_hard_blocked()
    }
    fn abort_sink(&self) {
        self.inner.abort_sink();
    }
    fn aborted(&self) -> bool {
        self.inner.aborted()
    }
    fn hard_wait_handle(&self) -> Option<crate::snapshot_stream::HardWaitHandle> {
        self.inner.hard_wait_handle()
    }
    fn reader_backpressured(&self) -> bool {
        if self.gate.load(std::sync::atomic::Ordering::Acquire) {
            self.probes
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return true;
        }
        self.inner.reader_backpressured()
    }
    fn failed(&self) -> bool {
        self.inner.failed()
    }
    fn finish(&mut self, success: bool) {
        self.inner.finish(success);
    }
}

/// Wait (bounded) until the reader has probed the gate at least once. A non-zero count
/// proves it is parked in `wait_output`, where the set gate holds it, so the scan cannot
/// finish underneath the executor's first write. Yields (no sleep), like `test_gate_parks`.
fn wait_reader_parked(probes: &std::sync::atomic::AtomicUsize) {
    let started = std::time::Instant::now();
    while probes.load(std::sync::atomic::Ordering::Acquire) == 0 {
        assert!(
            started.elapsed()
                < std::time::Duration::from_secs(if cfg!(miri) {
                    crate::MIRI_WAIT_SECS
                } else {
                    10
                }),
            "the reader never parked on the snapshot gate"
        );
        std::thread::yield_now();
    }
}

/// The list size in bytes the tests dump, and the hard cap that is far below it.
const fn sizes() -> (usize, usize, usize) {
    if cfg!(miri) {
        (300, 100, 4 << 10)
    } else {
        (200_000, 100, 4 << 20)
    }
}

/// Deterministic incompressible element: the RDB file path compresses packed
/// blobs when `rdbcompression` is on (like C), so a repetitive fixture would
/// shrink below the hard cap and the over-cap size assertions would be
/// vacuous. xorshift64* by index is incompressible yet reproducible.
fn incompressible_element(i: usize, elem: usize) -> Vec<u8> {
    let mut x = 0x9E37_79B9_7F4A_7C15u64 ^ (i as u64).wrapping_mul(0xBF58_476D_1CE4_E5C9);
    (0..elem)
        .map(|_| {
            x ^= x >> 12;
            x ^= x << 25;
            x ^= x >> 27;
            x.wrapping_mul(0x2545_F491_4F6C_DD1D).to_be_bytes()[0]
        })
        .collect()
}

/// A dump of one list whose RDB record is larger than the hard cap, while the executor rewrites
/// the list: the record in the file equals the pre-image record built the old way, the checksum
/// covers it, nothing near the record's size was ever buffered, and every slot and orphan is gone.
fn dump_a_record_above_the_cap(claimant: Claimant) {
    let _cfg = Config::set(-2, 0);
    // `handle.wait` drains a failed writer (`drain_remaining`), which hands queued
    // views/buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = crate::lazyfree::BioGuard::new();
    let (count, elem, hard_cap) = sizes();
    let orphans0 = qlist::orphan_bytes();
    let buffer0 = category_bytes(Category::SnapshotBuffer);
    let totals0 = qlist::orphan_totals();
    let mut db = Db::new();
    let items: Vec<Vec<u8>> = (0..count)
        .map(|i| incompressible_element(i, elem))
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
    // `handle.wait` drains a failed writer (`drain_remaining`), which hands queued
    // views/buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = crate::lazyfree::BioGuard::new();
    let mut db = Db::new();
    let items: Vec<Vec<u8>> = (0..600).map(|i| vec![b'a' + (i % 20) as u8; 200]).collect();
    push_all(&mut db, b"a", &items, End::Tail);
    let path = artifact("orphan-backpressure");
    let (sink, handle) =
        writer_rdb_thread_capped(&path, 1 << 20, 512 << 20, counts(), None).expect("writer");
    // Hold the writer: the slot must stay open (and its orphans held) until the probe
    // below has run. Otherwise a fast reader and writer could stream the view and free
    // the orphans before the assertions, and the test would flake.
    handle.test_hold_writer(true);
    // Gated: the reader parks before visiting anything, so the executor's attach below
    // wins deterministically and the orphaned leaves land in its slot (before: a fast
    // reader could visit `a` first and the orphan assert below flaked).
    let gate = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
    let (gated, probes) = GatedSink::new(sink, gate.clone());
    let control = ThreadControl::with_clone_max(Box::new(gated), 4096);
    let view = db.start_thread_snapshot(control.clone());
    let reader = spawn(vec![view], control.clone(), None).unwrap();
    // Prove the reader is parked on the gate before the executor write: otherwise it can
    // skip `a` between `finish_unlocked` and `push_view` and finish the scan, making the
    // `!is_scan_done()` assert below unsound (Opus F1).
    wait_reader_parked(&probes);
    // Attach a view and orphan leaves into its slot.
    push_all(&mut db, b"a", &[vec![b'h'; 300]], End::Head);
    {
        let mut w = db.list_write(b"a").unwrap().unwrap();
        w.replace_at_index(3, &vec![b'r'; 450]).unwrap();
    }
    assert!(qlist::orphan_bytes() > 0, "the storm made no orphan");
    assert!(
        !reader.is_scan_done(),
        "the gated attach must run while the scan is still in progress"
    );
    gate.store(false, std::sync::atomic::Ordering::Release);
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
    handle.test_hold_writer(false);
    let _ = handle.wait();
    let _ = std::fs::remove_file(path);
}

/// N2: an executor-attached view with orphans above the limit must not pin the reader.
/// `backpressured()` (executor) includes the orphans, but `reader_backpressured()` excludes
/// them: the reader is the only thread that can hand queued views to the writer, and the
/// writer frees the orphans, so orphan-driven pressure must not pin it. The split is
/// asserted on a fresh empty probe sink (no other pressure, so only orphans can block),
/// and the reader still reaches `scan_done` with the orphans above the limit. The control
/// sink uses a large limit and the writer is held, so the reader can never block on real
/// pressure and the orphans cannot drain: every assertion is deterministic under any
/// interleave. (Red: if the reader waited on the orphan-including pressure, the probe's
/// `reader_backpressured()` would be true and the assert would fail fast with the reader
/// already spawned, so teardown still completes.)
#[test]
fn miri_two_thread_reader_reaches_scan_done_with_orphans_above_the_limit() {
    let _cfg = Config::set(-2, 0);
    // `handle.wait` drains a failed writer (`drain_remaining`), which hands queued
    // views/buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = crate::lazyfree::BioGuard::new();
    let orphans0 = qlist::orphan_bytes();
    let buffer0 = category_bytes(Category::SnapshotBuffer);
    let totals0 = qlist::orphan_totals();
    let mut db = Db::new();
    let (count, elem) = if cfg!(miri) { (300, 100) } else { (600, 200) };
    let items: Vec<Vec<u8>> = (0..count)
        .map(|i| vec![b'a' + (i % 20) as u8; elem])
        .collect();
    push_all(&mut db, b"a", &items, End::Tail);
    // Large control limit: the reader can never block on real pressure here (at most one
    // list inline plus one view estimate), so `scan_done` depends only on the orphan split.
    let path = artifact("orphan-reader-progress");
    let (sink, handle) =
        writer_rdb_thread_capped(&path, 1 << 20, 512 << 20, counts(), None).expect("writer");
    // Hold the writer so the slot and its orphans stay until the assertions have run.
    handle.test_hold_writer(true);
    // Releases the writer hold and waits bounded for it to finish when unwinding, so every
    // spawned thread is joined including on the failure path (Miri: no leaked thread).
    // Declared before the reader so it drops after it (reader joins first, sets `done`,
    // then the writer can finish).
    struct ReleaseHoldOnDrop<'a> {
        handle: &'a snapshot_stream::StreamHandle,
    }
    impl Drop for ReleaseHoldOnDrop<'_> {
        fn drop(&mut self) {
            self.handle.test_hold_writer(false);
            self.handle.test_hold_in_view(false);
            let start = std::time::Instant::now();
            while !self.handle.is_finished()
                && start.elapsed() < std::time::Duration::from_secs(120)
            {
                std::thread::yield_now();
            }
        }
    }
    let _writer_guard = ReleaseHoldOnDrop { handle: &handle };
    let control = ThreadControl::with_clone_max(sink, 4096);
    let view = db.start_thread_snapshot(control.clone());
    // Attach the view and orphan leaves into its slot before spawning the reader: with no
    // reader running, the executor's claim wins deterministically (no scan race), so
    // `views_attached() == 1` holds under any Miri interleaving. (Before: spawn-then-touch
    // let the reader visit first, so the assert saw 0 under some seeds.)
    push_all(&mut db, b"a", &[vec![b'h'; 300]], End::Head);
    {
        let mut w = db.list_write(b"a").unwrap().unwrap();
        w.replace_at_index(3, &vec![b'r'; 450]).unwrap();
    }
    // Wait on explicit state (not timing): the executor's attach is synchronous, but the
    // retire queue hand-off is not — poll until the view is counted, bounded so a regression
    // fails instead of hanging.
    assert_eq!(control.views_attached(), 1, "a view was attached");
    assert!(qlist::orphan_bytes() > 0, "the storm made no orphan");
    // Spawn only after the attach: teardown always has a reader to stop, and `ThreadHandle`
    // joins it on drop, so no thread outlives the test even on panic.
    let reader = spawn(vec![view], control.clone(), None).unwrap();
    // Split on a fresh empty probe sink with limit 1: any orphan at all exceeds it, while
    // the probe has no other pressure, so only the orphan split can decide. Finish and join
    // the probe before asserting, so its writer thread never outlives the test on panic.
    let probe_path = artifact("orphan-reader-progress-probe");
    let (mut probe_sink, probe_handle) =
        writer_rdb(&probe_path, 1, [(0, 0); 16], None).expect("probe writer");
    probe_sink.finish(true);
    probe_handle.wait().expect("probe writer");
    assert!(
        probe_sink.backpressured(),
        "the executor sees the orphans in back-pressure"
    );
    assert!(
        !probe_sink.reader_backpressured(),
        "the reader excludes the orphans from its back-pressure"
    );
    let _ = std::fs::remove_file(probe_path);
    // The writer is still held, so the orphans cannot drain; the reader still reaches
    // `scan_done` with them above the limit. Waits on explicit reader state.
    let started = std::time::Instant::now();
    while !reader.is_scan_done() {
        assert!(
            started.elapsed() < std::time::Duration::from_secs(120),
            "the reader is pinned by orphans above the limit"
        );
        std::thread::yield_now();
    }
    assert!(
        qlist::orphan_bytes() > 0,
        "the orphans drained before scan_done"
    );
    db.end_thread_snapshot();
    reader.stop();
    reader.join().unwrap();
    drop(_writer_guard);
    handle.test_hold_writer(false);
    handle.wait().expect("the dump commits");
    assert_eq!(control.open_views(), 0, "a view slot is still open");
    drop(db);
    assert_eq!(qlist::orphan_bytes(), orphans0);
    assert_eq!(category_bytes(Category::SnapshotBuffer), buffer0);
    let (created, freed) = qlist::orphan_totals();
    assert_eq!(created - totals0.0, freed - totals0.1);
    assert!(created > totals0.0, "the test made no orphan");
    let _ = std::fs::remove_file(&path);
}

/// The hard over-cap gate never holds the sink mutex while blocked, and `abort_and_wait`
/// returns promptly while a big record is in flight (M2/L2). The reader blocks in the
/// pre-encode gate (outside the sink lock, before building its own big buffer); the abort
/// wakes it via `Shared::aborted` without needing that lock.
#[test]
fn miri_two_thread_hard_blocked_reader_holds_no_sink_mutex_and_aborts_promptly() {
    let _cfg = Config::set(-2, 0);
    // `handle.wait` drains a failed writer (`drain_remaining`), which hands queued
    // views/buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = crate::lazyfree::BioGuard::new();
    let buffer0 = category_bytes(Category::SnapshotBuffer);
    let mut db = Db::new();
    // Large string (not a quicklist, so the large-encode path) far above the tiny hard cap.
    let big_value = vec![b'v'; 8192];
    db.set(b"big", &big_value, None);
    let path = artifact("hard-blocked-abort");
    let (sink, handle) =
        writer_rdb_thread_capped(&path, 1 << 20, 32, counts(), None).expect("writer");
    handle.test_hold_writer(true);
    struct ReleaseHoldOnDrop<'a> {
        handle: &'a snapshot_stream::StreamHandle,
    }
    impl Drop for ReleaseHoldOnDrop<'_> {
        fn drop(&mut self) {
            self.handle.test_hold_writer(false);
            self.handle.test_hold_in_view(false);
            let start = std::time::Instant::now();
            while !self.handle.is_finished()
                && start.elapsed() < std::time::Duration::from_secs(120)
            {
                std::thread::yield_now();
            }
        }
    }
    let _writer_guard = ReleaseHoldOnDrop { handle: &handle };
    let control = ThreadControl::with_clone_max(sink, 1024);
    // Admit the first over-cap record directly (one producer, slot free): it stays queued
    // behind the held writer.
    {
        let mut sink_guard = control.sink.lock().unwrap_or_else(|e| e.into_inner());
        let slot = match sink_guard.try_acquire_slot() {
            crate::snapshot_stream::Acquire::Got(s) => Some(s),
            _ => panic!("slot must be free"),
        };
        sink_guard.record_encoded(0, b"first", None, vec![7u8; 64], slot);
        assert!(
            !sink_guard.failed(),
            "the first over-cap record is admitted"
        );
        assert!(sink_guard.hard_blocked(), "over_cap != 0 must hard-block");
    }
    assert!(handle.hard_blocked(), "the handle sees the held slot");
    let view = db.start_thread_snapshot(control.clone());
    let reader = spawn(vec![view], control.clone(), None).unwrap();
    // Wait until the reader parks at the over-cap gate for the 8 KiB string (it must
    // wait there, without its own big buffer and without the sink mutex, until the
    // slot frees). A fixed sleep cannot establish this: it samples a moment that may
    // still catch the reader's brief pre-gate sink-lock section (`wait_output`), which
    // fails `try_lock` with no bug (fix9: seeds 47, 54). A parked reader never takes
    // the sink mutex again until the abort below, so the `try_lock` then succeeds.
    let started = std::time::Instant::now();
    while handle.test_gate_parks() == 0 {
        assert!(
            started.elapsed() < std::time::Duration::from_secs(120),
            "the reader never parked at the over-cap gate"
        );
        std::thread::yield_now();
    }
    assert!(
        !reader.is_scan_done(),
        "the reader must still be blocked on the held slot"
    );
    // The reader holds no sink mutex while blocked: a try_lock succeeds.
    assert!(
        control.sink.try_lock().is_ok(),
        "the blocked reader must not hold the sink mutex"
    );
    // `abort_and_wait` returns promptly even with the big record still in flight (L2): the
    // control abort wakes the gate waiter via `Shared::aborted`, without the sink mutex.
    let (tx, rx) = std::sync::mpsc::channel();
    let abort_control = control.clone();
    let aborter = std::thread::spawn(move || {
        abort_control.abort_and_wait();
        let _ = tx.send(());
    });
    assert!(
        rx.recv_timeout(std::time::Duration::from_secs(20)).is_ok(),
        "abort_and_wait did not return promptly with a big record in flight"
    );
    aborter.join().unwrap();
    db.abort_thread_snapshot();
    reader.stop();
    assert!(
        reader.join().is_err(),
        "an aborted snapshot reports an error"
    );
    // The abort discarded the queued over-cap chunk, so its token is released even
    // though the writer is still held.
    assert!(
        !handle.hard_blocked(),
        "the abort must release the over-cap slot"
    );
    drop(_writer_guard);
    handle.test_hold_writer(false);
    assert!(
        handle.wait().is_err(),
        "an aborted snapshot reports an error"
    );
    drop(db);
    assert_eq!(category_bytes(Category::SnapshotBuffer), buffer0);
    let _ = std::fs::remove_file(path);
}

/// The writer thread reads the view the reader claimed (Miri: the read path on a third thread).
#[test]
fn miri_two_thread_a_view_larger_than_the_hard_cap_streams_from_the_writer_reader_claims() {
    // `handle.wait` drains a failed writer (`drain_remaining`), which hands queued
    // views/buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = crate::lazyfree::BioGuard::new();
    dump_a_record_above_the_cap(Claimant::Reader);
}

/// As above for a view the executor attached and pushed to the reader.
#[test]
fn miri_two_thread_a_view_larger_than_the_hard_cap_streams_from_the_writer_executor_claims() {
    // `handle.wait` drains a failed writer (`drain_remaining`), which hands queued
    // views/buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = crate::lazyfree::BioGuard::new();
    dump_a_record_above_the_cap(Claimant::Executor);
}

/// A fixture for the abort tests: a list, a real writer and a control, no reader yet.
/// The sink is wrapped in a [`GatedSink`] whose gate starts set: a reader spawned from
/// this fixture parks at its first `wait_output` before visiting anything, so the
/// executor's `touch_a` claim wins deterministically (before: the reader could visit
/// `a` first and the attach assert or the writer-queue wait flaked or hung). Each test
/// releases `gate` once the executor-side attach is asserted.
struct Fixture {
    db: Db,
    control: Arc<ThreadControl>,
    gate: std::sync::Arc<std::sync::atomic::AtomicBool>,
    probes: std::sync::Arc<std::sync::atomic::AtomicUsize>,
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
    // Gated (see `Fixture`): the gate is set before any `spawn`, so the reader parks
    // ahead of every serialisation and the executor's attach wins by construction.
    let gate = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
    let (gated, probes) = GatedSink::new(sink, gate.clone());
    let control = ThreadControl::with_clone_max(Box::new(gated), 4096);
    Fixture {
        db,
        control,
        gate,
        probes,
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
    /// Deterministic: first wait for the reader's gated probe, so it is provably parked
    /// before the write and cannot skip `a` between `finish_unlocked` and `push_view` (Opus
    /// F1); then the claim cannot lose and the scan cannot finish early.
    fn touch_a(&mut self) {
        wait_reader_parked(&self.probes);
        push_all(&mut self.db, b"a", &[vec![b'h'; 300]], End::Head);
        let mut w = self.db.list_write(b"a").unwrap().unwrap();
        w.replace_at_index(3, &vec![b'r'; 450]).unwrap();
        drop(w);
        assert_eq!(self.control.views_attached(), 1, "a view was attached");
    }
    /// Release the fixture gate after the executor-side attach is asserted: the reader
    /// must still be parked (the attach provably overlapped a live scan), then it runs.
    fn release_gate(&self, reader: &ThreadHandle) {
        assert!(
            !reader.is_scan_done(),
            "the gated attach must run while the scan is still in progress"
        );
        self.gate.store(false, std::sync::atomic::Ordering::Release);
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
    // `handle.wait` drains a failed writer (`drain_remaining`), which hands queued
    // views/buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = crate::lazyfree::BioGuard::new();
    let mut f = fixture("abort-queued");
    let handle = f.handle.take().unwrap();
    handle.test_hold_writer(true);
    let view = f.db.start_thread_snapshot(f.control.clone());
    let reader = spawn(vec![view], f.control.clone(), None).unwrap();
    f.touch_a();
    f.release_gate(&reader);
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
    // `handle.wait` drains a failed writer (`drain_remaining`), which hands queued
    // views/buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = crate::lazyfree::BioGuard::new();
    let mut f = fixture("abort-held");
    let handle = f.handle.take().unwrap();
    handle.test_hold_in_view(true);
    let view = f.db.start_thread_snapshot(f.control.clone());
    let reader = spawn(vec![view], f.control.clone(), None).unwrap();
    f.touch_a();
    f.release_gate(&reader);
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
    // `handle.wait` drains a failed writer (`drain_remaining`), which hands queued
    // views/buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = crate::lazyfree::BioGuard::new();
    let mut f = fixture("abort-held-reader-gone");
    let handle = f.handle.take().unwrap();
    handle.test_hold_in_view(true);
    let view = f.db.start_thread_snapshot(f.control.clone());
    let reader = spawn(vec![view], f.control.clone(), None).unwrap();
    f.touch_a();
    f.release_gate(&reader);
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
    // `handle.wait` drains a failed writer (`drain_remaining`), which hands queued
    // views/buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = crate::lazyfree::BioGuard::new();
    let mut f = fixture("finish-queued");
    let handle = f.handle.take().unwrap();
    let expected = encode_object_record(BlobFormat::Rdb, b"a", None, &mut |out| {
        f.db.object(b"a").unwrap().rdb_save(out)
    });
    handle.test_hold_writer(true);
    let view = f.db.start_thread_snapshot(f.control.clone());
    let reader = spawn(vec![view], f.control.clone(), None).unwrap();
    f.touch_a();
    f.release_gate(&reader);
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

/// A writer-streamed RDB dump with LZF-compressed and PLAIN list nodes across two databases
/// with expires: `valkey-check-rdb` accepts it and a throwaway Valkey 9.1.2 loads it to the
/// same DEBUG DIGEST as a Valkey holding the same data.
#[cfg(all(not(miri), target_os = "linux"))]
#[test]
fn writer_streamed_lzf_plain_multidb_digest_matches_valkey() {
    use crate::KvStore;
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::process::{Child, Command};
    use std::time::{Duration, Instant};
    const EXPIRE_MS: i64 = 4_102_444_800_000;
    let _cfg = Config::set(-2, 1);
    // `handle.wait` drains a failed writer (`drain_remaining`), which hands queued
    // views/buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = crate::lazyfree::BioGuard::new();
    let orphans0 = qlist::orphan_bytes();
    let buffer0 = category_bytes(Category::SnapshotBuffer);
    let totals0 = qlist::orphan_totals();
    // Deterministic elements: repetitive (LZF-compressible packed nodes) and large
    // deterministic blobs (PLAIN nodes, one element per node).
    let lzf_items: Vec<Vec<u8>> = (0..1500).map(|i| vec![b'a' + (i % 4) as u8; 200]).collect();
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
    // FerroKV: the same data in two databases with identical absolute expires.
    let mut store = KvStore::new();
    push_all(store.db(0).unwrap(), b"lzf", &lzf_items, End::Tail);
    assert!(store.db(0).unwrap().set_expire(b"lzf", Some(EXPIRE_MS)));
    push_all(store.db(1).unwrap(), b"plain", &plain_items, End::Tail);
    assert!(store.db(1).unwrap().set_expire(b"plain", Some(EXPIRE_MS)));
    assert_eq!(
        store.db(0).unwrap().encoding(b"lzf"),
        Some(Encoding::Quicklist)
    );
    assert_eq!(
        store.db(1).unwrap().encoding(b"plain"),
        Some(Encoding::Quicklist)
    );
    let mut counts = [(0, 0); 16];
    counts[0] = (1, 1);
    counts[1] = (1, 1);
    let dump_path = artifact("crossload-digest");
    let (sink, handle) =
        writer_rdb_thread_capped(&dump_path, 64 << 10, 512 << 20, counts, None).expect("writer");
    let control = ThreadControl::with_clone_max(sink, 4096);
    let views = vec![
        store.db(0).unwrap().start_thread_snapshot(control.clone()),
        store.db(1).unwrap().start_thread_snapshot(control.clone()),
    ];
    let reader = spawn(views, control.clone(), None).unwrap();
    while !reader.is_scan_done() {
        std::thread::yield_now();
    }
    assert!(!control.is_aborted(), "unexpected abort");
    store.db(0).unwrap().end_thread_snapshot();
    store.db(1).unwrap().end_thread_snapshot();
    reader.stop();
    reader.join().unwrap();
    let peak_memory = handle.peak_memory_bytes();
    handle.wait().expect("the dump commits");
    assert!(
        peak_memory < 1 << 20,
        "peak buffered memory {peak_memory} B: the record was buffered, not streamed"
    );
    assert_eq!(control.open_views(), 0);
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
            // A child that already exited (its port taken, a bad exec) will never answer:
            // report it at once so the retry loop picks a new port without waiting out the
            // deadline.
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
    /// A parallel process can take the port between `free_port` and the server's bind; the
    /// child then exits at once (see `try_start_valkey`) and the next try picks a new port.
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
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../../artifacts/p1-1d5b/test-files");
    // Unique per call and per Miri seed: the many-seeds mode runs each seed as a separate
    // interpreter in one host process, so statics restart at 0 in every seed and only the
    // clock tells them apart (`Instant::now().elapsed()` is ~0 for every seed).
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
    let v1dir = workdir.join(format!("crossload-v1-{tag}"));
    let v2dir = workdir.join(format!("crossload-v2-{tag}"));
    let server_bin = vsrc.clone();
    // V1 holds the same logical data (reference pre-image digest).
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
            let mut args: Vec<&[u8]> = vec![b"RPUSH", b"lzf"];
            args.extend(chunk.iter().map(Vec::as_slice));
            Resp::cmd(&mut s, &args);
        }
        Resp::cmd(
            &mut s,
            &[b"PEXPIREAT", b"lzf", EXPIRE_MS.to_string().as_bytes()],
        );
        Resp::cmd(&mut s, &[b"SELECT", b"1"]);
        for chunk in plain_items.chunks(4) {
            let mut args: Vec<&[u8]> = vec![b"RPUSH", b"plain"];
            args.extend(chunk.iter().map(Vec::as_slice));
            Resp::cmd(&mut s, &args);
        }
        Resp::cmd(
            &mut s,
            &[b"PEXPIREAT", b"plain", EXPIRE_MS.to_string().as_bytes()],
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
        "Valkey loaded from the streamed dump must match the pre-image digest"
    );
    drop(store);
    assert_eq!(qlist::orphan_bytes(), orphans0);
    assert_eq!(category_bytes(Category::SnapshotBuffer), buffer0);
    let (created, freed) = qlist::orphan_totals();
    assert_eq!(created - totals0.0, freed - totals0.1);
    let _ = std::fs::remove_file(&dump_path);
    let _ = std::fs::remove_dir_all(&v1dir);
    let _ = std::fs::remove_dir_all(&v2dir);
}

/// CRITICAL regression: a large-but-not-over-cap value (above `clone_max`, below the hard
/// cap) must not reserve the over-cap slot. Old code reserved for every value above
/// `clone_max` and never released on the `len <= hard_cap` branch, hanging BGSAVE. Uses a
/// 1 MiB string plus several small keys (tiny sizes under Miri) through the production
/// `record_entry` path; the snapshot completes and the slot is free afterwards.
// port of valkey-9.1.2 rdb.c:rdbSaveKeyValuePair (large string record)
#[test]
fn miri_two_thread_large_value_below_cap_completes_and_frees_the_slot() {
    let _cfg = Config::set(-2, 0);
    // `handle.wait` drains a failed writer (`drain_remaining`), which hands queued
    // views/buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = crate::lazyfree::BioGuard::new();
    let buffer0 = category_bytes(Category::SnapshotBuffer);
    let (big_len, small_count, hard_cap, clone_max) = if cfg!(miri) {
        (1024usize, 3usize, 4096usize, 256usize)
    } else {
        (1 << 20, 5usize, 512 << 20, 64 << 10)
    };
    let mut db = Db::new();
    db.set(b"big", &vec![b'v'; big_len], None);
    for i in 0..small_count {
        let k = format!("k{i}");
        db.set(k.as_bytes(), b"x", None);
    }
    let path = artifact("large-below-cap");
    let mut counts = [(0, 0); 16];
    counts[0] = (1 + small_count, 0);
    let (sink, handle) =
        writer_rdb_thread_capped(&path, 1 << 20, hard_cap, counts, None).expect("writer");
    let control = ThreadControl::with_clone_max(sink, clone_max);
    let view = db.start_thread_snapshot(control.clone());
    let reader = spawn(vec![view], control.clone(), None).unwrap();
    // Bounded wait: the old leak hung here forever.
    let start = std::time::Instant::now();
    while !reader.is_scan_done() {
        assert!(
            start.elapsed()
                < std::time::Duration::from_secs(if cfg!(miri) {
                    crate::MIRI_WAIT_SECS
                } else {
                    60
                }),
            "BGSAVE with a large-but-fitting value hung (CRITICAL leak)"
        );
        std::thread::yield_now();
    }
    db.end_thread_snapshot();
    reader.stop();
    reader.join().expect("snapshot completes");
    assert!(
        !handle.hard_blocked(),
        "the over-cap slot must be free after a fitting record"
    );
    assert_eq!(
        handle.over_cap_bytes_peak(),
        0,
        "no over-cap bytes were ever admitted"
    );
    assert_eq!(handle.recorded_keys(), 1 + small_count, "all keys recorded");
    handle.wait().expect("dump commits");
    drop(db);
    assert_eq!(category_bytes(Category::SnapshotBuffer), buffer0);
    let _ = std::fs::remove_file(path);
}

/// Writer failure while the reader waits for the over-cap slot: the reader stops promptly
/// (no busy-spin) and the snapshot reports failure. The old reserve loop treated `false`
/// as a CAS loss and retried forever; `Acquire::Failed` now aborts immediately.
#[test]
fn miri_two_thread_writer_failure_during_pending_acquire_fails_promptly() {
    let _cfg = Config::set(-2, 0);
    // `handle.wait` drains a failed writer (`drain_remaining`), which hands queued
    // views/buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = crate::lazyfree::BioGuard::new();
    let buffer0 = category_bytes(Category::SnapshotBuffer);
    let mut db = Db::new();
    let big_value = vec![b'v'; if cfg!(miri) { 512 } else { 8192 }];
    db.set(b"big", &big_value, None);
    let path = artifact("pending-acquire-fails");
    let (sink, handle) =
        writer_rdb_thread_capped(&path, 1 << 20, 32, counts(), None).expect("writer");
    handle.test_hold_writer(true);
    let control = ThreadControl::with_clone_max(sink, 1024);
    // Hold the slot with a first over-cap record.
    {
        let mut sink_guard = control.sink.lock().unwrap_or_else(|e| e.into_inner());
        let slot = match sink_guard.try_acquire_slot() {
            crate::snapshot_stream::Acquire::Got(s) => Some(s),
            _ => panic!("slot must be free"),
        };
        sink_guard.record_encoded(0, b"first", None, vec![7u8; 64], slot);
        assert!(sink_guard.hard_blocked());
    }
    let view = db.start_thread_snapshot(control.clone());
    let reader = spawn(vec![view], control.clone(), None).unwrap();
    // Wait until the reader parks at its pending acquire (blocked on the held slot),
    // so the writer failure below really hits a waiter (fix9: a fixed sleep cannot
    // establish this).
    let started = std::time::Instant::now();
    while handle.test_gate_parks() == 0 {
        assert!(
            started.elapsed() < std::time::Duration::from_secs(120),
            "the reader never parked at its pending acquire"
        );
        std::thread::yield_now();
    }
    // Fail the writer while the reader waits: it must stop, not spin.
    handle.test_fail_writer();
    reader.stop();
    // Bounded join: run it in a thread plus `recv_timeout`, so a revert that spins
    // instead of failing fails the test instead of hanging `join` forever.
    let (tx, rx) = std::sync::mpsc::channel();
    let joiner = std::thread::spawn(move || {
        let _ = tx.send(reader.join().is_err());
    });
    assert!(
        rx.recv_timeout(std::time::Duration::from_secs(20))
            .expect("the reader must stop promptly on writer failure"),
        "snapshot must report failure"
    );
    joiner.join().expect("joiner thread joins");
    assert!(handle.failed(), "writer failure is visible");
    db.abort_thread_snapshot();
    drop(db);
    assert_eq!(category_bytes(Category::SnapshotBuffer), buffer0);
    let _ = std::fs::remove_file(path);
}

/// HIGH: the small-object path of `record_entry` never holds the sink mutex while
/// waiting for the over-cap slot. The main thread holds the sink mutex while a reader
/// and a helper thread run small-object `record_entry`s (the helper takes whatever the
/// reader has not claimed); both block in `sink.lock()` with the slot free. The main
/// thread then acquires the token and drops the lock: their `record_raw`s see the held
/// slot and must wait without the sink mutex (`try_lock` succeeds while they wait)
/// until the token is released, then all complete. The old `record_raw` parked in
/// `wait_not_hard_blocked` while the caller held the sink mutex, so `try_lock` failed
/// and a token holder needing that mutex to enqueue deadlocked BGSAVE.
#[test]
fn miri_two_thread_small_object_record_entry_holds_no_sink_mutex_while_waiting() {
    let _cfg = Config::set(-2, 0);
    // `handle.wait` drains a failed writer (`drain_remaining`), which hands queued
    // views/buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = crate::lazyfree::BioGuard::new();
    let buffer0 = category_bytes(Category::SnapshotBuffer);
    let mut db = Db::new();
    // Small lists: far below `clone_max`, so `record_entry` takes the small path and
    // calls `record_raw` with the sink mutex held.
    for i in 0..3 {
        push_all(
            &mut db,
            format!("s{i}").as_bytes(),
            &[b"x".to_vec()],
            End::Tail,
        );
    }
    // Collect the entry pointers up front (no reader will run, so nothing can claim
    // them before the helper thread does).
    let mut entries = Vec::new();
    let mut cursor = 0;
    loop {
        cursor = db.scan(cursor, |e| entries.push(e));
        if cursor == 0 {
            break;
        }
    }
    assert_eq!(entries.len(), 3, "three small objects to record");
    // Entries cross into the helper thread like production `Retired` values do.
    // SAFETY: the main thread touches neither the table nor the entries until the
    // helper joins, the claim protocol forbids concurrent mutation of a claimed
    // entry, and the table outlives the thread, so the transfer is sound.
    struct SendEntry(crate::entry::EntryPtr);
    unsafe impl Send for SendEntry {}
    let entries: Vec<SendEntry> = entries.into_iter().map(SendEntry).collect();
    let path = artifact("small-object-no-sink-mutex");
    let (sink, handle) =
        writer_rdb_thread_capped(&path, 1 << 20, 1024, counts(), None).expect("writer");
    let control = ThreadControl::with_clone_max(sink, 1024);
    let view = db.start_thread_snapshot(control.clone());
    let (view_db, view_epoch) = (view.db, view.epoch);
    // Take the sink mutex first, then spawn the reader and the helper: both must block
    // in `sink.lock()` (past the free-slot gate) while the main thread holds the
    // mutex, so no record can complete before the token is held.
    let guard = control.sink.lock().unwrap_or_else(|e| e.into_inner());
    let reader = spawn(vec![view], control.clone(), None).unwrap();
    // The helper plays a second executor: it reaches the small path for whatever the
    // reader has not claimed yet (the reader records the rest); neither can complete
    // while the mutex is held.
    let helper_control = control.clone();
    let helper = std::thread::spawn(move || {
        for SendEntry(entry) in entries {
            let recorded = helper_control.record_entry(entry, view_db, view_epoch, Role::Executor);
            assert!(
                recorded != Recorded::Failed,
                "the helper must record, not fail"
            );
        }
    });
    std::thread::sleep(std::time::Duration::from_millis(if cfg!(miri) {
        50
    } else {
        200
    }));
    let slot = match guard.try_acquire_slot() {
        crate::snapshot_stream::Acquire::Got(s) => Some(s),
        _ => panic!("slot must be free: only the main thread can hold it"),
    };
    assert!(handle.hard_blocked(), "the held token hard-blocks");
    drop(guard);
    // Settle: the reader and the helper take the freed mutex and reach their waits
    // (new code drops the lock and waits outside it; old code parks holding it).
    std::thread::sleep(std::time::Duration::from_millis(if cfg!(miri) {
        50
    } else {
        100
    }));
    // Neither waiter may hold the sink mutex. Count successes rather than asserting
    // every sample: a retry takes the lock for nanoseconds, and a single sample could
    // catch it. On the old code the helper parks inside `record_raw` holding the
    // mutex for the whole wait, so the count stays zero.
    let mut unlocked = 0;
    for _ in 0..50 {
        if control.sink.try_lock().is_ok() {
            unlocked += 1;
        }
        std::thread::yield_now();
    }
    assert!(
        unlocked > 0,
        "a blocked waiter must not hold the sink mutex"
    );
    drop(slot);
    helper.join().expect("the helper records after the release");
    // Bounded wait for the reader to finish after the release.
    let start = std::time::Instant::now();
    while !reader.is_scan_done() {
        assert!(
            start.elapsed()
                < std::time::Duration::from_secs(if cfg!(miri) {
                    crate::MIRI_WAIT_SECS
                } else {
                    60
                }),
            "the reader did not finish after the token was released"
        );
        std::thread::yield_now();
    }
    db.end_thread_snapshot();
    reader.stop();
    reader.join().expect("snapshot completes");
    assert!(
        !handle.hard_blocked(),
        "the slot is free after the small records"
    );
    assert_eq!(handle.recorded_keys(), 3, "all small objects are recorded");
    handle.wait().expect("dump commits");
    drop(db);
    assert_eq!(category_bytes(Category::SnapshotBuffer), buffer0);
    let _ = std::fs::remove_file(path);
}

/// `emit_view` takes the KSS fast path only for `BlobFormat::Kss`: a `Plain` test sink
/// keeps the default `record_streamed` encoding. (The old `!= Rdb` check sent `Plain`
/// down the KSS branch and produced KSS bytes.)
#[test]
fn plain_sink_emit_view_uses_record_streamed_not_kss_encode() {
    let _cfg = Config::set(-2, 0);
    // `handle.wait` drains a failed writer (`drain_remaining`), which hands queued
    // views/buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = crate::lazyfree::BioGuard::new();
    struct SharedRecords(std::sync::Arc<std::sync::Mutex<Vec<crate::Record>>>);
    impl SnapshotSink for SharedRecords {
        fn record(&mut self, record: crate::Record) {
            self.0.lock().unwrap().push(record);
        }
    }
    let records = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let control = ThreadControl::with_clone_max(Box::new(SharedRecords(records.clone())), 4096);
    let mut db = Db::new();
    // A real quicklist (a listpack has no view spine): force the conversion, then grow it.
    let mut w = db.list_create(b"big");
    w.try_convert_growing(9000, 3);
    for i in 0..3 {
        w.push(End::Tail, &[b'a' + i as u8; 100]).expect("push");
    }
    drop(w);
    assert_eq!(
        db.encoding(b"big"),
        Some(Encoding::Quicklist),
        "the view needs a quicklist spine"
    );
    let mut body = Vec::new();
    db.object(b"big").unwrap().rdb_save(&mut body);
    let ptr = db.object(b"big").unwrap().as_ptr();
    let open = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    // SAFETY: the list is live and unwritten for the attach and the emit.
    let view = unsafe {
        crate::list::attach_view(
            std::ptr::NonNull::new(ptr as *mut u8).unwrap(),
            b"big",
            None,
            0,
            &open,
        )
    };
    assert_eq!(control.emit_view(view), Recorded::ByCaller);
    assert_eq!(
        open.load(std::sync::atomic::Ordering::Acquire),
        0,
        "the view slot closes on emit"
    );
    let records = records.lock().unwrap();
    assert_eq!(records.len(), 1, "one record streams through");
    assert_eq!(records[0].key, b"big");
    assert_eq!(
        records[0].value, body,
        "a Plain sink keeps the RDB body, not KSS framing"
    );
    drop(db);
}

/// Thread-build KSS path through `emit_view`: a list far over the hard cap is admitted
/// via the over-cap slot (acquire before encoding), encoded outside the sink lock, and
/// the dump holds the KSS record. While the slot is held the reader waits without the
/// sink mutex; after the release the encode window itself must not hold it either.
#[test]
fn miri_two_thread_kss_over_cap_emit_view_admits_through_slot() {
    let _cfg = Config::set(-2, 0);
    // `handle.wait` drains a failed writer (`drain_remaining`), which hands queued
    // views/buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = crate::lazyfree::BioGuard::new();
    let buffer0 = category_bytes(Category::SnapshotBuffer);
    let orphans0 = qlist::orphan_bytes();
    let totals0 = qlist::orphan_totals();
    let mut db = Db::new();
    let (count, elem, hard_cap) = sizes();
    let items: Vec<Vec<u8>> = (0..count)
        .map(|i| incompressible_element(i, elem))
        .collect();
    push_all(&mut db, b"big", &items, End::Tail);
    drop(items);
    assert_eq!(
        db.encoding(b"big"),
        Some(Encoding::Quicklist),
        "the record must be a quicklist"
    );
    let expected = encode_object_record(BlobFormat::Kss, b"big", None, &mut |out| {
        db.object(b"big").unwrap().rdb_save(out)
    });
    assert!(
        expected.len() > 2 * hard_cap,
        "the record ({} B) must exceed the hard cap ({hard_cap} B)",
        expected.len()
    );
    let path = artifact("kss-over-cap-emit-view");
    let (sink, handle) =
        crate::snapshot_stream::writer_kss_thread_capped(&path, 1 << 20, hard_cap, None)
            .expect("writer");
    let control = ThreadControl::with_clone_max(sink, 4096);
    // Hold the token: the reader's KSS `emit_view` must wait outside the sink lock.
    let slot = {
        let sink_guard = control.sink.lock().unwrap_or_else(|e| e.into_inner());
        match sink_guard.try_acquire_slot() {
            crate::snapshot_stream::Acquire::Got(s) => Some(s),
            _ => panic!("slot must be free"),
        }
    };
    assert!(handle.hard_blocked(), "the held token hard-blocks");
    let view = db.start_thread_snapshot(control.clone());
    let reader = spawn(vec![view], control.clone(), None).unwrap();
    // Wait until the reader parks at its pending acquire (blocked on the held slot).
    // A fixed sleep cannot establish this: it samples a moment that may still catch
    // the reader's brief pre-gate sink-lock section, which fails `try_lock` with no
    // bug (fix9). A parked reader never takes the sink mutex again until `drop(slot)`
    // below, so the `try_lock` then succeeds.
    let start = std::time::Instant::now();
    while handle.test_gate_parks() == 0 {
        assert!(
            start.elapsed()
                < std::time::Duration::from_secs(if cfg!(miri) {
                    crate::MIRI_WAIT_SECS
                } else {
                    120
                }),
            "the reader never parked at the over-cap gate"
        );
        std::thread::yield_now();
    }
    assert!(
        !reader.is_scan_done(),
        "the reader must wait for the held slot"
    );
    assert!(
        control.sink.try_lock().is_ok(),
        "the blocked reader must not hold the sink mutex"
    );
    drop(slot);
    // Wait until the reader enters the KSS encode (bounded; also exits if the record
    // lands implausibly fast). Reuses `start` from the gate wait above.
    while !control.in_kss_encode.load(Ordering::Acquire) && handle.recorded_keys() == 0 {
        assert!(
            start.elapsed()
                < std::time::Duration::from_secs(if cfg!(miri) {
                    crate::MIRI_WAIT_SECS
                } else {
                    120
                }),
            "the reader did not enter the KSS encode after the release"
        );
        std::thread::yield_now();
    }
    // Sample while it encodes: the sink lock must stay free. A single sample could hit
    // the brief `record_encoded` step, so count successes instead.
    let mut unlocked = 0;
    for _ in 0..20 {
        if control.sink.try_lock().is_ok() {
            unlocked += 1;
        }
        std::thread::yield_now();
    }
    assert!(
        unlocked > 0,
        "the KSS encode must run outside the sink lock"
    );
    // Bounded wait for the record to land after the release.
    while handle.recorded_keys() == 0 {
        assert!(
            start.elapsed()
                < std::time::Duration::from_secs(if cfg!(miri) {
                    crate::MIRI_WAIT_SECS
                } else {
                    120
                }),
            "the reader did not record after the token was released"
        );
        std::thread::yield_now();
    }
    // Bounded wait for the scan to finish.
    while !reader.is_scan_done() {
        assert!(
            start.elapsed()
                < std::time::Duration::from_secs(if cfg!(miri) {
                    crate::MIRI_WAIT_SECS
                } else {
                    120
                }),
            "the reader did not finish after the token was released"
        );
        std::thread::yield_now();
    }
    db.end_thread_snapshot();
    reader.stop();
    reader.join().expect("snapshot completes");
    // Bounded wait for the writer to drain the over-cap record and release the slot.
    while handle.hard_blocked() {
        assert!(
            start.elapsed()
                < std::time::Duration::from_secs(if cfg!(miri) {
                    crate::MIRI_WAIT_SECS
                } else {
                    120
                }),
            "the writer did not release the slot"
        );
        std::thread::yield_now();
    }
    assert!(
        handle.over_cap_bytes_peak() <= expected.len(),
        "one over-cap record in flight at most, got {}",
        handle.over_cap_bytes_peak()
    );
    let (result, written) = handle.wait_counted();
    result.expect("the dump commits");
    let bytes = std::fs::read(&path).expect("dump");
    assert_eq!(written, bytes.len());
    assert!(
        bytes
            .windows(expected.len())
            .any(|w| w == expected.as_slice()),
        "the dump holds the KSS record"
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
    let _ = std::fs::remove_file(path);
}

/// A thread-build BGSAVE of a small (listpack) and a large (hashtable, above
/// `clone_max`, on the record-before-write path) hash under a write storm: the dump
/// must load in Valkey 9.1.2 with a matching DEBUG DIGEST of the pre-image. The storm
/// runs on the executor thread while the reader streams, so every later write
/// mutates a visited live hash. The gated rounds run after `wait_reader_parked`, so the
/// reader is provably parked before the first write.
#[cfg(all(not(miri), target_os = "linux"))]
#[test]
fn thread_hash_digest_under_a_write_storm_matches_the_pre_image() {
    use crate::KvStore;
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::process::{Child, Command};
    use std::time::{Duration, Instant};
    let _cfg = Config::set(-2, 1);
    // `handle.wait` drains a failed writer (`drain_remaining`), which hands queued
    // views/buffers to the bio thread; join it at test end so Miri sees no live thread.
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
            // The probe borrow ends with the guard; the write re-borrows.
            if db.hash_write(b"hbig").unwrap().is_some() {
                let mut w = db.hash_write(b"hbig").unwrap().unwrap();
                w.try_convert(&f, &v);
                for (f, v) in chunk {
                    w.set(f, v, encodings::entry::EXPIRY_NONE, false);
                }
            } else {
                let mut w = db.hash_create(b"hbig");
                w.try_convert(&f, &v);
                for (f, v) in chunk {
                    w.set(f, v, encodings::entry::EXPIRY_NONE, false);
                }
            }
        }
    }
    assert_eq!(
        store.db(0).unwrap().encoding(b"hsmall"),
        Some(crate::Encoding::Listpack)
    );
    assert_eq!(
        store.db(0).unwrap().encoding(b"hbig"),
        Some(crate::Encoding::Hashtable)
    );
    let mut counts = [(0, 0); 16];
    counts[0] = (2, 0);
    let dump_path = artifact("thread-hash-storm-digest");
    let (sink, handle) =
        writer_rdb_thread_capped(&dump_path, 8 << 20, 512 << 20, counts, None).expect("writer");
    // Deterministic storm gate: hold the reader in `wait_output` (output-sink backpressure)
    // while the first rounds run, so they provably overlap a live scan; then release it. The
    // gate is set before `spawn`, so the reader parks ahead of every serialisation and each
    // gated round is executor-first by construction, not by scheduling luck.
    let gate = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
    let (gated, probes) = GatedSink::new(sink, gate.clone());
    let control = ThreadControl::with_clone_max(Box::new(gated), 4096);
    let views = vec![store.db(0).unwrap().start_thread_snapshot(control.clone())];
    let reader = spawn(views, control.clone(), None).unwrap();
    // Prove the reader is parked before the first storm round (Opus F1).
    wait_reader_parked(&probes);
    // The storm: HSET new/overwrite fields, HDEL fields, while the reader streams.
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
    for gated in 0..GATED_STORM_ROUNDS {
        storm_round(store.db(0).unwrap(), gated);
    }
    assert!(
        !reader.is_scan_done(),
        "the gated storm must run while the scan is still in progress"
    );
    gate.store(false, std::sync::atomic::Ordering::Release);
    let mut round = GATED_STORM_ROUNDS;
    let started = Instant::now();
    while !reader.is_scan_done() {
        storm_round(store.db(0).unwrap(), round);
        round += 1;
        assert!(
            started.elapsed() < Duration::from_secs(120),
            "the reader never finished the scan"
        );
        std::thread::yield_now();
    }
    assert!(!control.is_aborted(), "unexpected abort");
    assert!(round > 0, "the storm never ran");
    assert!(
        round >= GATED_STORM_ROUNDS,
        "the gated storm rounds must have run"
    );
    store.db(0).unwrap().end_thread_snapshot();
    reader.stop();
    reader.join().unwrap();
    handle.wait().expect("the dump commits");
    assert_eq!(control.open_views(), 0);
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
            // A child that already exited (its port taken, a bad exec) will never answer:
            // report it at once so the retry loop picks a new port without waiting out the
            // deadline.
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
    /// A parallel process can take the port between `free_port` and the server's bind; the
    /// child then exits at once (see `try_start_valkey`) and the next try picks a new port.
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
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../../artifacts/p1-1d5b/test-files");
    // Unique per call and per Miri seed: the many-seeds mode runs each seed as a separate
    // interpreter in one host process, so statics restart at 0 in every seed and only the
    // clock tells them apart (`Instant::now().elapsed()` is ~0 for every seed).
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
    let v1dir = workdir.join(format!("thread-hash-storm-v1-{tag}"));
    let v2dir = workdir.join(format!("thread-hash-storm-v2-{tag}"));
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
        "Valkey loaded from the thread-build stormed hash dump must match the pre-image digest"
    );
    drop(store);
    let _ = std::fs::remove_file(&dump_path);
    let _ = std::fs::remove_dir_all(&v1dir);
    let _ = std::fs::remove_dir_all(&v2dir);
}

/// CRITICAL (P1-2b fix1): while the thread reader serialises a hashtable hash left
/// mid-rehash, the executor must be able to run every hash read (HGET, HSCAN,
/// HRANDFIELD, HGETALL, HLEN, MEMORY USAGE) without mutating the table. Executor
/// reads freeze the table on first touch (`Db::maybe_freeze_hash`); without the
/// freeze the read-triggered rehash step moves entries under the reader's unsafe
/// iteration (Miri: data race; debug and release: the fingerprint assert in
/// `hashtable_cleanup_iterator`; release also: missed/duplicated dump fields).
#[test]
fn miri_two_thread_hash_reader_vs_executor_reads() {
    use crate::hash::HashLookup;
    use std::collections::{HashMap, HashSet};
    let _cfg = Config::set(-2, 1);
    // `handle.wait` drains a failed writer (`drain_remaining`), which hands queued
    // views/buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = crate::lazyfree::BioGuard::new();
    // Above `hash-max-listpack-entries` (512) even under Miri, so the hash is a
    // hashtable and the reader walks a real table.
    let nfields = if cfg!(miri) { 600 } else { 3000 };
    let mut db = Db::new();
    let fields: Vec<Vec<u8>> = (0..nfields)
        .map(|i| format!("f{i:05}").into_bytes())
        .collect();
    let values: Vec<Vec<u8>> = (0..nfields)
        .map(|i| format!("v{i:05}").into_bytes())
        .collect();
    {
        let mut w = db.hash_create(b"hbig");
        let f: Vec<&[u8]> = fields.iter().map(|f| f.as_slice()).collect();
        let v: Vec<&[u8]> = values.iter().map(|v| v.as_slice()).collect();
        w.try_convert(&f, &v);
        for (f, v) in fields.iter().zip(values.iter()) {
            w.set(f, v, encodings::entry::EXPIRY_NONE, false);
        }
    }
    assert_eq!(
        db.encoding(b"hbig"),
        Some(crate::Encoding::Hashtable),
        "the test hash must be hashtable-encoded"
    );
    // The pre-image every read must keep returning, and the dump must contain.
    let pre: HashMap<Vec<u8>, Vec<u8>> =
        fields.iter().cloned().zip(values.iter().cloned()).collect();
    // Grow the table so a rehash is in progress while the snapshot runs. Done through
    // freeze/unfreeze (balanced, single-threaded setup): the table keeps rehashing with
    // all pause counters back at zero.
    let ht = {
        let w = db.hash_write(b"hbig").unwrap().unwrap();
        w.as_ref().table_ptr().expect("hashtable encoding")
    };
    unsafe {
        encodings::hashtable::hashtable_freeze(ht);
        assert!(encodings::hashtable::hashtable_expand(ht, nfields * 4));
        encodings::hashtable::hashtable_unfreeze(ht);
        assert!(
            encodings::hashtable::is_rehashing(ht),
            "the test hash must be mid-rehash"
        );
        assert_eq!(encodings::hashtable::hashtable_freeze_depth(ht), (0, 0, 0));
    }
    let mut counts = [(0, 0); 16];
    counts[0] = (1, 0);
    let dump_path = artifact("thread-hash-read-storm");
    let (sink, handle) = writer_rdb_thread_capped(
        &dump_path,
        8 << 20,
        if cfg!(miri) { 4 << 10 } else { 512 << 20 },
        counts,
        None,
    )
    .expect("writer");
    // Deterministic storm gate: hold the reader in `wait_output` (output-sink backpressure)
    // while the first rounds run, so they provably overlap a live scan; then release it. The
    // gate is set before `spawn`, so the reader parks ahead of every serialisation and each
    // gated round runs against a scan that cannot have finished, not by scheduling luck. The
    // executor's hash reads never consult the pressure probes, so the storm itself is never
    // held back.
    let gate = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
    let (gated, probes) = GatedSink::new(sink, gate.clone());
    let control =
        ThreadControl::with_clone_max(Box::new(gated), if cfg!(miri) { 256 } else { 4096 });
    let view = db.start_thread_snapshot(control.clone());
    let reader = spawn(vec![view], control.clone(), None).unwrap();
    // Prove the reader is parked before the first read round (Opus F1).
    wait_reader_parked(&probes);
    // The read storm: every hash read path, until the reader is done. Reads never
    // change the logical content, so every reply must equal the pre-image.
    let read_round = |db: &mut Db| {
        let HashLookup::Hash(h) = db.lookup_hash_unless_due(b"hbig", true, |_| false) else {
            panic!("hbig must stay a hash");
        };
        // HGET (a strided sample each round; the full set is walked below).
        for i in (0..nfields).step_by(37) {
            let got = h.get(&fields[i]).expect("field present");
            assert_eq!(got.to_vec(), values[i], "HGET must equal the pre-image");
        }
        // HSTRLEN / HEXISTS / HLEN.
        assert!(h.exists(&fields[0]));
        assert!(!h.exists(b"no-such-field"));
        assert_eq!(h.value_len(&fields[1]), values[1].len());
        assert_eq!(h.len(), nfields);
        let _ = h.alloc_bytes();
        let _ = h.memory_usage(0, 8);
        // HSCAN: a full cursor walk must see every field exactly once.
        let mut seen = HashSet::new();
        let mut cur = 0usize;
        while let Some((next, page)) = h.scan_page(cur) {
            for (f, v) in &page {
                assert_eq!(pre.get(f), Some(v), "HSCAN must only emit pre-image pairs");
                assert!(seen.insert(f.clone()), "HSCAN must not duplicate a field");
            }
            cur = next as usize;
            if cur == 0 {
                break;
            }
        }
        assert_eq!(seen.len(), nfields, "HSCAN must not miss a field");
        // HRANDFIELD: samples stay inside the pre-image.
        for _ in 0..16 {
            let (f, v) = h.random_pair().expect("non-empty hash");
            assert_eq!(pre.get(&f), Some(&v));
        }
        // HGETALL: the whole content, exactly once each.
        let mut all = HashSet::new();
        h.for_each(|f, v| {
            assert_eq!(pre.get(f), Some(&v.to_vec()));
            assert!(all.insert(f.to_vec()));
        });
        assert_eq!(all.len(), nfields);
    };
    let mut rounds = 0usize;
    for _ in 0..GATED_STORM_ROUNDS {
        read_round(&mut db);
        rounds += 1;
    }
    assert!(
        !reader.is_scan_done(),
        "the gated storm must run while the scan is still in progress"
    );
    gate.store(false, std::sync::atomic::Ordering::Release);
    let started = std::time::Instant::now();
    while !reader.is_scan_done() {
        read_round(&mut db);
        rounds += 1;
        std::thread::yield_now();
        assert!(
            started.elapsed()
                < std::time::Duration::from_secs(if cfg!(miri) {
                    crate::MIRI_WAIT_SECS
                } else {
                    120
                }),
            "the reader never finished the scan"
        );
    }
    assert!(rounds > 0, "the read storm never ran");
    assert!(
        rounds >= GATED_STORM_ROUNDS,
        "the gated storm rounds must have run"
    );
    assert!(!control.is_aborted(), "unexpected abort");
    db.end_thread_snapshot();
    // Every freeze the reads took is released: rehash/shrink/compaction resume.
    unsafe {
        assert_eq!(encodings::hashtable::hashtable_freeze_depth(ht), (0, 0, 0));
    }
    reader.stop();
    reader.join().expect("snapshot completes");
    assert_eq!(handle.recorded_keys(), 1, "the hash is recorded once");
    handle.wait().expect("the dump commits");
    // The live content is untouched by the storm of reads.
    let HashLookup::Hash(h) = db.lookup_hash_unless_due(b"hbig", false, |_| false) else {
        panic!("hbig must stay a hash");
    };
    assert_eq!(h.len(), nfields);
    for (f, v) in &pre {
        assert_eq!(h.get(f).map(|x| x.to_vec()), Some(v.clone()));
    }
    drop(db);
    let _ = std::fs::remove_file(&dump_path);
}

/// CRITICAL (P1-3a fix1): a thread-build BGSAVE that retires a frozen large
/// hashtable set (DEL after a read froze its table) must forget the table at
/// retire time. Before the fix the dead table stayed in `frozen_tables` and the
/// snapshot end unfroze freed memory (Miri: heap-use-after-free); the
/// deterministic part of this test asserts the freeze set is empty right after
/// the DEL on every build.
#[test]
fn miri_two_thread_set_reader_vs_executor_delete() {
    use crate::set::SetLookup;
    let _cfg = Config::set(-2, 1);
    // `handle.wait` drains a failed writer (`drain_remaining`), which hands queued
    // views/buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = crate::lazyfree::BioGuard::new();
    // Above `set-max-listpack-entries` (128) even under Miri, so the set is a
    // hashtable and reads freeze a real table.
    let nmembers = if cfg!(miri) { 600 } else { 3000 };
    let mut db = Db::new();
    let members: Vec<Vec<u8>> = (0..nmembers)
        .map(|i| format!("m{i:05}x").into_bytes())
        .collect();
    {
        let mut w = db.set_create_for_add(b"sbig", &members[0], nmembers);
        for m in members.iter() {
            w.add(m);
        }
    }
    assert_eq!(
        db.encoding(b"sbig"),
        Some(crate::Encoding::Hashtable),
        "the test set must be hashtable-encoded"
    );
    let dump_path = artifact("thread-set-delete");
    let mut counts = [(0, 0); 16];
    counts[0] = (1, 0);
    let (sink, handle) = writer_rdb_thread_capped(
        &dump_path,
        8 << 20,
        if cfg!(miri) { 4 << 10 } else { 512 << 20 },
        counts,
        None,
    )
    .expect("writer");
    // Gated: the gate is set before `spawn`, so the reader parks at its first
    // `wait_output` before visiting anything and the executor's read below freezes the
    // table deterministically. Before: the reader could record or finish `sbig` first,
    // the read froze nothing, and `frozen_table_count() == 1` flaked (GH run
    // 42003132687).
    let gate = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
    let (gated, probes) = GatedSink::new(sink, gate.clone());
    let control =
        ThreadControl::with_clone_max(Box::new(gated), if cfg!(miri) { 256 } else { 4096 });
    let view = db.start_thread_snapshot(control.clone());
    let reader = spawn(vec![view], control.clone(), None).unwrap();
    // Prove the reader is parked before the executor read (Opus F1).
    wait_reader_parked(&probes);
    // The executor read freezes the set table (SISMEMBER equivalent)...
    {
        let SetLookup::Set(s) = db.lookup_set_unless_due(b"sbig", true, |_| false) else {
            panic!("sbig must stay a set");
        };
        assert!(s.contains(&members[0]));
        assert!(!s.contains(b"no-such-member"));
    }
    assert_eq!(db.frozen_table_count(), 1, "the read must freeze the table");
    // ...then the DEL retires the entry: the dead table must leave the freeze set.
    assert!(db.delete(b"sbig"));
    assert_eq!(
        db.frozen_table_count(),
        0,
        "a retired set table must be forgotten, or the snapshot end unfreezes freed memory"
    );
    assert!(
        !reader.is_scan_done(),
        "the gated read and delete must run while the scan is still in progress"
    );
    gate.store(false, std::sync::atomic::Ordering::Release);
    // Wait for the scan, then stop and join the reader so its final drain has
    // destroyed the retired entry before the snapshot ends (deterministic UAF
    // without the fix, under Miri).
    let started = std::time::Instant::now();
    while !reader.is_scan_done() {
        std::thread::yield_now();
        assert!(
            started.elapsed()
                < std::time::Duration::from_secs(if cfg!(miri) {
                    crate::MIRI_WAIT_SECS
                } else {
                    120
                }),
            "the reader never finished the scan"
        );
    }
    assert!(!control.is_aborted(), "unexpected abort");
    reader.stop();
    reader.join().expect("snapshot completes");
    db.end_thread_snapshot();
    assert_eq!(db.frozen_table_count(), 0);
    handle.wait().expect("the dump commits");
    drop(db);
    let _ = std::fs::remove_file(&dump_path);
}

/// P1-3a fix2 (DeepSeek §2 caveat): the set retire paths beyond DEL. Five
/// hashtable sets are frozen by reads under one thread snapshot; each retire
/// path below must drop the dead table from the freeze set (or keep a live
/// table tracked), or the snapshot end unfreezes freed memory (Miri:
/// heap-use-after-free). The deterministic part asserts the freeze count after
/// every step on every build:
/// overwrite (`set_owned_object` → `remove_entry`), `take_object`'s clone
/// branch (frozen → clone + `remove_entry`) and move branch (visited → detach,
/// releasing the read freeze first), the small-clone path
/// (`clone_into_new_entry` → `swap_entry`), and the expire shell rebuild
/// (`set_object_expire` retires only the detached shell: the table moves live
/// into the new shell). The small set is a hand-built empty hashtable table
/// with a few members (a few hundred bytes, far below the 4096 clone_max on
/// every build), so its write must take the clone path, never the record one.
#[test]
fn miri_two_thread_set_reader_vs_executor_retire_paths() {
    use crate::set::SetLookup;
    let _cfg = Config::set(-2, 1);
    // `handle.wait` drains a failed writer (`drain_remaining`), which hands queued
    // views/buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = crate::lazyfree::BioGuard::new();
    // Above `set-max-listpack-entries` (128) even under Miri, so the big sets
    // are hashtable and reads freeze real tables.
    let nmembers: usize = if cfg!(miri) { 600 } else { 3000 };
    let mut db = Db::new();
    let members: Vec<Vec<u8>> = (0..nmembers)
        .map(|i| format!("m{i:05}x").into_bytes())
        .collect();
    for key in [b"k_over".as_slice(), b"k_take", b"k_move", b"k_shell"] {
        let mut w = db.set_create_for_add(key, &members[0], nmembers);
        for m in members.iter() {
            w.add(m);
        }
    }
    db.set_owned_object(b"ksmall", crate::set::new_hashtable_set(0), None);
    {
        let mut w = db.set_write(b"ksmall").unwrap().unwrap();
        for m in [b"a".as_slice(), b"b", b"c"] {
            assert!(w.add(m));
        }
    }
    for key in [
        b"k_over".as_slice(),
        b"k_take",
        b"k_move",
        b"k_shell",
        b"ksmall",
    ] {
        assert_eq!(
            db.encoding(key),
            Some(crate::Encoding::Hashtable),
            "every retire-path set must be hashtable-encoded"
        );
    }
    let dump_path = artifact("thread-set-retire-paths");
    let mut counts = [(0, 0); 16];
    counts[0] = (1, 0);
    let (sink, handle) = writer_rdb_thread_capped(
        &dump_path,
        8 << 20,
        if cfg!(miri) { 4 << 10 } else { 512 << 20 },
        counts,
        None,
    )
    .expect("writer");
    // Gated like the DEL test above: the reader parks before visiting anything, so the
    // executor's reads freeze all five tables deterministically (before: the reader
    // could visit a key first and the freeze counts below flaked the same way).
    let gate = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
    let (gated, probes) = GatedSink::new(sink, gate.clone());
    let control = ThreadControl::with_clone_max(Box::new(gated), 4096);
    let view = db.start_thread_snapshot(control.clone());
    let reader = spawn(vec![view], control.clone(), None).unwrap();
    // Prove the reader is parked before the executor reads (Opus F1).
    wait_reader_parked(&probes);
    // Executor reads freeze all five tables.
    for key in [b"k_over".as_slice(), b"k_take", b"k_move", b"k_shell"] {
        let SetLookup::Set(s) = db.lookup_set_unless_due(key, true, |_| false) else {
            panic!("{key:?} must stay a set");
        };
        assert!(s.contains(&members[0]));
    }
    {
        let SetLookup::Set(s) = db.lookup_set_unless_due(b"ksmall", true, |_| false) else {
            panic!("ksmall must stay a set");
        };
        assert!(s.contains(b"b"));
    }
    assert_eq!(
        db.frozen_table_count(),
        5,
        "the reads must freeze the tables"
    );
    // Overwrite: the old table retires with the entry and must be forgotten.
    db.set_owned_object(b"k_over", crate::set::new_hashtable_set(0), None);
    assert_eq!(
        db.frozen_table_count(),
        4,
        "an overwritten set table must be forgotten"
    );
    assert_eq!(db.encoding(b"k_over"), Some(crate::Encoding::Hashtable));
    // `take_object` on a frozen set clones and retires the entry: forgotten.
    let taken = db.take_object(b"k_take").expect("k_take");
    assert_eq!(
        db.frozen_table_count(),
        3,
        "a taken (cloned) set table must be forgotten"
    );
    assert!(db.encoding(b"k_take").is_none(), "take removes the key");
    // Visit k_move with a large write (record path releases the read freeze),
    // then take it: the move branch detaches the live table.
    {
        let mut w = db.set_write(b"k_move").unwrap().unwrap();
        assert!(w.add(b"fresh-member"));
    }
    assert_eq!(
        db.frozen_table_count(),
        2,
        "a recorded set table must be unfrozen"
    );
    let taken_move = db.take_object(b"k_move").expect("k_move");
    assert_eq!(
        db.frozen_table_count(),
        2,
        "a taken (moved) set table must stay untracked"
    );
    // Small write: the clone path retires the old entry, forgetting its table.
    {
        let mut w = db.set_write(b"ksmall").unwrap().unwrap();
        assert!(w.add(b"d"));
    }
    assert_eq!(
        db.frozen_table_count(),
        1,
        "a small-cloned set table must be forgotten"
    );
    {
        let SetLookup::Set(s) = db.lookup_set_unless_due(b"ksmall", true, |_| false) else {
            panic!("ksmall must stay a set");
        };
        assert!(s.contains(b"d"));
    }
    // Expire on a frozen set: the table is recorded (unfrozen) and stays live
    // in the entry (rebuilt shell or in place); members and expiry survive.
    let far_future = 9_999_999_999_999i64;
    assert!(db.set_expire(b"k_shell", Some(far_future)));
    assert_eq!(
        db.frozen_table_count(),
        0,
        "an expired set table must be unfrozen and live"
    );
    assert_eq!(db.expire(b"k_shell"), Some(far_future));
    {
        let SetLookup::Set(s) = db.lookup_set_unless_due(b"k_shell", true, |_| false) else {
            panic!("k_shell must stay a set");
        };
        assert!(s.contains(&members[nmembers - 1]));
    }
    // The taken tables are fully functional copies/moves (readable in a fresh Db).
    for (taken, name) in [(taken, "k_take"), (taken_move, "k_move")] {
        let mut db2 = Db::new();
        db2.set_owned_object(name.as_bytes(), taken, None);
        let SetLookup::Set(s) = db2.lookup_set_unless_due(name.as_bytes(), true, |_| false) else {
            panic!("{name} must arrive as a set");
        };
        assert!(s.contains(&members[0]));
        assert!(s.contains(&members[nmembers - 1]));
    }
    assert!(
        !reader.is_scan_done(),
        "the gated reads and retires must run while the scan is still in progress"
    );
    gate.store(false, std::sync::atomic::Ordering::Release);
    // Wait for the scan, then stop and join the reader so its final drain has
    // destroyed the retired entries before the snapshot ends (deterministic UAF
    // without the fix, under Miri).
    let started = std::time::Instant::now();
    while !reader.is_scan_done() {
        std::thread::yield_now();
        assert!(
            started.elapsed()
                < std::time::Duration::from_secs(if cfg!(miri) {
                    crate::MIRI_WAIT_SECS
                } else {
                    120
                }),
            "the reader never finished the scan"
        );
    }
    assert!(!control.is_aborted(), "unexpected abort");
    reader.stop();
    reader.join().expect("snapshot completes");
    db.end_thread_snapshot();
    assert_eq!(db.frozen_table_count(), 0);
    handle.wait().expect("the dump commits");
    drop(db);
    let _ = std::fs::remove_file(&dump_path);
}
/// A thread-build BGSAVE of a hashtable hash left mid-rehash under a read storm: the
/// executor runs HGET, HSCAN and HRANDFIELD on it while the reader streams. Reads must
/// never mutate the table (P1-2b fix1), so the dump loads in Valkey 9.1.2 with a DEBUG
/// DIGEST equal to the pre-image: no field missed or duplicated.
#[cfg(all(not(miri), target_os = "linux"))]
#[test]
fn thread_hash_digest_under_a_read_storm_matches_the_pre_image() {
    use crate::KvStore;
    use crate::hash::HashLookup;
    use std::collections::HashSet;
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::process::{Child, Command};
    use std::time::{Duration, Instant};
    let _cfg = Config::set(-2, 1);
    // `handle.wait` drains a failed writer (`drain_remaining`), which hands queued
    // views/buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = crate::lazyfree::BioGuard::new();
    let nfields = 3000usize;
    let fields: Vec<Vec<u8>> = (0..nfields)
        .map(|i| format!("f{i:05}").into_bytes())
        .collect();
    let values: Vec<Vec<u8>> = (0..nfields)
        .map(|i| format!("v{i:05}").into_bytes())
        .collect();
    // FerroKV: the pre-image data in database 0.
    let mut store = KvStore::new();
    {
        let db = store.db(0).unwrap();
        let mut w = db.hash_create(b"hbig");
        let f: Vec<&[u8]> = fields.iter().map(|f| f.as_slice()).collect();
        let v: Vec<&[u8]> = values.iter().map(|v| v.as_slice()).collect();
        w.try_convert(&f, &v);
        for (f, v) in fields.iter().zip(values.iter()) {
            w.set(f, v, encodings::entry::EXPIRY_NONE, false);
        }
    }
    assert_eq!(
        store.db(0).unwrap().encoding(b"hbig"),
        Some(crate::Encoding::Hashtable)
    );
    // Grow the table so a rehash is in progress while the snapshot runs (balanced
    // freeze/unfreeze, single-threaded setup; all pause counters back at zero).
    {
        let db = store.db(0).unwrap();
        let w = db.hash_write(b"hbig").unwrap().unwrap();
        let ht = w.as_ref().table_ptr().expect("hashtable encoding");
        drop(w);
        unsafe {
            encodings::hashtable::hashtable_freeze(ht);
            assert!(encodings::hashtable::hashtable_expand(ht, nfields * 4));
            encodings::hashtable::hashtable_unfreeze(ht);
            assert!(encodings::hashtable::is_rehashing(ht));
        }
    }
    let mut counts = [(0, 0); 16];
    counts[0] = (1, 0);
    let dump_path = artifact("thread-hash-read-storm-digest");
    let (sink, handle) =
        writer_rdb_thread_capped(&dump_path, 8 << 20, 512 << 20, counts, None).expect("writer");
    // Deterministic storm gate: hold the reader in `wait_output` (output-sink backpressure)
    // while the first rounds run, so they provably overlap a live scan; then release it. The
    // gate is set before `spawn`, so the reader parks ahead of every serialisation and each
    // gated round runs against a scan that cannot have finished, not by scheduling luck.
    let gate = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
    let (gated, probes) = GatedSink::new(sink, gate.clone());
    let control = ThreadControl::with_clone_max(Box::new(gated), 4096);
    // The pre-image set, built before the reader starts so the storm loop below cannot
    // lose the race with a fast scan.
    let pre: HashSet<(Vec<u8>, Vec<u8>)> =
        fields.iter().cloned().zip(values.iter().cloned()).collect();
    let views = vec![store.db(0).unwrap().start_thread_snapshot(control.clone())];
    let reader = spawn(views, control.clone(), None).unwrap();
    // Prove the reader is parked before the first read round (Opus F1).
    wait_reader_parked(&probes);
    // The read storm: HGET, HSCAN and HRANDFIELD concurrently with the reader.
    let read_round = |db: &mut Db| {
        let HashLookup::Hash(h) = db.lookup_hash_unless_due(b"hbig", true, |_| false) else {
            panic!("hbig must stay a hash");
        };
        for i in (0..nfields).step_by(61) {
            let got = h.get(&fields[i]).expect("field present");
            assert_eq!(got.to_vec(), values[i]);
        }
        let mut seen = HashSet::new();
        let mut cur = 0usize;
        while let Some((next, page)) = h.scan_page(cur) {
            for (f, v) in &page {
                assert!(
                    pre.contains(&(f.clone(), v.clone())),
                    "HSCAN emits pre-image"
                );
                assert!(seen.insert(f.clone()), "HSCAN duplicates nothing");
            }
            cur = next as usize;
            if cur == 0 {
                break;
            }
        }
        assert_eq!(seen.len(), nfields, "HSCAN misses nothing");
        for _ in 0..8 {
            let (f, v) = h.random_pair().expect("non-empty hash");
            assert!(pre.contains(&(f, v)));
        }
    };
    let mut rounds = 0usize;
    for _ in 0..GATED_STORM_ROUNDS {
        read_round(store.db(0).unwrap());
        rounds += 1;
    }
    assert!(
        !reader.is_scan_done(),
        "the gated storm must run while the scan is still in progress"
    );
    gate.store(false, std::sync::atomic::Ordering::Release);
    let started = Instant::now();
    while !reader.is_scan_done() {
        read_round(store.db(0).unwrap());
        rounds += 1;
        assert!(
            started.elapsed() < Duration::from_secs(120),
            "the reader never finished the scan"
        );
        std::thread::yield_now();
    }
    assert!(rounds > 0, "the read storm never ran");
    assert!(
        rounds >= GATED_STORM_ROUNDS,
        "the gated storm rounds must have run"
    );
    assert!(!control.is_aborted(), "unexpected abort");
    store.db(0).unwrap().end_thread_snapshot();
    reader.stop();
    reader.join().unwrap();
    handle.wait().expect("the dump commits");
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
        TcpListener::bind("127.0.0.1:0")
            .expect("bind")
            .local_addr()
            .expect("addr")
            .port()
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
    fn try_start_valkey(vsrc: &std::path::Path, port: u16, dir: &std::path::Path) -> Option<Guard> {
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
    fn start_valkey_retry(vsrc: &std::path::Path, dir: &std::path::Path) -> (u16, Guard) {
        for _ in 0..10 {
            let port = free_port();
            if let Some(guard) = try_start_valkey(vsrc, port, dir) {
                return (port, guard);
            }
        }
        panic!("valkey-server did not start after 10 ports");
    }
    let vsrc =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../../reference/valkey-9.1.2/src");
    let workdir =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../../artifacts/p1-1d5b/test-files");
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
    let v1dir = workdir.join(format!("thread-hash-read-storm-v1-{tag}"));
    let v2dir = workdir.join(format!("thread-hash-read-storm-v2-{tag}"));
    let server_bin = vsrc.clone();
    // V1 holds the pre-image data (reference DEBUG DIGEST).
    let (port1, mut g1) = start_valkey_retry(&server_bin, &v1dir);
    let digest1 = {
        let mut s = TcpStream::connect(("127.0.0.1", port1)).expect("connect");
        s.set_read_timeout(Some(Duration::from_secs(20)))
            .expect("timeout");
        Resp::cmd(&mut s, &[b"SELECT", b"0"]);
        for chunk in fields.chunks(200).zip(values.chunks(200)) {
            let mut args: Vec<&[u8]> = vec![b"HSET", b"hbig"];
            for (f, v) in chunk.0.iter().zip(chunk.1.iter()) {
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
        "Valkey loaded from the thread-build read-stormed hash dump must match the pre-image digest"
    );
    drop(store);
    let _ = std::fs::remove_file(&dump_path);
    let _ = std::fs::remove_dir_all(&v1dir);
    let _ = std::fs::remove_dir_all(&v2dir);
}

/// MEDIUM (P1-2b fix1): RENAME of a large unvisited hashtable hash during a thread
/// snapshot must not deep-copy the table on the executor. The pre-image goes through
/// the claim / record-before-write path like any other write, and the moved object is
/// the original table (pointer identity: a whole-table clone would hand over a fresh
/// table pointer). The dump still records the pre-image once, and the renamed key
/// holds every pair.
#[test]
fn thread_rename_large_hash_during_snapshot_does_not_clone() {
    let _cfg = Config::set(-2, 2);
    // `handle.wait` drains a failed writer (`drain_remaining`), which hands queued
    // views/buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = crate::lazyfree::BioGuard::new();
    // Above `hash-max-listpack-entries` (512) even under Miri, so the hash is a
    // hashtable and the take moves a real table.
    let nfields = if cfg!(miri) { 600 } else { 2000 };
    let mut db = Db::new();
    let fields: Vec<Vec<u8>> = (0..nfields)
        .map(|i| format!("f{i:05}").into_bytes())
        .collect();
    let values: Vec<Vec<u8>> = (0..nfields)
        .map(|i| format!("v{i:05}").into_bytes())
        .collect();
    {
        let mut w = db.hash_create(b"hbig");
        let f: Vec<&[u8]> = fields.iter().map(|f| f.as_slice()).collect();
        let v: Vec<&[u8]> = values.iter().map(|v| v.as_slice()).collect();
        w.try_convert(&f, &v);
        for (f, v) in fields.iter().zip(values.iter()) {
            w.set(f, v, encodings::entry::EXPIRY_NONE, false);
        }
    }
    assert_eq!(
        db.encoding(b"hbig"),
        Some(crate::Encoding::Hashtable),
        "the test hash must be hashtable-encoded"
    );
    // The live table pointer, taken before the snapshot starts (starting one never
    // moves values).
    let live_table = {
        let w = db.hash_write(b"hbig").unwrap().unwrap();
        w.as_ref().table_ptr().expect("hashtable encoding")
    };
    let mut counts = [(0, 0); 16];
    counts[0] = (1, 0);
    let dump_path = artifact("thread-hash-rename-no-clone");
    let (sink, handle) =
        writer_rdb_thread_capped(&dump_path, 8 << 20, 512 << 20, counts, None).expect("writer");
    let control = ThreadControl::with_clone_max(sink, if cfg!(miri) { 256 } else { 4096 });
    assert!(
        matches!(
            db.lookup_hash_unless_due(b"hbig", false, |_| false),
            crate::hash::HashLookup::Hash(_)
        ),
        "precondition"
    );
    let view = db.start_thread_snapshot(control.clone());
    let reader = spawn(vec![view], control.clone(), None).unwrap();
    // RENAME while the reader streams: the take must record, then move the original
    // table (pointer identity proves no whole-table clone happened on the executor).
    let object = db.take_object(b"hbig").expect("hbig taken");
    assert_eq!(
        object.as_ptr().as_ptr(),
        live_table as *mut u8,
        "RENAME of a large unvisited hash must move the original table, not a clone"
    );
    db.set_owned_object(b"hbig2", object, None);
    // The renamed key holds the whole pre-image; the source is gone.
    match db.lookup_hash_unless_due(b"hbig2", false, |_| false) {
        crate::hash::HashLookup::Hash(h) => {
            assert_eq!(h.len(), nfields);
            for (f, v) in fields.iter().zip(values.iter()) {
                assert_eq!(h.get(f).map(|x| x.to_vec()), Some(v.clone()));
            }
        }
        _ => panic!("hbig2 must be a hash"),
    }
    assert!(matches!(
        db.lookup_hash_unless_due(b"hbig", false, |_| false),
        crate::hash::HashLookup::Missing
    ));
    // `end_thread_snapshot` requires a finished scan: under load the reader may still
    // be streaming while the executor is already done renaming.
    let started = std::time::Instant::now();
    while !reader.is_scan_done() {
        assert!(
            started.elapsed() < std::time::Duration::from_secs(120),
            "the reader never finished the scan"
        );
        std::thread::yield_now();
    }
    db.end_thread_snapshot();
    reader.stop();
    reader.join().expect("snapshot completes");
    assert!(!control.is_aborted(), "unexpected abort");
    assert_eq!(handle.recorded_keys(), 1, "the pre-image is recorded once");
    handle.wait().expect("the dump commits");
    #[cfg(all(not(miri), target_os = "linux"))]
    {
        // The dump is a valid RDB file (the pre-image under the old name).
        let vsrc = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../../reference/valkey-9.1.2/src");
        let out = std::process::Command::new(vsrc.join("valkey-check-rdb"))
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
    drop(db);
    let _ = std::fs::remove_file(&dump_path);
}
