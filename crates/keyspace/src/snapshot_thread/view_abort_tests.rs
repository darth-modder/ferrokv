//! Real-code tests of the abort, panic and refused-push paths with spine views open (ADR-0008,
//! review 2b M1). Each one drives `abort_and_wait`, `push_view`, `ReaderExit` or
//! `ThreadControl::drop` itself (not a model) and asserts that every view slot is closed
//! (`open_views == 0`), every orphan built was freed once (`orphan_totals` created == freed) and
//! the orphan bytes and the SnapshotBuffer account are back at their baseline.
//!
//! The counters are process-global; the tests hold `Config` (a process-wide lock) and the check
//! script runs one process per test (nextest). Under Miri `cargo miri test` shares a process, so
//! the lock is what keeps them apart.
use super::*;
use crate::list_tests::{Config, push_all};
use crate::{Db, Record, SnapshotSink};
use encodings::quicklist as qlist;
use encodings::quicklist::End;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

struct Gated(Arc<Mutex<Vec<Record>>>, Arc<AtomicBool>);
impl SnapshotSink for Gated {
    fn record(&mut self, record: Record) {
        self.0.lock().unwrap().push(record);
    }
    fn backpressured(&self) -> bool {
        self.1.load(Ordering::Acquire)
    }
}

/// The counters a test must see unchanged at its end.
#[derive(Debug, PartialEq, Eq)]
struct Baseline {
    orphan_bytes: usize,
    snapshot_buffer: usize,
}
impl Baseline {
    fn take() -> Self {
        Self {
            orphan_bytes: qlist::orphan_bytes(),
            snapshot_buffer: alloc_acct::category_bytes(Category::SnapshotBuffer),
        }
    }
}

/// Dropped first (it is the first field of [`Fixture`]): when a test assertion unwinds with no
/// reader thread, `Db::drop` would wait forever in `abort_and_wait` for a scan that never ends and
/// the failure would show as a hang. This marks the scan done so the failure shows as a failure.
struct ReleaseOnUnwind(std::sync::Weak<ThreadControl>);
impl Drop for ReleaseOnUnwind {
    fn drop(&mut self) {
        if std::thread::panicking()
            && let Some(control) = self.0.upgrade()
        {
            control.scan_done.store(true, Ordering::Release);
            control.reader_exited.store(true, Ordering::Release);
        }
    }
}

struct Fixture {
    _release: ReleaseOnUnwind,
    db: Db,
    control: Arc<ThreadControl>,
    gate: Arc<AtomicBool>,
    records: Arc<Mutex<Vec<Record>>>,
    base: Baseline,
    totals0: (usize, usize),
}

/// Two quicklists of `nodes` nodes each, a control whose sink is gated, no reader yet.
fn fixture(nodes: usize, gated: bool) -> Fixture {
    let base = Baseline::take();
    let totals0 = qlist::orphan_totals();
    let records = Arc::new(Mutex::new(Vec::new()));
    let gate = Arc::new(AtomicBool::new(gated));
    let control =
        ThreadControl::with_clone_max(Box::new(Gated(records.clone(), gate.clone())), 4096);
    let mut db = Db::new();
    for key in [&b"a"[..], b"b"] {
        let items: Vec<Vec<u8>> = (0..nodes * 40)
            .map(|i| vec![key[0].wrapping_add(i as u8); 200])
            .collect();
        push_all(&mut db, key, &items, End::Tail);
        assert_eq!(db.encoding(key), Some(crate::Encoding::Quicklist));
    }
    Fixture {
        _release: ReleaseOnUnwind(Arc::downgrade(&control)),
        db,
        control,
        gate,
        records,
        base,
        totals0,
    }
}

impl Fixture {
    fn drop_db(&mut self) {
        drop(std::mem::take(&mut self.db));
    }
    /// Writes that make the executor claim `a`, attach and queue its view, and then orphan
    /// leaves into the slot.
    fn touch_a(&mut self) {
        push_all(&mut self.db, b"a", &[vec![b'h'; 300]], End::Head);
        for i in 0..6 {
            let mut w = self.db.list_write(b"a").unwrap().unwrap();
            let n = w.len() as i64;
            w.replace_at_index(i * (n / 7), &vec![b'r'; 450]).unwrap();
            w.pop(End::Tail);
        }
        assert_eq!(self.control.views_attached(), 1, "a view was attached");
        assert!(
            qlist::orphan_bytes() > self.base.orphan_bytes,
            "orphans were pushed"
        );
    }
    fn open_counter(&self) -> Arc<AtomicUsize> {
        Arc::clone(&self.control.open_views)
    }
    fn settled(&self, open: &AtomicUsize) {
        assert_eq!(open.load(Ordering::Acquire), 0, "a view slot is still open");
        assert_eq!(
            Baseline::take(),
            self.base,
            "orphan or snapshot-buffer bytes did not return"
        );
        let (created, freed) = qlist::orphan_totals();
        assert_eq!(
            created - self.totals0.0,
            freed - self.totals0.1,
            "orphans created and freed differ"
        );
        assert!(created > self.totals0.0, "the test made no orphan");
    }
}

/// FLUSHALL during a snapshot with a queued view and a reader that is held back: `abort_and_wait`
/// returns only when the view is closed.
#[test]
fn miri_two_thread_flush_with_a_queued_view_closes_it_and_frees_the_orphans() {
    let _cfg = Config::set(-2, 0);
    let mut f = fixture(8, true);
    let view = f.db.start_thread_snapshot(f.control.clone());
    let reader = spawn(vec![view], f.control.clone(), None).unwrap();
    let open = f.open_counter();
    f.touch_a();
    assert_eq!(open.load(Ordering::Acquire), 1);
    f.db.flush(); // abort_thread_snapshot -> abort_and_wait
    assert_eq!(
        f.control.open_views(),
        0,
        "abort_and_wait returned with a view open"
    );
    f.gate.store(false, Ordering::Release);
    reader.stop();
    assert!(
        reader.join().is_err(),
        "an aborted snapshot reports an error"
    );
    assert!(f.records.lock().unwrap().is_empty() || f.control.is_aborted());
    f.drop_db();
    f.settled(&open);
}

/// `abort_and_wait` with the reader gone and a view still queued (no ReaderExit drain ran): its
/// open_views loop takes the queue and frees it.
#[test]
fn miri_abort_and_wait_frees_the_views_of_an_exited_reader() {
    let _cfg = Config::set(-2, 0);
    let mut f = fixture(8, false);
    let _view = f.db.start_thread_snapshot(f.control.clone());
    let open = f.open_counter();
    f.touch_a();
    assert_eq!(f.control.retired.lock().unwrap().views.len(), 1);
    // M1(b): `abort_and_wait` short-circuits the never-spawned case. This test
    // models a reader that *was* spawned and then left without draining, so
    // mark the control spawned to exercise the open_views loop.
    f.control.spawned.store(true, Ordering::Release);
    // The reader left without draining or closing the queue.
    f.control.scan_done.store(true, Ordering::Release);
    f.control.reader_exited.store(true, Ordering::Release);
    // On a helper thread with a deadline: a loop that never ends would otherwise be a hang.
    let (tx, rx) = std::sync::mpsc::channel();
    let control = f.control.clone();
    let waiter = std::thread::spawn(move || {
        control.abort_and_wait();
        let _ = tx.send(());
    });
    if rx.recv_timeout(std::time::Duration::from_secs(20)).is_err() {
        // Unwinding would run Db::drop, which calls the same function and would hang too.
        std::mem::forget(f);
        panic!("abort_and_wait did not return with a view queued and the reader gone");
    }
    waiter.join().unwrap();
    f.db.abort_thread_snapshot();
    assert_eq!(f.control.open_views(), 0);
    assert!(f.control.retired.lock().unwrap().views.is_empty());
    f.drop_db();
    f.settled(&open);
}

/// A view pushed after the reader exited is refused and freed by the executor that attached it
/// (`push_view` returns it, `record_view` drops it); the list keeps working.
#[test]
fn miri_a_view_pushed_after_the_reader_exited_is_refused_and_freed() {
    let _cfg = Config::set(-2, 0);
    let mut f = fixture(8, false);
    let _view = f.db.start_thread_snapshot(f.control.clone());
    let open = f.open_counter();
    // A reader that finished its final drain: queue closed, scan done, exited.
    drop(ReaderExit(f.control.clone()));
    assert!(f.control.retired.lock().unwrap().closed);
    let len = f.db.list_ref(b"a").unwrap().unwrap().len();
    push_all(&mut f.db, b"a", &[vec![b'h'; 300]], End::Head);
    assert_eq!(
        f.control.views_attached(),
        1,
        "the executor attached a view"
    );
    assert_eq!(f.control.open_views(), 0, "the refused view was not freed");
    assert!(f.control.retired.lock().unwrap().views.is_empty());
    for _ in 0..5 {
        let mut w = f.db.list_write(b"a").unwrap().unwrap();
        w.pop(End::Tail);
    }
    assert_eq!(f.db.list_ref(b"a").unwrap().unwrap().len(), len + 1 - 5);
    f.db.end_thread_snapshot();
    f.drop_db();
    // No orphan can exist: the slot was closed before the first write.
    assert_eq!(open.load(Ordering::Acquire), 0);
    assert_eq!(Baseline::take(), f.base);
}

/// The reader dies (ReaderExit runs while unwinding, or normally after the final drain) with
/// views still queued: it closes the queue and frees them.
#[test]
fn miri_reader_exit_frees_the_queued_views() {
    let _cfg = Config::set(-2, 0);
    let mut f = fixture(8, false);
    let _view = f.db.start_thread_snapshot(f.control.clone());
    let open = f.open_counter();
    f.touch_a();
    drop(ReaderExit(f.control.clone()));
    assert_eq!(f.control.open_views(), 0);
    f.db.end_thread_snapshot();
    f.drop_db();
    f.settled(&open);
}

/// `ThreadControl::drop` frees the views no reader ever drained, and the orphans in their slots,
/// after the Db (and the live list) is already gone.
#[test]
fn miri_thread_control_drop_frees_the_views_it_still_holds() {
    let _cfg = Config::set(-2, 0);
    let mut f = fixture(8, false);
    let _view = f.db.start_thread_snapshot(f.control.clone());
    let open = f.open_counter();
    f.touch_a();
    f.control.scan_done.store(true, Ordering::Release);
    f.db.end_thread_snapshot();
    drop(f.db);
    assert_eq!(
        open.load(Ordering::Acquire),
        1,
        "the control still holds the view"
    );
    assert!(
        qlist::orphan_bytes() > f.base.orphan_bytes,
        "and its orphans"
    );
    let Fixture {
        control,
        base,
        totals0,
        ..
    } = f;
    drop(control); // the last Arc: ThreadControl::drop
    assert_eq!(
        open.load(Ordering::Acquire),
        0,
        "ThreadControl::drop left a view open"
    );
    assert_eq!(Baseline::take(), base);
    let (created, freed) = qlist::orphan_totals();
    assert_eq!(created - totals0.0, freed - totals0.1);
}

/// A reader that panics (outside `catch_unwind`, in the post-scan drain) while the executor keeps
/// writing: every view is closed once the reader and the Db are gone.
#[test]
fn miri_two_thread_a_reader_panic_with_views_in_flight_leaves_nothing_open() {
    let _cfg = Config::set(-2, 0);
    let mut f = fixture(8, false);
    let view = f.db.start_thread_snapshot(f.control.clone());
    f.control.inject_drain_panic.store(true, Ordering::SeqCst);
    let open = f.open_counter();
    let reader = spawn(vec![view], f.control.clone(), None).unwrap();
    // The reader panics at its first drain; the executor writes meanwhile and either queues a
    // view the reader's exit frees, or has it refused, or sees the abort: all must settle.
    f.touch_a_if_alive();
    while !f.control.reader_exited.load(Ordering::Acquire) {
        std::thread::yield_now();
    }
    reader.stop();
    assert!(reader.join().is_err());
    f.drop_db(); // abort_thread_snapshot, then the keyspace
    assert_eq!(open.load(Ordering::Acquire), 0);
    assert_eq!(Baseline::take(), f.base);
    let (created, freed) = qlist::orphan_totals();
    assert_eq!(created - f.totals0.0, freed - f.totals0.1);
}

impl Fixture {
    /// As `touch_a` but without the assertions that need the view to be attached (the reader may
    /// already have died and aborted the snapshot).
    fn touch_a_if_alive(&mut self) {
        push_all(&mut self.db, b"a", &[vec![b'h'; 300]], End::Head);
        for i in 0..6 {
            if let Ok(Some(mut w)) = self.db.list_write(b"a") {
                let n = w.len() as i64;
                w.replace_at_index(i * (n / 7), &vec![b'r'; 450]).unwrap();
                w.pop(End::Tail);
            }
        }
    }
}

/// Native stress (Miri: a few rounds): random writes against a live reader, ended at a random
/// point by FLUSHALL, a reader panic or a normal finish, with the sink sometimes held back. After
/// every round all views are closed, all leaves freed once and the byte counters at baseline.
fn abort_stress(rounds: u32) {
    let _cfg = Config::set(-2, 0);
    let mut x = 0x2545_f491u32;
    let mut next = move || {
        x ^= x << 13;
        x ^= x >> 17;
        x ^= x << 5;
        x as usize
    };
    let base = Baseline::take();
    let totals0 = qlist::orphan_totals();
    let mut views = 0;
    for round in 0..rounds {
        let gated = next() % 2 == 0;
        let ending = next() % 3; // 0: flush, 1: reader panic, 2: finish
        let records = Arc::new(Mutex::new(Vec::new()));
        let gate = Arc::new(AtomicBool::new(gated));
        let control =
            ThreadControl::with_clone_max(Box::new(Gated(records.clone(), gate.clone())), 4096);
        let open = Arc::clone(&control.open_views);
        let mut db = Db::new();
        for key in [&b"a"[..], b"b", b"c"] {
            let items: Vec<Vec<u8>> = (0..240)
                .map(|i| vec![key[0] + (i % 7) as u8; 200])
                .collect();
            push_all(&mut db, key, &items, End::Tail);
        }
        let view = db.start_thread_snapshot(control.clone());
        let reader = spawn(vec![view], control.clone(), None).unwrap();
        let ops = 10 + next() % 30;
        let end_at = next() % ops;
        for op in 0..ops {
            if op == end_at && ending == 1 {
                control.inject_drain_panic.store(true, Ordering::SeqCst);
            }
            if op == end_at && ending == 0 {
                db.flush();
            }
            let key = [b'a' + (next() % 3) as u8];
            match next() % 8 {
                0 => {
                    db.delete(&key);
                }
                1 => db.set(&key, b"x", None),
                2 => {
                    if let Some(o) = db.take_object(&key) {
                        let to = [b'a' + (next() % 3) as u8];
                        db.set_owned_object(&to, o, None);
                    }
                }
                n => {
                    if let Ok(Some(mut w)) = db.list_write(&key) {
                        let len = w.len() as i64;
                        if n % 2 == 0 && len > 4 {
                            let _ = w.replace_at_index(next() as i64 % len, &vec![b'r'; 450]);
                        } else {
                            w.pop(End::Tail);
                        }
                    } else if db.key_type(&key).is_none() {
                        push_all(&mut db, &key, &vec![vec![b'n'; 300]; 80], End::Head);
                    }
                }
            }
            if next() % 4 == 0 {
                std::thread::yield_now();
            }
        }
        gate.store(false, Ordering::Release);
        if ending == 2 {
            while !reader.is_scan_done() {
                std::thread::yield_now();
            }
            // Only a snapshot that was not aborted by a hard expansion can end this way.
            if !control.is_aborted() {
                db.end_thread_snapshot();
            }
        }
        reader.stop();
        let _ = reader.join();
        drop(db);
        assert_eq!(
            open.load(Ordering::Acquire),
            0,
            "round {round}: a view is open"
        );
        views += control.views_attached();
        drop(control);
        assert_eq!(
            Baseline::take(),
            base,
            "round {round}: bytes did not return"
        );
        let (created, freed) = qlist::orphan_totals();
        assert_eq!(created - totals0.0, freed - totals0.1, "round {round}");
    }
    assert!(views > 0, "the stress attached no view");
    assert!(
        qlist::orphan_totals().0 > totals0.0,
        "the stress made no orphan"
    );
}

#[cfg(not(miri))]
#[test]
fn abort_and_panic_stress_with_open_views() {
    abort_stress(150);
}

#[test]
fn miri_abort_and_panic_stress_with_open_views() {
    abort_stress(if cfg!(miri) { 2 } else { 20 });
}

/// Review 2b L1: a view stays counted as open until its slot is closed and its orphans are freed.
/// A poller thread watches the counter while the view (with thousands of orphans) is dropped; the
/// moment it reads 0 the orphan bytes must already be back at the baseline.
#[cfg(not(miri))]
#[test]
fn a_view_is_counted_open_until_its_orphans_are_freed() {
    let _cfg = Config::set(-2, 0);
    let mut f = fixture(5000, false);
    let _view = f.db.start_thread_snapshot(f.control.clone());
    let open = f.open_counter();
    // No reader exists: say so, or a retire charged past the limit would wait for it forever
    // (a regression must fail an assertion, not hang).
    f.control.reader_exited.store(true, Ordering::Release);
    push_all(&mut f.db, b"a", &[vec![b'h'; 300]], End::Head);
    assert!(f.db.delete(b"a")); // every leaf of the viewed list becomes an orphan
    assert!(
        qlist::orphan_bytes() > f.base.orphan_bytes + 1_000_000,
        "the slot holds the leaves"
    );
    let view = f.control.retired.lock().unwrap().views.pop_front().unwrap();
    let base = f.base.orphan_bytes;
    // The poller must be spinning before the drop starts, or it could miss the window.
    let ready = Arc::new(AtomicBool::new(false));
    let poller = {
        let (open, ready) = (open.clone(), ready.clone());
        std::thread::spawn(move || {
            ready.store(true, Ordering::Release);
            while open.load(Ordering::Acquire) != 0 {
                std::hint::spin_loop();
            }
            qlist::orphan_bytes()
        })
    };
    while !ready.load(Ordering::Acquire) {
        std::thread::yield_now();
    }
    drop(view);
    assert_eq!(
        poller.join().unwrap(),
        base,
        "open_views reached 0 while the slot still held orphans"
    );
    f.control.scan_done.store(true, Ordering::Release);
    f.db.end_thread_snapshot();
    f.drop_db();
    // The retired shell of the deleted list (no reader to free it) goes with the control.
    let Fixture { control, base, .. } = f;
    drop(control);
    assert_eq!(open.load(Ordering::Acquire), 0);
    assert_eq!(Baseline::take(), base);
}
