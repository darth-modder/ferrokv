//! A bounded model of the one-writer, one-reader snapshot hand-off.
//! IDs stand for allocated entries, so `freed` checks the reader-only retirement rule.
use loom::model::Builder;
use loom::sync::atomic::{AtomicBool, AtomicUsize, Ordering, fence};
use loom::sync::{Arc, Mutex};
use loom::thread;

const VISITED: usize = 1;

struct Entry {
    value: AtomicUsize,
    header: AtomicUsize, // low bit: snapshot version; high bits: LRU
    freed: AtomicBool,
}

impl Entry {
    fn new(value: usize, visited: bool) -> Self {
        Self {
            value: AtomicUsize::new(value),
            header: AtomicUsize::new(usize::from(visited)),
            freed: AtomicBool::new(false),
        }
    }

    fn visited(&self) -> bool {
        self.header.load(Ordering::Acquire) & VISITED != 0
    }

    fn touch(&self) {
        let mut old = self.header.load(Ordering::Acquire);
        loop {
            match self.header.compare_exchange_weak(
                old,
                old.wrapping_add(2),
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return,
                Err(now) => old = now,
            }
        }
    }

    fn mark(&self) -> bool {
        let mut old = self.header.load(Ordering::Acquire);
        loop {
            if old & VISITED != 0 {
                return false;
            }
            match self.header.compare_exchange_weak(
                old,
                old | VISITED,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(now) => old = now,
            }
        }
    }
}

struct Bucket {
    seq: AtomicUsize,
    slots: [AtomicUsize; 2],
    tag: AtomicUsize,
}

impl Bucket {
    // Same orderings as table.rs: Relaxed words, Release fence after the odd
    // increment, Release even increment; reader Acquire / Acquire fence / Relaxed.
    fn write(&self, f: impl FnOnce()) {
        self.seq.fetch_add(1, Ordering::Relaxed);
        fence(Ordering::Release);
        f();
        self.seq.fetch_add(1, Ordering::Release);
    }

    fn copy(&self, use_seqlock: bool, use_fence: bool) -> (usize, usize, usize) {
        loop {
            let before = self.seq.load(Ordering::Acquire);
            if use_seqlock && before & 1 != 0 {
                thread::yield_now();
                continue;
            }
            let a = self.slots[0].load(Ordering::Relaxed);
            let b = self.slots[1].load(Ordering::Relaxed);
            let tag = self.tag.load(Ordering::Relaxed);
            if use_fence {
                fence(Ordering::Acquire);
            }
            if !use_seqlock || before == self.seq.load(Ordering::Relaxed) {
                return (a, b, tag);
            }
        }
    }
}

struct State {
    bucket: Bucket,
    // 0 is null, 1 and 2 are the two pre-snapshot entries, 3 is a replacement,
    // and 4 is an insert after T. Arc keeps the model's storage alive so `freed`
    // can detect a forbidden dereference without invoking undefined behaviour.
    entries: Vec<Entry>,
    retired: Mutex<Vec<usize>>,
    executor_done: AtomicBool,
}

impl State {
    fn retire(&self, id: usize) {
        self.retired.lock().unwrap().push(id);
    }

    fn serialize(&self, id: usize, records: &mut Vec<(usize, usize)>) {
        if id == 0 {
            return;
        }
        let entry = &self.entries[id];
        assert!(!entry.freed.load(Ordering::Acquire), "use after free");
        if !entry.visited() {
            let value = entry.value.load(Ordering::Acquire);
            if entry.mark() {
                records.push((id, value));
            }
        }
    }

    fn drain(&self, records: &mut Vec<(usize, usize)>) {
        let retired = std::mem::take(&mut *self.retired.lock().unwrap());
        for id in retired {
            self.serialize(id, records);
            assert!(!self.entries[id].freed.swap(true, Ordering::AcqRel));
        }
    }
}

#[test]
fn loom_protocol() {
    let fault = std::env::var("LOOM_FAULT").unwrap_or_default();
    let mut builder = Builder::new();
    builder.preemption_bound = Some(2);
    builder.max_permutations = Some(20_000);
    builder.check(move || {
        let state = Arc::new(State {
            bucket: Bucket {
                seq: AtomicUsize::new(0),
                slots: [AtomicUsize::new(1), AtomicUsize::new(2)],
                tag: AtomicUsize::new(1),
            },
            entries: vec![
                Entry::new(0, true),
                Entry::new(10, false),
                Entry::new(20, false),
                Entry::new(30, true),
                Entry::new(40, true),
            ],
            retired: Mutex::new(Vec::new()),
            executor_done: AtomicBool::new(false),
        });
        let writer = {
            let state = Arc::clone(&state);
            let fault = fault.clone();
            thread::spawn(move || {
                // A header CAS touch can race the reader's version CAS.
                state.entries[1].touch();
                state.bucket.write(|| {
                    if state.entries[1].visited() {
                        state.entries[1].value.store(11, Ordering::Release);
                    } else if fault == "mutate" {
                        // RED: a snapshot-visible value is changed in place.
                        state.entries[1].value.store(11, Ordering::Release);
                    } else {
                        state.bucket.slots[0].store(3, Ordering::Relaxed);
                        thread::yield_now();
                        state.bucket.tag.store(3, Ordering::Relaxed);
                        // Publish retirement before making the sequence even.
                        state.retire(1);
                    }
                });
                state.bucket.write(|| {
                    state.bucket.slots[1].store(0, Ordering::Relaxed);
                    state.retire(2);
                });
                state.bucket.write(|| {
                    state.bucket.slots[1].store(4, Ordering::Relaxed);
                });
                state.executor_done.store(true, Ordering::Release);
            })
        };
        let reader = {
            let state = Arc::clone(&state);
            let fault = fault.clone();
            thread::spawn(move || {
                let (a, b, tag) = state.bucket.copy(fault != "seqlock", fault != "nofence");
                assert_eq!(tag, a, "torn bucket copy");
                let mut records = Vec::new();
                state.serialize(a, &mut records);
                state.serialize(b, &mut records);
                // The executor acknowledges traversal completion before the final drain.
                while !state.executor_done.load(Ordering::Acquire) {
                    thread::yield_now();
                }
                state.drain(&mut records);
                records
            })
        };
        writer.join().unwrap();
        let mut records = reader.join().unwrap();
        records.sort_unstable();
        assert_eq!(records, vec![(1, 10), (2, 20)], "point-in-time image");
        // A CAS mark may not lose a concurrent LRU update.
        assert_ne!(
            state.entries[1].header.load(Ordering::Acquire) & !VISITED,
            0
        );
        assert!(state.entries[1].visited(), "lost version bit for A");
        assert!(state.entries[2].visited(), "lost version bit for B");
        assert!(state.entries[2].freed.load(Ordering::Acquire));
    });
}

// ---------------------------------------------------------------------------------------
// SNAP_CLAIM model (ADR-0007 section 3, P1-1a): one reader and one executor race to
// serialise a large unvisited value. The winner of a CAS on the claim bit copies the value
// into a private buffer outside the sink lock, appends the finished buffer under the lock,
// and only then marks the value visited (clearing the claim). The executor mutates the value
// in place only once it is visited. `UnsafeCell` makes loom report any unsynchronised
// access, so a value read while it is written is a failure, not a lucky interleaving.
//
// What the model covers: the claim CAS, the append-then-mark order, the single AcqRel/Release
// finish that sets the version and clears the claim, the lock-then-notify wakeup, the
// reader's claim-first rule, and the release of a claim without a mark (ClaimGuard::drop,
// `loom_claim_release`). What it leaves out: abort_and_wait and the FLUSHALL path, the LRU CAS
// on the same header word, reader_exited, and the chained-table walk. It is bounded
// (preemption bound 3, 50k permutations), so a green run is evidence, not a proof.
// REDs (LOOM_FAULT=...): claim_nocas, append_early, finish_relaxed, size_before_claim,
// release_no_wake. Each must fail.
// ---------------------------------------------------------------------------------------
use loom::cell::UnsafeCell;

const CLAIM: usize = 2;

struct Large {
    header: AtomicUsize, // bit 0: visited (version = epoch), bit 1: SNAP_CLAIM
    words: [UnsafeCell<usize>; 2],
    // As ThreadControl::wait_claim: the waiter tests under the mutex, the finisher takes the
    // mutex before notifying, so a wakeup cannot be lost.
    wake: Mutex<()>,
    cv: loom::sync::Condvar,
}

/// A buffer the sink may read once appended. Atomics, so that a read of a half-filled buffer
/// is a wrong value (caught by the assertion) rather than a loom data-race panic.
struct Buf {
    words: [AtomicUsize; 2],
}

/// The injected fault of a RED run (`LOOM_FAULT`); none for the green runs.
#[derive(Default)]
struct Fault {
    nocas: bool,
    early: bool,
    finish_relaxed: bool,
    size_before_claim: bool,
    release_no_wake: bool,
}

impl Fault {
    fn from_env() -> Self {
        let name = std::env::var("LOOM_FAULT").unwrap_or_default();
        Self {
            nocas: name == "claim_nocas",
            early: name == "append_early",
            finish_relaxed: name == "finish_relaxed",
            size_before_claim: name == "size_before_claim",
            release_no_wake: name == "release_no_wake",
        }
    }
}

struct Sink {
    records: Mutex<Vec<Arc<Buf>>>,
}

impl Large {
    fn read_words(&self) -> [usize; 2] {
        // SAFETY: callers hold the claim (or the value is visited and nobody writes).
        [
            self.words[0].with(|p| unsafe { *p }),
            self.words[1].with(|p| unsafe { *p }),
        ]
    }

    /// Claim: one CAS. RED `claim_nocas` replaces it by a separate load and store.
    fn try_claim(&self, fault: &Fault) -> bool {
        if fault.nocas {
            let old = self.header.load(Ordering::Acquire);
            if old & (VISITED | CLAIM) != 0 {
                return false;
            }
            thread::yield_now();
            self.header.store(old | CLAIM, Ordering::Release);
            return true;
        }
        let mut old = self.header.load(Ordering::Acquire);
        loop {
            if old & (VISITED | CLAIM) != 0 {
                return false;
            }
            match self.header.compare_exchange_weak(
                old,
                old | CLAIM,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(now) => old = now,
            }
        }
    }

    /// RED `finish_relaxed` publishes the mark with a Relaxed store, so an executor that sees
    /// VISITED does not happen-after the reader's reads of the value.
    fn finish(&self, relaxed: bool) {
        // version := epoch and claim cleared in one release step.
        let order = if relaxed {
            Ordering::Relaxed
        } else {
            Ordering::Release
        };
        self.header.store(VISITED, order);
        self.wake_all();
    }

    fn wake_all(&self) {
        drop(self.wake.lock().unwrap());
        self.cv.notify_all();
    }

    /// ClaimGuard::drop: clear the claim without marking, then wake a waiting executor. RED
    /// `release_no_wake` skips the wakeup (a lost wakeup: the waiting executor never runs).
    fn release_claim(&self, no_wake: bool) {
        self.header.fetch_and(!CLAIM, Ordering::AcqRel);
        if !no_wake {
            self.wake_all();
        }
    }

    /// Waits for the claimant of this value (and only this value) to finish.
    fn wait_claim(&self) {
        let mut guard = self.wake.lock().unwrap();
        while self.header.load(Ordering::Acquire) & (CLAIM | VISITED) == CLAIM {
            guard = self.cv.wait(guard).unwrap();
        }
    }

    /// Serialise as the claimant. RED `append_early` makes the buffer visible to the sink
    /// before it is filled.
    fn serialise(&self, sink: &Sink, fault: &Fault) {
        let early = fault.early;
        let buf = Arc::new(Buf {
            words: [AtomicUsize::new(0), AtomicUsize::new(0)],
        });
        if early {
            sink.records.lock().unwrap().push(Arc::clone(&buf));
        }
        let [a, b] = self.read_words();
        buf.words[0].store(a, Ordering::Relaxed);
        thread::yield_now();
        buf.words[1].store(b, Ordering::Relaxed);
        if !early {
            sink.records.lock().unwrap().push(buf);
        }
        self.finish(fault.finish_relaxed);
    }
}

#[test]
fn loom_claim_protocol() {
    let fault = std::sync::Arc::new(Fault::from_env());
    let mut builder = Builder::new();
    builder.preemption_bound = Some(3);
    builder.max_permutations = Some(50_000);
    builder.check(move || {
        let fault = std::sync::Arc::clone(&fault);
        let value = Arc::new(Large {
            header: AtomicUsize::new(0),
            words: [UnsafeCell::new(10), UnsafeCell::new(11)],
            wake: Mutex::new(()),
            cv: loom::sync::Condvar::new(),
        });
        let sink = Arc::new(Sink {
            records: Mutex::new(Vec::new()),
        });
        // The snapshot reader walks to the value and serialises it if it is unvisited.
        let reader = {
            let (value, sink, fault) = (
                Arc::clone(&value),
                Arc::clone(&sink),
                std::sync::Arc::clone(&fault),
            );
            thread::spawn(move || {
                if value.header.load(Ordering::Acquire) & VISITED != 0 {
                    return;
                }
                if fault.size_before_claim {
                    // RED: the hole the first worker found. Sizing (dereferencing) the value
                    // before the claim is won reads it while an executor that claimed,
                    // finished and then mutated may be writing it.
                    let _size = value.read_words();
                }
                if value.try_claim(&fault) {
                    value.serialise(&sink, &fault);
                }
            })
        };
        // The executor wants to mutate the value in place: record-before-write first. A busy
        // claim means the reader is on it; wait for the visited mark (only for this value).
        let executor = {
            let (value, sink, fault) = (
                Arc::clone(&value),
                Arc::clone(&sink),
                std::sync::Arc::clone(&fault),
            );
            thread::spawn(move || {
                loop {
                    let h = value.header.load(Ordering::Acquire);
                    if h & VISITED != 0 {
                        break;
                    }
                    if h & CLAIM != 0 {
                        value.wait_claim();
                        continue;
                    }
                    if value.try_claim(&fault) {
                        value.serialise(&sink, &fault);
                        break;
                    }
                }
                // Visited: the pre-image is in the sink, so the value is ours to change.
                value.words[0].with_mut(|p| unsafe { *p = 20 });
                value.words[1].with_mut(|p| unsafe { *p = 21 });
            })
        };
        // The output writer consumes a record the moment it is appended.
        let writer = {
            let sink = Arc::clone(&sink);
            thread::spawn(move || {
                let first = sink.records.lock().unwrap().first().cloned();
                if let Some(buf) = first {
                    let got = [
                        buf.words[0].load(Ordering::Relaxed),
                        buf.words[1].load(Ordering::Relaxed),
                    ];
                    assert_eq!(got, [10, 11], "an appended record must be complete");
                }
            })
        };
        reader.join().unwrap();
        executor.join().unwrap();
        writer.join().unwrap();
        let records = sink.records.lock().unwrap();
        assert_eq!(
            records.len(),
            1,
            "the pre-image must be recorded exactly once"
        );
        let got = [
            records[0].words[0].load(Ordering::Relaxed),
            records[0].words[1].load(Ordering::Relaxed),
        ];
        assert_eq!(got, [10, 11], "the record must hold the pre-image");
        assert_eq!(value.header.load(Ordering::Acquire), VISITED);
    });
}

/// The reader wins the claim and then drops it without serialising (a failed sink, or an
/// unwind through `ClaimGuard::drop`): the executor must still get the value, record it
/// itself exactly once, and never be left waiting.
#[test]
fn loom_claim_release() {
    let fault = std::sync::Arc::new(Fault::from_env());
    let mut builder = Builder::new();
    builder.preemption_bound = Some(3);
    builder.max_permutations = Some(50_000);
    builder.check(move || {
        let fault = std::sync::Arc::clone(&fault);
        let value = Arc::new(Large {
            header: AtomicUsize::new(0),
            words: [UnsafeCell::new(10), UnsafeCell::new(11)],
            wake: Mutex::new(()),
            cv: loom::sync::Condvar::new(),
        });
        let sink = Arc::new(Sink {
            records: Mutex::new(Vec::new()),
        });
        let reader = {
            let (value, fault) = (Arc::clone(&value), std::sync::Arc::clone(&fault));
            thread::spawn(move || {
                if value.try_claim(&fault) {
                    // The claimant dies: it read nothing and appended nothing.
                    value.release_claim(fault.release_no_wake);
                }
            })
        };
        let executor = {
            let (value, sink, fault) = (
                Arc::clone(&value),
                Arc::clone(&sink),
                std::sync::Arc::clone(&fault),
            );
            thread::spawn(move || {
                loop {
                    let h = value.header.load(Ordering::Acquire);
                    if h & VISITED != 0 {
                        break;
                    }
                    if h & CLAIM != 0 {
                        value.wait_claim();
                        continue;
                    }
                    if value.try_claim(&fault) {
                        value.serialise(&sink, &fault);
                        break;
                    }
                }
                value.words[0].with_mut(|p| unsafe { *p = 20 });
                value.words[1].with_mut(|p| unsafe { *p = 21 });
            })
        };
        reader.join().unwrap();
        executor.join().unwrap();
        let records = sink.records.lock().unwrap();
        assert_eq!(
            records.len(),
            1,
            "the executor records the pre-image itself"
        );
        let got = [
            records[0].words[0].load(Ordering::Relaxed),
            records[0].words[1].load(Ordering::Relaxed),
        ];
        assert_eq!(got, [10, 11]);
        assert_eq!(value.header.load(Ordering::Acquire), VISITED);
    });
}

// ---------------------------------------------------------------------------------------
// Waiter-count wake skip (snapshot_thread.rs `Waiting` / `wake_all`). A waiter raises
// `waiters` (SeqCst RMW), fences SeqCst, then tests its predicate under the mutex; a notifier
// changes the state, fences SeqCst, and only locks and notifies when it reads `waiters != 0`.
// REDs (LOOM_FAULT=...): wake_nofence_both, wake_no_waiter_fence, wake_no_notifier_fence.
// Each removes fences and must lose a wakeup (loom reports a deadlock).
// ---------------------------------------------------------------------------------------

#[derive(Clone, Copy)]
struct WakeFault {
    waiter_fence: bool,
    notifier_fence: bool,
}

impl WakeFault {
    fn from_env() -> Self {
        let name = std::env::var("LOOM_FAULT").unwrap_or_default();
        Self {
            waiter_fence: name != "wake_nofence_both" && name != "wake_no_waiter_fence",
            notifier_fence: name != "wake_nofence_both" && name != "wake_no_notifier_fence",
        }
    }
}

struct WakeCtl {
    state: AtomicUsize, // the predicate word: 0 = keep waiting
    queue: Mutex<usize>,
    waiters: AtomicUsize,
    cv: loom::sync::Condvar,
    fault: WakeFault,
}

impl WakeCtl {
    fn new(state: usize, fault: WakeFault) -> Arc<Self> {
        Arc::new(Self {
            state: AtomicUsize::new(state),
            queue: Mutex::new(0),
            waiters: AtomicUsize::new(0),
            cv: loom::sync::Condvar::new(),
            fault,
        })
    }

    fn waiting(&self) {
        self.waiters.fetch_add(1, Ordering::SeqCst);
        if self.fault.waiter_fence {
            fence(Ordering::SeqCst);
        }
    }

    fn done_waiting(&self) {
        self.waiters.fetch_sub(1, Ordering::Release);
    }

    /// ThreadControl::wake_all: the caller already changed the state.
    fn wake_all(&self) {
        if self.fault.notifier_fence {
            fence(Ordering::SeqCst);
        }
        if self.waiters.load(Ordering::Relaxed) == 0 {
            return;
        }
        drop(self.queue.lock().unwrap());
        self.cv.notify_all();
    }

    /// Claim wait, limit wait: loop while the state is still 0.
    fn wait_state(&self) {
        self.waiting();
        let mut guard = self.queue.lock().unwrap();
        while self.state.load(Ordering::Acquire) == 0 {
            guard = self.cv.wait(guard).unwrap();
        }
        drop(guard);
        self.done_waiting();
    }
}

fn wake_model(bound: Option<usize>, f: impl Fn(WakeFault) + Sync + Send + 'static) {
    let fault = WakeFault::from_env();
    let mut builder = Builder::new();
    builder.preemption_bound = bound;
    builder.check(move || f(fault));
}

/// Claim wait: the claimant stores the finished state, then wakes.
#[test]
fn loom_wake_skip_claim_wait() {
    wake_model(None, |fault| {
        let ctl = WakeCtl::new(0, fault);
        let notifier = {
            let ctl = Arc::clone(&ctl);
            thread::spawn(move || {
                ctl.state.store(1, Ordering::Release);
                ctl.wake_all();
            })
        };
        ctl.wait_state();
        notifier.join().unwrap();
    });
}

/// Reader idle wait versus retire(): the queue is pushed under the mutex, the wake follows
/// while the mutex is still held, and the waiter sleeps only on an empty queue.
#[test]
fn loom_wake_skip_idle_wait() {
    wake_model(None, |fault| {
        let ctl = WakeCtl::new(0, fault);
        let retire = {
            let ctl = Arc::clone(&ctl);
            thread::spawn(move || {
                let mut queue = ctl.queue.lock().unwrap();
                *queue += 1;
                if ctl.fault.notifier_fence {
                    fence(Ordering::SeqCst);
                }
                if ctl.waiters.load(Ordering::Relaxed) != 0 {
                    ctl.cv.notify_all();
                }
                drop(queue);
            })
        };
        ctl.waiting();
        let queue = ctl.queue.lock().unwrap();
        if *queue == 0 {
            drop(ctl.cv.wait(queue).unwrap());
        } else {
            drop(queue);
        }
        ctl.done_waiting();
        retire.join().unwrap();
    });
}

/// Limit wait versus a drain that crosses the limit: retired bytes drop, then wake.
#[test]
fn loom_wake_skip_limit_wait() {
    wake_model(None, |fault| {
        let ctl = WakeCtl::new(2, fault); // `state` is the retired count; limit is 2
        let drain = {
            let ctl = Arc::clone(&ctl);
            thread::spawn(move || {
                ctl.state.fetch_sub(1, Ordering::Release);
                ctl.wake_all();
            })
        };
        if ctl.state.load(Ordering::Acquire) >= 2 {
            ctl.waiting();
            let mut guard = ctl.queue.lock().unwrap();
            while ctl.state.load(Ordering::Acquire) >= 2 {
                guard = ctl.cv.wait(guard).unwrap();
            }
            drop(guard);
            ctl.done_waiting();
        }
        drain.join().unwrap();
    });
}

/// Two waiters and one notifier, preemption bound 3.
#[test]
fn loom_wake_skip_two_waiters() {
    wake_model(Some(3), |fault| {
        let ctl = WakeCtl::new(0, fault);
        let other = {
            let ctl = Arc::clone(&ctl);
            thread::spawn(move || ctl.wait_state())
        };
        let notifier = {
            let ctl = Arc::clone(&ctl);
            thread::spawn(move || {
                ctl.state.store(1, Ordering::Release);
                ctl.wake_all();
            })
        };
        ctl.wait_state();
        other.join().unwrap();
        notifier.join().unwrap();
    });
}

// ---------------------------------------------------------------------------------------
// Spine views (ADR-0008). A model of the view protocol over a two-node list: node leaves are
// loom `UnsafeCell`s, so a write to a leaf a view still reads (or a read of a freed one) is a
// failure, not a lucky interleaving. `freed` checks that every leaf is freed exactly once and
// never while a view can read it.
//
// What it covers: the claim -> spine copy -> tag -> finish_claim order; the executor-only
// marking (`ensure_marked`, with the epoch compared, not a flag); unshare (copy the leaf, orphan
// the old one into the tag's slot, or free it when the tag is not live); the slot's `done`
// flag under its mutex; the views queue with its `closed` flag, the I7 wait and the final
// drain; a drop on a third thread; a second snapshot over a stale tag; and tags that resolve
// by (epoch, index), not by index alone. What it leaves out: the real registry (a Mutex in
// `encodings`, exercised by its own two-owner test) and the byte accounting.
// REDs (LOOM_FAULT=...): late_view_dropped, done_outside_lock, stale_tag_shared, mark_skipped,
// orphan_freed_early, registry_index_only.
// Step 5b adds a fourth thread to the model: the reader hands each view to the sink's writer
// thread (`via_writer`), which reads the spine, appends the record and only then closes the
// slot; the reader's `finish_sink` ends the writer once every handed-over view is written.
// REDs: view_slot_early (the hand-over closes the slot), writer_drop_first (the writer closes
// the slot before it reads), writer_exit_early (the writer leaves at `done` with views queued).
// ---------------------------------------------------------------------------------------

#[derive(Clone, Copy, Default)]
struct VFault {
    late_view_dropped: bool,
    done_outside_lock: bool,
    stale_tag_shared: bool,
    mark_skipped: bool,
    orphan_freed_early: bool,
    registry_index_only: bool,
    view_slot_early: bool,
    writer_drop_first: bool,
    writer_exit_early: bool,
    writer_reads_after_slot_finished: bool,
    abort_checked_once: bool,
}

impl VFault {
    fn from_env() -> Self {
        let name = std::env::var("LOOM_FAULT").unwrap_or_default();
        Self {
            late_view_dropped: name == "late_view_dropped",
            done_outside_lock: name == "done_outside_lock",
            stale_tag_shared: name == "stale_tag_shared",
            mark_skipped: name == "mark_skipped",
            orphan_freed_early: name == "orphan_freed_early",
            registry_index_only: name == "registry_index_only",
            view_slot_early: name == "view_slot_early",
            writer_drop_first: name == "writer_drop_first",
            writer_exit_early: name == "writer_exit_early",
            writer_reads_after_slot_finished: name == "writer_reads_after_slot_finished",
            abort_checked_once: name == "abort_checked_once",
        }
    }
}

struct VLeaf {
    data: UnsafeCell<usize>,
    freed: AtomicBool,
    /// Allocated (an initial leaf, or the copy of an unshare); only those must be freed.
    allocated: AtomicBool,
}

struct VState {
    orphans: Vec<usize>,
    done: bool,
}

struct VSlot {
    /// 0: free. Otherwise the epoch of the owner.
    epoch: AtomicUsize,
    state: Mutex<VState>,
    /// RED `done_outside_lock` publishes `done` here, before the lock is taken.
    done_early: AtomicBool,
}

struct VList {
    /// Leaf id of each node. Written by the executor only; read by a claimant's spine copy.
    live: UnsafeCell<[usize; 2]>,
    /// `B_SHARED` of each node (executor only).
    shared: UnsafeCell<[bool; 2]>,
    /// The epoch this list was last marked for (executor only).
    marked: UnsafeCell<usize>,
    /// `epoch << 4 | index`; 0 means none.
    tag: AtomicUsize,
    header: AtomicUsize, // bit 0: visited (this snapshot), bit 1: SNAP_CLAIM
}

struct VView {
    slot: usize,
    epoch: usize,
    spine: [usize; 2],
}

struct VQueue {
    views: Vec<VView>,
    closed: bool,
}

/// The sink's queue of views handed to its writer thread.
struct VWriterQueue {
    views: Vec<VView>,
    done: bool,
}

struct VWorld {
    /// Step 5b: `emit` hands the view to the writer thread instead of writing it.
    via_writer: AtomicBool,
    wq: Mutex<VWriterQueue>,
    wcv: loom::sync::Condvar,
    leaves: Vec<VLeaf>,
    lists: Vec<VList>,
    slots: Vec<VSlot>,
    q: Mutex<VQueue>,
    cv: loom::sync::Condvar,
    sink: Mutex<Vec<Vec<usize>>>,
    stop: AtomicBool,
    abort: AtomicBool,
    /// Abort checks the writer performed (per leaf plus final): RED `abort_checked_once`
    /// performs exactly one.
    abort_checks: AtomicUsize,
    fault: VFault,
}

fn vtag(epoch: usize, index: usize) -> usize {
    epoch << 4 | index
}

impl VWorld {
    fn new(fault: VFault, leaves: usize, lists: &[[usize; 2]], slots: usize) -> Arc<Self> {
        Arc::new(Self {
            via_writer: AtomicBool::new(false),
            wq: Mutex::new(VWriterQueue {
                views: Vec::new(),
                done: false,
            }),
            wcv: loom::sync::Condvar::new(),
            leaves: (0..leaves)
                .map(|i| VLeaf {
                    data: UnsafeCell::new(10 + i),
                    freed: AtomicBool::new(false),
                    allocated: AtomicBool::new(i < 2 * lists.len()),
                })
                .collect(),
            lists: lists
                .iter()
                .map(|&live| VList {
                    live: UnsafeCell::new(live),
                    shared: UnsafeCell::new([false; 2]),
                    marked: UnsafeCell::new(0),
                    tag: AtomicUsize::new(0),
                    header: AtomicUsize::new(0),
                })
                .collect(),
            slots: (0..slots)
                .map(|_| VSlot {
                    epoch: AtomicUsize::new(0),
                    state: Mutex::new(VState {
                        orphans: Vec::new(),
                        done: false,
                    }),
                    done_early: AtomicBool::new(false),
                })
                .collect(),
            q: Mutex::new(VQueue {
                views: Vec::new(),
                closed: false,
            }),
            cv: loom::sync::Condvar::new(),
            sink: Mutex::new(Vec::new()),
            stop: AtomicBool::new(false),
            abort: AtomicBool::new(false),
            abort_checks: AtomicUsize::new(0),
            fault,
        })
    }

    fn free(&self, leaf: usize) {
        assert!(
            !self.leaves[leaf].freed.swap(true, Ordering::AcqRel),
            "leaf {leaf} freed twice"
        );
    }

    /// The registry lookup: the open slot a tag names. RED `registry_index_only` ignores the
    /// epoch, as a per-owner index would.
    fn lookup(&self, tag: usize) -> Option<usize> {
        if tag == 0 {
            return None;
        }
        let (epoch, index) = (tag >> 4, tag & 15);
        let e = self.slots[index].epoch.load(Ordering::Acquire);
        (e != 0 && (self.fault.registry_index_only || e == epoch)).then_some(index)
    }

    /// `ViewSlot::open`.
    fn open_slot(&self, epoch: usize, index: usize) -> usize {
        let slot = &self.slots[index];
        let mut st = slot.state.lock().unwrap();
        st.done = false;
        slot.done_early.store(false, Ordering::Release);
        slot.epoch.store(epoch, Ordering::Release);
        drop(st);
        vtag(epoch, index)
    }

    /// `release_entry` of a shared leaf: orphan it into the tag's slot, or free it.
    fn orphan(&self, tag: usize, leaf: usize) {
        let mut pushed = false;
        if self.fault.orphan_freed_early {
            // RED: the leaf is freed at once although a view may still read it.
            self.free(leaf);
            return;
        }
        if let Some(i) = self.lookup(tag) {
            let slot = &self.slots[i];
            let early_done =
                self.fault.done_outside_lock && slot.done_early.load(Ordering::Acquire);
            if !early_done {
                let mut st = slot.state.lock().unwrap();
                if !st.done || self.fault.done_outside_lock {
                    // (RED done_outside_lock trusts the unlocked flag only.)
                    st.orphans.push(leaf);
                    pushed = true;
                }
            }
        }
        if !pushed {
            self.free(leaf);
        }
    }

    /// `ensure_marked` (executor, or the exclusive owner of a retired list).
    fn mark(&self, list: usize) {
        if self.fault.mark_skipped {
            return;
        }
        let l = &self.lists[list];
        let tag = l.tag.load(Ordering::Acquire);
        if tag == 0 {
            return;
        }
        let epoch = tag >> 4;
        let already = l.marked.with(|p| unsafe { *p });
        // RED stale_tag_shared: "marked" is a flag, so an old mark hides a new snapshot.
        if already == epoch || (self.fault.stale_tag_shared && already != 0) {
            return;
        }
        if self.lookup(tag).is_none() {
            l.tag.store(0, Ordering::Release);
            return;
        }
        l.shared.with_mut(|p| unsafe { *p = [true, true] });
        l.marked.with_mut(|p| unsafe { *p = epoch });
    }

    /// `Quicklist` write to node `n`: unshare first, then write the leaf.
    fn write_node(&self, list: usize, n: usize, value: usize, fresh_leaf: usize) {
        self.mark(list);
        let l = &self.lists[list];
        if l.shared.with(|p| unsafe { (*p)[n] }) {
            let tag = l.tag.load(Ordering::Acquire);
            if self.lookup(tag).is_some() {
                // Copy the leaf, repoint the node, orphan the old one.
                let old = l.live.with(|p| unsafe { (*p)[n] });
                let data = self.leaves[old].data.with(|p| unsafe { *p });
                self.leaves[fresh_leaf]
                    .allocated
                    .store(true, Ordering::Release);
                self.leaves[fresh_leaf]
                    .data
                    .with_mut(|p| unsafe { *p = data });
                l.live.with_mut(|p| unsafe { (*p)[n] = fresh_leaf });
                l.shared.with_mut(|p| unsafe { (*p)[n] = false });
                self.orphan(tag, old);
            } else {
                l.shared.with_mut(|p| unsafe { (*p)[n] = false });
            }
        }
        let leaf = l.live.with(|p| unsafe { (*p)[n] });
        self.leaves[leaf].data.with_mut(|p| unsafe { *p = value });
    }

    fn try_claim_list(&self, list: usize) -> bool {
        self.try_claim(list)
    }

    fn try_claim(&self, list: usize) -> bool {
        let h = &self.lists[list].header;
        let mut old = h.load(Ordering::Acquire);
        loop {
            if old & 3 != 0 {
                return false;
            }
            match h.compare_exchange_weak(old, old | 2, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => return true,
                Err(now) => old = now,
            }
        }
    }

    /// The claimant's steps: copy the spine (read only), open the slot, store the tag, then
    /// finish the claim (version := epoch, claim cleared, one Release store).
    fn attach(&self, list: usize, epoch: usize, index: usize) -> VView {
        let l = &self.lists[list];
        let spine = l.live.with(|p| unsafe { *p });
        let tag = self.open_slot(epoch, index);
        l.tag.store(tag, Ordering::Release);
        l.header.store(1, Ordering::Release);
        VView {
            slot: index,
            epoch,
            spine,
        }
    }

    /// Serialises a view from its spine alone, appends it, then closes the slot: `done` under
    /// the slot mutex, orphans taken, freed outside it.
    fn emit(&self, v: VView) {
        if self.via_writer.load(Ordering::Acquire) {
            // `emit_view` + `record_streamed`: an O(1) enqueue; the writer reads the spine.
            if self.fault.view_slot_early {
                self.finish_slot(v.slot, v.epoch);
            }
            self.wq.lock().unwrap().views.push(v);
            self.wcv.notify_all();
            return;
        }
        self.write_view(v);
    }

    /// The writer thread's `write_streamed`: read the spine leaf by leaf (checking abort
    /// before every leaf, as the real writer does between two nodes), append, drop the view.
    fn write_view(&self, v: VView) {
        if self.fault.writer_drop_first {
            self.finish_slot(v.slot, v.epoch);
        }
        // RED `abort_checked_once` checks abort only once, before the first leaf.
        self.abort_checks.fetch_add(1, Ordering::Relaxed);
        let aborted_once = self.abort.load(Ordering::Acquire);
        if self.fault.abort_checked_once {
            if aborted_once {
                self.finish_slot(v.slot, v.epoch);
                return;
            }
        }
        let mut rec = Vec::new();
        for (i, &leaf) in v.spine.iter().enumerate() {
            if !self.fault.abort_checked_once {
                self.abort_checks.fetch_add(1, Ordering::Relaxed);
                if self.abort.load(Ordering::Acquire) {
                    self.finish_slot(v.slot, v.epoch);
                    return;
                }
            }
            // RED `writer_reads_after_slot_finished`: close the slot after the first leaf,
            // then keep reading with the slot done.
            if self.fault.writer_reads_after_slot_finished && i == 1 {
                self.finish_slot(v.slot, v.epoch);
            }
            assert!(
                !self.slots[v.slot].state.lock().unwrap().done || self.fault.done_outside_lock,
                "the writer reads after its slot finished"
            );
            assert!(
                !self.leaves[leaf].freed.load(Ordering::Acquire),
                "the view reads a freed leaf"
            );
            // SAFETY: `data` is the loom model's `UnsafeCell` for a shared leaf. The two
            // asserts above are the model's soundness checks for this read (the slot is still
            // open and the leaf is not freed, exactly when the real writer may read between
            // two abort checks), and loom runs the closure atomically under its scheduler.
            rec.push(self.leaves[leaf].data.with(|p| unsafe { *p }));
        }
        if !self.fault.abort_checked_once {
            self.abort_checks.fetch_add(1, Ordering::Relaxed);
            if self.abort.load(Ordering::Acquire) {
                self.finish_slot(v.slot, v.epoch);
                return;
            }
        }
        if !(self.fault.abort_checked_once && aborted_once) {
            self.sink.lock().unwrap().push(rec);
        }
        self.finish_slot(v.slot, v.epoch);
    }

    /// The writer thread: writes queued views in order, and leaves at `done` once the queue is
    /// empty (I7: `finish_sink` runs after the writer has written every queued view).
    fn writer_loop(&self) {
        loop {
            let mut q = self.wq.lock().unwrap();
            if q.done && self.fault.writer_exit_early {
                return; // RED: leaves with views still queued
            }
            if !q.views.is_empty() {
                let v = q.views.remove(0);
                drop(q);
                self.write_view(v);
                continue;
            }
            if q.done {
                return;
            }
            drop(self.wcv.wait(q).unwrap());
        }
    }

    /// `finish_sink(true)`, called by the reader after its final drain.
    fn finish_sink(&self) {
        self.wq.lock().unwrap().done = true;
        self.wcv.notify_all();
    }

    fn finish_slot(&self, index: usize, _epoch: usize) {
        let slot = &self.slots[index];
        if self.fault.done_outside_lock {
            slot.done_early.store(true, Ordering::Release);
            thread::yield_now();
        }
        let orphans = {
            let mut st = slot.state.lock().unwrap();
            st.done = true;
            slot.epoch.store(0, Ordering::Release);
            std::mem::take(&mut st.orphans)
        };
        for o in orphans {
            self.free(o);
        }
    }

    /// `push_view`: refused (the caller frees the slot) once the reader closed the queue.
    fn push_view(&self, v: VView) {
        let mut q = self.q.lock().unwrap();
        if q.closed {
            drop(q);
            self.finish_slot(v.slot, v.epoch);
            return;
        }
        q.views.push(v);
        self.cv.notify_all();
    }

    /// The reader's post-scan loop: drain `views`, sleep while `views` is empty and not
    /// stopped, and leave (closing the queue) only after a drain found `views` empty.
    fn post_scan(&self) {
        loop {
            let views = std::mem::take(&mut self.q.lock().unwrap().views);
            for v in views {
                self.emit(v);
            }
            let mut q = self.q.lock().unwrap();
            if q.views.is_empty() {
                if self.stop.load(Ordering::Acquire) {
                    q.closed = true;
                    return;
                }
                drop(self.cv.wait(q).unwrap());
            } else if self.fault.late_view_dropped && self.stop.load(Ordering::Acquire) {
                // RED: views pushed after the last scan step are dropped at stop.
                let late = std::mem::take(&mut q.views);
                q.closed = true;
                drop(q);
                for v in late {
                    self.finish_slot(v.slot, v.epoch);
                }
                return;
            }
        }
    }

    fn wake_stop(&self) {
        self.stop.store(true, Ordering::Release);
        drop(self.q.lock().unwrap());
        self.cv.notify_all();
    }

    /// The executor's `record_for_write`: wait for a Busy claim, or claim and attach, mark and
    /// push. After it returns the list is visited.
    fn executor_record(&self, list: usize, epoch: usize, index: usize) {
        let h = &self.lists[list].header;
        loop {
            let v = h.load(Ordering::Acquire);
            if v & 1 != 0 {
                return;
            }
            if v & 2 != 0 {
                thread::yield_now();
                continue;
            }
            if self.try_claim(list) {
                let view = self.attach(list, epoch, index);
                self.mark(list);
                self.push_view(view);
                return;
            }
        }
    }

    /// The reader's table-walk step for a list: claim it and serialise a view.
    fn reader_scan(&self, list: usize, epoch: usize, index: usize) {
        if self.lists[list].header.load(Ordering::Acquire) & 1 != 0 {
            return;
        }
        if self.try_claim(list) {
            let view = self.attach(list, epoch, index);
            self.emit(view);
        }
    }

    /// `Drop` of the live list: release every leaf (shared ones are orphaned).
    fn drop_list(&self, list: usize) {
        self.mark(list);
        let l = &self.lists[list];
        let tag = l.tag.load(Ordering::Acquire);
        for n in 0..2 {
            let leaf = l.live.with(|p| unsafe { (*p)[n] });
            if l.shared.with(|p| unsafe { (*p)[n] }) {
                self.orphan(tag, leaf);
            } else {
                self.free(leaf);
            }
        }
    }

    fn assert_all_freed(&self) {
        for (i, l) in self.leaves.iter().enumerate() {
            assert!(
                !l.allocated.load(Ordering::Acquire) || l.freed.load(Ordering::Acquire),
                "leaf {i} leaked"
            );
        }
    }
}

fn view_model(f: impl Fn(VFault) + Sync + Send + 'static) {
    let fault = VFault::from_env();
    let mut builder = Builder::new();
    builder.preemption_bound = Some(3);
    builder.max_permutations = Some(60_000);
    builder.check(move || f(fault));
}

/// The spine copy racing the executor's frozen reads and its record-before-write, an
/// executor claim and push racing the drain, and a late view after the scan: the reader
/// scans the list (and may win the claim), the executor records and then writes both nodes,
/// stops, and the reader leaves only after its final drain. One record, holding the
/// pre-image, whoever claimed.
#[test]
fn loom_view_claim_push_drain() {
    view_model(|fault| {
        let w = VWorld::new(fault, 4, &[[0, 1]], 1);
        let reader = {
            let w = Arc::clone(&w);
            thread::spawn(move || {
                w.reader_scan(0, 1, 0);
                w.post_scan();
            })
        };
        let executor = {
            let w = Arc::clone(&w);
            thread::spawn(move || {
                // A frozen read of the list (what a read command does).
                let _ = w.lists[0].live.with(|p| unsafe { *p });
                w.executor_record(0, 1, 0);
                w.write_node(0, 0, 100, 2);
                w.write_node(0, 1, 101, 3);
                w.wake_stop();
            })
        };
        executor.join().unwrap();
        reader.join().unwrap();
        w.drop_list(0);
        let sink = w.sink.lock().unwrap();
        assert_eq!(
            *sink,
            vec![vec![10, 11]],
            "one record holding the pre-image"
        );
        assert!(w.q.lock().unwrap().views.is_empty());
        w.assert_all_freed();
    });
}

/// A view pushed after the reader exited or aborted: the reader aborts before the executor
/// attaches. The slot is freed exactly once (by the reader's drain or by the refused pusher),
/// nothing is recorded, and no leaf is leaked or freed twice.
#[test]
fn loom_view_pushed_after_abort() {
    view_model(|fault| {
        let w = VWorld::new(fault, 4, &[[0, 1]], 1);
        let reader = {
            let w = Arc::clone(&w);
            thread::spawn(move || {
                w.abort.store(true, Ordering::Release);
                w.post_scan();
            })
        };
        let executor = {
            let w = Arc::clone(&w);
            thread::spawn(move || {
                w.executor_record(0, 1, 0);
                w.write_node(0, 0, 100, 2);
                w.write_node(0, 1, 101, 3);
                w.wake_stop();
            })
        };
        executor.join().unwrap();
        reader.join().unwrap();
        // ThreadControl::drop: nothing may be left in the queue.
        assert!(
            w.q.lock().unwrap().views.is_empty(),
            "a view outlived the reader"
        );
        w.drop_list(0);
        assert!(w.sink.lock().unwrap().is_empty());
        w.assert_all_freed();
    });
}

/// A drop on a third thread pushing orphans: the executor attaches and pushes, then hands
/// the list to a background-free thread that drops it (marking first) while the reader
/// serialises the view and closes the slot.
#[test]
fn loom_view_drop_on_a_third_thread() {
    view_model(|fault| {
        let w = VWorld::new(fault, 2, &[[0, 1]], 1);
        let reader = {
            let w = Arc::clone(&w);
            thread::spawn(move || {
                w.post_scan();
            })
        };
        let executor = {
            let w = Arc::clone(&w);
            thread::spawn(move || {
                // Attach as the executor claimant but leave marking to the dropper, which
                // has the list to itself after the hand-off.
                assert!(w.try_claim(0));
                let view = w.attach(0, 1, 0);
                w.push_view(view);
                let bio = {
                    let w = Arc::clone(&w);
                    thread::spawn(move || w.drop_list(0))
                };
                bio.join().unwrap();
                w.wake_stop();
            })
        };
        executor.join().unwrap();
        reader.join().unwrap();
        assert_eq!(*w.sink.lock().unwrap(), vec![vec![10, 11]]);
        w.assert_all_freed();
    });
}

/// A stale tag at a second snapshot: snapshot 1 (epoch 1) attached, the executor wrote node 0
/// (unshared, so it is private again) and the slot was finished. Snapshot 2 (epoch 2) attaches
/// to the same list: the executor must mark again (the epoch is compared, not a flag) before
/// it rewrites node 0, or it writes a leaf the second view reads.
#[test]
fn loom_view_stale_tag_at_a_second_snapshot() {
    view_model(|fault| {
        let w = VWorld::new(fault, 6, &[[0, 1]], 1);
        // Snapshot 1, in line: the executor attaches and marks, writes node 0 (so it is
        // private again, node 1 stays shared), and the reader emits the view.
        w.executor_record(0, 1, 0);
        w.write_node(0, 0, 100, 2);
        let v = w.q.lock().unwrap().views.pop().unwrap();
        w.emit(v);
        assert_eq!(w.sink.lock().unwrap().len(), 1);
        // Snapshot 2: the header's version is reset for the new epoch.
        w.lists[0].header.store(0, Ordering::Release);
        let reader = {
            let w = Arc::clone(&w);
            thread::spawn(move || {
                w.reader_scan(0, 2, 0);
                w.post_scan();
            })
        };
        let executor = {
            let w = Arc::clone(&w);
            thread::spawn(move || {
                w.executor_record(0, 2, 0);
                w.write_node(0, 0, 200, 3);
                w.write_node(0, 1, 201, 4);
                w.wake_stop();
            })
        };
        executor.join().unwrap();
        reader.join().unwrap();
        let sink = w.sink.lock().unwrap();
        assert_eq!(sink.len(), 2);
        assert_eq!(sink[0], vec![10, 11]);
        assert_eq!(
            sink[1],
            vec![100, 11],
            "the second view holds its own pre-image"
        );
    });
}

/// Two snapshot owners whose slot indices collide: owner X (epoch 1) views list A, owner Y
/// (epoch 2) views list B, and both number their slot 0. A tag resolves by (epoch, index), so
/// the executor's write to B orphans B's leaf into Y's slot, never X's; X finishing first
/// must not free what Y's view still reads.
#[test]
fn loom_view_two_owners_with_colliding_slot_indices() {
    view_model(|fault| {
        let w = VWorld::new(fault, 6, &[[0, 1], [2, 3]], 2);
        // The owners number their slots alike; with the fault the index alone names the slot.
        let (ix, iy) = if fault.registry_index_only {
            (0, 0)
        } else {
            (0, 1)
        };
        // Owner X: a view of A, claimed and attached before the race.
        assert!(w.try_claim(0));
        let vx = w.attach(0, 1, ix);
        // Owner Y: a view of B.
        assert!(w.try_claim_list(1));
        let vy = w.attach(1, 2, iy);
        let finisher = {
            let w = Arc::clone(&w);
            thread::spawn(move || {
                w.emit(vx); // X finishes first
            })
        };
        let writer = {
            let w = Arc::clone(&w);
            thread::spawn(move || {
                w.write_node(1, 0, 300, 4);
            })
        };
        let reader_y = {
            let w = Arc::clone(&w);
            thread::spawn(move || w.emit(vy))
        };
        finisher.join().unwrap();
        writer.join().unwrap();
        reader_y.join().unwrap();
        let sink = w.sink.lock().unwrap();
        assert!(sink.contains(&vec![10, 11]) && sink.contains(&vec![12, 13]));
    });
}

/// Step 5b: a view handed to a third thread, the sink's writer. The reader scans and drains,
/// the executor records and rewrites both nodes, and the writer reads the spine after the
/// executor's writes were possible: the record still holds the pre-image, the slot stays open
/// until the writer closes it, and the writer writes every queued view before it leaves.
#[test]
fn loom_view_streamed_by_writer() {
    view_model(|fault| {
        let w = VWorld::new(fault, 4, &[[0, 1]], 1);
        w.via_writer.store(true, Ordering::Release);
        let writer = {
            let w = Arc::clone(&w);
            thread::spawn(move || w.writer_loop())
        };
        let reader = {
            let w = Arc::clone(&w);
            thread::spawn(move || {
                w.reader_scan(0, 1, 0);
                w.post_scan();
                w.finish_sink();
            })
        };
        let executor = {
            let w = Arc::clone(&w);
            thread::spawn(move || {
                w.executor_record(0, 1, 0);
                w.write_node(0, 0, 100, 2);
                w.write_node(0, 1, 101, 3);
                w.wake_stop();
            })
        };
        executor.join().unwrap();
        reader.join().unwrap();
        writer.join().unwrap();
        w.drop_list(0);
        assert_eq!(
            *w.sink.lock().unwrap(),
            vec![vec![10, 11]],
            "one record holding the pre-image"
        );
        assert!(w.wq.lock().unwrap().views.is_empty());
        w.assert_all_freed();
    });
}

/// Step 5b, the central new hazard: the writer reads a view's spine and leaves while the
/// executor concurrently unshares, orphans and drops that same list. The reader scans and
/// drains to the writer, the executor records, rewrites both nodes (unshare plus orphan)
/// and then drops the list (marking first, shared leaves orphaned) while the writer may be
/// mid-read, and the writer checks abort before every leaf. The record still holds the
/// pre-image, the slot stays open until the writer closes it, every leaf is freed exactly
/// once, and the writer performed per-leaf abort checks (RED `abort_checked_once` performs
/// exactly one; RED `writer_reads_after_slot_finished` reads with the slot done).
#[test]
fn loom_view_writer_races_drop_unshare_orphan() {
    view_model(|fault| {
        let w = VWorld::new(fault, 4, &[[0, 1]], 1);
        w.via_writer.store(true, Ordering::Release);
        let writer = {
            let w = Arc::clone(&w);
            thread::spawn(move || w.writer_loop())
        };
        let reader = {
            let w = Arc::clone(&w);
            thread::spawn(move || {
                w.reader_scan(0, 1, 0);
                w.post_scan();
                w.finish_sink();
            })
        };
        let executor = {
            let w = Arc::clone(&w);
            thread::spawn(move || {
                w.executor_record(0, 1, 0);
                w.write_node(0, 0, 100, 2);
                w.write_node(0, 1, 101, 3);
                // Drop (marking first) while the writer may hold the view: shared leaves
                // become orphans of the slot the writer still reads.
                w.drop_list(0);
                w.wake_stop();
            })
        };
        executor.join().unwrap();
        reader.join().unwrap();
        writer.join().unwrap();
        assert_eq!(
            *w.sink.lock().unwrap(),
            vec![vec![10, 11]],
            "one record holding the pre-image"
        );
        assert!(w.wq.lock().unwrap().views.is_empty());
        assert!(
            w.abort_checks.load(Ordering::Acquire) >= 3,
            "the writer checks abort before every leaf"
        );
        w.assert_all_freed();
    });
}

// ---------------------------------------------------------------------------------------
// Over-cap slot token (fix round 4). Models `Shared::try_acquire_slot` / `OverCapSlot::drop`
// with the queue mutex held for the release+notify, and every wait as a 10 ms timeout loop
// that re-checks the predicate, `failed` and `aborted`.
//
// Two single-variable REDs (fix round 5):
// - `overcap_notify_outside_lock` changes only the lock: the release notifies without
//   holding the queue lock. The waiter can miss the wakeup between its predicate test
//   and its wait; loom never fires timeouts (`wait_timeout` is an untimed wait there),
//   so nothing rescues it and loom reports a deadlock.
// - `overcap_untimed_wait` changes only the timeout: every wait becomes a single poll
//   (a zero timeout with no re-check loop) instead of parking. A waiter that arrives
//   while the slot is held gives up instead of acquiring, so the "second producer
//   acquires" assertion fails. (A plain untimed wait could not fail under loom: with
//   the lock ordering intact nothing is ever missed, and loom ignores durations, so
//   the timeout would be unobservable. Poll-once is the only timeout-only change loom
//   can see.)
// ---------------------------------------------------------------------------------------

#[derive(Clone, Copy)]
struct OFault {
    notify_outside_lock: bool,
    untimed_wait: bool,
}

impl OFault {
    fn from_env() -> Self {
        let fault = std::env::var("LOOM_FAULT").unwrap_or_default();
        Self {
            notify_outside_lock: fault == "overcap_notify_outside_lock",
            untimed_wait: fault == "overcap_untimed_wait",
        }
    }
}

struct OShared {
    queue: Mutex<()>,
    wake: loom::sync::Condvar,
    /// Token hand-off from producer to writer: `Some` means a token is queued.
    queued: Mutex<Option<()>>,
    wcv: loom::sync::Condvar,
    over_cap: AtomicUsize,
    failed: AtomicBool,
    aborted: AtomicBool,
    /// Holders currently owning the slot (0 or 1): more than one is a gate violation.
    holders: AtomicUsize,
    fault: OFault,
}

impl OShared {
    fn new(fault: OFault) -> Arc<Self> {
        Arc::new(Self {
            queue: Mutex::new(()),
            wake: loom::sync::Condvar::new(),
            queued: Mutex::new(None),
            wcv: loom::sync::Condvar::new(),
            over_cap: AtomicUsize::new(0),
            failed: AtomicBool::new(false),
            aborted: AtomicBool::new(false),
            holders: AtomicUsize::new(0),
            fault,
        })
    }

    fn is_failed(&self) -> bool {
        self.failed.load(Ordering::Acquire)
    }

    /// Green: non-blocking CAS; `Failed` when failed/aborted, `Busy` otherwise.
    /// Returns 1 for Got (caller becomes the holder), 0 for Busy, -1 for Failed.
    fn try_acquire(&self) -> i8 {
        if self.is_failed() || self.aborted.load(Ordering::Acquire) {
            return -1;
        }
        match self
            .over_cap
            .compare_exchange(0, 1, Ordering::AcqRel, Ordering::Acquire)
        {
            Ok(_) => {
                let prev = self.holders.fetch_add(1, Ordering::AcqRel);
                assert_eq!(prev, 0, "never more than one holder");
                1
            }
            Err(_) => {
                if self.is_failed() || self.aborted.load(Ordering::Acquire) {
                    -1
                } else {
                    0
                }
            }
        }
    }

    fn release_token(&self) {
        let prev = self.holders.fetch_sub(1, Ordering::AcqRel);
        assert_eq!(prev, 1, "the slot is always released exactly once");
        if self.fault.notify_outside_lock {
            // RED: predicate change + notify without the queue lock; the waiter can miss it.
            self.over_cap.fetch_sub(1, Ordering::Release);
            self.wake.notify_all();
        } else {
            // Green: release while holding the queue mutex, then notify there.
            let guard = self.queue.lock().unwrap();
            self.over_cap.fetch_sub(1, Ordering::Release);
            self.wake.notify_all();
            drop(guard);
        }
    }

    /// Green: 10 ms timeout loop that re-checks predicate/failed/aborted. RED
    /// (`untimed_wait`): a single poll with no re-check loop — the waiter gives up
    /// instead of parking, so a waiter that arrives while the slot is held never
    /// acquires it.
    fn wait_not_blocked(&self) -> bool {
        if self.fault.untimed_wait {
            if self.is_failed() || self.aborted.load(Ordering::Acquire) {
                return false;
            }
            return self.over_cap.load(Ordering::Acquire) == 0;
        }
        let mut guard = self.queue.lock().unwrap();
        loop {
            if self.is_failed() || self.aborted.load(Ordering::Acquire) {
                return false;
            }
            if self.over_cap.load(Ordering::Acquire) == 0 {
                return true;
            }
            let timed = self
                .wake
                .wait_timeout(guard, std::time::Duration::from_millis(10))
                .unwrap();
            guard = timed.0;
        }
    }

    fn abort_sink(&self) {
        self.aborted.store(true, Ordering::Release);
        if self.fault.notify_outside_lock {
            self.wake.notify_all();
        } else {
            let guard = self.queue.lock().unwrap();
            self.wake.notify_all();
            drop(guard);
        }
    }

    fn fail(&self) {
        self.failed.store(true, Ordering::Release);
        if self.fault.notify_outside_lock {
            self.wake.notify_all();
        } else {
            let guard = self.queue.lock().unwrap();
            self.wake.notify_all();
            drop(guard);
        }
    }
}

fn overcap_model(f: impl Fn(Arc<OShared>) + Sync + Send + 'static) {
    let fault = OFault::from_env();
    let mut builder = Builder::new();
    builder.preemption_bound = Some(3);
    builder.check(move || f(OShared::new(fault)));
}

/// Producer acquires, hands the token to the writer via the queue, the writer drops it;
/// a second producer waits and must wake when the token drops. No lost wakeup, the slot
/// is always released, never more than one holder. Abort/fail wakes waiters as Failed.
#[test]
fn loom_over_cap_token_no_lost_wakeup_exclusive_release() {
    overcap_model(|shared| {
        // Producer: acquire, hand the token to the writer, done.
        let producer = {
            let shared = Arc::clone(&shared);
            thread::spawn(move || {
                let got = loop {
                    match shared.try_acquire() {
                        1 => break true,
                        0 => {
                            if !shared.wait_not_blocked() {
                                return;
                            }
                        }
                        _ => return,
                    }
                };
                assert!(got, "producer must acquire");
                // Hand-off: queue the token for the writer and wake it.
                {
                    let mut q = shared.queued.lock().unwrap();
                    assert!(q.is_none(), "at most one token queued");
                    *q = Some(());
                }
                shared.wcv.notify_one();
            })
        };
        // Writer: waits for the queued token, drops it (releases the slot).
        let writer = {
            let shared = Arc::clone(&shared);
            thread::spawn(move || {
                let token = loop {
                    let mut q = shared.queued.lock().unwrap();
                    if q.is_some() {
                        break q.take();
                    }
                    if shared.fault.untimed_wait {
                        // RED: poll once instead of parking (zero timeout, no retry):
                        // the writer gives up while the token is still with the
                        // producer, so the hand-off assertion below fails.
                        break None;
                    }
                    // Timeout loop so a missed notify still makes progress (green).
                    let timed = shared
                        .wcv
                        .wait_timeout(q, std::time::Duration::from_millis(10))
                        .unwrap();
                    q = timed.0;
                    if shared.is_failed() || shared.aborted.load(Ordering::Acquire) {
                        return;
                    }
                };
                assert!(token.is_some(), "writer must get the token");
                shared.release_token();
            })
        };
        // Main is a second producer: it must wait while the first token is in flight and
        // acquire only after the writer drops it.
        let mut main_acquired = false;
        loop {
            match shared.try_acquire() {
                1 => {
                    shared.release_token();
                    main_acquired = true;
                    break;
                }
                0 => {
                    if !shared.wait_not_blocked() {
                        break;
                    }
                }
                _ => break,
            }
        }
        producer.join().unwrap();
        writer.join().unwrap();
        assert!(
            main_acquired,
            "the second producer must eventually acquire the slot"
        );
        assert_eq!(
            shared.over_cap.load(Ordering::Acquire),
            0,
            "the slot is always released"
        );
        assert_eq!(
            shared.holders.load(Ordering::Acquire),
            0,
            "no holder remains"
        );
        // Abort/fail path: a waiter observes Failed promptly instead of spinning.
        shared.abort_sink();
        assert!(
            !shared.wait_not_blocked(),
            "abort wakes the waiter with failure"
        );
        shared.fail();
        assert!(
            !shared.wait_not_blocked(),
            "failure wakes the waiter with failure"
        );
    });
}

/// A holder drops its token when an abort lands (RAII on the abort path, like
/// `discard_queued` dropping queued chunks): the slot is always released, never more
/// than one holder, on every interleaving.
#[test]
fn loom_over_cap_abort_drops_token() {
    overcap_model(|shared| {
        // Holder: acquires the free slot, then drops it once the abort is visible.
        let holder = {
            let shared = Arc::clone(&shared);
            thread::spawn(move || {
                if shared.try_acquire() == 1 {
                    while !shared.aborted.load(Ordering::Acquire) {
                        thread::yield_now();
                    }
                    shared.release_token();
                }
            })
        };
        // Wait until the holder owns the slot (it always acquires: nothing aborts or
        // fails before this point), then abort.
        while shared.holders.load(Ordering::Acquire) == 0 {
            thread::yield_now();
        }
        shared.abort_sink();
        holder.join().unwrap();
        assert_eq!(
            shared.over_cap.load(Ordering::Acquire),
            0,
            "the aborted token is released"
        );
        assert_eq!(
            shared.holders.load(Ordering::Acquire),
            0,
            "no holder remains after abort"
        );
    });
}
