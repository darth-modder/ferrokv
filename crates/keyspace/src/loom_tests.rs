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
