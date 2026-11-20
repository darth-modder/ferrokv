//! Concurrent string snapshot traversal. All raw-pointer ownership stays in keyspace.
use crate::StreamedRecord;
use crate::entry::{Claim, EntryPtr};
use crate::list::{self, ListView};
use crate::snapshot_stream::{self, HardWaitHandle};
use crate::table::SnapshotView;
use crate::{BlobFormat, SnapshotSink};
use alloc_acct::{Category, charge, discharge};
use std::collections::VecDeque;
use std::io;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering, fence};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};

const RETIRE_LIMIT: usize = 8 * 1024 * 1024;
/// `snapshot-clone-max-bytes` (shared with the default build): values up to this many bytes
/// are recorded under the sink lock (strings) or cloned before a write (objects); larger
/// ones go through the SNAP_CLAIM path.
pub use crate::DEFAULT_CLONE_MAX_BYTES;
#[cfg(test)]
pub(crate) const DEFAULT_RETIRE_LIMIT: usize = RETIRE_LIMIT;
const READER_SLOT: usize = 2;
/// `wait_output` yields this many times before it starts to sleep, and sleeps at most
/// `MAX_BACKOFF_US` (the queue holds at least a megabyte, which a disk drains in more time).
const SPIN_YIELDS: u32 = 200;
const MAX_BACKOFF_US: u64 = 200;

#[cfg(test)]
struct SyncTimer<'a>(&'a std::sync::atomic::AtomicU64, std::time::Instant);
#[cfg(test)]
impl Drop for SyncTimer<'_> {
    fn drop(&mut self) {
        self.0
            .fetch_max(self.1.elapsed().as_nanos() as u64, Ordering::Relaxed);
    }
}

/// Who calls [`ThreadControl::record_entry`], which decides what a large quicklist does.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Role {
    /// The reader walking the tables: serialises a view of the list outside the claim.
    /// Never pumps (A6).
    Reader,
    /// The executor, before a write: attaches the view and hands it to the reader.
    /// Carries its store's owner so the over-cap gate waits pump only that store's
    /// clones (MED-1).
    Executor(encodings::hashtable::view::Owner),
    /// The reader, for an entry the executor retired: nobody else can touch it, so it is
    /// serialised directly. Never pumps (A6).
    Retired,
}

/// MED-1 / A6: the one place that maps a [`Role`] to the owner whose clones a
/// gate wait may pump. Only the executor carries an owner; the reader and the
/// retired-entry path pass `None` and never pump. This mapping **is** the A6
/// invariant (the thread-name assert in `pump_in_wait` is only a canary), so
/// its unit test pins all three arms.
fn pump_owner_for(role: Role) -> Option<encodings::hashtable::view::Owner> {
    match role {
        Role::Executor(owner) => Some(owner),
        Role::Reader | Role::Retired => None,
    }
}

/// What [`ThreadControl::record_entry`] did.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Recorded {
    /// This call serialised the value.
    ByCaller,
    /// The value was already in the stream, or another thread owns finishing it.
    Visited,
    /// The sink failed or the snapshot was aborted.
    Failed,
}

/// Registers the thread as a waiter on `ThreadControl::wake` for as long as it lives. Create
/// it before the first test of the wait condition.
struct Waiting<'a>(&'a ThreadControl);
impl<'a> Waiting<'a> {
    fn new(control: &'a ThreadControl) -> Self {
        control.waiters.fetch_add(1, Ordering::SeqCst);
        fence(Ordering::SeqCst);
        Self(control)
    }
}
impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0.waiters.fetch_sub(1, Ordering::Release);
    }
}

/// Owns a won SNAP_CLAIM. Finishing marks the value; dropping while armed (a failed sink,
/// or unwinding) clears the claim without marking, so no executor write waits forever.
struct ClaimGuard<'a> {
    control: &'a ThreadControl,
    entry: EntryPtr,
    armed: bool,
}
impl ClaimGuard<'_> {
    /// Marks the value `version := epoch` and clears the claim while the caller still holds
    /// the sink lock, then wakes an executor waiting on this value.
    /// As [`ClaimGuard::finish`] for a claim whose value is not recorded in the sink here (a
    /// spine view, ADR-0008): marks `version := epoch` and clears the claim.
    fn finish_unlocked(mut self, epoch: u32) {
        self.entry.finish_claim(epoch);
        self.armed = false;
        self.control.wake_all();
    }
    fn finish(mut self, epoch: u32, sink: std::sync::MutexGuard<'_, Box<dyn SnapshotSink + Send>>) {
        self.entry.finish_claim(epoch);
        self.armed = false;
        drop(sink);
        self.control.wake_all();
    }
}
impl Drop for ClaimGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.entry.release_claim();
            self.control.wake_all();
        }
    }
}

/// Retired entries taken from the queue but not yet freed. `release_front` frees one;
/// dropping the guard (normally empty, or while unwinding) frees the rest.
struct PendingDrain<'a> {
    control: &'a ThreadControl,
    batch: VecDeque<Retired>,
}
impl PendingDrain<'_> {
    /// Frees the front entry and returns `(retired bytes before, bytes freed)`, taken
    /// from the same read-modify-write that lowers the counter, so the caller can tell
    /// exactly whether this free crossed the limit.
    fn release_front(&mut self) -> Option<(usize, usize)> {
        self.batch.pop_front().map(|item| {
            // Count before the destroy: a broken (non-detaching) retire still
            // reaches this free on the reader, then panics in `destroy`; the
            // RED must observe the same site, not a vacuous "never freed".
            #[cfg(any(test, feature = "test-hooks"))]
            if item.done {
                self.control.freed_done.fetch_add(1, Ordering::Relaxed);
            }
            // SAFETY: the entry is no longer in either table, this reader has finished
            // any serialization, and no other thread is allowed to free retired entries.
            unsafe { item.entry.destroy() };
            // Bumped only after a successful destroy, so a test that trusts this
            // counter alone cannot pass on a panicking free.
            #[cfg(any(test, feature = "test-hooks"))]
            if item.done {
                self.control.freed_done_ok.fetch_add(1, Ordering::Relaxed);
            }
            let prev = self
                .control
                .retired_bytes
                .fetch_sub(item.limit_bytes, Ordering::AcqRel);
            self.control
                .uncharged_bytes
                .fetch_sub(item.bytes - item.limit_bytes, Ordering::Relaxed);
            discharge(Category::SnapshotBuffer, item.bytes);
            (prev, item.limit_bytes)
        })
    }
}
impl Drop for PendingDrain<'_> {
    fn drop(&mut self) {
        while !self.batch.is_empty() {
            self.release_front();
        }
    }
}

/// The retire queue, split at retirement time. An entry already recorded then
/// (`version >= epoch`) can never need serialising again, so it goes to `done`, which the
/// reader can free in O(freed) without waiting for output; the rest wait in `pending`
/// until the reader has visited or serialised them.
#[derive(Default)]
struct RetireQueue {
    pending: VecDeque<Retired>,
    done: VecDeque<Retired>,
    /// Spine views the executor attached (ADR-0008) and the reader has not yet serialised.
    /// I7: a value with `version >= epoch` is in the stream or in here.
    views: VecDeque<ListView>,
    /// Set by the reader when it has made its final drain: a view pushed later is refused and
    /// freed by the pusher.
    closed: bool,
}
impl RetireQueue {
    fn is_empty(&self) -> bool {
        self.pending.is_empty() && self.done.is_empty() && self.views.is_empty()
    }
}

struct Retired {
    entry: EntryPtr,
    /// Bytes held by the entry (the snapshot-buffer account).
    bytes: usize,
    /// Bytes counted against the retire limit: all of `bytes` for a replacement or an entry
    /// that is already recorded, 0 for the pre-image of a deletion (ADR-0007 section 3).
    limit_bytes: usize,
    /// This entry was already recorded when it was retired (it went to `done`).
    done: bool,
    db: u32,
    epoch: u32,
}
// SAFETY: the executor transfers the live entry into this queue after unlinking it
// from the table; the reader is the sole consumer and sole freer. The queued entry
// is immutable until consumed, and all header changes use atomic operations.
unsafe impl Send for Retired {}

/// Shared by the single executor and the single traversal reader. The queue holds
/// ownership of removed entries until the reader serializes and destroys them.
pub struct ThreadControl {
    retired: Mutex<RetireQueue>,
    wake: Condvar,
    /// Threads that are in, or about to enter, a wait on `wake` (see [`Waiting`]).
    waiters: AtomicUsize,
    retired_bytes: AtomicUsize,
    /// Retired snapshot bytes that are not charged against the limit (the pre-images of
    /// uncharged overwrites and deletes), now and at their high-water mark. When maxmemory
    /// eviction lands these must be excluded from the eviction measure, as
    /// `freeMemoryGetNotCountedMemory` excludes the replication buffers.
    uncharged_bytes: AtomicUsize,
    uncharged_peak_bytes: AtomicUsize,
    limit: usize,
    clone_max: usize,
    format: BlobFormat,
    /// M1-1: the one `Run` this control owns, bound by value. `attach_run` sets
    /// it once; a second call is a bug (debug assert plus refusal). The thread
    /// build reads it here, so a caller cannot re-pass a `Run` whose clones are
    /// still open (the M1 reuse hole).
    ///
    /// P4: the run is stored by value (not `Arc<Run>`) and no accessor returns
    /// an owned `Run`/`Arc<Run>`, so `Arc::try_unwrap` cannot recover it.
    run: std::sync::OnceLock<crate::view::Run>,
    /// Test scaffold (M1-4/RED-D): overrides the run id the epoch-bump
    /// predicate counts, so a test can simulate the pre-M1-1 reused-`Run`
    /// shape and reach the `attach_large` belt. Never set in production.
    #[cfg(all(test, feature = "snapshot-thread"))]
    guard_run_override: Mutex<Option<crate::view::RunId>>,
    /// Test scaffold (M3(b)/P2d): suppress the debug-only G11
    /// "attached ⇒ visited" claim assert for this control. The
    /// `start_thread_snapshot_run_bypassing_belt` scaffold deliberately leaves a
    /// marked-but-unvisited table for the reader to claim (G11's exact
    /// forbidden state), which production refuses; suppressing it here lets the
    /// residual live-claim path run under debug (release has no assert). Never
    /// set in production.
    #[cfg(all(test, feature = "snapshot-thread"))]
    g11_bypass: AtomicBool,
    sink: Mutex<Box<dyn SnapshotSink + Send>>,
    /// Over-cap wait/abort handle cloned from the sink at construction, so the reader can
    /// park on `Shared::wake` and `request_abort` can wake it without taking the sink mutex.
    hard_wait: Option<HardWaitHandle>,
    /// Views of this snapshot that are not yet freed (queued, or being serialised).
    open_views: Arc<AtomicUsize>,
    views_attached: AtomicUsize,
    abort: AtomicBool,
    scan_done: AtomicBool,
    reader_exited: AtomicBool,
    /// Set at the top of [`spawn`], before `thread::Builder::spawn`: an attach
    /// (`record_clones`) after this point could race a reader claim (A4).
    spawned: AtomicBool,
    /// Set only once `thread::Builder::spawn` returned `Ok`: a live reader
    /// thread exists. [`abort_without_reader`](Self::abort_without_reader)
    /// refuses afterwards, because setting `scan_done` unconditionally would let
    /// `end_thread_snapshot` free the side arrays under that reader (3-iv).
    reader_started: AtomicBool,
    /// Test hook: when set, the reader parks before scanning its first entry,
    /// so a test can observe a guaranteed traversal phase. Abort and release
    /// both let it proceed.
    #[cfg(any(test, feature = "test-hooks"))]
    reader_gate: AtomicBool,
    #[cfg(any(test, feature = "test-hooks"))]
    reader_gate_parks: AtomicUsize,
    /// A4 gate: `spawn` sets `spawned` and an attach runs its check + attach +
    /// `record_clones` under this one lock, so the two are serialised. It is a
    /// dedicated lock, not the sink mutex, because tests may call `spawn` while
    /// already holding the sink mutex (the no-sink-mutex-while-waiting test).
    attach_gate: Mutex<()>,
    /// Production counters (reset by creating a fresh control at each BGSAVE start).
    /// Test hook: makes the next `drain` panic (reader death outside `catch_unwind`).
    #[cfg(test)]
    pub(crate) inject_drain_panic: AtomicBool,
    /// Test hook for review 3 M1: when armed, the drain sleeps `drain_gap_ms` once, at the
    /// point between choosing an entry and freeing it, and raises `drain_gap_entered`.
    #[cfg(test)]
    pub(crate) freed_recorded: AtomicUsize,
    #[cfg(test)]
    pub(crate) held_removed: AtomicUsize,
    #[cfg(test)]
    pub(crate) drain_gap_armed: AtomicBool,
    #[cfg(test)]
    pub(crate) drain_gap_entered: AtomicBool,
    #[cfg(test)]
    pub(crate) drain_gap_ms: AtomicU64,
    /// Test hook for review 4: as the drain-gap hook, but it sleeps just before the drain
    /// takes the queues, so the test can retire entries while the drain is about to start.
    #[cfg(test)]
    pub(crate) drain_take_armed: AtomicBool,
    #[cfg(test)]
    pub(crate) drain_take_entered: AtomicBool,
    #[cfg(test)]
    pub(crate) drain_take_ms: AtomicU64,
    sync_records: AtomicU64,
    limit_waits: AtomicU64,
    limit_wait_max_us: AtomicU64,
    retired_peak_bytes: AtomicUsize,
    /// Test hook (T2 rule 5): a `done` entry **reached** the reader's free site,
    /// in [`PendingDrain::release_front`]; counts before the destroy so a broken
    /// detach still shows the reader reached the free and failed there.
    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) freed_done: AtomicUsize,
    /// Test hook (T2 rule 5): a `done` entry was **successfully destroyed** by
    /// the reader. Counts after `destroy`, so this alone proves the free ran.
    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) freed_done_ok: AtomicUsize,
    /// Test hook (T11/I13): an unvisited large collection was retired pending,
    /// counted in `Db::remove_entry`/`Db::swap_entry`.
    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) pending_large_retires: AtomicUsize,
    /// Test hook (H1): a marked-but-unvisited table reached `remove_entry`'s
    /// backstop (the belt) instead of being detached under a reader claim.
    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) marked_unvisited_backstop: AtomicUsize,
    /// Test hook (H1/M1): an epoch bump refused because a clone of this owner
    /// (or another run) was still open (the invariant guard).
    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) orphan_refusals: AtomicUsize,
    /// Test hook (T4): `wait_claim` calls entered.
    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) claim_waits: AtomicUsize,
    /// Test hook (T4): real 1 ms parks in `wait_claim`.
    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) claim_wait_parks: AtomicUsize,
    /// Test hook (T4): real 1 ms parks in `wait_below_limit`.
    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) limit_wait_parks: AtomicUsize,
    /// Test hook (T4): executor-role gate wait calls in `record_entry` (the C5
    /// executor over-cap site). Counts **calls** into the gate wait, not actual
    /// parks (L6: the name is historical; do not read it as a park count).
    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) exec_gate_parks: AtomicUsize,
    /// Test hook (T4/RED): the site whose wait hit the test deadline, set only
    /// when a pumped wait was replaced by the deadline. `None` on a passing
    /// pump.
    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) deadline_hit: Mutex<Option<&'static str>>,
    /// Test hook (T5): the highest `view::open_count()` seen at the entry of
    /// either `abort_and_wait` wait loop. Must be 0 after `abort_all` first.
    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) abort_wait_saw_open: AtomicUsize,
    /// Test hook (L2/T5): the highest `view::run_open(run.id())` seen at the
    /// entry of either `abort_and_wait` wait loop when a run is bound. Must be
    /// 0 for `abort_thread_snapshot_only` (abort the run before the wait).
    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) abort_wait_saw_own_open: AtomicUsize,
    /// Test hook: set while the KSS `emit_view` branch encodes outside the sink lock, so
    /// a test can observe the encode window (and that it holds no sink mutex).
    #[cfg(test)]
    pub(crate) in_kss_encode: AtomicBool,
    /// Longest `record_synchronously` call (sink-lock wait plus the record itself).
    #[cfg(test)]
    pub(crate) max_sync_ns: std::sync::atomic::AtomicU64,
    /// Test hook: `free_recorded` calls that found `done` empty while over the limit
    /// with no freeable bytes in the drain's in-flight batch (the H1 canary: by the
    /// scheme-C invariant `pending` alone stays below the limit, so this state means
    /// the executor waited with nothing freeable anywhere).
    #[cfg(test)]
    pub(crate) starved_frees: AtomicU64,
    /// Test hook: longest `drop(PendingDrain)` inside `free_recorded`, in microseconds.
    /// Entry destroy cost sits inside the executor's `wait_below_limit` (frees happen
    /// before `wake_all`), so this tells a destroy-cost tail apart from a deschedule.
    #[cfg(test)]
    pub(crate) free_max_us: AtomicU64,
    /// Test hook: longest gap between `wait_output` loop iterations, in microseconds.
    /// A descheduled reader shows up here, not in `free_max_us`.
    #[cfg(test)]
    pub(crate) reader_gap_max_us: AtomicU64,
    stop: AtomicBool,
    error: Mutex<Option<String>>,
}

impl ThreadControl {
    pub fn new(sink: Box<dyn SnapshotSink + Send>) -> Arc<Self> {
        Self::with_options(sink, RETIRE_LIMIT, DEFAULT_CLONE_MAX_BYTES)
    }

    /// Like [`ThreadControl::new`] with the `snapshot-clone-max-bytes` threshold.
    pub fn with_clone_max(sink: Box<dyn SnapshotSink + Send>, clone_max: usize) -> Arc<Self> {
        Self::with_options(sink, RETIRE_LIMIT, clone_max)
    }

    /// Like [`ThreadControl::new`] with a custom back-pressure limit (tests use a tiny
    /// one to exercise the scheme-C fallback constantly).
    #[cfg(test)]
    pub(crate) fn with_limit(sink: Box<dyn SnapshotSink + Send>, limit: usize) -> Arc<Self> {
        Self::with_options(sink, limit, DEFAULT_CLONE_MAX_BYTES)
    }

    /// Test hook (3-iv M4): let the server's C5 fixtures lower the retire
    /// limit too, so the over-limit record is KiB instead of MiB while the
    /// same `wait_below_limit`/gate paths park. Never production.
    #[cfg(any(test, feature = "test-hooks"))]
    #[doc(hidden)]
    pub fn with_limit_and_clone_max(
        sink: Box<dyn SnapshotSink + Send>,
        limit: usize,
        clone_max: usize,
    ) -> Arc<Self> {
        Self::with_options(sink, limit, clone_max)
    }

    pub(crate) fn with_options(
        sink: Box<dyn SnapshotSink + Send>,
        limit: usize,
        clone_max: usize,
    ) -> Arc<Self> {
        let format = sink.blob_format();
        // Clamp `snapshot-clone-max-bytes` to at most the hard cap: the small path never
        // takes the over-cap slot, so a small record must always fit.
        let clone_max = clone_max.min(sink.hard_cap());
        let hard_wait = sink.hard_wait_handle();
        encodings::quicklist::reset_orphan_bytes_peak();
        Arc::new(Self {
            limit,
            clone_max,
            format,
            run: std::sync::OnceLock::new(),
            #[cfg(all(test, feature = "snapshot-thread"))]
            guard_run_override: Mutex::new(None),
            #[cfg(all(test, feature = "snapshot-thread"))]
            g11_bypass: AtomicBool::new(false),
            retired: Mutex::new(RetireQueue::default()),
            wake: Condvar::new(),
            waiters: AtomicUsize::new(0),
            retired_bytes: AtomicUsize::new(0),
            uncharged_bytes: AtomicUsize::new(0),
            uncharged_peak_bytes: AtomicUsize::new(0),
            sink: Mutex::new(sink),
            hard_wait,
            open_views: Arc::new(AtomicUsize::new(0)),
            views_attached: AtomicUsize::new(0),
            abort: AtomicBool::new(false),
            scan_done: AtomicBool::new(false),
            reader_exited: AtomicBool::new(false),
            spawned: AtomicBool::new(false),
            reader_started: AtomicBool::new(false),
            #[cfg(any(test, feature = "test-hooks"))]
            reader_gate: AtomicBool::new(false),
            #[cfg(any(test, feature = "test-hooks"))]
            reader_gate_parks: AtomicUsize::new(0),
            attach_gate: Mutex::new(()),
            #[cfg(test)]
            inject_drain_panic: AtomicBool::new(false),
            #[cfg(test)]
            freed_recorded: AtomicUsize::new(0),
            #[cfg(test)]
            held_removed: AtomicUsize::new(0),
            #[cfg(test)]
            drain_gap_armed: AtomicBool::new(false),
            #[cfg(test)]
            drain_gap_entered: AtomicBool::new(false),
            #[cfg(test)]
            drain_gap_ms: AtomicU64::new(0),
            #[cfg(test)]
            drain_take_armed: AtomicBool::new(false),
            #[cfg(test)]
            drain_take_entered: AtomicBool::new(false),
            #[cfg(test)]
            drain_take_ms: AtomicU64::new(0),
            sync_records: AtomicU64::new(0),
            limit_waits: AtomicU64::new(0),
            limit_wait_max_us: AtomicU64::new(0),
            retired_peak_bytes: AtomicUsize::new(0),
            #[cfg(any(test, feature = "test-hooks"))]
            freed_done: AtomicUsize::new(0),
            #[cfg(any(test, feature = "test-hooks"))]
            freed_done_ok: AtomicUsize::new(0),
            #[cfg(any(test, feature = "test-hooks"))]
            pending_large_retires: AtomicUsize::new(0),
            #[cfg(any(test, feature = "test-hooks"))]
            marked_unvisited_backstop: AtomicUsize::new(0),
            #[cfg(any(test, feature = "test-hooks"))]
            orphan_refusals: AtomicUsize::new(0),
            #[cfg(any(test, feature = "test-hooks"))]
            claim_waits: AtomicUsize::new(0),
            #[cfg(any(test, feature = "test-hooks"))]
            claim_wait_parks: AtomicUsize::new(0),
            #[cfg(any(test, feature = "test-hooks"))]
            limit_wait_parks: AtomicUsize::new(0),
            #[cfg(any(test, feature = "test-hooks"))]
            exec_gate_parks: AtomicUsize::new(0),
            #[cfg(any(test, feature = "test-hooks"))]
            deadline_hit: Mutex::new(None),
            #[cfg(any(test, feature = "test-hooks"))]
            abort_wait_saw_open: AtomicUsize::new(0),
            #[cfg(any(test, feature = "test-hooks"))]
            abort_wait_saw_own_open: AtomicUsize::new(0),
            #[cfg(test)]
            max_sync_ns: std::sync::atomic::AtomicU64::new(0),
            #[cfg(test)]
            starved_frees: AtomicU64::new(0),
            #[cfg(test)]
            free_max_us: AtomicU64::new(0),
            #[cfg(test)]
            reader_gap_max_us: AtomicU64::new(0),
            #[cfg(test)]
            in_kss_encode: AtomicBool::new(false),
            stop: AtomicBool::new(false),
            error: Mutex::new(None),
        })
    }

    /// M1-1: bind the one `Run` this control owns, **by value**, once.
    ///
    /// Returns a borrow of the bound run (the first one on a refused second
    /// call). A second call is a bug: `debug_assert!` plus refusal, so the
    /// caller cannot pass a `Run` whose clones are still open to a second
    /// control (the M1 reuse hole). Production mints one `view::new_run()` per
    /// save and attaches it before the reader spawns.
    ///
    /// P4: the run is held by value and only borrowed back. No accessor yields
    /// an owned `Run` or `Arc<Run>`, so the M1 binding cannot be bypassed with
    /// `Arc::try_unwrap` and re-bound to a fresh control:
    ///
    /// ```compile_fail,E0308
    /// use std::sync::Arc;
    /// use keyspace::snapshot_thread::ThreadControl;
    /// use keyspace::Run;
    ///
    /// // P4 RED: `attach_run` returns `&Run`, never an owned `Run`/`Arc<Run>`,
    /// // so a bound run cannot be recovered by value and re-bound.
    /// fn p4(control: &ThreadControl, run: Run) {
    ///     let _ = Arc::try_unwrap(control.attach_run(run));
    /// }
    /// ```
    pub fn attach_run(&self, run: crate::view::Run) -> &crate::view::Run {
        #[cfg(any(test, feature = "test-hooks"))]
        ATTACH_RUN_CALLS.fetch_add(1, Ordering::Relaxed);
        match self.run.set(run) {
            Ok(()) => self.run.get().expect("a run is bound"),
            Err(_) => {
                debug_assert!(
                    false,
                    "ThreadControl::attach_run called twice; the run is bound by value"
                );
                self.run.get().expect("a run is bound")
            }
        }
    }

    /// The run bound by [`ThreadControl::attach_run`], if any.
    pub fn run(&self) -> Option<&crate::view::Run> {
        self.run.get()
    }

    /// The run id the epoch-bump predicate scopes per (owner, run). Normally
    /// the bound run's id; tests may override it (the M1-4 RED-D scaffold).
    pub(crate) fn guard_run_id(&self) -> Option<crate::view::RunId> {
        #[cfg(all(test, feature = "snapshot-thread"))]
        if let Some(id) = *self
            .guard_run_override
            .lock()
            .unwrap_or_else(|e| e.into_inner())
        {
            return Some(id);
        }
        self.run().map(crate::view::Run::id)
    }

    /// Test scaffold (M1-4/RED-D): make the bump predicate count `id` instead
    /// of the bound run's id, simulating the pre-M1-1 reused-`Run` shape.
    #[cfg(all(test, feature = "snapshot-thread"))]
    pub(crate) fn force_guard_run_id(&self, id: crate::view::RunId) {
        *self
            .guard_run_override
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(id);
    }

    /// Test scaffold (M3(b)/P2d): suppress the G11 claim assert for this control.
    /// See `Db::start_thread_snapshot_run_bypassing_belt`; never production.
    #[cfg(all(test, feature = "snapshot-thread"))]
    pub(crate) fn set_g11_bypass_for_test(&self) {
        self.g11_bypass.store(true, Ordering::Relaxed);
    }

    /// Whether the G11 claim assert is suppressed for this control. Always
    /// false outside the P2d test scaffold.
    #[inline]
    fn g11_bypassed(&self) -> bool {
        #[cfg(all(test, feature = "snapshot-thread"))]
        {
            self.g11_bypass.load(Ordering::Relaxed)
        }
        #[cfg(not(all(test, feature = "snapshot-thread")))]
        {
            false
        }
    }

    /// Wakes every waiter without losing the wakeup. Waiters test their condition while
    /// holding the queue mutex and then wait atomically; taking the mutex here orders this
    /// notification after any such test, so it cannot slip into the gap between the
    /// test and the wait. Must not be called with the queue mutex held.
    ///
    /// Nobody is told when nobody waits: a `notify_all` is a futex syscall even with no
    /// sleeper, and the reader calls this once per serialised value.
    // ORDERING: a waiter raises `waiters` (SeqCst) before it tests its condition, and the
    // caller changed the state the condition reads before this call. The SeqCst fence here
    // and the one in `Waiting::new` make it impossible for both sides to miss each other:
    // either this load sees the waiter (and then locks and notifies, as before), or the
    // waiter's later condition test sees the new state and never sleeps.
    fn wake_all(&self) {
        fence(Ordering::SeqCst);
        if self.waiters.load(Ordering::Relaxed) == 0 {
            return;
        }
        drop(self.retired.lock().unwrap_or_else(|e| e.into_inner()));
        self.wake.notify_all();
    }

    pub fn is_aborted(&self) -> bool {
        self.abort.load(Ordering::Acquire)
    }

    pub fn is_scan_done(&self) -> bool {
        self.scan_done.load(Ordering::Acquire)
    }

    /// Test hook: arm or release the reader's pre-scan gate. While armed the
    /// reader cannot finish its scan (it parks before the first entry), so a
    /// kill test's traversal-phase precondition is deterministic. `abort`
    /// also releases it.
    #[cfg(any(test, feature = "test-hooks"))]
    #[doc(hidden)]
    pub fn set_reader_gate(&self, on: bool) {
        self.reader_gate.store(on, Ordering::Release);
    }

    /// Test hook: how many times the reader parked on the pre-scan gate.
    #[cfg(any(test, feature = "test-hooks"))]
    #[doc(hidden)]
    pub fn reader_gate_parks(&self) -> usize {
        self.reader_gate_parks.load(Ordering::Acquire)
    }

    #[cfg(any(test, feature = "test-hooks"))]
    fn wait_reader_gate(&self) {
        if !self.reader_gate.load(Ordering::Acquire) {
            return;
        }
        self.reader_gate_parks.fetch_add(1, Ordering::Relaxed);
        // L3: bound the park so a test whose release never runs fails instead
        // of hanging. The 30 s elapsed bound is what makes it bounded: the
        // test wait deadline is thread-local and never set on the reader
        // thread, so that clause does not fire here. Abort also releases it.
        let end = std::time::Instant::now() + std::time::Duration::from_secs(30);
        while self.reader_gate.load(Ordering::Acquire)
            && !self.is_aborted()
            && !snapshot_stream::test_wait_deadline_passed()
            && std::time::Instant::now() < end
        {
            std::thread::yield_now();
        }
    }

    /// The A4 gate. [`spawn`] sets `spawned` under it and an attach holds it
    /// across its spawned/aborted/failed check, `attach_large`, and the sink's
    /// `record_clones`, so spawn and attach share one critical section. It is
    /// separate from the sink mutex so a caller that already holds the sink
    /// mutex can still call [`spawn`]: the lock order is **gate → sink only**,
    /// never sink → gate (the no-sink-mutex-while-waiting test calls `spawn`
    /// with the sink held).
    pub(crate) fn lock_attach_gate(&self) -> std::sync::MutexGuard<'_, ()> {
        self.attach_gate.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The sink lock, for the `record_clones` call under the A4 gate. Not taken
    /// by `spawn` (it takes [`ThreadControl::lock_attach_gate`] only).
    pub(crate) fn lock_sink(&self) -> std::sync::MutexGuard<'_, Box<dyn SnapshotSink + Send>> {
        self.sink.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Whether [`spawn`] has been entered (A4). Read while holding
    /// [`ThreadControl::lock_attach_gate`] to serialise with `spawn`.
    pub(crate) fn spawned(&self) -> bool {
        self.spawned.load(Ordering::Acquire)
    }

    /// Whether this control's sink can stream clone placeholders. Under the
    /// sink lock, like [`ThreadControl::record_clones`].
    pub(crate) fn supports_clones(&self) -> bool {
        let sink = self.sink.lock().unwrap_or_else(|e| e.into_inner());
        sink.supports_clones()
    }

    /// Test hook (H1): marked-but-unvisited tables that reached the
    /// `remove_entry` backstop.
    #[cfg(any(test, feature = "test-hooks"))]
    #[doc(hidden)]
    pub fn marked_unvisited_backstop(&self) -> usize {
        self.marked_unvisited_backstop.load(Ordering::Acquire)
    }

    /// Count one marked-but-unvisited backstop abort (the `Db::remove_entry`
    /// belt). Comment at the call site explains why it is not the invariant.
    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) fn note_marked_unvisited_backstop(&self) {
        self.marked_unvisited_backstop
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Test hook (H1/M1): epoch bumps refused because a clone of this owner
    /// (or another run) was still open.
    #[cfg(any(test, feature = "test-hooks"))]
    #[doc(hidden)]
    pub fn orphan_refusals(&self) -> usize {
        self.orphan_refusals.load(Ordering::Acquire)
    }

    /// Count one orphan-clone refusal at an epoch bump (the invariant guard).
    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) fn note_orphan_refusal(&self) {
        self.orphan_refusals.fetch_add(1, Ordering::Relaxed);
    }

    /// Test hook (T4): `wait_claim` calls entered.
    #[cfg(any(test, feature = "test-hooks"))]
    #[doc(hidden)]
    pub fn claim_waits(&self) -> usize {
        self.claim_waits.load(Ordering::Acquire)
    }

    /// Test hook (T4): real parks in `wait_claim`.
    #[cfg(any(test, feature = "test-hooks"))]
    #[doc(hidden)]
    pub fn claim_wait_parks(&self) -> usize {
        self.claim_wait_parks.load(Ordering::Acquire)
    }

    /// Test hook (T4): real parks in `wait_below_limit`.
    #[cfg(any(test, feature = "test-hooks"))]
    #[doc(hidden)]
    pub fn limit_wait_parks(&self) -> usize {
        self.limit_wait_parks.load(Ordering::Acquire)
    }

    /// Test hook (T4/L6): executor-role gate wait **calls** (not parks).
    #[cfg(any(test, feature = "test-hooks"))]
    #[doc(hidden)]
    pub fn exec_gate_parks(&self) -> usize {
        self.exec_gate_parks.load(Ordering::Acquire)
    }

    /// Test hook (T4/RED): the site whose wait hit the test deadline, if any.
    #[cfg(any(test, feature = "test-hooks"))]
    #[doc(hidden)]
    pub fn deadline_hit(&self) -> Option<&'static str> {
        *self.deadline_hit.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Test hook (T5): highest `open_count()` seen at an `abort_and_wait` loop
    /// entry.
    #[cfg(any(test, feature = "test-hooks"))]
    #[doc(hidden)]
    pub fn abort_wait_saw_open(&self) -> usize {
        self.abort_wait_saw_open.load(Ordering::Acquire)
    }

    /// Test hook (L2/T5): highest `run_open(run.id())` seen at an
    /// `abort_and_wait` loop entry when a run is bound. `abort_thread_snapshot_only`
    /// aborts the run before the wait, so this is 0.
    #[cfg(any(test, feature = "test-hooks"))]
    #[doc(hidden)]
    pub fn abort_wait_saw_own_open(&self) -> usize {
        self.abort_wait_saw_own_open.load(Ordering::Acquire)
    }

    /// Record the first wait site whose test deadline fired.
    #[cfg(any(test, feature = "test-hooks"))]
    fn note_deadline(&self, site: &'static str) {
        let mut slot = self.deadline_hit.lock().unwrap_or_else(|e| e.into_inner());
        if slot.is_none() {
            *slot = Some(site);
        }
    }

    /// Count an executor-role over-cap gate wait call (T4).
    #[cfg(any(test, feature = "test-hooks"))]
    fn note_exec_gate_wait(&self, pump: Option<encodings::hashtable::view::Owner>) {
        if pump.is_some() {
            self.exec_gate_parks.fetch_add(1, Ordering::Relaxed);
        }
    }
    #[cfg(not(any(test, feature = "test-hooks")))]
    fn note_exec_gate_wait(&self, _pump: Option<encodings::hashtable::view::Owner>) {}

    /// Record an executor gate wait that ended because the test deadline fired.
    #[cfg(any(test, feature = "test-hooks"))]
    fn note_exec_gate_deadline(&self, pump: Option<encodings::hashtable::view::Owner>) {
        if pump.is_some() && snapshot_stream::test_wait_deadline_passed() {
            self.note_deadline("exec_gate");
        }
    }
    #[cfg(not(any(test, feature = "test-hooks")))]
    fn note_exec_gate_deadline(&self, _pump: Option<encodings::hashtable::view::Owner>) {}

    /// Test-hooks (A10a): publish the clone head the writer should expect,
    /// under the sink lock. The thread-build writer cannot read this thread's
    /// registry, so `KvStore::snapshot_pump` refreshes it through the Db's
    /// last control.
    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) fn set_clone_head(&self, head: usize) {
        let sink = self.sink.lock().unwrap_or_else(|e| e.into_inner());
        sink.set_clone_head(head);
    }

    /// Test hook: `done` entries the reader has freed (reached and destroyed).
    #[cfg(any(test, feature = "test-hooks"))]
    #[doc(hidden)]
    pub fn freed_done(&self) -> usize {
        self.freed_done.load(Ordering::Acquire)
    }

    /// Test hook: `done` entries the reader successfully destroyed.
    #[cfg(any(test, feature = "test-hooks"))]
    #[doc(hidden)]
    pub fn freed_done_ok(&self) -> usize {
        self.freed_done_ok.load(Ordering::Acquire)
    }

    /// Test hook (I13/T11): unvisited large collections retired pending.
    #[cfg(any(test, feature = "test-hooks"))]
    #[doc(hidden)]
    pub fn pending_large_retires(&self) -> usize {
        self.pending_large_retires.load(Ordering::Acquire)
    }

    /// Test hook: count one unvisited large collection retired pending.
    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) fn note_pending_large_retire(&self) {
        self.pending_large_retires.fetch_add(1, Ordering::Relaxed);
    }

    /// Test hook: retired bytes currently charged against the retire limit.
    #[cfg(any(test, feature = "test-hooks"))]
    #[doc(hidden)]
    pub fn debug_retired_bytes(&self) -> usize {
        self.retired_bytes.load(Ordering::Acquire)
    }

    /// Test hook: retired bytes not charged against the retire limit.
    #[cfg(any(test, feature = "test-hooks"))]
    #[doc(hidden)]
    pub fn debug_uncharged_bytes(&self) -> usize {
        self.uncharged_bytes.load(Ordering::Acquire)
    }

    /// Test hook: whether `spawn` has been entered (A4 gate state).
    #[cfg(any(test, feature = "test-hooks"))]
    #[doc(hidden)]
    pub fn debug_spawned(&self) -> bool {
        self.spawned.load(Ordering::Acquire)
    }

    pub fn request_abort(&self) {
        self.abort.store(true, Ordering::Release);
        // L2: wake any over-cap waiter promptly without needing the sink mutex. The waiter
        // parks on `Shared::wake` outside the sink lock; setting `Shared::aborted` plus a
        // notify lets it stop even while a big record is still in flight.
        if let Some(hard_wait) = &self.hard_wait {
            hard_wait.abort();
        }
        self.wake_all();
    }

    /// Abort the controlled sink directly. `request_abort` reaches the sink only
    /// through the reader's `finish_sink`, which never runs again once the reader
    /// has exited; in the writer-only phase (scan done, no clone open) that is
    /// exactly the state, and the writer would otherwise commit the pre-flush
    /// dump. `abort_sink` sets the sink's abort flag even after `finish(true)`,
    /// so the writer's `done` handling refuses the rename. Used by the server's
    /// FLUSHALL kill path; idempotent and lock-free with respect to the reader.
    pub fn abort_sink(&self) {
        self.sink
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .abort_sink();
    }

    /// Used before a destructive table operation. The reader acknowledges only after
    /// leaving its current bucket, so the executor can then free the table safely.
    ///
    /// M1(b)/M6: if the reader was never spawned, no thread will ever set
    /// `scan_done`; behave like [`ThreadControl::abort_without_reader`] instead
    /// of waiting forever (that function also aborts the bound run's clones). A
    /// pre-spawn refusal or panic therefore cannot hang `Db::drop`, and
    /// [`spawn`] closes the control the same way when
    /// `thread::Builder::spawn` fails after `spawned` was set.
    ///
    /// A2/T5: this function **never pumps**. Both wait loops below are entered
    /// with no clone of the caller's run open:
    /// - `Db::abort_thread_snapshot` calls `view::abort_all()` first, so
    ///   `open_count() == 0` for everybody;
    /// - `Db::abort_thread_snapshot_only` (`Db::drop`) calls
    ///   `view::abort_run(this control's run)` first, so
    ///   `run_open(run) == 0` for this run (another store's clones on this
    ///   thread are not this wait's concern, Q6/M7);
    /// - the `!spawned` branch calls `abort_without_reader`, which aborts this
    ///   control's run before closing the control.
    ///
    /// Both are pinned by `abort_wait_saw_open` / `abort_wait_saw_own_open`. A
    /// pump here would be the C5 triangle with the reader already aborting.
    pub fn abort_and_wait(&self) {
        if !self.spawned() {
            self.abort_without_reader();
            return;
        }
        self.request_abort();
        let _waiting = Waiting::new(self);
        let mut queue = self.retired.lock().unwrap_or_else(|e| e.into_inner());
        #[cfg(any(test, feature = "test-hooks"))]
        self.abort_wait_saw_open
            .fetch_max(crate::view::open_count(), Ordering::AcqRel);
        #[cfg(any(test, feature = "test-hooks"))]
        if let Some(run) = self.run() {
            self.abort_wait_saw_own_open
                .fetch_max(crate::view::run_open(run.id()), Ordering::AcqRel);
        }
        while !self.is_scan_done() {
            queue = self.wake.wait(queue).unwrap_or_else(|e| e.into_inner());
        }
        // Views handed to the sink's writer (step 5b) are freed by it, or by the sink when it
        // is finished unsuccessfully. The reader would finish the sink only after `stop`, so do
        // it here (idempotent) before waiting for the views; the writer, which may hold one
        // mid-write, sees the abort between two nodes and drops it.
        drop(queue);
        self.finish_sink();
        let mut queue = self.retired.lock().unwrap_or_else(|e| e.into_inner());
        // Never go on (and so never open a new snapshot) while an earlier slot is open: the
        // aborted reader frees its views at its next drain; if it is gone, free the queued
        // ones here but keep waiting for any view the sink's writer still holds (step 5b).
        // The writer sees the abort between two nodes and drops it, which closes the slot;
        // the drop itself does not wake us, so this polls with a 1 ms timeout.
        #[cfg(any(test, feature = "test-hooks"))]
        self.abort_wait_saw_open
            .fetch_max(crate::view::open_count(), Ordering::AcqRel);
        #[cfg(any(test, feature = "test-hooks"))]
        if let Some(run) = self.run() {
            self.abort_wait_saw_own_open
                .fetch_max(crate::view::run_open(run.id()), Ordering::AcqRel);
        }
        while self.open_views.load(Ordering::Acquire) != 0 {
            if self.reader_exited.load(Ordering::Acquire) {
                let views = std::mem::take(&mut queue.views);
                drop(queue);
                drop(views);
                queue = self.retired.lock().unwrap_or_else(|e| e.into_inner());
                if self.open_views.load(Ordering::Acquire) == 0 {
                    break;
                }
            }
            queue = self
                .wake
                .wait_timeout(queue, std::time::Duration::from_millis(1))
                .unwrap_or_else(|e| e.into_inner())
                .0;
        }
    }

    /// Spine views attached so far in this snapshot.
    pub fn views_attached(&self) -> usize {
        self.views_attached.load(Ordering::Relaxed)
    }

    /// Views of this snapshot not yet freed.
    pub fn open_views(&self) -> usize {
        self.open_views.load(Ordering::Acquire)
    }

    /// Hands a view to the reader (I7). `Err` gives it back when the reader has already made
    /// its final drain (the snapshot was aborted or failed): the caller drops it, which frees
    /// the slot and its orphans.
    fn push_view(&self, view: ListView) -> Result<(), ListView> {
        let mut queue = self.retired.lock().unwrap_or_else(|e| e.into_inner());
        if queue.closed {
            return Err(view);
        }
        queue.views.push_back(view);
        fence(Ordering::SeqCst);
        if self.waiters.load(Ordering::Relaxed) != 0 {
            self.wake.notify_all();
        }
        Ok(())
    }

    /// Hands a view to the sink's writer, which streams it from its spine copy (ADR-0008 step
    /// 5b): O(1) under the sink lock, nothing encoded here. The writer drops the view after
    /// writing it, which closes the slot and frees its orphans. A refused view is dropped
    /// here, after the sink lock is released.
    fn emit_view(&self, view: ListView) -> Recorded {
        if self.is_aborted() {
            drop(view);
            return Recorded::Failed;
        }
        // KSS path: the record needs its length up front, so the whole body is encoded.
        // Gate on the over-cap slot and encode outside the sink lock (LOW).
        let is_kss = {
            let sink = self.sink.lock().unwrap_or_else(|e| e.into_inner());
            let is_kss = sink.blob_format() == BlobFormat::Kss;
            let failed = sink.failed();
            drop(sink);
            if failed {
                drop(view);
                self.request_abort();
                return Recorded::Failed;
            }
            is_kss
        };
        if is_kss {
            use crate::snapshot_stream::{Acquire, encode_object_record};
            let est = view.estimated_bytes();
            let (hard_cap, hard_wait) = match &self.hard_wait {
                Some(h) => (h.hard_cap(), Some(h.clone())),
                None => (usize::MAX, None),
            };
            let mut slot = None;
            if est > hard_cap {
                let h = hard_wait.expect("over-cap needs a wait handle");
                loop {
                    if self.is_aborted() {
                        drop(view);
                        return Recorded::Failed;
                    }
                    match h.try_acquire_slot() {
                        Acquire::Got(s) => {
                            slot = Some(s);
                            break;
                        }
                        Acquire::Busy => {
                            // Reader role: never pumps (A6, MED-1).
                            if !h.wait_not_hard_blocked(None) {
                                drop(view);
                                self.request_abort();
                                return Recorded::Failed;
                            }
                            continue;
                        }
                        Acquire::Failed => {
                            drop(view);
                            self.request_abort();
                            return Recorded::Failed;
                        }
                    }
                }
            } else if let Some(h) = &hard_wait
                && h.hard_blocked()
                && !h.wait_not_hard_blocked(None)
            {
                drop(view);
                self.request_abort();
                return Recorded::Failed;
            }
            if self.is_aborted() {
                drop(slot);
                drop(view);
                return Recorded::Failed;
            }
            // Encode outside the sink lock.
            #[cfg(test)]
            self.in_kss_encode.store(true, Ordering::Release);
            let mut body_error: Option<String> = None;
            let encoded =
                encode_object_record(BlobFormat::Kss, view.key(), view.expire(), &mut |out| {
                    if let Err(e) = view.write_body(&mut |piece| {
                        out.extend_from_slice(piece);
                        Ok(())
                    }) {
                        body_error = Some(e.to_string());
                    }
                    view.type_byte()
                });
            #[cfg(test)]
            self.in_kss_encode.store(false, Ordering::Release);
            if let Some(msg) = body_error {
                drop(slot);
                drop(view);
                self.sink
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .abort_sink();
                self.request_abort();
                let _ = msg;
                return Recorded::Failed;
            }
            let db = view.db();
            let key = view.key().to_vec();
            let expire = view.expire();
            drop(view);
            if self.is_aborted() {
                drop(slot);
                self.request_abort();
                return Recorded::Failed;
            }
            let mut sink = self.sink.lock().unwrap_or_else(|e| e.into_inner());
            if sink.failed() || self.is_aborted() {
                drop(sink);
                drop(slot);
                self.request_abort();
                return Recorded::Failed;
            }
            if encoded.len() <= hard_cap {
                drop(slot);
                sink.record_encoded(db, &key, expire, encoded, None);
            } else if slot.is_some() {
                sink.record_encoded(db, &key, expire, encoded, slot);
            } else {
                // Upper-bound estimate missed an over-cap record: gate violation, never park.
                drop(sink);
                self.request_abort();
                return Recorded::Failed;
            }
            if sink.failed() {
                drop(sink);
                self.request_abort();
                return Recorded::Failed;
            }
            drop(sink);
            return Recorded::ByCaller;
        }
        let mut sink = self.sink.lock().unwrap_or_else(|e| e.into_inner());
        if sink.failed() {
            drop(sink);
            drop(view);
            self.request_abort();
            return Recorded::Failed;
        }
        let refused = sink.record_streamed(Box::new(view));
        drop(sink);
        match refused {
            // This is the RDB branch, which never reports `Busy` (a view holds no
            // encoded bytes and takes no slot); a `Busy` here aborts loudly rather
            // than parking under the sink lock or dropping the view silently.
            crate::snapshot_stream::StreamedStatus::Admitted => Recorded::ByCaller,
            crate::snapshot_stream::StreamedStatus::Busy(view) => {
                debug_assert!(false, "RDB streamed views never report Busy");
                drop(view);
                self.request_abort();
                Recorded::Failed
            }
            crate::snapshot_stream::StreamedStatus::Failed(view) => {
                drop(view);
                self.request_abort();
                Recorded::Failed
            }
        }
    }

    /// The large-quicklist branch of `record_entry` (ADR-0008), with the claim held: copy the
    /// spine, open the slot and tag the list, then `finish_claim` (the only thing a Busy
    /// executor waits for).
    fn record_view(
        &self,
        guard: ClaimGuard<'_>,
        entry: EntryPtr,
        db: u32,
        epoch: u32,
        role: Role,
    ) -> Recorded {
        if matches!(role, Role::Reader) {
            let failed = self.sink.lock().unwrap_or_else(|e| e.into_inner()).failed();
            if failed {
                self.request_abort();
                return Recorded::Failed; // the guard releases the claim
            }
        }
        // SAFETY: the claim is ours and the version is below the epoch: the value is frozen
        // and nobody writes it until `finish_claim`.
        let view = unsafe {
            list::attach_view(
                entry.value_ptr(),
                entry.key(),
                entry.expire(),
                db,
                &self.open_views,
            )
        };
        self.views_attached.fetch_add(1, Ordering::Relaxed);
        guard.finish_unlocked(epoch);
        if matches!(role, Role::Reader) {
            return self.emit_view(view);
        }
        // SAFETY: the executor owns the (now visited) list.
        unsafe { list::mark_list(entry.value_ptr()) };
        if let Err(view) = self.push_view(view) {
            drop(view);
        }
        Recorded::ByCaller
    }

    pub fn stop(&self) {
        self.stop.store(true, Ordering::Release);
        self.wake_all();
    }

    /// Close the writer if spawning the reader failed before any view was used.
    ///
    /// H1: first abort the bound run's clones (`abort_run`, owner/run-scoped), so
    /// a control closed without a reader leaves `open_count_for(owner) == 0` and
    /// nothing marked. The crate-internal callers are `spawn`'s failure paths,
    /// `abort_and_wait`'s `!spawned` branch and the in-crate tests (A7); it is
    /// `pub(crate)` (L6) so no external caller has the window between `spawn`
    /// returning `Ok` and the `reader_started` store.
    ///
    /// 3-iv: refuse once a reader thread exists. `spawned` is set before the OS
    /// thread starts (A4), so it cannot distinguish a failed spawn from a live
    /// reader; `reader_started` is set only on `Builder::spawn` returning `Ok`.
    /// Calling this after a successful spawn would set `scan_done` and let
    /// `end_thread_snapshot` free the side arrays under a live reader, so the
    /// call is a no-op there.
    pub(crate) fn abort_without_reader(&self) {
        if self.reader_started.load(Ordering::Acquire) {
            // A live reader owns the side arrays until it exits; refuse.
            return;
        }
        if let Some(run) = self.run() {
            crate::view::abort_run(run.id());
        }
        self.request_abort();
        self.scan_done.store(true, Ordering::Release);
        self.stop();
        self.finish_sink();
    }

    /// The executor waits (and the reader frees recorded entries) at `retired >= limit`.
    pub(crate) fn over_limit(&self) -> bool {
        self.retired_bytes.load(Ordering::Acquire) >= self.limit
    }
    /// Scheme C records an unvisited entry synchronously when retiring it would reach the
    /// limit, i.e. at `retired + bytes >= limit`, deliberately the same comparison as
    /// [`over_limit`](Self::over_limit). The invariant this buys: an unvisited (`pending`)
    /// retire only happens while `retired + bytes < limit`, so `pending` alone stays below
    /// the limit and any state with `retired >= limit` has freeable `done` bytes, either in
    /// `queue.done` (for `free_recorded`) or at the front of the drain's batch (the drain
    /// takes `done` first, so it frees those before it can block on output). With `>`
    /// here, unvisited entries could fill `pending` to exactly the limit, the executor
    /// would wait with nothing `free_recorded` may release, and the wait would last as
    /// long as the disk stall (review 3, H1). `>=` costs at most one extra sync record.
    pub(crate) fn would_exceed_limit(&self, bytes: usize) -> bool {
        self.retired_bytes
            .load(Ordering::Acquire)
            .saturating_add(bytes)
            >= self.limit
    }

    /// The value size above which a value is serialised outside the sink lock under a
    /// SNAP_CLAIM, and above which an object is recorded before a write instead of cloned.
    pub(crate) fn clone_max(&self) -> usize {
        self.clone_max
    }

    /// The caller must hold the root bucket's odd sequence until this returns.
    ///
    /// `charged` says whether the entry counts against the retire limit while it is still
    /// unvisited. A replacement is charged; the pre-image of a deletion is not, because
    /// deleting adds no memory and the reader still has it queued (ADR-0007 section 3).
    /// An entry that is already recorded is always charged: it is freed in O(1) by the
    /// reader and the charge keeps that queue bounded.
    pub(crate) fn retire(&self, entry: EntryPtr, bytes: usize, charged: bool, db: u32, epoch: u32) {
        let mut queue = self.retired.lock().unwrap_or_else(|e| e.into_inner());
        // The executor owns the entry until this call returns, so the version it reads
        // here is final for a recorded entry: only the reader's drain records later.
        let recorded = entry.version() >= epoch;
        let limit_bytes = if recorded || charged { bytes } else { 0 };
        let item = Retired {
            entry,
            bytes,
            limit_bytes,
            done: recorded,
            db,
            epoch,
        };
        if recorded {
            queue.done.push_back(item);
        } else {
            queue.pending.push_back(item);
        }
        charge(Category::SnapshotBuffer, bytes);
        let now = self.retired_bytes.fetch_add(limit_bytes, Ordering::Release) + limit_bytes;
        self.retired_peak_bytes.fetch_max(now, Ordering::Relaxed);
        let uncharged = bytes - limit_bytes;
        if uncharged > 0 {
            let now = self.uncharged_bytes.fetch_add(uncharged, Ordering::Relaxed) + uncharged;
            self.uncharged_peak_bytes.fetch_max(now, Ordering::Relaxed);
        }
        // Only the reader's idle wait needs this, and it tests `queue.is_empty()` under the
        // mutex we hold; skip the syscall when no thread waits (see `wake_all`).
        fence(Ordering::SeqCst);
        if self.waiters.load(Ordering::Relaxed) != 0 {
            self.wake.notify_all();
        }
    }

    /// Scheme C's synchronous hook on a write that sees retire back-pressure.
    /// Reader and executor share one rule for each unvisited value, see
    /// [`ThreadControl::record_entry`], so exactly one of them serialises it.
    pub(crate) fn record_synchronously(
        &self,
        entry: EntryPtr,
        db: u32,
        epoch: u32,
        owner: encodings::hashtable::view::Owner,
    ) {
        #[cfg(test)]
        let started = std::time::Instant::now();
        #[cfg(test)]
        let _timer = SyncTimer(&self.max_sync_ns, started);
        if self.record_entry(entry, db, epoch, Role::Executor(owner)) == Recorded::ByCaller {
            self.sync_records.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Record-before-write for an in-place mutation of an object: when this returns `true`
    /// the pre-image of the value is in the stream (or the value was already visited), so
    /// the caller may mutate it. `false` means the snapshot failed and is being aborted.
    /// Waits only for this one value if the reader is serialising it.
    pub(crate) fn record_for_write(
        &self,
        entry: EntryPtr,
        db: u32,
        epoch: u32,
        owner: encodings::hashtable::view::Owner,
    ) -> bool {
        self.record_entry(entry, db, epoch, Role::Executor(owner)) != Recorded::Failed
    }

    /// Serialises an unvisited value into the sink exactly once (ADR-0007 section 3).
    ///
    /// Whoever gets to an unvisited value first, reader or executor, claims it by a CAS of
    /// SNAP_CLAIM and is then the only thread that may read or serialise its payload. A
    /// thread dereferences a payload (even to size it) only after winning the claim, because
    /// without one the executor could finish the value and mutate it under the reader.
    ///
    /// * Up to `clone_max` bytes the value is copied under the sink lock.
    /// * Above it the claimant serialises into a private buffer outside the lock (so no
    ///   other key waits behind a large value), then appends the finished buffer under the
    ///   lock in one O(1) step.
    ///
    /// Either way the claimant then marks `version := epoch` and clears the claim in one
    /// release CAS. A loser that is the reader skips the value, which its claimant will
    /// finish; a loser that is the executor (`wait_busy`) waits for that one value.
    fn record_entry(&self, entry: EntryPtr, db: u32, epoch: u32, role: Role) -> Recorded {
        let wait_busy = matches!(role, Role::Executor(_));
        // MED-1 / A6: only the executor pumps, and only its own store's clones.
        let pump = pump_owner_for(role);
        loop {
            match entry.try_claim(epoch) {
                Claim::Won => {
                    // G11 native guard (T1): attach marks `version := epoch`
                    // before spawn, so no reader or executor may win a claim on
                    // a marked table. The marker read is atomic (acquire). The
                    // P2d test scaffold deliberately reaches the residual and
                    // suppresses this assert for its control only.
                    debug_assert!(
                        self.g11_bypassed() || !crate::Db::entry_is_marked(entry),
                        "{role:?} won the claim on an attached table"
                    );
                    break;
                }
                Claim::Visited => return Recorded::Visited,
                Claim::Busy if !wait_busy => return Recorded::Visited,
                Claim::Busy => {
                    // The executor's wait pumps its own store's clones; the
                    // reader and retired roles returned `Visited` above.
                    let owner = match pump_owner_for(role) {
                        Some(owner) => owner,
                        None => return Recorded::Visited,
                    };
                    if !self.wait_claim(entry, epoch, owner) {
                        return Recorded::Failed;
                    }
                }
            }
        }
        let guard = ClaimGuard {
            control: self,
            entry,
            armed: true,
        };
        // SAFETY (both branches): the claim is ours and the version is below the epoch, so
        // nobody mutates or finishes the value until we do: an executor write waits on the
        // claim (objects) or replaces the entry (strings, small objects), and only the
        // reader frees retired entries.
        let bytes = entry.allocation_bytes();
        if bytes > self.clone_max
            && !matches!(role, Role::Retired)
            && list::is_quicklist(entry.obj_type(), entry.encoding())
        {
            return self.record_view(guard, entry, db, epoch, role);
        }
        if bytes <= self.clone_max {
            // Small path: `record_raw` is non-blocking (`Busy` while an over-cap
            // record is in flight). Never wait while holding the sink mutex: drop the
            // lock, wait with no lock held, and retry. A token holder needs this same
            // mutex to enqueue, so parking here deadlocks BGSAVE (HIGH).
            use crate::snapshot_stream::SinkRecord;
            loop {
                if self.is_aborted() {
                    return Recorded::Failed;
                }
                let mut sink = self.sink.lock().unwrap_or_else(|e| e.into_inner());
                if sink.failed() {
                    drop(sink);
                    self.request_abort();
                    return Recorded::Failed; // the guard releases the claim
                }
                // SAFETY: as above (the claim is ours until `guard.finish`/`drop`).
                let outcome = sink.record_raw(
                    db,
                    entry.key(),
                    unsafe { entry.value_ref() },
                    entry.expire(),
                );
                match outcome {
                    SinkRecord::Admitted => {
                        guard.finish(epoch, sink);
                        return Recorded::ByCaller;
                    }
                    SinkRecord::Busy => {
                        drop(sink);
                        self.note_exec_gate_wait(pump);
                        match &self.hard_wait {
                            Some(hard_wait) if hard_wait.wait_not_hard_blocked(pump) => continue,
                            _ => {
                                self.note_exec_gate_deadline(pump);
                                // No slot to wait on, or the snapshot failed/aborted:
                                // a `Busy` here is a gate violation, never a retry.
                                self.request_abort();
                                return Recorded::Failed;
                            }
                        }
                    }
                    SinkRecord::Failed => {
                        drop(sink);
                        self.request_abort();
                        return Recorded::Failed;
                    }
                }
            }
        }
        // Large-value path: acquire the over-cap slot only when the record could exceed
        // the cap (upper-bound estimate = value bytes plus framing). Records whose estimate
        // fits never touch the slot; a token acquired for one that turns out to fit is
        // dropped right away (fixes the CRITICAL leak). All waits are outside the sink lock.
        // A `Failed` acquire aborts immediately and is never retried (fixes the busy-spin);
        // RAII drops the token on panic between acquire and enqueue.
        use crate::snapshot_stream::Acquire;
        let hard_cap = self.hard_wait.as_ref().map_or(usize::MAX, |h| h.hard_cap());
        let est = bytes.saturating_add(entry.key().len()).saturating_add(64);
        let mut slot: Option<crate::snapshot_stream::OverCapSlot> = None;
        if est > hard_cap {
            let hard_wait = self
                .hard_wait
                .clone()
                .expect("over-cap needs a wait handle");
            loop {
                if self.is_aborted() {
                    return Recorded::Failed;
                }
                match hard_wait.try_acquire_slot() {
                    Acquire::Got(s) => {
                        slot = Some(s);
                        break;
                    }
                    Acquire::Busy => {
                        self.note_exec_gate_wait(pump);
                        if !hard_wait.wait_not_hard_blocked(pump) {
                            self.note_exec_gate_deadline(pump);
                            self.request_abort();
                            return Recorded::Failed;
                        }
                        continue;
                    }
                    Acquire::Failed => {
                        self.request_abort();
                        return Recorded::Failed;
                    }
                }
            }
        } else if let Some(hard_wait) = &self.hard_wait
            && hard_wait.hard_blocked()
        {
            self.note_exec_gate_wait(pump);
            if !hard_wait.wait_not_hard_blocked(pump) {
                self.note_exec_gate_deadline(pump);
                self.request_abort();
                return Recorded::Failed;
            }
        }
        if self.is_aborted() {
            drop(slot);
            return Recorded::Failed;
        }
        let value = unsafe { entry.value_ref() };
        let encoded =
            crate::snapshot_stream::encode_record(self.format, entry.key(), &value, entry.expire());
        drop(value);
        if self.is_aborted() {
            drop(slot);
            return Recorded::Failed;
        }
        let mut sink = self.sink.lock().unwrap_or_else(|e| e.into_inner());
        if sink.failed() || self.is_aborted() {
            drop(sink);
            drop(slot);
            self.request_abort();
            return Recorded::Failed;
        }
        if encoded.len() > hard_cap {
            if slot.is_none() {
                // Upper-bound estimate missed an over-cap record: gate violation, never park.
                debug_assert!(
                    false,
                    "over-cap encode without a slot: estimate must cover framing"
                );
                drop(sink);
                drop(slot);
                self.request_abort();
                return Recorded::Failed;
            }
            sink.record_encoded(db, entry.key(), entry.expire(), encoded, slot);
        } else {
            drop(slot);
            sink.record_encoded(db, entry.key(), entry.expire(), encoded, None);
        }
        if sink.failed() {
            drop(sink);
            self.request_abort();
            return Recorded::Failed;
        }
        guard.finish(epoch, sink);
        Recorded::ByCaller
    }

    /// Waits until the value another thread claimed is marked or its claim is dropped.
    /// Returns `false` if the snapshot was aborted or the reader is gone meanwhile.
    ///
    /// §B.3: every iteration pumps `owner`'s clones (200 µs) **without** holding
    /// the retire queue lock, then parks 1 ms. A reader can be parked behind the
    /// head clone while holding this value's claim; only an executor pump can
    /// seal it, so without the pump the two wait on each other (C5).
    #[allow(clippy::disallowed_methods)] // FUNNEL: I14 executor wait pump (&mut Db witness).
    fn wait_claim(
        &self,
        entry: EntryPtr,
        epoch: u32,
        owner: encodings::hashtable::view::Owner,
    ) -> bool {
        #[cfg(any(test, feature = "test-hooks"))]
        self.claim_waits.fetch_add(1, Ordering::Relaxed);
        let _waiting = Waiting::new(self);
        let mut queue = self.retired.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if !(entry.is_claimed() && entry.version() < epoch) {
                return true;
            }
            if self.is_aborted() || self.reader_exited.load(Ordering::Acquire) {
                return false;
            }
            #[cfg(any(test, feature = "test-hooks"))]
            if snapshot_stream::test_wait_deadline_passed() {
                self.note_deadline("wait_claim");
                return false;
            }
            // Never pump under the `retired` lock.
            drop(queue);
            // SAFETY: the Executor role is the only caller and it holds `&mut
            // Db` for `owner`.
            unsafe { crate::pump_in_wait(owner) };
            queue = self.retired.lock().unwrap_or_else(|e| e.into_inner());
            if !(entry.is_claimed() && entry.version() < epoch) {
                return true;
            }
            queue = self
                .wake
                .wait_timeout(queue, std::time::Duration::from_millis(1))
                .unwrap_or_else(|e| e.into_inner())
                .0;
            #[cfg(any(test, feature = "test-hooks"))]
            self.claim_wait_parks.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Records the executor wrote itself (scheme C fallback) since the snapshot began.
    pub fn sync_records(&self) -> u64 {
        self.sync_records.load(Ordering::Relaxed)
    }
    /// Times the executor had to block because retired memory was over the limit.
    pub fn limit_waits(&self) -> u64 {
        self.limit_waits.load(Ordering::Relaxed)
    }
    /// Longest single such block, in microseconds.
    pub fn limit_wait_max_us(&self) -> u64 {
        self.limit_wait_max_us.load(Ordering::Relaxed)
    }
    /// High-water mark of retired (not yet freed) entry bytes that are not charged against
    /// the retire limit (`snapshot_uncharged_retired_peak_bytes`).
    pub fn uncharged_retired_peak_bytes(&self) -> usize {
        self.uncharged_peak_bytes.load(Ordering::Relaxed)
    }
    /// High-water mark of retired (not yet freed) entry bytes.
    pub fn retired_peak_bytes(&self) -> usize {
        self.retired_peak_bytes.load(Ordering::Relaxed)
    }

    /// The executor waits only after the bucket sequence has become even, so the
    /// reader can finish the bucket and reclaim enough retired memory to proceed.
    ///
    /// §B.3: every iteration pumps `owner`'s clones (200 µs) with no retire
    /// queue lock held, then parks 1 ms. A reader parked behind the head clone
    /// frees nothing until an executor pump seals it, so the wait needs the
    /// pump (C5 limit shape).
    #[allow(clippy::disallowed_methods)] // FUNNEL: I14 executor wait pump (&mut Db witness).
    pub(crate) fn wait_below_limit(&self, owner: encodings::hashtable::view::Owner) {
        if !self.over_limit() || self.is_aborted() || self.reader_exited.load(Ordering::Acquire) {
            return;
        }
        let started = std::time::Instant::now();
        self.limit_waits.fetch_add(1, Ordering::Relaxed);
        let _waiting = Waiting::new(self);
        let mut queue = self.retired.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if !(self.over_limit()
                && !self.is_aborted()
                && !self.reader_exited.load(Ordering::Acquire))
            {
                break;
            }
            #[cfg(any(test, feature = "test-hooks"))]
            if snapshot_stream::test_wait_deadline_passed() {
                self.note_deadline("wait_below_limit");
                break;
            }
            // Never pump under the `retired` lock.
            drop(queue);
            // SAFETY: the caller is an executor wait site with `&mut Db` for
            // `owner`.
            unsafe { crate::pump_in_wait(owner) };
            queue = self.retired.lock().unwrap_or_else(|e| e.into_inner());
            if !(self.over_limit()
                && !self.is_aborted()
                && !self.reader_exited.load(Ordering::Acquire))
            {
                break;
            }
            queue = self
                .wake
                .wait_timeout(queue, std::time::Duration::from_millis(1))
                .unwrap_or_else(|e| e.into_inner())
                .0;
            #[cfg(any(test, feature = "test-hooks"))]
            self.limit_wait_parks.fetch_add(1, Ordering::Relaxed);
        }
        drop(queue);
        self.limit_wait_max_us
            .fetch_max(started.elapsed().as_micros() as u64, Ordering::Relaxed);
    }

    fn serialize(&self, entry: EntryPtr, db: u32, epoch: u32) {
        self.record_entry(entry, db, epoch, Role::Reader);
    }

    fn serialize_retired(&self, entry: EntryPtr, db: u32, epoch: u32) {
        self.record_entry(entry, db, epoch, Role::Retired);
    }

    /// Frees retired entries whose preimage is already in the stream, without waiting
    /// for the output. `held` is the reader's own not-yet-processed batch; a freed entry
    /// that is in it is removed from it first, so the reader never touches it again.
    /// Unvisited entries stay queued.
    fn free_recorded(&self, held: &mut VecDeque<EntryPtr>) {
        let freed = {
            let mut queue = self.retired.lock().unwrap_or_else(|e| e.into_inner());
            let freed = std::mem::take(&mut queue.done);
            // Starved check, under the retire lock so the `done`-empty and over-limit
            // observations are one atomic snapshot of the queued state. No gate is
            // needed: `free_recorded` runs only on the reader thread, from
            // `wait_output`, and the drain's done loop never calls `wait_output`,
            // so `free_recorded` cannot observe the drain's in-flight done batch.
            // By the scheme-C invariant `pending` alone stays below the limit, so
            // over-limit with an empty `queue.done` means no freeable bytes exist
            // anywhere: an H1 breach.
            #[cfg(test)]
            if freed.is_empty() && self.over_limit() {
                self.starved_frees.fetch_add(1, Ordering::Relaxed);
            }
            // SAFETY (for the destroy that follows in `PendingDrain`): (a) a retired
            // entry was unlinked from both tables inside the odd sequence window of its
            // removal or replacement, so no later validated `collect` can return it.
            // (b) The only pointers the reader still holds are those in `held`; a freed
            // entry is removed from `held` below, on the reader thread, before it is
            // destroyed, and only the reader frees, so no held address is freed and
            // reused (no ABA). (c) `done` holds only entries with `version >= epoch` at
            // retirement, so the preimage is already in the stream and `serialize` would
            // skip them; nothing needs to read them again. (d) The reader remains the
            // sole freer; the executor never touches retired entries. The exactly-once
            // argument (record + mark under the sink lock) is unchanged, including with the drain
            // taking `done` before `pending`: an entry is in exactly one of the queues or the
            // drain's batch, the take is atomic under the retire lock, and this function
            // only frees what is still in `queue.done`.
            #[cfg(test)]
            let held_before = held.len();
            if !held.is_empty() {
                // One pass over `held` however many entries were freed.
                let freed_set: std::collections::HashSet<EntryPtr> =
                    freed.iter().map(|item| item.entry).collect();
                held.retain(|e| !freed_set.contains(e));
            }
            #[cfg(test)]
            {
                self.freed_recorded.fetch_add(freed.len(), Ordering::SeqCst);
                self.held_removed
                    .fetch_add(held_before - held.len(), Ordering::SeqCst);
            }
            freed
        };
        if freed.is_empty() {
            return;
        }
        #[cfg(test)]
        let free_started = std::time::Instant::now();
        drop(PendingDrain {
            control: self,
            batch: freed,
        });
        #[cfg(test)]
        self.free_max_us
            .fetch_max(free_started.elapsed().as_micros() as u64, Ordering::Relaxed);
        self.wake_all();
    }

    fn wait_output(&self, held: &mut VecDeque<EntryPtr>) {
        let (mut spins, mut sleep_us) = (0, 20u64);
        #[cfg(test)]
        let mut prev = std::time::Instant::now();
        loop {
            #[cfg(test)]
            {
                let now = std::time::Instant::now();
                self.reader_gap_max_us.fetch_max(
                    now.duration_since(prev).as_micros() as u64,
                    Ordering::Relaxed,
                );
                prev = now;
            }
            let (failed, backpressured) = {
                let sink = self.sink.lock().unwrap_or_else(|e| e.into_inner());
                (sink.failed(), sink.reader_backpressured())
            };
            if failed {
                self.request_abort();
                return;
            }
            if !backpressured || self.is_aborted() {
                return;
            }
            // The executor may be blocked in `wait_below_limit` until retired bytes fall;
            // free what needs no output so the disk speed cannot hold it up.
            if self.over_limit() {
                self.free_recorded(held);
            }
            // Yield while the writer is likely to catch up within microseconds, then back
            // off to short sleeps: a slow writer (a disk stall, `rdb-key-save-delay`) used to
            // keep this thread at 100% CPU for the whole dump and took a core from the
            // executor (P1-1d Ryzen slow_writer stall, ADR-0008 step 5b).
            if spins < SPIN_YIELDS {
                spins += 1;
                thread::yield_now();
            } else {
                thread::sleep(std::time::Duration::from_micros(sleep_us));
                sleep_us = (sleep_us * 2).min(MAX_BACKOFF_US);
            }
        }
    }

    #[cfg(test)]
    fn run_drain_gap_hook(&self) {
        if self.drain_gap_armed.swap(false, Ordering::SeqCst) {
            self.drain_gap_entered.store(true, Ordering::SeqCst);
            thread::sleep(std::time::Duration::from_millis(
                self.drain_gap_ms.load(Ordering::SeqCst),
            ));
        }
    }

    #[cfg(test)]
    fn run_drain_take_hook(&self) {
        if self.drain_take_armed.swap(false, Ordering::SeqCst) {
            self.drain_take_entered.store(true, Ordering::SeqCst);
            thread::sleep(std::time::Duration::from_millis(
                self.drain_take_ms.load(Ordering::SeqCst),
            ));
        }
    }

    fn drain(&self) {
        #[cfg(test)]
        assert!(
            !self.inject_drain_panic.load(Ordering::SeqCst),
            "injected reader death"
        );
        #[cfg(test)]
        self.run_drain_take_hook();
        // `done` goes first: those entries need no output, so they are freed at the front
        // of the batch before the reader can block on an unvisited one behind them. Taking
        // `pending` first would hide `done` bytes from `free_recorded` while the drain
        // waits on the output (review 4).
        let (views, done, pending) = {
            let mut queue = self.retired.lock().unwrap_or_else(|e| e.into_inner());
            (
                std::mem::take(&mut queue.views),
                std::mem::take(&mut queue.done),
                std::mem::take(&mut queue.pending),
            )
        };
        // Free `done` before any view is serialised: a view encode takes tens of ms for a
        // large list, and an executor in `wait_below_limit` waits for these bytes (review 2b H1).
        let mut done = PendingDrain {
            control: self,
            batch: done,
        };
        while done.batch.front().is_some() {
            if let Some((prev, bytes)) = done.release_front()
                && prev >= self.limit
                && prev - bytes < self.limit
            {
                self.wake_all();
            }
        }
        drop(done);
        // Views next: serialising one frees its slot, so a retired list that shares leaves
        // with it is later destroyed without orphaning them. A panic drops the rest.
        for view in views {
            if self.is_aborted() {
                drop(view);
                continue;
            }
            self.wait_output(&mut VecDeque::new());
            self.emit_view(view);
        }
        let batch = pending;
        // If serialization panics, the guard still owns the unprocessed entries and frees
        // them while unwinding (the reader is dying, so nothing reads them again).
        let mut pending = PendingDrain {
            control: self,
            batch,
        };
        while let Some(item) = pending.batch.front() {
            let (entry, db, epoch) = (item.entry, item.db, item.epoch);
            // Entries that were already recorded need no serialisation, so they must not
            // wait for the output either.
            if entry.version() < epoch && !self.is_aborted() {
                self.wait_output(&mut VecDeque::new());
                if !self.is_aborted() {
                    self.serialize_retired(entry, db, epoch);
                }
            }
            #[cfg(test)]
            self.run_drain_gap_hook();
            // Wake the executor only when this free brought retired bytes under the limit.
            // The decision comes from the counter's own read-modify-write: it sees every
            // earlier retire, so a retire that pushed the total over the limit while the
            // reader was busy destroying the entry cannot be missed (review 3, M1).
            if let Some((prev, bytes)) = pending.release_front()
                && prev >= self.limit
                && prev - bytes < self.limit
            {
                self.wake_all();
            }
        }
        self.wake_all();
    }

    fn fail(&self, error: impl Into<String>) {
        self.request_abort();
        let mut slot = self.error.lock().unwrap_or_else(|e| e.into_inner());
        if slot.is_none() {
            *slot = Some(error.into());
        }
    }

    fn finish_sink(&self) {
        let mut sink = self.sink.lock().unwrap_or_else(|e| e.into_inner());
        let success = !self.is_aborted() && !sink.failed();
        sink.finish(success);
    }
}

impl Drop for ThreadControl {
    fn drop(&mut self) {
        // Normally the reader empties this queue. A reader panic can leave entries
        // here; the last Arc drops only after the reader has exited and every Db has
        // ended access, so this is the final owner cleanup path.
        let queue = self.retired.get_mut().unwrap_or_else(|e| e.into_inner());
        // Slots of views the reader never drained (a panic, or pushed after it left).
        queue.views.clear();
        for item in queue.pending.drain(..).chain(queue.done.drain(..)) {
            // SAFETY: retired entries are absent from both indexes, and the reader
            // thread no longer exists when the final ThreadControl Arc is dropped.
            unsafe { item.entry.destroy() };
            discharge(Category::SnapshotBuffer, item.bytes);
        }
    }
}

/// Runs when the reader thread ends, normally or by unwinding, including a panic in the
/// post-scan drain loop that `catch_unwind` around the scan does not cover. It marks the
/// snapshot failed (so it reports an error), announces scan completion and reader exit,
/// and wakes every waiter, so an executor blocked in `wait_below_limit` is released.
struct ReaderExit(Arc<ThreadControl>);
impl Drop for ReaderExit {
    fn drop(&mut self) {
        let control = &self.0;
        if thread::panicking() {
            control.fail("snapshot traversal panicked");
            // Let the writer see an unsuccessful finish instead of waiting for one.
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                control.finish_sink();
            }));
        }
        // I7: close the queue; a view pushed later is refused and freed by its pusher. The
        // normal path closed it already, a panic leaves views here.
        let views = {
            let mut queue = control.retired.lock().unwrap_or_else(|e| e.into_inner());
            queue.closed = true;
            std::mem::take(&mut queue.views)
        };
        drop(views);
        control.scan_done.store(true, Ordering::Release);
        control.reader_exited.store(true, Ordering::Release);
        control.wake_all();
    }
}

pub struct ThreadDbView {
    pub(crate) db: u32,
    pub(crate) epoch: u32,
    pub(crate) table: SnapshotView,
}

pub struct ThreadHandle {
    control: Arc<ThreadControl>,
    thread: Option<JoinHandle<()>>,
}

impl ThreadHandle {
    pub fn is_scan_done(&self) -> bool {
        self.control.is_scan_done()
    }
    pub fn is_finished(&self) -> bool {
        self.thread.as_ref().is_some_and(JoinHandle::is_finished)
    }
    pub fn is_aborted(&self) -> bool {
        self.control.is_aborted()
    }
    pub fn control(&self) -> &Arc<ThreadControl> {
        &self.control
    }
    pub fn stop(&self) {
        self.control.stop();
    }
    pub fn join(mut self) -> io::Result<()> {
        let thread = self.thread.take().expect("snapshot thread");
        thread
            .join()
            .map_err(|_| io::Error::other("snapshot traversal panicked"))?;
        if let Some(error) = self
            .control
            .error
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            Err(io::Error::other(error))
        } else if self.control.is_aborted() {
            Err(io::Error::other("snapshot traversal aborted"))
        } else {
            Ok(())
        }
    }
}

impl Drop for ThreadHandle {
    fn drop(&mut self) {
        if let Some(thread) = self.thread.take() {
            self.control.request_abort();
            self.control.stop();
            let _ = thread.join();
        }
    }
}

#[cfg(any(test, feature = "test-hooks"))]
static ATTACH_RUN_CALLS: AtomicUsize = AtomicUsize::new(0);

/// Test hook (3-iv): how many times [`ThreadControl::attach_run`] was called in
/// this process. The server asserts one per save.
#[cfg(any(test, feature = "test-hooks"))]
#[doc(hidden)]
pub fn debug_attach_run_calls() -> usize {
    ATTACH_RUN_CALLS.load(Ordering::Relaxed)
}

#[cfg(any(test, feature = "test-hooks"))]
thread_local! {
    /// M6: make the next `spawn` on this thread fail before the OS thread runs,
    /// so a test can exercise the failed-spawn `Db::drop` path.
    static FAIL_NEXT_SPAWN: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

// Test hook (B1): arm the reader gate on the next [`spawn`] on this thread, so
// a test can start a save and observe a traversal phase that cannot complete
// until the test releases it. Consumed by `spawn`, so it cannot leak to a
// later save.
#[cfg(any(test, feature = "test-hooks"))]
thread_local! {
    static GATE_NEXT_READER: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Test hook (B1): park the next reader before its first scan entry.
#[cfg(any(test, feature = "test-hooks"))]
#[doc(hidden)]
pub fn gate_next_reader() {
    GATE_NEXT_READER.with(|cell| cell.set(true));
}

/// Test hook (M6): the next [`spawn`] on this thread fails like
/// `thread::Builder::spawn` returning `Err`.
#[cfg(any(test, feature = "test-hooks"))]
#[doc(hidden)]
pub fn fail_next_spawn() {
    FAIL_NEXT_SPAWN.with(|f| f.set(true));
}

#[cfg(any(test, feature = "test-hooks"))]
fn take_fail_next_spawn() -> bool {
    FAIL_NEXT_SPAWN.with(|f| f.replace(false))
}

#[cfg(not(any(test, feature = "test-hooks")))]
fn take_fail_next_spawn() -> bool {
    false
}

pub fn spawn(
    views: Vec<ThreadDbView>,
    control: Arc<ThreadControl>,
    cpu: Option<usize>,
) -> io::Result<ThreadHandle> {
    // A4: refuse any attach after this point, before the OS thread exists. The
    // store happens under the attach gate, the same critical section an attach
    // holds across its check and `record_clones`, so the two are serialised.
    {
        let _gate = control.lock_attach_gate();
        control.spawned.store(true, Ordering::Release);
    }
    #[cfg(any(test, feature = "test-hooks"))]
    if GATE_NEXT_READER.with(std::cell::Cell::take) {
        control.set_reader_gate(true);
    }
    // M6: `spawned` is already true, so a failure here must not leave
    // `abort_and_wait` waiting for a reader that never started. L1:
    // `abort_without_reader` aborts this control's run's clones first, so a
    // failed spawn leaves `open_count_for(owner) == 0` and nothing marked, then
    // closes the control exactly as a pre-spawn refusal would.
    if take_fail_next_spawn() {
        control.abort_without_reader();
        return Err(io::Error::other("injected snapshot thread spawn failure"));
    }
    let reader_control = Arc::clone(&control);
    let spawned = thread::Builder::new()
        .name("snapshot-traversal".into())
        .spawn(move || {
            alloc_acct::set_thread_slot(READER_SLOT);
            let _exit = ReaderExit(Arc::clone(&reader_control));
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                if let Some(cpu) = cpu {
                    snapshot_stream::pin_writer(cpu)?;
                }
                #[cfg(any(test, feature = "test-hooks"))]
                reader_control.wait_reader_gate();
                for view in &views {
                    for table in 0..2 {
                        let len = view.table.len(table);
                        if len == 0 {
                            continue;
                        }
                        let mut cursor = 0;
                        loop {
                            if reader_control.is_aborted() {
                                return Ok(());
                            }
                            let entries = view.table.collect(table, cursor & (len - 1));
                            let mut held: VecDeque<EntryPtr> = entries.into();
                            while let Some(&entry) = held.front() {
                                if entry.version() >= view.epoch {
                                    held.pop_front();
                                    continue;
                                }
                                reader_control.wait_output(&mut held);
                                if reader_control.is_aborted() {
                                    break;
                                }
                                // The wait may have freed recorded entries from `held`; the
                                // front is still unrecorded work only if it is unchanged.
                                if held.front() == Some(&entry) {
                                    reader_control.serialize(entry, view.db, view.epoch);
                                    held.pop_front();
                                }
                            }
                            reader_control.drain();
                            cursor = SnapshotView::next_cursor(cursor, len - 1);
                            if cursor == 0 {
                                break;
                            }
                        }
                    }
                }
                Ok::<(), io::Error>(())
            }));
            match result {
                Ok(Ok(())) => {}
                Ok(Err(error)) => reader_control.fail(error.to_string()),
                Err(_) => reader_control.fail("snapshot traversal panicked"),
            }
            reader_control.scan_done.store(true, Ordering::Release);
            reader_control.wake_all();
            while !reader_control.stop.load(Ordering::Acquire) {
                reader_control.drain();
                let _waiting = Waiting::new(&reader_control);
                let queue = reader_control
                    .retired
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                if !reader_control.stop.load(Ordering::Acquire) && queue.is_empty() {
                    drop(
                        reader_control
                            .wake
                            .wait(queue)
                            .unwrap_or_else(|e| e.into_inner()),
                    );
                }
            }
            // I7: leave only when a final drain found the queue and `views` empty, and close
            // the queue in the same critical section, so a late view is refused, never lost.
            loop {
                reader_control.drain();
                let mut queue = reader_control
                    .retired
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                if queue.is_empty() {
                    queue.closed = true;
                    break;
                }
            }
            reader_control.finish_sink();
        });
    // M6: `Builder::spawn` failed after `spawned = true`. L1:
    // `abort_without_reader` aborts this control's run's clones first, then
    // closes the control so `abort_and_wait` never waits for a reader that never
    // started.
    let thread = match spawned {
        Ok(thread) => thread,
        Err(error) => {
            control.abort_without_reader();
            return Err(error);
        }
    };
    // A live reader exists: `abort_without_reader` now refuses (3-iv).
    control.reader_started.store(true, Ordering::Release);
    Ok(ThreadHandle {
        control,
        thread: Some(thread),
    })
}

#[cfg(test)]
mod role_tests {
    use super::*;

    /// L2 / MED-1 / A6: the role→pump-owner mapping is the invariant behind the
    /// `Option<Owner>` plumbing. Only the executor pumps, and only its own
    /// store's clones; the reader and retired paths pass `None`.
    ///
    /// Guard: map `Role::Reader` (or `Retired`) to `Some(owner)` and this test
    /// fails — that is the regression the renamed `snapshot_traversal_thread_is_refused`
    /// cannot see, because it only exercises the thread-name canary.
    #[test]
    fn only_the_executor_maps_to_a_pump_owner() {
        let owner = encodings::hashtable::view::new_owner();
        assert_eq!(
            pump_owner_for(Role::Reader),
            None,
            "the reader must never pump"
        );
        assert_eq!(
            pump_owner_for(Role::Retired),
            None,
            "the retired-entry path must never pump"
        );
        assert_eq!(
            pump_owner_for(Role::Executor(owner)),
            Some(owner),
            "the executor pumps its own store's clones"
        );
    }
}

#[cfg(test)]
mod view_abort_tests;
#[cfg(test)]
mod writer_view_tests;
