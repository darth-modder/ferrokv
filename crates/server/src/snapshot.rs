// Copyright (c) 2006-2020, Redis Ltd. All rights reserved.
// Copyright (c) 2024-present, Valkey contributors. All rights reserved.
use super::*;
use keyspace::SnapshotSink;
use keyspace::snapshot_stream::StreamHandle;
#[cfg(not(feature = "snapshot-thread"))]
use keyspace::snapshot_stream::writer_rdb;
#[cfg(all(feature = "snapshot-thread", not(test)))]
use keyspace::snapshot_stream::writer_rdb_thread;
#[cfg(all(test, feature = "snapshot-thread"))]
use keyspace::snapshot_stream::writer_rdb_thread_capped;
#[cfg(feature = "snapshot-thread")]
use keyspace::snapshot_thread::{self, ThreadControl, ThreadHandle};
#[cfg(not(feature = "snapshot-thread"))]
use keyspace::{Record, ValueRef};
use std::cell::{Cell, RefCell};
use std::rc::Rc;

/// ADR-0010 (c) 3-iv M1: the production precondition (`start_bgsave` starts
/// every Db, then spawns the reader, with nothing in between) is pinned by an
/// event log. Test-only: `start_bgsave` runs on the test thread, so a
/// thread-local keeps parallel libtest cases from seeing each other's events.
#[cfg(all(test, feature = "snapshot-thread"))]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum SpawnOrderEvent {
    DbStart(u32),
    Spawn,
}

#[cfg(all(test, feature = "snapshot-thread"))]
thread_local! {
    pub(super) static SPAWN_ORDER: RefCell<Vec<SpawnOrderEvent>> =
        const { RefCell::new(Vec::new()) };
}

#[cfg(all(test, feature = "snapshot-thread"))]
fn record_spawn_order(event: SpawnOrderEvent) {
    SPAWN_ORDER.with(|events| events.borrow_mut().push(event));
}

/// ADR-0010 (c) 3-iv L6: one lock for every thread-build server test module.
/// `ATTACH_RUN_CALLS` (keyspace) and the clone/bio counters are process-global,
/// so `thread_clone_server_tests` and `thread_c5_server_tests` must not run
/// concurrently under `cargo test` (nextest's process-per-test hides this).
#[cfg(all(test, feature = "snapshot-thread"))]
pub(super) static SERVER_TEST_SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// ADR-0010 (c) 4e-2i fix1: `WRITER_TEST_BYTES_PER_SEC` is process-global, set
/// by the G9 CONFIG test (`config.rs`) and by the snapshot throttle tests. They
/// share this one lock so a single-process `cargo test` cannot interleave a
/// rate write with another test's timed save.
#[cfg(all(test, feature = "gate-g9-throttle"))]
pub(crate) static G9_TEST_SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// ADR-0010 (c) 2b / 3-iv: production clone attach is ON, in both builds. The
/// wait-loop pumps (`wait_not_hard_blocked`, `DEBUG SLEEP`, the tick) and the
/// synchronous SAVE keep an attached clone live, so no deadlocking path is
/// reachable. The thread build attaches its large hash/set tables too (3-iv).
/// The operator rollback is `snapshot-clone-attach no`; only tests set
/// `Server.clone_attach` explicitly (to drive both modes).
pub(super) const CLONE_ATTACH_DEFAULT: bool = true;

pub(super) struct SnapshotRun {
    sink: Rc<RefCell<Box<dyn SnapshotSink>>>,
    cancelled: Rc<Cell<bool>>,
    handle: Option<StreamHandle>,
    /// The run owning every clone attached by this save (one `Run` spans all
    /// Dbs). `None` when this save did not attach, and always `None` in the
    /// thread build: there the control holds the run by value (read it through
    /// [`SnapshotRun::run_ref`]).
    run: Option<keyspace::Run>,
    /// RAII resize-policy hold for the whole run, released with it on every
    /// end path.
    #[allow(dead_code)] // Held only for its `Drop`.
    policy_hold: Option<keyspace::PolicyHold>,
    dbs: Vec<u32>,
    next_db: usize,
    started: Instant,
    pub(super) traversal_done: bool,
    /// Set when FLUSHALL, FLUSHDB or SWAPDB aborted this run: the analogue of Valkey killing
    /// the BGSAVE child with SIGUSR1, which does not change `rdb_last_bgsave_status`.
    killed: bool,
    changes_at_start: u64,
    total: usize,
    /// Wall time spent inside traversal slices, for the progress floor. This
    /// also receives tick and wait pump time (the duty accumulator); it is NOT
    /// the value exposed as `snapshot_traversal_us` (see `traversal_slice_ns`).
    traversal_ns: u64,
    /// Wall time spent ONLY in the default-build traversal slice loop (the
    /// `snapshot_step_slice_forced` calls). It holds no tick pump time; one
    /// exception: a large quicklist view attach that gets `Busy` inside a slice
    /// waits via `wait_sink_pumping` -> `view::pump(Wait)`, so that wait pump is
    /// counted here and in the pump total (hash traversal never pumps inside a
    /// slice, so the hash-only G15(d) cell is unaffected). This is
    /// the value frozen into `snapshot_last_traversal_us` and exposed as
    /// `snapshot_traversal_us` (fix2 H-A); it stays 0 in the thread build,
    /// whose reader thread does the traversal.
    traversal_slice_ns: u64,
    #[cfg(feature = "snapshot-thread")]
    thread: Option<ThreadHandle>,
}

impl SnapshotRun {
    /// The run this save owns: read through the thread control in the thread
    /// build (the control holds it by value), else from the default-build slot.
    fn run_ref(&self) -> Option<&keyspace::Run> {
        #[cfg(feature = "snapshot-thread")]
        if let Some(run) = self
            .thread
            .as_ref()
            .and_then(|thread| thread.control().run())
        {
            return Some(run);
        }
        self.run.as_ref()
    }
    /// Abort every clone of this run (no-op when it never attached). Called on
    /// every end path **before** `sink.finish(false)` and before any pump on
    /// the failing tick (Opus item 1).
    fn abort_clones(&self) {
        if let Some(run) = self.run_ref() {
            keyspace::abort_run(run.id());
        }
    }
    /// L1: the writer stopped on an error. In the thread build the dummy
    /// `sink` is not a failure channel, so every failure check must also read
    /// the writer handle's shared failure flag (the control's real sink sets
    /// it, and a finished writer that returned `Err` leaves it set).
    fn writer_failed(&self) -> bool {
        self.handle.as_ref().is_some_and(StreamHandle::failed)
    }
    /// A snapshot of the run's charge counters that outlives it (tests).
    #[cfg(test)]
    fn run_counters(&self) -> Option<keyspace::RunCounters> {
        self.run_ref().map(keyspace::Run::counters)
    }
}

/// Covers unwinds and any end path that forgets the explicit abort: a dropped
/// run leaves no clone open (M3). `abort_run` is idempotent, and `Drop` does
/// not touch the sink or the `PolicyHold`, so an explicit end path never
/// double-finishes the writer or double-releases the hold.
impl Drop for SnapshotRun {
    fn drop(&mut self) {
        self.abort_clones();
    }
}

/// Latch `snapshot_clone_done_us` the first time a tick sees this run's
/// open-clone count at 0 after at least one clone attached (H1). `run_open` is
/// O(1) (the view maintains per-run counts), so the per-tick check is cheap.
///
/// The window starts at `run.started`, which is set AFTER the attach burst
/// (and, in the thread build, after the reader spawned). It therefore measures
/// the clone window after the attach burst, not the attach cost itself; that
/// cost is `snapshot_last_attach_us`.
///
/// ADR-0010 (c) 4b fix1b: the same latch records `snapshot_pump_us`, so the G15
/// duty numerator and denominator are read at one instant (`pump_us_at_done`
/// next to `done_us`). The pump total is relaxed per-run state; no other store
/// orders it against `done_us`.
fn latch_clone_done(
    run: &SnapshotRun,
    attached: u64,
    done_us: &mut u64,
    pump_us_at_done: &mut u64,
    done_set: &mut bool,
) {
    if *done_set || attached == 0 {
        return;
    }
    let Some(open) = run.run_ref().map(|r| keyspace::run_open(r.id())) else {
        return;
    };
    if open == 0 {
        // fix2 LOW: latch at least 1 us so a clone window that completes
        // within the same microsecond is still a valid (non-zero) denominator.
        *done_us = (run.started.elapsed().as_micros() as u64).max(1);
        *pump_us_at_done = keyspace::snapshot_metrics().pump_total_ns / 1_000;
        *done_set = true;
    }
}

/// Latch `snapshot_traversal_done_us` when the default-build traversal
/// finishes (ADR-0010 (c) 4b fix1b). The thread build never calls it: its
/// traversal runs on the reader thread, so the field stays 0.
#[cfg(not(feature = "snapshot-thread"))]
fn latch_traversal_done(run: &SnapshotRun, done_us: &mut u64) {
    if *done_us == 0 {
        *done_us = run.started.elapsed().as_micros() as u64;
    }
}

/// Test-only window: armed by a tail test to fail the writer **after** the
/// tick's post-pump failure check (so the failure lands between that check and
/// the end block). The hook waits on the real writer state, never a sleep, so
/// the M3 race is exact. It pumps while it waits: a writer that already drained
/// its inbox only reaches the lying item once the executor produces one, and
/// an executor wait without a pump is the A3 hang. Only the default build is
/// instrumented.
#[cfg(all(test, not(feature = "snapshot-thread")))]
static END_BLOCK_WINDOW: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
#[cfg(all(test, not(feature = "snapshot-thread")))]
fn end_block_window(run: &SnapshotRun, store: &mut keyspace::KvStore) {
    if !END_BLOCK_WINDOW.swap(false, std::sync::atomic::Ordering::AcqRel) {
        return;
    }
    keyspace::snapshot_stream::set_clone_item_count_lie(1);
    let counters = run.run.as_ref().map(keyspace::Run::counters);
    let end = Instant::now() + Duration::from_secs(60);
    while !run.handle.as_ref().is_some_and(StreamHandle::is_finished) {
        assert!(
            Instant::now() < end,
            "the writer did not fail inside the end-block window"
        );
        // Single copy steps until the run holds about two items of unwritten
        // bytes, then no more pumping: the writer always has an item to fail
        // on, and since only a pump copies, the clone cannot seal meanwhile.
        let unwritten = counters
            .as_ref()
            .map_or(0, |c| c.bytes().saturating_sub(c.pin()));
        if unwritten < 128 * 1024 {
            let _ = store.snapshot_pump(Instant::now());
        }
        std::thread::yield_now();
    }
    assert!(
        run.run
            .as_ref()
            .is_some_and(|r| keyspace::run_open(r.id()) > 0),
        "the end-block window must hold an open clone"
    );
}

/// More buckets than any table has: the slice deadline, not a bucket count, ends a slice.
const SLICE_BUCKETS: usize = usize::MAX;
/// A busy event-loop iteration runs at most this many slices (each at most `snapshot-slice-us`).
const MAX_SLICES_PER_TICK: usize = 4;

/// Test-only hook for a writer-only kill test: arm before `start_bgsave` to park
/// the writer before it consumes any queued chunk. It is armed while the queue
/// is still empty (the reader starts after the writer exists), so no chunk can
/// be consumed first; the test reaches the writer-only phase deterministically.
/// The test releases it through the run's `StreamHandle`. Never armed in
/// production builds.
#[cfg(test)]
static HOLD_NEXT_BGSAVE_CHUNKS: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
#[cfg(test)]
fn hold_next_bgsave_chunks() -> bool {
    HOLD_NEXT_BGSAVE_CHUNKS.swap(false, std::sync::atomic::Ordering::AcqRel)
}

/// Test-only hook for a SAVE-while-held test: when armed, the next default-build BGSAVE
/// holds its writer inside the first view and stashes a wait handle the test can release
/// from another thread. Never armed in production builds.
#[cfg(all(test, not(feature = "snapshot-thread")))]
static HOLD_NEXT_BGSAVE_WRITER: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
#[cfg(all(test, not(feature = "snapshot-thread")))]
static HELD_WRITER_HANDLE: std::sync::Mutex<Option<keyspace::snapshot_stream::HardWaitHandle>> =
    std::sync::Mutex::new(None);
#[cfg(all(test, not(feature = "snapshot-thread")))]
fn hold_next_bgsave_writer() -> bool {
    HOLD_NEXT_BGSAVE_WRITER.swap(false, std::sync::atomic::Ordering::AcqRel)
}
#[cfg(all(test, not(feature = "snapshot-thread")))]
fn held_writer_handle()
-> std::sync::MutexGuard<'static, Option<keyspace::snapshot_stream::HardWaitHandle>> {
    HELD_WRITER_HANDLE.lock().unwrap_or_else(|e| e.into_inner())
}

/// Test-only: set by a tick pump that ran while a clone was open, so the
/// `save_rdb` completion test can prove the clones were live during the save
/// (not only present in the finished dump).
#[cfg(all(test, not(feature = "snapshot-thread")))]
static TICK_PUMP_SAW_CLONE: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
#[cfg(all(test, not(feature = "snapshot-thread")))]
fn reset_tick_pump_saw_clone() {
    TICK_PUMP_SAW_CLONE.store(false, std::sync::atomic::Ordering::Release);
}
#[cfg(all(test, not(feature = "snapshot-thread")))]
fn tick_pump_saw_clone() -> bool {
    TICK_PUMP_SAW_CLONE.load(std::sync::atomic::Ordering::Acquire)
}

#[cfg(feature = "snapshot-thread")]
fn counters_of(control: &ThreadControl) -> [u64; 5] {
    [
        control.sync_records(),
        control.limit_waits(),
        control.limit_wait_max_us(),
        control.retired_peak_bytes() as u64,
        control.uncharged_retired_peak_bytes() as u64,
    ]
}

/// The progress floor: true while less than `pct` percent of the elapsed time went to traversal.
pub(super) fn floor_due(traversal_ns: u64, elapsed_ns: u64, pct: u64) -> bool {
    u128::from(traversal_ns) * 100 < u128::from(elapsed_ns) * u128::from(pct)
}

/// ADR §2.5(a) Q1(b) (4c-A O3): the busy-tick pump budget.
///
/// `budget = max(slice, min(deficit, max(cap, min(ceiling, k*T_last))))`,
/// `k = pct/(100-pct)`. `pct >= 100` makes `k*T_last` saturate, so the ceiling
/// binds; `pct == 0` gives `k*T_last = 0`.
///
/// Proof obligation (also covered by `short_iteration_budget_unchanged`): when
/// `k*T_last <= cap`, `max(cap, min(ceiling, k*T_last)) == cap`, so the result
/// is `max(slice, min(deficit, cap))`, identical to the pre-4c
/// `max(slice, deficit).min(max(cap, slice))` for every `slice` and `cap`
/// (including `cap < slice`).
pub(super) fn pump_budget_us(
    slice_us: u64,
    cap_us: u64,
    ceiling_us: u64,
    pct: u64,
    deficit_us: u64,
    t_last_us: u64,
) -> u64 {
    let k_t = if pct >= 100 {
        u64::MAX
    } else {
        let numerator = u128::from(t_last_us) * u128::from(pct);
        let denominator = u128::from(100 - pct);
        u64::try_from(numerator / denominator).unwrap_or(u64::MAX)
    };
    slice_us.max(deficit_us.min(cap_us.max(ceiling_us.min(k_t))))
}

/// The single sanctioned server attach call. The `disallowed_methods` allow is
/// scoped to this three-line helper, not to all of `start_bgsave` (L5).
#[cfg(not(feature = "snapshot-thread"))]
#[allow(clippy::disallowed_methods)] // FUNNEL: the single sanctioned server attach site (2a-iii).
fn attach_snapshot_run(
    db: &mut keyspace::Db,
    sink: Box<dyn keyspace::SnapshotSink>,
    clone_max: usize,
    run: &keyspace::Run,
) {
    db.start_snapshot_run(sink, clone_max, run);
}

/// The single sanctioned server thread-build attach call (3-iv). The `Run` is
/// read from the control (bound once by `ThreadControl::attach_run`); the
/// clippy allow is scoped to this three-line helper.
#[cfg(feature = "snapshot-thread")]
#[allow(clippy::disallowed_methods)] // FUNNEL: the single sanctioned server thread attach site (3-iv).
fn attach_thread_snapshot_run(
    db: &mut keyspace::Db,
    control: std::sync::Arc<ThreadControl>,
) -> snapshot_thread::ThreadDbView {
    db.start_thread_snapshot_run(control)
}

#[cfg(not(feature = "snapshot-thread"))]
struct DbSink {
    shared: Rc<RefCell<Box<dyn SnapshotSink>>>,
    cancelled: Rc<Cell<bool>>,
}
#[cfg(not(feature = "snapshot-thread"))]
impl SnapshotSink for DbSink {
    fn record(&mut self, record: Record) {
        self.shared.borrow_mut().record(record);
    }
    fn record_raw(
        &mut self,
        db: u32,
        key: &[u8],
        value: ValueRef<'_>,
        expire: Option<i64>,
    ) -> keyspace::snapshot_stream::SinkRecord {
        self.shared.borrow_mut().record_raw(db, key, value, expire)
    }
    fn record_encoded(
        &mut self,
        db: u32,
        key: &[u8],
        expire: Option<i64>,
        encoded: Vec<u8>,
        slot: Option<keyspace::snapshot_stream::OverCapSlot>,
    ) {
        self.shared
            .borrow_mut()
            .record_encoded(db, key, expire, encoded, slot);
    }
    fn record_streamed(
        &mut self,
        record: Box<dyn keyspace::StreamedRecord>,
    ) -> keyspace::snapshot_stream::StreamedStatus {
        self.shared.borrow_mut().record_streamed(record)
    }
    fn supports_clones(&self) -> bool {
        self.shared.borrow().supports_clones()
    }
    fn record_clones(
        &mut self,
        batch: Vec<keyspace::CloneRecord>,
    ) -> Result<(), Vec<keyspace::CloneRecord>> {
        // A cancelled run refuses like an aborted sink: the caller's attach
        // guard then aborts and unmarks everything it attached.
        if self.cancelled.get() {
            return Err(batch);
        }
        self.shared.borrow_mut().record_clones(batch)
    }
    #[cfg(test)]
    fn set_clone_head(&self, head: usize) {
        self.shared.borrow().set_clone_head(head);
    }
    fn blob_format(&self) -> keyspace::BlobFormat {
        self.shared.borrow().blob_format()
    }
    fn hard_cap(&self) -> usize {
        self.shared.borrow().hard_cap()
    }
    fn try_acquire_slot(&self) -> keyspace::snapshot_stream::Acquire {
        self.shared.borrow().try_acquire_slot()
    }
    fn backpressured(&self) -> bool {
        self.shared.borrow().backpressured()
    }
    fn reader_backpressured(&self) -> bool {
        self.shared.borrow().reader_backpressured()
    }
    fn hard_blocked(&self) -> bool {
        self.shared.borrow().hard_blocked()
    }
    fn park_not_hard_blocked(&self) -> bool {
        // Clone the wait handle under a short borrow, then park without holding the
        // `RefCell` borrow: the writer releases the slot without it. The borrow must
        // never be held across the wait: the default sink is `Rc<RefCell<...>>`, and
        // parking while borrowed would reintroduce the fix5 HIGH (a waiter holding the
        // borrow while the slot releaser needs the sink).
        //
        // I14: `DbSink` has no `&mut Db`/`&mut KvStore` witness, so it must not pump.
        // The keyspace wait loop (`wait_sink_pumping`) pumps between these ≤ 1 ms
        // parks; this is one park, not the old pumping loop.
        let handle = self.shared.borrow().hard_wait_handle();
        match handle {
            Some(h) => h.park_not_hard_blocked(),
            None => !self.shared.borrow().failed(),
        }
    }
    fn abort_sink(&self) {
        self.shared.borrow().abort_sink();
    }
    fn aborted(&self) -> bool {
        self.shared.borrow().aborted()
    }
    fn hard_wait_handle(&self) -> Option<keyspace::snapshot_stream::HardWaitHandle> {
        self.shared.borrow().hard_wait_handle()
    }
    fn failed(&self) -> bool {
        self.cancelled.get() || self.shared.borrow().failed()
    }
    fn finish(&mut self, success: bool) {
        if !success {
            self.cancelled.set(true);
        }
    }
}

impl Server {
    /// `server.rdb_filename` inside the working directory.
    pub(super) fn rdb_path(&self) -> std::path::PathBuf {
        let filename = self
            .config
            .get(b"dbfilename".as_slice())
            .map_or("dump.rdb".into(), |v| {
                String::from_utf8_lossy(v).into_owned()
            });
        self.snapshot_dir.join(filename)
    }
    // port of valkey-9.1.2 rdb.c:bgsaveCommand
    pub(super) fn bgsave_command(&mut self, args: &[Vec<u8>]) -> Vec<u8> {
        if args.len() != 1 {
            return syntax();
        }
        if self.snapshot_active() {
            return err(b"ERR Background save already in progress");
        }
        match self.start_bgsave() {
            Ok(()) => simple(b"Background saving started"),
            Err(_) => err(b"ERR Background save failed"),
        }
    }
    // port of valkey-9.1.2 rdb.c:bgsaveCommand (scheme-C traversal replaces fork)
    pub(super) fn start_bgsave(&mut self) -> io::Result<()> {
        // Consume the test-only hold on entry, so a save that fails before it reaches
        // the writer (already active, temp-create/spawn error) cannot leave the hook
        // armed for the next test.
        #[cfg(test)]
        let hold_chunks = hold_next_bgsave_chunks();
        if self.snapshot.is_some() {
            return Err(io::Error::other("Background save already in progress"));
        }
        // ADR-0010 (c) 4b: `snapshot_last_start_us` measures the whole
        // server-side start (writer spawn + attach), recorded at each `Ok`.
        let start_t0 = Instant::now();
        // port of valkey-9.1.2 rdb.c:rdbSaveBackground (stat_rdb_saves is incremented when
        // the save starts, after the active-child check and before the fork, so a save that
        // is later killed or fails still counts)
        self.rdb_saves += 1;
        // The RDB file encoder reads the live `rdbcompression` like C's
        // `rdbSaveRawString` reads `server.rdb_compression` (C snapshots it
        // by forking; here the flag is synced at save start and on every
        // CONFIG SET, so a mid-save SET only affects later records — every
        // record still decodes and the digest is unaffected).
        keyspace::snapshot_stream::set_rdb_compression(
            self.config
                .get(b"rdbcompression".as_slice())
                .is_none_or(|v| eq(v, b"yes")),
        );
        // M8: `snapshot-clone-attach` is the operator rollback. Read it at save
        // start (default yes) so a CONFIG SET applies to the next BGSAVE even
        // if it arrived while a save was running.
        self.clone_attach = self
            .config
            .get(b"snapshot-clone-attach".as_slice())
            .is_none_or(|v| eq(v, b"yes"));
        let path = self.rdb_path();
        let mut counts = [(0, 0); DB_COUNT];
        let mut dbs = Vec::new();
        for (index, count) in counts.iter_mut().enumerate() {
            let db = self.store.db(index as u32).expect("database index");
            *count = (db.len(), db.expire_count());
            if !db.is_empty() {
                dbs.push(index as u32);
            }
        }
        self.snapshot_counters = [0; 5];
        // ADR-0010 (c) 4b: every per-run snapshot counter starts clean here;
        // the "last" fields (start cost, rdb_* and the event-loop totals) stay.
        self.reset_snapshot_run_metrics();
        // 3-iv: the server run-start refusal, hoisted above the build split and
        // above EVERY per-Db start. A clone left open by a previous run (writer
        // failure, a kill, a leaked foreign run) would mix two runs' inventory
        // and the thread pump only copies one head. The PREDICATE is
        // owner-scoped (`open_count_for(owner)`): only this store's leftover
        // clones refuse the save. The REMEDY is the thread-wide
        // `keyspace::abort_all()` (Q2: abort is thread-wide; production runs
        // one store per thread), so a clone belonging to another store on the
        // same thread is aborted too. Continue without attaching this save's
        // leftovers (the per-Db guards would otherwise refuse, and in the
        // thread build that refusal fails the save).
        let open = keyspace::open_count_for(self.store.owner());
        if open != 0 {
            self.log_notice(&format!(
                "clone attach refused: {open} clone(s) of this store from a previous run \
                 are still open; aborting them"
            ));
            keyspace::abort_all();
        }
        #[cfg(feature = "snapshot-thread")]
        {
            #[cfg(not(test))]
            let (sink, handle) =
                writer_rdb_thread(path, 8 * 1024 * 1024, counts, self.snapshot_writer_cpu)?;
            #[cfg(test)]
            let (sink, handle) = writer_rdb_thread_capped(
                path,
                8 * 1024 * 1024,
                self.snapshot_test_hard_cap.unwrap_or(512 * 1024 * 1024),
                counts,
                self.snapshot_writer_cpu,
            )?;
            #[cfg(test)]
            if hold_chunks {
                // The writer exists but no reader has started and no chunk has
                // been queued, so this parks it before its first chunk.
                handle.test_hold_writer(true);
            }
            let clone_max = self
                .config
                .get(b"snapshot-clone-max-bytes".as_slice())
                .and_then(|v| i64v(v))
                .map_or(snapshot_thread::DEFAULT_CLONE_MAX_BYTES, |v| {
                    v.max(0) as usize
                })
                // Clamp to at most the hard cap (LOW): the small path never takes the
                // over-cap slot, so a small record must always fit. `ThreadControl`
                // clamps again against the sink's actual cap.
                .min(512 * 1024 * 1024);
            #[cfg(test)]
            let control = match self.snapshot_test_retire_limit {
                Some(limit) => ThreadControl::with_limit_and_clone_max(sink, limit, clone_max),
                None => ThreadControl::with_clone_max(sink, clone_max),
            };
            #[cfg(not(test))]
            let control = ThreadControl::with_clone_max(sink, clone_max);
            // One run per save, bound by value to the control, after the refusal.
            let mut policy_hold = None;
            if self.clone_attach {
                control.attach_run(keyspace::new_run());
                policy_hold = Some(keyspace::PolicyHold::acquire());
            }
            let clone_attach = self.clone_attach;
            // The production precondition: every Db of the store is started in
            // one executor turn, then the reader is spawned, with nothing in
            // between. ADR-0010 (c) 4b times that attach burst and counts the
            // clones it opened.
            let attach_t0 = Instant::now();
            let views: Vec<_> = dbs
                .iter()
                .map(|&db| {
                    #[cfg(test)]
                    record_spawn_order(SpawnOrderEvent::DbStart(db));
                    let db = self.store.db(db).expect("database index");
                    if clone_attach {
                        attach_thread_snapshot_run(db, control.clone())
                    } else {
                        db.start_thread_snapshot(control.clone())
                    }
                })
                .collect();
            // fix2 LOW: measure the attach burst, but publish the "last" fields
            // only after the reader actually spawned, so a failed spawn leaves
            // no new values mixed with the previous run's.
            let attach_us = attach_t0.elapsed().as_micros() as u64;
            let clones_attached = keyspace::attached_clone_count();
            // ADR-0010 (c) step 4e-2h: the G1 negative proof sleeps after the
            // attach burst (so the burst measurement stays honest) and before
            // the BGSAVE reply.
            #[cfg(feature = "gate-negative-hooks")]
            self.gate_negative.sleep_attach_start();
            #[cfg(test)]
            record_spawn_order(SpawnOrderEvent::Spawn);
            let thread =
                match snapshot_thread::spawn(views, control.clone(), self.snapshot_reader_cpu()) {
                    Ok(thread) => thread,
                    Err(error) => {
                        // `spawn`'s failure path closes the control
                        // (`abort_without_reader`, which aborts the bound run),
                        // so the server does not abort the run itself; only end
                        // each Db's snapshot view.
                        for &db in &dbs {
                            self.store
                                .db(db)
                                .expect("database index")
                                .end_thread_snapshot();
                        }
                        drop(handle);
                        return Err(error);
                    }
                };
            self.snapshot_last_attach_us = attach_us;
            self.snapshot_last_clones_attached = clones_attached;
            // G4 (4e-2i): the attach totals are latched at the burst, like the
            // clone count. Read only after the reader spawned, so a failed
            // spawn leaves the previous run's coherent "last" set.
            self.snapshot_last_attached_bytes = keyspace::attached_bytes_total() as u64;
            self.snapshot_last_attached_buckets = keyspace::attached_buckets_total() as u64;
            self.snapshot_last_attached_entries = keyspace::attached_entries_total() as u64;
            self.snapshot = Some(SnapshotRun {
                sink: Rc::new(RefCell::new(Box::new(keyspace::VecSink(Vec::new())))),
                cancelled: Rc::new(Cell::new(false)),
                handle: Some(handle),
                // The control owns the bound run in the thread build.
                run: None,
                policy_hold,
                dbs,
                next_db: 0,
                started: Instant::now(),
                traversal_done: false,
                killed: false,
                changes_at_start: self.rdb_changes_since_last_save,
                total: counts.iter().map(|(keys, _)| keys).sum(),
                traversal_ns: 0,
                traversal_slice_ns: 0,
                thread: Some(thread),
            });
            self.snapshot_last_start_us = start_t0.elapsed().as_micros() as u64;
            Ok(())
        }
        #[cfg(not(feature = "snapshot-thread"))]
        {
            let (sink, handle) =
                writer_rdb(path, 8 * 1024 * 1024, counts, self.snapshot_writer_cpu)?;
            #[cfg(test)]
            if hold_chunks {
                // The writer exists but no Db is attached and no chunk has been
                // queued, so this parks it before its first chunk.
                handle.test_hold_writer(true);
            }
            // A new snapshot begins: restart the orphan high-water mark once per BGSAVE
            // run, before the DB loop (the thread build does the same in
            // `ThreadControl::with_options`; `start_snapshot_with_clone_max` repeats it
            // per DB, which is idempotent before any view is attached).
            encodings::quicklist::reset_orphan_bytes_peak();
            #[cfg(test)]
            if hold_next_bgsave_writer() {
                // Test-only: hold the writer inside the first view and stash a releaser,
                // so a test can drive `save_rdb` against a held writer from another
                // thread (`StreamHandle` is not `Clone + Send`, the wait handle is).
                handle.test_hold_in_view(true);
                *held_writer_handle() =
                    Some(sink.hard_wait_handle().expect("writer has a wait handle"));
            }
            let shared = Rc::new(RefCell::new(sink));
            let cancelled = Rc::new(Cell::new(false));
            // Large quicklists ride writer-streamed views (ADR-0008 step 4) above this
            // threshold; small values keep the whole-value encode. Clamped to the hard
            // cap (like the thread build), so a small record always fits without a slot.
            let clone_max = self
                .config
                .get(b"snapshot-clone-max-bytes".as_slice())
                .and_then(|v| i64v(v))
                .map_or(keyspace::DEFAULT_CLONE_MAX_BYTES, |v| v.max(0) as usize)
                .min(512 * 1024 * 1024);
            // The refusal above already aborted any leftover clone, so the run
            // starts clean. One run per save.
            let mut run = None;
            let mut policy_hold = None;
            if self.clone_attach {
                run = Some(keyspace::new_run());
                policy_hold = Some(keyspace::PolicyHold::acquire());
            }
            // ADR-0010 (c) 4b: time the attach burst and count its clones.
            let attach_t0 = Instant::now();
            for &db in &dbs {
                let sink = Box::new(DbSink {
                    shared: shared.clone(),
                    cancelled: cancelled.clone(),
                });
                let db = self.store.db(db).expect("database index");
                match &run {
                    Some(run) => attach_snapshot_run(db, sink, clone_max, run),
                    None => db.start_snapshot_with_clone_max(sink, clone_max),
                }
            }
            self.snapshot_last_attach_us = attach_t0.elapsed().as_micros() as u64;
            self.snapshot_last_clones_attached = keyspace::attached_clone_count();
            // G4 (4e-2i): the attach totals are latched at the burst.
            self.snapshot_last_attached_bytes = keyspace::attached_bytes_total() as u64;
            self.snapshot_last_attached_buckets = keyspace::attached_buckets_total() as u64;
            self.snapshot_last_attached_entries = keyspace::attached_entries_total() as u64;
            // ADR-0010 (c) step 4e-2h: the G1 negative proof sleeps after the
            // attach burst (so the burst measurement stays honest) and before
            // the BGSAVE reply.
            #[cfg(feature = "gate-negative-hooks")]
            self.gate_negative.sleep_attach_start();
            // A sink refusal aborted the shared sink (and the Db side aborted
            // the run's clones); the stored run lets `snapshot_tick` end it
            // with `lastbgsave_status=err`, so a refusal fails the save.
            self.snapshot = Some(SnapshotRun {
                sink: shared,
                cancelled,
                handle: Some(handle),
                run,
                policy_hold,
                dbs,
                next_db: 0,
                started: Instant::now(),
                traversal_done: false,
                killed: false,
                changes_at_start: self.rdb_changes_since_last_save,
                total: counts.iter().map(|(keys, _)| keys).sum(),
                traversal_ns: 0,
                traversal_slice_ns: 0,
            });
            self.snapshot_last_start_us = start_t0.elapsed().as_micros() as u64;
            Ok(())
        }
    }

    pub(super) fn snapshot_tick(&mut self, idle: bool) {
        // The per-iteration (pump + capture) drain runs at the event-loop
        // tail, not here, so expiry and rehash captures after this tick land
        // in their own iteration (LOW, Opus review).
        self.snapshot_tick_inner(idle);
    }

    fn snapshot_tick_inner(&mut self, idle: bool) {
        // N12/M9: drain the wait-pump counter even when no run is active. A
        // `DEBUG SLEEP` pump that finishes after the run ends would otherwise
        // leave `WAIT_PUMP_NS` set, and the next BGSAVE would credit it to its
        // own `traversal_ns` (shrinking its deficit and under-pumping).
        let wait_pump_ns = keyspace::take_pump_ns();
        let Some(run) = self.snapshot.as_mut() else {
            return;
        };
        latch_clone_done(
            run,
            self.snapshot_last_clones_attached,
            &mut self.snapshot_clone_done_us,
            &mut self.snapshot_pump_us_at_clone_done,
            &mut self.snapshot_clone_done_set,
        );
        // Credit pump time spent in executor wait loops (over-cap gates,
        // DEBUG SLEEP, a synchronous SAVE) since the previous tick, so the duty
        // floor sees it. Taken even when no clone is open: a wait pump may have
        // sealed the last one after traversal records were still pending.
        run.traversal_ns = run.traversal_ns.saturating_add(wait_pump_ns);
        // Opus item 1 / L1: a failed or aborted run ends **before any pump on
        // the failing tick**. The traversal thread may learn of a cancellation
        // only in the block below; the thread build re-checks there. A5/3-iv:
        // in the thread build the dummy sink is not a failure channel, so the
        // control's abort is OR-ed in; without it one more pump runs on a run
        // that is already aborted (and its clones stay open).
        let thread_aborted = {
            #[cfg(feature = "snapshot-thread")]
            {
                run.thread.as_ref().is_some_and(|t| t.is_aborted())
            }
            #[cfg(not(feature = "snapshot-thread"))]
            {
                false
            }
        };
        if thread_aborted
            || run.cancelled.get()
            || run.sink.borrow().failed()
            || run.sink.borrow().aborted()
            || run.writer_failed()
        {
            run.abort_clones();
            for &db in &run.dbs {
                self.store.db(db).expect("database index").abort_snapshot();
            }
            run.sink.borrow_mut().finish(false);
            // The thread build still has to stop and join its traversal thread,
            // so leave `traversal_done` to the post-join end path there.
            #[cfg(not(feature = "snapshot-thread"))]
            {
                run.traversal_done = true;
            }
        }
        // Invariant #14: the minimal clone pump is UNGATED. It does not depend
        // on `traversal_done`, `next_db`, the hard gate or back-pressure. In
        // the clone tail the writer is blocked on an inbox that only this pump
        // fills, so without it the save (and every shutdown/kill wait) hangs.
        // `snapshot_pump` is the only safe entry (I14); never `view::pump`.
        // B1 test hook: a tail test can hold the pump so the clone cannot seal
        // before it observes the phase; production never sets it.
        #[cfg(test)]
        let hold_clone_pump = self.snapshot_test_hold_clone_pump;
        #[cfg(not(test))]
        let hold_clone_pump = false;
        if keyspace::open_count() > 0 && !hold_clone_pump {
            #[cfg(all(test, not(feature = "snapshot-thread")))]
            TICK_PUMP_SAW_CLONE.store(true, std::sync::atomic::Ordering::Release);
            // §2.5(a)/(M9): `max(snapshot-slice-us, deficit)` capped by
            // `snapshot-pump-cap-us`, where the deficit is the duty-floor
            // shortfall (`pct·elapsed − traversal_ns`, the `floor_due`
            // quantity). A busy executor whose loop iterations take
            // milliseconds therefore still reaches `snapshot-min-duty-pct`.
            // An idle tick (the synchronous SAVE) keeps the 200 µs slice.
            //
            // L6: a busy tick can therefore run one pump (≤ 500 µs by default)
            // plus `MAX_SLICES_PER_TICK` traversal slices (4 × `snapshot-slice-us`);
            // the pump cap is a separate bound, not a fifth traversal slice.
            // An idle tick (the synchronous SAVE) keeps the 200 µs slice, but it
            // must still respect `snapshot-pump-cap-us` (M1): a configured cap
            // below 200 µs bounds the idle pump too.
            // L1: `snapshot-pump-cap-us` is stored as the operator set it; the
            // effective cap is `max(cap, slice)` so a cap below the slice cannot
            // starve the duty floor.
            let effective_cap = self.snapshot_pump_cap_us.max(self.snapshot_slice_us);
            let slice_us = if idle {
                200.min(effective_cap)
            } else {
                let elapsed_ns = run.started.elapsed().as_nanos() as u64;
                let target_ns = ((u128::from(elapsed_ns) * u128::from(self.snapshot_min_duty_pct))
                    / 100) as u64;
                let deficit_ns = target_ns.saturating_sub(run.traversal_ns);
                let deficit_us = deficit_ns / 1_000;
                // 4c-A O3: the head-remainder budget, with the pump-exclusive
                // `T_last` (`snapshot_t_last_work_us`, never
                // `eventloop_last_iter_us`).
                pump_budget_us(
                    self.snapshot_slice_us,
                    self.snapshot_pump_cap_us,
                    self.snapshot_pump_max_us,
                    self.snapshot_min_duty_pct,
                    deficit_us,
                    self.snapshot_t_last_work_us,
                )
            };
            #[cfg(test)]
            {
                self.snapshot_last_pump_budget_us = slice_us;
            }
            let slice = Duration::from_micros(slice_us);
            let elapsed = self.store.snapshot_pump(Instant::now() + slice);
            run.traversal_ns = run.traversal_ns.saturating_add(elapsed.as_nanos() as u64);
        }
        // H1: the tick's pump may have completed the last clone. Latch before
        // the thread-build early return and before the end block can take the
        // run, so the value is the first tick that observed completion.
        latch_clone_done(
            run,
            self.snapshot_last_clones_attached,
            &mut self.snapshot_clone_done_us,
            &mut self.snapshot_pump_us_at_clone_done,
            &mut self.snapshot_clone_done_set,
        );
        #[cfg(feature = "snapshot-thread")]
        if let Some(thread) = run.thread.as_ref() {
            if thread.is_scan_done() && !run.traversal_done {
                for &db in &run.dbs {
                    self.store
                        .db(db)
                        .expect("database index")
                        .end_thread_snapshot();
                }
                thread.stop();
                run.traversal_done = true;
            }
            // Do not join here: the reader exits as soon as its scan and sink
            // are done, but the writer may still be draining the clone tail.
            // The control must stay alive through that tail so a kill can still
            // abort the run and the INFO counters can read it. The end block
            // joins once the writer is finished.
            if !run.traversal_done {
                return;
            }
        }
        // A failure that appeared during the pump (a writer that only noticed
        // the bad record while draining this tick) or a cancellation the
        // traversal thread reported on join must also end the run before the
        // success finish below.
        if run.cancelled.get()
            || run.sink.borrow().failed()
            || run.sink.borrow().aborted()
            || run.writer_failed()
        {
            run.abort_clones();
            for &db in &run.dbs {
                self.store.db(db).expect("database index").abort_snapshot();
            }
            run.sink.borrow_mut().finish(false);
            run.traversal_done = true;
        }
        #[cfg(all(test, not(feature = "snapshot-thread")))]
        end_block_window(run, &mut self.store);
        if !run.traversal_done && run.next_db < run.dbs.len() {
            let index = run.dbs[run.next_db];
            let db = self.store.db(index).expect("database index");
            let slice = Duration::from_micros(if idle { 200 } else { self.snapshot_slice_us });
            let max_slices = if idle { 1 } else { MAX_SLICES_PER_TICK };
            for taken in 0..max_slices {
                let started = Instant::now();
                let elapsed = started.duration_since(run.started).as_nanos() as u64;
                let due = floor_due(run.traversal_ns, elapsed, self.snapshot_min_duty_pct);
                // Hard over-cap gate before the `due` logic: while an over-cap record is
                // queued or held by the writer, break the slice loop whatever `due` says.
                // The next tick retries after the writer releases the slot, so the event
                // loop never parks behind a big disk write.
                if db.snapshot_hard_blocked() {
                    self.snapshot_hardcap_blocked_ticks += 1;
                    break;
                }
                // A busy iteration always gets one slice; further slices only while the
                // time-based floor is unmet.
                if taken > 0 && !due {
                    break;
                }
                let backpressured = db.snapshot_backpressured();
                if backpressured && !due {
                    self.snapshot_backpressure_skipped_ticks += 1;
                    break;
                }
                let active = db.snapshot_step_slice_forced(started + slice, SLICE_BUCKETS, due);
                // fix2 H-A: the slice-only accumulator feeds
                // `snapshot_traversal_us`; `traversal_ns` keeps its pump-inclusive
                // meaning for the duty floor.
                let slice_ns = started.elapsed().as_nanos() as u64;
                run.traversal_ns += slice_ns;
                run.traversal_slice_ns = run.traversal_slice_ns.saturating_add(slice_ns);
                if !active {
                    if run.cancelled.get()
                        || run.sink.borrow().failed()
                        || run.sink.borrow().aborted()
                        || run.writer_failed()
                    {
                        // Opus item 1: abort the run's clones before finishing
                        // the sink, on the same failing tick.
                        run.abort_clones();
                        for &db in &run.dbs {
                            self.store.db(db).expect("database index").abort_snapshot();
                        }
                        run.sink.borrow_mut().finish(false);
                        run.traversal_done = true;
                    } else if let Some(_sink) = db.finish_snapshot() {
                        drop(_sink);
                        run.next_db += 1;
                    } else {
                        // Still active: the last record is over-cap in flight, or its view
                        // (or another view) is still queued in or held by the writer.
                        // Stay active and retry on the next tick, never parking the event
                        // loop; `snapshot_steps_inline` polls with 1 ms meanwhile.
                        self.snapshot_hardcap_blocked_ticks += 1;
                    }
                    break;
                }
            }
        }
        if !run.traversal_done && run.next_db == run.dbs.len() {
            run.sink.borrow_mut().finish(true);
            run.traversal_done = true;
            #[cfg(not(feature = "snapshot-thread"))]
            latch_traversal_done(run, &mut self.snapshot_traversal_done_us);
        }
        if run.traversal_done && run.handle.as_ref().is_some_and(StreamHandle::is_finished) {
            latch_clone_done(
                run,
                self.snapshot_last_clones_attached,
                &mut self.snapshot_clone_done_us,
                &mut self.snapshot_pump_us_at_clone_done,
                &mut self.snapshot_clone_done_set,
            );
            let run = self.snapshot.take().expect("active snapshot");
            self.end_snapshot_run(run);
        }
    }

    /// The end block shared by the normal tick path and the shutdown/cancel
    /// path: join the writer, run the last-run stats and update LASTSAVE /
    /// `rdb_changes_since_last_save` (or `rdb_last_bgsave_status=err`).
    fn end_snapshot_run(&mut self, mut run: SnapshotRun) {
        // ADR-0010 (c) 4b: freeze the run's wall time and traversal time
        // for INFO after the run has left the active slot.
        self.snapshot_last_run_elapsed_us = run.started.elapsed().as_micros() as u64;
        // fix2 H-A: freeze the slice-only traversal time, not the
        // pump-inclusive duty accumulator.
        self.snapshot_last_traversal_us = run.traversal_slice_ns / 1_000;
        #[cfg(test)]
        if let Some(counters) = run.run_counters() {
            self.snapshot_last_run_counters = Some(counters);
        }
        // M3: a writer can fail between the post-pump check above and this
        // end block (e.g. it exits right after that check). Abort this run's
        // clones and every Db's snapshot unconditionally before the join so
        // nothing stays marked/charged. A success has already closed every
        // clone in the writer, so this is a no-op there; a kill path aborted
        // them above (also a no-op). `Drop for SnapshotRun` covers unwinds.
        // A clean writer must have sealed every clone on its own: count the
        // open ones before the abort hides them.
        let open_at_end = run.run_ref().map_or(0, |r| keyspace::run_open(r.id()));
        run.abort_clones();
        for &db in &run.dbs {
            self.store.db(db).expect("database index").abort_snapshot();
        }
        let handle = run.handle.take().expect("writer handle");
        let (result, written) = handle.wait_counted();
        self.snapshot_writer_bytes_done += written as u64;
        // 3-iv: with the writer finished, stop and join the reader. The
        // traversal thread is kept through the clone tail above (so a kill
        // can request_abort and INFO can read the run); this is the one
        // join. A panic in the reader fails the run.
        #[cfg(feature = "snapshot-thread")]
        let mut reader_failed = false;
        #[cfg(feature = "snapshot-thread")]
        if let Some(thread) = run.thread.take() {
            self.snapshot_counters = counters_of(thread.control());
            thread.stop();
            if thread.join().is_err() {
                reader_failed = true;
            }
        }
        #[cfg(not(feature = "snapshot-thread"))]
        let reader_failed = false;
        let ok = result.is_ok() && !run.cancelled.get() && !reader_failed;
        // Only a clean writer is expected to have sealed every clone on its
        // own; a failure/abort is handled by the unconditional abort above.
        if ok {
            debug_assert_eq!(open_at_end, 0, "writer finished with clones still open");
        }
        // Valkey sets rdb_save_time_last for every ending child, killed or not.
        self.rdb_last_bgsave_time_sec = run.started.elapsed().as_secs() as i64;
        // port of valkey-9.1.2 rdb.c:backgroundSaveDoneHandlerDisk (a child killed with
        // SIGUSR1 by killRDBChild, as flushAllDataAndResetRDB does, leaves
        // lastbgsave_status, the save time and the dirty count unchanged)
        if run.killed {
            return;
        }
        self.rdb_last_bgsave_ok = ok;
        if ok {
            self.rdb_last_bgsave_error = None;
            self.rdb_last_save_time = unix_ms() / 1000;
            self.rdb_changes_since_last_save = self
                .rdb_changes_since_last_save
                .saturating_sub(run.changes_at_start);
        } else {
            // port of valkey-9.1.2 rdb.c:backgroundSaveDoneHandlerDisk (a failed
            // child sets lastbgsave_status to err and logs a warning; the BGSAVE
            // reply was already sent as "Background saving started", and a
            // synchronous SAVE reports the failure when it joins the writer).
            // Covers temp-create failures, which now happen in the writer thread:
            // the event loop never sees them synchronously.
            let message = match &result {
                Err(error) => error.to_string(),
                Ok(()) if run.cancelled.get() => "snapshot aborted".to_string(),
                Ok(()) => "Background saving failed".to_string(),
            };
            self.rdb_last_bgsave_error = Some(message.clone());
            eprintln!("Background saving error: {message}");
        }
    }

    /// Abort and join an active snapshot on the shutdown exit and cancel paths,
    /// before `keyspace::lazyfree::shutdown()`.
    ///
    /// A `StreamHandle` dropped while its writer is still running detaches the
    /// thread (see `StreamHandle::drop`); a detached writer that later fails calls
    /// `drain_remaining`, which submits views and large buffers to the bio thread.
    /// Aborting and joining the writer here means every such submit happens-before
    /// the lazyfree drain, so the "nothing submits past this point" contract in
    /// `network.rs` holds: after this returns, no snapshot writer exists that could
    /// submit.
    ///
    /// This also runs on the failed-final-save cancel path, where the server keeps
    /// serving. A writer that has already published its dump is not aborted: the
    /// normal end block must run its bookkeeping (LASTSAVE,
    /// `rdb_changes_since_last_save`, last-run stats), otherwise INFO claims the
    /// published dump never happened. Only an unfinished writer is killed, exactly
    /// as Valkey's `killRDBChild` does.
    pub(super) fn abort_snapshot_for_shutdown(&mut self) {
        let Some(run) = self.snapshot.take() else {
            return;
        };
        // The precondition: end_snapshot_run is only ever entered in the state
        // the tick enters it (traversal_done, writer finished). In the thread
        // build a finished writer is not enough: only the tick clears each
        // Db's `thread_snapshot`, so entering early would leave it set and the
        // next snapshot start would panic. Anything else falls through to the
        // kill path, exactly as at acd7814.
        if run.traversal_done && run.handle.as_ref().is_some_and(StreamHandle::is_finished) {
            // The dump is already on disk: finish the run normally so its
            // bookkeeping is recorded before the caller shuts down or keeps
            // serving.
            self.end_snapshot_run(run);
            return;
        }
        let mut run = run;
        #[cfg(test)]
        if let Some(counters) = run.run_counters() {
            self.snapshot_last_run_counters = Some(counters);
        }
        // Opus item 2: abort_run, then the shared `finish(false)`, then the
        // writer wait, and only then `lazyfree::shutdown()` (the caller).
        run.abort_clones();
        #[cfg(feature = "snapshot-thread")]
        {
            for &db in &run.dbs {
                self.store
                    .db(db)
                    .expect("database index")
                    .abort_thread_snapshot();
            }
            if let Some(thread) = run.thread.take() {
                // M2: abort the writer as valkey-9.1.2 server.c:prepareForShutdown does
                // (`killRDBChild`): in the writer-only phase the reader already called
                // `finish_sink(true)` and exited, so `stop()` alone never reaches the
                // real sink. `request_abort` aborts it through the hard-wait handle.
                thread.control().request_abort();
                thread.stop();
                let _ = thread.join();
            }
        }
        #[cfg(not(feature = "snapshot-thread"))]
        {
            for &db in &run.dbs {
                self.store.db(db).expect("database index").abort_snapshot();
            }
            run.cancelled.set(true);
            // M2: `finish(false)` is a no-op after the traversal's `finish(true)` in the
            // writer-only phase, so it cannot stop the writer. Abort the real sink
            // explicitly (RDB child killed on shutdown, `rdbRemoveTempFile`).
            run.sink.borrow().abort_sink();
            run.sink.borrow_mut().finish(false);
        }
        // The writer sees the abort/finish between two records, stops without
        // replacing the dump, and its error path discharges the queued chunks
        // (submitting views and large buffers to the bio thread) before `wait`
        // returns — all happens-before `lazyfree::shutdown()`.
        if let Some(handle) = run.handle.take() {
            let _ = handle.wait();
        }
        // `run` (and its `PolicyHold`) drops here, on the executor thread.
    }

    // port of valkey-9.1.2 rdb.c:saveCommand (wait for the active snapshot mode)
    pub(super) fn save_rdb(&mut self) -> io::Result<()> {
        self.start_bgsave()?;
        // §2.5(b): the synchronous SAVE's wait loop pumps through
        // `snapshot_tick(true)` (the ungated clone pump, 200 µs per idle tick)
        // with a ≤ 1 ms sleep when the run is stalled; `snapshot_tick` also
        // credits any wait-loop pump time via `take_pump_ns`. Without the tick's
        // pump this loop hangs on an unsealed clone.
        //
        // fix2 LOW: these SAVE-loop pumps go through the same tick path
        // (`PumpSource::Tick`), so they count in `snapshot_pump_calls` and
        // `snapshot_pump_ahead_gated` like any event-loop tick pump.
        while self.snapshot.is_some() {
            // A second SIGINT while the signal-driven final save runs must not
            // wait for the save to finish (server.c:sigShutdownHandler's "You
            // insist" path). Abort and join here, before the caller exits, so
            // the temp file is removed and no writer thread is left behind.
            if platform::signals::immediate_exit_requested() {
                self.abort_snapshot_for_shutdown();
                return Err(io::Error::other("shutdown insisted"));
            }
            self.snapshot_tick(true);
            // The synchronous SAVE waits on background work (the writer draining views or
            // an over-cap record, back-pressure lifting): sleep instead of spinning at 100%.
            if self.snapshot_stalled() {
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
        }
        if self.rdb_last_bgsave_ok {
            Ok(())
        } else {
            Err(io::Error::other("RDB save failed"))
        }
    }

    /// True while the running snapshot needs no executor-side work right now: traversal is
    /// done, or the current database is hard-blocked, back-pressured, scan-finished or
    /// waiting on writer-held views. The event loop (and the synchronous SAVE) then waits
    /// instead of spinning.
    fn snapshot_stalled(&mut self) -> bool {
        let (traversal_done, index) = match self.snapshot.as_ref() {
            Some(run) => (run.traversal_done, run.dbs.get(run.next_db).copied()),
            None => return false,
        };
        if traversal_done {
            return true;
        }
        let Some(index) = index else {
            return true;
        };
        let Some(db) = self.store.db(index) else {
            return false;
        };
        db.snapshot_hard_blocked()
            || db.snapshot_scan_finished()
            || db.snapshot_backpressured()
            || db.snapshot_views_pending()
    }

    /// True once the running snapshot has been aborted (by a destructive command, a write
    /// error or a hard table expansion).
    pub(super) fn snapshot_aborted(&self) -> bool {
        self.snapshot.as_ref().is_some_and(|run| {
            #[cfg(feature = "snapshot-thread")]
            if let Some(thread) = &run.thread {
                // L1: a writer that already failed in the clone tail is an
                // error, not a kill. The control's real sink sets the writer
                // handle's failure flag; `snapshot_aborted` must see it so a
                // destructive command does not mask the failure as `killed`.
                return thread.is_aborted() || run.writer_failed();
            }
            run.cancelled.get() || run.sink.borrow().failed() || run.sink.borrow().aborted()
        })
    }
    /// Classify a destructive command as a **kill** *before* the Db operation
    /// (G8/A2, Fable §3). `db = Some(i)` checks only Db `i`; `None` checks
    /// every Db (FLUSHALL, SWAPDB and a flushing load).
    ///
    /// FLUSHALL must kill an in-flight save in **every** phase while the writer
    /// is still live, exactly as `flushAllDataAndResetRDB` always calls
    /// `killRDBChild` for an active child. That includes the **writer-only**
    /// phase (the scan has ended, no clone is open, but the writer is still
    /// writing queued chunks): there is neither an unfinished Db traversal nor
    /// an open clone to make the old predicate true, so it must not gate on
    /// those. The one phase that is not a kill is a writer that has already
    /// exited (it published the dump before the command, like a Valkey child
    /// reaped as successful): the end block then records the save normally.
    /// `kill_writer_only` is set only by FLUSHALL, so SWAPDB and a flushing
    /// load (which also pass `db = None`) keep the predicate below.
    ///
    /// FLUSHDB and SWAPDB keep the documented FerroKV deviation: they kill only
    /// while the traversal they cannot survive is still live on an affected Db,
    /// or while a clone of the run is open. Valkey does not kill for either.
    ///
    /// `killed` is set before `abort_run`, so the writer's "clone aborted" never
    /// becomes `lastbgsave_status=err`.
    // port of valkey-9.1.2 db.c:flushAllDataAndResetRDB (killRDBChild)
    //
    // deviation from valkey-9.1.2 db.c:810-812, db.c:831-850 and db.c:1844: only FLUSHALL
    // kills a running BGSAVE child in Valkey. FLUSHDB and SWAPDB leave the fork running,
    // and its save completes with the pre-command data (status ok, lastsave and dirty
    // updated). Here the traversal cannot survive either command (they free or swap the
    // tables it walks), so they abort the save too. We mark it killed, not failed, so
    // INFO keeps the previous status, last save time and dirty count; reporting `ok`
    // would claim a durable save of data that was never written. With clones open,
    // FLUSHDB/SWAPDB of *any* Db kill in either phase (FU-ADR10-FLUSHDB). Also not ported:
    // FLUSHALL's synchronous rdbSave when save params are set (db.c:814-818); FerroKV has
    // no `save` config yet, so that is P1 work (see PORT-MAP.md).
    pub(super) fn kill_snapshot_for(
        &mut self,
        cause: &str,
        db: Option<u32>,
        kill_writer_only: bool,
    ) {
        if self.snapshot.is_none() || self.snapshot_aborted() {
            return;
        }
        let writer_finished = self
            .snapshot
            .as_ref()
            .is_some_and(|run| run.handle.as_ref().is_some_and(StreamHandle::is_finished));
        let affected = match db {
            Some(index) => self
                .store
                .db(index)
                .is_some_and(|database| database.snapshot_present()),
            None => (0..DB_COUNT as u32).any(|index| {
                self.store
                    .db(index)
                    .is_some_and(|database| database.snapshot_present())
            }),
        };
        let should_kill = if kill_writer_only && db.is_none() {
            // FLUSHALL: kill while the writer is live, including writer-only.
            // A finished writer has already published, so its success
            // bookkeeping is left alone. Only FLUSHALL opts in: SWAPDB and a
            // flushing load pass `false` and keep the documented predicate.
            !writer_finished
        } else {
            // FLUSHDB/SWAPDB/load: the documented deviation above.
            affected || keyspace::open_count() != 0
        };
        if !should_kill {
            return;
        }
        let label = db.map_or_else(|| "all".to_string(), |index| index.to_string());
        {
            let run = self.snapshot.as_mut().expect("active snapshot");
            run.killed = true;
            run.cancelled.set(true);
            run.abort_clones();
            // A5/Q7: the thread build's `run.sink` is a dummy `VecSink`, so
            // neither `abort_sink` nor `finish(false)` reaches the real writer.
            // `request_abort` does: its control's hard-wait abort calls
            // `Shared::abort_sink` on the real sink, so the writer refuses the
            // rename even in the writer-only phase, after the reader has already
            // called `finish_sink(true)` and exited (no clone is left to abort).
            // No wait here (the Db op or the tick joins).
            #[cfg(feature = "snapshot-thread")]
            if let Some(thread) = &run.thread {
                thread.control().request_abort();
            }
            // Default build: `finish(false)` sets `done`; `abort_sink` sets the
            // abort flag even when the traversal already called `finish(true)`
            // (writer-only), in which case `finish(false)` is a no-op but the
            // writer still refuses to rename the partial dump.
            let mut sink = run.sink.borrow_mut();
            sink.abort_sink();
            sink.finish(false);
        }
        self.log_notice(&format!("snapshot killed by {cause} (db {label})"));
    }

    /// Run-wide charged clone bytes (INFO `snapshot_clone_bytes`).
    pub(super) fn snapshot_clone_bytes(&self) -> usize {
        self.snapshot
            .as_ref()
            .and_then(SnapshotRun::run_ref)
            .map_or(0, keyspace::Run::bytes)
    }
    /// Run-wide pinned clone bytes (INFO `snapshot_clone_pin_bytes`).
    pub(super) fn snapshot_clone_pin_bytes(&self) -> usize {
        self.snapshot
            .as_ref()
            .and_then(SnapshotRun::run_ref)
            .map_or(0, keyspace::Run::pin)
    }
    /// Open clones on the executor thread (INFO `snapshot_clones_open`).
    pub(super) fn snapshot_clones_open(&self) -> usize {
        keyspace::open_count()
    }

    /// CPU for the traversal thread: `--snapshot-reader-cpu`, else the writer CPU (so the
    /// single `--snapshot-writer-cpu` option keeps both snapshot threads on one core).
    #[cfg(feature = "snapshot-thread")]
    fn snapshot_reader_cpu(&self) -> Option<usize> {
        self.snapshot_reader_cpu.or(self.snapshot_writer_cpu)
    }

    /// True while the executor itself steps the traversal (scheme C), so its event loop must
    /// not sleep in `poll`. With a traversal thread, or once traversal is done and only the
    /// writer is left, there is nothing to step: the loop polls with a short timeout (to
    /// notice the end of the scan and of the writer) instead of spinning at 100% CPU. While
    /// the default build is hard-blocked, back-pressured or waiting on writer-held views,
    /// there is likewise nothing to step right now: poll with 1 ms (ADR-0008 step 5b
    /// follow-up) instead of spinning with a zero timeout.
    pub(super) fn snapshot_steps_inline(&mut self) -> bool {
        let (traversal_done, index) = match self.snapshot.as_ref() {
            Some(run) => {
                #[cfg(feature = "snapshot-thread")]
                if run.thread.is_some() {
                    return false;
                }
                (run.traversal_done, run.dbs.get(run.next_db).copied())
            }
            None => return false,
        };
        if traversal_done {
            return false;
        }
        let Some(index) = index else {
            return false;
        };
        let Some(db) = self.store.db(index) else {
            return false;
        };
        !db.snapshot_scan_finished()
            && !db.snapshot_hard_blocked()
            && !db.snapshot_backpressured()
            && !db.snapshot_views_pending()
    }

    pub(super) fn snapshot_active(&self) -> bool {
        self.snapshot.is_some()
    }
    pub(super) fn snapshot_processed(&self) -> usize {
        self.snapshot
            .as_ref()
            .and_then(|r| r.handle.as_ref())
            .map_or(0, StreamHandle::recorded_keys)
    }
    /// Bytes the writer has written, summed over finished snapshots and the running one.
    pub(super) fn snapshot_writer_bytes(&self) -> u64 {
        self.snapshot_writer_bytes_done
            + self
                .snapshot
                .as_ref()
                .and_then(|r| r.handle.as_ref())
                .map_or(0, |h| h.written_bytes() as u64)
    }
    /// Traversal counters of the running BGSAVE (live) or the last one (kept at its end);
    /// all zero before the first BGSAVE and without the `snapshot-thread` feature.
    pub(super) fn snapshot_counters(&self) -> [u64; 5] {
        #[cfg(feature = "snapshot-thread")]
        if let Some(thread) = self.snapshot.as_ref().and_then(|r| r.thread.as_ref()) {
            return counters_of(thread.control());
        }
        self.snapshot_counters
    }
    pub(super) fn snapshot_total(&self) -> usize {
        self.snapshot.as_ref().map_or(0, |r| r.total)
    }
    pub(super) fn snapshot_seconds(&self) -> i64 {
        self.snapshot
            .as_ref()
            .map_or(-1, |r| r.started.elapsed().as_secs() as i64)
    }
    /// `snapshot_run_elapsed_us`: live for the running run, kept after it ends
    /// (ADR-0010 (c) step 4b). This is the whole run, writer drain included.
    pub(super) fn snapshot_run_elapsed_us(&self) -> u64 {
        self.snapshot
            .as_ref()
            .map_or(self.snapshot_last_run_elapsed_us, |r| {
                r.started.elapsed().as_micros() as u64
            })
    }
    /// `snapshot_clone_done_us`: elapsed from the run's start to the first tick
    /// that saw every clone closed (0 when no clone attached). Per run.
    pub(super) fn snapshot_clone_done_us(&self) -> u64 {
        self.snapshot_clone_done_us
    }
    /// `snapshot_traversal_us`: traversal-slice time of the running (live) or
    /// last run, in microseconds. Pump time is excluded (fix2 H-A); the
    /// thread build reports 0 because its reader thread does the traversal.
    pub(super) fn snapshot_traversal_us(&self) -> u64 {
        self.snapshot
            .as_ref()
            .map_or(self.snapshot_last_traversal_us, |r| {
                r.traversal_slice_ns / 1_000
            })
    }
}

#[cfg(all(test, not(feature = "snapshot-thread")))]
mod tests {
    use super::*;
    use keyspace::snapshot_stream::{Acquire, writer_rdb_with_cap};
    use keyspace::{BlobFormat, StreamedRecord};

    struct DummyStreamed;
    impl StreamedRecord for DummyStreamed {
        fn db(&self) -> u32 {
            0
        }
        fn key(&self) -> &[u8] {
            b"streamed"
        }
        fn expire(&self) -> Option<i64> {
            None
        }
        fn type_byte(&self) -> u8 {
            0
        }
        fn estimated_bytes(&self) -> usize {
            8
        }
        fn write_body(
            &self,
            emit: &mut dyn FnMut(&[u8]) -> std::io::Result<()>,
        ) -> std::io::Result<()> {
            emit(b"v")?;
            Ok(())
        }
    }

    fn temp_path(name: &str) -> std::path::PathBuf {
        std::env::temp_dir().join(format!("ferrokv-dbsink-{name}-{}", std::process::id()))
    }

    /// An incompressible payload over `cap`: the encoding never shrinks it below the cap,
    /// so an object holding it takes the over-cap slot instead of the small path.
    fn big_object_payload(cap: usize) -> Vec<u8> {
        let mut x = 0x9e37_79b9u32;
        (0..2 * cap)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 17;
                x ^= x >> 5;
                (x % 251) as u8
            })
            .collect()
    }

    /// `DbSink` forwards every `SnapshotSink` method with a default to the inner sink.
    /// The pre-fix wrapper shadowed `hard_cap` (and the slot/encoding methods) with
    /// `usize::MAX`/no-ops, so the new estimate/token gate in `Db::snapshot_step` was
    /// dead in the default build: an over-cap string could not be dumped at all. This
    /// test compares each forwarded value and then admits one over-cap string and one
    /// over-cap object through the production `snapshot_step` path; both round-trip in
    /// the dump. If a new defaulted trait method is added without a forward here, extend
    /// this test to compare it too.
    #[test]
    fn db_sink_forwards_capped_sink_through_snapshot_step() {
        let mut counts = [(0usize, 0usize); 16];
        counts[0] = (2, 0);
        // Forwarding probes on a throwaway sink (the abort check poisons it).
        let probe_path = temp_path("forward");
        let (probe_sink, probe_handle) =
            writer_rdb_with_cap(&probe_path, 1 << 20, 1024, counts, None).expect("writer");
        let probe_shared = Rc::new(RefCell::new(probe_sink));
        let probe_cancelled = Rc::new(Cell::new(false));
        let mut probe = DbSink {
            shared: probe_shared.clone(),
            cancelled: probe_cancelled.clone(),
        };
        assert_eq!(probe.hard_cap(), 1024, "hard_cap must forward");
        assert_eq!(
            probe.blob_format(),
            BlobFormat::Rdb,
            "blob_format must forward"
        );
        assert!(!probe.hard_blocked());
        assert!(!probe.failed());
        assert!(!probe.aborted());
        assert!(probe.hard_wait_handle().is_some());
        assert!(probe.wait_not_hard_blocked());
        // Slot acquire/release round-trips through the wrapper.
        let slot = match probe.try_acquire_slot() {
            Acquire::Got(s) => s,
            _ => panic!("slot must be free"),
        };
        assert!(matches!(probe.try_acquire_slot(), Acquire::Busy));
        // L-1: `backpressured` includes the held over-cap slot while
        // `reader_backpressured` excludes it; both must forward the inner sink (the
        // trait defaults would report `false` and `backpressured()` respectively).
        assert_eq!(probe.backpressured(), probe_shared.borrow().backpressured());
        assert!(probe.backpressured(), "held slot backpressures the writer");
        assert_eq!(
            probe.reader_backpressured(),
            probe_shared.borrow().reader_backpressured()
        );
        assert!(
            !probe.reader_backpressured(),
            "held slot must not pin the reader"
        );
        drop(slot);
        assert!(matches!(probe.try_acquire_slot(), Acquire::Got(_)));
        // `record`/`record_raw`/`record_streamed` forward to the inner sink.
        probe.record(Record {
            db: 0,
            key: b"tiny".to_vec(),
            value: b"v".to_vec(),
            expire: None,
        });
        assert_eq!(
            probe.record_raw(0, b"rk", keyspace::ValueRef::Bytes(b"v"), None),
            keyspace::snapshot_stream::SinkRecord::Admitted
        );
        assert!(
            matches!(
                probe.record_streamed(Box::new(DummyStreamed)),
                keyspace::snapshot_stream::StreamedStatus::Admitted
            ),
            "streamed record admitted"
        );
        // `abort_sink`/`aborted` forward too, and the parked waiter wakes as a failure.
        probe.abort_sink();
        assert!(probe.aborted());
        assert!(
            !probe.wait_not_hard_blocked(),
            "aborted waiter reports failure, never parks (the trait default is true)"
        );
        drop(probe);
        // `finish` wakes the writer through `done` (`abort_sink` alone does not stop
        // it); the aborted writer stops without replacing any file.
        probe_shared.borrow_mut().finish(false);
        drop(probe_shared);
        drop(probe_cancelled);
        probe_handle
            .wait()
            .expect_err("aborted probe writer reports the abort");
        let _ = std::fs::remove_file(&probe_path);

        // Production path: one over-cap string and one over-cap non-list object through
        // the real `snapshot_step` gate, which needs the forwarded `hard_cap`,
        // `try_acquire_slot` and `record_encoded`. The object is a zset test value, not
        // a quicklist: quicklists above `clone_max` (clamped to the 1024 B cap here)
        // take the writer-streamed view path since step 4, so a quicklist would no
        // longer exercise the over-cap object admission.
        let path = temp_path("production");
        let (sink, handle) =
            writer_rdb_with_cap(&path, 1 << 20, 1024, counts, None).expect("writer");
        let shared = Rc::new(RefCell::new(sink));
        let cancelled = Rc::new(Cell::new(false));
        let probe = DbSink {
            shared: shared.clone(),
            cancelled: cancelled.clone(),
        };
        drop(probe);
        let mut db = keyspace::Db::new();
        db.set(b"bigstr", &vec![b'x'; 2048], None);
        // A non-list object over the cap. Safe installer (the server forbids `unsafe`):
        // the keyspace owns the raw object behind a `test-hooks` gate, never in
        // production builds.
        keyspace::test_value::install(&mut db, b"bigobj", &big_object_payload(1024), None);
        db.start_snapshot(Box::new(DbSink {
            shared: shared.clone(),
            cancelled: cancelled.clone(),
        }));
        while db.snapshot_step() {
            std::thread::yield_now();
        }
        assert_eq!(
            db.snapshot_views_attached(),
            0,
            "a non-list object takes the over-cap object path, never the view path"
        );
        loop {
            match db.finish_snapshot() {
                Some(_sink) => break,
                None => std::thread::yield_now(),
            }
        }
        assert!(!shared.borrow().failed(), "snapshot must not fail");
        // As in `Server::snapshot_tick`, the traversal returning the `DbSink` wrapper
        // is not enough: the inner sink must be finished so the writer sees `done`.
        shared.borrow_mut().finish(true);
        assert_eq!(
            handle.recorded_keys(),
            2,
            "both over-cap records are counted"
        );
        handle.wait().expect("dump commits");
        // RDB compresses the repetitive payloads, so look for the literal keys (as the
        // keyspace production-gate tests do) rather than decoding the value bytes.
        let bytes = std::fs::read(&path).expect("dump");
        for key in [b"bigstr".as_slice(), b"bigobj".as_slice()] {
            assert!(
                bytes.windows(key.len()).any(|w| w == key),
                "over-cap key {} round-trips, dump is {} bytes",
                String::from_utf8_lossy(key),
                bytes.len()
            );
        }
        drop(db);
        let _ = std::fs::remove_file(&path);
    }

    /// A large list streams through the `DbSink`-wrapped writer as a view: while the writer
    /// is held the queued view estimate is visible through the wrapper (so a missing
    /// `record_streamed` forward, which would drop the view instead of streaming it,
    /// fails the estimate assert), and at the end the buffered peak stays far below the
    /// list size (so the same regression fails the memory assert).
    #[test]
    fn db_sink_streams_large_lists_as_views() {
        let mut counts = [(0usize, 0usize); 16];
        counts[0] = (1, 0);
        let path = temp_path("view");
        let (sink, handle) =
            writer_rdb_with_cap(&path, 1 << 20, 1024, counts, None).expect("writer");
        // Hold the writer so the queued view is observable before it is written.
        handle.test_hold_writer(true);
        let shared = Rc::new(RefCell::new(sink));
        let cancelled = Rc::new(Cell::new(false));
        let mut db = keyspace::Db::new();
        let mut w = db.list_create(b"biglist");
        // Force a quicklist regardless of the fill setting (nothing in this binary
        // reconfigures it, but the limit wording must not decide the path): the empty
        // listpack converts at once, so every push below lands in quicklist nodes.
        w.try_convert_growing(1 << 20, 1 << 20);
        for i in 0..8 {
            w.push(keyspace::list::End::Tail, &vec![b'y' + i as u8; 300])
                .expect("push");
        }
        drop(w);
        assert_eq!(
            db.encoding(b"biglist"),
            Some(keyspace::Encoding::Quicklist),
            "the view test needs a quicklist"
        );
        // `clone_max` below the list size (the production `start_bgsave` clamps it to the
        // hard cap the same way): the list must take the view path, never the whole
        // record encode.
        db.start_snapshot_with_clone_max(
            Box::new(DbSink {
                shared: shared.clone(),
                cancelled: cancelled.clone(),
            }),
            512,
        );
        while db.snapshot_views_attached() == 0 && db.snapshot_step() {}
        assert_eq!(
            db.snapshot_views_attached(),
            1,
            "the traversal attached no view through DbSink"
        );
        assert!(
            handle.test_view_estimate() > 0,
            "the queued view estimate must be visible through the DbSink forward"
        );
        handle.test_hold_writer(false);
        while db.snapshot_step() {
            std::thread::yield_now();
        }
        loop {
            match db.finish_snapshot() {
                Some(_sink) => break,
                None => std::thread::yield_now(),
            }
        }
        assert!(!shared.borrow().failed(), "snapshot must not fail");
        shared.borrow_mut().finish(true);
        assert_eq!(handle.recorded_keys(), 1, "the view is counted");
        let peak_memory = handle.peak_memory_bytes();
        handle.wait().expect("dump commits");
        assert!(
            peak_memory < 1024,
            "peak buffered memory {peak_memory} B: the list was buffered, not streamed"
        );
        let bytes = std::fs::read(&path).expect("dump");
        assert!(
            bytes.windows(7).any(|w| w == b"biglist"),
            "the streamed list round-trips, dump is {} bytes",
            bytes.len()
        );
        drop(db);
        let _ = std::fs::remove_file(&path);
    }

    /// A large quicklist for the held-view server tests: forced to a quicklist regardless
    /// of the fill setting, over `clone_max` so it takes the writer-streamed view path.
    fn big_quicklist(db: &mut keyspace::Db, key: &[u8]) {
        let mut w = db.list_create(key);
        w.try_convert_growing(1 << 20, 1 << 20);
        for i in 0..8 {
            w.push(keyspace::list::End::Tail, &vec![b'y' + i as u8; 300])
                .expect("push");
        }
        drop(w);
        assert_eq!(
            db.encoding(key),
            Some(keyspace::Encoding::Quicklist),
            "the held-view tests need a quicklist"
        );
    }

    /// A BGSAVE waiting on a writer-held view polls with a nonzero timeout and still
    /// completes: while the view is open the executor has nothing to step, so
    /// `snapshot_steps_inline` is false (the event loop polls with 1 ms in
    /// `network.rs`, never with a zero timeout that spins) and `snapshot_stalled` is
    /// true (the synchronous SAVE sleeps instead of burning a core). The view is
    /// attached through a write hook, so the scan is still unfinished: the stall must
    /// come from `snapshot_views_pending`, not from the scan-finished disjunct.
    #[test]
    fn bgsave_waiting_on_held_view_polls_nonzero_and_completes() {
        let mut server = Server::new();
        let dir = temp_path("held-view");
        std::fs::create_dir_all(&dir).expect("dir");
        server.snapshot_dir = dir.clone();
        big_quicklist(server.store.db(0).expect("database index"), b"big");
        let mut counts = [(0usize, 0usize); 16];
        counts[0] = (1, 0);
        let path = temp_path("held-view-dump");
        let (sink, handle) =
            writer_rdb_with_cap(&path, 1 << 20, 1024, counts, None).expect("writer");
        // Hold the writer inside the view: once attached, the view stays open until the
        // test releases it, so the predicates below are stable, not racy.
        handle.test_hold_in_view(true);
        let shared = Rc::new(RefCell::new(sink));
        let cancelled = Rc::new(Cell::new(false));
        server
            .store
            .db(0)
            .expect("db0")
            .start_snapshot_with_clone_max(
                Box::new(DbSink {
                    shared: shared.clone(),
                    cancelled: cancelled.clone(),
                }),
                keyspace::DEFAULT_CLONE_MAX_BYTES,
            );
        server.snapshot = Some(SnapshotRun {
            sink: shared.clone(),
            cancelled: cancelled.clone(),
            handle: Some(handle),
            run: None,
            policy_hold: None,
            dbs: vec![0],
            next_db: 0,
            started: std::time::Instant::now(),
            traversal_done: false,
            killed: false,
            changes_at_start: server.rdb_changes_since_last_save,
            total: 1,
            traversal_ns: 0,
            traversal_slice_ns: 0,
        });
        // A write hook attaches the view without advancing the scan.
        {
            let db = server.store.db(0).expect("database index");
            let mut w = db.list_write(b"big").expect("list").expect("writable");
            w.push(keyspace::list::End::Head, &[b'z'; 100])
                .expect("push");
        }
        let db = server.store.db(0).expect("database index");
        assert_eq!(
            db.snapshot_views_attached(),
            1,
            "the hook attached the view"
        );
        assert!(!db.snapshot_scan_finished(), "the scan is still unfinished");
        assert!(
            db.snapshot_views_pending(),
            "the view is held by the writer"
        );
        // The event loop must not step (nothing to do) and must not spin: a zero
        // poll timeout here would burn a core until the writer drains the view.
        assert!(server.snapshot_active());
        assert!(
            !server.snapshot_steps_inline(),
            "while the view is held the loop polls with 1 ms, not zero"
        );
        assert!(
            server.snapshot_stalled(),
            "while the view is held the loop waits instead of spinning"
        );
        // Release the writer and let the BGSAVE complete through `snapshot_tick`.
        server
            .snapshot
            .as_mut()
            .expect("run")
            .handle
            .as_ref()
            .expect("writer handle")
            .test_hold_in_view(false);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        while server.snapshot.is_some() {
            assert!(
                std::time::Instant::now() < deadline,
                "BGSAVE did not complete after the release"
            );
            server.snapshot_tick(true);
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        assert!(server.rdb_last_bgsave_ok, "BGSAVE completed");
        std::fs::remove_dir_all(dir).ok();
        let _ = std::fs::remove_file(&path);
    }

    /// A synchronous SAVE completes while the writer is held inside a view: the SAVE
    /// loop ticks and sleeps 1 ms while stalled, then commits once the writer drains.
    /// The hold is armed through the test-only BGSAVE hook and released from a helper
    /// thread through the stashed wait handle (`StreamHandle` is not `Clone + Send`).
    #[test]
    fn save_completes_while_writer_held() {
        let mut server = Server::new();
        let dir = temp_path("save-held");
        std::fs::create_dir_all(&dir).expect("dir");
        server.snapshot_dir = dir.clone();
        big_quicklist(server.store.db(0).expect("database index"), b"big");
        // Lower the view threshold so the test list streams instead of encoding whole.
        server
            .config
            .insert(b"snapshot-clone-max-bytes".to_vec(), b"512".to_vec());
        HOLD_NEXT_BGSAVE_WRITER.store(true, std::sync::atomic::Ordering::Release);
        let releaser = std::thread::spawn(|| {
            let handle = loop {
                if let Some(handle) = held_writer_handle().take() {
                    break handle;
                }
                std::thread::sleep(std::time::Duration::from_millis(5));
            };
            std::thread::sleep(std::time::Duration::from_millis(300));
            handle.test_hold_in_view(false);
        });
        server
            .save_rdb()
            .expect("SAVE completes while the writer is held");
        releaser.join().expect("releaser joins");
        assert!(server.rdb_last_bgsave_ok, "SAVE completed");
        let bytes = std::fs::read(dir.join("dump.rdb")).expect("dump");
        assert!(
            bytes.windows(3).any(|w| w == b"big"),
            "the streamed list is in the dump, {} bytes",
            bytes.len()
        );
        std::fs::remove_dir_all(dir).ok();
    }

    /// Incompressible bytes for the over-cap record (never LZF-shrunk below the cap).
    fn production_g14_payload(len: usize, mut x: u32) -> Vec<u8> {
        (0..len)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 17;
                x ^= x << 5;
                (x & 0xff) as u8
            })
            .collect()
    }

    /// H1 (Opus final 2b P2): the REAL production over-cap wait pumps the head
    /// clone. `Db::set` → `record_before_write` → `wait_sink_pumping` →
    /// `DbSink::park_not_hard_blocked`; the pump seals the unsealed head clone,
    /// the writer reaches the queued over-cap record and releases the slot.
    ///
    /// Guard: the `unsafe { pump_in_wait() }` in `wait_sink_pumping`. Removing
    /// it deadlocks this executor wait (the test's 10 s `set_test_wait_deadline`
    /// ends it and the assertions fail) — the A3/C5 production shape.
    fn production_g14_head_clone(fields: usize, value_len: usize, q8: bool) {
        let dir = temp_path(&format!("g14-production-{fields}-{value_len}"));
        std::fs::create_dir_all(&dir).expect("create dir");
        let mut server = Server::new();
        server.snapshot_dir = dir.clone();
        {
            let db = server.store.db(0).expect("db0");
            let mut h = db.hash_create(b"h");
            for i in 0..fields {
                h.set(
                    format!("f{i:04}").as_bytes(),
                    &vec![b'x'; value_len],
                    -1,
                    false,
                );
            }
            drop(h);
            // The old value is over-cap, so replacing it hits the executor's
            // over-cap wait in `record_before_write`.
            db.set_raw(b"s", &production_g14_payload(8 * 1024, 0x1234_5678), None);
        }
        let mut counts = [(0usize, 0usize); 16];
        counts[0] = (3, 0);
        // A small hard cap makes the 8 KiB records over-cap.
        let (sink, handle) = keyspace::snapshot_stream::writer_rdb_with_cap(
            dir.join("dump.rdb"),
            512 * 1024 * 1024,
            1024,
            counts,
            None,
        )
        .expect("writer");
        let wait = sink.hard_wait_handle().expect("wait handle");
        let shared = Rc::new(RefCell::new(sink));
        let cancelled = Rc::new(Cell::new(false));
        let run = keyspace::new_run();
        #[allow(clippy::disallowed_methods)] // FUNNEL TEST: direct attach (H1).
        server.store.db(0).expect("db0").start_snapshot_run(
            Box::new(DbSink {
                shared: shared.clone(),
                cancelled: cancelled.clone(),
            }),
            keyspace::DEFAULT_CLONE_MAX_BYTES,
            &run,
        );
        assert_eq!(keyspace::run_open(run.id()), 1, "head clone open");
        // Queue an over-cap record behind the still-unsealed head clone: the
        // slot is held, so the executor's own write has to park in the gate.
        let big1 = production_g14_payload(8 * 1024, 0x9e37_79b9);
        assert_eq!(
            shared
                .borrow_mut()
                .record_raw(0, b"big1", keyspace::ValueRef::Bytes(&big1), None),
            keyspace::snapshot_stream::SinkRecord::Admitted
        );
        assert!(
            shared.borrow().hard_blocked(),
            "slot held behind the unsealed clone"
        );
        let parks0 = wait.test_gate_parks();
        let wakes0 = wait.test_gate_wakes();
        keyspace::snapshot_stream::set_test_wait_deadline(Some(
            Instant::now() + Duration::from_secs(10),
        ));
        let t0 = Instant::now();
        // The executor's own write through the production path.
        server.store.db(0).expect("db0").set(b"s", b"new", None);
        let elapsed = t0.elapsed();
        keyspace::snapshot_stream::set_test_wait_deadline(None);
        // q8 gates the release-only `< 1 s` assert; keep it used in debug/Miri.
        let _ = q8;
        let parks = wait.test_gate_parks() - parks0;
        let wakes = wait.test_gate_wakes() - wakes0;
        let aborted = shared.borrow().aborted()
            || cancelled.get()
            || !server.store.db(0).expect("db0").snapshot_present();
        eprintln!(
            "G14 production: fields={fields} value_len={value_len} elapsed={elapsed:?} parks={parks} wakes={wakes} open={} aborted={aborted}",
            keyspace::open_count()
        );
        assert!(
            parks > 0 && wakes > 0,
            "the executor really parked (and woke) in the DbSink gate: parks={parks} wakes={wakes}"
        );
        assert!(
            !aborted,
            "the executor's over-cap wait was released (not timed out/aborted)"
        );
        assert_eq!(
            keyspace::open_count(),
            0,
            "the wait pump sealed the head clone"
        );
        // Q8: only the ignored 100 MiB release gate asserts the ADR's "< 1 s"
        // acceptance, after the abort/release/completion checks so a timeout
        // reports its cause instead of only "took 10s". The always-run 1 MiB
        // variant keeps only the 5 s regression bound (a loaded parallel
        // release run must not flake the Q8 acceptance).
        #[cfg(all(not(miri), not(debug_assertions)))]
        if q8 {
            assert!(
                elapsed < Duration::from_secs(1),
                "Q8 G14 acceptance: the over-cap wait pumps the head clone in < 1 s in release, took {elapsed:?}"
            );
        }
        #[cfg(not(miri))]
        assert!(
            elapsed < Duration::from_secs(5),
            "G14 regression bound: the over-cap wait pumps the head clone in < 5 s, took {elapsed:?}"
        );
        // Finish the save through the production tick.
        server.snapshot = Some(SnapshotRun {
            sink: shared.clone(),
            cancelled,
            handle: Some(handle),
            run: Some(run),
            policy_hold: Some(keyspace::PolicyHold::acquire()),
            dbs: vec![0],
            next_db: 0,
            started: Instant::now(),
            traversal_done: false,
            killed: false,
            changes_at_start: server.rdb_changes_since_last_save,
            total: 3,
            traversal_ns: 0,
            traversal_slice_ns: 0,
        });
        let end = Instant::now() + Duration::from_secs(60);
        while server.snapshot.is_some() {
            assert!(Instant::now() < end, "save did not finish");
            server.snapshot_tick(false);
            std::thread::yield_now();
        }
        assert!(server.rdb_last_bgsave_ok, "the save commits");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// The gate-sized production G14 shape: ~1 MiB head clone.
    #[test]
    fn g14_production_dbsink_over_cap_wait_pumps_head_clone() {
        production_g14_head_clone(2000, 512, false);
    }

    /// The true production G14 scale: 200 × 512 KiB = 100 MiB head clone.
    /// Ignored by default (too slow for the per-profile gates); run explicitly
    /// in release to record the production number.
    #[test]
    #[ignore = "100 MiB production G14 measurement; run explicitly in release"]
    fn g14_production_dbsink_over_cap_wait_pumps_head_clone_100mb() {
        production_g14_head_clone(200, 512 * 1024, true);
    }
}

/// Fix2 (both builds): BGSAVE does no filesystem work on the event loop. Fresh temp
/// folders only; every directory below is removed by its own test.
#[cfg(test)]
mod fix2_bgsave_fs_tests {
    use super::*;
    use std::path::PathBuf;
    use std::time::{Duration, Instant};

    fn fresh_dir(name: &str) -> PathBuf {
        static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        let dir = std::env::temp_dir().join(format!(
            "ferrokv-fix2-srv-{name}-{}-{n}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).expect("fresh temp dir");
        dir
    }

    fn run_bgsave_to_end(server: &mut Server) {
        let deadline = Instant::now() + Duration::from_secs(60);
        while server.snapshot.is_some() {
            assert!(
                Instant::now() < deadline,
                "BGSAVE did not finish (bounded wait)"
            );
            server.snapshot_tick(false);
            std::thread::yield_now();
        }
    }

    /// The synchronous part of `start_bgsave` performs no filesystem calls and the
    /// thread spawn plus CPU-pinning setup is trivially cheap. The `Instant` here is
    /// the test-only timer for `snapshot_thread::spawn` and the writer-thread spawn:
    /// both spawns (and the pinning option they carry into the new threads) happen
    /// before the reply, and the 1 s bound is two orders of magnitude above a spawn
    /// (~0.1 ms) yet far below the 35-1485 ms BGSAVE-reply stalls this fix removes.
    #[test]
    fn bgsave_sync_path_does_no_fs_and_spawns_quickly() {
        let mut server = Server::new();
        let dir = fresh_dir("nofs");
        server.snapshot_dir = dir.clone();
        server.store.db(0).expect("db").set(b"k", b"v", None);
        keyspace::snapshot_stream::test_reset_sync_fs_ops();
        let started = Instant::now();
        server.start_bgsave().expect("start_bgsave stays sync-Ok");
        let elapsed = started.elapsed();
        assert_eq!(
            keyspace::snapshot_stream::test_sync_fs_ops(),
            0,
            "start_bgsave must do no fs on the event loop (both builds)"
        );
        assert!(
            elapsed < Duration::from_secs(1),
            "spawn + pinning setup must be trivially cheap, took {elapsed:?}"
        );
        run_bgsave_to_end(&mut server);
        assert!(server.rdb_last_bgsave_ok, "BGSAVE commits");
        assert!(
            server
                .info_persistence()
                .contains("rdb_last_bgsave_status:ok\r\n"),
            "status ok"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A temp-create failure never fails the BGSAVE reply: `start_bgsave` (and
    /// `bgsave_command`) succeed synchronously and the failure surfaces
    /// asynchronously as `rdb_last_bgsave_status:err` plus the warning log, like
    /// Valkey's failed child. Synchronous SAVE keeps its synchronous error.
    #[test]
    fn bgsave_temp_create_failure_is_async_with_err_status() {
        let mut server = Server::new();
        let base = fresh_dir("asyncfail");
        // The parent directory does not exist, so the writer thread's exclusive
        // create fails with NotFound long after the reply was sent.
        server.snapshot_dir = base.join("no-such-dir");
        server.store.db(0).expect("db").set(b"k", b"v", None);
        let reply = server.bgsave_command(&[b"BGSAVE".to_vec()]);
        assert_eq!(
            reply,
            b"+Background saving started\r\n".to_vec(),
            "the BGSAVE reply stays started even when the temp create will fail"
        );
        run_bgsave_to_end(&mut server);
        assert!(!server.rdb_last_bgsave_ok, "failed save reports err");
        assert!(
            server
                .info_persistence()
                .contains("rdb_last_bgsave_status:err\r\n"),
            "INFO reports rdb_last_bgsave_status:err"
        );
        let detail = server.rdb_last_bgsave_error.clone().unwrap_or_default();
        assert!(
            !detail.is_empty(),
            "the async failure carries the writer error for the warning log"
        );
        std::fs::remove_dir_all(&base).ok();
    }

    /// Synchronous SAVE on the same unwritable layout fails synchronously (it joins
    /// the failed writer before returning).
    #[test]
    fn save_with_unwritable_dir_fails_synchronously() {
        let mut server = Server::new();
        let base = fresh_dir("savesync");
        server.snapshot_dir = base.join("no-such-dir");
        server.store.db(0).expect("db").set(b"k", b"v", None);
        let error = server.save_rdb().expect_err("SAVE must fail");
        assert_eq!(error.to_string(), "RDB save failed");
        assert!(!server.rdb_last_bgsave_ok, "failed save reports err");
        assert!(
            server
                .info_persistence()
                .contains("rdb_last_bgsave_status:err\r\n"),
            "INFO reports rdb_last_bgsave_status:err"
        );
        assert!(
            server.rdb_last_bgsave_error.is_some_and(|m| !m.is_empty()),
            "the warning log detail is stored"
        );
        std::fs::remove_dir_all(&base).ok();
    }
}

/// ADR-0010 (c) step 2a-iii server clone tests (scheme C, attach switched on
/// per test). Gated off the thread build, where 2a does not attach.
#[cfg(all(test, not(feature = "snapshot-thread")))]
mod clone_server_tests {
    use super::*;
    use crate::notify::tests::{client, run};
    use crate::rdb_load::LoadOptions;
    use std::collections::HashSet;
    use std::path::{Path, PathBuf};
    use std::time::{Duration, Instant};

    /// These tests share process-global clone state (the writer count lie and
    /// the bio counters); keep them out of each other's way under `cargo test`.
    static SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

    fn serial() -> std::sync::MutexGuard<'static, ()> {
        SERIAL.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Bounds a call that would otherwise hang forever if its guard is removed
    /// (M4). After `timeout` an armed watchdog aborts the test process; nextest
    /// runs one process per test, so this is a clean failure, not a CI hang.
    /// Disarmed by `Drop` on the normal path.
    struct HangWatchdog {
        armed: std::sync::Arc<std::sync::atomic::AtomicBool>,
        handle: Option<std::thread::JoinHandle<()>>,
    }
    impl HangWatchdog {
        fn arm(name: &'static str, timeout: Duration) -> Self {
            let armed = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
            let flag = std::sync::Arc::clone(&armed);
            let handle = std::thread::spawn(move || {
                let start = Instant::now();
                while flag.load(std::sync::atomic::Ordering::Acquire) {
                    if start.elapsed() >= timeout {
                        eprintln!(
                            "{name}: watchdog fired after {timeout:?}; a missing pump hangs here"
                        );
                        std::process::abort();
                    }
                    std::thread::sleep(Duration::from_millis(10));
                }
            });
            Self {
                armed,
                handle: Some(handle),
            }
        }
    }
    impl Drop for HangWatchdog {
        fn drop(&mut self) {
            self.armed
                .store(false, std::sync::atomic::Ordering::Release);
            if let Some(handle) = self.handle.take() {
                let _ = handle.join();
            }
        }
    }

    fn args(parts: &[&[u8]]) -> Vec<Vec<u8>> {
        parts.iter().map(|part| part.to_vec()).collect()
    }

    fn fresh_dir(name: &str) -> PathBuf {
        static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        let dir = std::env::temp_dir().join(format!(
            "ferrokv-clone-srv-{name}-{}-{n}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).expect("fresh temp dir");
        dir
    }

    /// Any writer temp file (`dump.rdb.tmp-*`) still left in `dir`.
    fn tmp_files_left(dir: &Path) -> usize {
        std::fs::read_dir(dir)
            .map(|it| {
                it.filter_map(Result::ok)
                    .filter(|e| e.file_name().to_string_lossy().contains(".tmp-"))
                    .count()
            })
            .unwrap_or(0)
    }

    /// Test-only W′ park guard: it releases the writer park on `Drop`, so a
    /// panicking test cannot leave the writer parked forever (`cargo test`
    /// would hang on the join). Call [`Self::disarm`] when the test wants the
    /// writer to proceed before the end of its scope.
    struct RenameParkGuard;

    impl RenameParkGuard {
        fn arm() -> Self {
            keyspace::snapshot_stream::test_reset_parked_before_rename();
            keyspace::snapshot_stream::test_hold_before_rename(true);
            Self
        }
        fn disarm(self) {
            keyspace::snapshot_stream::test_hold_before_rename(false);
        }
    }

    impl Drop for RenameParkGuard {
        fn drop(&mut self) {
            keyspace::snapshot_stream::test_hold_before_rename(false);
        }
    }

    fn info_field(server: &mut Server, section: &[u8], field: &str) -> String {
        let reply = server.info(false, &args(&[b"INFO", section]));
        let text = String::from_utf8_lossy(&reply).into_owned();
        text.lines()
            .find_map(|line| line.strip_prefix(&format!("{field}:")))
            .unwrap_or_else(|| panic!("{field} missing in INFO"))
            .to_string()
    }

    fn clone_counters(server: &mut Server) -> (usize, usize, usize) {
        (
            info_field(server, b"persistence", "snapshot_clone_bytes")
                .parse()
                .expect("clone bytes"),
            info_field(server, b"persistence", "snapshot_clone_pin_bytes")
                .parse()
                .expect("clone pin bytes"),
            info_field(server, b"persistence", "snapshot_clones_open")
                .parse()
                .expect("clones open"),
        )
    }

    /// The M3 assertion: the **Run's own** counters (a handle kept after the
    /// server took the run) end at zero. Unlike the INFO fields, which read
    /// `self.snapshot.run` (already `None`), these counters cannot be vacuous.
    /// Bio may still be draining the abort's queued items: wait (bounded).
    fn assert_run_charges_drained(server: &Server, context: &str) {
        let counters = server
            .snapshot_last_run_counters
            .as_ref()
            .unwrap_or_else(|| {
                panic!("{context}: a finished attached run must record its counters")
            });
        let end = Instant::now() + Duration::from_secs(60);
        loop {
            let (bytes, pin) = (counters.bytes(), counters.pin());
            if bytes == 0 && pin == 0 {
                return;
            }
            assert!(
                Instant::now() < end,
                "{context}: the run's clone charges did not drain: bytes={bytes} pin={pin}"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    fn member(i: usize, len: usize) -> Vec<u8> {
        let mut value = format!("m{i:06}").into_bytes();
        value.resize(len, b'x');
        value
    }

    /// A hashtable-encoded hash over 64 KiB (crosses the attach threshold).
    /// `volatile_field` gives field 0 an absolute millisecond expiry, which
    /// forces HASH_2 at attach (invariant #16).
    fn large_hash(
        db: &mut keyspace::Db,
        key: &[u8],
        fields: usize,
        value_len: usize,
        volatile_field: Option<i64>,
    ) {
        let mut hash = db.hash_create(key);
        for i in 0..fields {
            let field = format!("f{i:04}");
            let expiry = if i == 0 {
                volatile_field.unwrap_or(-1)
            } else {
                -1
            };
            hash.set(field.as_bytes(), &vec![b'x'; value_len], expiry, false);
        }
        drop(hash);
        assert_eq!(
            db.encoding(key),
            Some(keyspace::Encoding::Hashtable),
            "the test hash must be hashtable-encoded"
        );
    }

    /// A hashtable-encoded set over 64 KiB.
    fn large_set(db: &mut keyspace::Db, key: &[u8], members: usize, member_len: usize) {
        let first = member(0, member_len);
        let mut set = db.set_create_for_add(key, &first, members);
        assert!(set.add(&first));
        for i in 1..members {
            assert!(set.add(&member(i, member_len)));
        }
        drop(set);
        assert_eq!(
            db.encoding(key),
            Some(keyspace::Encoding::Hashtable),
            "the test set must be hashtable-encoded"
        );
    }

    fn big_hash(server: &mut Server, db: u32, key: &[u8]) {
        large_hash(server.store.db(db).expect("db"), key, 1200, 512, None);
    }

    fn start_attached(server: &mut Server, dir: &Path) {
        server.snapshot_dir = dir.to_path_buf();
        set_clone_attach(server, true);
        server.start_bgsave().expect("BGSAVE start");
    }

    /// M8: `start_bgsave` re-reads `snapshot-clone-attach`, so a test that wants
    /// the attach-off path must set the config, not only the runtime field.
    fn set_clone_attach(server: &mut Server, on: bool) {
        server.clone_attach = on;
        server.config.insert(
            b"snapshot-clone-attach".to_vec(),
            if on { b"yes".to_vec() } else { b"no".to_vec() },
        );
    }

    /// Drives ticks until the traversal is done, leaving the clone tail.
    fn tick_until_tail(server: &mut Server) {
        let end = Instant::now() + Duration::from_secs(60);
        loop {
            assert!(Instant::now() < end, "BGSAVE never reached the clone tail");
            if server
                .snapshot
                .as_ref()
                .is_none_or(|run| run.traversal_done)
            {
                break;
            }
            server.snapshot_tick(false);
            std::thread::yield_now();
        }
        assert!(server.snapshot.is_some(), "the run ended before the kill");
    }

    /// B1: hold the per-tick clone pump so an attached clone cannot seal. The
    /// traversal still runs, so a tail test reaches `traversal_done` with the
    /// clone still open; release lets the next tick pump and seal.
    /// `process_command` never ticks, so a command run while the pump is held
    /// does not pump inside the command window; the hold there is harmless belt.
    fn hold_tail_pump(server: &mut Server, hold: bool) {
        server.snapshot_test_hold_clone_pump = hold;
    }

    /// M1: a held tail never pumped, so it has no queued clone bytes and the
    /// kill's discard/bio-discharge path would be vacuous. Take one single-step
    /// pump, exactly as `end_block_window` does, and require the run's charged
    /// bytes to rise above its pin while the clone stays open.
    fn queue_tail_clone_bytes(server: &mut Server) {
        let counters = server
            .snapshot
            .as_ref()
            .expect("active run")
            .run_counters()
            .expect("run counters");
        let pin = counters.pin();
        server.store.snapshot_pump(Instant::now());
        assert!(
            counters.bytes() > pin,
            "the tail clone has queued bytes above the pin ({} <= {pin})",
            counters.bytes()
        );
        assert!(
            keyspace::open_count() > 0,
            "the clone is still open after the charge pump"
        );
    }

    fn tick_to_end(server: &mut Server) {
        let end = Instant::now() + Duration::from_secs(60);
        while server.snapshot.is_some() {
            assert!(Instant::now() < end, "BGSAVE did not finish");
            server.snapshot_tick(false);
            std::thread::yield_now();
        }
    }

    /// The sanctioned start-of-save attach entry for these tests (the production
    /// call site is in `start_bgsave`; every other caller is denied).
    #[allow(clippy::disallowed_methods)] // FUNNEL TEST: direct start-of-save attach (2a-iii server tests).
    fn start_clone_run(
        db: &mut keyspace::Db,
        sink: Box<dyn keyspace::SnapshotSink>,
        run: &keyspace::Run,
    ) {
        db.start_snapshot_run(sink, keyspace::DEFAULT_CLONE_MAX_BYTES, run);
    }

    /// A clone-capable sink for setting up a leaked clone without a server run.
    struct CloneSink;
    impl keyspace::SnapshotSink for CloneSink {
        fn record(&mut self, _record: keyspace::Record) {}
        fn supports_clones(&self) -> bool {
            true
        }
        fn record_clones(
            &mut self,
            _batch: Vec<keyspace::CloneRecord>,
        ) -> Result<(), Vec<keyspace::CloneRecord>> {
            Ok(())
        }
    }

    /// Finish only the Db traversal, leaving the attached clones open (the
    /// clone-tail shape).
    fn finish_db_traversal(db: &mut keyspace::Db) {
        let end = Instant::now() + Duration::from_secs(60);
        loop {
            assert!(Instant::now() < end, "traversal did not finish");
            if let Some(sink) = db.finish_snapshot() {
                drop(sink);
                return;
            }
            if !db.snapshot_step() {
                std::thread::yield_now();
            }
        }
    }

    // ---------------------------------------------------------------------
    // DbSink forwarding (Opus item 4)
    // ---------------------------------------------------------------------

    /// `DbSink` forwards every clone-related `SnapshotSink` method. Guard: the
    /// `supports_clones`/`record_clones` forwards in the `DbSink` impl; without
    /// them `start_snapshot_run` never attaches, so `open_count()` stays 0.
    #[test]
    fn db_sink_forwards_clone_sink_methods() {
        let _serial = serial();
        let mut counts = [(0usize, 0usize); 16];
        counts[0] = (1, 0);
        let dir = fresh_dir("dbsink-fwd");
        let path = dir.join("dump.rdb");
        let (sink, handle) =
            keyspace::snapshot_stream::writer_rdb_with_cap(&path, 1 << 20, 1 << 20, counts, None)
                .expect("writer");
        let shared = Rc::new(RefCell::new(sink));
        let cancelled = Rc::new(Cell::new(false));
        let mut db = keyspace::Db::new();
        big_hash_db(&mut db, b"h");
        let run = keyspace::new_run();
        start_clone_run(
            &mut db,
            Box::new(DbSink {
                shared: shared.clone(),
                cancelled: cancelled.clone(),
            }),
            &run,
        );
        assert!(
            shared.borrow().supports_clones(),
            "the RDB writer supports clones"
        );
        assert_eq!(
            keyspace::open_count(),
            1,
            "DbSink must forward supports_clones/record_clones"
        );
        // `set_clone_head`/`abort_sink`/`aborted` forward too.
        let probe = DbSink {
            shared: shared.clone(),
            cancelled: cancelled.clone(),
        };
        probe.set_clone_head(0x1234);
        assert_eq!(
            handle.test_clone_head(),
            0x1234,
            "set_clone_head must forward to the inner sink"
        );
        probe.abort_sink();
        assert!(probe.aborted(), "abort_sink/aborted must forward");
        // A cancelled wrapper refuses a batch even when its shared sink is
        // fresh and NOT aborted, so the refusal really comes from `cancelled`
        // (the caller's attach guard then aborts and unmarks).
        let fresh_path = dir.join("dump-fresh.rdb");
        let (fresh_sink, fresh_handle) = keyspace::snapshot_stream::writer_rdb_with_cap(
            &fresh_path,
            1 << 20,
            1 << 20,
            [(0usize, 0usize); 16],
            None,
        )
        .expect("fresh writer");
        let fresh = Rc::new(RefCell::new(fresh_sink));
        assert!(
            !fresh.borrow().aborted(),
            "the fresh shared sink starts un-aborted"
        );
        let mut refused = DbSink {
            shared: fresh.clone(),
            cancelled: Rc::new(Cell::new(true)),
        };
        assert!(
            refused.record_clones(Vec::new()).is_err(),
            "a cancelled DbSink must refuse a clone batch"
        );
        assert!(
            !fresh.borrow().aborted(),
            "the refusal came from `cancelled`, not an aborted inner sink"
        );
        fresh.borrow_mut().finish(false);
        drop(refused);
        drop(fresh);
        fresh_handle
            .wait()
            .expect_err("the aborted fresh writer reports the abort");
        keyspace::abort_run(run.id());
        shared.borrow_mut().finish(false);
        drop(db);
        handle
            .wait()
            .expect_err("the aborted writer reports the abort");
        std::fs::remove_dir_all(&dir).ok();
    }

    fn big_hash_db(db: &mut keyspace::Db, key: &[u8]) {
        large_hash(db, key, 1200, 512, None);
    }

    /// A clone-capable sink that refuses its batch must fail the save (and the
    /// attach guard must unmark everything). Guard: the refusal arm in
    /// `Db::start_snapshot_run` (`sink.abort_sink()` plus the attach guard's
    /// `abort_run`); without it a dump missing the attached keys is committed.
    #[test]
    fn clone_sink_refusal_fails_the_save() {
        let _serial = serial();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut server = Server::new();
            let dir = fresh_dir("refuse-save");
            big_hash(&mut server, 0, b"h");
            keyspace::snapshot_stream::set_clone_record_refusal(true);
            set_clone_attach(&mut server, true);
            server.snapshot_dir = dir.clone();
            server.start_bgsave().expect("the reply is still started");
            keyspace::snapshot_stream::set_clone_record_refusal(false);
            assert!(
                server
                    .snapshot
                    .as_ref()
                    .expect("run")
                    .sink
                    .borrow()
                    .aborted(),
                "the refusal aborted the shared sink"
            );
            assert_eq!(
                keyspace::open_count(),
                0,
                "the attach guard unmarked every table"
            );
            tick_to_end(&mut server);
            assert!(
                !server.rdb_last_bgsave_ok,
                "a refused attach fails the save"
            );
            assert_eq!(clone_counters(&mut server), (0, 0, 0));
            assert_run_charges_drained(&server, "refused save");
            std::fs::remove_dir_all(&dir).ok();
        }));
        keyspace::snapshot_stream::set_clone_record_refusal(false);
        if let Err(panic) = result {
            std::panic::resume_unwind(panic);
        }
    }

    // ---------------------------------------------------------------------
    // Release-mode run-start check (Opus item 3 / L2)
    // ---------------------------------------------------------------------

    /// A leaked foreign clone at run start is logged and aborted; the new save
    /// then attaches its own run and completes without hanging. Guard: the
    /// owner-scoped run-start check in `start_bgsave`; without it the next
    /// `start_snapshot_run` hits the "another run's clones open" assert
    /// (debug) or hangs the pump (release). (3-iv: the refusal aborts the
    /// leftovers and proceeds, rather than skipping the attach.)
    #[test]
    fn leaked_foreign_clone_is_logged_and_aborted() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("run-start");
        server.snapshot_dir = dir.clone();
        big_hash(&mut server, 0, b"h");
        // Attach a clone to a foreign run and finish only the traversal: the
        // clone is open and the Db snapshot is gone.
        let run = keyspace::new_run();
        {
            let db = server.store.db(0).expect("db");
            start_clone_run(db, Box::new(CloneSink), &run);
            finish_db_traversal(db);
        }
        assert_eq!(
            keyspace::open_count(),
            1,
            "the leaked clone is open at run start"
        );
        crate::commands::take_notice_log();
        set_clone_attach(&mut server, true);
        server
            .start_bgsave()
            .expect("BGSAVE starts without attaching");
        let log = crate::commands::take_notice_log();
        assert!(
            log.iter().any(|line| line.contains("clone attach refused")),
            "the run-start check logged the leak: {log:?}"
        );
        assert_eq!(
            keyspace::open_count(),
            1,
            "the leaked clone was aborted and the new save attached its own"
        );
        assert!(
            server.snapshot.as_ref().expect("run").run.is_some(),
            "the new save attaches after the refusal"
        );
        tick_to_end(&mut server);
        assert!(server.rdb_last_bgsave_ok, "the save commits");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// 4c fix round 2 item 5 / FQ-14 ceiling path (release only). The budget is
    /// driven into the CEILING regime (`k·T_last` above the ceiling and a
    /// deficit above it, so `min(deficit, max(cap, min(ceiling, k·T_last)))`
    /// equals the ceiling), and the per-call pump time is measured from the
    /// `pump_total_ns` delta. Calls the host descheduled (`wall − thread CPU >
    /// 100 µs`) are dropped, as are calls the engine reports as drained
    /// (`run_open == 0`) or stopped at the CLONE_AHEAD gate
    /// (`pump_ahead_gated` advanced): those returned early by design, not from
    /// budget under-use (4c fix3 F3). Every kept call must be ≤ ceiling + one
    /// copy step + 100 µs, and ≥ 90 % of kept calls must use ≥ 0.8 × the
    /// ceiling.
    ///
    /// Mutation that must FAIL: `A_ceiling_dropped` (drop `min(ceiling, ·)`):
    /// the budget becomes 5263 µs at T_last = 100 ms, so every kept call blows
    /// the bound.
    #[cfg(all(target_os = "linux", target_pointer_width = "64"))]
    #[cfg_attr(
        debug_assertions,
        ignore = "release timing gate (fixed ceiling # of calls)"
    )]
    #[test]
    fn pump_call_ceiling_cpu_bracket_within_budget() {
        // Thread CPU clock (FQ-14 filter); supplied by keyspace because this
        // crate forbids `unsafe`.
        let thread_cpu_us = || keyspace::test_thread_cpu_us().expect("Linux thread CPU clock");
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("ceiling-cpu-bracket");
        server.snapshot_dir = dir.clone();
        server.snapshot_slice_us = 20;
        server.snapshot_min_duty_pct = 5;
        server.snapshot_pump_cap_us = 500;
        server.snapshot_pump_max_us = 500;
        {
            let db = server.store.db(0).expect("db0");
            // Tiny entries so a 500 µs call actually copies many of them and
            // CLONE_AHEAD cannot bind; 6M outlasts the kept calls below even
            // at the gate-spec's 2.5-5x faster-host estimate.
            large_hash(db, b"h", 6_000_000, 8, None);
        }
        start_attached(&mut server, &dir);
        let run = server
            .snapshot
            .as_ref()
            .and_then(|run| run.run_ref())
            .map(|run| run.id())
            .expect("the save attached a run");
        keyspace::reset_snapshot_metrics();
        const TARGET: usize = 90;
        const MAX_CALLS: usize = 600;
        const CEILING_US: u64 = 500;
        let mut kept = 0usize;
        let mut reaching = 0usize;
        let mut violations = 0usize;
        let mut budget_seen = 0u64;
        let mut drained = 0usize;
        let mut gated_calls = 0usize;
        for _ in 0..MAX_CALLS {
            if kept >= TARGET || server.snapshot.is_none() {
                break;
            }
            if keyspace::run_open(run) == 0 {
                break;
            }
            std::thread::sleep(Duration::from_millis(20));
            server.snapshot_t_last_work_us = 100_000;
            let gated0 = keyspace::snapshot_metrics().pump_ahead_gated;
            let pump_before = keyspace::snapshot_metrics().pump_total_ns;
            let w0 = Instant::now();
            let c0 = thread_cpu_us();
            server.snapshot_tick(false);
            let wall_us = u64::try_from(w0.elapsed().as_micros()).unwrap_or(u64::MAX);
            let cpu_us = thread_cpu_us().saturating_sub(c0);
            let pump_us = keyspace::snapshot_metrics()
                .pump_total_ns
                .saturating_sub(pump_before)
                / 1_000;
            let open_after = keyspace::run_open(run);
            let gated = keyspace::snapshot_metrics().pump_ahead_gated > gated0;
            // FQ-14 filter: drop a call the host descheduled beyond the slack.
            if wall_us.saturating_sub(cpu_us) > 100 {
                continue;
            }
            // Engine-reported early exits are not budget samples (4c fix3
            // F3): the head drained, or CLONE_AHEAD stopped the call.
            if open_after == 0 {
                drained += 1;
                continue;
            }
            if gated {
                gated_calls += 1;
                continue;
            }
            budget_seen = budget_seen.max(server.snapshot_last_pump_budget_us);
            assert_eq!(
                server.snapshot_last_pump_budget_us, CEILING_US,
                "the ceiling regime must grant exactly the ceiling"
            );
            kept += 1;
            let step_us = keyspace::snapshot_metrics().copy_step_max_us;
            if pump_us > CEILING_US + step_us + 100 {
                violations += 1;
            }
            if pump_us * 10 >= CEILING_US * 8 {
                reaching += 1;
            }
        }
        assert!(
            kept >= TARGET,
            "only {kept} calls had work left and were not CLONE_AHEAD-gated \
             (need >= {TARGET}; drained {drained}, gated {gated_calls}, max {MAX_CALLS})"
        );
        assert!(
            budget_seen == CEILING_US,
            "the test never drove the ceiling regime (budget {budget_seen})"
        );
        assert_eq!(
            violations, 0,
            "{violations} kept calls exceeded ceiling {CEILING_US} + copy_step_max + 100 µs"
        );
        assert!(
            reaching * 10 >= kept * 9,
            "only {reaching}/{kept} kept calls reached 0.8 x ceiling {CEILING_US} µs"
        );
        tick_to_end(&mut server);
        assert!(server.rdb_last_bgsave_ok, "the save commits");
        std::fs::remove_dir_all(&dir).ok();
    }

    // ---------------------------------------------------------------------
    // Shutdown ordering and L-a (Opus item 2)
    // ---------------------------------------------------------------------

    /// Shutdown aborts the run's clones (and sends their queued items to bio)
    /// **before** `lazyfree::shutdown`. Guard: `abort_run` (with L-a's item
    /// hand-off) in `abort_snapshot_for_shutdown`; without L-a the items free
    /// inline and no bio job runs, and reordering past `lazyfree::shutdown`
    /// would take the inline path.
    #[test]
    fn shutdown_aborts_clones_before_bio_shutdown() {
        let _serial = serial();
        let _bio_serial = keyspace::lazyfree::SERIAL
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let _bio = keyspace::lazyfree::BioGuard::new();
        keyspace::lazyfree::ensure_started();
        let mut server = Server::new();
        big_hash(&mut server, 0, b"h");
        let run = keyspace::new_run();
        {
            let db = server.store.db(0).expect("db");
            start_clone_run(db, Box::new(CloneSink), &run);
            // M10: pump until a *whole* item is queued in the inbox. `run.bytes()`
            // also counts an empty pending buffer's capacity, so it is not enough
            // to prove the abort has an item to hand to bio (that was the flake:
            // the abort took no item, and the state drop discharged the buffer).
            let end = Instant::now() + Duration::from_secs(60);
            while keyspace::run_open(run.id()) == 0
                || encodings::hashtable::view::debug_open_inbox_queued() == 0
            {
                assert!(
                    Instant::now() < end,
                    "the clone never opened and queued a whole item"
                );
                server.store.snapshot_pump(Instant::now());
            }
            server.store.snapshot_pump(Instant::now());
        }
        assert_eq!(keyspace::open_count(), 1, "a clone is open at shutdown");
        assert_eq!(
            keyspace::run_open(run.id()),
            1,
            "the open clone belongs to this run (not a leaked foreign run)"
        );
        assert!(run.bytes() > 0, "the clone has queued charged items");
        let shared = Rc::new(RefCell::new(
            Box::new(keyspace::VecSink(Vec::new())) as Box<dyn SnapshotSink>
        ));
        server.snapshot = Some(SnapshotRun {
            sink: shared,
            cancelled: Rc::new(Cell::new(false)),
            handle: None,
            run: Some(run),
            policy_hold: None,
            dbs: vec![0],
            next_db: 0,
            started: Instant::now(),
            traversal_done: false,
            killed: false,
            changes_at_start: 0,
            total: 1,
            traversal_ns: 0,
            traversal_slice_ns: 0,
        });
        let jobs0 = keyspace::lazyfree::clone_item_jobs_done();
        let inline0 = keyspace::lazyfree::clone_item_inline_drops();
        let submits0 = keyspace::lazyfree::clone_item_submits();
        // M10: the bio worker must be live here. A leaked process-global
        // `SHUT_DOWN` (e.g. a same-process test's earlier shutdown) would make
        // `submit_clone_items` take the inline branch and this test would time
        // out instead of reporting the real cause.
        assert!(
            !keyspace::lazyfree::is_shut_down(),
            "the bio worker must be running before shutdown (SHUT_DOWN leaked)"
        );
        server.finish_shutdown();
        assert_run_charges_drained(&server, "shutdown");
        assert_eq!(
            keyspace::open_count(),
            0,
            "shutdown aborted the clone before bio shutdown"
        );
        assert!(
            keyspace::lazyfree::is_shut_down(),
            "the bio worker was shut down after the abort"
        );
        // Poll the job counter itself. `lazyfree::shutdown` joined the worker,
        // which is a happens-before edge, so the Relaxed increment is visible;
        // poll anyway so a lost job is a bounded failure. Fail fast on an inline
        // drop: that is the M10 signature (the job never reached the worker).
        let end = Instant::now() + Duration::from_secs(60);
        while keyspace::lazyfree::clone_item_jobs_done() <= jobs0 {
            assert_eq!(
                keyspace::lazyfree::clone_item_inline_drops(),
                inline0,
                "the queued items were dropped inline instead of reaching a bio CloneItems job"
            );
            assert!(
                Instant::now() < end,
                "the queued items never reached a bio CloneItems job (jobs={}, inline={}, submits={}, hooks={})",
                keyspace::lazyfree::clone_item_jobs_done() - jobs0,
                keyspace::lazyfree::clone_item_inline_drops() - inline0,
                keyspace::lazyfree::clone_item_submits() - submits0,
                keyspace::lazyfree::view_bio_hooks_installed()
            );
            std::thread::yield_now();
        }
        assert!(
            keyspace::lazyfree::clone_item_jobs_done() > jobs0,
            "the queued items went to a bio CloneItems job before shutdown"
        );
        assert_eq!(
            keyspace::lazyfree::clone_item_inline_drops(),
            inline0,
            "no item was dropped inline after the abort"
        );
    }

    /// Same shutdown ordering with a **real writer mid-clone** (not
    /// `handle: None`): the abort reaches a live writer, the join returns, no
    /// clone survives and no charge leaks (L4). The live writer may drain every
    /// queued item before the abort lands, so this test does not require a bio
    /// job; it requires that every batch the abort submitted ran on bio and none
    /// was dropped inline. `shutdown_aborts_clones_before_bio_shutdown` (no
    /// writer, items provably queued) pins "the queued items go to bio".
    #[test]
    fn shutdown_with_real_writer_aborts_clone() {
        let _serial = serial();
        let _bio_serial = keyspace::lazyfree::SERIAL
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let _bio = keyspace::lazyfree::BioGuard::new();
        keyspace::lazyfree::ensure_started();
        let mut server = Server::new();
        let dir = fresh_dir("shutdown-writer");
        big_hash(&mut server, 0, b"h");
        let path = dir.join("dump.rdb");
        let mut counts = [(0usize, 0usize); 16];
        counts[0] = (1, 0);
        let (sink, handle) = keyspace::snapshot_stream::writer_rdb_with_cap(
            &path,
            1 << 20,
            512 * 1024 * 1024,
            counts,
            None,
        )
        .expect("writer");
        let shared = Rc::new(RefCell::new(sink));
        let cancelled = Rc::new(Cell::new(false));
        let run = keyspace::new_run();
        {
            let db = server.store.db(0).expect("db0");
            start_clone_run(
                db,
                Box::new(DbSink {
                    shared: shared.clone(),
                    cancelled: cancelled.clone(),
                }),
                &run,
            );
            let end = Instant::now() + Duration::from_secs(60);
            while keyspace::run_open(run.id()) == 0 {
                assert!(Instant::now() < end, "the clone never opened");
                server.store.snapshot_pump(Instant::now());
            }
            // Queue items but leave the clone open for the shutdown abort.
            server.store.snapshot_pump(Instant::now());
        }
        assert_eq!(keyspace::open_count(), 1, "a clone is open at shutdown");
        assert_eq!(
            keyspace::run_open(run.id()),
            1,
            "the open clone belongs to this run (not a leaked foreign run)"
        );
        assert!(run.bytes() > 0, "the clone has queued charged items");
        server.snapshot = Some(SnapshotRun {
            sink: shared,
            cancelled,
            handle: Some(handle),
            run: Some(run),
            policy_hold: Some(keyspace::PolicyHold::acquire()),
            dbs: vec![0],
            next_db: 0,
            started: Instant::now(),
            traversal_done: false,
            killed: false,
            changes_at_start: 0,
            total: 1,
            traversal_ns: 0,
            traversal_slice_ns: 0,
        });
        let jobs0 = keyspace::lazyfree::clone_item_jobs_done();
        let inline0 = keyspace::lazyfree::clone_item_inline_drops();
        let submits0 = keyspace::lazyfree::clone_item_submits();
        assert!(
            !keyspace::lazyfree::is_shut_down(),
            "the bio worker must be running before shutdown (SHUT_DOWN leaked)"
        );
        server.finish_shutdown();
        assert_run_charges_drained(&server, "shutdown with a real writer");
        assert_eq!(
            keyspace::open_count(),
            0,
            "the live writer saw the abort and no clone survived"
        );
        assert!(
            keyspace::lazyfree::is_shut_down(),
            "the bio worker was shut down after the join"
        );
        // Every batch the abort submitted ran as a bio CloneItems job (zero
        // batches is valid: the live writer may have drained them all first).
        let end = Instant::now() + Duration::from_secs(60);
        while (keyspace::lazyfree::clone_item_jobs_done() - jobs0)
            + (keyspace::lazyfree::clone_item_inline_drops() - inline0)
            < keyspace::lazyfree::clone_item_submits() - submits0
        {
            assert!(
                Instant::now() < end,
                "a submitted clone batch never ran on bio (jobs={}, inline={}, submits={}, hooks={})",
                keyspace::lazyfree::clone_item_jobs_done() - jobs0,
                keyspace::lazyfree::clone_item_inline_drops() - inline0,
                keyspace::lazyfree::clone_item_submits() - submits0,
                keyspace::lazyfree::view_bio_hooks_installed()
            );
            std::thread::yield_now();
        }
        assert_eq!(
            keyspace::lazyfree::clone_item_inline_drops(),
            inline0,
            "no item was dropped inline after the abort"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    // ---------------------------------------------------------------------
    // Clone-tail kill tests
    // ---------------------------------------------------------------------

    /// The M2 recording sink: records every `finish(false)` and asserts, **inside
    /// that call**, that `abort_run` already closed every clone. This is the
    /// one place the server's "abort_run before sink.finish(false)" ordering is
    /// observable: the flush/swap/load/tick/shutdown paths also run a Db-level
    /// `abort_snapshot` (which calls `abort_all`) before finishing, so removing
    /// only the Run-level abort there is masked; `kill_snapshot_for` has no Db
    /// abort between the two calls.
    struct RecordingFinishSink {
        false_finishes: Rc<Cell<usize>>,
        open_at_false: Rc<Cell<usize>>,
    }

    impl keyspace::SnapshotSink for RecordingFinishSink {
        fn record(&mut self, _record: keyspace::Record) {}
        fn finish(&mut self, success: bool) {
            if !success {
                let open = keyspace::open_count();
                self.open_at_false.set(open);
                self.false_finishes.set(self.false_finishes.get() + 1);
                assert_eq!(
                    open, 0,
                    "sink.finish(false) ran before every clone was aborted"
                );
            }
        }
    }

    /// Guard: `run.abort_clones()` in `kill_snapshot_for` before
    /// `run.sink.finish(false)`. The recording sink fails inside `finish(false)`
    /// if a clone is still open at that point (the clone tail).
    #[test]
    fn kill_aborts_clones_before_sink_finish_false() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("kill-finish-order");
        big_hash(&mut server, 0, b"h");
        let run = keyspace::new_run();
        {
            let db = server.store.db(0).expect("db");
            start_clone_run(db, Box::new(CloneSink), &run);
            finish_db_traversal(db);
        }
        assert_eq!(
            keyspace::open_count(),
            1,
            "a clone is open when the kill runs"
        );
        assert!(
            !server.store.db(0).expect("db").snapshot_present(),
            "the run is in the clone tail"
        );
        let false_finishes = Rc::new(Cell::new(0));
        let open_at_false = Rc::new(Cell::new(usize::MAX));
        server.snapshot = Some(SnapshotRun {
            sink: Rc::new(RefCell::new(Box::new(RecordingFinishSink {
                false_finishes: false_finishes.clone(),
                open_at_false: open_at_false.clone(),
            }))),
            cancelled: Rc::new(Cell::new(false)),
            handle: None,
            run: Some(run),
            policy_hold: None,
            dbs: vec![0],
            next_db: 0,
            started: Instant::now(),
            traversal_done: false,
            killed: false,
            changes_at_start: 0,
            total: 1,
            traversal_ns: 0,
            traversal_slice_ns: 0,
        });
        let reply = server.flush(0, "flushall", &args(&[b"FLUSHALL", b"ASYNC"]));
        assert_eq!(reply, b"+OK\r\n".to_vec());
        assert_eq!(
            false_finishes.get(),
            1,
            "the kill path reached sink.finish(false)"
        );
        assert_eq!(
            open_at_false.get(),
            0,
            "the kill aborted the clones before finish(false)"
        );
        assert_eq!(keyspace::open_count(), 0, "no clone survives the kill");
        // `Drop for SnapshotRun` re-runs the idempotent abort, never `finish`.
        drop(server.snapshot.take());
        assert_eq!(
            false_finishes.get(),
            1,
            "Drop did not finish the sink a second time"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    /// FLUSHALL ASYNC in the clone tail kills the save: the clones are gone
    /// right after the command, the kill keeps the status and counters, and the
    /// next BGSAVE succeeds. Guard: the pre-hoc `kill_snapshot_for` call (its
    /// `killed` classification); without it the writer's clone abort reports
    /// `lastbgsave_status=err`.
    #[test]
    fn flush_async_in_clone_tail() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("flush-tail");
        big_hash(&mut server, 0, b"h");
        server.rdb_last_bgsave_ok = true;
        server.rdb_last_save_time = 12345;
        server.rdb_changes_since_last_save = 7;
        start_attached(&mut server, &dir);
        hold_tail_pump(&mut server, true);
        tick_until_tail(&mut server);
        assert!(keyspace::open_count() > 0, "a clone is open in the tail");
        queue_tail_clone_bytes(&mut server);
        assert!(
            !server.snapshot.as_ref().expect("run").killed,
            "the run is not yet killed"
        );
        let reply = server.flush(0, "flushall", &args(&[b"FLUSHALL", b"ASYNC"]));
        assert_eq!(reply, b"+OK\r\n".to_vec());
        hold_tail_pump(&mut server, false);
        assert_eq!(
            keyspace::open_count(),
            0,
            "FLUSHALL ASYNC aborted the clones"
        );
        assert!(
            server.snapshot.as_ref().expect("run").killed,
            "the tail kill is classified as a kill"
        );
        // The command itself counts one dirty change; the kill must not reset
        // or subtract it when the run ends.
        let dirty_after_command = server.rdb_changes_since_last_save;
        tick_to_end(&mut server);
        assert!(server.rdb_last_bgsave_ok, "the kill keeps the status");
        assert_eq!(server.rdb_last_save_time, 12345, "lastsave unchanged");
        assert_eq!(
            server.rdb_changes_since_last_save, dirty_after_command,
            "the kill does not touch the dirty count"
        );
        assert_eq!(clone_counters(&mut server), (0, 0, 0), "counters reset");
        assert_run_charges_drained(&server, "clone-tail FLUSHALL kill");
        // The next save succeeds and attaches again.
        big_hash(&mut server, 0, b"h2");
        server.start_bgsave().expect("second BGSAVE starts");
        assert!(
            server.snapshot.as_ref().expect("run").run.is_some(),
            "the next save attaches"
        );
        tick_to_end(&mut server);
        assert!(server.rdb_last_bgsave_ok, "the next BGSAVE succeeds");
        assert_run_charges_drained(&server, "the next attached BGSAVE");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A writer that fails **between the post-pump check and the end block**
    /// still ends the run with no clone open (M3). Guard: the union of the end
    /// block's unconditional `run.abort_clones()` + Db `abort_snapshot()` and
    /// `Drop for SnapshotRun`; either alone closes the clones, so only removing
    /// both fails this test (`drop_closes_clones_on_unwind` pins `Drop` alone).
    /// The window hook fails the writer after the check, pumping while it
    /// waits for the real writer to exit (not a sleep), and asserts a clone is
    /// open inside the window.
    #[test]
    fn writer_fail_in_clone_tail() {
        let _serial = serial();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut server = Server::new();
            let dir = fresh_dir("writer-fail-tail");
            // ~10 MB, far more than one clone item (~64 KiB): the tail still
            // has most of the clone uncopied, so the window's single copy
            // steps produce an item long before the clone could seal (a
            // ~600 KB clone sealed inside the window in release builds).
            large_hash(server.store.db(0).expect("db"), b"h", 20_000, 512, None);
            start_attached(&mut server, &dir);
            // L2: hold the tick's clone pump through the tail too, for the same
            // deterministic tail as every other tail test. The end-block window
            // pumps directly (`store.snapshot_pump`), not through the tick, so
            // the hold cannot deadlock it.
            hold_tail_pump(&mut server, true);
            tick_until_tail(&mut server);
            assert!(
                keyspace::open_count() > 0,
                "a clone is open when the writer fails"
            );
            // The hook fails the writer only after this tick's post-pump
            // check, exactly the window where the run's clones would leak.
            END_BLOCK_WINDOW.store(true, std::sync::atomic::Ordering::Release);
            server.snapshot_tick(false);
            hold_tail_pump(&mut server, false);
            assert_eq!(
                keyspace::open_count(),
                0,
                "the end block aborted the clones before the join"
            );
            tick_to_end(&mut server);
            assert!(
                !server.rdb_last_bgsave_ok,
                "an unrequested writer failure reports err"
            );
            assert_eq!(clone_counters(&mut server), (0, 0, 0), "counters reset");
            assert_run_charges_drained(&server, "writer failure in the clone tail");
            std::fs::remove_dir_all(&dir).ok();
        }));
        keyspace::snapshot_stream::set_clone_item_count_lie(0);
        END_BLOCK_WINDOW.store(false, std::sync::atomic::Ordering::Release);
        if let Err(panic) = result {
            std::panic::resume_unwind(panic);
        }
    }

    /// N2: a writer that finishes OK while a clone of the same run is still
    /// open must trip the success-path assert, even though the end block's
    /// unconditional abort then closes the clone. Guard: `open_at_end` is read
    /// BEFORE `abort_clones()`; reading `run_open` after the abort always sees 0.
    #[cfg(debug_assertions)]
    #[test]
    #[should_panic(expected = "writer finished with clones still open")]
    fn success_with_an_open_clone_trips_the_end_assert() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("success-open-clone");
        server.snapshot_dir = dir.clone();
        for i in 0..8 {
            server
                .store
                .db(0)
                .expect("db0")
                .set(format!("k{i}").as_bytes(), b"v", None);
        }
        // A clone of the run attached in Db 1 to a sink no writer drains, so it
        // stays open while Db 0's writer finishes cleanly.
        let run = keyspace::new_run();
        {
            let db1 = server.store.db(1).expect("db1");
            big_hash_db(db1, b"h1");
            start_clone_run(db1, Box::new(CloneSink), &run);
        }
        let mut counts = [(0usize, 0usize); 16];
        counts[0] = (8, 0);
        let path = dir.join("dump.rdb");
        let (sink, handle) = keyspace::snapshot_stream::writer_rdb_with_cap(
            &path,
            1 << 20,
            512 * 1024 * 1024,
            counts,
            None,
        )
        .expect("writer");
        let shared = Rc::new(RefCell::new(sink));
        let cancelled = Rc::new(Cell::new(false));
        start_clone_run(
            server.store.db(0).expect("db0"),
            Box::new(DbSink {
                shared: shared.clone(),
                cancelled: cancelled.clone(),
            }),
            &run,
        );
        let run_id = run.id();
        server.snapshot = Some(SnapshotRun {
            sink: shared.clone(),
            cancelled: cancelled.clone(),
            handle: Some(handle),
            run: Some(run),
            policy_hold: None,
            dbs: vec![0],
            next_db: 0,
            started: Instant::now(),
            traversal_done: false,
            killed: false,
            changes_at_start: 0,
            total: 8,
            traversal_ns: 0,
            traversal_slice_ns: 0,
        });
        let end = Instant::now() + Duration::from_secs(60);
        while !server.snapshot.as_ref().expect("run").traversal_done {
            assert!(Instant::now() < end, "the traversal never finished");
            server.snapshot_tick(false);
        }
        while !server
            .snapshot
            .as_ref()
            .expect("run")
            .handle
            .as_ref()
            .expect("writer handle")
            .is_finished()
        {
            assert!(Instant::now() < end, "the writer never finished");
            std::thread::yield_now();
        }
        assert!(
            keyspace::run_open(run_id) > 0,
            "the state under test: a clone of the run is open at the end tick"
        );
        // The end tick must panic with the success-path assert.
        server.snapshot_tick(false);
    }

    /// L-a: `Drop for SnapshotRun` alone closes a dropped run's clones (the
    /// unwind cover), and the policy holds (the run's and each clone's) are back
    /// at their pre-save count. Guard: the
    /// `Drop` impl; without it the clone stays open after the unwind.
    #[test]
    fn drop_closes_clones_on_unwind() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("drop-closes-clones");
        big_hash(&mut server, 0, b"h");
        let base_holds = keyspace::debug_policy_holds();
        start_attached(&mut server, &dir);
        let end = Instant::now() + Duration::from_secs(60);
        while keyspace::open_count() == 0 {
            assert!(Instant::now() < end, "no clone opened");
            server.snapshot_tick(false);
        }
        assert!(
            keyspace::debug_policy_holds() > base_holds,
            "the attached run holds the resize policy"
        );
        let mut run = server.snapshot.take().expect("run");
        run.cancelled.set(true);
        run.sink.borrow_mut().finish(false);
        let writer = run.handle.take();
        // An unwind out of an end path: only `Drop` runs.
        let unwound = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let _run = run;
            panic!("simulated unwind out of an end path");
        }));
        assert!(unwound.is_err());
        assert_eq!(
            keyspace::open_count(),
            0,
            "Drop closed the clones on unwind"
        );
        assert_eq!(
            keyspace::debug_policy_holds(),
            base_holds,
            "the run's and the clones' policy holds are back at base"
        );
        if let Some(writer) = writer {
            let _ = writer.wait();
        }
    }

    /// After a writer failure in the tail, a later BGSAVE starts a fresh run and
    /// attaches again. Guard: the tick abort block (the previous run must end
    /// with `open_count()==0`); without it the save is still in progress.
    #[test]
    fn bgsave_after_failed_tail() {
        let _serial = serial();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut server = Server::new();
            let dir = fresh_dir("after-fail-tail");
            big_hash(&mut server, 0, b"h");
            start_attached(&mut server, &dir);
            hold_tail_pump(&mut server, true);
            tick_until_tail(&mut server);
            assert!(keyspace::open_count() > 0, "clone open in the tail");
            keyspace::snapshot_stream::set_clone_item_count_lie(1);
            hold_tail_pump(&mut server, false);
            let end = Instant::now() + Duration::from_secs(60);
            while keyspace::open_count() > 0 {
                assert!(
                    Instant::now() < end,
                    "the failing tick never aborted the clones"
                );
                server.snapshot_tick(false);
                std::thread::yield_now();
            }
            tick_to_end(&mut server);
            assert!(!server.rdb_last_bgsave_ok, "the first save failed");
            assert_run_charges_drained(&server, "failed first tail");
            keyspace::snapshot_stream::set_clone_item_count_lie(0);
            // The failed run must have left no clone behind.
            server.start_bgsave().expect("the next BGSAVE starts");
            assert!(
                server.snapshot.as_ref().expect("run").run.is_some(),
                "the next save attaches a fresh run"
            );
            assert!(keyspace::open_count() > 0, "the next save opened a clone");
            tick_to_end(&mut server);
            assert!(server.rdb_last_bgsave_ok, "the next BGSAVE succeeds");
            assert_run_charges_drained(&server, "second BGSAVE after a failed tail");
            std::fs::remove_dir_all(&dir).ok();
        }));
        keyspace::snapshot_stream::set_clone_item_count_lie(0);
        if let Err(panic) = result {
            std::panic::resume_unwind(panic);
        }
    }

    /// The negative half of the kill predicate: an unaffected FLUSHDB during a
    /// BGSAVE is **not** a kill, with attach off and with attach on but no clone
    /// open. The save commits, lastsave advances and dirty is subtracted as on
    /// main. Guard: `if !affected && keyspace::open_count() == 0 { return }` in
    /// `kill_snapshot_for`; removing it kills every save during any FLUSHDB.
    #[test]
    fn unaffected_flushdb_is_not_a_kill() {
        let _serial = serial();
        for attach in [false, true] {
            let mut server = Server::new();
            let dir = fresh_dir(&format!("flushdb9-{attach}"));
            server.snapshot_dir = dir.clone();
            for i in 0..100 {
                server.store.db(0).expect("db0").set(
                    format!("k{i}").as_bytes(),
                    &[b'v'; 200],
                    None,
                );
            }
            server.rdb_last_bgsave_ok = true;
            server.rdb_last_save_time = 12345;
            server.rdb_changes_since_last_save = 7;
            set_clone_attach(&mut server, attach);
            server.start_bgsave().expect("BGSAVE start");
            assert!(
                server.store.db(0).expect("db0").snapshot_present(),
                "attach={attach}: the save is still traversing Db 0"
            );
            assert_eq!(
                keyspace::open_count(),
                0,
                "attach={attach}: no clone is open (small keys only)"
            );
            let reply = server.flush(9, "flushdb", &args(&[b"FLUSHDB", b"SYNC"]));
            assert_eq!(reply, b"+OK\r\n".to_vec(), "attach={attach}: FLUSHDB 9");
            assert!(
                !server.snapshot.as_ref().expect("run").killed,
                "attach={attach}: an unaffected FLUSHDB is not a kill"
            );
            let dirty_after_command = server.rdb_changes_since_last_save;
            tick_to_end(&mut server);
            assert!(
                server.rdb_last_bgsave_ok,
                "attach={attach}: the save commits"
            );
            assert!(
                server.rdb_last_save_time > 12345,
                "attach={attach}: lastsave advances"
            );
            assert_eq!(
                server.rdb_changes_since_last_save,
                dirty_after_command.saturating_sub(7),
                "attach={attach}: dirty is updated as on main"
            );
            if attach {
                assert_run_charges_drained(&server, "unaffected FLUSHDB");
            }
            std::fs::remove_dir_all(&dir).ok();
        }
    }

    /// M8: `snapshot-clone-attach` is the operator rollback. `no` is exactly
    /// the 2a-iii attach-off path (no clones, the save still succeeds); `yes`
    /// attaches. Guard: `start_bgsave` reading the config and the CONFIG SET
    /// apply; without either the `no` case would still attach.
    #[test]
    fn snapshot_clone_attach_config_rolls_back() {
        let _serial = serial();
        for (on, want_clones) in [(false, false), (true, true)] {
            let mut server = Server::new();
            let dir = fresh_dir(&format!("clone-attach-{on}"));
            server.snapshot_dir = dir.clone();
            assert_eq!(
                server.config.get(b"snapshot-clone-attach".as_slice()),
                Some(&b"yes".to_vec()),
                "the default is yes"
            );
            big_hash(&mut server, 0, b"h");
            let reply = server.config_set(&[
                b"CONFIG".to_vec(),
                b"SET".to_vec(),
                b"snapshot-clone-attach".to_vec(),
                if on { b"yes".to_vec() } else { b"no".to_vec() },
            ]);
            assert_eq!(reply, b"+OK\r\n".to_vec());
            assert_eq!(server.clone_attach, on, "CONFIG SET applies immediately");
            server.start_bgsave().expect("BGSAVE start");
            assert_eq!(
                keyspace::open_count() > 0,
                want_clones,
                "attach={on}: clone count after start"
            );
            tick_to_end(&mut server);
            assert!(server.rdb_last_bgsave_ok, "attach={on}: the save succeeds");
            assert_eq!(keyspace::open_count(), 0, "attach={on}: no clone survives");
            let bytes = std::fs::read(dir.join("dump.rdb")).expect("dump");
            let (_, records) = keyspace::record_layout(&bytes).expect("parse the dump");
            assert_eq!(records.len(), 1, "attach={on}: one hash record");
            std::fs::remove_dir_all(&dir).ok();
        }
    }

    /// FLUSHALL in the **writer-only** phase is a kill. The scan has finished,
    /// no Db has an unfinished snapshot and no clone is open, but the writer is
    /// still writing queued chunks. Valkey's `flushAllDataAndResetRDB` always
    /// calls `killRDBChild` for a live child, so the dump must not be published
    /// and status/lastsave/dirty must stay as they were. The writer is parked
    /// before its first chunk, so the phase is reached deterministically.
    /// Guard: the `kill_writer_only && db.is_none()` branch of
    /// `kill_snapshot_for` selecting `!writer_finished`, plus the default-build
    /// `run.sink.abort_sink()`; `finish(false)` alone is a no-op after the
    /// traversal's `finish(true)`. The old predicate returned early here and
    /// the save committed with the pre-flush data.
    #[test]
    fn flushall_writer_only_is_a_kill() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("flushall-writer-only");
        server.snapshot_dir = dir.clone();
        for i in 0..64 {
            server
                .store
                .db(0)
                .expect("db0")
                .set(format!("k{i}").as_bytes(), &[b'v'; 200], None);
        }
        server.rdb_last_bgsave_ok = true;
        server.rdb_last_save_time = 12345;
        server.rdb_changes_since_last_save = 7;
        let path = dir.join("dump.rdb");
        let previous = b"previous-dump".to_vec();
        std::fs::write(&path, &previous).expect("previous dump");
        // Park the writer before it consumes any chunk: it exists before the
        // reader starts, so nothing can have been consumed first.
        HOLD_NEXT_BGSAVE_CHUNKS.store(true, std::sync::atomic::Ordering::Release);
        server.start_bgsave().expect("BGSAVE start");
        let end = Instant::now() + Duration::from_secs(60);
        while !server.snapshot.as_ref().expect("run").traversal_done {
            assert!(
                Instant::now() < end,
                "traversal never finished with the writer held"
            );
            server.snapshot_tick(false);
            std::thread::yield_now();
        }
        let run = server.snapshot.as_ref().expect("run");
        assert!(
            !run.handle.as_ref().expect("writer handle").is_finished(),
            "precondition: the writer is still writing queued chunks"
        );
        assert!(
            !server.store.db(0).expect("db0").snapshot_present(),
            "precondition: every Db traversal is finished"
        );
        assert_eq!(
            keyspace::open_count(),
            0,
            "precondition: writer-only has no open clone"
        );
        let reply = server.flush(0, "flushall", &args(&[b"FLUSHALL", b"SYNC"]));
        assert_eq!(reply, b"+OK\r\n".to_vec());
        assert!(
            server.snapshot.as_ref().expect("run").killed,
            "a writer-only FLUSHALL is a kill"
        );
        assert_eq!(keyspace::open_count(), 0, "the kill leaves no clone open");
        let dirty_after_command = server.rdb_changes_since_last_save;
        server
            .snapshot
            .as_ref()
            .expect("run")
            .handle
            .as_ref()
            .expect("writer handle")
            .test_hold_writer(false);
        tick_to_end(&mut server);
        assert!(
            server.rdb_last_bgsave_ok,
            "the killed run leaves the status as it was"
        );
        assert_eq!(
            server.rdb_last_save_time, 12345,
            "the kill does not advance lastsave"
        );
        assert_eq!(
            server.rdb_changes_since_last_save, dirty_after_command,
            "the kill does not touch the dirty count"
        );
        assert!(
            server.rdb_last_bgsave_error.is_none(),
            "a kill is not an error"
        );
        assert_eq!(
            std::fs::read(&path).expect("dump"),
            previous,
            "the killed writer never publishes its dump"
        );
        assert_eq!(keyspace::open_count(), 0, "no clone survives the run");
        // The next BGSAVE succeeds and publishes a fresh dump.
        server.store.db(0).expect("db0").set(b"after", b"v", None);
        server.rdb_last_bgsave_ok = false;
        server.start_bgsave().expect("the next BGSAVE starts");
        tick_to_end(&mut server);
        assert!(server.rdb_last_bgsave_ok, "the next BGSAVE succeeds");
        assert_ne!(
            std::fs::read(&path).expect("dump"),
            previous,
            "the next BGSAVE publishes a new dump"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    /// Guard: `abort_snapshot_for_shutdown` sees a writer that has already
    /// published and lets the normal end block run its bookkeeping. On the
    /// failed-final-save cancel path the server keeps serving, so LASTSAVE and
    /// `rdb_changes_since_last_save` must reflect the published dump rather
    /// than claiming it never happened. (default build)
    #[test]
    fn shutdown_after_writer_finished_runs_bookkeeping() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("shutdown-after-writer-finished");
        server.snapshot_dir = dir.clone();
        for i in 0..64 {
            server
                .store
                .db(0)
                .expect("db0")
                .set(format!("k{i}").as_bytes(), &[b'v'; 200], None);
        }
        server.rdb_last_bgsave_ok = true;
        server.rdb_last_save_time = 12345;
        server.rdb_changes_since_last_save = 7;
        let path = dir.join("dump.rdb");
        let previous = b"previous-dump".to_vec();
        std::fs::write(&path, &previous).expect("previous dump");
        HOLD_NEXT_BGSAVE_CHUNKS.store(true, std::sync::atomic::Ordering::Release);
        server.start_bgsave().expect("BGSAVE start");
        let end = Instant::now() + Duration::from_secs(60);
        while !server.snapshot.as_ref().expect("run").traversal_done {
            assert!(Instant::now() < end, "the traversal never finished");
            server.snapshot_tick(false);
            std::thread::yield_now();
        }
        let handle = server
            .snapshot
            .as_ref()
            .expect("run")
            .handle
            .as_ref()
            .expect("writer handle");
        handle.test_hold_writer(false);
        while !handle.is_finished() {
            assert!(Instant::now() < end, "the writer never finished");
            std::thread::yield_now();
        }
        // No tick after the writer finished: the normal end block has not run.
        assert!(
            server.snapshot.is_some(),
            "precondition: the run's end block is still pending"
        );
        server.abort_snapshot_for_shutdown();
        assert!(server.snapshot.is_none(), "the run was finished");
        assert!(
            server.rdb_last_bgsave_ok,
            "the published save keeps status ok"
        );
        assert!(
            server.rdb_last_save_time > 12345,
            "a published dump advances LASTSAVE even on the cancel path"
        );
        assert_eq!(
            server.rdb_changes_since_last_save, 0,
            "a published dump subtracts its start count"
        );
        assert!(
            server.rdb_last_bgsave_error.is_none(),
            "a published save stores no error"
        );
        assert_eq!(keyspace::open_count(), 0, "no clone survives the run");
        assert_ne!(
            std::fs::read(&path).expect("dump"),
            previous,
            "the writer already published its dump"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    /// M1 (F phase, default build): the writer finished OK and the end block has
    /// not run yet. FLUSHALL must not reclassify it as a kill: the dump was
    /// already published, exactly as a reaped successful Valkey child. The writer
    /// is held before its first chunk, released, and waited on with
    /// `is_finished()` **without ticking**, so only the `!writer_finished`
    /// test can keep the command from killing it. Guard: `!writer_finished`
    /// inside the `kill_writer_only && db.is_none()` branch of
    /// `kill_snapshot_for`; with RED R4 the command marks the run killed and
    /// leaves lastsave/dirty untouched, but the dump was already published
    /// before the command.
    #[test]
    fn flushall_after_writer_finished_is_not_a_kill() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("flushall-after-writer-finished");
        server.snapshot_dir = dir.clone();
        for i in 0..64 {
            server
                .store
                .db(0)
                .expect("db0")
                .set(format!("k{i}").as_bytes(), &[b'v'; 200], None);
        }
        server.rdb_last_bgsave_ok = true;
        server.rdb_last_save_time = 12345;
        server.rdb_changes_since_last_save = 7;
        let path = dir.join("dump.rdb");
        let previous = b"previous-dump".to_vec();
        std::fs::write(&path, &previous).expect("previous dump");
        HOLD_NEXT_BGSAVE_CHUNKS.store(true, std::sync::atomic::Ordering::Release);
        server.start_bgsave().expect("BGSAVE start");
        let end = Instant::now() + Duration::from_secs(60);
        while !server.snapshot.as_ref().expect("run").traversal_done {
            assert!(Instant::now() < end, "the traversal never finished");
            server.snapshot_tick(false);
            std::thread::yield_now();
        }
        let handle = server
            .snapshot
            .as_ref()
            .expect("run")
            .handle
            .as_ref()
            .expect("writer handle");
        handle.test_hold_writer(false);
        while !handle.is_finished() {
            assert!(Instant::now() < end, "the writer never finished");
            std::thread::yield_now();
        }
        let reply = server.flush(0, "flushall", &args(&[b"FLUSHALL", b"SYNC"]));
        assert_eq!(reply, b"+OK\r\n".to_vec());
        assert!(
            !server.snapshot.as_ref().expect("run").killed,
            "a writer that already published is not a kill"
        );
        let dirty_after_command = server.rdb_changes_since_last_save;
        tick_to_end(&mut server);
        assert!(
            server.rdb_last_bgsave_ok,
            "the finished save keeps status ok"
        );
        assert!(
            server.rdb_last_save_time > 12345,
            "the finished save advances lastsave"
        );
        assert_eq!(
            server.rdb_changes_since_last_save,
            dirty_after_command.saturating_sub(7),
            "the finished save reduces dirty by its start count"
        );
        assert!(
            server.rdb_last_bgsave_error.is_none(),
            "the finished save stores no error"
        );
        assert!(
            std::fs::read(&path).expect("dump") != previous,
            "the finished save published its dump"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    /// M2 (default build): SHUTDOWN in the writer-only phase aborts a writer
    /// that is mid-drain of a multi-chunk queue, as valkey-9.1.2
    /// `prepareForShutdown` does (`killRDBChild` + `rdbRemoveTempFile`). Without
    /// the explicit sink abort, `finish(false)` is a no-op after the traversal's
    /// `finish(true)` and the writer drains the whole queue before exiting and
    /// publishes the dump.
    /// Guard: `run.sink.abort_sink()` in `abort_snapshot_for_shutdown` (and the
    /// writer's `shared.is_aborted()` pop-loop bail).
    #[test]
    fn shutdown_in_writer_only_phase_does_not_publish() {
        let _serial = serial();
        use std::sync::atomic::Ordering::SeqCst;
        let mut server = Server::new();
        let dir = fresh_dir("shutdown-writer-only");
        server.snapshot_dir = dir.clone();
        for i in 0..16000 {
            server
                .store
                .db(0)
                .expect("db0")
                .set(format!("k{i}").as_bytes(), &[b'v'; 400], None);
        }
        server.rdb_last_bgsave_ok = true;
        server.rdb_last_save_time = 12345;
        server.rdb_changes_since_last_save = 7;
        let path = dir.join("dump.rdb");
        let previous = b"previous-dump".to_vec();
        std::fs::write(&path, &previous).expect("previous dump");
        let buf0 = alloc_acct::category_bytes(alloc_acct::Category::SnapshotBuffer);
        HOLD_NEXT_BGSAVE_CHUNKS.store(true, std::sync::atomic::Ordering::Release);
        server.start_bgsave().expect("BGSAVE start");
        let end = Instant::now() + Duration::from_secs(120);
        while !server.snapshot.as_ref().expect("run").traversal_done {
            assert!(Instant::now() < end, "the traversal never finished");
            server.snapshot_tick(false);
            std::thread::yield_now();
        }
        let handle = server
            .snapshot
            .as_ref()
            .expect("run")
            .handle
            .as_ref()
            .expect("writer handle");
        assert!(!handle.is_finished(), "precondition: the writer is held");
        // ~6.4 MiB is ~100 writer chunks; at 30 ms each a full drain is ~3 s,
        // well above the shutdown bound below.
        keyspace::snapshot_stream::WRITER_CHUNK_DELAY_US.store(30_000, SeqCst);
        let written_before = handle.written_bytes();
        handle.test_hold_writer(false);
        let wait_started = Instant::now();
        while handle.written_bytes() <= written_before
            && wait_started.elapsed() < Duration::from_secs(10)
        {
            std::thread::yield_now();
        }
        let handle = server
            .snapshot
            .as_ref()
            .expect("run")
            .handle
            .as_ref()
            .expect("writer handle");
        assert!(
            !handle.is_finished(),
            "precondition: the writer is mid-drain"
        );
        assert!(
            handle.written_bytes() > written_before,
            "precondition: the writer wrote at least one chunk"
        );
        let started = Instant::now();
        server.abort_snapshot_for_shutdown();
        let took = started.elapsed();
        keyspace::snapshot_stream::WRITER_CHUNK_DELAY_US.store(0, SeqCst);
        assert!(
            server.snapshot.is_none(),
            "the shutdown took and joined the run"
        );
        assert_eq!(
            std::fs::read(&path).expect("dump"),
            previous,
            "shutdown does not publish the in-flight dump"
        );
        assert!(
            took < Duration::from_millis(500),
            "shutdown returns promptly ({took:?})"
        );
        assert_eq!(
            tmp_files_left(&dir),
            0,
            "the aborted writer left a temp file"
        );
        assert_eq!(
            alloc_acct::category_bytes(alloc_acct::Category::SnapshotBuffer),
            buf0,
            "SnapshotBuffer leaked"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    /// L4 (default build): a killed writer must stop its pop loop instead of
    /// draining the queue. In writer-only the default build's `finish(false)`
    /// is a no-op after the traversal's `finish(true)`, so only the writer's
    /// `shared.is_aborted()` bail stops the drain. A large queue with a per-chunk
    /// delay makes a full drain take seconds; FLUSHALL lands mid-drain, and the
    /// writer must exit promptly after writing at most the one chunk that was in
    /// flight. Guard: the `shared.is_aborted()` bail in the writer's pop loop;
    /// without it the writer pops (and delays on) every queued chunk.
    #[test]
    fn killed_writer_stops_before_draining_the_queue() {
        let _serial = serial();
        use std::sync::atomic::Ordering::SeqCst;
        let mut server = Server::new();
        let dir = fresh_dir("kill-mid-drain");
        server.snapshot_dir = dir.clone();
        for i in 0..16000 {
            server
                .store
                .db(0)
                .expect("db0")
                .set(format!("k{i}").as_bytes(), &[b'v'; 400], None);
        }
        server.rdb_last_bgsave_ok = true;
        server.rdb_last_save_time = 12345;
        server.rdb_changes_since_last_save = 7;
        let path = dir.join("dump.rdb");
        let previous = b"previous-dump".to_vec();
        std::fs::write(&path, &previous).expect("previous dump");
        let buf0 = alloc_acct::category_bytes(alloc_acct::Category::SnapshotBuffer);
        HOLD_NEXT_BGSAVE_CHUNKS.store(true, SeqCst);
        server.start_bgsave().expect("BGSAVE start");
        let end = Instant::now() + Duration::from_secs(120);
        while !server.snapshot.as_ref().expect("run").traversal_done {
            assert!(Instant::now() < end, "the traversal never finished");
            server.snapshot_tick(false);
            std::thread::yield_now();
        }
        let handle = server
            .snapshot
            .as_ref()
            .expect("run")
            .handle
            .as_ref()
            .expect("writer handle");
        assert!(!handle.is_finished(), "precondition: the writer is held");
        // ~6.4 MiB of small keys is ~100 writer chunks; at 30 ms each a full
        // drain is ~3 s, well above the bound below.
        keyspace::snapshot_stream::WRITER_CHUNK_DELAY_US.store(30_000, SeqCst);
        let written_before = handle.written_bytes();
        handle.test_hold_writer(false);
        let wait_started = Instant::now();
        while handle.written_bytes() <= written_before
            && wait_started.elapsed() < Duration::from_secs(10)
        {
            std::thread::yield_now();
        }
        let handle = server
            .snapshot
            .as_ref()
            .expect("run")
            .handle
            .as_ref()
            .expect("writer handle");
        assert!(
            !handle.is_finished(),
            "precondition: the writer is mid-drain"
        );
        assert!(
            handle.written_bytes() > written_before,
            "precondition: the writer wrote at least one chunk"
        );
        let started = Instant::now();
        let reply = server.flush(0, "flushall", &args(&[b"FLUSHALL", b"SYNC"]));
        assert_eq!(reply, b"+OK\r\n".to_vec());
        assert!(
            server.snapshot.as_ref().expect("run").killed,
            "a mid-drain FLUSHALL is a kill"
        );
        while !server
            .snapshot
            .as_ref()
            .expect("run")
            .handle
            .as_ref()
            .expect("writer handle")
            .is_finished()
        {
            assert!(
                started.elapsed() < Duration::from_millis(500),
                "the killed writer keeps draining the queue ({:?})",
                started.elapsed()
            );
            std::thread::yield_now();
        }
        let took = started.elapsed();
        let after = server
            .snapshot
            .as_ref()
            .expect("run")
            .handle
            .as_ref()
            .expect("writer handle")
            .test_chunks_after_abort();
        keyspace::snapshot_stream::WRITER_CHUNK_DELAY_US.store(0, SeqCst);
        assert!(
            after <= 1,
            "a killed writer writes at most one more chunk (wrote {after})"
        );
        assert!(
            took < Duration::from_millis(500),
            "the kill is prompt ({took:?})"
        );
        tick_to_end(&mut server);
        assert_eq!(
            std::fs::read(&path).expect("dump"),
            previous,
            "the kill does not publish the in-flight dump"
        );
        assert_eq!(
            tmp_files_left(&dir),
            0,
            "the aborted writer left a temp file"
        );
        assert_eq!(
            alloc_acct::category_bytes(alloc_acct::Category::SnapshotBuffer),
            buf0,
            "SnapshotBuffer leaked"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    /// L1 (W′ window, default build): a kill delivered after the writer's final
    /// abort check but before the rename must not publish. The writer parks at a
    /// test hook right after that check while the caller flushes; the pre-rename
    /// re-check then removes the temp and returns. Guard: the
    /// `shared.is_aborted()` re-check immediately before `platform::durable_replace`.
    #[test]
    fn flushall_after_final_abort_check_is_not_published() {
        let _serial = serial();
        use std::sync::atomic::Ordering::SeqCst;
        let mut server = Server::new();
        let dir = fresh_dir("flushall-rename-window");
        server.snapshot_dir = dir.clone();
        for i in 0..64 {
            server
                .store
                .db(0)
                .expect("db0")
                .set(format!("k{i}").as_bytes(), &[b'v'; 200], None);
        }
        server.rdb_last_bgsave_ok = true;
        server.rdb_last_save_time = 12345;
        server.rdb_changes_since_last_save = 7;
        let path = dir.join("dump.rdb");
        let previous = b"previous-dump".to_vec();
        std::fs::write(&path, &previous).expect("previous dump");
        let park = RenameParkGuard::arm();
        HOLD_NEXT_BGSAVE_CHUNKS.store(true, SeqCst);
        server.start_bgsave().expect("BGSAVE start");
        let end = Instant::now() + Duration::from_secs(60);
        while !server.snapshot.as_ref().expect("run").traversal_done {
            assert!(Instant::now() < end, "the traversal never finished");
            server.snapshot_tick(false);
            std::thread::yield_now();
        }
        server
            .snapshot
            .as_ref()
            .expect("run")
            .handle
            .as_ref()
            .expect("writer handle")
            .test_hold_writer(false);
        while !keyspace::snapshot_stream::test_parked_before_rename() {
            assert!(
                Instant::now() < end,
                "the writer never reached the pre-rename park"
            );
            std::thread::yield_now();
        }
        let reply = server.flush(0, "flushall", &args(&[b"FLUSHALL", b"SYNC"]));
        assert_eq!(reply, b"+OK\r\n".to_vec());
        assert!(
            server.snapshot.as_ref().expect("run").killed,
            "a kill in the rename window is classified as a kill"
        );
        let dirty_after_command = server.rdb_changes_since_last_save;
        park.disarm();
        tick_to_end(&mut server);
        assert_eq!(
            std::fs::read(&path).expect("dump"),
            previous,
            "the kill does not publish the in-flight dump"
        );
        assert_eq!(server.rdb_last_save_time, 12345, "lastsave unchanged");
        assert_eq!(
            server.rdb_changes_since_last_save, dirty_after_command,
            "the kill does not touch the dirty count"
        );
        assert!(server.rdb_last_bgsave_ok, "status unchanged");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// The writer-only kill is FLUSHALL-only. FLUSHDB (sync and async) and
    /// SWAPDB in the writer-only phase are **not** kills: the traversal they
    /// cannot survive has already ended, so the documented FerroKV deviation
    /// does not apply, and Valkey does not kill for either command. The
    /// buffered save therefore commits the pre-command dump with status ok and
    /// the usual lastsave/dirty update. Guard: the `kill_writer_only` argument
    /// (`true` only from FLUSHALL); passing `true` for every `db = None` caller
    /// would kill here and leave lastsave/dirty untouched.
    #[test]
    fn writer_only_flushdb_and_swapdb_are_not_kills() {
        let _serial = serial();
        for command in ["FLUSHDB-SYNC", "FLUSHDB-ASYNC", "SWAPDB"] {
            let mut server = Server::new();
            let dir = fresh_dir(&format!("writer-only-{command}"));
            server.snapshot_dir = dir.clone();
            for i in 0..64 {
                server.store.db(0).expect("db0").set(
                    format!("k{i}").as_bytes(),
                    &[b'v'; 200],
                    None,
                );
            }
            server.rdb_last_bgsave_ok = true;
            server.rdb_last_save_time = 12345;
            server.rdb_changes_since_last_save = 7;
            let path = dir.join("dump.rdb");
            let previous = b"previous-dump".to_vec();
            std::fs::write(&path, &previous).expect("previous dump");
            HOLD_NEXT_BGSAVE_CHUNKS.store(true, std::sync::atomic::Ordering::Release);
            server.start_bgsave().expect("BGSAVE start");
            let end = Instant::now() + Duration::from_secs(60);
            while !server.snapshot.as_ref().expect("run").traversal_done {
                assert!(Instant::now() < end, "the traversal never finished");
                server.snapshot_tick(false);
                std::thread::yield_now();
            }
            assert!(
                !server
                    .snapshot
                    .as_ref()
                    .expect("run")
                    .handle
                    .as_ref()
                    .expect("writer handle")
                    .is_finished(),
                "{command}: precondition: the writer is still live"
            );
            assert!(
                !server.store.db(0).expect("db0").snapshot_present(),
                "{command}: precondition: the traversal is done"
            );
            assert_eq!(
                keyspace::open_count(),
                0,
                "{command}: precondition: no clone is open"
            );
            let reply = match command {
                "FLUSHDB-SYNC" => server.flush(0, "flushdb", &args(&[b"FLUSHDB", b"SYNC"])),
                "FLUSHDB-ASYNC" => server.flush(0, "flushdb", &args(&[b"FLUSHDB", b"ASYNC"])),
                "SWAPDB" => {
                    let mut c = client();
                    run(&mut server, &mut c, &[b"SWAPDB", b"0", b"1"])
                }
                _ => unreachable!(),
            };
            assert_eq!(reply, b"+OK\r\n".to_vec(), "{command}: reply");
            assert!(
                !server.snapshot.as_ref().expect("run").killed,
                "{command}: a writer-only FLUSHDB/SWAPDB is not a kill"
            );
            let dirty_after_command = server.rdb_changes_since_last_save;
            server
                .snapshot
                .as_ref()
                .expect("run")
                .handle
                .as_ref()
                .expect("writer handle")
                .test_hold_writer(false);
            tick_to_end(&mut server);
            assert!(
                server.rdb_last_bgsave_ok,
                "{command}: the buffered save commits"
            );
            assert!(
                server.rdb_last_save_time > 12345,
                "{command}: lastsave advances"
            );
            assert_eq!(
                server.rdb_changes_since_last_save,
                dirty_after_command.saturating_sub(7),
                "{command}: dirty is updated as on main"
            );
            assert!(
                std::fs::read(&path).expect("dump") != previous,
                "{command}: the buffered save publishes its dump"
            );
            std::fs::remove_dir_all(&dir).ok();
        }
    }

    /// L1 in the writer-only phase: a writer that already FAILED before the
    /// FLUSHALL is an error, not a kill. The failed writer is kept alive with
    /// the post-failure hold, so the classification sees the failure before any
    /// kill can run. Guard: the `snapshot_aborted()` early return in
    /// `kill_snapshot_for`; removing it reclassifies the error as a kill.
    #[test]
    fn flushall_writer_only_after_writer_failure_is_an_error() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("flushall-writer-only-failed");
        server.snapshot_dir = dir.clone();
        for i in 0..64 {
            server
                .store
                .db(0)
                .expect("db0")
                .set(format!("k{i}").as_bytes(), &[b'v'; 200], None);
        }
        server.rdb_last_bgsave_ok = true;
        server.rdb_last_save_time = 12345;
        server.rdb_changes_since_last_save = 7;
        HOLD_NEXT_BGSAVE_CHUNKS.store(true, std::sync::atomic::Ordering::Release);
        server.start_bgsave().expect("BGSAVE start");
        let end = Instant::now() + Duration::from_secs(60);
        while !server.snapshot.as_ref().expect("run").traversal_done {
            assert!(Instant::now() < end, "the traversal never finished");
            server.snapshot_tick(false);
            std::thread::yield_now();
        }
        {
            let handle = server
                .snapshot
                .as_ref()
                .expect("run")
                .handle
                .as_ref()
                .expect("writer handle");
            handle.test_hold_after_failure(true);
            handle.test_fail_writer();
        }
        assert!(
            server.snapshot_aborted(),
            "precondition: the writer failed before the command"
        );
        let reply = server.flush(0, "flushall", &args(&[b"FLUSHALL", b"SYNC"]));
        assert_eq!(reply, b"+OK\r\n".to_vec());
        assert!(
            !server.snapshot.as_ref().expect("run").killed,
            "a failed writer must not be reclassified as a kill"
        );
        server
            .snapshot
            .as_ref()
            .expect("run")
            .handle
            .as_ref()
            .expect("writer handle")
            .test_hold_after_failure(false);
        tick_to_end(&mut server);
        assert!(
            !server.rdb_last_bgsave_ok,
            "a save whose writer already failed reports err"
        );
        assert!(
            server.rdb_last_bgsave_error.is_some(),
            "an error is stored for the failed save"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    /// Every kill keeps the dirty count, lastsave and lastbgsave status, in both
    /// phases and for all four commands. Guard: `run.killed = true` in
    /// `kill_snapshot_for`; without it the writer's clone abort sets status err.
    #[test]
    fn kill_keeps_dirty_lastsave() {
        let _serial = serial();
        for phase in ["traversal", "tail"] {
            for command in ["FLUSHALL", "FLUSHDB-SYNC", "FLUSHDB-ASYNC", "SWAPDB"] {
                let mut server = Server::new();
                let dir = fresh_dir(&format!("kill-{phase}-{command}"));
                big_hash(&mut server, 0, b"h");
                server.rdb_last_bgsave_ok = true;
                server.rdb_last_save_time = 12345;
                server.rdb_changes_since_last_save = 7;
                start_attached(&mut server, &dir);
                if phase == "tail" {
                    hold_tail_pump(&mut server, true);
                    tick_until_tail(&mut server);
                    assert!(
                        keyspace::open_count() > 0,
                        "{command}: a clone is open in the tail"
                    );
                    queue_tail_clone_bytes(&mut server);
                } else {
                    assert!(
                        server.store.db(0).expect("db").snapshot_present(),
                        "{command}: the traversal has an unfinished Db"
                    );
                }
                let reply = match command {
                    "FLUSHALL" => server.flush(0, "flushall", &args(&[b"FLUSHALL", b"ASYNC"])),
                    "FLUSHDB-SYNC" => server.flush(0, "flushdb", &args(&[b"FLUSHDB", b"SYNC"])),
                    "FLUSHDB-ASYNC" => server.flush(0, "flushdb", &args(&[b"FLUSHDB", b"ASYNC"])),
                    "SWAPDB" => {
                        let mut c = client();
                        run(&mut server, &mut c, &[b"SWAPDB", b"0", b"1"])
                    }
                    _ => unreachable!(),
                };
                assert_eq!(reply, b"+OK\r\n".to_vec(), "{command} reply");
                hold_tail_pump(&mut server, false);
                assert_eq!(keyspace::open_count(), 0, "{command} aborted every clone");
                assert!(
                    server.snapshot.as_ref().expect("run").killed,
                    "{command} is classified as a kill"
                );
                // The command counts its own dirty change(s); the kill must
                // not reset or subtract them when the run ends.
                let dirty_after_command = server.rdb_changes_since_last_save;
                tick_to_end(&mut server);
                assert!(server.rdb_last_bgsave_ok, "{command}: status unchanged");
                assert_eq!(
                    server.rdb_last_save_time, 12345,
                    "{command}: lastsave unchanged"
                );
                assert_eq!(
                    server.rdb_changes_since_last_save, dirty_after_command,
                    "{command}: the kill does not touch the dirty count"
                );
                assert!(
                    server.rdb_last_bgsave_error.is_none(),
                    "{command}: no error stored"
                );
                // Stop-writes would refuse writes after a bg-save error; a SET
                // must still succeed.
                let mut c = client();
                assert_eq!(
                    run(&mut server, &mut c, &[b"SET", b"still-writable", b"1"]),
                    b"+OK\r\n".to_vec(),
                    "{command}: writes stay enabled"
                );
                assert_eq!(clone_counters(&mut server), (0, 0, 0));
                assert_run_charges_drained(&server, command);
                std::fs::remove_dir_all(&dir).ok();
            }
        }
    }

    /// MED-1: a real **SINTERSTORE** command through the server harness, with an
    /// integer-only result stored over an ATTACHED big set `dst` during a save.
    /// This is the command-dispatch counterpart of the keyspace
    /// `g7_sinterstore_over_attached_destination` row: it runs the production
    /// default `lazyfree-lazy-server-del` (`yes`, so the destination delete is
    /// async) and the real `sinter_generic` STORE tail. The marked destination
    /// must be adopted by the clone on the executor and **not** queued to bio:
    /// `lazyfree::pending()` is unchanged across the command (MED-A), and the
    /// clone stays open afterwards. (`process_command` never ticks, so no pump
    /// runs inside the command window; the held pump is harmless belt.) Releasing
    /// the pump makes the clone copy the adopted pre-image. The dump loads back
    /// to the pre-image, the pin drains and the run counters drain.
    #[test]
    fn g7_sinterstore_command_over_attached_destination() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("g7-sinterstore-cmd-dest");
        assert!(
            server.lazyfree_enabled(b"lazyfree-lazy-server-del"),
            "the async server-del switch must be on for the destination delete to be async"
        );
        {
            let db = server.store.db(0).expect("db0");
            let mut a = db.set_create_intset(b"a");
            assert!(a.add_int(2));
            assert!(a.add_int(3));
            drop(a);
            let mut b = db.set_create_intset(b"b");
            assert!(b.add_int(3));
            assert!(b.add_int(5));
            drop(b);
            large_set(db, b"dst", 1200, 512);
        }
        let pre = server.dataset_digest().expect("pre-image digest");
        start_attached(&mut server, &dir);
        hold_tail_pump(&mut server, true);
        assert!(
            keyspace::open_count() > 0,
            "the big destination is attached and the clone is open"
        );
        // MED-A: drain, then park the bio worker after it pops a job but before it
        // frees it. A regression that queues the marked table is then observable at
        // `pending()` without racing the worker's foreign-thread release (which
        // aborts the process). The positive path queues nothing, so it releases the
        // worker and continues; the RED path leaves it parked so the assertion, not
        // an abort, is the recorded failure.
        assert!(
            keyspace::lazyfree::drain(Duration::from_secs(60)),
            "the bio queue drains before the command"
        );
        let p0 = keyspace::lazyfree::pending();
        keyspace::lazyfree::test_pause_worker(true);
        let mut c = client();
        assert_eq!(
            run(&mut server, &mut c, &[b"SINTERSTORE", b"dst", b"a", b"b"]),
            b":1\r\n".to_vec(),
            "the integer intersection stores one member"
        );
        let p_after = keyspace::lazyfree::pending();
        if p_after == p0 {
            keyspace::lazyfree::test_pause_worker(false);
        }
        assert_eq!(
            p_after, p0,
            "the marked destination table must not be queued to bio"
        );
        assert!(
            keyspace::open_count() > 0,
            "the marked destination was adopted by the still-open clone"
        );
        {
            let db = server.store.db(0).expect("db0");
            assert_eq!(
                db.encoding(b"dst"),
                Some(keyspace::Encoding::Intset),
                "the fresh integer-only result stays an intset"
            );
        }
        hold_tail_pump(&mut server, false);
        tick_to_end(&mut server);
        assert!(server.rdb_last_bgsave_ok, "the save commits");
        assert_eq!(clone_counters(&mut server), (0, 0, 0));
        assert_run_charges_drained(&server, "SINTERSTORE over an attached destination");
        let bytes = std::fs::read(dir.join("dump.rdb")).expect("dump");
        let mut loaded = Server::new();
        loaded.now_ms = server.now_ms;
        loaded
            .load_rdb(
                &bytes[..],
                LoadOptions {
                    flush: true,
                    allow_dup: false,
                    kill_cause: "SINTERSTORE pre-image LOAD",
                },
            )
            .expect("load the dump");
        assert_eq!(
            loaded.dataset_digest().expect("loaded digest"),
            pre,
            "the reloaded dump is the pre-image (the attached destination's old set)"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    /// MED-1 + LOW-B: a real **SPOP `s` 1900** (CASE 3) through the server
    /// harness on an ATTACHED big set during a save. With 2000 members of 60 B
    /// (120 KiB, above the 64 KiB attach threshold), `remaining=100` and
    /// `100 * 5 <= 1900`, so `set_pop_rebuild` installs a fresh set of the
    /// survivors and hands the old marked table to the clone. The 100 x 60 B
    /// survivors fit both listpack limits (`set-max-listpack-entries` 128 and
    /// `set-max-listpack-value` 64), so the fresh set is a **listpack**; CASE 2
    /// (pop in place) would leave the source hashtable, so the encoding pins
    /// CASE 3. The key TTL survives the rebuild (C's `dbReplaceValue`). The old
    /// marked table must not be queued to bio: `lazyfree::pending()` is unchanged
    /// across the command (MED-A), and the clone stays open afterwards.
    /// (`process_command` never ticks, so no pump runs inside the command
    /// window; the held pump is harmless belt.) The command runs with the
    /// production default `lazyfree-lazy-server-del`. The dump loads back to the
    /// pre-image, the pin drains and the run counters drain.
    #[test]
    fn g7_spop_count_command_case3_over_attached_set() {
        const MEMBERS: usize = 2000;
        const COUNT: usize = 1900;
        const SURVIVORS: usize = MEMBERS - COUNT;
        const EXPIRE: i64 = 4_000_000_000_000;
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("g7-spop-count-cmd");
        assert!(
            server.lazyfree_enabled(b"lazyfree-lazy-server-del"),
            "the async server-del switch must be on for the rebuild's delete to be async"
        );
        {
            let db = server.store.db(0).expect("db0");
            large_set(db, b"s", MEMBERS, 60);
            assert!(
                db.set_expire(b"s", Some(EXPIRE)),
                "the attached set carries a TTL"
            );
        }
        let pre = server.dataset_digest().expect("pre-image digest");
        start_attached(&mut server, &dir);
        hold_tail_pump(&mut server, true);
        assert!(
            keyspace::open_count() > 0,
            "the big set is attached and the clone is open"
        );
        // MED-A: drain, then park the bio worker after it pops a job but before it
        // frees it. A regression that queues the marked table is then observable at
        // `pending()` without racing the worker's foreign-thread release (which
        // aborts the process). The positive path queues nothing, so it releases the
        // worker and continues; the RED path leaves it parked so the assertion, not
        // an abort, is the recorded failure.
        assert!(
            keyspace::lazyfree::drain(Duration::from_secs(60)),
            "the bio queue drains before the command"
        );
        let p0 = keyspace::lazyfree::pending();
        keyspace::lazyfree::test_pause_worker(true);
        let mut c = client();
        let reply = run(&mut server, &mut c, &[b"SPOP", b"s", b"1900"]);
        let p_after = keyspace::lazyfree::pending();
        if p_after == p0 {
            keyspace::lazyfree::test_pause_worker(false);
        }
        assert_eq!(
            p_after, p0,
            "the marked set table must not be queued to bio"
        );
        assert!(
            keyspace::open_count() > 0,
            "the marked set was adopted by the still-open clone"
        );
        let header = format!("*{COUNT}\r\n");
        assert!(
            reply.starts_with(header.as_bytes()),
            "SPOP count replies {COUNT} members, got {}",
            String::from_utf8_lossy(&reply[..reply.len().min(16)])
        );
        {
            let db = server.store.db(0).expect("db0");
            let left = db.set_write(b"s").expect("set").expect("live").len();
            assert_eq!(left, SURVIVORS, "CASE 3 keeps the survivors");
            assert_eq!(
                db.encoding(b"s"),
                Some(keyspace::Encoding::Listpack),
                "CASE 3 rebuilds the survivors into a listpack (CASE 2 cannot)"
            );
            assert_eq!(
                db.expire(b"s"),
                Some(EXPIRE),
                "the CASE 3 rebuild keeps the key TTL"
            );
        }
        hold_tail_pump(&mut server, false);
        tick_to_end(&mut server);
        assert!(server.rdb_last_bgsave_ok, "the save commits");
        assert_eq!(clone_counters(&mut server), (0, 0, 0));
        assert_run_charges_drained(&server, "SPOP count CASE 3 over an attached set");
        let bytes = std::fs::read(dir.join("dump.rdb")).expect("dump");
        let mut loaded = Server::new();
        loaded.now_ms = server.now_ms;
        loaded
            .load_rdb(
                &bytes[..],
                LoadOptions {
                    flush: true,
                    allow_dup: false,
                    kill_cause: "SPOP CASE 3 pre-image LOAD",
                },
            )
            .expect("load the dump");
        assert_eq!(
            loaded.dataset_digest().expect("loaded digest"),
            pre,
            "the reloaded dump is the pre-image (all 2000 members)"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    /// G8: the default-build kill matrix. The same phases and commands as the
    /// thread-build `thread_g8_kill_matrix`, plus the writer-only and
    /// writer-finished phases that FU-FLUSHALL-WRITER-PHASE pinned separately.
    /// Expected outcomes are the rules on main after that fix:
    ///
    /// | phase           | FLUSHALL | FLUSHDB sync/async | SWAPDB |
    /// |-----------------|----------|--------------------|--------|
    /// | traversal       | kill     | kill               | kill   |
    /// | scan-done       | kill     | kill               | kill   |
    /// | clone tail      | kill     | kill               | kill   |
    /// | writer-only     | kill     | not a kill         | not a kill |
    /// | writer finished | not a kill | not a kill       | not a kill |
    ///
    /// A kill leaves status, lastsave and dirty unchanged, publishes no dump
    /// and still lets the next BGSAVE succeed. A non-kill commits the buffered
    /// save with the usual status/lastsave/dirty update.
    ///
    /// Guards: `!writer_finished` (FLUSHALL writer-only), the FLUSHALL-only
    /// `kill_writer_only` flag, and `affected || open_count() != 0` for
    /// FLUSHDB/SWAPDB. Every cell runs from BOTH starting statuses
    /// (`rdb_last_bgsave_ok` true and false): a kill must leave the status
    /// exactly as it found it, so a guard that sets it to err only shows up in
    /// the true run. RED: a kill that sets `rdb_last_bgsave_ok = false` fails
    /// every kill cell that started ok (Opus P4); inverting one cell's expected
    /// branch (e.g. making the writer-only branch gate on `affected` again)
    /// fails that cell.
    #[test]
    fn g8_default_build_kill_matrix() {
        let _serial = serial();
        let phases = [
            "traversal",
            "scan-done",
            "tail",
            "writer-only",
            "writer-finished",
        ];
        let commands = ["FLUSHALL", "FLUSHDB-SYNC", "FLUSHDB-ASYNC", "SWAPDB"];
        for phase in phases {
            for command in commands {
                let expects_kill = match phase {
                    "traversal" | "scan-done" | "tail" => true,
                    "writer-only" => command == "FLUSHALL",
                    "writer-finished" => false,
                    _ => unreachable!(),
                };
                for start_ok in [true, false] {
                    let mut server = Server::new();
                    let dir = fresh_dir(&format!("g8-{phase}-{command}-{start_ok}"));
                    server.snapshot_dir = dir.clone();
                    // A ~10 MiB attached hash keeps a clone (and so the writer)
                    // alive through the pre-command phases. The writer-only and
                    // writer-finished phases use small keys only, so the writer can
                    // drain and exit.
                    if matches!(phase, "traversal" | "scan-done" | "tail") {
                        large_hash(server.store.db(0).expect("db0"), b"h", 20000, 512, None);
                    }
                    for i in 0..64 {
                        server.store.db(0).expect("db0").set(
                            format!("k{i}").as_bytes(),
                            &[b'v'; 200],
                            None,
                        );
                    }
                    // L4/LOW-1: both start statuses run for every cell. A kill must
                    // leave `lastbgsave_status` exactly as it found it (true or
                    // false), so "unchanged" is non-trivial in both directions; the
                    // non-kill rows commit a new save and therefore end ok.
                    server.rdb_last_bgsave_ok = start_ok;
                    server.rdb_last_save_time = 12345;
                    server.rdb_changes_since_last_save = 7;
                    let path = dir.join("dump.rdb");
                    let previous = b"previous-dump".to_vec();
                    std::fs::write(&path, &previous).expect("previous dump");
                    if matches!(phase, "writer-only" | "writer-finished") {
                        HOLD_NEXT_BGSAVE_CHUNKS.store(true, std::sync::atomic::Ordering::Release);
                    }
                    start_attached(&mut server, &dir);
                    let end = Instant::now() + Duration::from_secs(120);
                    match phase {
                        "traversal" => {
                            assert!(
                                server.store.db(0).expect("db0").snapshot_present(),
                                "{phase}/{command}: the traversal is unfinished"
                            );
                            assert!(
                                keyspace::open_count() > 0,
                                "{phase}/{command}: the attached clone is open"
                            );
                        }
                        "scan-done" => {
                            // Drive only the Db's own scan: the server's tick would
                            // also call `finish(true)` and set `traversal_done`.
                            while !server.store.db(0).expect("db0").snapshot_scan_finished() {
                                assert!(
                                    Instant::now() < end,
                                    "{phase}/{command}: the scan never finished"
                                );
                                let _ = server.store.db(0).expect("db0").snapshot_step();
                                std::thread::yield_now();
                            }
                            assert!(
                                server.store.db(0).expect("db0").snapshot_present(),
                                "{phase}/{command}: the Db snapshot is not ended"
                            );
                            assert!(
                                !server.snapshot.as_ref().expect("run").traversal_done,
                                "{phase}/{command}: no tick ended the traversal"
                            );
                            assert!(
                                keyspace::open_count() > 0,
                                "{phase}/{command}: the attached clone is open"
                            );
                        }
                        "tail" => {
                            hold_tail_pump(&mut server, true);
                            tick_until_tail(&mut server);
                            assert!(
                                keyspace::open_count() > 0,
                                "{phase}/{command}: the clone tail has an open clone"
                            );
                            queue_tail_clone_bytes(&mut server);
                        }
                        "writer-only" | "writer-finished" => {
                            while !server.snapshot.as_ref().expect("run").traversal_done {
                                assert!(
                                    Instant::now() < end,
                                    "{phase}/{command}: the traversal never finished"
                                );
                                server.snapshot_tick(false);
                                std::thread::yield_now();
                            }
                            assert!(
                                !server.store.db(0).expect("db0").snapshot_present(),
                                "{phase}/{command}: every Db snapshot is ended"
                            );
                            assert_eq!(
                                keyspace::open_count(),
                                0,
                                "{phase}/{command}: no clone is open"
                            );
                            if phase == "writer-finished" {
                                let handle = server
                                    .snapshot
                                    .as_ref()
                                    .expect("run")
                                    .handle
                                    .as_ref()
                                    .expect("writer handle");
                                handle.test_hold_writer(false);
                                while !handle.is_finished() {
                                    assert!(
                                        Instant::now() < end,
                                        "{phase}/{command}: the writer never finished"
                                    );
                                    std::thread::yield_now();
                                }
                            } else {
                                assert!(
                                    !server
                                        .snapshot
                                        .as_ref()
                                        .expect("run")
                                        .handle
                                        .as_ref()
                                        .expect("writer handle")
                                        .is_finished(),
                                    "{phase}/{command}: the writer is still live"
                                );
                            }
                        }
                        _ => unreachable!(),
                    }
                    let reply = match command {
                        "FLUSHALL" => server.flush(0, "flushall", &args(&[b"FLUSHALL", b"ASYNC"])),
                        "FLUSHDB-SYNC" => server.flush(0, "flushdb", &args(&[b"FLUSHDB", b"SYNC"])),
                        "FLUSHDB-ASYNC" => {
                            server.flush(0, "flushdb", &args(&[b"FLUSHDB", b"ASYNC"]))
                        }
                        "SWAPDB" => {
                            let mut c = client();
                            run(&mut server, &mut c, &[b"SWAPDB", b"0", b"1"])
                        }
                        _ => unreachable!(),
                    };
                    assert_eq!(reply, b"+OK\r\n".to_vec(), "{phase}/{command}: reply");
                    if phase == "tail" {
                        hold_tail_pump(&mut server, false);
                    }
                    let killed = server.snapshot.as_ref().expect("run").killed;
                    assert_eq!(
                        killed, expects_kill,
                        "{phase}/{command}: kill classification"
                    );
                    if expects_kill {
                        assert_eq!(
                            keyspace::open_count(),
                            0,
                            "{phase}/{command}: the kill aborted every clone before any join"
                        );
                        let dirty_after_command = server.rdb_changes_since_last_save;
                        // Release a parked writer so the killed run can end.
                        if let Some(handle) = &server.snapshot.as_ref().expect("run").handle {
                            handle.test_hold_writer(false);
                        }
                        tick_to_end(&mut server);
                        assert_eq!(
                            server.rdb_last_bgsave_ok, start_ok,
                            "{phase}/{command}: the kill keeps lastbgsave_status unchanged (started {start_ok})"
                        );
                        assert_eq!(
                            server.rdb_last_save_time, 12345,
                            "{phase}/{command}: lastsave unchanged"
                        );
                        assert_eq!(
                            server.rdb_changes_since_last_save, dirty_after_command,
                            "{phase}/{command}: the kill does not touch the dirty count"
                        );
                        assert!(
                            server.rdb_last_bgsave_error.is_none(),
                            "{phase}/{command}: no error stored"
                        );
                        assert_eq!(
                            std::fs::read(&path).expect("dump"),
                            previous,
                            "{phase}/{command}: the killed writer never publishes its dump"
                        );
                        assert_eq!(clone_counters(&mut server), (0, 0, 0));
                        assert_run_charges_drained(&server, &format!("{phase}/{command}"));
                        server.start_bgsave().expect("the next BGSAVE starts");
                        tick_to_end(&mut server);
                        assert!(
                            server.rdb_last_bgsave_ok,
                            "{phase}/{command}: the next BGSAVE succeeds"
                        );
                    } else {
                        let dirty_after_command = server.rdb_changes_since_last_save;
                        if let Some(handle) = &server.snapshot.as_ref().expect("run").handle {
                            handle.test_hold_writer(false);
                        }
                        tick_to_end(&mut server);
                        assert!(
                            server.rdb_last_bgsave_ok,
                            "{phase}/{command}: the buffered save commits"
                        );
                        assert!(
                            server.rdb_last_save_time > 12345,
                            "{phase}/{command}: lastsave advances"
                        );
                        assert_eq!(
                            server.rdb_changes_since_last_save,
                            dirty_after_command.saturating_sub(7),
                            "{phase}/{command}: dirty is updated as on main"
                        );
                        assert!(
                            std::fs::read(&path).expect("dump") != previous,
                            "{phase}/{command}: the save publishes a dump"
                        );
                        if matches!(phase, "traversal" | "scan-done" | "tail") {
                            assert_run_charges_drained(&server, &format!("{phase}/{command}"));
                        }
                    }
                    std::fs::remove_dir_all(&dir).ok();
                }
            }
        }
    }

    /// L4/LOW-1/LOW-2: the writer-only phase **after a clone has already
    /// sealed**. A clone is attached and completes its copy (`open_count()==0`)
    /// while the writer is held; only the writer remains live. FLUSHALL must
    /// still kill it (Valkey always `killRDBChild`s a live child), and the row
    /// runs from BOTH starting statuses so "unchanged" proves the kill neither
    /// flips ok to err nor err to ok.
    #[test]
    fn g8_writer_only_after_sealed_clone_is_a_kill() {
        let _serial = serial();
        for start_ok in [true, false] {
            let mut server = Server::new();
            let dir = fresh_dir(&format!("g8-writer-only-sealed-{start_ok}"));
            server.snapshot_dir = dir.clone();
            // A ~600 KiB attached hash: the clone seals before the traversal ends
            // (the writer is held before its first chunk).
            big_hash(&mut server, 0, b"h");
            server.rdb_last_bgsave_ok = start_ok;
            server.rdb_last_save_time = 12345;
            server.rdb_changes_since_last_save = 7;
            let path = dir.join("dump.rdb");
            let previous = b"previous-dump".to_vec();
            std::fs::write(&path, &previous).expect("previous dump");
            HOLD_NEXT_BGSAVE_CHUNKS.store(true, std::sync::atomic::Ordering::Release);
            start_attached(&mut server, &dir);
            assert!(
                keyspace::open_count() > 0,
                "LOW-2: the save attached a clone at start"
            );
            let end = Instant::now() + Duration::from_secs(120);
            loop {
                assert!(
                    Instant::now() < end,
                    "the traversal never finished / the clone never sealed"
                );
                let done = server.snapshot.as_ref().expect("run").traversal_done;
                let sealed = keyspace::open_count() == 0;
                if done && sealed {
                    break;
                }
                server.snapshot_tick(false);
                std::thread::yield_now();
            }
            let handle = server
                .snapshot
                .as_ref()
                .expect("run")
                .handle
                .as_ref()
                .expect("writer handle");
            assert!(
                !handle.is_finished(),
                "precondition: the writer is still living after the clone sealed"
            );
            assert!(
                !server.store.db(0).expect("db0").snapshot_present(),
                "precondition: the traversal is over"
            );
            let reply = server.flush(0, "flushall", &args(&[b"FLUSHALL", b"SYNC"]));
            assert_eq!(reply, b"+OK\r\n".to_vec());
            assert!(
                server.snapshot.as_ref().expect("run").killed,
                "a writer-only FLUSHALL after a sealed clone is still a kill"
            );
            assert_eq!(
                keyspace::open_count(),
                0,
                "the kill leaves no clone open (already sealed)"
            );
            let dirty_after_command = server.rdb_changes_since_last_save;
            server
                .snapshot
                .as_ref()
                .expect("run")
                .handle
                .as_ref()
                .expect("writer handle")
                .test_hold_writer(false);
            tick_to_end(&mut server);
            assert_eq!(
                server.rdb_last_bgsave_ok, start_ok,
                "the kill keeps lastbgsave_status unchanged (started {start_ok})"
            );
            assert_eq!(
                server.rdb_last_save_time, 12345,
                "the kill does not advance lastsave"
            );
            assert_eq!(
                server.rdb_changes_since_last_save, dirty_after_command,
                "the kill does not touch the dirty count"
            );
            assert!(
                server.rdb_last_bgsave_error.is_none(),
                "a kill is not an error"
            );
            assert_eq!(
                std::fs::read(&path).expect("dump"),
                previous,
                "the killed writer never publishes its dump"
            );
            assert_eq!(clone_counters(&mut server), (0, 0, 0));
            assert_run_charges_drained(&server, "writer-only after a sealed clone");
            // The next BGSAVE succeeds and publishes a fresh dump.
            server.store.db(0).expect("db0").set(b"after", b"v", None);
            server.start_bgsave().expect("the next BGSAVE starts");
            tick_to_end(&mut server);
            assert!(server.rdb_last_bgsave_ok, "the next BGSAVE succeeds");
            assert_ne!(
                std::fs::read(&path).expect("dump"),
                previous,
                "the next BGSAVE publishes a new dump"
            );
            std::fs::remove_dir_all(&dir).ok();
        }
    }

    /// The kill is logged at notice level with its cause and Db. Guard: the
    /// `log_notice` call in `kill_snapshot_for`; without it the capture is empty.
    #[test]
    fn kill_logs_notice() {
        let _serial = serial();
        for (command, cause, index) in [
            ("FLUSHALL", "FLUSHALL", "all"),
            ("FLUSHDB", "FLUSHDB", "0"),
            ("SWAPDB", "SWAPDB", "all"),
        ] {
            let mut server = Server::new();
            let dir = fresh_dir(&format!("kill-log-{command}"));
            big_hash(&mut server, 0, b"h");
            start_attached(&mut server, &dir);
            assert!(
                server.store.db(0).expect("db").snapshot_present(),
                "{command}: a run is in the traversal phase"
            );
            crate::commands::take_notice_log();
            let reply = match command {
                "FLUSHALL" => server.flush(0, "flushall", &args(&[b"FLUSHALL", b"SYNC"])),
                "FLUSHDB" => server.flush(0, "flushdb", &args(&[b"FLUSHDB", b"SYNC"])),
                "SWAPDB" => {
                    let mut c = client();
                    run(&mut server, &mut c, &[b"SWAPDB", b"0", b"1"])
                }
                _ => unreachable!(),
            };
            assert_eq!(reply, b"+OK\r\n".to_vec());
            let log = crate::commands::take_notice_log();
            assert!(
                log.iter()
                    .any(|line| line.contains(cause) && line.contains(index)),
                "{command}: notice line has the cause and db: {log:?}"
            );
            tick_to_end(&mut server);
            std::fs::remove_dir_all(&dir).ok();
        }
    }

    /// A BGSAVE with clones completes under the synchronous `save_rdb` path
    /// too (the same ungated tick pump; without it `save_rdb` hangs).
    #[test]
    fn bgsave_with_clones_completes_under_save_rdb() {
        let _serial = serial();
        // M4: `save_rdb` has no internal deadline, so a missing tick pump would
        // hang the test (and CI). The watchdog turns that into a bounded
        // process abort; on the green path `Drop` disarms it.
        let _watchdog = HangWatchdog::arm(
            "bgsave_with_clones_completes_under_save_rdb",
            Duration::from_secs(30),
        );
        let mut server = Server::new();
        let dir = fresh_dir("save-rdb-clones");
        server.snapshot_dir = dir.clone();
        big_hash(&mut server, 0, b"h");
        set_clone_attach(&mut server, true);
        reset_tick_pump_saw_clone();
        server.save_rdb().expect("save_rdb with clones");
        assert!(
            tick_pump_saw_clone(),
            "a clone was open when the save's tick pump ran"
        );
        assert!(server.rdb_last_bgsave_ok, "the save commits");
        assert_eq!(keyspace::open_count(), 0, "every clone sealed");
        assert_eq!(clone_counters(&mut server), (0, 0, 0));
        assert_run_charges_drained(&server, "save_rdb with clones");
        let bytes = std::fs::read(dir.join("dump.rdb")).expect("dump");
        let (_, records) = keyspace::record_layout(&bytes).expect("parse the dump");
        assert_eq!(records.len(), 1, "the clone placeholder, not a duplicate");
        let (db, key, ty, expire) = &records[0];
        assert_eq!((*db, key.as_slice()), (0, b"h".as_slice()));
        assert!(
            matches!(ty, 4 | 22),
            "the hash clone record has an RDB hash type: {ty}"
        );
        assert_eq!(*expire, None, "the hash key has no TTL");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// `DEBUG RELOAD NOSAVE` during a clone run kills the run (not fails it) and
    /// loads the previous dump. Guard: the `kill_snapshot_for` call in
    /// `load_rdb`'s flush arm; without it the flush-aborted clone turns the
    /// running save into `lastbgsave_status=err`.
    #[test]
    fn debug_reload_nosave_during_clone_run() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("reload-clone");
        server.snapshot_dir = dir.clone();
        big_hash(&mut server, 0, b"h");
        // A complete dump to reload (the running save must not replace it).
        set_clone_attach(&mut server, false);
        server.save_rdb().expect("seed dump");
        set_clone_attach(&mut server, true);
        server.rdb_last_bgsave_ok = true;
        let last_save = server.rdb_last_save_time;
        server.start_bgsave().expect("attached BGSAVE starts");
        assert!(
            keyspace::open_count() > 0,
            "a clone is open during the reload"
        );
        crate::commands::take_notice_log();
        let reply = server.debug(0, &args(&[b"DEBUG", b"RELOAD", b"NOSAVE"]));
        assert_eq!(reply, b"+OK\r\n".to_vec(), "DEBUG RELOAD NOSAVE");
        let log = crate::commands::take_notice_log();
        assert!(
            log.iter().any(|line| line.contains("DEBUG RELOAD")),
            "the kill cause comes from LoadOptions: {log:?}"
        );
        assert_eq!(keyspace::open_count(), 0, "the reload killed the clones");
        assert!(
            server.snapshot.as_ref().expect("run").killed,
            "the reload is classified as a kill"
        );
        tick_to_end(&mut server);
        assert!(server.rdb_last_bgsave_ok, "the kill keeps the status");
        assert_eq!(server.rdb_last_save_time, last_save, "lastsave unchanged");
        assert_run_charges_drained(&server, "DEBUG RELOAD during a clone run");
        assert!(
            !server.store.db(0).expect("db").is_empty(),
            "the previous dump loaded"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    /// Invariant #14: the tick pump is UNGATED. A clone BGSAVE whose writer is
    /// actually back-pressured (a 1 KiB writer limit) still completes, because
    /// the pump runs while the writer queue is full. Guard: the
    /// `keyspace::open_count() > 0` pump in `snapshot_tick` with no
    /// back-pressure/hard-gate condition; gating it on back-pressure hangs this
    /// save (the writer waits for the inbox only the pump fills).
    #[test]
    fn clone_bgsave_completes_under_writer_backpressure() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("bp-clone");
        server.snapshot_dir = dir.clone();
        // Tiny slices keep the pump running while the writer is back-pressured
        // during the traversal (invariant #14: the pump is not gated on
        // back-pressure). The clone seals before `traversal_done`; the
        // tail-phase pump is pinned by the clone-tail tests.
        server.snapshot_slice_us = 1;
        big_hash(&mut server, 0, b"h");
        let mut counts = [(0usize, 0usize); 16];
        counts[0] = (1, 0);
        let path = dir.join("dump.rdb");
        let (sink, handle) = keyspace::snapshot_stream::writer_rdb_with_cap(
            &path,
            1024,
            512 * 1024 * 1024,
            counts,
            None,
        )
        .expect("writer");
        // Park the writer so the clone queue stays back-pressured while the
        // pump copies: the copy must finish under pressure, not after it lifts.
        handle.test_hold_writer(true);
        let shared = Rc::new(RefCell::new(sink));
        let cancelled = Rc::new(Cell::new(false));
        let run = keyspace::new_run();
        {
            let db = server.store.db(0).expect("db0");
            start_clone_run(
                db,
                Box::new(DbSink {
                    shared: shared.clone(),
                    cancelled: cancelled.clone(),
                }),
                &run,
            );
        }
        server.snapshot = Some(SnapshotRun {
            sink: shared.clone(),
            cancelled,
            handle: Some(handle),
            run: Some(run),
            policy_hold: Some(keyspace::PolicyHold::acquire()),
            dbs: vec![0],
            next_db: 0,
            started: Instant::now(),
            traversal_done: false,
            killed: false,
            changes_at_start: server.rdb_changes_since_last_save,
            total: 1,
            traversal_ns: 0,
            traversal_slice_ns: 0,
        });
        let end = Instant::now() + Duration::from_secs(60);
        let mut observed = false;
        while keyspace::open_count() > 0 {
            assert!(
                Instant::now() < end,
                "the back-pressured clone never finished copying"
            );
            if server
                .store
                .db(0)
                .is_some_and(|db| db.snapshot_backpressured())
                || shared.borrow().backpressured()
            {
                observed = true;
            }
            server.snapshot_tick(false);
            std::thread::yield_now();
        }
        assert!(
            observed,
            "the writer was actually back-pressured while the clone copied"
        );
        assert!(
            server.snapshot.is_some(),
            "the save is still draining its held writer"
        );
        server
            .snapshot
            .as_ref()
            .expect("run")
            .handle
            .as_ref()
            .expect("writer handle")
            .test_hold_writer(false);
        tick_to_end(&mut server);
        assert!(server.rdb_last_bgsave_ok, "the back-pressured save commits");
        assert_eq!(keyspace::open_count(), 0, "every clone sealed");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// ADR Appendix A `pump_gated_by_backpressure` (2b): the tick pump must run
    /// while the writer is back-pressured. Guard: the ungated
    /// `keyspace::open_count() > 0` pump in `snapshot_tick`; gating it on
    /// `snapshot_backpressured()` makes this clone never seal (the 60 s bound
    /// fails).
    #[test]
    fn pump_gated_by_backpressure() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("pump-bp");
        server.snapshot_dir = dir.clone();
        big_hash(&mut server, 0, b"h");
        let mut counts = [(0usize, 0usize); 16];
        counts[0] = (1, 0);
        let path = dir.join("dump.rdb");
        let (sink, handle) = keyspace::snapshot_stream::writer_rdb_with_cap(
            &path,
            1024,
            512 * 1024 * 1024,
            counts,
            None,
        )
        .expect("writer");
        handle.test_hold_writer(true);
        let shared = Rc::new(RefCell::new(sink));
        let cancelled = Rc::new(Cell::new(false));
        let run = keyspace::new_run();
        {
            let db = server.store.db(0).expect("db0");
            start_clone_run(
                db,
                Box::new(DbSink {
                    shared: shared.clone(),
                    cancelled: cancelled.clone(),
                }),
                &run,
            );
        }
        server.snapshot = Some(SnapshotRun {
            sink: shared.clone(),
            cancelled,
            handle: Some(handle),
            run: Some(run),
            policy_hold: Some(keyspace::PolicyHold::acquire()),
            dbs: vec![0],
            next_db: 0,
            started: Instant::now(),
            traversal_done: false,
            killed: false,
            changes_at_start: server.rdb_changes_since_last_save,
            total: 1,
            traversal_ns: 0,
            traversal_slice_ns: 0,
        });
        let end = Instant::now() + Duration::from_secs(60);
        let mut observed = false;
        while keyspace::open_count() > 0 {
            assert!(
                Instant::now() < end,
                "the back-pressured clone never finished copying (pump gated on back-pressure?)"
            );
            if server
                .store
                .db(0)
                .is_some_and(|db| db.snapshot_backpressured())
                || shared.borrow().backpressured()
            {
                observed = true;
            }
            server.snapshot_tick(false);
            std::thread::yield_now();
        }
        assert!(
            observed,
            "the writer was actually back-pressured while the clone copied"
        );
        server
            .snapshot
            .as_ref()
            .expect("run")
            .handle
            .as_ref()
            .expect("writer handle")
            .test_hold_writer(false);
        tick_to_end(&mut server);
        assert!(server.rdb_last_bgsave_ok, "the back-pressured save commits");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// ADR Appendix A `pump_gated_by_hardcap` (2b): the tick pump must run while
    /// the current Db is hard-blocked on the over-cap gate. Guard: the pump sits
    /// *before* the hard-gate check in `snapshot_tick`; moving it after the
    /// gate (or gating it on `snapshot_hard_blocked()`) leaves the clone open
    /// (the 60 s bound fails).
    #[test]
    fn pump_gated_by_hardcap() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("pump-hardcap");
        server.snapshot_dir = dir.clone();
        big_hash(&mut server, 0, b"h");
        let mut counts = [(0usize, 0usize); 16];
        counts[0] = (1, 0);
        let path = dir.join("dump.rdb");
        // `writer_rdb_with_cap(path, limit, hard_cap, ..)`: a 1 KiB hard cap
        // makes the slot meaningful; the large limit keeps back-pressure out.
        let (sink, handle) = keyspace::snapshot_stream::writer_rdb_with_cap(
            &path,
            512 * 1024 * 1024,
            1024,
            counts,
            None,
        )
        .expect("writer");
        let wait = sink.hard_wait_handle().expect("writer has a wait handle");
        let shared = Rc::new(RefCell::new(sink));
        let cancelled = Rc::new(Cell::new(false));
        let run = keyspace::new_run();
        {
            let db = server.store.db(0).expect("db0");
            start_clone_run(
                db,
                Box::new(DbSink {
                    shared: shared.clone(),
                    cancelled: cancelled.clone(),
                }),
                &run,
            );
        }
        server.snapshot = Some(SnapshotRun {
            sink: shared.clone(),
            cancelled,
            handle: Some(handle),
            run: Some(run),
            policy_hold: Some(keyspace::PolicyHold::acquire()),
            dbs: vec![0],
            next_db: 0,
            started: Instant::now(),
            traversal_done: false,
            killed: false,
            changes_at_start: server.rdb_changes_since_last_save,
            total: 1,
            traversal_ns: 0,
            traversal_slice_ns: 0,
        });
        // Hold the one over-cap slot for the whole copy: the current Db is now
        // hard-blocked, so the traversal would refuse to step. The pump must
        // still run.
        let slot = match wait.try_acquire_slot() {
            keyspace::snapshot_stream::Acquire::Got(slot) => slot,
            _ => panic!("the over-cap slot starts free"),
        };
        assert!(
            server.store.db(0).expect("db0").snapshot_hard_blocked(),
            "the hard gate is closed"
        );
        let end = Instant::now() + Duration::from_secs(60);
        let mut observed = false;
        while keyspace::open_count() > 0 {
            assert!(
                Instant::now() < end,
                "the hard-blocked clone never finished copying (pump gated on the hard cap?)"
            );
            if server.store.db(0).expect("db0").snapshot_hard_blocked() {
                observed = true;
            }
            server.snapshot_tick(false);
            std::thread::yield_now();
        }
        assert!(observed, "the clone copied while the hard gate was closed");
        drop(slot);
        tick_to_end(&mut server);
        assert!(server.rdb_last_bgsave_ok, "the hard-cap save commits");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// ADR §2.5(b) / wait-loop RED: `DEBUG SLEEP` pumps open clones in ≤ 1 ms
    /// steps. Guard: the `snapshot_pump_wait()` call in `Debug::sleep`; a plain
    /// sleep leaves the clone open for the whole sleep (the assertion fails).
    #[test]
    fn debug_sleep_pumps_open_clones() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("debug-sleep-pump");
        big_hash(&mut server, 0, b"h");
        start_attached(&mut server, &dir);
        assert!(
            keyspace::open_count() > 0,
            "a clone is open before DEBUG SLEEP"
        );
        let reply = server.debug(0, &[b"DEBUG".to_vec(), b"SLEEP".to_vec(), b"0.3".to_vec()]);
        assert_eq!(reply, b"+OK\r\n".to_vec());
        assert_eq!(
            keyspace::open_count(),
            0,
            "the clone progressed and sealed during DEBUG SLEEP (the sleep pumped it)"
        );
        tick_to_end(&mut server);
        assert!(server.rdb_last_bgsave_ok, "the save commits");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// ADR §2.5(a) deficit budget (M9): a busy executor with long ticks still
    /// reaches `snapshot-min-duty-pct`. The tick pump runs
    /// `max(snapshot-slice-us, pct·elapsed − traversal_ns)` capped by
    /// `snapshot-pump-cap-us`. Guard: the deficit term; a fixed
    /// `snapshot-slice-us` leaves the budget at 20 µs after an 8 ms busy tick,
    /// far below the ~400 µs the floor needs.
    ///
    /// The test observes the granted budget (the deterministic mechanism) rather
    /// than only the realised duty: the realised pump time is also bounded by
    /// copy-step granularity and the writer's `CLONE_AHEAD` gate, which makes a
    /// pure wall-clock duty assertion flaky under a loaded parallel test run.
    /// With a ≤ 10 ms tick the budget is what delivers the floor: budget ≥
    /// pct·tick (the 500 µs cap binds only above 10 ms).
    ///
    /// 4c-A O3: this test leaves `snapshot_t_last_work_us == 0`, so
    /// `min(ceiling, k·T_last) == 0`, the ceiling term is inert, and the budget
    /// is still `max(slice, min(deficit, cap))`. Its `budget ≤ cap` assertion
    /// therefore remains valid under the ceiling formula.
    #[test]
    fn deficit_budget_reaches_min_duty_for_a_busy_executor() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("deficit-duty");
        server.snapshot_dir = dir.clone();
        server.snapshot_slice_us = 20;
        server.snapshot_min_duty_pct = 5;
        server.snapshot_pump_cap_us = 500;
        // 100 MB head clone: it stays unsealed across the measurement.
        {
            let db = server.store.db(0).expect("db0");
            let mut h = db.hash_create(b"h");
            for i in 0..200 {
                h.set(
                    format!("f{i:04}").as_bytes(),
                    &vec![b'v'; 512 * 1024],
                    -1,
                    false,
                );
            }
        }
        start_attached(&mut server, &dir);
        // Steady state: with no deficit the tick grants exactly the slice. The
        // deficit is pct·elapsed − traversal_ns; a huge traversal_ns makes it 0 by
        // construction, so a deschedule before the tick cannot grow it.
        {
            let run = server.snapshot.as_mut().expect("run");
            run.started = Instant::now();
            run.traversal_ns = u64::MAX / 4;
        }
        server.snapshot_tick(false);
        assert_eq!(
            server.snapshot_last_pump_budget_us, server.snapshot_slice_us,
            "with no deficit the budget is exactly snapshot-slice-us"
        );
        // The steady-state tick is not part of the busy-tick measurement.
        {
            let run = server.snapshot.as_mut().expect("run");
            run.started = Instant::now();
            run.traversal_ns = 0;
        }
        // A busy executor: one event-loop iteration takes ~8 ms. The floor needs
        // 5 % × 8 ms = 400 µs; a fixed 20 µs slice cannot supply it.
        std::thread::sleep(Duration::from_millis(8));
        server.snapshot_tick(false);
        let budget = server.snapshot_last_pump_budget_us;
        assert!(
            budget > server.snapshot_slice_us * 5,
            "deficit budget {budget} µs after an 8 ms busy tick (a fixed {} µs slice fails the duty floor)",
            server.snapshot_slice_us
        );
        assert!(
            budget <= server.snapshot_pump_cap_us,
            "the pump budget is capped by snapshot-pump-cap-us"
        );
        assert!(
            budget >= 300,
            "deficit budget {budget} µs ≈ 5 % of the 8 ms tick"
        );
        // The pump time is credited (N12): the accumulator advanced by more
        // than the fixed slice would have allowed (the CLONE_AHEAD gate may cap
        // the realised time below the granted budget).
        let run = server.snapshot.as_ref().expect("the run is still active");
        assert!(
            run.traversal_ns > server.snapshot_slice_us * 1_000,
            "the pump time is credited to traversal_ns"
        );
        tick_to_end(&mut server);
        assert!(server.rdb_last_bgsave_ok, "the busy save commits");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// M1/L6/L1: the idle tick respects `snapshot-pump-cap-us`, and the cap is
    /// stored exactly as the operator set it: the effective cap is
    /// `max(cap, slice)` computed at use. Guard: the `200.min(effective_cap)`
    /// idle branch, the `effective_cap` at use, and the apply step storing the
    /// value verbatim. A write-back clamp (the old behaviour) makes CONFIG GET
    /// disagree with the SET and a slice change rewrite the cap.
    #[test]
    fn idle_tick_respects_pump_cap_and_effective_cap_is_max_of_cap_and_slice() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("idle-pump-cap");
        server.snapshot_dir = dir.clone();
        server.snapshot_slice_us = 20;
        server.snapshot_pump_cap_us = 100;
        // A 100 MB head clone stays unsealed across the three idle ticks.
        {
            let db = server.store.db(0).expect("db0");
            let mut h = db.hash_create(b"h");
            for i in 0..200 {
                h.set(
                    format!("f{i:04}").as_bytes(),
                    &vec![b'v'; 512 * 1024],
                    -1,
                    false,
                );
            }
        }
        start_attached(&mut server, &dir);
        assert!(keyspace::open_count() > 0, "a clone is open");
        server.snapshot_tick(true);
        assert_eq!(
            server.snapshot_last_pump_budget_us, 100,
            "an idle tick is capped by snapshot-pump-cap-us, not fixed at 200 µs"
        );
        assert!(keyspace::open_count() > 0, "the head clone is still open");
        // CONFIG SET a cap below the slice: it is stored as set (CONFIG GET
        // returns the operator's value); the effective cap is the slice.
        let reply = server.config_set(&[
            b"CONFIG".to_vec(),
            b"SET".to_vec(),
            b"snapshot-pump-cap-us".to_vec(),
            b"1".to_vec(),
        ]);
        assert_eq!(reply, b"+OK\r\n".to_vec());
        assert_eq!(
            server.snapshot_pump_cap_us, 1,
            "the cap is stored exactly as set, not clamped"
        );
        assert_eq!(
            server
                .config
                .get(b"snapshot-pump-cap-us".as_slice())
                .map(Vec::as_slice),
            Some(b"1".as_slice()),
            "CONFIG GET reports the operator's value"
        );
        server.snapshot_tick(true);
        assert_eq!(
            server.snapshot_last_pump_budget_us, server.snapshot_slice_us,
            "the effective cap is max(cap, slice): a 1 µs cap still grants the 20 µs slice"
        );
        assert!(keyspace::open_count() > 0, "the head clone is still open");
        // Raising the slice does not rewrite the stored cap; the effective cap
        // becomes the new slice floor.
        let reply = server.config_set(&[
            b"CONFIG".to_vec(),
            b"SET".to_vec(),
            b"snapshot-slice-us".to_vec(),
            b"300".to_vec(),
        ]);
        assert_eq!(reply, b"+OK\r\n".to_vec());
        assert_eq!(server.snapshot_slice_us, 300);
        assert_eq!(
            server.snapshot_pump_cap_us, 1,
            "a slice change does not rewrite snapshot-pump-cap-us"
        );
        assert_eq!(
            server
                .config
                .get(b"snapshot-pump-cap-us".as_slice())
                .map(Vec::as_slice),
            Some(b"1".as_slice()),
            "CONFIG GET still reports the operator's value after the slice change"
        );
        server.snapshot_tick(true);
        assert_eq!(
            server.snapshot_last_pump_budget_us, 200,
            "the idle budget is 200 µs (min(200, max(1, 300)))"
        );
        tick_to_end(&mut server);
        assert!(server.rdb_last_bgsave_ok, "the save commits");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// 4c-A O3 RED `short_iteration_budget_unchanged`: when `k*T_last <= cap`,
    /// `pump_budget_us` equals the pre-4c `max(slice, deficit).min(max(cap,
    /// slice))` for every grid point, including `cap < slice`.
    ///
    /// Mutations that must FAIL: (i) drop `max(cap, ·)`; (ii) feed the budget
    /// `eventloop_last_iter_us` instead of `snapshot_t_last_work_us` (a `t_last`
    /// of 1 ms with an event-loop value of 20 ms would raise the budget).
    #[test]
    fn short_iteration_budget_unchanged() {
        // 4c fix round 1 item 7 (A6): the grid is in ms (previous iteration
        // durations), not µs.
        let t_lasts_us = [0u64, 1_000, 5_000, 9_000, 9_500];
        let deficits_us = [0u64, 10, 100, 400, 10_000];
        let slices_caps = [(20u64, 500u64), (300, 1), (20, 100)];
        for t_last in t_lasts_us {
            for deficit in deficits_us {
                for (slice, cap) in slices_caps {
                    let ceiling = 1_500u64;
                    let pct = 5u64;
                    // Only grid points where k*T_last <= cap assert equality.
                    let k_t = t_last * pct / (100 - pct);
                    if k_t > cap {
                        continue;
                    }
                    let got = pump_budget_us(slice, cap, ceiling, pct, deficit, t_last);
                    let old = slice.max(deficit).min(cap.max(slice));
                    assert_eq!(
                        got, old,
                        "budget changed for slice={slice} cap={cap} deficit={deficit} t_last={t_last}"
                    );
                }
            }
        }
        // A pump-exclusive T_last of 1 ms must not read a 20 ms event loop
        // value: at the cap the budget stays at the cap.
        let with_pump_t_last = pump_budget_us(20, 500, 1500, 5, u64::MAX, 1_000);
        assert_eq!(
            with_pump_t_last, 500,
            "the budget reads the pump-exclusive T_last (k*1ms = 52 us <= cap)"
        );
        let with_eventloop_t_last = pump_budget_us(20, 500, 1500, 5, u64::MAX, 20_000);
        assert!(
            with_eventloop_t_last > 500,
            "a 20 ms event-loop T_last would raise the budget (the mutation)"
        );
        // Server-level case (4c fix round 1 item 7, A6): the tick must read
        // `snapshot_t_last_work_us` (1 ms), not `eventloop_last_iter_us`
        // (20 ms), so the budget stays at the cap.
        let mut server = Server::new();
        let dir = fresh_dir("short-iter-callsite");
        server.snapshot_dir = dir.clone();
        server.snapshot_slice_us = 20;
        server.snapshot_min_duty_pct = 5;
        server.snapshot_pump_cap_us = 500;
        server.snapshot_pump_max_us = 1500;
        big_hash(&mut server, 0, b"h");
        start_attached(&mut server, &dir);
        // Build a large deficit, then a 1 ms work T_last with a 20 ms event
        // loop value.
        std::thread::sleep(Duration::from_millis(200));
        server.snapshot_t_last_work_us = 1_000;
        server.eventloop_last_iter_us = 20_000;
        server.snapshot_tick(false);
        assert_eq!(
            server.snapshot_last_pump_budget_us, 500,
            "the tick reads the pump-exclusive T_last, not eventloop_last_iter_us"
        );
        tick_to_end(&mut server);
        assert!(server.rdb_last_bgsave_ok, "the save commits");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// 4c-A O3 RED `ceiling_budget_follows_k_t_last`: exact points with
    /// `deficit = infinity`, and `pct = 100` binds the ceiling.
    ///
    /// Mutations that must FAIL: k wrong; ceiling dropped.
    #[test]
    fn ceiling_budget_follows_k_t_last() {
        let pts = [
            (10_000u64, 526u64),
            (20_000, 1052),
            (28_500, 1500),
            (50_000, 1500),
            (100_000, 1500),
        ];
        for (t_last, want) in pts {
            let got = pump_budget_us(20, 500, 1500, 5, u64::MAX, t_last);
            assert_eq!(got, want, "t_last={t_last}");
        }
        assert_eq!(
            pump_budget_us(20, 500, 1500, 100, u64::MAX, 1),
            1500,
            "pct = 100 makes the ceiling bind"
        );
        assert_eq!(
            pump_budget_us(20, 500, 1500, 0, u64::MAX, 100_000),
            500,
            "pct = 0 gives k*T_last = 0, so the cap binds"
        );
    }

    /// 4c-A O3 RED `long_iteration_tick_reaches_floor`: at T = 25/50/100 ms the
    /// REALISED duty (`pump_us / (T_us + pump_us)`, gate-spec
    /// `reds.long_iteration_tick_reaches_floor.duty_definition`) reaches the
    /// floor (4.0/2.8/1.3 %). Tiny fields keep CLONE_AHEAD closed and the pump
    /// time is the `pump_total_ns` delta, not the granted budget.
    ///
    /// 4c fix3 F3: only calls the engine reports as work-left and not
    /// CLONE_AHEAD-gated count as duty samples; a drained head (`run_open == 0`)
    /// or a gated call returned early by design, and the 500k data set was the
    /// tightest drain margin in the suite. The data set is 1.5M and the loop
    /// gathers six fair samples per T.
    ///
    /// Mutations that must FAIL: (i) the old budget without O3 (at T = 100 ms
    /// the cap is 500 µs → 0.5 %); (ii) no pass 2 (the pump uses half its
    /// budget: at T = 50 ms ~750 µs → ~1.5 % < 2.8 %); (iii) `k = pct/100`;
    /// (iv) the ceiling dropped.
    #[test]
    fn long_iteration_tick_reaches_floor() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("long-iter-floor");
        server.snapshot_dir = dir.clone();
        server.snapshot_slice_us = 20;
        server.snapshot_min_duty_pct = 5;
        server.snapshot_pump_cap_us = 500;
        server.snapshot_pump_max_us = 1500;
        {
            let db = server.store.db(0).expect("db0");
            // Tiny fields: a 1.5 ms pump copies < 1 MiB, so CLONE_AHEAD cannot
            // bind and the pump reaches its budget. 1.5M entries give the
            // fastest-host copy rate a comfortable margin over the ~25 ms the
            // 18 samples consume (4c fix3 F3).
            large_hash(db, b"h", 1_500_000, 8, None);
        }
        start_attached(&mut server, &dir);
        let run = server
            .snapshot
            .as_ref()
            .and_then(|run| run.run_ref())
            .map(|run| run.id())
            .expect("the save attached a run");
        for (t_ms, floor) in [(25u64, 4.0f64), (50, 2.8), (100, 1.3)] {
            let t_us = t_ms * 1_000;
            let mut duties = Vec::new();
            let mut drained = 0usize;
            let mut gated_calls = 0usize;
            for _ in 0..40 {
                if duties.len() >= 6 {
                    break;
                }
                if keyspace::run_open(run) == 0 {
                    break;
                }
                std::thread::sleep(Duration::from_millis(t_ms));
                server.snapshot_t_last_work_us = t_us;
                let gated0 = keyspace::snapshot_metrics().pump_ahead_gated;
                let before = keyspace::snapshot_metrics().pump_total_ns;
                server.snapshot_tick(false);
                let after = keyspace::snapshot_metrics().pump_total_ns;
                let open_after = keyspace::run_open(run);
                let gated = keyspace::snapshot_metrics().pump_ahead_gated > gated0;
                assert!(
                    server.snapshot_last_pump_budget_us <= server.snapshot_pump_max_us,
                    "the budget respects the ceiling at T = {t_ms} ms"
                );
                // Engine-reported early exits are not duty samples (4c fix3
                // F3): the head drained, or CLONE_AHEAD stopped the call.
                if open_after == 0 {
                    drained += 1;
                    continue;
                }
                if gated {
                    gated_calls += 1;
                    continue;
                }
                let pump_us = after.saturating_sub(before) / 1_000;
                duties.push(pump_us as f64 / (t_us as f64 + pump_us as f64) * 100.0);
            }
            assert!(
                duties.len() >= 4,
                "T = {t_ms} ms: only {} duty samples had work left and were not \
                 CLONE_AHEAD-gated (drained {drained}, gated {gated_calls})",
                duties.len()
            );
            let mut tail = duties[2..].to_vec();
            tail.sort_by(|a, b| a.partial_cmp(b).unwrap());
            let med = tail[tail.len() / 2];
            assert!(
                med >= floor,
                "T = {t_ms} ms: realised duty {med:.2} % < {floor} % (duties {duties:?})"
            );
        }
        tick_to_end(&mut server);
        assert!(server.rdb_last_bgsave_ok, "the long-iteration save commits");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// 4c-A RED `pump_call_never_exceeds_ceiling_plus_step` (counter level,
    /// both builds). Tiny entries, a real sleep between 200 ticks, and the
    /// pump-exclusive T_last = 100 ms so a large deficit builds: the budget
    /// respects the ceiling and a call stays within `ceiling + one copy step`.
    ///
    /// Mutations that must FAIL: (i) `min(ceiling, ·)` removed (the deficit
    /// exceeds the ceiling, so the budget would be 5263 µs); (ii) pass 2
    /// without its deadline check (one pump copies the whole clone,
    /// `pump_call_max_us` ≫ ceiling + step).
    #[test]
    fn pump_call_never_exceeds_ceiling_plus_step() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("ceiling-plus-step");
        server.snapshot_dir = dir.clone();
        server.snapshot_slice_us = 20;
        server.snapshot_min_duty_pct = 5;
        server.snapshot_pump_cap_us = 500;
        server.snapshot_pump_max_us = 500;
        {
            let db = server.store.db(0).expect("db0");
            // Tiny entries: a step walks many of them, so CLONE_AHEAD is not
            // driven by a single 512 KiB item, and the clone is big enough that
            // pass 2 without a deadline would copy far more than the ceiling.
            large_hash(db, b"h", 300_000, 8, None);
        }
        start_attached(&mut server, &dir);
        keyspace::reset_snapshot_metrics();
        // 200 calls. T_last = 100 ms and a 45 ms sleep build a deficit well
        // above the ceiling after the first tick.
        for _ in 0..200 {
            std::thread::sleep(Duration::from_millis(45));
            server.snapshot_t_last_work_us = 100_000;
            server.snapshot_tick(false);
            assert!(
                server.snapshot_last_pump_budget_us <= server.snapshot_pump_max_us,
                "budget {} > ceiling {}",
                server.snapshot_last_pump_budget_us,
                server.snapshot_pump_max_us
            );
        }
        let m = keyspace::snapshot_metrics();
        // Laptop/debug host slack only: a descheduled pump on this shared box
        // can overshoot the deadline by several ms. The gate itself has no
        // slack (FQ-14); the tight per-call CPU-bracketed assertion is the
        // keyspace variant. A mutant that copies the whole clone in one call is
        // far above this (tens of ms).
        const HOST_SLACK_US: u64 = 8_000;
        assert!(
            m.pump_call_max_us <= server.snapshot_pump_max_us + m.copy_step_max_us + HOST_SLACK_US,
            "pump_call_max {} > ceiling {} + copy_step_max {} + {HOST_SLACK_US}",
            m.pump_call_max_us,
            server.snapshot_pump_max_us,
            m.copy_step_max_us
        );
        tick_to_end(&mut server);
        assert!(server.rdb_last_bgsave_ok, "the save commits");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// M6/M2: realised duty, not just the granted budget. In the clone tail the
    /// executor advances wall time without traversing, so the deficit budget
    /// must actually deliver `snapshot-min-duty-pct` of pump time. Guard: the
    /// deficit term in `snapshot_tick`; a fixed `snapshot-slice-us` (20 µs per
    /// 20 ms busy tick ≈ 0.1 %, even with copy-step overshoot) fails the 5 % −
    /// tolerance assertion. Bounded: 30 ticks × 20 ms.
    ///
    /// Robust under a loaded `-j 2` run: a tick whose pump is truncated by the
    /// writer's `CLONE_AHEAD` gate does not measure the budget, so it is
    /// excluded from the ratio. Only ticks whose observed `traversal_ns` delta
    /// (the pump + traversal time) reaches at least half the granted budget are
    /// counted; at least 3 such ticks must exist (the fixed-slice RED still
    /// counts them and fails). The per-tick wall time is measured with the tick,
    /// not as one window, so a descheduled tick cannot dilute the others.
    ///
    /// Limit (reported, not asserted): a tick longer than `cap / pct` cannot
    /// reach `pct`. With the default 500 µs cap and 5 % that is 10 ms; raising
    /// `snapshot-pump-cap-us` to 2 ms (as here) lifts it to 40 ms.
    #[test]
    #[ignore = "realised duty is writer-throughput-bound: under a parallel -j 2 build the \
                CLONE_AHEAD gate starves the pump and the wall-clock ratio is unusable \
                (1/30 ungated ticks observed). Run explicitly on an idle machine; the \
                deterministic granted-budget test is the gate."]
    fn realised_duty_reaches_min_duty_for_a_busy_executor() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("realised-duty");
        server.snapshot_dir = dir.clone();
        server.snapshot_slice_us = 20;
        server.snapshot_min_duty_pct = 5;
        server.snapshot_pump_cap_us = 2_000;
        // A 100 MB head clone: it stays unsealed across the measurement window.
        {
            let db = server.store.db(0).expect("db0");
            let mut h = db.hash_create(b"h");
            for i in 0..200 {
                h.set(
                    format!("f{i:04}").as_bytes(),
                    &vec![b'v'; 512 * 1024],
                    -1,
                    false,
                );
            }
        }
        start_attached(&mut server, &dir);
        // Steady state: with no deficit the tick grants exactly the slice.
        // Reset the run clock so startup jitter cannot create a deficit.
        server.snapshot.as_mut().expect("run").started = Instant::now();
        server.snapshot_tick(false);
        assert_eq!(
            server.snapshot_last_pump_budget_us, server.snapshot_slice_us,
            "with no deficit the budget is exactly snapshot-slice-us"
        );
        hold_tail_pump(&mut server, true);
        tick_until_tail(&mut server);
        assert!(keyspace::open_count() > 0, "a clone is open in the tail");
        hold_tail_pump(&mut server, false);
        // Build a positive deficit: the tail advances elapsed while
        // `traversal_ns` stays fixed, so `pct·elapsed − traversal_ns > 0`.
        std::thread::sleep(Duration::from_secs(2));
        const TICKS: usize = 30;
        let mut counted_ns: u128 = 0;
        let mut counted_wall_ns: u128 = 0;
        let mut ungated = 0usize;
        for _ in 0..TICKS {
            let wall = Instant::now();
            std::thread::sleep(Duration::from_millis(20));
            let before_ns = server.snapshot.as_ref().expect("run").traversal_ns;
            server.snapshot_tick(false);
            let tick_wall = wall.elapsed();
            assert!(
                server.snapshot.is_some(),
                "the 100 MB clone outlives the measurement window"
            );
            let after_ns = server.snapshot.as_ref().expect("run").traversal_ns;
            let pumped_ns = u128::from(after_ns.saturating_sub(before_ns));
            let budget_ns = u128::from(server.snapshot_last_pump_budget_us) * 1_000;
            // Only a tick whose observed traversal delta (pump + traversal)
            // reached at least half the granted budget measures the budget: a
            // writer-gated pump is cut short by `CLONE_AHEAD`.
            if pumped_ns * 2 >= budget_ns {
                counted_ns += pumped_ns;
                counted_wall_ns += tick_wall.as_nanos();
                ungated += 1;
            }
        }
        assert!(
            ungated >= 3,
            "only {ungated}/{TICKS} ticks were not writer-gated; the measurement window is unusable"
        );
        let realised_pct = counted_ns as f64 / counted_wall_ns as f64 * 100.0;
        let pct = server.snapshot_min_duty_pct as f64;
        // Copy-step granularity can stop a counted pump a step early.
        let tolerance = 2.0;
        assert!(
            realised_pct >= pct - tolerance,
            "realised duty {realised_pct:.2} % < {pct} % - {tolerance} % \
             (pumped {counted_ns} ns over {counted_wall_ns} ns in {ungated}/{TICKS} ungated ticks); \
             a fixed slice fails this"
        );
        tick_to_end(&mut server);
        assert!(server.rdb_last_bgsave_ok, "the busy save commits");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// M9: `snapshot_tick` drains the wait-pump counter even with no active
    /// run, so a run never inherits wait-pump time from before it started.
    /// Guard: taking `take_pump_ns()` before the `self.snapshot` early return;
    /// without it the counter stays set and the next BGSAVE would credit it.
    #[test]
    fn idle_tick_drains_the_wait_pump_counter_with_no_run() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("wait-pump-drain");
        big_hash(&mut server, 0, b"h");
        start_attached(&mut server, &dir);
        assert!(keyspace::open_count() > 0, "a clone is open");
        // Record real wait-pump time (200 us while the clone is open).
        server.store.snapshot_pump_wait();
        // End the run without ticking: the TLS counter stays set.
        server.abort_snapshot_for_shutdown();
        assert!(server.snapshot.is_none(), "the run ended");
        // A tick with no run must still drain the counter (M9).
        server.snapshot_tick(false);
        assert_eq!(
            keyspace::take_pump_ns(),
            0,
            "the no-run tick drained the wait-pump counter (a new run cannot inherit it)"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    /// Invariant #15: a `PolicyHold` is taken for the run and released on every
    /// end path: success, a tail kill, a tail writer failure, a start refusal
    /// and shutdown. Guard: `PolicyHold` ownership in `SnapshotRun` (and its
    /// `Drop`); a leaked hold leaves the count above the base on that path.
    #[test]
    fn policy_hold_returns_to_base_on_every_end_path() {
        let _serial = serial();
        let base = keyspace::debug_policy_holds();
        // Success.
        {
            let mut server = Server::new();
            let dir = fresh_dir("hold-ok");
            server.snapshot_dir = dir.clone();
            big_hash(&mut server, 0, b"h");
            set_clone_attach(&mut server, true);
            server.start_bgsave().expect("BGSAVE start");
            assert!(
                keyspace::debug_policy_holds() > base,
                "the run took a policy hold"
            );
            tick_to_end(&mut server);
            assert!(server.rdb_last_bgsave_ok, "success commits");
            assert_eq!(
                keyspace::debug_policy_holds(),
                base,
                "success releases the hold"
            );
            std::fs::remove_dir_all(&dir).ok();
        }
        // Kill in the tail.
        {
            let mut server = Server::new();
            let dir = fresh_dir("hold-kill");
            big_hash(&mut server, 0, b"h");
            start_attached(&mut server, &dir);
            hold_tail_pump(&mut server, true);
            tick_until_tail(&mut server);
            assert_eq!(keyspace::open_count(), 1, "a clone is open in the tail");
            queue_tail_clone_bytes(&mut server);
            server.flush(0, "flushall", &args(&[b"FLUSHALL"]));
            hold_tail_pump(&mut server, false);
            tick_to_end(&mut server);
            assert_eq!(
                keyspace::debug_policy_holds(),
                base,
                "a tail kill releases the hold"
            );
            std::fs::remove_dir_all(&dir).ok();
        }
        // Writer failure in the tail.
        {
            let mut server = Server::new();
            let dir = fresh_dir("hold-fail");
            big_hash(&mut server, 0, b"h");
            start_attached(&mut server, &dir);
            hold_tail_pump(&mut server, true);
            tick_until_tail(&mut server);
            keyspace::snapshot_stream::set_clone_item_count_lie(1);
            hold_tail_pump(&mut server, false);
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                tick_to_end(&mut server);
            }));
            keyspace::snapshot_stream::set_clone_item_count_lie(0);
            if let Err(panic) = result {
                std::panic::resume_unwind(panic);
            }
            assert!(!server.rdb_last_bgsave_ok, "the writer failure reports err");
            assert_eq!(
                keyspace::debug_policy_holds(),
                base,
                "a tail writer failure releases the hold"
            );
            std::fs::remove_dir_all(&dir).ok();
        }
        // Refusal at start.
        {
            let mut server = Server::new();
            let dir = fresh_dir("hold-refuse");
            big_hash(&mut server, 0, b"h");
            keyspace::snapshot_stream::set_clone_record_refusal(true);
            start_attached(&mut server, &dir);
            keyspace::snapshot_stream::set_clone_record_refusal(false);
            tick_to_end(&mut server);
            assert!(!server.rdb_last_bgsave_ok, "the refusal fails the save");
            assert_eq!(
                keyspace::debug_policy_holds(),
                base,
                "a start refusal releases the hold"
            );
            std::fs::remove_dir_all(&dir).ok();
        }
        // Shutdown mid-run.
        {
            let mut server = Server::new();
            let dir = fresh_dir("hold-shut");
            big_hash(&mut server, 0, b"h");
            start_attached(&mut server, &dir);
            assert!(
                keyspace::debug_policy_holds() > base,
                "the shutdown path starts with a hold"
            );
            server.abort_snapshot_for_shutdown();
            assert_eq!(
                keyspace::debug_policy_holds(),
                base,
                "shutdown releases the hold"
            );
            std::fs::remove_dir_all(&dir).ok();
        }
    }

    // ---------------------------------------------------------------------
    // G12: multi-DB layout, load round trip, digest, Valkey oracle
    // ---------------------------------------------------------------------

    /// The reference Valkey tree from `FERROKV_VALKEY_REF_DIR` (L4: no
    /// repo-relative fallback; `scripts/check.sh` sets it when the sibling
    /// checkout exists). `None` skips the oracle.
    fn valkey_reference_dir() -> Option<PathBuf> {
        std::env::var_os("FERROKV_VALKEY_REF_DIR").map(PathBuf::from)
    }

    /// M3: the gate sets this so a missing reference tree fails instead of
    /// silently skipping the oracle half.
    fn oracle_required() -> bool {
        std::env::var("FERROKV_REQUIRE_ORACLE").is_ok_and(|v| v == "1")
    }

    /// An oracle child that is always reaped: `Drop` kills and waits, so a
    /// panic (an assertion, a CLI failure) never leaves a `valkey-server`
    /// running on the test host.
    struct ValkeyChild(Option<std::process::Child>);

    impl ValkeyChild {
        fn new(child: std::process::Child) -> ValkeyChild {
            ValkeyChild(Some(child))
        }

        /// Waits for an already-requested shutdown. `Drop` then sees no child.
        fn wait(&mut self) {
            if let Some(mut child) = self.0.take() {
                let _ = child.wait();
            }
        }
    }

    impl Drop for ValkeyChild {
        fn drop(&mut self) {
            if let Some(mut child) = self.0.take() {
                let _ = child.kill();
                let _ = child.wait();
            }
        }
    }

    /// `valkey-check-rdb` plus a real Valkey 9.1.2 load of the dump: every Db's
    /// size, `t3`'s key TTL, and a value for each attached type (hash field,
    /// set member, small string). Skips (and says so) when
    /// `FERROKV_VALKEY_REF_DIR` is unset unless `FERROKV_REQUIRE_ORACLE=1`, which
    /// makes the missing tree a failure; a set but incomplete reference tree is
    /// a configuration error and always fails.
    fn valkey_oracle(dir: &Path) {
        let Some(reference) = valkey_reference_dir() else {
            assert!(
                !oracle_required(),
                "FERROKV_REQUIRE_ORACLE=1 but FERROKV_VALKEY_REF_DIR is not set"
            );
            eprintln!("SKIP valkey oracle: FERROKV_VALKEY_REF_DIR is not set");
            return;
        };
        let check = reference.join("valkey-check-rdb");
        let server = reference.join("valkey-server");
        let cli = reference.join("valkey-cli");
        let missing: Vec<&Path> = [&check, &server, &cli]
            .into_iter()
            .filter(|path| !path.exists())
            .map(PathBuf::as_path)
            .collect();
        if !missing.is_empty() {
            panic!(
                "FERROKV_VALKEY_REF_DIR is set but its binaries are missing at {reference:?}: {missing:?}"
            );
        }
        let status = std::process::Command::new(&check)
            .arg(dir.join("dump.rdb"))
            .status()
            .expect("run valkey-check-rdb");
        assert!(status.success(), "valkey-check-rdb rejected the dump");
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("free port");
        let port = listener.local_addr().expect("addr").port();
        drop(listener);
        let port = port.to_string();
        let child = std::process::Command::new(&server)
            .args([
                "--port",
                &port,
                "--dir",
                dir.to_str().expect("utf8 dir"),
                "--dbfilename",
                "dump.rdb",
                "--save",
                "",
                "--appendonly",
                "no",
                "--protected-mode",
                "no",
                "--daemonize",
                "no",
                "--logfile",
                "",
            ])
            .spawn()
            .expect("spawn valkey-server");
        let mut child = ValkeyChild::new(child);
        let end = Instant::now() + Duration::from_secs(30);
        loop {
            let ping = std::process::Command::new(&cli)
                .args(["-p", &port, "PING"])
                .output();
            if ping.is_ok_and(|out| out.status.success()) {
                break;
            }
            if Instant::now() > end {
                panic!("valkey-server did not start");
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        let cli_out = |db: &str, command: &[&str]| {
            let mut args = vec![
                "-p".to_string(),
                port.clone(),
                "-n".to_string(),
                db.to_string(),
            ];
            args.extend(command.iter().map(ToString::to_string));
            let out = std::process::Command::new(&cli)
                .args(&args)
                .output()
                .expect("run valkey-cli");
            assert!(
                out.status.success(),
                "valkey-cli {command:?} in db {db} failed: {}",
                String::from_utf8_lossy(&out.stderr)
            );
            String::from_utf8_lossy(&out.stdout)
                .trim_end_matches(['\n', '\r'])
                .to_string()
        };
        let dbsize = |db: &str| cli_out(db, &["DBSIZE"]);
        assert_eq!(dbsize("0"), "3", "valkey db0 keys");
        assert_eq!(dbsize("3"), "4", "valkey db3 keys (the MOVEd clone stays)");
        assert_eq!(dbsize("7"), "3", "valkey db7 keys");
        let ttl: i64 = cli_out("3", &["TTL", "t3"]).parse().expect("TTL");
        assert!(ttl > 0, "valkey sees t3's key TTL: {ttl}");
        assert_eq!(
            cli_out("3", &["HGET", "h3", "f0000"]),
            "x".repeat(512),
            "valkey reads the cloned hash field value"
        );
        let mut first_member = format!("m{:06}", 0).into_bytes();
        first_member.resize(512, b'x');
        assert_eq!(
            cli_out(
                "3",
                &[
                    "SISMEMBER",
                    "s3",
                    std::str::from_utf8(&first_member).expect("ascii set member"),
                ]
            ),
            "1",
            "valkey reads a cloned set member"
        );
        assert_eq!(
            cli_out("3", &["GET", "small3"]),
            "v3",
            "valkey reads a traversal string"
        );
        let _ = std::process::Command::new(&cli)
            .args(["-p", &port, "SHUTDOWN", "NOSAVE"])
            .status();
        child.wait();
    }

    /// Map §B.7 / G12 multi-DB cell: large hashes and sets in Dbs 0, 3 and 7,
    /// small keys, a TTL'd large key, HASH_2, and a MOVE of an attached table
    /// into another Db during the run. Asserts the SELECTDB layout, a
    /// `Server::load_rdb` round trip equal to the pre-image, DEBUG DIGEST
    /// equality, and (when present) `valkey-check-rdb` plus a Valkey 9.1.2 load.
    #[test]
    fn multi_db_g12_layout_and_load() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("g12-multidb");
        let now = unix_ms();
        let future = now + 3_600_000;
        {
            let db0 = server.store.db(0).expect("db0");
            large_hash(db0, b"h0", 1200, 512, None);
            large_set(db0, b"s0", 1200, 512);
            db0.set(b"small0", b"v0", None);
        }
        {
            let db3 = server.store.db(3).expect("db3");
            large_hash(db3, b"h3", 1200, 512, None);
            large_set(db3, b"s3", 1200, 512);
            large_hash(db3, b"t3", 1200, 512, None);
            assert!(db3.set_expire(b"t3", Some(future)), "t3 gets a key TTL");
            db3.set(b"small3", b"v3", None);
        }
        {
            let db7 = server.store.db(7).expect("db7");
            large_hash(db7, b"h7", 1200, 512, Some(future));
            large_set(db7, b"s7", 1200, 512);
            db7.set(b"small7", b"v7", None);
        }
        let pre = server.dataset_digest().expect("pre-image digest");
        start_attached(&mut server, &dir);
        // L-c: let the *Db-3* clone start copying before the MOVE, so the MOVE
        // really lands on an attached table that is mid-copy. Waiting for "any
        // clone started" is too weak: the pump serves the head clone first, so
        // at that point only Db 0's clone has started.
        let run_id = server
            .snapshot
            .as_ref()
            .expect("run")
            .run
            .as_ref()
            .expect("attached run")
            .id();
        let end = Instant::now() + Duration::from_secs(60);
        loop {
            assert!(
                server.snapshot.is_some(),
                "run ended before the Db-3 clone started"
            );
            if server
                .store
                .db(3)
                .expect("db3")
                .debug_clone_started_for(b"h3")
            {
                break;
            }
            assert!(
                Instant::now() < end,
                "the Db-3 clone never started copying before the MOVE"
            );
            server.snapshot_tick(false);
            std::thread::yield_now();
        }
        assert!(
            keyspace::run_open(run_id) >= 1,
            "the Db-3 clone is open and started"
        );
        // Move an attached table into a Db that is not in the run.
        let mut c = client();
        c.db = 3;
        assert_eq!(
            run(&mut server, &mut c, &[b"MOVE", b"h3", b"5"]),
            b":1\r\n".to_vec(),
            "MOVE of an attached table succeeds"
        );
        assert!(
            !server.store.db(3).expect("db3").contains(b"h3"),
            "h3 left Db 3"
        );
        assert!(
            server.store.db(5).expect("db5").contains(b"h3"),
            "the attached table is in Db 5 after the MOVE"
        );
        tick_to_end(&mut server);
        assert!(server.rdb_last_bgsave_ok, "the multi-DB save commits");
        assert_run_charges_drained(&server, "multi-DB G12");
        let bytes = std::fs::read(dir.join("dump.rdb")).expect("dump");

        let (dbs, records) = keyspace::record_layout(&bytes).expect("parse the dump");
        assert_eq!(
            dbs,
            vec![0u32, 3, 7, 0, 3, 7],
            "SELECTDB: clone placeholders in run order, then traversal"
        );
        let clone_keys: HashSet<(u32, Vec<u8>)> = [
            (0u32, b"h0".to_vec()),
            (0, b"s0".to_vec()),
            (3, b"h3".to_vec()),
            (3, b"s3".to_vec()),
            (3, b"t3".to_vec()),
            (7, b"h7".to_vec()),
            (7, b"s7".to_vec()),
        ]
        .into_iter()
        .collect();
        assert_eq!(records.len(), 10, "7 clones + 3 small traversal keys");
        let first: HashSet<(u32, Vec<u8>)> = records[..7]
            .iter()
            .map(|(db, key, _, _)| (*db, key.clone()))
            .collect();
        assert_eq!(first, clone_keys, "the clone records come first");
        assert!(
            records[..7]
                .iter()
                .all(|(_, _, ty, _)| matches!(ty, 2 | 4 | 22)),
            "clone records carry RDB hash/set types"
        );
        assert!(
            records[..7]
                .iter()
                .all(|(_, key, _, _)| !key.starts_with(b"small")),
            "no traversal record precedes the clones"
        );
        assert_eq!(
            records
                .iter()
                .find(|(db, key, _, _)| *db == 7 && key == b"h7")
                .expect("h7 clone")
                .2,
            22,
            "h7 is HASH_2 (a volatile field at attach)"
        );
        let t3 = records
            .iter()
            .find(|(db, key, _, _)| *db == 3 && key == b"t3")
            .expect("t3 clone");
        assert_eq!(t3.1, b"t3".to_vec());
        assert_eq!(t3.3, Some(future), "t3's clone record carries its key TTL");

        let mut loaded = Server::new();
        loaded.now_ms = server.now_ms;
        loaded
            .load_rdb(
                &bytes[..],
                LoadOptions {
                    flush: true,
                    allow_dup: false,
                    kill_cause: "G12 LOAD",
                },
            )
            .expect("load the dump with Server::load_rdb");
        assert_eq!(
            loaded.dataset_digest().expect("loaded digest"),
            pre,
            "the dump loads back to the pre-image (including the MOVEd clone)"
        );
        valkey_oracle(&dir);
        std::fs::remove_dir_all(&dir).ok();
    }

    /// 3-iv: the scheme-C run also lives through the clone tail, so a BGSAVE
    /// during it is refused exactly like the thread build (the production
    /// precondition keeps the save "in progress").
    #[test]
    fn bgsave_during_clone_tail_reports_in_progress() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("tail-in-progress");
        big_hash(&mut server, 0, b"h");
        start_attached(&mut server, &dir);
        hold_tail_pump(&mut server, true);
        tick_until_tail(&mut server);
        assert!(
            keyspace::open_count() > 0,
            "precondition: the clone tail has an open clone"
        );
        assert!(
            server.snapshot.is_some(),
            "the run lives through the clone tail"
        );
        let reply = server.bgsave_command(&args(&[b"BGSAVE"]));
        assert_eq!(
            reply,
            b"-ERR Background save already in progress\r\n".to_vec(),
            "BGSAVE during the clone tail is refused"
        );
        hold_tail_pump(&mut server, false);
        tick_to_end(&mut server);
        assert!(server.rdb_last_bgsave_ok, "the tail save commits");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// ADR-0010 (c) 4b: the server-side BGSAVE start cost, the attach burst,
    /// the attached clone count, the per-iteration (pump + L1) maximum and the
    /// last run's elapsed time are all measured and surfaced through INFO.
    /// Guard-removed, each stays 0 (or the count stays 0).
    #[test]
    fn bgsave_start_attach_and_iteration_observability() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("observability-4b");
        server.snapshot_dir = dir.clone();
        for i in 0..30u32 {
            large_hash(
                server.store.db(0).expect("db0"),
                format!("h{i}").as_bytes(),
                1200,
                512,
                None,
            );
        }
        server.start_bgsave().expect("BGSAVE start");
        assert!(
            server.snapshot_last_start_us > 0,
            "the writer spawn + attach is measurable"
        );
        assert!(
            server.snapshot_last_attach_us > 0,
            "30 attaches take measurable time"
        );
        assert_eq!(
            server.snapshot_last_clones_attached, 30,
            "every large hash attached"
        );
        // ADR-0010 (c) 4e-2i G4: the attach burst records the attached value
        // bytes and the bucket total, and INFO reports them.
        assert!(
            server.snapshot_last_attached_bytes > 0,
            "the attached tables' alloc bytes are latched at the burst"
        );
        assert!(
            server.snapshot_last_attached_buckets > 0,
            "the attached tables' bucket total is latched at the burst"
        );
        // ADR-0010 (c) 4e-2i fix1b G4: the attach burst records the live entry
        // count of every table; 30 hashes of 1200 fields each is 36000.
        assert_eq!(
            server.snapshot_last_attached_entries, 36_000,
            "the attached tables' live entry count is latched at the burst"
        );
        assert_eq!(
            info_field(&mut server, b"persistence", "snapshot_last_attached_bytes"),
            server.snapshot_last_attached_bytes.to_string()
        );
        assert_eq!(
            info_field(
                &mut server,
                b"persistence",
                "snapshot_last_attached_buckets"
            ),
            server.snapshot_last_attached_buckets.to_string()
        );
        assert_eq!(
            info_field(
                &mut server,
                b"persistence",
                "snapshot_last_attached_entries"
            ),
            server.snapshot_last_attached_entries.to_string()
        );
        assert_eq!(
            info_field(&mut server, b"persistence", "snapshot_last_clones_attached"),
            "30"
        );
        // ADR-0010 (c) 4b: the snapshot-scoped event-loop maxima are recorded
        // only while a run is active (11 ms > the 10 ms threshold).
        server.update_eventloop_metrics(11_000);
        assert_eq!(server.snapshot_eventloop_iter_max_us, 11_000);
        assert_eq!(server.snapshot_eventloop_iters_over_10ms, 1);
        assert_eq!(
            info_field(
                &mut server,
                b"persistence",
                "snapshot_eventloop_iter_max_us"
            ),
            "11000"
        );
        assert_eq!(
            info_field(
                &mut server,
                b"persistence",
                "snapshot_eventloop_iters_over_10ms"
            ),
            "1"
        );
        assert_eq!(
            server.snapshot_iter_hist.iter().sum::<u64>(),
            1,
            "one active-run iteration is in the histogram"
        );
        assert_eq!(
            server.snapshot_iter_median_us(),
            8_192,
            "the 11 ms iteration lands in the 2^13 us bucket"
        );
        // Drive the REAL pump accumulator: a pump on the open clones, then the
        // event-loop-tail drain folds its nanoseconds into the per-run maximum.
        let before_iter_max = server.snapshot_iter_pump_capture_max_us;
        server
            .store
            .snapshot_pump(Instant::now() + Duration::from_micros(50));
        server.record_snapshot_iter_activity(true);
        assert!(
            server.snapshot_iter_pump_capture_max_us > before_iter_max,
            "the per-iteration (pump + L1) maximum is recorded"
        );
        assert!(
            info_field(
                &mut server,
                b"persistence",
                "snapshot_iter_pump_capture_max_us"
            )
            .parse::<u64>()
            .expect("iter max")
                > 0
        );
        // ADR-0010 (c) 4e-2i G4: the pump captured at least one clone.
        assert!(
            keyspace::snapshot_metrics().clones_touched > 0,
            "the pump's captures touch at least one clone"
        );
        assert!(
            info_field(&mut server, b"persistence", "snapshot_clones_touched")
                .parse::<u64>()
                .expect("clones touched")
                > 0
        );
        let deadline = Instant::now() + Duration::from_secs(60);
        while server.snapshot.is_some() {
            assert!(Instant::now() < deadline, "the observability save stuck");
            server.snapshot_tick(false);
            std::thread::sleep(Duration::from_millis(1));
        }
        assert!(server.rdb_last_bgsave_ok, "the save commits");
        // ADR-0010 (c) 4e-2i fix1b G4: a write-free save copies every attached
        // entry exactly once, and INFO reports that same value (the
        // `entries_copied_pass` equality on a write-free rep).
        let entries_copied = keyspace::snapshot_metrics().clone_entries_copied;
        assert_eq!(
            entries_copied, server.snapshot_last_attached_entries,
            "a write-free save copies exactly the attached entries"
        );
        assert_eq!(
            info_field(&mut server, b"persistence", "snapshot_clone_entries_copied"),
            entries_copied.to_string()
        );
        assert!(
            server.snapshot_last_run_elapsed_us > 0,
            "the last run's wall time is kept after it ends"
        );
        assert!(
            info_field(&mut server, b"persistence", "snapshot_run_elapsed_us")
                .parse::<u64>()
                .expect("run elapsed")
                > 0
        );
        assert!(
            server.snapshot_traversal_us() > 0,
            "the last run's traversal time is kept after it ends"
        );
        assert!(
            info_field(&mut server, b"persistence", "snapshot_traversal_us")
                .parse::<u64>()
                .expect("traversal us")
                > 0
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    /// ADR-0010 (c) 4e-2i G9: with the feature on, `CONFIG SET
    /// snapshot-test-writer-bytes-per-sec` throttles the writer thread. A save
    /// of ~600 KiB cannot finish in under 0.3 s at 1 MiB/s, while the
    /// executor's pump time stays a small fraction of the wall time: the sleep
    /// is in the thread that writes RDB bytes, not the pump.
    #[cfg(feature = "gate-g9-throttle")]
    #[test]
    fn g9_writer_throttle_slows_the_writer_thread_not_the_pump() {
        struct RateReset;
        impl Drop for RateReset {
            fn drop(&mut self) {
                keyspace::snapshot_stream::WRITER_TEST_BYTES_PER_SEC
                    .store(0, std::sync::atomic::Ordering::Relaxed);
            }
        }
        let _serial = serial();
        let _g9 = G9_TEST_SERIAL.lock().unwrap_or_else(|e| e.into_inner());
        let _reset = RateReset;
        let mut server = Server::new();
        let dir = fresh_dir("g9-throttle");
        server.snapshot_dir = dir.clone();
        // Incompressible bytes matter: the throttle counts RDB bytes written.
        server
            .config
            .insert(b"rdbcompression".to_vec(), b"no".to_vec());
        big_hash(&mut server, 0, b"h");
        let reply = server.config_set(&[
            b"CONFIG".to_vec(),
            b"SET".to_vec(),
            b"snapshot-test-writer-bytes-per-sec".to_vec(),
            b"1048576".to_vec(),
        ]);
        assert_eq!(reply, b"+OK\r\n", "the feature accepts the CONFIG name");
        let t0 = Instant::now();
        server.save_rdb().expect("throttled save");
        let elapsed = t0.elapsed();
        assert!(
            elapsed >= Duration::from_millis(300),
            "~600 KiB at 1 MiB/s must take at least 0.3 s, took {elapsed:?}"
        );
        let pump_ns = keyspace::snapshot_metrics().pump_total_ns;
        assert!(
            pump_ns < elapsed.as_nanos() as u64 / 2,
            "the pump did not sleep: {pump_ns} ns in {elapsed:?}"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    /// ADR-0010 (c) 4e-2i fix1 F1: the throttle rate is live, not latched. The
    /// v8.2 L3 protocol does `CONFIG SET snapshot-test-writer-bytes-per-sec 0`
    /// mid-save so the drain is the engine's; with a latched rate the save
    /// would stay at 64 KiB/s. Set that low rate, start the save, unthrottle
    /// from another thread (a real CONFIG SET), and require it to finish far
    /// sooner than the throttled ~9.5 s.
    #[cfg(feature = "gate-g9-throttle")]
    #[test]
    fn g9_mid_save_unthrottle_takes_effect_immediately() {
        struct RateReset;
        impl Drop for RateReset {
            fn drop(&mut self) {
                keyspace::snapshot_stream::WRITER_TEST_BYTES_PER_SEC
                    .store(0, std::sync::atomic::Ordering::Relaxed);
            }
        }
        let _serial = serial();
        let _g9 = G9_TEST_SERIAL.lock().unwrap_or_else(|e| e.into_inner());
        let _reset = RateReset;
        let mut server = Server::new();
        let dir = fresh_dir("g9-unthrottle");
        server.snapshot_dir = dir.clone();
        server
            .config
            .insert(b"rdbcompression".to_vec(), b"no".to_vec());
        big_hash(&mut server, 0, b"h");
        let reply = server.config_set(&[
            b"CONFIG".to_vec(),
            b"SET".to_vec(),
            b"snapshot-test-writer-bytes-per-sec".to_vec(),
            b"65536".to_vec(),
        ]);
        assert_eq!(reply, b"+OK\r\n", "the feature accepts the CONFIG name");
        // A second, independent server issues the real CONFIG SET 0 mid-save;
        // it writes the same process-global rate the writer re-reads. 64 KiB/s
        // would need ~9.5 s for this dump, so any few-second finish proves the
        // unthrottle took effect (the non-throttled save is ~0.5 s).
        let unthrottle = std::thread::spawn(|| {
            std::thread::sleep(Duration::from_millis(100));
            let mut other = Server::new();
            // Keep the helper's config_set from re-syncing unrelated globals:
            // an empty `rdbcompression` would reset the encoder to ON mid-save
            // and shrink the dump, confounding the timing measurement.
            other
                .config
                .insert(b"rdbcompression".to_vec(), b"no".to_vec());
            let reply = other.config_set(&[
                b"CONFIG".to_vec(),
                b"SET".to_vec(),
                b"snapshot-test-writer-bytes-per-sec".to_vec(),
                b"0".to_vec(),
            ]);
            assert_eq!(reply, b"+OK\r\n", "the mid-save CONFIG SET is accepted");
        });
        let t0 = Instant::now();
        server.save_rdb().expect("save after mid-save unthrottle");
        let elapsed = t0.elapsed();
        unthrottle.join().expect("unthrottle thread");
        assert!(
            elapsed < Duration::from_secs(3),
            "the unthrottled tail must finish well under the ~9.5 s throttled time, took {elapsed:?}"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    /// ADR-0010 (c) 4b H1: `snapshot_clone_done_us` is the time from the run's
    /// start to the first tick that saw every clone closed, NOT the whole run
    /// (which includes the writer's drain and fsync). A writer parked before
    /// the rename holds the run open after the clones are complete, so the two
    /// values must differ.
    #[test]
    fn snapshot_clone_done_us_precedes_the_whole_run() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("clone-done");
        big_hash(&mut server, 0, b"h");
        let park = RenameParkGuard::arm();
        start_attached(&mut server, &dir);
        let end = Instant::now() + Duration::from_secs(120);
        while !keyspace::snapshot_stream::test_parked_before_rename() {
            assert!(
                Instant::now() < end,
                "the writer never reached the pre-rename park"
            );
            server.snapshot_tick(false);
            std::thread::yield_now();
        }
        assert_eq!(
            keyspace::open_count(),
            0,
            "every clone is complete when the writer parks"
        );
        // Let the held run accumulate time past the clone-done instant.
        std::thread::sleep(Duration::from_millis(5));
        server.snapshot_tick(false);
        assert!(
            server.snapshot_clone_done_us > 0,
            "the first tick that saw zero clones latched the value"
        );
        assert!(
            server.snapshot_clone_done_us < server.snapshot_run_elapsed_us(),
            "clone-done excludes the held writer drain: done={} run={}",
            server.snapshot_clone_done_us,
            server.snapshot_run_elapsed_us()
        );
        assert!(
            info_field(&mut server, b"persistence", "snapshot_clone_done_us")
                .parse::<u64>()
                .expect("clone done")
                > 0
        );
        park.disarm();
        tick_to_end(&mut server);
        assert!(server.rdb_last_bgsave_ok, "the held save commits");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// ADR-0010 (c) 4b fix1b: `snapshot_pump_us_at_clone_done` is latched from
    /// the same latch as `snapshot_clone_done_us`, so the G15 duty numerator
    /// and denominator share an instant. Guard-removed, it stays 0.
    #[test]
    fn snapshot_pump_us_at_clone_done_is_latched_with_clone_done() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("pump-at-clone-done");
        big_hash(&mut server, 0, b"h");
        let park = RenameParkGuard::arm();
        start_attached(&mut server, &dir);
        let end = Instant::now() + Duration::from_secs(120);
        while !keyspace::snapshot_stream::test_parked_before_rename() {
            assert!(
                Instant::now() < end,
                "the writer never reached the pre-rename park"
            );
            server.snapshot_tick(false);
            std::thread::yield_now();
        }
        assert_eq!(
            keyspace::open_count(),
            0,
            "every clone is complete when the writer parks"
        );
        server.snapshot_tick(false);
        assert!(
            server.snapshot_clone_done_us > 0,
            "the clone-done latch fired"
        );
        assert!(
            server.snapshot_pump_us_at_clone_done > 0,
            "the pump total is latched with clone-done"
        );
        let total_us = keyspace::snapshot_metrics().pump_total_ns / 1_000;
        assert!(
            server.snapshot_pump_us_at_clone_done <= total_us,
            "the latched pump total is not ahead of the run total: {} > {total_us}",
            server.snapshot_pump_us_at_clone_done
        );
        assert!(
            info_field(
                &mut server,
                b"persistence",
                "snapshot_pump_us_at_clone_done"
            )
            .parse::<u64>()
            .expect("pump at clone done")
                > 0
        );
        park.disarm();
        tick_to_end(&mut server);
        assert!(server.rdb_last_bgsave_ok, "the held save commits");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// ADR-0010 (c) 4b fix1b: `snapshot_traversal_done_us` is the elapsed time
    /// to traversal completion (default build). Guard-removed, it stays 0.
    #[test]
    fn snapshot_traversal_done_us_is_elapsed_to_traversal_completion() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("traversal-done");
        big_hash(&mut server, 0, b"h");
        start_attached(&mut server, &dir);
        tick_to_end(&mut server);
        assert!(server.rdb_last_bgsave_ok, "the save commits");
        assert!(
            server.snapshot_traversal_done_us > 0,
            "traversal completion is latched"
        );
        assert!(
            server.snapshot_traversal_done_us <= server.snapshot_last_run_elapsed_us,
            "traversal-done is not after the whole run: {} > {}",
            server.snapshot_traversal_done_us,
            server.snapshot_last_run_elapsed_us
        );
        assert!(
            info_field(&mut server, b"persistence", "snapshot_traversal_done_us")
                .parse::<u64>()
                .expect("traversal done")
                > 0
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    /// ADR-0010 (c) 4b fix2 H-A: `snapshot_traversal_us` is the SLICE-ONLY
    /// traversal time, not the duty accumulator (`traversal_ns`), which mixes
    /// in every tick and wait pump. Pointed back at `traversal_ns`, the
    /// one-big-hash run's "traversal" would include the pump and the G15(d)
    /// combined pump + traversal share could exceed 100% (a false PASS).
    ///
    /// One big hash (the pump does the copying, so slice-only traversal is
    /// tiny) and the same plus many small keys (pure traversal dominates).
    #[test]
    fn snapshot_traversal_us_is_slice_only_and_combined_share_is_at_most_full() {
        let _serial = serial();
        for small_keys in [false, true] {
            let mut server = Server::new();
            let dir = fresh_dir("traversal-slice");
            big_hash(&mut server, 0, b"h");
            if small_keys {
                for i in 0..20_000u32 {
                    server
                        .store
                        .db(0)
                        .expect("db")
                        .set(format!("k{i}").as_bytes(), b"v", None);
                }
            }
            start_attached(&mut server, &dir);
            tick_to_end(&mut server);
            assert!(server.rdb_last_bgsave_ok, "the save commits");

            let pump_us = keyspace::snapshot_metrics().pump_total_ns / 1_000;
            let traversal_us = server.snapshot_traversal_us();
            // The G15(d) combined share: pump at clone-done plus the slice-only
            // traversal, over the larger of the clone and traversal windows.
            let window = server
                .snapshot_clone_done_us
                .max(server.snapshot_traversal_done_us)
                .max(1);
            let combined = 100.0 * (server.snapshot_pump_us_at_clone_done + traversal_us) as f64
                / window as f64;
            if !small_keys {
                assert!(
                    traversal_us < pump_us,
                    "one big hash: slice-only traversal ({traversal_us} us) must be \
                     below the pump ({pump_us} us); a pump-inclusive accessor fails here"
                );
            }
            assert!(
                combined <= 100.0,
                "combined pump + traversal share is at most 100% \
                 (small_keys={small_keys}): {combined:.2}%"
            );
            // INFO exposes the same slice-only value.
            assert_eq!(
                info_field(&mut server, b"persistence", "snapshot_traversal_us")
                    .parse::<u64>()
                    .expect("traversal us"),
                traversal_us
            );
            std::fs::remove_dir_all(&dir).ok();
        }
    }

    /// ADR-0010 (c) 4b fix1b: the ahead-gated denominator counts only
    /// event-loop-tick pumps with an open clone; an executor wait-loop pump is
    /// reported in `snapshot_pump_wait_calls` and does not move it.
    #[test]
    fn snapshot_pump_calls_are_tick_only_and_wait_calls_separate() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("tick-wait-pumps");
        big_hash(&mut server, 0, b"h");
        start_attached(&mut server, &dir);
        // Bounded: the first tick with a clone open must count, so a removed
        // tick counter fails fast rather than spinning to the deadline.
        for _ in 0..1_000 {
            if keyspace::snapshot_metrics().pump_calls > 0 {
                break;
            }
            server.snapshot_tick(false);
            std::thread::yield_now();
        }
        assert!(
            keyspace::snapshot_metrics().pump_calls > 0,
            "no tick pump counted an open-clone call"
        );
        let tick_calls = keyspace::snapshot_metrics().pump_calls;
        let wait_before = keyspace::snapshot_metrics().pump_wait_calls;
        assert!(
            keyspace::open_count() > 0,
            "a wait pump needs an open clone to be non-vacuous"
        );
        server.store.snapshot_pump_wait();
        let m = keyspace::snapshot_metrics();
        assert_eq!(
            m.pump_calls, tick_calls,
            "a wait-loop pump is not a tick pump call"
        );
        assert!(
            m.pump_wait_calls > wait_before,
            "the wait-loop pump is counted separately"
        );
        assert!(
            info_field(&mut server, b"persistence", "snapshot_pump_wait_calls")
                .parse::<u64>()
                .expect("wait calls")
                > 0
        );
        tick_to_end(&mut server);
        assert!(server.rdb_last_bgsave_ok, "the save commits");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// ADR-0010 (c) 4b fix1b: the O3 budget input is pump-exclusive. The work
    /// `T_last` subtracts this iteration's pump from the Valkey-faithful
    /// `eventloop_last_iter_us`. Guard-removed, both stay equal.
    #[test]
    fn snapshot_t_last_work_us_excludes_the_iteration_pump() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("tlast-work");
        big_hash(&mut server, 0, b"h");
        start_attached(&mut server, &dir);
        let before = keyspace::snapshot_metrics().pump_total_ns;
        server
            .store
            .snapshot_pump(Instant::now() + Duration::from_millis(2));
        let after = keyspace::snapshot_metrics().pump_total_ns;
        let pump_us = after.saturating_sub(before) / 1_000;
        assert!(pump_us > 0, "the pump took measurable time");
        // Large enough that a descheduled pump (a shared host can overshoot
        // the 2 ms deadline) cannot exceed the iteration and wrap the
        // subtraction; the exact accounting is still asserted below.
        const ITER_US: u64 = 1_000_000;
        server.update_eventloop_metrics(ITER_US);
        server.record_snapshot_iter_activity(true);
        assert_eq!(
            server.eventloop_last_iter_us, ITER_US,
            "INFO T_last stays pump-inclusive (Valkey-faithful)"
        );
        assert_eq!(
            server.snapshot_t_last_work_us,
            ITER_US.saturating_sub(pump_us),
            "the work T_last subtracts this iteration's pump"
        );
        assert!(
            server.snapshot_t_last_work_us < server.eventloop_last_iter_us,
            "the budget input is strictly pump-exclusive here"
        );
        tick_to_end(&mut server);
        assert!(server.rdb_last_bgsave_ok, "the save commits");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// ADR-0010 (c) 4c-B B9 (FQ-13): active expiry of an attached, not-yet
    /// captured 1 MiB field records a depth-0 L1 capture (the field TTL was set
    /// before BGSAVE; an HEXPIRE after attach would capture at the `EntryMut`
    /// mint and make the test vacuous). The dumped clone record still equals
    /// the snapshot-start pre-image: the field, its value and its absolute
    /// field TTL.
    #[test]
    fn active_expiry_of_attached_uncaptured_huge_field_records_capture_bytes() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("active-expiry-capture");
        server.now_ms = 1_000_000;
        let exp = server.now_ms + 50;
        let value = vec![b'v'; 1024 * 1024];
        let mut c = client();
        // Field TTL set before BGSAVE (an HEXPIRE after attach would capture at
        // the mint and make the test vacuous). HSETEX also registers the key in
        // the Db FIELDS index that the active cycle samples.
        run(&mut server, &mut c, &[b"HSET", b"h", b"small", b"s"]);
        run(
            &mut server,
            &mut c,
            &[
                b"HSETEX",
                b"h",
                b"PX",
                b"50",
                b"FIELDS",
                b"1",
                b"big",
                value.as_slice(),
            ],
        );
        assert_eq!(
            server.store.db(0).expect("db0").encoding(b"h"),
            Some(keyspace::Encoding::Hashtable),
            "the 1 MiB field must be hashtable-encoded"
        );
        // Hold the clone pump so the field is still uncaptured when it expires.
        server.snapshot_test_hold_clone_pump = true;
        start_attached(&mut server, &dir);
        server.now_ms += 100;
        server.expire_cycle(true);
        let metrics = keyspace::snapshot_metrics();
        assert!(
            metrics.l1_capture_max_bytes >= 1024 * 1024,
            "the active-expiry capture records ≥ 1 MiB (got {})",
            metrics.l1_capture_max_bytes
        );
        assert!(
            metrics.l1_capture_max_entries >= 1,
            "the active-expiry capture is a depth-0 capture of at least one entry"
        );
        // Release the pump and finish the save.
        server.snapshot_test_hold_clone_pump = false;
        tick_to_end(&mut server);
        assert!(server.rdb_last_bgsave_ok, "the save commits");
        let bytes = std::fs::read(dir.join("dump.rdb")).expect("dump");
        let mut fields = keyspace::hash_fields(&bytes, b"h").expect("decode the clone hash record");
        fields.sort();
        // 4c fix round 1 item 14 (B9): compare the WHOLE record, not only the
        // huge field. Both fields and their exact absolute TTLs.
        let mut want = vec![
            (b"big".to_vec(), value.clone(), Some(exp)),
            (b"small".to_vec(), b"s".to_vec(), None),
        ];
        want.sort();
        assert_eq!(
            fields, want,
            "the clone record equals the snapshot-start pre-image (both fields)"
        );
        std::fs::remove_dir_all(&dir).ok();
    }
}

/// ADR-0010 (c) 3-iv: thread-build server wiring tests. The thread build now
/// attaches large hash/set tables to one `Run` per save, so the server tests
/// mirror the scheme-C G8/G14/G12 cells with a real traversal thread.
#[cfg(all(test, feature = "snapshot-thread"))]
mod thread_clone_server_tests {
    use super::*;
    use crate::notify::tests::{client, run};
    use crate::rdb_load::LoadOptions;
    use std::collections::HashSet;
    use std::path::{Path, PathBuf};
    use std::time::{Duration, Instant};

    /// Process-global clone state (the writer counters, the bio counters, the
    /// owner registry) is shared across libtest threads; serialise the group
    /// with the one module-wide lock (L6), shared with the C5 module.
    fn serial() -> std::sync::MutexGuard<'static, ()> {
        SERVER_TEST_SERIAL.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn fresh_dir(name: &str) -> PathBuf {
        static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        let dir = std::env::temp_dir().join(format!(
            "ferrokv-thread-srv-{name}-{}-{n}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).expect("fresh temp dir");
        dir
    }

    /// Any writer temp file (`dump.rdb.tmp-*`) still left in `dir`.
    fn tmp_files_left(dir: &Path) -> usize {
        std::fs::read_dir(dir)
            .map(|it| {
                it.filter_map(Result::ok)
                    .filter(|e| e.file_name().to_string_lossy().contains(".tmp-"))
                    .count()
            })
            .unwrap_or(0)
    }

    /// Test-only W′ park guard: it releases the writer park on `Drop`, so a
    /// panicking test cannot leave the writer parked forever (`cargo test`
    /// would hang on the join). Call [`Self::disarm`] when the test wants the
    /// writer to proceed before the end of its scope.
    struct RenameParkGuard;

    impl RenameParkGuard {
        fn arm() -> Self {
            keyspace::snapshot_stream::test_reset_parked_before_rename();
            keyspace::snapshot_stream::test_hold_before_rename(true);
            Self
        }
        fn disarm(self) {
            keyspace::snapshot_stream::test_hold_before_rename(false);
        }
    }

    impl Drop for RenameParkGuard {
        fn drop(&mut self) {
            keyspace::snapshot_stream::test_hold_before_rename(false);
        }
    }

    fn args(parts: &[&[u8]]) -> Vec<Vec<u8>> {
        parts.iter().map(|part| part.to_vec()).collect()
    }

    fn info_field(server: &mut Server, section: &[u8], field: &str) -> String {
        let reply = server.info(false, &args(&[b"INFO", section]));
        let text = String::from_utf8_lossy(&reply).into_owned();
        text.lines()
            .find_map(|line| line.strip_prefix(&format!("{field}:")))
            .unwrap_or_else(|| panic!("{field} missing in INFO"))
            .to_string()
    }

    fn clone_counters(server: &mut Server) -> (usize, usize, usize) {
        (
            info_field(server, b"persistence", "snapshot_clone_bytes")
                .parse()
                .expect("clone bytes"),
            info_field(server, b"persistence", "snapshot_clone_pin_bytes")
                .parse()
                .expect("clone pin bytes"),
            info_field(server, b"persistence", "snapshot_clones_open")
                .parse()
                .expect("clones open"),
        )
    }

    fn assert_run_charges_drained(server: &Server, context: &str) {
        let counters = server
            .snapshot_last_run_counters
            .as_ref()
            .unwrap_or_else(|| {
                panic!("{context}: a finished attached run must record its counters")
            });
        let end = Instant::now() + Duration::from_secs(60);
        loop {
            let (bytes, pin) = (counters.bytes(), counters.pin());
            if bytes == 0 && pin == 0 {
                return;
            }
            assert!(
                Instant::now() < end,
                "{context}: the run's clone charges did not drain: bytes={bytes} pin={pin}"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    fn member(i: usize, len: usize) -> Vec<u8> {
        let mut value = format!("m{i:06}").into_bytes();
        value.resize(len, b'x');
        value
    }

    fn large_hash(
        db: &mut keyspace::Db,
        key: &[u8],
        fields: usize,
        value_len: usize,
        volatile_field: Option<i64>,
    ) {
        let mut hash = db.hash_create(key);
        for i in 0..fields {
            let field = format!("f{i:04}");
            let expiry = if i == 0 {
                volatile_field.unwrap_or(-1)
            } else {
                -1
            };
            hash.set(field.as_bytes(), &vec![b'x'; value_len], expiry, false);
        }
        drop(hash);
        assert_eq!(
            db.encoding(key),
            Some(keyspace::Encoding::Hashtable),
            "the test hash must be hashtable-encoded"
        );
    }

    fn large_set(db: &mut keyspace::Db, key: &[u8], members: usize, member_len: usize) {
        let first = member(0, member_len);
        let mut set = db.set_create_for_add(key, &first, members);
        assert!(set.add(&first));
        for i in 1..members {
            assert!(set.add(&member(i, member_len)));
        }
        drop(set);
        assert_eq!(
            db.encoding(key),
            Some(keyspace::Encoding::Hashtable),
            "the test set must be hashtable-encoded"
        );
    }

    fn big_hash(server: &mut Server, db: u32, key: &[u8]) {
        large_hash(server.store.db(db).expect("db"), key, 1200, 512, None);
    }

    fn set_clone_attach(server: &mut Server, on: bool) {
        server.clone_attach = on;
        server.config.insert(
            b"snapshot-clone-attach".to_vec(),
            if on { b"yes".to_vec() } else { b"no".to_vec() },
        );
    }

    fn start_attached(server: &mut Server, dir: &Path) {
        server.snapshot_dir = dir.to_path_buf();
        set_clone_attach(server, true);
        server.start_bgsave().expect("BGSAVE start");
    }

    fn control_of(server: &Server) -> &std::sync::Arc<ThreadControl> {
        server
            .snapshot
            .as_ref()
            .expect("active run")
            .thread
            .as_ref()
            .expect("traversal thread")
            .control()
    }

    /// Drives ticks until the traversal is done, leaving the clone tail (the
    /// writer still draining an unpumped clone).
    fn tick_until_tail(server: &mut Server) {
        let end = Instant::now() + Duration::from_secs(120);
        loop {
            assert!(Instant::now() < end, "BGSAVE never reached the clone tail");
            if server
                .snapshot
                .as_ref()
                .is_none_or(|run| run.traversal_done)
            {
                break;
            }
            server.snapshot_tick(false);
            std::thread::yield_now();
        }
        assert!(server.snapshot.is_some(), "the run ended before the kill");
    }

    /// B1: hold the per-tick clone pump so an attached clone cannot seal. The
    /// reader still scans, so a tail test reaches `traversal_done` with the
    /// clone still open; release lets the next tick pump and seal.
    /// `process_command` never ticks, so a command run while the pump is held
    /// does not pump inside the command window; the hold there is harmless belt.
    fn hold_tail_pump(server: &mut Server, hold: bool) {
        server.snapshot_test_hold_clone_pump = hold;
    }

    /// M1: a held tail never pumped, so it has no queued clone bytes and the
    /// kill's discard/bio-discharge path would be vacuous. Take one single-step
    /// pump, exactly as `end_block_window` does, and require the run's charged
    /// bytes to rise above its pin while the clone stays open.
    fn queue_tail_clone_bytes(server: &mut Server) {
        let counters = server
            .snapshot
            .as_ref()
            .expect("active run")
            .run_counters()
            .expect("run counters");
        let pin = counters.pin();
        server.store.snapshot_pump(Instant::now());
        assert!(
            counters.bytes() > pin,
            "the tail clone has queued bytes above the pin ({} <= {pin})",
            counters.bytes()
        );
        assert!(
            keyspace::open_count() > 0,
            "the clone is still open after the charge pump"
        );
    }

    fn tick_to_end(server: &mut Server) {
        let end = Instant::now() + Duration::from_secs(120);
        while server.snapshot.is_some() {
            assert!(Instant::now() < end, "BGSAVE did not finish");
            server.snapshot_tick(false);
            std::thread::yield_now();
        }
    }

    fn wait_scan_done(server: &mut Server) {
        let end = Instant::now() + Duration::from_secs(120);
        while !control_of(server).is_scan_done() {
            assert!(Instant::now() < end, "the reader never finished the scan");
            std::thread::yield_now();
        }
    }

    /// ADR-0010 (c) 4b: `snapshot_retired_bytes_peak` (thread build) is the
    /// control's retired high-water mark; it is 0 elsewhere. Guard-removed,
    /// the alias stays 0 while the existing control field is positive.
    #[test]
    fn thread_info_reports_snapshot_retired_bytes_peak() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("retired-bytes-peak");
        server.snapshot_dir = dir.clone();
        server
            .store
            .db(0)
            .expect("db0")
            .set(b"large", &vec![b'o'; 9 * 1024 * 1024], None);
        start_attached(&mut server, &dir);
        // EXPIRE is a replacement: its retired pre-image is CHARGED against
        // the retire limit even when the reader has not visited the key, so
        // the high-water mark is non-zero. (A plain SET overwrite of an
        // unvisited value is deliberately uncharged.)
        server
            .store
            .db(0)
            .expect("db0")
            .set_expire(b"large", Some(1000));
        tick_to_end(&mut server);
        assert!(server.rdb_last_bgsave_ok, "the thread save commits");
        let peak: u64 = info_field(&mut server, b"persistence", "snapshot_retired_bytes_peak")
            .parse()
            .expect("retired bytes peak");
        let existing: u64 = info_field(&mut server, b"persistence", "snapshot_retired_peak_bytes")
            .parse()
            .expect("retired peak bytes");
        assert!(
            existing > 0,
            "precondition: the save retired charged bytes (non-vacuous peak)"
        );
        assert_eq!(peak, existing, "the new alias reads the same control value");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// ADR-0010 (c) 4b (thread build): start cost, attach burst, attached
    /// clone count, whole-run elapsed and H1 clone-done are measured with the
    /// real traversal thread. A pre-rename writer park keeps the run open
    /// after the clones complete, so clone-done is strictly before the run.
    #[test]
    fn thread_bgsave_start_attach_and_clone_done_observability() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("thread-observability");
        big_hash(&mut server, 0, b"h");
        let park = RenameParkGuard::arm();
        start_attached(&mut server, &dir);
        assert!(
            server.snapshot_last_start_us > 0,
            "the thread writer spawn + attach is measurable"
        );
        assert!(
            server.snapshot_last_attach_us > 0,
            "the attach burst is measurable"
        );
        assert_eq!(
            server.snapshot_last_clones_attached, 1,
            "the big hash attached"
        );
        // ADR-0010 (c) 4e-2i G4: the thread build latches the same attach totals
        // from the keyspace counters as the default build.
        assert!(
            server.snapshot_last_attached_bytes > 0,
            "the thread build latches the attached value bytes"
        );
        assert!(
            server.snapshot_last_attached_buckets > 0,
            "the thread build latches the attached bucket total"
        );
        assert!(
            server.snapshot_last_attached_entries > 0,
            "the thread build latches the attached live entry count"
        );
        assert_eq!(
            info_field(
                &mut server,
                b"persistence",
                "snapshot_last_attached_entries"
            ),
            server.snapshot_last_attached_entries.to_string()
        );
        let end = Instant::now() + Duration::from_secs(120);
        while !keyspace::snapshot_stream::test_parked_before_rename() {
            assert!(
                Instant::now() < end,
                "the thread writer never reached the pre-rename park"
            );
            server.snapshot_tick(false);
            std::thread::yield_now();
        }
        std::thread::sleep(Duration::from_millis(5));
        server.snapshot_tick(false);
        assert!(
            server.snapshot_clone_done_us > 0,
            "the thread build latches clone-done"
        );
        assert!(
            server.snapshot_clone_done_us < server.snapshot_run_elapsed_us(),
            "thread clone-done excludes the held writer drain: done={} run={}",
            server.snapshot_clone_done_us,
            server.snapshot_run_elapsed_us()
        );
        park.disarm();
        tick_to_end(&mut server);
        assert!(server.rdb_last_bgsave_ok, "the thread save commits");
        assert!(
            server.snapshot_last_run_elapsed_us > 0,
            "the last run's whole wall time is kept"
        );
        // fix2 H-A: the thread build has no executor traversal slice, so the
        // slice-only counter (and its frozen last value) stays 0.
        assert_eq!(
            server.snapshot_traversal_us(),
            0,
            "the thread build reports no executor traversal-slice time"
        );
        assert_eq!(
            info_field(&mut server, b"persistence", "snapshot_traversal_us"),
            "0",
            "INFO exposes 0 traversal-slice time in the thread build"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    /// ADR-0010 (c) 4b fix1b (thread build): the pump total is latched with
    /// clone-done, and `snapshot_traversal_done_us` stays 0 because traversal
    /// runs on the reader thread. Guard-removed, the pump latch stays 0 and
    /// the traversal field would be nonzero.
    #[test]
    fn thread_pump_us_at_clone_done_and_traversal_done_observability() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("thread-pump-clone-done");
        big_hash(&mut server, 0, b"h");
        let park = RenameParkGuard::arm();
        start_attached(&mut server, &dir);
        let end = Instant::now() + Duration::from_secs(120);
        while !keyspace::snapshot_stream::test_parked_before_rename() {
            assert!(
                Instant::now() < end,
                "the thread writer never reached the pre-rename park"
            );
            server.snapshot_tick(false);
            std::thread::yield_now();
        }
        server.snapshot_tick(false);
        assert!(
            server.snapshot_clone_done_us > 0,
            "the thread build latches clone-done"
        );
        assert!(
            server.snapshot_pump_us_at_clone_done > 0,
            "the thread build latches the pump total with clone-done"
        );
        assert_eq!(
            server.snapshot_traversal_done_us, 0,
            "the thread build leaves the default-build traversal field 0"
        );
        park.disarm();
        tick_to_end(&mut server);
        assert!(server.rdb_last_bgsave_ok, "the thread save commits");
        assert_eq!(
            server.snapshot_traversal_done_us, 0,
            "traversal-done stays 0 after a thread-build save too"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    /// ADR-0010 (c) 4b fix1b (thread build): tick pumps feed `pump_calls`;
    /// executor wait-loop pumps feed `pump_wait_calls` only.
    #[test]
    fn thread_pump_calls_are_tick_only_and_wait_calls_separate() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("thread-tick-wait-pumps");
        big_hash(&mut server, 0, b"h");
        start_attached(&mut server, &dir);
        for _ in 0..1_000 {
            if keyspace::snapshot_metrics().pump_calls > 0 {
                break;
            }
            server.snapshot_tick(false);
            std::thread::yield_now();
        }
        assert!(
            keyspace::snapshot_metrics().pump_calls > 0,
            "no thread-build tick pump counted an open-clone call"
        );
        let tick_calls = keyspace::snapshot_metrics().pump_calls;
        let wait_before = keyspace::snapshot_metrics().pump_wait_calls;
        assert!(
            keyspace::open_count() > 0,
            "a wait pump needs an open clone to be non-vacuous"
        );
        server.store.snapshot_pump_wait();
        let m = keyspace::snapshot_metrics();
        assert_eq!(
            m.pump_calls, tick_calls,
            "a thread-build wait-loop pump is not a tick pump call"
        );
        assert!(
            m.pump_wait_calls > wait_before,
            "the thread-build wait pump is counted separately"
        );
        tick_to_end(&mut server);
        assert!(server.rdb_last_bgsave_ok, "the thread save commits");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// ADR-0010 (c) 4b fix1b (thread build): the pump-exclusive `T_last` for 4c
    /// subtracts the iteration's pump while `eventloop_last_iter_us` stays
    /// pump-inclusive.
    #[test]
    fn thread_snapshot_t_last_work_us_excludes_the_iteration_pump() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("thread-tlast-work");
        big_hash(&mut server, 0, b"h");
        start_attached(&mut server, &dir);
        let before = keyspace::snapshot_metrics().pump_total_ns;
        server
            .store
            .snapshot_pump(Instant::now() + Duration::from_millis(2));
        let after = keyspace::snapshot_metrics().pump_total_ns;
        let pump_us = after.saturating_sub(before) / 1_000;
        assert!(pump_us > 0, "the pump took measurable time");
        // Large enough that a descheduled pump cannot exceed the iteration and
        // wrap the subtraction (see the default-build test).
        const ITER_US: u64 = 1_000_000;
        server.update_eventloop_metrics(ITER_US);
        server.record_snapshot_iter_activity(true);
        assert_eq!(
            server.eventloop_last_iter_us, ITER_US,
            "thread-build INFO T_last stays pump-inclusive"
        );
        assert_eq!(
            server.snapshot_t_last_work_us,
            ITER_US.saturating_sub(pump_us),
            "the thread-build work T_last subtracts this iteration's pump"
        );
        tick_to_end(&mut server);
        assert!(server.rdb_last_bgsave_ok, "the thread save commits");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// One attached save attaches a big hash and completes; exactly one
    /// `attach_run` per save; INFO reads the run through the control and the
    /// clone charges drain at the end.
    #[test]
    fn thread_clone_bgsave_attaches_and_completes() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("attach-complete");
        big_hash(&mut server, 0, b"h");
        let attach_calls = keyspace::snapshot_thread::debug_attach_run_calls();
        start_attached(&mut server, &dir);
        assert_eq!(
            keyspace::snapshot_thread::debug_attach_run_calls(),
            attach_calls + 1,
            "one attach_run per save"
        );
        assert!(
            control_of(&server).run().is_some(),
            "the thread build binds one run"
        );
        assert!(
            keyspace::open_count_for(server.store.owner()) > 0,
            "the save attached the big hash"
        );
        // One pump copies part of the head clone; the INFO bytes then read
        // through the control (the run is not in `SnapshotRun.run`). The reader
        // can keep charging between the two reads, so compare with a bounded
        // match loop instead of a single racy equality.
        server.snapshot_tick(false);
        let end = Instant::now() + Duration::from_secs(5);
        let saw_nonzero;
        loop {
            let run_bytes = server
                .snapshot
                .as_ref()
                .and_then(SnapshotRun::run_ref)
                .map_or(0, keyspace::Run::bytes);
            let (bytes, pin, open) = clone_counters(&mut server);
            assert_eq!(pin, 0, "no adopted pin before the traversal claims");
            assert_eq!(open, keyspace::open_count(), "INFO clones-open matches");
            if bytes == run_bytes {
                saw_nonzero = bytes > 0;
                break;
            }
            assert!(
                Instant::now() < end,
                "INFO clone bytes never matched the control: info={bytes} control={run_bytes}"
            );
            std::thread::yield_now();
        }
        assert!(
            saw_nonzero,
            "the pump copied part of the attached hash and INFO reads it through the control"
        );
        tick_to_end(&mut server);
        assert!(server.rdb_last_bgsave_ok, "the thread save commits");
        assert_eq!(clone_counters(&mut server), (0, 0, 0));
        assert_run_charges_drained(&server, "thread attach save");
        let bytes = std::fs::read(dir.join("dump.rdb")).expect("dump");
        let (_, records) = keyspace::record_layout(&bytes).expect("parse the dump");
        assert_eq!(records.len(), 1, "one hash record");
        assert_eq!(records[0].1, b"h".to_vec());
        std::fs::remove_dir_all(&dir).ok();
    }

    /// M1 (production precondition): with a multi-Db store (three non-empty
    /// Dbs) every per-Db start is recorded before the reader spawn, with
    /// nothing in between, and the save binds exactly one run
    /// (`attach_run` once).
    ///
    /// Guard: the order in `start_bgsave` (all starts, then `spawn`).
    /// RED: move the spawn inside the per-Db loop after the first start; the
    /// event log shows `Spawn` before the later `DbStart` events.
    #[test]
    fn thread_bgsave_starts_every_db_before_spawn() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("starts-before-spawn");
        for db in [0u32, 3, 7] {
            big_hash(&mut server, db, b"h");
        }
        set_clone_attach(&mut server, true);
        server.snapshot_dir = dir.clone();
        SPAWN_ORDER.with(|events| events.borrow_mut().clear());
        let attach_calls = keyspace::snapshot_thread::debug_attach_run_calls();
        server.start_bgsave().expect("BGSAVE start");
        assert_eq!(
            keyspace::snapshot_thread::debug_attach_run_calls(),
            attach_calls + 1,
            "exactly one attach_run per save"
        );
        let events = SPAWN_ORDER.with(|events| events.borrow().clone());
        assert_eq!(
            events,
            vec![
                SpawnOrderEvent::DbStart(0),
                SpawnOrderEvent::DbStart(3),
                SpawnOrderEvent::DbStart(7),
                SpawnOrderEvent::Spawn,
            ],
            "every Db starts before the reader spawn, with nothing in between"
        );
        tick_to_end(&mut server);
        assert!(server.rdb_last_bgsave_ok, "the ordered save commits");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// The rollback flag: `snapshot-clone-attach no` in the thread build starts
    /// a non-attaching save (no bound run, no clone), and the save still
    /// succeeds.
    #[test]
    fn clone_attach_off_thread_build_never_attaches() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("attach-off");
        big_hash(&mut server, 0, b"h");
        set_clone_attach(&mut server, false);
        server.snapshot_dir = dir.clone();
        server.start_bgsave().expect("BGSAVE start");
        assert!(
            control_of(&server).run().is_none(),
            "attach off binds no run"
        );
        assert_eq!(keyspace::open_count(), 0, "attach off opens no clone");
        tick_to_end(&mut server);
        assert!(server.rdb_last_bgsave_ok, "the non-attaching save succeeds");
        let bytes = std::fs::read(dir.join("dump.rdb")).expect("dump");
        let (_, records) = keyspace::record_layout(&bytes).expect("parse the dump");
        assert_eq!(records.len(), 1, "one hash record");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// The thread build keeps `self.snapshot` alive through the clone tail, so a
    /// second BGSAVE is refused exactly as in the default build.
    #[test]
    fn thread_bgsave_during_clone_tail_reports_in_progress() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("tail-progress-thread");
        big_hash(&mut server, 0, b"h");
        start_attached(&mut server, &dir);
        hold_tail_pump(&mut server, true);
        tick_until_tail(&mut server);
        assert!(
            keyspace::open_count() > 0,
            "precondition: the clone tail still has an open clone"
        );
        assert!(
            server.snapshot.is_some(),
            "the thread run lives through the tail"
        );
        let reply = server.bgsave_command(&args(&[b"BGSAVE"]));
        assert_eq!(
            reply,
            b"-ERR Background save already in progress\r\n".to_vec(),
            "BGSAVE during the clone tail is refused"
        );
        hold_tail_pump(&mut server, false);
        tick_to_end(&mut server);
        assert!(server.rdb_last_bgsave_ok, "the tail save commits");
        server.start_bgsave().expect("the next BGSAVE starts");
        tick_to_end(&mut server);
        assert!(server.rdb_last_bgsave_ok, "the next BGSAVE succeeds");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// L1: a writer that already FAILED in the clone tail is an error, not a
    /// kill. The thread build's dummy sink is not a failure channel, so both
    /// `snapshot_aborted` and the tick's top check must read the writer
    /// handle's failure flag. A destructive command in that state must keep
    /// `rdb_last_bgsave_ok=false` (status err), matching the default build and
    /// Valkey; without the OR-in the FLUSHALL is classified as a kill and the
    /// failure is silently masked with `ok`.
    ///
    /// Guard: the writer-failure OR-in in `snapshot_aborted` and the tick top
    /// check.
    /// RED: remove the OR-in; the save is reported `ok` and this test fails.
    #[test]
    fn thread_tail_writer_failure_is_an_error_not_a_kill() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("tail-writer-error");
        large_hash(server.store.db(0).expect("db0"), b"h", 20000, 512, None);
        server.rdb_last_bgsave_ok = true;
        start_attached(&mut server, &dir);
        // Reach the tail deterministically: the reader scans on its own, then
        // one tick ends the Db snapshots and stops it.
        wait_scan_done(&mut server);
        server.snapshot_tick(false);
        assert!(
            server.snapshot.as_ref().expect("run").traversal_done,
            "precondition: the clone tail is reached"
        );
        // Fail the writer on a queued clone item (the count lie fails it in
        // both profiles), then drive the pump until the writer exits.
        keyspace::snapshot_stream::set_clone_item_count_lie(1);
        let end = Instant::now() + Duration::from_secs(60);
        while !server
            .snapshot
            .as_ref()
            .expect("run")
            .handle
            .as_ref()
            .expect("writer handle")
            .is_finished()
        {
            assert!(Instant::now() < end, "the writer never failed in the tail");
            let _ = server
                .store
                .snapshot_pump(Instant::now() + Duration::from_millis(1));
            std::thread::yield_now();
        }
        keyspace::snapshot_stream::set_clone_item_count_lie(0);
        assert!(
            server.snapshot_aborted(),
            "a finished writer that returned Err is aborted, not a live kill"
        );
        let reply = server.flush(0, "flushall", &args(&[b"FLUSHALL"]));
        assert_eq!(reply, b"+OK\r\n".to_vec());
        assert!(
            !server.snapshot.as_ref().expect("run").killed,
            "a failed save must not be reclassified as a kill by FLUSHALL"
        );
        tick_to_end(&mut server);
        assert!(
            !server.rdb_last_bgsave_ok,
            "a save whose writer already failed must report err"
        );
        assert!(
            server.rdb_last_bgsave_error.is_some(),
            "an error is stored for the failed save"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    /// L1 (fix3): the tick's writer-failure OR-ins are load-bearing on their
    /// own. The writer has already set `failed`, but a test hook holds it alive
    /// after the error, so `StreamHandle::is_finished()` is false and the end
    /// block cannot run. One tick must still abort the run's clones.
    ///
    /// Guard: the `run.writer_failed()` OR-ins in `snapshot_tick`'s top check
    /// and post-pump check, jointly (either one alone suffices, so removing a
    /// single one keeps this test green). The post-slice OR-in is unreachable
    /// in the thread build (the slice loop needs `!traversal_done`) and is not
    /// pinned here (Opus diff-check fix3 3-iv, L-1).
    /// RED: remove both the top-check and post-pump OR-ins; `open_count()`
    /// stays 1 after the tick (the pump is still held, so it cannot seal the
    /// clone either).
    #[test]
    fn thread_tick_aborts_clones_when_the_writer_failed() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("tick-writer-failed");
        large_hash(server.store.db(0).expect("db0"), b"h", 20000, 512, None);
        start_attached(&mut server, &dir);
        hold_tail_pump(&mut server, true);
        tick_until_tail(&mut server);
        assert!(
            keyspace::open_count() > 0,
            "precondition: the held tail has an open clone"
        );
        {
            let handle = server
                .snapshot
                .as_ref()
                .expect("run")
                .handle
                .as_ref()
                .expect("writer handle");
            handle.test_hold_after_failure(true);
            handle.test_fail_writer();
        }
        let end = Instant::now() + Duration::from_secs(60);
        while server
            .snapshot
            .as_ref()
            .expect("run")
            .handle
            .as_ref()
            .expect("writer handle")
            .test_failure_holds()
            == 0
        {
            assert!(
                Instant::now() < end,
                "the failed writer never entered the hold"
            );
            std::thread::yield_now();
        }
        assert!(
            keyspace::open_count() > 0,
            "precondition: the failed, held writer leaves its clone open"
        );
        server.snapshot_tick(false);
        let (held, still_open) = {
            let handle = server
                .snapshot
                .as_ref()
                .expect("run")
                .handle
                .as_ref()
                .expect("writer handle");
            let held = !handle.is_finished();
            handle.test_hold_after_failure(false);
            (held, keyspace::open_count())
        };
        assert!(
            held,
            "the failed writer stayed alive through the tick (the end block could not run)"
        );
        assert_eq!(
            still_open, 0,
            "the tick aborted the run's clones on writer_failed alone"
        );
        tick_to_end(&mut server);
        assert!(
            !server.rdb_last_bgsave_ok,
            "the failed save reports err once the writer is released"
        );
        assert_eq!(clone_counters(&mut server), (0, 0, 0));
        assert_run_charges_drained(&server, "writer failed and held through a tick");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A failed reader spawn leaves no clone open and no Db snapshot behind.
    /// `spawn`'s failure path aborts the bound run itself (3-iv removed the
    /// server's separate abort) and the server ends each Db's snapshot.
    #[test]
    fn thread_spawn_failure_leaves_no_clone() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("spawn-failure");
        big_hash(&mut server, 0, b"h");
        server.snapshot_dir = dir.clone();
        set_clone_attach(&mut server, true);
        keyspace::snapshot_thread::fail_next_spawn();
        let error = server.start_bgsave().expect_err("the injected spawn fails");
        assert_eq!(error.to_string(), "injected snapshot thread spawn failure");
        assert_eq!(
            keyspace::open_count(),
            0,
            "a failed spawn leaves no clone open"
        );
        assert!(server.snapshot.is_none(), "a failed spawn installs no run");
        assert!(
            !server.store.db(0).expect("db0").snapshot_present(),
            "the server ended the Db's thread snapshot"
        );
        // The next save starts clean.
        server.start_bgsave().expect("the next BGSAVE starts");
        tick_to_end(&mut server);
        assert!(server.rdb_last_bgsave_ok, "the next BGSAVE succeeds");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// The server run-start refusal runs before EVERY per-Db start: a leftover
    /// clone of this store on a LATER Db (Db 3, with Db 0 also non-empty) is
    /// aborted before any per-Db start, so the keyspace `Plain` guard (attach
    /// off here) sees no orphan when it reaches Db 3 and refuses nothing.
    ///
    /// Guard: the hoisted refusal in `start_bgsave`.
    /// RED: move the refusal block below the first per-Db start (Db 0); Db 3's
    /// start then sees the orphan and the new control's `orphan_refusals` rises.
    #[test]
    fn thread_server_run_start_refusal_precedes_db_starts() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("run-start-refusal");
        big_hash(&mut server, 0, b"a");
        big_hash(&mut server, 3, b"h");
        // Leave a clone open in the tail on a LATER Db, outside the server's
        // `snapshot` slot.
        let (leak_handle, leak_control) = {
            let path = dir.join("leak.rdb");
            let mut counts = [(0usize, 0usize); 16];
            counts[3] = (1, 0);
            let (sink, handle) =
                keyspace::snapshot_stream::writer_rdb_thread(&path, 8 << 20, counts, None)
                    .expect("leak writer");
            let control = ThreadControl::with_clone_max(sink, keyspace::DEFAULT_CLONE_MAX_BYTES);
            control.attach_run(keyspace::new_run());
            let v3 = attach_thread_snapshot_run(server.store.db(3).expect("db3"), control.clone());
            let reader =
                snapshot_thread::spawn(vec![v3], control.clone(), None).expect("leak reader");
            let end = Instant::now() + Duration::from_secs(60);
            while !reader.is_scan_done() {
                assert!(Instant::now() < end, "the leak scan never finished");
                std::thread::yield_now();
            }
            server.store.db(3).expect("db3").end_thread_snapshot();
            reader.stop();
            reader.join().expect("leak reader join");
            assert_eq!(
                keyspace::open_count_for(server.store.owner()),
                1,
                "precondition: one leftover clone of this store"
            );
            (handle, control)
        };
        // Attach off: the per-Db start is the `Plain` path, which would refuse
        // the orphan if the server refusal had not already run.
        set_clone_attach(&mut server, false);
        server.snapshot_dir = dir.clone();
        server.start_bgsave().expect("BGSAVE start");
        let control = control_of(&server);
        assert_eq!(
            control.orphan_refusals(),
            0,
            "the server refusal ran before every per-Db start"
        );
        assert!(
            !control.is_aborted(),
            "the new save is not aborted by a keyspace refusal"
        );
        assert_eq!(
            keyspace::open_count_for(server.store.owner()),
            0,
            "the leftover clone was aborted before the starts"
        );
        tick_to_end(&mut server);
        assert!(server.rdb_last_bgsave_ok, "the new save succeeds");
        let _ = leak_handle.wait();
        drop(leak_control);
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A5/Q7: a FLUSHDB that does not touch the run's Dbs is still a kill when
    /// clones are open, and the thread control is aborted at once (the dummy
    /// sink is not a kill channel).
    ///
    /// Guard: the `request_abort` in `kill_snapshot_for`.
    /// RED: drop it; `thread.is_aborted()` is false right after the command.
    #[test]
    fn thread_kill_requests_thread_abort() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("kill-request-abort");
        big_hash(&mut server, 0, b"h");
        start_attached(&mut server, &dir);
        let thread_control = std::sync::Arc::clone(control_of(&server));
        assert!(
            keyspace::open_count() > 0,
            "precondition: the save has an open clone"
        );
        let reply = server.flush(9, "flushdb", &args(&[b"FLUSHDB", b"SYNC"]));
        assert_eq!(reply, b"+OK\r\n".to_vec());
        assert!(
            thread_control.is_aborted(),
            "the kill aborted the traversal thread at once (A5/Q7)"
        );
        assert!(
            server.snapshot.as_ref().expect("run").killed,
            "the command is classified as a kill"
        );
        assert_eq!(keyspace::open_count(), 0, "the kill aborted the clones");
        tick_to_end(&mut server);
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A FLUSHDB of a Db outside the run, in the clone tail, still kills the
    /// save (clones open, so `kill_snapshot_for` runs) and aborts the reader's
    /// clones at once.
    ///
    /// Honest scope: the Db operation (`Db::flush`'s `view::abort_all()`) also
    /// closes them, so this command-level test pins the user-visible behaviour,
    /// not `kill_snapshot_for`'s `abort_clones` alone. The redundant
    /// `abort_clones` is defence in depth (map §B.6); the isolating pin of the
    /// classifier is `thread_kill_snapshot_for_aborts_clones` below.
    ///
    /// Guard: the command classification (`kill_snapshot_for`).
    /// RED: drop `kill_snapshot_for`'s abort; the Db op still closes them, so
    /// this test alone cannot fail on that guard (the direct test does).
    #[test]
    fn thread_kill_unaffected_flushdb_tail_aborts_clones() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("tail-unaffected-kill");
        big_hash(&mut server, 0, b"h");
        start_attached(&mut server, &dir);
        hold_tail_pump(&mut server, true);
        tick_until_tail(&mut server);
        assert!(
            keyspace::open_count() > 0,
            "precondition: the clone tail has an open clone"
        );
        assert!(
            server
                .snapshot
                .as_ref()
                .expect("run")
                .thread
                .as_ref()
                .is_some(),
            "precondition: the tail keeps the traversal control"
        );
        queue_tail_clone_bytes(&mut server);
        let reply = server.flush(9, "flushdb", &args(&[b"FLUSHDB", b"SYNC"]));
        assert_eq!(reply, b"+OK\r\n".to_vec());
        hold_tail_pump(&mut server, false);
        assert!(
            server.snapshot.as_ref().expect("run").killed,
            "an unaffected FLUSHDB in the clone tail is a kill"
        );
        assert_eq!(
            keyspace::open_count(),
            0,
            "the kill aborted the clones at once (abort_clones in kill_snapshot_for)"
        );
        tick_to_end(&mut server);
        std::fs::remove_dir_all(&dir).ok();
    }

    /// Pins the kill classifier itself: it aborts the run's clones in the tail,
    /// before any Db operation runs.
    ///
    /// Honest scope: this is a pin of `kill_snapshot_for`, NOT an isolating
    /// production pin. Production always follows the classifier with a
    /// destructive Db op whose `view::abort_all()` also closes the clones, so
    /// the `abort_clones` call is redundant defence in depth (map §B.6). The
    /// command-level G8 matrix therefore cannot fail on it either; only this
    /// direct call can.
    ///
    /// Guard: `run.abort_clones()` in `kill_snapshot_for`.
    /// RED: drop it; `open_count() > 0` after the classifier returns.
    #[test]
    fn thread_kill_snapshot_for_aborts_clones() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("kill-classifier-clones");
        big_hash(&mut server, 0, b"h");
        start_attached(&mut server, &dir);
        hold_tail_pump(&mut server, true);
        tick_until_tail(&mut server);
        assert!(
            keyspace::open_count() > 0,
            "precondition: the clone tail has an open clone"
        );
        queue_tail_clone_bytes(&mut server);
        server.kill_snapshot_for("test", Some(9), false);
        hold_tail_pump(&mut server, false);
        assert!(
            server.snapshot.as_ref().expect("run").killed,
            "the classifier marks the run killed"
        );
        assert_eq!(
            keyspace::open_count(),
            0,
            "kill_snapshot_for aborted the clone tail"
        );
        tick_to_end(&mut server);
        std::fs::remove_dir_all(&dir).ok();
    }

    /// G8: a kill in any phase is a kill for all four commands: status, dirty
    /// and lastsave unchanged, `open_count()==0` before any join, and the next
    /// BGSAVE succeeds.
    ///
    /// M1 honesty: only the `tail` rows charge the clone before the command
    /// (`queue_tail_clone_bytes`), so only those exercise the discard/bio
    /// discharge path. The `traversal` and `scan-done` rows never pump, so no
    /// item is ever queued; for those rows `assert_run_charges_drained` is a
    /// no-leak pin (the counters must stay zero), not a discharge exercise.
    #[test]
    fn thread_g8_kill_matrix() {
        let _serial = serial();
        for phase in ["traversal", "scan-done", "tail"] {
            for command in ["FLUSHALL", "FLUSHDB-SYNC", "FLUSHDB-ASYNC", "SWAPDB"] {
                let mut server = Server::new();
                let dir = fresh_dir(&format!("thread-kill-{phase}-{command}"));
                // A ~10 MiB attached hash supplies a clone that survives a
                // single tick's pump; the small keys let the reader scan on its
                // own. Each phase's precondition is forced by construction: a
                // reader gate (traversal), no tick (scan-done), or a held pump
                // (tail).
                large_hash(server.store.db(0).expect("db0"), b"h", 20000, 512, None);
                for i in 0..20_000 {
                    server
                        .store
                        .db(0)
                        .expect("db0")
                        .set(format!("k{i}").as_bytes(), b"v", None);
                }
                server.rdb_last_bgsave_ok = true;
                server.rdb_last_save_time = 12345;
                server.rdb_changes_since_last_save = 7;
                if phase == "traversal" {
                    keyspace::snapshot_thread::gate_next_reader();
                }
                start_attached(&mut server, &dir);
                match phase {
                    "traversal" => {
                        let end = Instant::now() + Duration::from_secs(120);
                        while control_of(&server).reader_gate_parks() == 0 {
                            assert!(
                                Instant::now() < end,
                                "the reader never reached the traversal gate"
                            );
                            std::thread::yield_now();
                        }
                        assert!(
                            !control_of(&server).is_scan_done(),
                            "precondition: the reader is parked before scanning"
                        );
                        assert!(
                            server.store.db(0).expect("db0").snapshot_present(),
                            "precondition: the Db traversal is unfinished"
                        );
                    }
                    "scan-done" => {
                        wait_scan_done(&mut server);
                        assert!(
                            server.snapshot.as_ref().expect("run").thread.is_some(),
                            "precondition: the reader is not joined yet"
                        );
                        assert!(
                            !server.snapshot.as_ref().expect("run").traversal_done,
                            "precondition: no tick has ended the traversal"
                        );
                    }
                    "tail" => {
                        // Reach the tail without letting the writer seal the
                        // clone: the reader scans on its own, then one tick ends
                        // the Db snapshots and stops the reader. The pump hold
                        // keeps the ~10 MiB clone open through that tick.
                        wait_scan_done(&mut server);
                        hold_tail_pump(&mut server, true);
                        server.snapshot_tick(false);
                        assert!(
                            server.snapshot.as_ref().expect("run").traversal_done,
                            "precondition: the traversal is done"
                        );
                        assert!(
                            keyspace::open_count() > 0,
                            "precondition: the clone tail has an open clone"
                        );
                        queue_tail_clone_bytes(&mut server);
                    }
                    _ => unreachable!(),
                }
                let reply = match command {
                    "FLUSHALL" => server.flush(0, "flushall", &args(&[b"FLUSHALL", b"ASYNC"])),
                    "FLUSHDB-SYNC" => server.flush(0, "flushdb", &args(&[b"FLUSHDB", b"SYNC"])),
                    "FLUSHDB-ASYNC" => server.flush(0, "flushdb", &args(&[b"FLUSHDB", b"ASYNC"])),
                    "SWAPDB" => {
                        let mut c = client();
                        run(&mut server, &mut c, &[b"SWAPDB", b"0", b"1"])
                    }
                    _ => unreachable!(),
                };
                assert_eq!(reply, b"+OK\r\n".to_vec(), "{phase}/{command} reply");
                if phase == "traversal" {
                    control_of(&server).set_reader_gate(false);
                }
                if phase == "tail" {
                    hold_tail_pump(&mut server, false);
                }
                assert_eq!(
                    keyspace::open_count(),
                    0,
                    "{phase}/{command}: the kill aborted every clone before any join"
                );
                // L3: the Db op's abort wait never saw a clone open, and the
                // reader has stopped right after the command.
                let control = control_of(&server);
                assert_eq!(
                    control.abort_wait_saw_open(),
                    0,
                    "{phase}/{command}: abort_and_wait entered with no clone open"
                );
                assert!(
                    control.is_scan_done(),
                    "{phase}/{command}: the reader stopped right after the command"
                );
                assert!(
                    server.snapshot.as_ref().expect("run").killed,
                    "{phase}/{command}: classified as a kill"
                );
                let dirty_after_command = server.rdb_changes_since_last_save;
                tick_to_end(&mut server);
                assert!(
                    server.rdb_last_bgsave_ok,
                    "{phase}/{command}: status unchanged"
                );
                assert_eq!(
                    server.rdb_last_save_time, 12345,
                    "{phase}/{command}: lastsave unchanged"
                );
                assert_eq!(
                    server.rdb_changes_since_last_save, dirty_after_command,
                    "{phase}/{command}: the kill does not touch the dirty count"
                );
                assert!(
                    server.rdb_last_bgsave_error.is_none(),
                    "{phase}/{command}: no error stored"
                );
                assert_eq!(clone_counters(&mut server), (0, 0, 0));
                // M1: charged only in the `tail` rows; a no-leak zero pin for
                // the traversal and scan-done rows (see the test doc).
                assert_run_charges_drained(&server, command);
                // The next save succeeds.
                server.start_bgsave().expect("the next BGSAVE starts");
                tick_to_end(&mut server);
                assert!(
                    server.rdb_last_bgsave_ok,
                    "{phase}/{command}: the next BGSAVE succeeds"
                );
                std::fs::remove_dir_all(&dir).ok();
            }
        }
    }

    /// FLUSHALL in the **writer-only** phase (thread build): the scan is done,
    /// every Db snapshot is ended and no clone is open, but the writer is still
    /// draining queued chunks. The reader has already called `finish_sink(true)`
    /// and exited, so the abort cannot arrive through a clone; `request_abort`
    /// reaches the real sink's `Shared::abort_sink` through the control's
    /// hard-wait handle. The writer is parked before its first chunk for
    /// determinism.
    ///
    /// Guard: the `kill_writer_only && db.is_none()` branch of
    /// `kill_snapshot_for` selecting `!writer_finished`, plus `request_abort` →
    /// `HardWaitHandle::abort` → `Shared::abort_sink` on the real sink; without
    /// either the writer commits the pre-flush dump (or the kill is not
    /// classified).
    #[test]
    fn thread_flushall_writer_only_is_a_kill() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("thread-flushall-writer-only");
        for i in 0..256 {
            server
                .store
                .db(0)
                .expect("db0")
                .set(format!("k{i}").as_bytes(), &[b'v'; 200], None);
        }
        server.rdb_last_bgsave_ok = true;
        server.rdb_last_save_time = 12345;
        server.rdb_changes_since_last_save = 7;
        let path = dir.join("dump.rdb");
        let previous = b"previous-dump".to_vec();
        std::fs::write(&path, &previous).expect("previous dump");
        HOLD_NEXT_BGSAVE_CHUNKS.store(true, std::sync::atomic::Ordering::Release);
        start_attached(&mut server, &dir);
        // The reader scans on its own; one tick ends the Db snapshots and stops
        // it. The writer is parked, so traversal_done is writer-only (no clone).
        tick_until_tail(&mut server);
        // The tick that set `traversal_done` also stopped the reader. Wait for
        // it to exit and call `finish_sink(true)`: from then on `request_abort`
        // cannot reach the writer through the reader, so only the explicit sink
        // abort can stop it — the guard this test pins, reached with state, not
        // timing.
        let end = Instant::now() + Duration::from_secs(60);
        while !server
            .snapshot
            .as_ref()
            .expect("run")
            .thread
            .as_ref()
            .expect("thread handle")
            .is_finished()
        {
            assert!(Instant::now() < end, "the reader never exited");
            std::thread::yield_now();
        }
        let run = server.snapshot.as_ref().expect("run");
        assert!(
            !run.handle.as_ref().expect("writer handle").is_finished(),
            "precondition: the writer is still writing queued chunks"
        );
        assert!(
            !server.store.db(0).expect("db0").snapshot_present(),
            "precondition: every Db snapshot is ended"
        );
        assert_eq!(
            keyspace::open_count(),
            0,
            "precondition: writer-only has no open clone"
        );
        let reply = server.flush(0, "flushall", &args(&[b"FLUSHALL", b"SYNC"]));
        assert_eq!(reply, b"+OK\r\n".to_vec());
        assert!(
            server.snapshot.as_ref().expect("run").killed,
            "a writer-only FLUSHALL is a kill"
        );
        assert_eq!(keyspace::open_count(), 0, "the kill leaves no clone open");
        let dirty_after_command = server.rdb_changes_since_last_save;
        server
            .snapshot
            .as_ref()
            .expect("run")
            .handle
            .as_ref()
            .expect("writer handle")
            .test_hold_writer(false);
        tick_to_end(&mut server);
        assert!(
            server.rdb_last_bgsave_ok,
            "the killed run leaves the status as it was"
        );
        assert_eq!(
            server.rdb_last_save_time, 12345,
            "the kill does not advance lastsave"
        );
        assert_eq!(
            server.rdb_changes_since_last_save, dirty_after_command,
            "the kill does not touch the dirty count"
        );
        assert!(
            server.rdb_last_bgsave_error.is_none(),
            "a kill is not an error"
        );
        assert_eq!(
            std::fs::read(&path).expect("dump"),
            previous,
            "the killed writer never publishes its dump"
        );
        assert_eq!(keyspace::open_count(), 0, "no clone survives the run");
        assert_eq!(clone_counters(&mut server), (0, 0, 0));
        // The next BGSAVE succeeds and publishes a fresh dump.
        server.store.db(0).expect("db0").set(b"after", b"v", None);
        server.rdb_last_bgsave_ok = false;
        server.start_bgsave().expect("the next BGSAVE starts");
        tick_to_end(&mut server);
        assert!(server.rdb_last_bgsave_ok, "the next BGSAVE succeeds");
        assert_ne!(
            std::fs::read(&path).expect("dump"),
            previous,
            "the next BGSAVE publishes a new dump"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    /// Guard: `abort_snapshot_for_shutdown` sees a writer that has already
    /// published and lets the normal end block run its bookkeeping. On the
    /// failed-final-save cancel path the server keeps serving, so LASTSAVE and
    /// `rdb_changes_since_last_save` must reflect the published dump rather
    /// than claiming it never happened. (thread build)
    #[test]
    fn thread_shutdown_after_writer_finished_runs_bookkeeping() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("thread-shutdown-after-writer-finished");
        server.snapshot_dir = dir.clone();
        for i in 0..64 {
            server
                .store
                .db(0)
                .expect("db0")
                .set(format!("k{i}").as_bytes(), &[b'v'; 200], None);
        }
        server.rdb_last_bgsave_ok = true;
        server.rdb_last_save_time = 12345;
        server.rdb_changes_since_last_save = 7;
        let path = dir.join("dump.rdb");
        let previous = b"previous-dump".to_vec();
        std::fs::write(&path, &previous).expect("previous dump");
        HOLD_NEXT_BGSAVE_CHUNKS.store(true, std::sync::atomic::Ordering::Release);
        server.start_bgsave().expect("BGSAVE start");
        let end = Instant::now() + Duration::from_secs(60);
        while !server.snapshot.as_ref().expect("run").traversal_done {
            assert!(Instant::now() < end, "the traversal never finished");
            server.snapshot_tick(false);
            std::thread::yield_now();
        }
        let handle = server
            .snapshot
            .as_ref()
            .expect("run")
            .handle
            .as_ref()
            .expect("writer handle");
        handle.test_hold_writer(false);
        while !handle.is_finished() {
            assert!(Instant::now() < end, "the writer never finished");
            std::thread::yield_now();
        }
        // No tick after the writer finished: the normal end block has not run.
        assert!(
            server.snapshot.is_some(),
            "precondition: the run's end block is still pending"
        );
        server.abort_snapshot_for_shutdown();
        assert!(server.snapshot.is_none(), "the run was finished");
        assert!(
            server.rdb_last_bgsave_ok,
            "the published save keeps status ok"
        );
        assert!(
            server.rdb_last_save_time > 12345,
            "a published dump advances LASTSAVE even on the cancel path"
        );
        assert_eq!(
            server.rdb_changes_since_last_save, 0,
            "a published dump subtracts its start count"
        );
        assert!(
            server.rdb_last_bgsave_error.is_none(),
            "a published save stores no error"
        );
        assert_eq!(clone_counters(&mut server), (0, 0, 0));
        assert_ne!(
            std::fs::read(&path).expect("dump"),
            previous,
            "the writer already published its dump"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    /// F3 (thread build): the writer can publish between scan-done and the next
    /// tick. `abort_snapshot_for_shutdown` must not take the tick's
    /// `end_snapshot_run` branch then: only the tick clears each Db's
    /// `thread_snapshot`, so the early branch would leave it set and the next
    /// snapshot start panics at `keyspace/src/lib.rs:1243`. The scan is polled
    /// WITHOUT a tick, so `traversal_done` stays false while the reader is
    /// stopped, the held writer is released, and it finishes and publishes.
    #[test]
    fn thread_abort_after_writer_finished_without_scan_tick_clears_thread_snapshot() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("thread-abort-before-scan-tick");
        server.snapshot_dir = dir.clone();
        for i in 0..64 {
            server
                .store
                .db(0)
                .expect("db0")
                .set(format!("k{i}").as_bytes(), &[b'v'; 200], None);
        }
        HOLD_NEXT_BGSAVE_CHUNKS.store(true, std::sync::atomic::Ordering::Release);
        server.start_bgsave().expect("BGSAVE start");
        wait_scan_done(&mut server);
        let end = Instant::now() + Duration::from_secs(60);
        let dbs = {
            let run = server.snapshot.as_ref().expect("run");
            assert!(
                !run.traversal_done,
                "precondition: no tick has observed scan-done"
            );
            run.dbs.clone()
        };
        // The reader calls `finish_sink(true)` only once stopped; stopping it is
        // what lets the held writer finish. Only the tick sets `traversal_done`,
        // so it stays false: this is the publish-before-tick window.
        server
            .snapshot
            .as_ref()
            .expect("run")
            .thread
            .as_ref()
            .expect("traversal thread")
            .stop();
        let handle = server
            .snapshot
            .as_ref()
            .expect("run")
            .handle
            .as_ref()
            .expect("writer handle");
        handle.test_hold_writer(false);
        while !handle.is_finished() {
            assert!(Instant::now() < end, "the writer never finished");
            std::hint::black_box(());
        }
        assert!(
            !server.snapshot.as_ref().expect("run").traversal_done,
            "precondition: the writer published before any tick"
        );
        server.abort_snapshot_for_shutdown();
        assert!(server.snapshot.is_none(), "the run was ended");
        // Capture the leak before the next start, then let `start_bgsave` be the
        // thing that fails on the unguarded code: it panics in
        // `keyspace::Db::start_thread_snapshot_inner` on the leftover snapshot.
        let leaked: Vec<u32> = dbs
            .iter()
            .copied()
            .filter(|&db| {
                server
                    .store
                    .db(db)
                    .expect("database index")
                    .snapshot_present()
            })
            .collect();
        server.start_bgsave().expect("the next BGSAVE starts");
        assert!(
            leaked.is_empty(),
            "the aborted run left a thread snapshot on {leaked:?}"
        );
        tick_to_end(&mut server);
        assert!(server.rdb_last_bgsave_ok, "the next BGSAVE succeeds");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// M1 (F phase, thread build): the writer finished OK and the end block has
    /// not run yet. FLUSHALL must not reclassify it as a kill. The writer is held
    /// before its first chunk, released, and waited on with `is_finished()`
    /// **without ticking**, so only the `!writer_finished` test can keep the
    /// command from killing it. Guard: `!writer_finished` inside the
    /// `kill_writer_only && db.is_none()` branch of `kill_snapshot_for`; with
    /// RED R4 the command marks the run killed and leaves lastsave/dirty
    /// untouched, but the dump was already published before the command.
    #[test]
    fn thread_flushall_after_writer_finished_is_not_a_kill() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("thread-flushall-after-writer-finished");
        for i in 0..256 {
            server
                .store
                .db(0)
                .expect("db0")
                .set(format!("k{i}").as_bytes(), &[b'v'; 200], None);
        }
        server.rdb_last_bgsave_ok = true;
        server.rdb_last_save_time = 12345;
        server.rdb_changes_since_last_save = 7;
        let path = dir.join("dump.rdb");
        let previous = b"previous-dump".to_vec();
        std::fs::write(&path, &previous).expect("previous dump");
        HOLD_NEXT_BGSAVE_CHUNKS.store(true, std::sync::atomic::Ordering::Release);
        start_attached(&mut server, &dir);
        tick_until_tail(&mut server);
        let end = Instant::now() + Duration::from_secs(60);
        while !server
            .snapshot
            .as_ref()
            .expect("run")
            .thread
            .as_ref()
            .expect("thread handle")
            .is_finished()
        {
            assert!(Instant::now() < end, "the reader never exited");
            std::thread::yield_now();
        }
        let handle = server
            .snapshot
            .as_ref()
            .expect("run")
            .handle
            .as_ref()
            .expect("writer handle");
        handle.test_hold_writer(false);
        while !handle.is_finished() {
            assert!(Instant::now() < end, "the writer never finished");
            std::thread::yield_now();
        }
        let reply = server.flush(0, "flushall", &args(&[b"FLUSHALL", b"SYNC"]));
        assert_eq!(reply, b"+OK\r\n".to_vec());
        assert!(
            !server.snapshot.as_ref().expect("run").killed,
            "a writer that already published is not a kill"
        );
        let dirty_after_command = server.rdb_changes_since_last_save;
        tick_to_end(&mut server);
        assert!(
            server.rdb_last_bgsave_ok,
            "the finished save keeps status ok"
        );
        assert!(
            server.rdb_last_save_time > 12345,
            "the finished save advances lastsave"
        );
        assert_eq!(
            server.rdb_changes_since_last_save,
            dirty_after_command.saturating_sub(7),
            "the finished save reduces dirty by its start count"
        );
        assert!(
            server.rdb_last_bgsave_error.is_none(),
            "the finished save stores no error"
        );
        assert!(
            std::fs::read(&path).expect("dump") != previous,
            "the finished save published its dump"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    /// M2 (thread build): SHUTDOWN in the writer-only phase aborts a writer that
    /// is mid-drain of a multi-chunk queue. The dummy `run.sink` cannot carry
    /// the abort, so `request_abort` must reach the real sink through
    /// `HardWaitHandle::abort`. Without it the writer drains the whole queue
    /// before exiting and publishes the dump. Guard: `thread.control().request_abort()` in
    /// `abort_snapshot_for_shutdown` (and the writer's `shared.is_aborted()`
    /// pop-loop bail).
    #[test]
    fn thread_shutdown_in_writer_only_phase_does_not_publish() {
        let _serial = serial();
        use std::sync::atomic::Ordering::SeqCst;
        let mut server = Server::new();
        let dir = fresh_dir("thread-shutdown-writer-only");
        for i in 0..16000 {
            server
                .store
                .db(0)
                .expect("db0")
                .set(format!("k{i}").as_bytes(), &[b'v'; 400], None);
        }
        server.rdb_last_bgsave_ok = true;
        server.rdb_last_save_time = 12345;
        server.rdb_changes_since_last_save = 7;
        let path = dir.join("dump.rdb");
        let previous = b"previous-dump".to_vec();
        std::fs::write(&path, &previous).expect("previous dump");
        let buf0 = alloc_acct::category_bytes(alloc_acct::Category::SnapshotBuffer);
        HOLD_NEXT_BGSAVE_CHUNKS.store(true, SeqCst);
        start_attached(&mut server, &dir);
        tick_until_tail(&mut server);
        let end = Instant::now() + Duration::from_secs(120);
        while !server
            .snapshot
            .as_ref()
            .expect("run")
            .thread
            .as_ref()
            .expect("thread handle")
            .is_finished()
        {
            assert!(Instant::now() < end, "the reader never exited");
            std::thread::yield_now();
        }
        let handle = server
            .snapshot
            .as_ref()
            .expect("run")
            .handle
            .as_ref()
            .expect("writer handle");
        assert!(!handle.is_finished(), "precondition: the writer is held");
        keyspace::snapshot_stream::WRITER_CHUNK_DELAY_US.store(30_000, SeqCst);
        let written_before = handle.written_bytes();
        handle.test_hold_writer(false);
        let wait_started = Instant::now();
        while handle.written_bytes() <= written_before
            && wait_started.elapsed() < Duration::from_secs(10)
        {
            std::thread::yield_now();
        }
        let handle = server
            .snapshot
            .as_ref()
            .expect("run")
            .handle
            .as_ref()
            .expect("writer handle");
        assert!(
            !handle.is_finished(),
            "precondition: the writer is mid-drain"
        );
        assert!(
            handle.written_bytes() > written_before,
            "precondition: the writer wrote at least one chunk"
        );
        let started = Instant::now();
        server.abort_snapshot_for_shutdown();
        let took = started.elapsed();
        keyspace::snapshot_stream::WRITER_CHUNK_DELAY_US.store(0, SeqCst);
        assert!(
            server.snapshot.is_none(),
            "the shutdown took and joined the run"
        );
        assert_eq!(
            std::fs::read(&path).expect("dump"),
            previous,
            "shutdown does not publish the in-flight dump"
        );
        assert!(
            took < Duration::from_millis(500),
            "shutdown returns promptly ({took:?})"
        );
        assert_eq!(
            tmp_files_left(&dir),
            0,
            "the aborted writer left a temp file"
        );
        assert_eq!(
            alloc_acct::category_bytes(alloc_acct::Category::SnapshotBuffer),
            buf0,
            "SnapshotBuffer leaked"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    /// L1 (W′ window, thread build): a kill delivered after the writer's final
    /// abort check but before the rename must not publish. Guard: the
    /// `shared.is_aborted()` re-check immediately before `platform::durable_replace`.
    #[test]
    fn thread_flushall_after_final_abort_check_is_not_published() {
        let _serial = serial();
        use std::sync::atomic::Ordering::SeqCst;
        let mut server = Server::new();
        let dir = fresh_dir("thread-flushall-rename-window");
        for i in 0..256 {
            server
                .store
                .db(0)
                .expect("db0")
                .set(format!("k{i}").as_bytes(), &[b'v'; 200], None);
        }
        server.rdb_last_bgsave_ok = true;
        server.rdb_last_save_time = 12345;
        server.rdb_changes_since_last_save = 7;
        let path = dir.join("dump.rdb");
        let previous = b"previous-dump".to_vec();
        std::fs::write(&path, &previous).expect("previous dump");
        let park = RenameParkGuard::arm();
        HOLD_NEXT_BGSAVE_CHUNKS.store(true, SeqCst);
        start_attached(&mut server, &dir);
        tick_until_tail(&mut server);
        let end = Instant::now() + Duration::from_secs(60);
        while !server
            .snapshot
            .as_ref()
            .expect("run")
            .thread
            .as_ref()
            .expect("thread handle")
            .is_finished()
        {
            assert!(Instant::now() < end, "the reader never exited");
            std::thread::yield_now();
        }
        server
            .snapshot
            .as_ref()
            .expect("run")
            .handle
            .as_ref()
            .expect("writer handle")
            .test_hold_writer(false);
        while !keyspace::snapshot_stream::test_parked_before_rename() {
            assert!(
                Instant::now() < end,
                "the writer never reached the pre-rename park"
            );
            std::thread::yield_now();
        }
        let reply = server.flush(0, "flushall", &args(&[b"FLUSHALL", b"SYNC"]));
        assert_eq!(reply, b"+OK\r\n".to_vec());
        assert!(
            server.snapshot.as_ref().expect("run").killed,
            "a kill in the rename window is classified as a kill"
        );
        let dirty_after_command = server.rdb_changes_since_last_save;
        park.disarm();
        tick_to_end(&mut server);
        assert_eq!(
            std::fs::read(&path).expect("dump"),
            previous,
            "the kill does not publish the in-flight dump"
        );
        assert_eq!(server.rdb_last_save_time, 12345, "lastsave unchanged");
        assert_eq!(
            server.rdb_changes_since_last_save, dirty_after_command,
            "the kill does not touch the dirty count"
        );
        assert!(server.rdb_last_bgsave_ok, "status unchanged");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// L4: a killed writer must stop its pop loop instead of draining the queue.
    /// The queue is filled while the writer is held, then a large per-chunk delay
    /// makes a full drain take seconds. After the kill the writer exits promptly
    /// and has written at most the one chunk that was in flight. Guard: the
    /// `shared.is_aborted()` bail in the writer's pop loop; without it the writer
    /// pops (and delays on) every queued chunk before it sees `done`.
    #[test]
    fn thread_killed_writer_stops_before_draining_the_queue() {
        let _serial = serial();
        use std::sync::atomic::Ordering::SeqCst;
        let mut server = Server::new();
        let dir = fresh_dir("thread-kill-latency");
        for i in 0..16000 {
            server
                .store
                .db(0)
                .expect("db0")
                .set(format!("k{i}").as_bytes(), &[b'v'; 400], None);
        }
        server.rdb_last_bgsave_ok = true;
        server.rdb_last_save_time = 12345;
        server.rdb_changes_since_last_save = 7;
        HOLD_NEXT_BGSAVE_CHUNKS.store(true, SeqCst);
        start_attached(&mut server, &dir);
        tick_until_tail(&mut server);
        let end = Instant::now() + Duration::from_secs(120);
        while !server
            .snapshot
            .as_ref()
            .expect("run")
            .thread
            .as_ref()
            .expect("thread handle")
            .is_finished()
        {
            assert!(Instant::now() < end, "the reader never exited");
            std::thread::yield_now();
        }
        assert!(
            !server
                .snapshot
                .as_ref()
                .expect("run")
                .handle
                .as_ref()
                .expect("writer handle")
                .is_finished(),
            "precondition: the writer is held"
        );
        // ~6.4 MiB of small keys is ~100 writer chunks; at 30 ms each a full
        // drain is ~3 s, well above the bound below.
        keyspace::snapshot_stream::WRITER_CHUNK_DELAY_US.store(30_000, SeqCst);
        let reply = server.flush(0, "flushall", &args(&[b"FLUSHALL", b"SYNC"]));
        assert_eq!(reply, b"+OK\r\n".to_vec());
        let started = Instant::now();
        server
            .snapshot
            .as_ref()
            .expect("run")
            .handle
            .as_ref()
            .expect("writer handle")
            .test_hold_writer(false);
        while !server
            .snapshot
            .as_ref()
            .expect("run")
            .handle
            .as_ref()
            .expect("writer handle")
            .is_finished()
        {
            assert!(
                started.elapsed() < Duration::from_secs(1),
                "the killed writer keeps draining the queue ({:?})",
                started.elapsed()
            );
            std::thread::yield_now();
        }
        let after = server
            .snapshot
            .as_ref()
            .expect("run")
            .handle
            .as_ref()
            .expect("writer handle")
            .test_chunks_after_abort();
        keyspace::snapshot_stream::WRITER_CHUNK_DELAY_US.store(0, SeqCst);
        assert!(
            after <= 1,
            "a killed writer writes at most one more chunk (wrote {after})"
        );
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "the kill is prompt ({:?})",
            started.elapsed()
        );
        tick_to_end(&mut server);
        std::fs::remove_dir_all(&dir).ok();
    }

    /// The writer-only kill is FLUSHALL-only (thread build). FLUSHDB sync/async
    /// and SWAPDB are not kills once the traversal has ended; the buffered save
    /// commits with the usual status/lastsave/dirty update. Guard: the
    /// `kill_writer_only` argument, `true` only from FLUSHALL.
    #[test]
    fn thread_writer_only_flushdb_and_swapdb_are_not_kills() {
        let _serial = serial();
        for command in ["FLUSHDB-SYNC", "FLUSHDB-ASYNC", "SWAPDB"] {
            let mut server = Server::new();
            let dir = fresh_dir(&format!("thread-writer-only-{command}"));
            for i in 0..64 {
                server.store.db(0).expect("db0").set(
                    format!("k{i}").as_bytes(),
                    &[b'v'; 200],
                    None,
                );
            }
            server.rdb_last_bgsave_ok = true;
            server.rdb_last_save_time = 12345;
            server.rdb_changes_since_last_save = 7;
            let path = dir.join("dump.rdb");
            let previous = b"previous-dump".to_vec();
            std::fs::write(&path, &previous).expect("previous dump");
            HOLD_NEXT_BGSAVE_CHUNKS.store(true, std::sync::atomic::Ordering::Release);
            start_attached(&mut server, &dir);
            tick_until_tail(&mut server);
            assert!(
                !server
                    .snapshot
                    .as_ref()
                    .expect("run")
                    .handle
                    .as_ref()
                    .expect("writer handle")
                    .is_finished(),
                "{command}: precondition: the writer is still live"
            );
            assert!(
                !server.store.db(0).expect("db0").snapshot_present(),
                "{command}: precondition: the traversal is done"
            );
            assert_eq!(
                keyspace::open_count(),
                0,
                "{command}: precondition: no clone is open"
            );
            let reply = match command {
                "FLUSHDB-SYNC" => server.flush(0, "flushdb", &args(&[b"FLUSHDB", b"SYNC"])),
                "FLUSHDB-ASYNC" => server.flush(0, "flushdb", &args(&[b"FLUSHDB", b"ASYNC"])),
                "SWAPDB" => {
                    let mut c = client();
                    run(&mut server, &mut c, &[b"SWAPDB", b"0", b"1"])
                }
                _ => unreachable!(),
            };
            assert_eq!(reply, b"+OK\r\n".to_vec(), "{command}: reply");
            assert!(
                !server.snapshot.as_ref().expect("run").killed,
                "{command}: a writer-only FLUSHDB/SWAPDB is not a kill"
            );
            let dirty_after_command = server.rdb_changes_since_last_save;
            server
                .snapshot
                .as_ref()
                .expect("run")
                .handle
                .as_ref()
                .expect("writer handle")
                .test_hold_writer(false);
            tick_to_end(&mut server);
            assert!(
                server.rdb_last_bgsave_ok,
                "{command}: the buffered save commits"
            );
            assert!(
                server.rdb_last_save_time > 12345,
                "{command}: lastsave advances"
            );
            assert_eq!(
                server.rdb_changes_since_last_save,
                dirty_after_command.saturating_sub(7),
                "{command}: dirty is updated as on main"
            );
            assert!(
                std::fs::read(&path).expect("dump") != previous,
                "{command}: the buffered save publishes its dump"
            );
            assert_eq!(keyspace::open_count(), 0, "{command}: no clone survives");
            std::fs::remove_dir_all(&dir).ok();
        }
    }

    /// L1 in the writer-only phase (thread build): a writer that failed before
    /// the FLUSHALL stays an error. `snapshot_aborted` reads the writer handle's
    /// failure flag, which the dummy sink cannot carry. Guard: the
    /// `snapshot_aborted()` early return; removing it reclassifies the error.
    #[test]
    fn thread_flushall_writer_only_after_writer_failure_is_an_error() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("thread-flushall-writer-only-failed");
        for i in 0..256 {
            server
                .store
                .db(0)
                .expect("db0")
                .set(format!("k{i}").as_bytes(), &[b'v'; 200], None);
        }
        server.rdb_last_bgsave_ok = true;
        server.rdb_last_save_time = 12345;
        server.rdb_changes_since_last_save = 7;
        HOLD_NEXT_BGSAVE_CHUNKS.store(true, std::sync::atomic::Ordering::Release);
        start_attached(&mut server, &dir);
        tick_until_tail(&mut server);
        {
            let handle = server
                .snapshot
                .as_ref()
                .expect("run")
                .handle
                .as_ref()
                .expect("writer handle");
            handle.test_hold_after_failure(true);
            handle.test_fail_writer();
        }
        assert!(
            server.snapshot_aborted(),
            "precondition: the writer failed before the command"
        );
        let reply = server.flush(0, "flushall", &args(&[b"FLUSHALL", b"SYNC"]));
        assert_eq!(reply, b"+OK\r\n".to_vec());
        assert!(
            !server.snapshot.as_ref().expect("run").killed,
            "a failed writer must not be reclassified as a kill"
        );
        server
            .snapshot
            .as_ref()
            .expect("run")
            .handle
            .as_ref()
            .expect("writer handle")
            .test_hold_after_failure(false);
        tick_to_end(&mut server);
        assert!(
            !server.rdb_last_bgsave_ok,
            "a save whose writer already failed reports err"
        );
        assert!(
            server.rdb_last_bgsave_error.is_some(),
            "an error is stored for the failed save"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A sink that refuses the start-of-save clone batch fails the save: the
    /// control is aborted (`request_abort`), so the reader fails; without that
    /// abort the writer only sees the traversal records and commits a dump
    /// missing every attached key. Guard: the `control.request_abort()` in
    /// `start_thread_snapshot_run`'s `record_clones` `Err` arm.
    #[test]
    fn thread_clone_sink_refusal_fails_the_save() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("sink-refusal");
        big_hash(&mut server, 0, b"h");
        server.snapshot_dir = dir.clone();
        set_clone_attach(&mut server, true);
        keyspace::snapshot_stream::set_clone_record_refusal(true);
        server.start_bgsave().expect("BGSAVE start");
        keyspace::snapshot_stream::set_clone_record_refusal(false);
        tick_to_end(&mut server);
        assert!(
            !server.rdb_last_bgsave_ok,
            "a refused clone batch fails the save"
        );
        assert_eq!(
            keyspace::open_count(),
            0,
            "the refused batch leaves no clone"
        );
        let bytes = std::fs::read(dir.join("dump.rdb")).unwrap_or_default();
        assert!(
            !bytes.windows(1).any(|w| w == b"h"),
            "a failed save does not commit the dump"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    /// Shutdown aborts the run's clones before it joins the writer: with the
    /// clone never sealed, a writer wait before the abort would hang.
    ///
    /// Honest scope: this pins the liveness and `open_count() == 0` result of
    /// the documented order (abort_clones -> abort_thread_snapshot -> stop ->
    /// join -> handle.wait -> lazyfree::shutdown), not `abort_clones` alone:
    /// in the thread build `abort_thread_snapshot`'s `view::abort_all()` also
    /// closes the clones, so the first call is redundant defence in depth.
    /// The RED moves the whole abort section after `handle.wait()`; the test
    /// then hangs (a liveness pin, not a `abort_clones`-only pin).
    #[test]
    fn thread_shutdown_aborts_clones_before_bio_shutdown() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("shutdown-order");
        big_hash(&mut server, 0, b"h");
        start_attached(&mut server, &dir);
        assert!(
            keyspace::open_count() > 0,
            "precondition: the run has an open clone"
        );
        server.abort_snapshot_for_shutdown();
        assert_eq!(
            keyspace::open_count(),
            0,
            "shutdown aborted the clones before the writer join"
        );
        assert!(server.snapshot.is_none(), "shutdown took the run");
        assert_run_charges_drained(&server, "thread shutdown");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// The top-of-tick failure check sees a thread abort even when the dummy
    /// sink and `run.cancelled` do not: without it one more pump runs on an
    /// already-aborted run. Pinned by the pump-budget counter.
    ///
    /// Guard: the `thread.is_aborted()` OR-in at the top of `snapshot_tick`.
    /// RED: drop it; a pump runs on the aborted run and the budget is set.
    #[test]
    fn thread_top_check_sees_thread_abort() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("top-check-abort");
        big_hash(&mut server, 0, b"h");
        start_attached(&mut server, &dir);
        let thread_control = std::sync::Arc::clone(control_of(&server));
        // Abort the reader directly: `cancelled` stays false and the dummy sink
        // is not a failure channel, so only the thread flag reports it.
        thread_control.request_abort();
        assert!(!server.snapshot.as_ref().expect("run").cancelled.get());
        server.snapshot_last_pump_budget_us = 0;
        server.snapshot_tick(false);
        assert_eq!(
            server.snapshot_last_pump_budget_us, 0,
            "the tick must not pump an aborted run (top-check thread abort)"
        );
        assert_eq!(
            keyspace::open_count(),
            0,
            "the top check aborted the run's clones before the pump"
        );
        tick_to_end(&mut server);
        std::fs::remove_dir_all(&dir).ok();
    }

    // ---------------------------------------------------------------------
    // G12: multi-DB dump through the Valkey oracle (thread build, attach on)
    // ---------------------------------------------------------------------

    fn valkey_reference_dir() -> Option<PathBuf> {
        std::env::var_os("FERROKV_VALKEY_REF_DIR").map(PathBuf::from)
    }

    /// M3: the gate sets this so a missing reference tree fails instead of
    /// silently skipping the oracle half.
    fn oracle_required() -> bool {
        std::env::var("FERROKV_REQUIRE_ORACLE").is_ok_and(|v| v == "1")
    }

    struct ValkeyChild(Option<std::process::Child>);
    impl Drop for ValkeyChild {
        fn drop(&mut self) {
            if let Some(mut child) = self.0.take() {
                let _ = child.kill();
                let _ = child.wait();
            }
        }
    }

    /// `valkey-check-rdb`, a real Valkey 9.1.2 load, `DEBUG DIGEST` and a few
    /// key probes for the thread-build multi-DB dump. Returns whether the
    /// oracle ran. With `FERROKV_REQUIRE_ORACLE=1` a missing reference tree is
    /// a failure; a set but incomplete tree is always an error.
    ///
    /// FerroKV's `DEBUG DIGEST` is a direct port of valkey-9.1.2 debug.c
    /// (`computeDatasetDigest`): `mixDigest` of the big-endian Db id, then
    /// `mixDigest` of each key, `xorObjectDigest` per type, `xorDigest` into
    /// the final digest. So the oracle compares Valkey's digest of the loaded
    /// dump with FerroKV's pre-image digest.
    fn thread_valkey_oracle(dir: &Path, pre_digest: &str) -> bool {
        let Some(reference) = valkey_reference_dir() else {
            assert!(
                !oracle_required(),
                "FERROKV_REQUIRE_ORACLE=1 but FERROKV_VALKEY_REF_DIR is not set"
            );
            eprintln!("SKIP valkey oracle: FERROKV_VALKEY_REF_DIR is not set");
            return false;
        };
        let check = reference.join("valkey-check-rdb");
        let server = reference.join("valkey-server");
        let cli = reference.join("valkey-cli");
        let missing: Vec<&Path> = [&check, &server, &cli]
            .into_iter()
            .filter(|path| !path.exists())
            .map(PathBuf::as_path)
            .collect();
        if !missing.is_empty() {
            panic!(
                "FERROKV_VALKEY_REF_DIR is set but its binaries are missing at {reference:?}: {missing:?}"
            );
        }
        let status = std::process::Command::new(&check)
            .arg(dir.join("dump.rdb"))
            .status()
            .expect("run valkey-check-rdb");
        assert!(status.success(), "valkey-check-rdb rejected the dump");
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("free port");
        let port = listener.local_addr().expect("addr").port();
        drop(listener);
        let port = port.to_string();
        let child = std::process::Command::new(&server)
            .args([
                "--port",
                &port,
                "--dir",
                dir.to_str().expect("utf8 dir"),
                "--dbfilename",
                "dump.rdb",
                "--save",
                "",
                "--appendonly",
                "no",
                "--protected-mode",
                "no",
                "--daemonize",
                "no",
                "--enable-debug-command",
                "yes",
                "--logfile",
                "",
            ])
            .spawn()
            .expect("spawn valkey-server");
        let mut child = ValkeyChild(Some(child));
        let end = Instant::now() + Duration::from_secs(30);
        loop {
            let ping = std::process::Command::new(&cli)
                .args(["-p", &port, "PING"])
                .output();
            if ping.is_ok_and(|out| out.status.success()) {
                break;
            }
            if Instant::now() > end {
                panic!("valkey-server did not start");
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        let cli_out = |db: &str, command: &[&str]| {
            let mut args = vec![
                "-p".to_string(),
                port.clone(),
                "-n".to_string(),
                db.to_string(),
            ];
            args.extend(command.iter().map(ToString::to_string));
            let out = std::process::Command::new(&cli)
                .args(&args)
                .output()
                .expect("run valkey-cli");
            assert!(
                out.status.success(),
                "valkey-cli {command:?} in db {db} failed: {}",
                String::from_utf8_lossy(&out.stderr)
            );
            String::from_utf8_lossy(&out.stdout)
                .trim_end_matches(['\n', '\r'])
                .to_string()
        };
        // M3: FerroKV's dataset digest is wire-compatible with Valkey's, so
        // compare the whole dataset, not a few key probes alone.
        assert_eq!(
            cli_out("0", &["DEBUG", "DIGEST"]),
            pre_digest,
            "Valkey's DEBUG DIGEST of the loaded dump equals FerroKV's pre-image digest"
        );
        assert_eq!(cli_out("0", &["DBSIZE"]), "3", "valkey db0 keys");
        assert_eq!(cli_out("3", &["DBSIZE"]), "3", "valkey db3 keys");
        assert_eq!(cli_out("7", &["DBSIZE"]), "3", "valkey db7 keys");
        assert_eq!(
            cli_out("3", &["HGET", "h3", "f0000"]),
            "x".repeat(512),
            "valkey reads the cloned hash field value"
        );
        let mut first_member = format!("m{:06}", 0).into_bytes();
        first_member.resize(512, b'x');
        assert_eq!(
            cli_out(
                "3",
                &[
                    "SISMEMBER",
                    "s3",
                    std::str::from_utf8(&first_member).expect("ascii set member"),
                ]
            ),
            "1",
            "valkey reads a cloned set member"
        );
        assert_eq!(
            cli_out("3", &["GET", "small3"]),
            "v3",
            "valkey reads a traversal string"
        );
        let _ = std::process::Command::new(&cli)
            .args(["-p", &port, "SHUTDOWN", "NOSAVE"])
            .status();
        if let Some(mut child) = child.0.take() {
            let _ = child.wait();
        }
        true
    }

    /// G12 multi-DB: large hashes and sets in Dbs 0, 3 and 7 plus small keys, a
    /// thread-build dump with attach on. Asserts the SELECTDB layout, a
    /// `Server::load_rdb` round trip equal to the pre-image, DEBUG DIGEST
    /// equality, and the Valkey oracle when the reference tree is present
    /// (mandatory under `FERROKV_REQUIRE_ORACLE=1`).
    #[test]
    fn thread_multi_db_g12_layout_and_load() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("thread-g12-multidb");
        let future = unix_ms() + 3_600_000;
        {
            let db0 = server.store.db(0).expect("db0");
            large_hash(db0, b"h0", 1200, 512, None);
            large_set(db0, b"s0", 1200, 512);
            db0.set(b"small0", b"v0", None);
        }
        {
            let db3 = server.store.db(3).expect("db3");
            large_hash(db3, b"h3", 1200, 512, None);
            large_set(db3, b"s3", 1200, 512);
            db3.set(b"small3", b"v3", None);
        }
        {
            let db7 = server.store.db(7).expect("db7");
            large_hash(db7, b"h7", 1200, 512, Some(future));
            large_set(db7, b"s7", 1200, 512);
            db7.set(b"small7", b"v7", None);
        }
        let pre = server.dataset_digest().expect("pre-image digest");
        let pre_hex: String = pre.iter().map(|b| format!("{b:02x}")).collect();
        start_attached(&mut server, &dir);
        tick_to_end(&mut server);
        assert!(
            server.rdb_last_bgsave_ok,
            "the multi-DB thread save commits"
        );
        assert_run_charges_drained(&server, "thread multi-DB G12");
        let bytes = std::fs::read(dir.join("dump.rdb")).expect("dump");
        let (dbs, records) = keyspace::record_layout(&bytes).expect("parse the dump");
        assert_eq!(records.len(), 9, "6 clones + 3 small traversal keys");
        assert!(
            dbs.contains(&0) && dbs.contains(&3) && dbs.contains(&7),
            "the dump has SELECTDB for every Db"
        );
        let clone_keys: HashSet<(u32, Vec<u8>)> = [
            (0u32, b"h0".to_vec()),
            (0, b"s0".to_vec()),
            (3, b"h3".to_vec()),
            (3, b"s3".to_vec()),
            (7, b"h7".to_vec()),
            (7, b"s7".to_vec()),
        ]
        .into_iter()
        .collect();
        let found: HashSet<(u32, Vec<u8>)> = records
            .iter()
            .map(|(db, key, _, _)| (*db, key.clone()))
            .filter(|entry| clone_keys.contains(entry))
            .collect();
        assert_eq!(found, clone_keys, "every attached table is recorded once");
        let mut loaded = Server::new();
        loaded.now_ms = server.now_ms;
        loaded
            .load_rdb(
                &bytes[..],
                LoadOptions {
                    flush: true,
                    allow_dup: false,
                    kill_cause: "G12 LOAD",
                },
            )
            .expect("load the thread dump with Server::load_rdb");
        assert_eq!(
            loaded.dataset_digest().expect("loaded digest"),
            pre,
            "the thread dump loads back to the pre-image"
        );
        let oracle_ran = thread_valkey_oracle(&dir, &pre_hex);
        assert!(
            oracle_ran || !(oracle_required() || valkey_reference_dir().is_some()),
            "the G12 Valkey oracle must run when a reference tree is configured or required"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    /// ADR-0010 (c) 4e-2i fix1 F2: thread-build twin of the G9 throttle test.
    /// The reader feeds the same `snapshot-writer` thread, so a low rate must
    /// slow the save while the executor's pump stays a small fraction of it.
    #[cfg(feature = "gate-g9-throttle")]
    #[test]
    fn g9_writer_throttle_slows_the_writer_thread_not_the_pump() {
        struct RateReset;
        impl Drop for RateReset {
            fn drop(&mut self) {
                keyspace::snapshot_stream::WRITER_TEST_BYTES_PER_SEC
                    .store(0, std::sync::atomic::Ordering::Relaxed);
            }
        }
        let _serial = serial();
        let _g9 = G9_TEST_SERIAL.lock().unwrap_or_else(|e| e.into_inner());
        let _reset = RateReset;
        let mut server = Server::new();
        let dir = fresh_dir("g9-throttle-thread");
        server.snapshot_dir = dir.clone();
        server
            .config
            .insert(b"rdbcompression".to_vec(), b"no".to_vec());
        big_hash(&mut server, 0, b"h");
        let reply = server.config_set(&[
            b"CONFIG".to_vec(),
            b"SET".to_vec(),
            b"snapshot-test-writer-bytes-per-sec".to_vec(),
            b"1048576".to_vec(),
        ]);
        assert_eq!(reply, b"+OK\r\n", "the feature accepts the CONFIG name");
        let t0 = Instant::now();
        start_attached(&mut server, &dir);
        tick_to_end(&mut server);
        let elapsed = t0.elapsed();
        assert!(server.rdb_last_bgsave_ok, "the throttled save commits");
        assert!(
            elapsed >= Duration::from_millis(300),
            "~600 KiB at 1 MiB/s must take at least 0.3 s, took {elapsed:?}"
        );
        let pump_ns = keyspace::snapshot_metrics().pump_total_ns;
        assert!(
            pump_ns < elapsed.as_nanos() as u64 / 2,
            "the pump did not sleep: {pump_ns} ns in {elapsed:?}"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    /// ADR-0010 (c) 4e-2i fix1 F1 (thread build): a mid-save `CONFIG SET ... 0`
    /// takes effect on the next paced write, so the drain finishes far sooner
    /// than the latched 64 KiB/s would allow.
    #[cfg(feature = "gate-g9-throttle")]
    #[test]
    fn g9_mid_save_unthrottle_takes_effect_immediately() {
        struct RateReset;
        impl Drop for RateReset {
            fn drop(&mut self) {
                keyspace::snapshot_stream::WRITER_TEST_BYTES_PER_SEC
                    .store(0, std::sync::atomic::Ordering::Relaxed);
            }
        }
        let _serial = serial();
        let _g9 = G9_TEST_SERIAL.lock().unwrap_or_else(|e| e.into_inner());
        let _reset = RateReset;
        let mut server = Server::new();
        let dir = fresh_dir("g9-unthrottle-thread");
        server.snapshot_dir = dir.clone();
        server
            .config
            .insert(b"rdbcompression".to_vec(), b"no".to_vec());
        big_hash(&mut server, 0, b"h");
        let reply = server.config_set(&[
            b"CONFIG".to_vec(),
            b"SET".to_vec(),
            b"snapshot-test-writer-bytes-per-sec".to_vec(),
            b"65536".to_vec(),
        ]);
        assert_eq!(reply, b"+OK\r\n", "the feature accepts the CONFIG name");
        let unthrottle = std::thread::spawn(|| {
            std::thread::sleep(Duration::from_millis(100));
            let mut other = Server::new();
            // Keep the helper's config_set from re-syncing unrelated globals:
            // an empty `rdbcompression` would reset the encoder to ON mid-save
            // and shrink the dump, confounding the timing measurement.
            other
                .config
                .insert(b"rdbcompression".to_vec(), b"no".to_vec());
            let reply = other.config_set(&[
                b"CONFIG".to_vec(),
                b"SET".to_vec(),
                b"snapshot-test-writer-bytes-per-sec".to_vec(),
                b"0".to_vec(),
            ]);
            assert_eq!(reply, b"+OK\r\n", "the mid-save CONFIG SET is accepted");
        });
        let t0 = Instant::now();
        start_attached(&mut server, &dir);
        tick_to_end(&mut server);
        let elapsed = t0.elapsed();
        unthrottle.join().expect("unthrottle thread");
        assert!(server.rdb_last_bgsave_ok, "the save commits");
        assert!(
            elapsed < Duration::from_secs(3),
            "the unthrottled tail must finish well under the ~9.5 s throttled time, took {elapsed:?}"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    /// 4c fix round 1 item 14 (B9, thread build): active expiry of an
    /// attached, not-yet-captured 1 MiB field records a depth-0 L1 capture and
    /// the dumped clone record equals the whole snapshot-start pre-image.
    #[test]
    fn thread_active_expiry_of_attached_uncaptured_huge_field() {
        let _serial = serial();
        let mut server = Server::new();
        let dir = fresh_dir("thread-active-expiry-capture");
        server.now_ms = 1_000_000;
        let exp = server.now_ms + 50;
        let value = vec![b'v'; 1024 * 1024];
        let mut c = client();
        run(&mut server, &mut c, &[b"HSET", b"h", b"small", b"s"]);
        run(
            &mut server,
            &mut c,
            &[
                b"HSETEX",
                b"h",
                b"PX",
                b"50",
                b"FIELDS",
                b"1",
                b"big",
                value.as_slice(),
            ],
        );
        assert_eq!(
            server.store.db(0).expect("db0").encoding(b"h"),
            Some(keyspace::Encoding::Hashtable),
            "the 1 MiB field must be hashtable-encoded"
        );
        server.snapshot_test_hold_clone_pump = true;
        start_attached(&mut server, &dir);
        server.now_ms += 100;
        server.expire_cycle(true);
        let metrics = keyspace::snapshot_metrics();
        assert!(
            metrics.l1_capture_max_bytes >= 1024 * 1024,
            "the active-expiry capture records ≥ 1 MiB (got {})",
            metrics.l1_capture_max_bytes
        );
        assert!(
            metrics.l1_capture_max_entries >= 1,
            "the active-expiry capture is a depth-0 capture of at least one entry"
        );
        server.snapshot_test_hold_clone_pump = false;
        tick_to_end(&mut server);
        assert!(server.rdb_last_bgsave_ok, "the thread save commits");
        let bytes = std::fs::read(dir.join("dump.rdb")).expect("dump");
        let mut fields = keyspace::hash_fields(&bytes, b"h").expect("decode the clone hash record");
        fields.sort();
        let mut want = vec![
            (b"big".to_vec(), value.clone(), Some(exp)),
            (b"small".to_vec(), b"s".to_vec(), None),
        ];
        want.sort();
        assert_eq!(
            fields, want,
            "the thread clone record equals the snapshot-start pre-image"
        );
        std::fs::remove_dir_all(&dir).ok();
    }
}
/// ADR-0010 (c) 3-iv: server-level C5 (G14) shapes. The reader is parked
/// behind the head clone (H) while the executor waits at a pulled site; only
/// the executor's pump can seal H and break the triangle. A small test-only
/// hard cap makes the reader take the over-cap gate with a 300 KiB record, the
/// same shape as the keyspace C5 fixture at the 512 MiB production cap.
#[cfg(all(test, feature = "snapshot-thread"))]
mod thread_c5_server_tests {
    use super::*;
    use crate::notify::tests::{client, run};
    use std::path::PathBuf;
    use std::time::{Duration, Instant};

    fn serial() -> std::sync::MutexGuard<'static, ()> {
        SERVER_TEST_SERIAL.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn fresh_dir(name: &str) -> PathBuf {
        static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        let dir = std::env::temp_dir().join(format!(
            "ferrokv-thread-c5-{name}-{}-{n}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).expect("fresh temp dir");
        dir
    }

    fn large_hash(db: &mut keyspace::Db, key: &[u8], fields: usize, value_len: usize) {
        let mut hash = db.hash_create(key);
        for i in 0..fields {
            hash.set(
                format!("f{i:04}").as_bytes(),
                &vec![b'x'; value_len],
                -1,
                false,
            );
        }
        drop(hash);
        assert_eq!(
            db.encoding(key),
            Some(keyspace::Encoding::Hashtable),
            "the test hash must be hashtable-encoded"
        );
    }

    /// M4: the same `wait_below_limit`/gate paths park, but the record that
    /// crosses the retire limit is KiB instead of 9 MiB, so the binding 5 s
    /// deadline is deterministic on CI.
    const C5_RETIRE_LIMIT: usize = 64 * 1024;

    struct Fixture {
        server: Server,
        dir: PathBuf,
    }

    /// H (fields x value bytes, attached) and the 300 KiB `s_over` that parks
    /// the reader on the over-cap gate behind H's unpumped clone. `hard_cap`
    /// makes `s_over` over-cap.
    fn fixture(name: &str, fields: usize, value_len: usize, hard_cap: usize) -> Fixture {
        let mut server = Server::new();
        let dir = fresh_dir(name);
        server.snapshot_dir = dir.clone();
        server.snapshot_test_hard_cap = Some(hard_cap);
        server.snapshot_test_retire_limit = Some(C5_RETIRE_LIMIT);
        // The cell measures the trigger and the clone/writer rate, matching the
        // keyspace C5 100 MB cell (which writes without the RDB encoder's LZF).
        // Compression is orthogonal and would dominate a 100 MiB timing.
        server
            .config
            .insert(b"rdbcompression".to_vec(), b"no".to_vec());
        large_hash(server.store.db(0).expect("db0"), b"h", fields, value_len);
        server
            .store
            .db(0)
            .expect("db0")
            .set(b"s_over", &vec![b'o'; 300 * 1024], None);
        Fixture { server, dir }
    }

    impl Fixture {
        fn start(&mut self) {
            self.server.clone_attach = true;
            self.server
                .config
                .insert(b"snapshot-clone-attach".to_vec(), b"yes".to_vec());
            self.server.start_bgsave().expect("BGSAVE start");
            // The binding anti-vacuity bound: a native 5 s deadline. The
            // fixture keeps the same wait sites but lowers the hard cap and the
            // retire limit to KiB, so this is deterministic on CI.
            keyspace::snapshot_stream::set_test_wait_deadline(Some(
                Instant::now() + Duration::from_secs(5),
            ));
        }

        fn handle(&self) -> &StreamHandle {
            self.server
                .snapshot
                .as_ref()
                .expect("run")
                .handle
                .as_ref()
                .expect("writer handle")
        }

        fn control(&self) -> &std::sync::Arc<ThreadControl> {
            self.server
                .snapshot
                .as_ref()
                .expect("run")
                .thread
                .as_ref()
                .expect("thread")
                .control()
        }

        /// Rule 1: nothing pumped H, the writer is parked on it, and the reader
        /// has parked on the over-cap gate at least three times.
        fn wait_parked(&mut self) {
            let run_id = self.control().run().expect("bound run").id();
            assert_eq!(
                keyspace::run_open(run_id),
                1,
                "precondition: only H is attached"
            );
            assert!(
                !keyspace::debug_key_clone_started(self.server.store.db(0).expect("db0"), b"h"),
                "precondition: nothing has pumped H"
            );
            let parks0 = self.handle().test_gate_parks();
            let end = Instant::now() + Duration::from_secs(30);
            loop {
                let parks = self.handle().test_gate_parks().saturating_sub(parks0);
                if parks >= 3
                    && self.handle().test_clone_writes() == 1
                    && self.handle().test_clone_parks() > 0
                {
                    break;
                }
                assert!(
                    Instant::now() < end,
                    "the reader never parked behind H (delta={parks}, writes={}, clone_parks={})",
                    self.handle().test_clone_writes(),
                    self.handle().test_clone_parks()
                );
                std::thread::yield_now();
            }
            assert!(
                !keyspace::debug_key_clone_started(self.server.store.db(0).expect("db0"), b"h"),
                "no pump may run between setup and the op"
            );
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            keyspace::snapshot_stream::set_test_wait_deadline(None);
        }
    }

    /// Rule 2: the exact site parked, no deadline, the save completes and the
    /// dump decodes; H's decoded fields equal the pre-image.
    fn finish(f: &mut Fixture, site: &'static str, delta: usize) {
        assert_eq!(
            f.control().deadline_hit(),
            None,
            "the executor wait hit its test deadline; the {site} pump is the guard"
        );
        assert!(
            delta > 0,
            "the {site} site must be entered (site counter delta)"
        );
        let h_pre = f.server.digest_value(0, b"h").expect("H digest");
        let end = Instant::now() + Duration::from_secs(120);
        while f.server.snapshot.is_some() {
            assert!(Instant::now() < end, "the C5 save did not finish");
            // Mirror the keyspace C5 cell's `drive_to_completion`: pump the
            // store directly (the I14-safe entry) between server ticks, so the
            // < 1 s cell measures the trigger and the clone copy, not the
            // 5 % busy-tick duty floor (G15 measures that in step 4).
            f.server
                .store
                .snapshot_pump(Instant::now() + Duration::from_millis(5));
            f.server.snapshot_tick(false);
            std::thread::yield_now();
        }
        assert!(f.server.rdb_last_bgsave_ok, "the C5 save completes");
        assert_eq!(keyspace::open_count(), 0, "every clone is closed");
        let bytes = std::fs::read(f.dir.join("dump.rdb")).expect("dump");
        let mut loaded = Server::new();
        loaded.now_ms = f.server.now_ms;
        loaded
            .load_rdb(
                &bytes[..],
                crate::rdb_load::LoadOptions {
                    flush: true,
                    allow_dup: false,
                    kill_cause: "C5 LOAD",
                },
            )
            .expect("load the C5 dump");
        assert_eq!(
            loaded.digest_value(0, b"h").expect("H digest after load"),
            h_pre,
            "H's decoded fields equal the pre-image"
        );
    }

    /// Claim shape: the reader claims an unattached hash (> `clone_max`,
    /// below the 64 KiB attach threshold) and parks holding it; `HSET` then
    /// enters `wait_claim`. The map names a ZADD on a skiplist zset, but zsets
    /// are not routed in FerroKV (`zadd` is a known-unrouted command), so the
    /// same `make_value_writable -> record_for_write -> wait_claim` path is
    /// driven with a hash and a lowered `snapshot-clone-max-bytes`.
    fn run_claim(big: bool) -> Duration {
        let _serial = serial();
        let (fields, value_len) = if big { (3000, 34_952) } else { (600, 1400) };
        let mut f = fixture("claim", fields, value_len, 256 * 1024);
        let mut ehash = f.server.store.db(1).expect("db1").hash_create(b"e");
        // 20 KiB: above the lowered clone_max (8 KiB) so `make_value_writable`
        // records the pre-image, but comfortably below the 64 KiB attach
        // threshold even after an allocator size-class rounding.
        ehash.set(b"f0", &vec![b'e'; 20 * 1024], -1, false);
        drop(ehash);
        f.server.config.insert(
            b"snapshot-clone-max-bytes".to_vec(),
            (8 * 1024).to_string().into_bytes(),
        );
        f.start();
        f.wait_parked();
        assert!(
            keyspace::debug_key_is_claimed(f.server.store.db(1).expect("db1"), b"e"),
            "the reader holds e's claim while parked"
        );
        let started = Instant::now();
        let waits0 = f.control().claim_waits();
        let mut c = client();
        c.db = 1;
        assert_eq!(
            run(&mut f.server, &mut c, &[b"HSET", b"e", b"f1", b"v"]),
            b":1\r\n".to_vec(),
            "the claim-shape HSET returns"
        );
        let claim_delta = f.control().claim_waits().saturating_sub(waits0);
        // The G14 cell times the C5 wait (the deadlock break); the save
        // completion below is asserted, not timed (post-trigger writer I/O is
        // not the site pump).
        let elapsed = started.elapsed();
        finish(&mut f, "wait_claim", claim_delta);
        let _ = f.server.store.db(1).expect("db1").delete(b"e");
        std::fs::remove_dir_all(&f.dir).ok();
        elapsed
    }

    #[test]
    fn thread_server_c5_claim_shape() {
        run_claim(false);
    }

    #[ignore = "100 MiB G14/C5 server timing cell; run explicitly in release with no other heavy job"]
    #[test]
    fn thread_server_c5_claim_shape_100mb() {
        if cfg!(debug_assertions) {
            eprintln!("server C5 claim 100 MB: skipped (release-only timing gate)");
            return;
        }
        let elapsed = run_claim(true);
        eprintln!("server C5 claim 100 MB: {elapsed:?}");
        assert!(
            elapsed < Duration::from_secs(1),
            "server C5 claim 100 MB must finish in < 1 s, took {elapsed:?}"
        );
    }

    /// Limit shape: one 128 KiB record crosses the fixture's 64 KiB retire
    /// limit on its own, so its DEL enters `wait_below_limit` while the reader
    /// is parked behind H (M4: same path, KiB record).
    fn run_limit(big: bool) -> Duration {
        let _serial = serial();
        let (fields, value_len) = if big { (3000, 34_952) } else { (600, 1400) };
        let mut f = fixture("limit", fields, value_len, 256 * 1024);
        f.server
            .store
            .db(1)
            .expect("db1")
            .set(b"s_park", &vec![b'o'; 300 * 1024], None);
        f.start();
        f.wait_parked();
        let started = Instant::now();
        let parks0 = f.control().limit_wait_parks();
        f.server
            .store
            .db(0)
            .expect("db0")
            .set(b"t", &vec![b't'; 2 * C5_RETIRE_LIMIT], None);
        assert!(
            f.server.store.db(0).expect("db0").delete(b"t"),
            "the limit-shape DEL returns"
        );
        let limit_delta = f.control().limit_wait_parks().saturating_sub(parks0);
        let elapsed = started.elapsed();
        finish(&mut f, "wait_below_limit", limit_delta);
        std::fs::remove_dir_all(&f.dir).ok();
        elapsed
    }

    #[test]
    fn thread_server_c5_limit_shape() {
        run_limit(false);
    }

    #[ignore = "100 MiB G14/C5 server timing cell; run explicitly in release with no other heavy job"]
    #[test]
    fn thread_server_c5_limit_shape_100mb() {
        if cfg!(debug_assertions) {
            eprintln!("server C5 limit 100 MB: skipped (release-only timing gate)");
            return;
        }
        let elapsed = run_limit(true);
        eprintln!("server C5 limit 100 MB: {elapsed:?}");
        assert!(
            elapsed < Duration::from_secs(1),
            "server C5 limit 100 MB must finish in < 1 s, took {elapsed:?}"
        );
    }

    /// Executor over-cap shape: the reader holds the over-cap slot; `EXPIRE x`
    /// on a 320 KiB unvisited string (over the fixture's 256 KiB hard cap) in a
    /// later Db takes the executor gate loop (M4: KiB record).
    fn run_exec(big: bool) -> Duration {
        let _serial = serial();
        let (fields, value_len) = if big { (3000, 34_952) } else { (600, 1400) };
        let mut f = fixture("exec", fields, value_len, 256 * 1024);
        f.server
            .store
            .db(1)
            .expect("db1")
            .set(b"s_park", &vec![b'o'; 300 * 1024], None);
        f.server
            .store
            .db(2)
            .expect("db2")
            .set(b"x", &vec![b'x'; 320 * 1024], None);
        f.start();
        f.wait_parked();
        let started = Instant::now();
        let parks0 = f.control().exec_gate_parks();
        assert!(
            f.server
                .store
                .db(2)
                .expect("db2")
                .set_expire(b"x", Some(4_000_000_000_000)),
            "the executor over-cap EXPIRE returns"
        );
        let exec_delta = f.control().exec_gate_parks().saturating_sub(parks0);
        let elapsed = started.elapsed();
        finish(&mut f, "exec_gate", exec_delta);
        std::fs::remove_dir_all(&f.dir).ok();
        elapsed
    }

    #[test]
    fn thread_server_c5_executor_over_cap_shape() {
        run_exec(false);
    }

    #[ignore = "100 MiB G14/C5 server timing cell; run explicitly in release with no other heavy job"]
    #[test]
    fn thread_server_c5_executor_over_cap_shape_100mb() {
        if cfg!(debug_assertions) {
            eprintln!("server C5 exec 100 MB: skipped (release-only timing gate)");
            return;
        }
        let elapsed = run_exec(true);
        eprintln!("server C5 exec 100 MB: {elapsed:?}");
        assert!(
            elapsed < Duration::from_secs(1),
            "server C5 exec 100 MB must finish in < 1 s, took {elapsed:?}"
        );
    }
}
