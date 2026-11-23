//! Background freeing (the `BIO_LAZY_FREE` equivalent).
//!
//! Valkey frees large values on a bio thread: the event loop unlinks the object and hands
//! ownership to the thread, which drops it there. This module is that thread and its queue,
//! started once per process at server start, on Linux and Windows (`std::thread`).
//!
//! The executor detaches the value: it moves ownership of the whole value object out of the
//! keyspace (an [`EntryPtr`](crate::entry::EntryPtr) or, for `FLUSHALL ASYNC`, the two index
//! tables) and sends it to the thread, which destroys it there. Aborted snapshots hand over
//! their queued views and large buffers the same way (see `submit_view`): a `Chunk::View`
//! drop closes its registry slot and frees its orphans, which must never run on the event
//! loop. The drop on the bio thread touches only the allocator, the view-registry mutex
//! (which serialises slot open/push/finish across threads) and atomic counters: entry
//! shells and SDS blocks go through the global allocator (whose accounting is thread-safe
//! by construction), quicklist leaves shared with an open snapshot view become orphans
//! through the view registry (whose push path takes the registry mutex and is documented
//! as callable from any thread, including a background-free thread), and the
//! orphan/pending/freed counters are relaxed atomics.
//!
//! Soundness of freeing a list with a live view on this thread: after the executor unlinks
//! the entry it never touches the value again, so the bio thread has exclusive ownership of
//! the list object. The snapshot reader never reads the live list, only its spine copy and
//! the slot's orphans; the registry lookup/push is mutex-protected. `Quicklist::drop` marks
//! the list first (the backstop) and orphans shared leaves instead of freeing them: the
//! ADR-0008 orphan protocol, which keeps shared leaves alive in the slot until the reader
//! is done with them.
//!
//! Soundness of dropping a `ListView`/`ViewSlot` on this thread: the view (spine copy plus
//! slot tag) is exclusively owned by the aborted snapshot's queue — the writer never took
//! it, the executor never reads it after `discard_queued` — so the bio thread is its sole
//! owner. `ViewSlot::drop` takes the process-wide view-registry mutex, closes the slot
//! (epoch 0, orphans taken under the lock), releases the lock, then frees the orphans:
//! no other thread can push to the closed slot (a racing push gets its orphan back and
//! frees it itself), and the shared `open_views` counter is decremented only after the
//! slot's fields drop (`ListView` declares `_open` last), so a waiter for 0 never proceeds
//! while the slot is still live.
//!
//! Shutdown: the server joins the worker on its exit path (see `shutdown`), so no
//! thread outlives the process; every job owns its entries/tables exclusively (nothing
//! else references them) and the counters are atomics, so an orderly drain leaves
//! nothing reachable. Tests join the worker through the same `shutdown` (usually via
//! a `BioGuard` held for the test) so Miri sees no leaked thread.
//!
//! ADR-0007 rule 5 keeps collection code single-threaded on the executor; the one
//! allowed cross-thread hand-off is the drop: once the executor unlinks a value it
//! never touches it again, so this thread destroys a solely-owned object (never a
//! shared one), touching only the allocator, the view-registry mutex and atomics.

use crate::entry::EntryPtr;
use crate::table::HashTable;
use encodings::hashtable::Hashtable;
use encodings::hashtable::view;
use std::collections::VecDeque;
use std::ffi::c_void;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Condvar, Mutex, OnceLock};

/// Port of valkey-9.1.2 lazyfree.c `LAZYFREE_THRESHOLD`: values whose free effort is at most
/// this stay synchronous; above it they may go to the bio thread.
pub const LAZYFREE_THRESHOLD: usize = 64;

static PENDING: AtomicUsize = AtomicUsize::new(0);
static FREED: AtomicUsize = AtomicUsize::new(0);

/// L-e: set by `shutdown` once it has returned, cleared by `ensure_started`.
/// A view bio submit that lands after shutdown frees its payload inline on the
/// calling thread instead of respawning a worker (the payload is exclusively
/// owned, so this is sound and needs no thread).
static SHUT_DOWN: AtomicBool = AtomicBool::new(false);

/// Whether the bio thread has been shut down and not restarted (L-e).
pub fn is_shut_down() -> bool {
    SHUT_DOWN.load(Ordering::Acquire)
}

/// Test hook (step 1d R2): view bio jobs (`Job::Entries` + `Job::ValueTable`)
/// run by the worker. Lets a test prove that the installed hook path reached
/// the real worker arms instead of freeing inline on the executor.
#[cfg(any(test, feature = "test-hooks"))]
static VIEW_JOBS: AtomicUsize = AtomicUsize::new(0);

#[cfg(any(test, feature = "test-hooks"))]
pub fn view_jobs_done() -> usize {
    VIEW_JOBS.load(Ordering::Relaxed)
}

/// Test hook (2a-i M-e): vset payloads dropped on the bio thread.
#[cfg(any(test, feature = "test-hooks"))]
static VSET_JOBS: AtomicUsize = AtomicUsize::new(0);

#[cfg(any(test, feature = "test-hooks"))]
pub fn vset_jobs_done() -> usize {
    VSET_JOBS.load(Ordering::Relaxed)
}

/// Test hook (2a-i fix2): vset payloads freed inline after `shutdown` instead
/// of being queued for the (respawned) bio worker.
#[cfg(any(test, feature = "test-hooks"))]
static VSET_INLINE_DROPS: AtomicUsize = AtomicUsize::new(0);

#[cfg(any(test, feature = "test-hooks"))]
pub fn vset_inline_drops() -> usize {
    VSET_INLINE_DROPS.load(Ordering::Relaxed)
}

/// Test hook (2a-ii): discarded clone-item batches dropped on the bio thread.
#[cfg(any(test, feature = "test-hooks"))]
static CLONE_ITEM_JOBS: AtomicUsize = AtomicUsize::new(0);

#[cfg(any(test, feature = "test-hooks"))]
pub fn clone_item_jobs_done() -> usize {
    CLONE_ITEM_JOBS.load(Ordering::Relaxed)
}

/// Test hook (2a-ii M6): discarded clone-item batches dropped inline on the
/// caller because the bio worker is shut down (or the caller is bio itself).
#[cfg(any(test, feature = "test-hooks"))]
static CLONE_ITEM_INLINE: AtomicUsize = AtomicUsize::new(0);

#[cfg(any(test, feature = "test-hooks"))]
pub fn clone_item_inline_drops() -> usize {
    CLONE_ITEM_INLINE.load(Ordering::Relaxed)
}

/// Test hook (2b M10): clone-item batches that entered `submit_clone_items`
/// (the encodings hook fired) and were enqueued for the bio worker. A zero
/// delta with a zero job/inline delta means the encodings hook was not
/// installed, so the items were dropped by the encodings fallback.
#[cfg(any(test, feature = "test-hooks"))]
static CLONE_ITEM_SUBMITS: AtomicUsize = AtomicUsize::new(0);

#[cfg(any(test, feature = "test-hooks"))]
pub fn clone_item_submits() -> usize {
    CLONE_ITEM_SUBMITS.load(Ordering::Relaxed)
}

/// Test hook: entries destroyed on the calling thread (every `EntryPtr::destroy` outside
/// the bio thread). Lets a test prove that an async delete freed nothing on the executor
/// (`sync_freed` delta 0) without racing the bio thread on the `pending` count.
#[cfg(any(test, feature = "test-hooks"))]
static SYNC_FREED: AtomicUsize = AtomicUsize::new(0);

// Production: whether the calling thread is the bio worker. Set once at the
// top of `worker()` (A7), never in `ensure_started` (which runs on the
// caller). `free_hash_table` uses it to drop a vset payload inline on bio
// instead of re-submitting it (ADR §5.2).
thread_local! {
    static IS_BIO: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Whether the calling thread is the bio worker (production, always compiled).
pub(crate) fn is_bio_thread() -> bool {
    IS_BIO.with(|b| b.get())
}

/// Whether the calling thread is the bio thread. The worker sets it around each job's
/// destroys; `EntryPtr::destroy` reads it for the test hook above.
#[cfg(any(test, feature = "test-hooks"))]
pub(crate) fn on_bio_thread() -> bool {
    ON_BIO.with(|b| b.get())
}

#[cfg(any(test, feature = "test-hooks"))]
thread_local! {
    static ON_BIO: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static ON_WRITER: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Whether the calling thread is the snapshot writer thread (which legitimately drops
/// views it has streamed). The writer sets it for its lifetime; the view-drop hook reads
/// it so writer drops are not counted as executor drops.
#[cfg(any(test, feature = "test-hooks"))]
pub(crate) fn on_writer_thread() -> bool {
    ON_WRITER.with(|b| b.get())
}

/// Marks the calling thread as the snapshot writer (see `ON_WRITER`).
#[cfg(any(test, feature = "test-hooks"))]
pub(crate) fn mark_writer_thread() {
    ON_WRITER.with(|b| b.set(true));
}

/// Test hook: entries destroyed on the calling thread (see `SYNC_FREED`).
#[cfg(any(test, feature = "test-hooks"))]
pub fn sync_freed() -> usize {
    SYNC_FREED.load(Ordering::Relaxed)
}

#[cfg(any(test, feature = "test-hooks"))]
pub(crate) fn note_sync_free() {
    SYNC_FREED.fetch_add(1, Ordering::Relaxed);
}

/// Test hook: snapshot views (`ListView`) dropped on the calling thread instead of the
/// bio thread. Lets a test prove that an aborted snapshot freed no view orphan on the
/// executor (`sync_views` delta 0): the view drop closes the registry slot and frees its
/// orphans on whichever thread runs it.
#[cfg(any(test, feature = "test-hooks"))]
static SYNC_VIEWS: AtomicUsize = AtomicUsize::new(0);

/// Test hook: views dropped on the calling thread (see `SYNC_VIEWS`).
#[cfg(any(test, feature = "test-hooks"))]
pub fn sync_views() -> usize {
    SYNC_VIEWS.load(Ordering::Relaxed)
}

#[cfg(any(test, feature = "test-hooks"))]
pub(crate) fn note_sync_view() {
    SYNC_VIEWS.fetch_add(1, Ordering::Relaxed);
}

/// Test hooks for the deterministic shutdown/submit race test below. The gates let
/// the test park `shutdown` between the worker join and the flag reset, and park
/// `submit` before its push, so the exact stranding interleaving runs
/// without sleeps. All parking is bounded (see `park_while`): a test that never
/// releases a gate slows the test instead of hanging the suite.
#[cfg(any(test, feature = "test-hooks"))]
mod race_hooks {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    /// When set, `shutdown` parks between the worker join and the flag reset.
    pub(super) static SHUTDOWN_PAUSE: AtomicBool = AtomicBool::new(false);
    /// Set while `shutdown` is parked, so the test can order a submit into the window.
    pub(super) static SHUTDOWN_PAUSED: AtomicBool = AtomicBool::new(false);
    /// When set, `submit`/`submit_tables`/`enqueue` park at the top of the submit
    /// path, before the push. Lets the test order a submitter into the window where
    /// `shutdown` has exited the worker but not yet reset the flag.
    pub(super) static SUBMIT_PAUSE: AtomicBool = AtomicBool::new(false);
    /// Set while a submitter is parked, so the test can order the shutdown around it.
    pub(super) static SUBMIT_PAUSED: AtomicBool = AtomicBool::new(false);
    /// When set, the worker parks after popping a job, before it frees it. A
    /// test uses this to observe a queued-but-not-yet-freed job (`pending()`
    /// stays incremented) and fail on that observation without racing the
    /// worker's free (which can abort the process for a wrongly handed-over
    /// marked table).
    pub(super) static WORKER_PAUSE: AtomicBool = AtomicBool::new(false);
    /// Worker exits observed while the shutdown flag was set.
    pub(super) static WORKER_EXITS: AtomicUsize = AtomicUsize::new(0);

    /// Parks while `gate` stays set, with a fail-safe deadline so a test that never
    /// releases the gate ends in assertion failures instead of a hung suite.
    pub(super) fn park_while(gate: &AtomicBool) {
        let deadline = Instant::now()
            + Duration::from_secs(if cfg!(miri) {
                crate::MIRI_WAIT_SECS
            } else {
                60
            });
        while gate.load(Ordering::Acquire) {
            if Instant::now() >= deadline {
                break;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// Clears every gate. Tests call it first so a gate left armed by an aborted run
    /// cannot park this one.
    pub(super) fn reset_gates() {
        SHUTDOWN_PAUSE.store(false, Ordering::Release);
        SHUTDOWN_PAUSED.store(false, Ordering::Release);
        SUBMIT_PAUSE.store(false, Ordering::Release);
        SUBMIT_PAUSED.store(false, Ordering::Release);
        WORKER_PAUSE.store(false, Ordering::Release);
    }
}

#[cfg(any(test, feature = "test-hooks"))]
use race_hooks::{
    SHUTDOWN_PAUSE, SHUTDOWN_PAUSED, SUBMIT_PAUSE, SUBMIT_PAUSED, WORKER_EXITS, WORKER_PAUSE,
    park_while,
};

/// Test hook: arm (`true`) or release (`false`) the `shutdown` park between the worker
/// join and the flag reset. See `race_hooks`.
#[cfg(any(test, feature = "test-hooks"))]
#[doc(hidden)]
pub fn test_pause_shutdown(pause: bool) {
    SHUTDOWN_PAUSE.store(pause, std::sync::atomic::Ordering::Release);
}

/// Test hook: whether `shutdown` is currently parked between join and flag reset.
#[cfg(any(test, feature = "test-hooks"))]
#[doc(hidden)]
pub fn test_shutdown_paused() -> bool {
    SHUTDOWN_PAUSED.load(std::sync::atomic::Ordering::Acquire)
}

/// Test hook: arm (`true`) or release (`false`) the `submit` park before its push.
/// See `race_hooks`.
#[cfg(any(test, feature = "test-hooks"))]
#[doc(hidden)]
pub fn test_pause_submit(pause: bool) {
    SUBMIT_PAUSE.store(pause, std::sync::atomic::Ordering::Release);
}

/// Test hook: whether a submitter is currently parked before its push.
#[cfg(any(test, feature = "test-hooks"))]
#[doc(hidden)]
pub fn test_submit_paused() -> bool {
    SUBMIT_PAUSED.load(std::sync::atomic::Ordering::Acquire)
}

/// Test hook: arm (`true`) or release (`false`) the worker park after a job is
/// popped and before it is freed. See `race_hooks`.
#[cfg(any(test, feature = "test-hooks"))]
#[doc(hidden)]
pub fn test_pause_worker(pause: bool) {
    WORKER_PAUSE.store(pause, std::sync::atomic::Ordering::Release);
}

/// Test hook: worker exits observed while the shutdown flag was set.
#[cfg(any(test, feature = "test-hooks"))]
#[doc(hidden)]
pub fn test_worker_exits() -> usize {
    WORKER_EXITS.load(std::sync::atomic::Ordering::Acquire)
}

/// Test hook: clears every race gate. Tests call it first.
#[cfg(any(test, feature = "test-hooks"))]
#[doc(hidden)]
pub fn test_reset_race_gates() {
    race_hooks::reset_gates();
}

/// Parks a submitter at the top of its submit path when the test armed the gate.
#[cfg(any(test, feature = "test-hooks"))]
fn submit_gate() {
    use std::sync::atomic::Ordering;
    if SUBMIT_PAUSE.load(Ordering::Acquire) {
        SUBMIT_PAUSED.store(true, Ordering::Release);
        park_while(&SUBMIT_PAUSE);
        SUBMIT_PAUSED.store(false, Ordering::Release);
    }
}

/// A value the executor unlinked and handed to the bio thread.
enum Job {
    Entry(EntryPtr),
    Tables(Box<TablesJob>),
    /// An aborted snapshot's queued view: dropping it on the bio thread closes its
    /// registry slot and frees its orphans off the event loop.
    View(Box<dyn crate::StreamedRecord>),
    /// An aborted snapshot's large buffered chunk (see `discard_queued`).
    Buffer(Vec<u8>),
    /// An aborted snapshot's large moved SDS (see `discard_queued`).
    Moved(crate::entry::RawValue),
    /// Step 1d: detached entries from the clone reclaim walk (H3). Huge
    /// entries go one per job; small pointers are batched (≤ 4096).
    Entries {
        ptrs: Vec<*mut c_void>,
        free: fn(*mut c_void),
        charge: view::Charge,
    },
    /// Step 1d: the remainder of a drained or aborted pinned table.
    ValueTable {
        table: *mut Hashtable,
        free: unsafe fn(*mut Hashtable),
        charge: view::Charge,
    },
    /// Step 2a-i (M-e): a detached vset payload (> 64 entries or RAX),
    /// dropped on bio so a hash with many volatile fields does not pay an
    /// O(vset) free on the executor.
    VsetPayload(encodings::vset::VsetPayload),
    /// Step 2a-ii: a discarded clone's queued items (`Chunk::Clone` on an
    /// aborted or failed snapshot). Dropping them discharges their charges
    /// off the writer/executor thread (ADR §2.6 `discard_queued`).
    CloneItems(Vec<view::Item>),
}

/// The two index tables of a flushed database (see `Db::flush_async`).
struct TablesJob {
    keys: HashTable,
    expires: HashTable,
    count: usize,
}

// SAFETY: every job owns its entries/tables/views/buffers exclusively after the executor
// unlinked them or dequeued them from an aborted snapshot; the bio thread is their sole
// freer. Destroying an entry/view touches only the allocator (thread-safe), the
// view-registry mutex (which serialises slot open/push/finish), and atomic counters; a
// `ListView` drop decrements the shared `open_views` only after its slot closes (field
// order: `slot` before `_open`).
//
// Step-1d arms (I4): `Job::Entries` carries `Vec<*mut c_void>` plus the table type's
// `fn(*mut c_void)` entry destructor and a view `Charge`; `Job::ValueTable` carries a
// `*mut Hashtable`, an `unsafe fn(*mut Hashtable)`, and a `Charge`. Both are moved here
// only after the reclaim walk unlinked the entries / the pinned clone unmarked the table,
// so the raw pointers are exclusively owned by the job and nothing on the executor can
// reach them again. The entry destructor must be thread-safe (it touches only the
// allocator and the entry's own SDS). `hashtable_release` on bio requires an unmarked
// table with no live safe iterators; it frees only allocator memory and never calls a
// `track_mem_usage` callback that could touch executor state (collection tables have no
// such callback). The `Charge`s are atomic-counter RAII and are safe to drop on bio.
//
// Step 2a-i arm (M-e): `Job::VsetPayload` carries an exclusively detached vset
// payload whose entry pointers are never dereferenced; dropping it frees only
// the payload's own `Vec`/`HashSet`/`BTreeMap` storage.
//
// Step 2a-ii arm: `Job::CloneItems` carries items taken exclusively out of an
// aborted clone's inbox (`take_items`). Each `Item` owns a `Vec<u8>` and its
// `Charge` (two `Arc<AtomicUsize>`s), so it is already `Send`; dropping it on
// bio only frees its own buffer and discharges the run counters.
unsafe impl Send for Job {}

struct Queue {
    jobs: VecDeque<Job>,
    shutdown: bool,
}

static QUEUE: OnceLock<(Mutex<Queue>, Condvar)> = OnceLock::new();
static WORKER: OnceLock<std::sync::Mutex<Option<std::thread::JoinHandle<()>>>> = OnceLock::new();

fn queue() -> &'static (Mutex<Queue>, Condvar) {
    QUEUE.get_or_init(|| {
        (
            Mutex::new(Queue {
                jobs: VecDeque::new(),
                shutdown: false,
            }),
            Condvar::new(),
        )
    })
}

fn worker_cell() -> &'static std::sync::Mutex<Option<std::thread::JoinHandle<()>>> {
    WORKER.get_or_init(|| std::sync::Mutex::new(None))
}

/// Starts the background free thread (once per process; respawns it after a
/// `shutdown`). Called at server start; the first `submit` also starts it, so a process
/// that never frees async never spawns it (in particular, Miri runs with no async free
/// have no extra thread to join).
pub fn ensure_started() {
    install_view_bio_hooks().expect("install the view bio hooks");
    let _ = queue();
    let mut guard = worker_cell().lock().unwrap_or_else(|e| e.into_inner());
    // L-e: a (re)started worker makes submits queue normally again. Store the
    // flag under the `worker_cell` guard (the same guard `shutdown` holds from
    // the signal through the join and the final store), so a respawn racing a
    // shutdown cannot end with a live worker while `SHUT_DOWN` reads true.
    SHUT_DOWN.store(false, Ordering::Release);
    let needs_spawn = guard.as_ref().is_none_or(|h| h.is_finished());
    if needs_spawn {
        *guard = Some(
            std::thread::Builder::new()
                .name("bio_lazy_free".into())
                .spawn(worker)
                .expect("spawn bio_lazy_free"),
        );
    }
}

/// Install the encodings-view bio hooks on the calling (executor) thread.
/// The view crate cannot name this module, so it calls back into these two
/// submit functions (step 1d: reclaim entry frees and pinned-table remainders).
///
/// Installs ONCE per process and caches the outcome. Every later call returns
/// the cached result without re-installing: a second real install is always
/// `Err` (the view refuses to compare function pointers, which have no
/// guaranteed unique identity), so `ensure_started` must not call it afresh.
///
/// Returns `Err` when a hook set was already installed in this process before
/// keyspace's first install. The first set stays in force; the caller must
/// report the wiring bug (never ignore it), in release too. A callback that
/// sees `Err` can call [`view_bio_hooks_installed`] to tell "keyspace already
/// installed its own hooks" (benign) from "somebody else's hooks won" (the
/// wiring bug to report).
pub fn install_view_bio_hooks() -> Result<(), view::BioHooksConflict> {
    // Test-only: force the conflict branch (a foreign hook set already won)
    // without poisoning the process-global install. Thread-local so a test
    // cannot affect other test threads.
    #[cfg(any(test, feature = "test-hooks"))]
    if view_bio_hook_conflict_forced() {
        return Err(view::BioHooksConflict {
            installed: (None, None),
            attempted: (Some(submit_entries_free), Some(submit_table_free)),
        });
    }
    static INSTALL: OnceLock<Result<(), view::BioHooksConflict>> = OnceLock::new();
    let result = *INSTALL.get_or_init(|| {
        // SAFETY: the two submit functions push the exclusively owned payload
        // into the process-global bio queue; the worker is their sole freer.
        let result =
            unsafe { view::set_bio_free_hooks(Some(submit_entries_free), Some(submit_table_free)) };
        // SAFETY: `submit_clone_items` takes exclusive ownership of the items
        // and hands them to the worker (or frees them inline after shutdown).
        // The first install wins; a foreign hook set is reported here (L8), not
        // silently ignored.
        if !unsafe { view::set_clone_items_hook(Some(submit_clone_items)) } {
            static REPORTED: OnceLock<()> = OnceLock::new();
            if REPORTED.set(()).is_ok() {
                eprintln!(
                    "snapshot attach: view clone-items bio hook wiring bug: a foreign hook already won"
                );
            }
            debug_assert!(false, "view clone-items bio hook wiring bug");
        }
        result
    });
    if result.is_ok() {
        INSTALLED_BY_US.store(true, Ordering::Release);
    }
    result
}

#[cfg(any(test, feature = "test-hooks"))]
thread_local! {
    static FORCE_VIEW_BIO_HOOK_CONFLICT: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

/// Test-only: make [`install_view_bio_hooks`] return a conflict on this
/// thread until [`clear_view_bio_hook_conflict`] (or the thread ends).
#[cfg(any(test, feature = "test-hooks"))]
pub fn force_view_bio_hook_conflict() {
    FORCE_VIEW_BIO_HOOK_CONFLICT.with(|c| c.set(true));
}

#[cfg(any(test, feature = "test-hooks"))]
pub fn clear_view_bio_hook_conflict() {
    FORCE_VIEW_BIO_HOOK_CONFLICT.with(|c| c.set(false));
}

#[cfg(any(test, feature = "test-hooks"))]
pub fn view_bio_hook_conflict_forced() -> bool {
    FORCE_VIEW_BIO_HOOK_CONFLICT.with(|c| c.get())
}

/// Whether keyspace's own memoised install succeeded. `BioHooksConflict` after
/// this is true can only be a re-entrant/racing call, never a foreign set.
pub fn view_bio_hooks_installed() -> bool {
    INSTALLED_BY_US.load(Ordering::Acquire)
}

static INSTALLED_BY_US: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

fn submit_entries_free(job: view::EntriesFree) {
    // L-e: post-shutdown submits free inline (exclusive ownership, no worker).
    if is_shut_down() {
        // SAFETY: the view handed over exclusive ownership of every pointer.
        unsafe { job.free_inline() };
        return;
    }
    // SAFETY: the view handed over exclusive ownership of every pointer.
    let (ptrs, free, charge) = unsafe { job.into_parts() };
    enqueue(Job::Entries { ptrs, free, charge });
}

fn submit_table_free(job: view::TableFree) {
    // L-e: post-shutdown submits free inline (exclusive ownership, no worker).
    if is_shut_down() {
        // SAFETY: the view handed over the exclusively owned, unmarked table.
        unsafe { job.free_inline() };
        return;
    }
    // SAFETY: the view handed over the exclusively owned, unmarked table.
    let (table, free, charge) = unsafe { job.into_parts() };
    enqueue(Job::ValueTable {
        table,
        free,
        charge,
    });
}

/// Orderly shutdown: signals the worker, which drains the queue (every queued job
/// still runs to completion) and exits, then joins it and resets the flag, so a later
/// `ensure_started` respawns a fresh worker. The server calls it on its exit path
/// (after joining the snapshot writer, so no new submit can arrive; see
/// `Server::abort_snapshot_for_shutdown` and the contract in `network.rs`);
/// tests call it (usually via a `BioGuard`) before returning. Callers must hold no
/// un-drained work. A racing submit never strands a job (see the ordering argument
/// below), but it can spawn a fresh worker after this returns, so callers that rely
/// on "no bio thread exists after this returns" — which is what Miri's thread-leak
/// check needs at process exit — must also submit nothing concurrently (the test
/// `SERIAL` lock). The server meets that half by joining the snapshot writer first.
/// Idempotent: with no worker it only flips and resets the flag.
///
/// Ordering argument (why no queued job is ever stranded): every submit path pushes
/// its job under the queue lock *before* calling `ensure_started`, and
/// `ensure_started` decides whether to spawn while holding the `worker_cell` guard.
/// `shutdown` holds that same guard from the signal through the join and the flag
/// reset. So whatever the interleaving, a queued job always has either a live worker
/// or a pending spawn: a push that lands before the worker's exit check is drained by
/// that worker; a push that lands after it makes the submitter's `ensure_started`
/// block on the guard until the flag is clear, then spawn a fresh worker that sees
/// the job. The worker's exit check tests the queue (empty) and the flag together
/// under the queue lock (`worker_loop`), so it never exits with a job still queued.
/// Unlike Valkey, whose shutdown leaves queued bio jobs behind, this shutdown drains
/// the queue first (see `network.rs`: SHUTDOWN waits for the drain).
pub fn shutdown() {
    let (lock, cvar) = queue();
    // The `worker_cell` guard is held from the signal through the reset below (the
    // worker never takes it, so the join cannot deadlock against it).
    let mut worker = worker_cell().lock().unwrap_or_else(|e| e.into_inner());
    lock.lock().unwrap_or_else(|e| e.into_inner()).shutdown = true;
    cvar.notify_one();
    // The join result is dropped, never unwrapped: a worker panic is caught by
    // `worker`, which logs and aborts the process, so a failed join would mean the
    // process is already aborting; unwrapping here during a test unwind would abort
    // instead of reporting the test's own failure.
    if let Some(handle) = worker.take() {
        let _ = handle.join();
    }
    // Test hook for the deterministic race test: when armed, park here — after the
    // worker exited, before the flag reset — holding the `worker_cell` guard, so the
    // test can order a submit into exactly this window.
    #[cfg(any(test, feature = "test-hooks"))]
    {
        use std::sync::atomic::Ordering;
        if SHUTDOWN_PAUSE.load(Ordering::Acquire) {
            SHUTDOWN_PAUSED.store(true, Ordering::Release);
            park_while(&SHUTDOWN_PAUSE);
            SHUTDOWN_PAUSED.store(false, Ordering::Release);
        }
    }
    lock.lock().unwrap_or_else(|e| e.into_inner()).shutdown = false;
    // L-e: after this returns, a view submit frees inline instead of
    // respawning a worker. (A submit that races the shutdown still enqueues;
    // the push-then-ensure ordering above keeps it from being stranded.)
    SHUT_DOWN.store(true, Ordering::Release);
}

/// RAII shutdown for tests: hold one for the whole test and the bio thread is joined
/// even on panic, so a test that submitted work (directly, or indirectly through an
/// aborted snapshot's `discard_queued`) never leaves a thread for Miri's leak check.
/// Hold it alongside the test's serial lock (`SERIAL`, `serial()`, or `Config`), and
/// declare it after that lock so it drops (joins) first. Cheap and idempotent when
/// the test never started the worker.
pub struct BioGuard;

impl BioGuard {
    pub fn new() -> Self {
        Self
    }
}

impl Default for BioGuard {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for BioGuard {
    fn drop(&mut self) {
        shutdown();
    }
}

fn worker() {
    // A7: the production bio-thread flag is set here, on the worker itself
    // (`ensure_started` runs on the caller and cannot set it).
    IS_BIO.with(|b| b.set(true));
    #[cfg(any(test, feature = "test-hooks"))]
    ON_BIO.with(|b| b.set(true));
    // Valkey has no silent bio death: a fault in `bioProcessBackgroundJobs` (bio.c)
    // takes the whole process down with it. A panicking Rust thread would instead die
    // alone while `lazyfree_pending_objects` stays high and every later free strands
    // the same way, so a panic in a destroy logs and aborts the process.
    if std::panic::catch_unwind(std::panic::AssertUnwindSafe(worker_loop)).is_err() {
        eprintln!("bio_lazy_free worker panicked while freeing; aborting the process");
        std::process::abort();
    }
}

fn worker_loop() {
    let (lock, cvar) = queue();
    loop {
        let job = {
            let mut q = lock.lock().unwrap_or_else(|e| e.into_inner());
            while q.jobs.is_empty() && !q.shutdown {
                q = cvar.wait(q).unwrap_or_else(|e| e.into_inner());
            }
            // The exit check reads the queue and the flag together under the queue
            // lock: `None` here means the queue is empty *and* the flag is set, so
            // the worker never exits with a job still queued. A submitter racing
            // this check either pushed first (popped above and drained) or pushes
            // after (its trailing `ensure_started` respawns once `shutdown`
            // releases the `worker_cell` guard); see the argument on `shutdown`.
            match q.jobs.pop_front() {
                Some(job) => job,
                None if q.shutdown => {
                    // Test hook for the deterministic race test: the worker observed the
                    // flag with an empty queue and is exiting.
                    #[cfg(any(test, feature = "test-hooks"))]
                    WORKER_EXITS.fetch_add(1, std::sync::atomic::Ordering::Release);
                    return;
                }
                None => continue,
            }
        };
        // Test hook: park after the pop, before the free, so a test can observe a
        // job that is queued (`pending()` incremented) without racing the free.
        // The pop already released the queue lock, so the park never stalls a
        // submitter.
        #[cfg(any(test, feature = "test-hooks"))]
        if WORKER_PAUSE.load(Ordering::Acquire) {
            park_while(&WORKER_PAUSE);
        }
        match job {
            Job::Entry(entry) => {
                // SAFETY: the entry was unlinked from both indexes and handed over with
                // exclusive ownership; nobody else reads or frees it.
                unsafe { entry.destroy() };
                PENDING.fetch_sub(1, Ordering::Release);
                FREED.fetch_add(1, Ordering::Release);
            }
            Job::Tables(job) => {
                let TablesJob {
                    keys,
                    expires,
                    count,
                } = *job;
                keys.for_each(|e| {
                    // SAFETY: as above; every entry of the old keyspace is owned by this job.
                    unsafe { e.destroy() };
                });
                drop(keys);
                // The expires index holds no ownership (see `Db::drop`): dropping it frees
                // only its buckets, never the entries destroyed above.
                drop(expires);
                PENDING.fetch_sub(count, Ordering::Release);
                FREED.fetch_add(count, Ordering::Release);
            }
            Job::View(record) => {
                // The aborted snapshot dequeued this view exclusively; the writer never
                // took it and the executor never reads it again. Dropping it here closes
                // the registry slot under its mutex and frees the orphans off the event
                // loop; `open_views` falls only after the slot closes (field order).
                // Views are not keys, so the INFO pending/freed counts do not move.
                drop(record);
            }
            Job::Buffer(data) => {
                // A large buffered chunk from an aborted snapshot; freeing the bytes here
                // keeps a multi-megabyte dealloc off the event loop.
                drop(data);
            }
            Job::Moved(value) => {
                // A detached SDS from an aborted snapshot; same as above.
                drop(value);
            }
            Job::Entries { ptrs, free, charge } => {
                // Step 1d: the reclaim walk unlinked these entries; this
                // thread is their sole freer. Dropping `charge` discharges the
                // bytes the pin handed over.
                #[cfg(any(test, feature = "test-hooks"))]
                VIEW_JOBS.fetch_add(1, Ordering::Relaxed);
                for p in ptrs {
                    free(p);
                }
                drop(charge);
            }
            Job::VsetPayload(payload) => {
                // Adopted by the worker so the executor never pays the
                // O(vset) free (ADR §5.2 M-e); the entry pointers are never
                // dereferenced, only the payload boxes are dropped.
                #[cfg(any(test, feature = "test-hooks"))]
                VSET_JOBS.fetch_add(1, Ordering::Relaxed);
                drop(payload);
            }
            Job::CloneItems(items) => {
                // Step 2a-ii: an aborted snapshot's clone items. Dropping
                // them here discharges their run/pin charges off the writer or
                // executor thread (each `Item` owns its `Charge`).
                #[cfg(any(test, feature = "test-hooks"))]
                CLONE_ITEM_JOBS.fetch_add(1, Ordering::Relaxed);
                drop(items);
            }
            Job::ValueTable {
                table,
                free,
                charge,
            } => {
                // The pinned clone's remainder, already unmarked; release it
                // here so the executor never runs the final table free.
                #[cfg(any(test, feature = "test-hooks"))]
                VIEW_JOBS.fetch_add(1, Ordering::Relaxed);
                // SAFETY: the table is exclusively owned by this job.
                unsafe { free(table) };
                drop(charge);
            }
        }
    }
}

/// Port of valkey-9.1.2 lazyfree.c:`lazyfreeGetFreeEffort`: the number of allocations freeing
/// the value must release, used to decide sync vs async. Strings are one allocation; lists
/// report their quicklist node count; hashes their field count; everything else this store
/// holds is one allocation.
///
/// Valkey also reports skiplist lengths, stream nodes and module efforts.
/// This store holds strings, lists, hashes and sets only, so those arms do not exist here; a new
/// type must add its arm (and stay above the threshold rule) when it lands.
pub(crate) fn free_effort(entry: EntryPtr) -> usize {
    if entry.is_string() {
        return 1;
    }
    // A detached shell (RENAME/MOVE took the value, `remove_entry` frees the shell) has no
    // value to free: effort 1, never async.
    let Some(value) = entry.value_ptr_opt() else {
        return 1;
    };
    let (ty, enc) = (entry.obj_type(), entry.encoding());
    if crate::list::is_quicklist(ty, enc) {
        // SAFETY: the entry is live in its table and the node count is a read-only load.
        unsafe { crate::list::quicklist_node_count(value) }
    } else if crate::hash::is_hash(ty, enc) && enc == crate::entry::Encoding::Hashtable {
        // port of valkey-9.1.2 lazyfree.c:lazyfreeGetFreeEffort (OBJ_HASH):
        // the field count. A listpack hash is one allocation.
        // SAFETY: the entry is live in its table and the size is a read-only load.
        unsafe { crate::hash::hashtable_field_count(value) }
    } else if crate::set::is_set(ty, enc) && enc == crate::entry::Encoding::Hashtable {
        // port of valkey-9.1.2 lazyfree.c:lazyfreeGetFreeEffort (OBJ_SET):
        // the member count. An intset or listpack set is one allocation.
        // SAFETY: the entry is live in its table and the size is a read-only load.
        unsafe { crate::set::hashtable_member_count(value) }
    } else {
        1
    }
}

/// Whether `entry` is large enough to free off the event loop (the `free_effort >
/// LAZYFREE_THRESHOLD` half of `freeObjAsync`). Valkey also requires `refcount == 1`;
/// entries here are uniquely owned once unlinked, so that term always holds.
pub(crate) fn should_free_async(entry: EntryPtr) -> bool {
    // §5.2 (1d-ii M-d): a marked table belongs to its clone. It must be
    // released on the owner thread so `hashtable_release` can `adopt` it; a
    // bio-side release classifies `Foreign` and aborts the process. The effort
    // check alone would send a > 64-field attached hash or set to bio.
    if !entry.is_string()
        && let Some(value) = entry.value_ptr_opt()
    {
        let (ty, enc) = (entry.obj_type(), entry.encoding());
        if ((crate::hash::is_hash(ty, enc) || crate::set::is_set(ty, enc))
            && enc == crate::entry::Encoding::Hashtable)
            // SAFETY: a non-string entry's value is its live table.
            && unsafe {
                encodings::hashtable::view::hashtable_is_marked(
                    value.as_ptr() as *const Hashtable
                )
            }
        {
            return false;
        }
    }
    free_effort(entry) > LAZYFREE_THRESHOLD
}

/// Hands an unlinked entry to the bio thread. The caller must have unlinked it from both
/// indexes and must never touch it again.
///
/// The job is pushed under the queue lock *before* `ensure_started` runs (see the
/// ordering argument on `shutdown`): whatever the interleaving with a concurrent
/// `shutdown`, the queued job always has a live worker or a pending spawn.
pub(crate) fn submit(entry: EntryPtr) {
    // Test hook for the deterministic race test: parks before the push, so the
    // test can order a submit into the window where `shutdown` has exited the
    // worker but not yet reset the flag.
    #[cfg(any(test, feature = "test-hooks"))]
    submit_gate();
    PENDING.fetch_add(1, Ordering::Release);
    let (lock, cvar) = queue();
    lock.lock()
        .unwrap_or_else(|e| e.into_inner())
        .jobs
        .push_back(Job::Entry(entry));
    cvar.notify_one();
    ensure_started();
}

/// Hands the two index tables of a flushed database to the bio thread (`emptyDbAsync`).
/// `count` is the number of keys they held; the caller must have swapped in empty tables
/// and must never touch the old ones again.
///
/// Push-then-ensure, like `submit` (see the ordering argument on `shutdown`).
pub(crate) fn submit_tables(keys: HashTable, expires: HashTable, count: usize) {
    #[cfg(any(test, feature = "test-hooks"))]
    submit_gate();
    PENDING.fetch_add(count, Ordering::Release);
    let (lock, cvar) = queue();
    lock.lock()
        .unwrap_or_else(|e| e.into_inner())
        .jobs
        .push_back(Job::Tables(Box::new(TablesJob {
            keys,
            expires,
            count,
        })));
    cvar.notify_one();
    ensure_started();
}

/// Hands a detached vset payload (already taken out of the hash metadata) to
/// the bio thread (ADR §5.2 M-e). Push-then-ensure, like `submit`.
///
/// L-e: after `shutdown`, a vset free must not go through `enqueue` /
/// `ensure_started` (which would clear `SHUT_DOWN` and respawn the bio
/// worker). The payload is exclusively owned, so free it inline instead — the
/// same rule the view bio hooks follow.
pub(crate) fn submit_vset(payload: encodings::vset::VsetPayload) {
    if is_shut_down() {
        drop(payload);
        #[cfg(any(test, feature = "test-hooks"))]
        VSET_INLINE_DROPS.fetch_add(1, Ordering::Relaxed);
        return;
    }
    enqueue(Job::VsetPayload(payload));
}

/// Hands an aborted snapshot's queued view to the bio thread. The caller must have
/// dequeued it exclusively (see `discard_queued`) and must never touch it again.
/// Views are not keys: the INFO pending/freed counts do not move.
pub(crate) fn submit_view(record: Box<dyn crate::StreamedRecord>) {
    enqueue(Job::View(record));
}

/// Hands a discarded clone's queued items to the bio thread (2a-ii). The caller
/// took them out of an inbox exclusively (see `discard_queued`/`write_clone`), so
/// the worker is their sole dropper and their `Charge`s discharge here.
///
/// L-e / no-re-enqueue: after `shutdown`, or when already on the bio thread, drop
/// them inline instead of going through `enqueue`/`ensure_started` (which would
/// respawn the worker). `Item` is exclusively owned, so the inline drop is sound.
pub(crate) fn submit_clone_items(items: Vec<view::Item>) {
    if items.is_empty() {
        return;
    }
    #[cfg(any(test, feature = "test-hooks"))]
    CLONE_ITEM_SUBMITS.fetch_add(1, Ordering::Relaxed);
    if is_shut_down() || is_bio_thread() {
        drop(items);
        #[cfg(any(test, feature = "test-hooks"))]
        CLONE_ITEM_INLINE.fetch_add(1, Ordering::Relaxed);
        return;
    }
    enqueue(Job::CloneItems(items));
}

/// Hands an aborted snapshot's large buffered chunk to the bio thread (same ownership
/// rule as above).
pub(crate) fn submit_buffer(data: Vec<u8>) {
    enqueue(Job::Buffer(data));
}

/// Hands an aborted snapshot's large moved SDS to the bio thread (same ownership rule).
pub(crate) fn submit_moved(value: crate::entry::RawValue) {
    enqueue(Job::Moved(value));
}

/// All snapshot-abort submits (`submit_view`/`submit_buffer`/`submit_moved`) funnel
/// through here. Push-then-ensure, like `submit` (see the ordering argument on
/// `shutdown`): a detached snapshot writer racing `shutdown` either has its job
/// drained by the live worker or makes its trailing `ensure_started` block until the
/// flag is clear and spawn a fresh worker.
fn enqueue(job: Job) {
    #[cfg(any(test, feature = "test-hooks"))]
    submit_gate();
    let (lock, cvar) = queue();
    lock.lock()
        .unwrap_or_else(|e| e.into_inner())
        .jobs
        .push_back(job);
    cvar.notify_one();
    ensure_started();
}

/// Port of valkey-9.1.2 lazyfree.c:`lazyfreeGetPendingObjectsCount`. Counts only default-build
/// bio frees (entries/tables handed over after unlink). Under the `snapshot-thread` build
/// deletes retire to the reader instead (see `Db::remove_entry`): the reader frees off the
/// executor, so these counters do not move there by design (ADR-0007); INFO reports them
/// as-is on that build.
pub fn pending() -> usize {
    PENDING.load(Ordering::Acquire)
}

/// Port of valkey-9.1.2 lazyfree.c:`lazyfreeGetFreedObjectsCount`. Same build deviation as
/// [`pending`]: thread-build reader frees never land here.
pub fn freed() -> usize {
    FREED.load(Ordering::Acquire)
}

/// Port of valkey-9.1.2 lazyfree.c:`lazyfreeResetStats` (CONFIG RESETSTAT).
pub fn reset_stats() {
    FREED.store(0, Ordering::Relaxed);
}

/// Test hook: parks until `freed()` reaches `base + count`, or `timeout` passes.
/// `drain` alone is not enough: the worker bumps `freed` after it drops `pending`,
/// so even a settled pending count does not imply a visible freed count.
#[cfg(any(test, feature = "test-hooks"))]
pub fn wait_for_freed(base: usize, count: usize, timeout: std::time::Duration) -> bool {
    let deadline = std::time::Instant::now() + timeout;
    while freed() - base < count {
        if std::time::Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    true
}

/// Parks until the queue and the pending count drain, or `timeout` passes. Tests use the
/// return value instead of sleeping in a retry loop.
pub fn drain(timeout: std::time::Duration) -> bool {
    let deadline = std::time::Instant::now() + timeout;
    while pending() != 0 {
        if std::time::Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    // The count falls after the destroy, so a zero count means the last free finished.
    true
}

/// The pending/freed counters and the `sync_freed`/`sync_views` hooks are process-global,
/// so every test asserting on them holds this lock (like the `Config` lock for the fill)
/// and asserts deltas. The suites run one process per test under nextest; a plain
/// `cargo test` run in one process can observe another test's frees and flake the delta-0
/// assertions — run these suites under nextest.
#[cfg(any(test, feature = "test-hooks"))]
pub static SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// Loom model of the bio hand-off (executor submits, one worker frees): every queued
/// job is freed exactly once, the pending count settles at zero, and the worker's
/// shutdown check under the queue lock never strands a job (no lost wakeup). The real
/// worker never shuts down; the model shuts it down to join it.
#[cfg(all(test, loom))]
mod loom_model {
    use loom::model::Builder;
    use loom::sync::atomic::{AtomicUsize, Ordering};
    use loom::sync::{Arc, Condvar, Mutex};
    use loom::thread;
    use std::collections::VecDeque;

    struct Queue {
        jobs: VecDeque<usize>,
        shutdown: bool,
    }

    fn run_model(submits: usize) {
        let mut builder = Builder::new();
        builder.preemption_bound = Some(2);
        builder.check(move || {
            let queue = Arc::new((
                Mutex::new(Queue {
                    jobs: VecDeque::new(),
                    shutdown: false,
                }),
                Condvar::new(),
            ));
            let pending = Arc::new(AtomicUsize::new(0));
            let freed = Arc::new(AtomicUsize::new(0));
            let (wq, wpending, wfreed) = (queue.clone(), pending.clone(), freed.clone());
            let worker = thread::spawn(move || {
                let (lock, cvar) = &*wq;
                loop {
                    let job = {
                        let mut q = lock.lock().unwrap();
                        while q.jobs.is_empty() && !q.shutdown {
                            q = cvar.wait(q).unwrap();
                        }
                        match q.jobs.pop_front() {
                            Some(job) => job,
                            None if q.shutdown => return,
                            None => continue,
                        }
                    };
                    // The free itself: exclusive ownership, then the counters.
                    drop(job);
                    wpending.fetch_sub(1, Ordering::Relaxed);
                    wfreed.fetch_add(1, Ordering::Relaxed);
                }
            });
            // The submitter: pending first, then queue under the lock, then notify,
            // exactly as `submit` does.
            for job in 0..submits {
                pending.fetch_add(1, Ordering::Relaxed);
                let (lock, cvar) = &*queue;
                lock.lock().unwrap().jobs.push_back(job);
                cvar.notify_one();
            }
            // Shutdown is set under the queue lock, so a worker that observes it also
            // observes every submitted job: none is stranded.
            {
                let (lock, cvar) = &*queue;
                let mut q = lock.lock().unwrap();
                q.shutdown = true;
                cvar.notify_one();
            }
            worker.join().unwrap();
            assert_eq!(pending.load(Ordering::Relaxed), 0, "pending settled");
            assert_eq!(
                freed.load(Ordering::Relaxed),
                submits,
                "every job freed once"
            );
        });
    }

    #[test]
    fn loom_lazyfree_queue_frees_every_job_exactly_once() {
        run_model(2);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::list::End;
    use crate::{Db, Encoding};

    /// Builds a quicklist with at least `nodes` nodes without touching the process-wide
    /// fill: every element exceeds one 8 KiB fill--2 node, so each takes its own node
    /// (under Miri the fill is 1 and the elements tiny instead).
    fn big_quicklist(db: &mut Db, key: &[u8], nodes: usize) {
        #[cfg(miri)]
        let _cfg = crate::list_tests::Config::set(1, 0);
        let elem = if cfg!(miri) { 16 } else { 9000 };
        let items: Vec<Vec<u8>> = (0..nodes).map(|i| vec![(i % 251) as u8; elem]).collect();
        crate::list_tests::push_all(db, key, &items, End::Tail);
        assert_eq!(db.encoding(key), Some(Encoding::Quicklist));
        let effort = db.free_effort_of(key).expect("list present");
        assert!(
            effort > LAZYFREE_THRESHOLD,
            "need > {LAZYFREE_THRESHOLD} nodes, got effort {effort}"
        );
    }

    fn drain_bio() {
        assert!(
            drain(std::time::Duration::from_secs(if cfg!(miri) {
                crate::MIRI_WAIT_SECS
            } else {
                60
            })),
            "bio thread did not drain"
        );
    }

    /// Waits until the bio thread's `freed` count reaches `base + count`. A settled
    /// pending count does not imply it (the worker bumps `freed` after `pending`).
    fn wait_freed(base: usize, count: usize) {
        assert!(
            wait_for_freed(
                base,
                count,
                std::time::Duration::from_secs(if cfg!(miri) {
                    crate::MIRI_WAIT_SECS
                } else {
                    60
                })
            ),
            "bio thread did not free {count} objects"
        );
    }

    /// Joins the bio thread at test end, even on panic, so a test that submitted work
    /// never leaves a thread for Miri's leak check. Every submitting test holds one
    /// alongside `SERIAL` (declared after it, so it drops first).
    use super::BioGuard as ShutdownOnDrop;

    #[test]
    fn threshold_matches_valkey() {
        assert_eq!(LAZYFREE_THRESHOLD, 64);
    }

    /// Port of valkey-9.1.2 lazyfree.c:`lazyfreeGetFreeEffort`: strings cost 1, lists cost
    /// their quicklist node count.
    #[test]
    fn effort_is_one_for_strings_and_node_count_for_lists() {
        let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
        let mut db = Db::new();
        db.set(b"s", b"value", None);
        assert_eq!(db.free_effort_of(b"s"), Some(1));
        // A 100 MB string is still one allocation: Valkey frees it synchronously.
        db.set(b"big-str", &vec![b'x'; 4 << 20], None);
        assert_eq!(db.free_effort_of(b"big-str"), Some(1));
        big_quicklist(&mut db, b"big", 70);
        assert_eq!(db.free_effort_of(b"big"), Some(70));
        assert_eq!(db.free_effort_of(b"missing"), None);
    }

    /// Above the threshold with the hint set, DEL unlinks at once and the bio thread
    /// frees: the key is gone on return, nothing was freed on this thread (`sync_freed`
    /// delta 0, which unlike `pending` cannot race the bio thread), and `freed` is up
    /// once the thread is done.
    #[test]
    fn large_delete_with_hint_frees_on_bio_thread() {
        let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
        let _shutdown = ShutdownOnDrop;
        let mut db = Db::new();
        big_quicklist(&mut db, b"big", 70);
        let (sync0, freed0) = (sync_freed(), freed());
        db.set_allow_async(true);
        assert!(db.delete(b"big"));
        db.set_allow_async(false);
        assert!(!db.contains(b"big"));
        assert_eq!(
            sync_freed() - sync0,
            0,
            "nothing freed on the calling thread"
        );
        drain_bio();
        wait_freed(freed0, 1);
    }

    /// Small values stay synchronous even with the hint set: freed here, never queued.
    #[test]
    fn small_delete_with_hint_stays_synchronous() {
        let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
        let mut db = Db::new();
        db.set(b"s", b"value", None);
        let (sync0, pending0, freed0) = (sync_freed(), pending(), freed());
        db.set_allow_async(true);
        assert!(db.delete(b"s"));
        db.set_allow_async(false);
        assert_eq!(sync_freed() - sync0, 1, "the small value freed here");
        assert_eq!((pending(), freed()), (pending0, freed0));
        drain_bio();
        assert_eq!((pending(), freed()), (pending0, freed0));
    }

    /// `marked_to_bio` (ADR §5.2, 1d-ii M-d): `should_free_async` is false for
    /// a marked table, so DEL of an attached hash (> 64 fields) or set (> 64
    /// members) stays on the executor. Handing it to bio would make
    /// `hashtable_release` classify it `Foreign` and abort the process.
    ///
    /// Guard: the marked-table early return in `should_free_async`. With it
    /// removed the effort check (> 64) sends both tables to bio.
    #[allow(clippy::disallowed_methods)] // FUNNEL TEST: direct view::attach (2a-i allowlist)
    #[test]
    fn marked_to_bio_hash_and_set_stay_synchronous() {
        use encodings::hashtable::Hashtable;
        // `attach` asserts the view bio hooks are installed in non-test
        // builds of encodings (this crate's tests link that build).
        let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
        let _shutdown = ShutdownOnDrop;
        ensure_started();
        let mut db = Db::new();
        {
            let mut h = db.hash_create(b"h");
            for i in 0..600u32 {
                h.set(format!("f{i:04}").as_bytes(), b"v", -1, false);
            }
        }
        {
            let mut s = db.set_create_for_add(b"s", b"seed", 600);
            for i in 0..600u32 {
                s.add(format!("m{i:04}").as_bytes());
            }
        }
        assert_eq!(db.encoding(b"h"), Some(Encoding::Hashtable));
        assert_eq!(db.encoding(b"s"), Some(Encoding::Hashtable));
        let h_entry = db.keys.get(b"h").expect("hash key");
        let s_entry = db.keys.get(b"s").expect("set key");
        // Both exceed LAZYFREE_THRESHOLD by effort while unmarked.
        assert!(
            should_free_async(h_entry),
            "an unmarked 600-field hash is async"
        );
        assert!(
            should_free_async(s_entry),
            "an unmarked 600-member set is async"
        );

        let h_ht = h_entry.value_ptr().as_ptr() as *mut Hashtable;
        let h_run = view::next_run_id();
        let _h_inbox = unsafe {
            view::attach(
                h_ht,
                h_run,
                view::CloneHead {
                    type_byte: b'H',
                    len: 600,
                    with_expiry: false,
                },
            )
        };
        assert!(
            !should_free_async(h_entry),
            "a marked > 64-field hash must stay on the executor"
        );
        view::abort_run(h_run);

        let s_ht = s_entry.value_ptr().as_ptr() as *mut Hashtable;
        let s_run = view::next_run_id();
        let _s_inbox = unsafe {
            view::attach(
                s_ht,
                s_run,
                view::CloneHead {
                    type_byte: b'S',
                    len: 600,
                    with_expiry: false,
                },
            )
        };
        assert!(
            !should_free_async(s_entry),
            "a marked > 64-member set must stay on the executor"
        );
        view::abort_run(s_run);
    }

    /// Without the hint even a large value frees on the calling thread (the `no` side of
    /// every `lazyfree-lazy-*` switch).
    #[test]
    fn large_delete_without_hint_stays_synchronous() {
        let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
        let mut db = Db::new();
        big_quicklist(&mut db, b"big", 70);
        let (sync0, pending0, freed0) = (sync_freed(), pending(), freed());
        assert!(db.delete(b"big"));
        assert!(!db.contains(b"big"));
        assert_eq!(sync_freed() - sync0, 1, "the large value freed here");
        assert_eq!((pending(), freed()), (pending0, freed0));
    }

    /// The shutdown race: every submit pushes its job before `ensure_started`, which
    /// decides under the `worker_cell` guard that `shutdown` holds across the join
    /// and the flag reset — so a `submit` in the window blocks there instead of
    /// finishing `ensure_started` and then pushing with no live worker (the old
    /// order's stranding). Hammers `shutdown` against concurrent `submit`s (bounded,
    /// many iterations): no job may be stranded — `pending` returns to 0 and every
    /// job is freed. The deterministic interleaving is covered by
    /// `shutdown_submit_interleaving_strands_no_job` below.
    #[test]
    fn shutdown_against_concurrent_submit_strands_no_job() {
        let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
        let _shutdown = ShutdownOnDrop;
        // Small under Miri (threads are slow there); full weight elsewhere.
        let (submitters, jobs_each, hammers) = if cfg!(miri) { (2, 5, 5) } else { (4, 25, 50) };
        let total = submitters * jobs_each;
        let freed0 = freed();
        std::thread::scope(|s| {
            for _ in 0..submitters {
                s.spawn(|| {
                    for _ in 0..jobs_each {
                        let mut db = Db::new();
                        big_quicklist(&mut db, b"k", 70);
                        db.set_allow_async(true);
                        assert!(db.delete(b"k"));
                        db.set_allow_async(false);
                    }
                });
            }
            for _ in 0..hammers {
                shutdown();
                ensure_started();
            }
        });
        // Every submit pushes before its trailing `ensure_started`, so each queued
        // job has a live worker or a pending spawn by the time its submitter joined.
        // No `ensure_started()` call here on purpose: a regression that strands a
        // job must fail this test instead of being drained by the test itself.
        // Then every submitted job must land.
        drain_bio();
        wait_freed(freed0, total);
        assert_eq!(pending(), 0, "no submitted job stranded");
    }

    /// The deterministic shutdown/submit race test. It parks one `submit` before
    /// its push, and parks `shutdown` between the worker join and the flag reset,
    /// then runs the exact window the old order stranded: the worker observes the
    /// flag with an empty queue and exits while the submitter is still parked, so
    /// after release the push lands with no live worker and only the submit's
    /// trailing `ensure_started` — which blocks on the `worker_cell` guard the
    /// parked `shutdown` holds until the flag is clear — can respawn a worker to
    /// drain it. The test never calls `ensure_started()` itself: it drains the queue,
    /// polls for the freed count (`wait_freed`, since `pending` settles before `freed`
    /// is visible and the respawned worker is only joined at test end) and asserts
    /// `pending() == 0`, so reverting the enqueue-first reorder (the submitter's
    /// `ensure_started` runs before the park, the push lands with no live worker and
    /// none pending) strands the job and fails.
    #[test]
    fn shutdown_submit_interleaving_strands_no_job() {
        let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
        let _shutdown = ShutdownOnDrop;
        test_reset_race_gates();
        // Bounded poll for a gate/signal: fails the test instead of hanging it.
        fn wait_for(what: &str, mut done: impl FnMut() -> bool) {
            let deadline = std::time::Instant::now()
                + std::time::Duration::from_secs(if cfg!(miri) {
                    crate::MIRI_WAIT_SECS
                } else {
                    60
                });
            while !done() {
                assert!(
                    std::time::Instant::now() < deadline,
                    "timed out waiting for {what}"
                );
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
        }
        // Clean slate: no worker, empty queue, no stranded job.
        shutdown();
        assert!(
            drain(std::time::Duration::from_secs(if cfg!(miri) {
                crate::MIRI_WAIT_SECS
            } else {
                60
            })),
            "bio thread did not drain"
        );
        // A live worker the shutdown below will exit.
        ensure_started();
        let (exits0, freed0) = (test_worker_exits(), freed());
        // Park one submitter before its push (on the pre-fix order the gate sat
        // between `ensure_started` and the push instead, which is the interleaving
        // that stranded the job).
        test_pause_submit(true);
        let parked = std::thread::spawn(|| {
            let mut db = Db::new();
            big_quicklist(&mut db, b"k", 70);
            db.set_allow_async(true);
            assert!(db.delete(b"k"));
            db.set_allow_async(false);
        });
        wait_for("submitter to park", test_submit_paused);
        // Park `shutdown` between the join and the flag reset: the worker observed
        // the stale flag with an empty queue and exited.
        test_pause_shutdown(true);
        let down = std::thread::spawn(shutdown);
        wait_for("shutdown to park", test_shutdown_paused);
        wait_for("worker to exit", || test_worker_exits() > exits0);
        // Release the submitter: it pushes, and its trailing `ensure_started`
        // blocks on the `worker_cell` guard the parked `shutdown` holds, then
        // spawns a fresh worker once the flag is clear. (On the pre-fix order the
        // submitter's `ensure_started` already ran before the park, so the push
        // lands here with no live worker and none pending, stranding the job.)
        test_pause_submit(false);
        wait_for("submitter to leave the gate", || !test_submit_paused());
        // Release `shutdown`: it resets the flag and returns.
        test_pause_shutdown(false);
        wait_for("shutdown to leave the gate", || !test_shutdown_paused());
        // Both threads must finish, with no help from the test: in particular the
        // test never calls `ensure_started()` again here.
        parked.join().expect("submitter thread");
        down.join().expect("shutdown thread");
        assert!(
            drain(std::time::Duration::from_secs(if cfg!(miri) {
                crate::MIRI_WAIT_SECS
            } else {
                60
            })),
            "job queued across the shutdown window never drained"
        );
        // `drain` only settles `pending`; the worker bumps `freed` after it, with no
        // join edge to this thread (the respawned worker is joined at test end), so
        // poll for the visible count instead of asserting it at once.
        wait_freed(freed0, 1);
        assert_eq!(pending(), 0, "no submitted job stranded");
    }

    /// Overwrites take the same path: with the hint (server-del) the old large value goes
    /// to the bio thread.
    #[test]
    fn overwrite_with_hint_frees_old_value_on_bio_thread() {
        let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
        let _shutdown = ShutdownOnDrop;
        let mut db = Db::new();
        big_quicklist(&mut db, b"big", 70);
        let (sync0, freed0) = (sync_freed(), freed());
        db.set_allow_async(true);
        db.set(b"big", b"small", None);
        db.set_allow_async(false);
        assert_eq!(db.get(b"big"), Some(b"small".to_vec()));
        assert_eq!(
            sync_freed() - sync0,
            0,
            "nothing freed on the calling thread"
        );
        drain_bio();
        wait_freed(freed0, 1);
    }

    /// L-e (with L-1): after `lazyfree::shutdown`, a view bio submit frees
    /// its exclusively owned payload inline on the calling thread instead of
    /// respawning a worker. Both payload kinds are covered.
    #[allow(clippy::disallowed_methods)] // FUNNEL TEST: step 1d test-only Charge constructor
    #[test]
    fn view_submit_after_shutdown_frees_inline() {
        static FREED: AtomicUsize = AtomicUsize::new(0);
        fn free_u64(p: *mut c_void) {
            // SAFETY: this test allocated the box and the job owns it.
            unsafe { drop(Box::from_raw(p as *mut u64)) };
            FREED.fetch_add(1, Ordering::Relaxed);
        }
        let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
        let _shutdown = ShutdownOnDrop;
        ensure_started();
        let (entries_hook, table_hook) =
            view::bio_hooks_installed().expect("ensure_started installs the view hooks");
        shutdown();
        assert!(is_shut_down(), "shutdown marks the bio thread down");
        let jobs0 = view_jobs_done();

        let run = std::sync::Arc::new(AtomicUsize::new(0));
        let ptr = Box::into_raw(Box::new(11u64)) as *mut c_void;
        let entries_charge = unsafe {
            // SAFETY: the box is this test's, freed once by `free_u64`.
            view::Charge::__for_job_test(std::mem::size_of::<u64>(), &run)
        };
        entries_hook.expect("entries hook")(unsafe {
            view::EntriesFree::new(vec![ptr], free_u64, entries_charge)
        });
        assert!(
            is_shut_down(),
            "the inline entries free must not respawn the worker"
        );
        assert_eq!(FREED.load(Ordering::Relaxed), 1, "entries freed inline");

        // SAFETY: a fresh table, released once inline.
        let table = unsafe { encodings::hashtable::hashtable_create(std::ptr::null_mut()) };
        let table_charge = unsafe {
            // SAFETY: this test owns the fresh table; released once inline.
            view::Charge::__for_job_test(std::mem::size_of::<usize>(), &run)
        };
        table_hook.expect("table hook")(unsafe {
            view::TableFree::new(table, encodings::hashtable::hashtable_release, table_charge)
        });
        assert!(
            is_shut_down(),
            "the inline table free must not respawn the worker"
        );
        assert_eq!(
            run.load(Ordering::Relaxed),
            0,
            "both inline frees discharged their charges"
        );
        assert_eq!(
            view_jobs_done(),
            jobs0,
            "no worker ran: the post-shutdown submits freed inline"
        );
    }

    /// M-a / L-e: after `shutdown`, freeing a hash with a large vset detaches
    /// the payload and submits it through `submit_vset`. It must free inline
    /// (like the view hooks) instead of `enqueue` → `ensure_started`, which
    /// would clear `SHUT_DOWN` and respawn the bio worker.
    ///
    /// Guard: the `is_shut_down()` inline branch in `submit_vset`. Without it
    /// `is_shut_down()` flips back to false, the payload is queued, and the
    /// inline-drop counter does not move.
    #[test]
    fn vset_submit_after_shutdown_drops_inline() {
        let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
        let _shutdown = BioGuard::new();
        ensure_started();
        shutdown();
        assert!(is_shut_down(), "shutdown marks the bio thread down");
        let (inline0, jobs0) = (vset_inline_drops(), vset_jobs_done());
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
        db.set_allow_async(false);
        assert!(db.delete(b"h"));
        assert!(
            is_shut_down(),
            "a post-shutdown vset free must not respawn the bio worker"
        );
        assert_eq!(
            vset_inline_drops(),
            inline0 + 1,
            "the detached vset payload was freed inline"
        );
        assert_eq!(
            vset_jobs_done(),
            jobs0,
            "no vset job was queued for a worker"
        );
    }

    /// M3: the real worker arms for the step-1d view jobs. Both jobs are
    /// enqueued directly (no view attach needed); the worker must run the
    /// entry loop and the table release, and dropping each job's `Charge`
    /// must discharge the run counter to 0.
    #[allow(clippy::disallowed_methods)] // FUNNEL TEST: step 1d R1 test-only Charge constructor
    #[test]
    fn worker_frees_entries_and_value_table_jobs() {
        static ENTRIES_FREED: AtomicUsize = AtomicUsize::new(0);
        fn free_u64(p: *mut c_void) {
            // SAFETY: `p` was allocated as a `Box<u64>` by this test and is
            // owned by the job.
            unsafe { drop(Box::from_raw(p as *mut u64)) };
            ENTRIES_FREED.fetch_add(1, Ordering::Relaxed);
        }
        // Config serializes the process-wide snapshot-category tests; SERIAL
        // serializes the lazyfree tests (Config first, matching the other
        // snapshot tests' lock order).
        let _cfg = crate::list_tests::Config::set(-2, 0);
        let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
        let _shutdown = ShutdownOnDrop;
        ensure_started();
        let run = std::sync::Arc::new(AtomicUsize::new(0));
        let ptrs = vec![
            Box::into_raw(Box::new(7u64)) as *mut c_void,
            Box::into_raw(Box::new(9u64)) as *mut c_void,
        ];
        let entries_charge = unsafe {
            // SAFETY: the `ptrs` above are this test's boxes; the worker owns
            // them and frees each exactly once with `free_u64`.
            view::Charge::__for_job_test(2 * std::mem::size_of::<u64>(), &run)
        };
        enqueue(Job::Entries {
            ptrs,
            free: free_u64,
            charge: entries_charge,
        });
        // SAFETY: a fresh empty table, released only by the worker arm.
        let table = unsafe { encodings::hashtable::hashtable_create(std::ptr::null_mut()) };
        let table_charge = unsafe {
            // SAFETY: `table` is this test's fresh table; the worker releases
            // it exactly once with `hashtable_release`.
            view::Charge::__for_job_test(std::mem::size_of::<usize>(), &run)
        };
        enqueue(Job::ValueTable {
            table,
            free: encodings::hashtable::hashtable_release,
            charge: table_charge,
        });
        // Shut the worker down: it drains every queued job before exiting
        // (jobs here are not keys, so the `pending` wait in `drain` is not
        // the right signal).
        shutdown();
        assert_eq!(
            ENTRIES_FREED.load(Ordering::Relaxed),
            2,
            "the worker ran the entries loop"
        );
        assert_eq!(
            run.load(Ordering::Relaxed),
            0,
            "both job charges discharged (the table arm freed and dropped its charge)"
        );
    }

    /// R1 wiring + R2 observability: after `ensure_started`, the encodings
    /// view's process-global bio hooks are keyspace's own submit functions,
    /// and calling those hooks enqueues jobs that the REAL worker runs (the
    /// `view_jobs_done` counter advances by at least 2). Uses only the safe
    /// read-only `view::bio_hooks_installed`; no `oracle-seams`.
    #[allow(clippy::disallowed_methods)] // FUNNEL TEST: step 1d R1 test-only Charge constructor
    #[test]
    fn ensure_started_installs_keyspace_view_bio_hooks() {
        static ENTRIES_FREED: AtomicUsize = AtomicUsize::new(0);
        fn free_u64(p: *mut c_void) {
            // SAFETY: `p` was allocated as a `Box<u64>` by this test and is
            // owned by the job.
            unsafe { drop(Box::from_raw(p as *mut u64)) };
            ENTRIES_FREED.fetch_add(1, Ordering::Relaxed);
        }
        let _cfg = crate::list_tests::Config::set(-2, 0);
        let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
        let _shutdown = ShutdownOnDrop;
        ensure_started();
        let (entries_hook, table_hook) =
            view::bio_hooks_installed().expect("ensure_started installs the view bio hooks");
        assert!(entries_hook.is_some(), "the entries hook is installed");
        assert!(table_hook.is_some(), "the table hook is installed");
        // Miri does not guarantee stable function-pointer addresses, so pin
        // the exact identities only in native runs; the behavioural check
        // below (the real worker runs both jobs) is the Miri-visible proof.
        if !cfg!(miri) {
            assert!(
                std::ptr::fn_addr_eq(
                    entries_hook.expect("entries hook installed"),
                    submit_entries_free as fn(view::EntriesFree)
                ),
                "the installed entries hook is keyspace's submit function"
            );
            assert!(
                std::ptr::fn_addr_eq(
                    table_hook.expect("table hook installed"),
                    submit_table_free as fn(view::TableFree)
                ),
                "the installed table hook is keyspace's submit function"
            );
        }
        let jobs0 = view_jobs_done();
        let run = std::sync::Arc::new(AtomicUsize::new(0));
        let ptrs = vec![
            Box::into_raw(Box::new(7u64)) as *mut c_void,
            Box::into_raw(Box::new(9u64)) as *mut c_void,
        ];
        let entries_charge = unsafe {
            // SAFETY: the `ptrs` above are this test's boxes; the worker owns
            // them and frees each exactly once with `free_u64`.
            view::Charge::__for_job_test(2 * std::mem::size_of::<u64>(), &run)
        };
        // SAFETY: the boxes above are owned by this test and freed once by
        // the worker's `free_u64`.
        entries_hook.unwrap()(unsafe { view::EntriesFree::new(ptrs, free_u64, entries_charge) });
        // SAFETY: a fresh empty table, released only by the worker arm.
        let table = unsafe { encodings::hashtable::hashtable_create(std::ptr::null_mut()) };
        let table_charge = unsafe {
            // SAFETY: `table` is this test's fresh table; the worker releases
            // it exactly once with `hashtable_release`.
            view::Charge::__for_job_test(std::mem::size_of::<usize>(), &run)
        };
        // SAFETY: the fresh table is owned by this test and released once by
        // the worker.
        table_hook.unwrap()(unsafe {
            view::TableFree::new(table, encodings::hashtable::hashtable_release, table_charge)
        });
        shutdown();
        assert_eq!(
            ENTRIES_FREED.load(Ordering::Relaxed),
            2,
            "the worker ran the entries loop"
        );
        assert!(
            view_jobs_done() >= jobs0 + 2,
            "the worker ran both view job arms (Entries + ValueTable), advancing the counter by at least 2"
        );
        assert_eq!(
            run.load(Ordering::Relaxed),
            0,
            "both job charges discharged on the worker"
        );
    }

    /// R1: `ensure_started` reinstalls the hooks on every submit, but the
    /// install is once-per-process and cached, so repeated calls never become a
    /// second real install. Function pointers have no guaranteed unique
    /// address, so the old `fn_addr_eq` comparison panicked under Miri.
    #[test]
    fn repeated_ensure_started_does_not_reinstall_view_bio_hooks() {
        let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
        let _shutdown = ShutdownOnDrop;
        ensure_started();
        ensure_started();
        assert!(
            install_view_bio_hooks().is_ok(),
            "a repeated ensure_started must not attempt a second hook install"
        );
    }

    /// `flush_async` swaps in empty tables at once (O(1) on this thread: the length is zero
    /// on return) and the bio thread frees every key afterwards.
    #[test]
    fn flush_async_empties_at_once_and_frees_on_bio_thread() {
        let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
        let _shutdown = ShutdownOnDrop;
        let mut db = Db::new();
        big_quicklist(&mut db, b"big", 70);
        db.set(b"s", b"v", None);
        let (sync0, freed0) = (sync_freed(), freed());
        db.flush_async();
        assert!(db.is_empty(), "the tables must be swapped on return");
        assert_eq!(
            sync_freed() - sync0,
            0,
            "nothing freed on the calling thread"
        );
        drain_bio();
        wait_freed(freed0, 2);
    }

    #[test]
    fn sync_flush_frees_here_and_queues_nothing() {
        let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
        let mut db = Db::new();
        big_quicklist(&mut db, b"big", 70);
        db.set(b"s", b"v", None);
        let (sync0, pending0, freed0) = (sync_freed(), pending(), freed());
        db.flush();
        assert!(db.is_empty());
        // The synchronous table drop frees both entries here.
        assert_eq!(sync_freed() - sync0, 2);
        assert_eq!((pending(), freed()), (pending0, freed0));
    }
}
