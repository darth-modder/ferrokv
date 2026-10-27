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
use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Condvar, Mutex, OnceLock};

/// Port of valkey-9.1.2 lazyfree.c `LAZYFREE_THRESHOLD`: values whose free effort is at most
/// this stay synchronous; above it they may go to the bio thread.
pub const LAZYFREE_THRESHOLD: usize = 64;

static PENDING: AtomicUsize = AtomicUsize::new(0);
static FREED: AtomicUsize = AtomicUsize::new(0);

/// Test hook: entries destroyed on the calling thread (every `EntryPtr::destroy` outside
/// the bio thread). Lets a test prove that an async delete freed nothing on the executor
/// (`sync_freed` delta 0) without racing the bio thread on the `pending` count.
#[cfg(any(test, feature = "test-hooks"))]
static SYNC_FREED: AtomicUsize = AtomicUsize::new(0);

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
    let _ = queue();
    let mut guard = worker_cell().lock().unwrap_or_else(|e| e.into_inner());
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

/// Orderly shutdown: signals the worker, which drains the queue (every queued job
/// still runs to completion) and exits, then joins it and resets the flag, so a later
/// `ensure_started` respawns a fresh worker. The server calls it on its exit path;
/// tests call it (usually via a `BioGuard`) before returning. Callers must hold no
/// un-drained work and submit nothing concurrently (the test `SERIAL` lock); after
/// this returns no bio thread exists, which is what Miri's thread-leak check needs
/// at process exit. Idempotent: with no worker it only flips and resets the flag.
///
/// The reset runs while still holding the `worker_cell` guard (which is also held
/// across the join): a `submit` in the window blocks in `ensure_started` instead of
/// spawning a worker that observes the stale `shutdown` flag and exits with jobs
/// still queued. Unlike Valkey, whose shutdown leaves queued bio jobs behind, this
/// shutdown drains the queue first (see `network.rs`: SHUTDOWN waits for the drain).
pub fn shutdown() {
    let (lock, cvar) = queue();
    // Held from the signal through the reset below, so a concurrent `submit` can
    // never meet a worker that exits on the stale flag with jobs queued: its
    // `ensure_started` blocks here until the flag is clear and the cell is empty,
    // then spawns a fresh worker. The worker never takes this guard, so the join
    // below cannot deadlock against it.
    let mut worker = worker_cell().lock().unwrap_or_else(|e| e.into_inner());
    lock.lock().unwrap_or_else(|e| e.into_inner()).shutdown = true;
    cvar.notify_one();
    // The join result is dropped, never unwrapped: a worker panic is already
    // observable (its frees never land), and unwrapping here during a test unwind
    // would abort instead of reporting the test's own failure.
    if let Some(handle) = worker.take() {
        let _ = handle.join();
    }
    lock.lock().unwrap_or_else(|e| e.into_inner()).shutdown = false;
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
            match q.jobs.pop_front() {
                Some(job) => job,
                None if q.shutdown => return,
                None => continue,
            }
        };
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
        }
    }
}

/// Port of valkey-9.1.2 lazyfree.c:`lazyfreeGetFreeEffort`: the number of allocations freeing
/// the value must release, used to decide sync vs async. Strings are one allocation; lists
/// report their quicklist node count; everything else this store holds is one allocation.
///
/// Valkey also reports hashtable sizes, skiplist lengths, stream nodes and module efforts.
/// This store holds strings and lists only, so those arms do not exist here; a new type must
/// add its arm (and stay above the threshold rule) when it lands.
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
    } else {
        1
    }
}

/// Whether `entry` is large enough to free off the event loop (the `free_effort >
/// LAZYFREE_THRESHOLD` half of `freeObjAsync`). Valkey also requires `refcount == 1`;
/// entries here are uniquely owned once unlinked, so that term always holds.
pub(crate) fn should_free_async(entry: EntryPtr) -> bool {
    free_effort(entry) > LAZYFREE_THRESHOLD
}

/// Hands an unlinked entry to the bio thread. The caller must have unlinked it from both
/// indexes and must never touch it again.
pub(crate) fn submit(entry: EntryPtr) {
    ensure_started();
    PENDING.fetch_add(1, Ordering::Release);
    let (lock, cvar) = queue();
    lock.lock()
        .unwrap_or_else(|e| e.into_inner())
        .jobs
        .push_back(Job::Entry(entry));
    cvar.notify_one();
}

/// Hands the two index tables of a flushed database to the bio thread (`emptyDbAsync`).
/// `count` is the number of keys they held; the caller must have swapped in empty tables
/// and must never touch the old ones again.
pub(crate) fn submit_tables(keys: HashTable, expires: HashTable, count: usize) {
    ensure_started();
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
}

/// Hands an aborted snapshot's queued view to the bio thread. The caller must have
/// dequeued it exclusively (see `discard_queued`) and must never touch it again.
/// Views are not keys: the INFO pending/freed counts do not move.
pub(crate) fn submit_view(record: Box<dyn crate::StreamedRecord>) {
    enqueue(Job::View(record));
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

fn enqueue(job: Job) {
    ensure_started();
    let (lock, cvar) = queue();
    lock.lock()
        .unwrap_or_else(|e| e.into_inner())
        .jobs
        .push_back(job);
    cvar.notify_one();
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
                600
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
                std::time::Duration::from_secs(if cfg!(miri) { 600 } else { 60 })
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

    /// The shutdown race: `shutdown` resets its flag while still holding the worker
    /// guard, so a `submit` in the window blocks in `ensure_started` instead of
    /// spawning a worker that observes the stale flag and exits with jobs queued.
    /// Hammers `shutdown` against concurrent `submit`s (bounded, many iterations):
    /// no job may be stranded — `pending` returns to 0 and every job is freed.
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
        // A job enqueued after the last worker exited waits for a worker: respawn,
        // then every submitted job must land.
        ensure_started();
        drain_bio();
        wait_freed(freed0, total);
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
