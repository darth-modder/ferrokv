//! Concurrent string snapshot traversal. All raw-pointer ownership stays in keyspace.
use crate::SnapshotSink;
use crate::entry::EntryPtr;
use crate::snapshot_stream;
use crate::table::SnapshotView;
use alloc_acct::{Category, charge, discharge};
use std::collections::VecDeque;
use std::io;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};

const RETIRE_LIMIT: usize = 8 * 1024 * 1024;
#[cfg(test)]
pub(crate) const DEFAULT_RETIRE_LIMIT: usize = RETIRE_LIMIT;
const READER_SLOT: usize = 2;

#[cfg(test)]
struct SyncTimer<'a>(&'a std::sync::atomic::AtomicU64, std::time::Instant);
#[cfg(test)]
impl Drop for SyncTimer<'_> {
    fn drop(&mut self) {
        self.0
            .fetch_max(self.1.elapsed().as_nanos() as u64, Ordering::Relaxed);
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
            // SAFETY: the entry is no longer in either table, this reader has finished
            // any serialization, and no other thread is allowed to free retired entries.
            unsafe { item.entry.destroy() };
            let prev = self
                .control
                .retired_bytes
                .fetch_sub(item.bytes, Ordering::AcqRel);
            discharge(Category::SnapshotBuffer, item.bytes);
            (prev, item.bytes)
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
}
impl RetireQueue {
    fn is_empty(&self) -> bool {
        self.pending.is_empty() && self.done.is_empty()
    }
}

struct Retired {
    entry: EntryPtr,
    bytes: usize,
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
    retired_bytes: AtomicUsize,
    limit: usize,
    sink: Mutex<Box<dyn SnapshotSink + Send>>,
    abort: AtomicBool,
    scan_done: AtomicBool,
    reader_exited: AtomicBool,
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
    /// Longest `record_synchronously` call (sink-lock wait plus the record itself).
    #[cfg(test)]
    pub(crate) max_sync_ns: std::sync::atomic::AtomicU64,
    stop: AtomicBool,
    error: Mutex<Option<String>>,
}

impl ThreadControl {
    pub fn new(sink: Box<dyn SnapshotSink + Send>) -> Arc<Self> {
        Self::with_limit(sink, RETIRE_LIMIT)
    }

    /// Like [`ThreadControl::new`] with a custom back-pressure limit (tests use a tiny
    /// one to exercise the scheme-C fallback constantly).
    pub(crate) fn with_limit(sink: Box<dyn SnapshotSink + Send>, limit: usize) -> Arc<Self> {
        Arc::new(Self {
            limit,
            retired: Mutex::new(RetireQueue::default()),
            wake: Condvar::new(),
            retired_bytes: AtomicUsize::new(0),
            sink: Mutex::new(sink),
            abort: AtomicBool::new(false),
            scan_done: AtomicBool::new(false),
            reader_exited: AtomicBool::new(false),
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
            #[cfg(test)]
            max_sync_ns: std::sync::atomic::AtomicU64::new(0),
            stop: AtomicBool::new(false),
            error: Mutex::new(None),
        })
    }

    /// Wakes every waiter without losing the wakeup. Waiters test their condition while
    /// holding the queue mutex and then wait atomically; taking the mutex here orders this
    /// notification after any such test, so it cannot slip into the gap between the
    /// test and the wait. Must not be called with the queue mutex held.
    fn wake_all(&self) {
        drop(self.retired.lock().unwrap_or_else(|e| e.into_inner()));
        self.wake.notify_all();
    }

    pub fn is_aborted(&self) -> bool {
        self.abort.load(Ordering::Acquire)
    }

    pub fn is_scan_done(&self) -> bool {
        self.scan_done.load(Ordering::Acquire)
    }

    pub fn request_abort(&self) {
        self.abort.store(true, Ordering::Release);
        self.wake_all();
    }

    /// Used before a destructive table operation. The reader acknowledges only after
    /// leaving its current bucket, so the executor can then free the table safely.
    pub fn abort_and_wait(&self) {
        self.request_abort();
        let mut queue = self.retired.lock().unwrap_or_else(|e| e.into_inner());
        while !self.is_scan_done() {
            queue = self.wake.wait(queue).unwrap_or_else(|e| e.into_inner());
        }
    }

    pub fn stop(&self) {
        self.stop.store(true, Ordering::Release);
        self.wake_all();
    }

    /// Close the writer if spawning the reader failed before any view was used.
    pub fn abort_without_reader(&self) {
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

    /// The caller must hold the root bucket's odd sequence until this returns.
    pub(crate) fn retire(&self, entry: EntryPtr, bytes: usize, db: u32, epoch: u32) {
        let mut queue = self.retired.lock().unwrap_or_else(|e| e.into_inner());
        let item = Retired {
            entry,
            bytes,
            db,
            epoch,
        };
        // The executor owns the entry until this call returns, so the version it reads
        // here is final for a recorded entry: only the reader's drain records later.
        if entry.version() >= epoch {
            queue.done.push_back(item);
        } else {
            queue.pending.push_back(item);
        }
        charge(Category::SnapshotBuffer, bytes);
        let now = self.retired_bytes.fetch_add(bytes, Ordering::Release) + bytes;
        self.retired_peak_bytes.fetch_max(now, Ordering::Relaxed);
        self.wake.notify_all();
    }

    /// Scheme C's synchronous hook on a write that sees retire back-pressure.
    /// Reader and executor use the same sink lock around record+mark, so exactly one
    /// of them can serialize an unvisited entry.
    pub(crate) fn record_synchronously(&self, entry: EntryPtr, db: u32, epoch: u32) {
        #[cfg(test)]
        let started = std::time::Instant::now();
        #[cfg(test)]
        let _timer = SyncTimer(&self.max_sync_ns, started);
        let mut sink = self.sink.lock().unwrap_or_else(|e| e.into_inner());
        if sink.failed() {
            self.request_abort();
            return;
        }
        if entry.version() < epoch {
            // SAFETY: the executor still owns the table entry and has not mutated or
            // removed it. The sink consumes this borrow before the lock is released.
            sink.record_raw(
                db,
                entry.key(),
                unsafe { entry.value_ref() },
                entry.expire(),
            );
            entry.mark_version(epoch);
            self.sync_records.fetch_add(1, Ordering::Relaxed);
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
    /// High-water mark of retired (not yet freed) entry bytes.
    pub fn retired_peak_bytes(&self) -> usize {
        self.retired_peak_bytes.load(Ordering::Relaxed)
    }

    /// The executor waits only after the bucket sequence has become even, so the
    /// reader can finish the bucket and reclaim enough retired memory to proceed.
    pub(crate) fn wait_below_limit(&self) {
        if !self.over_limit() || self.is_aborted() || self.reader_exited.load(Ordering::Acquire) {
            return;
        }
        let started = std::time::Instant::now();
        self.limit_waits.fetch_add(1, Ordering::Relaxed);
        let mut queue = self.retired.lock().unwrap_or_else(|e| e.into_inner());
        while self.over_limit() && !self.is_aborted() && !self.reader_exited.load(Ordering::Acquire)
        {
            queue = self.wake.wait(queue).unwrap_or_else(|e| e.into_inner());
        }
        drop(queue);
        self.limit_wait_max_us
            .fetch_max(started.elapsed().as_micros() as u64, Ordering::Relaxed);
    }

    fn serialize(&self, entry: EntryPtr, db: u32, epoch: u32) {
        let mut sink = self.sink.lock().unwrap_or_else(|e| e.into_inner());
        if sink.failed() {
            self.request_abort();
            return;
        }
        if entry.version() < epoch {
            // SAFETY: an unvisited entry remains immutable while the snapshot is active.
            // The executor only replaces and retires it; this reader is its sole freer.
            sink.record_raw(
                db,
                entry.key(),
                unsafe { entry.value_ref() },
                entry.expire(),
            );
            entry.mark_version(epoch);
        }
    }

    /// Frees retired entries whose preimage is already in the stream, without waiting
    /// for the output. `held` is the reader's own not-yet-processed batch; a freed entry
    /// that is in it is removed from it first, so the reader never touches it again.
    /// Unvisited entries stay queued.
    fn free_recorded(&self, held: &mut VecDeque<EntryPtr>) {
        let freed = {
            let mut queue = self.retired.lock().unwrap_or_else(|e| e.into_inner());
            let freed = std::mem::take(&mut queue.done);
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
        drop(PendingDrain {
            control: self,
            batch: freed,
        });
        self.wake_all();
    }

    fn wait_output(&self, held: &mut VecDeque<EntryPtr>) {
        loop {
            let (failed, backpressured) = {
                let sink = self.sink.lock().unwrap_or_else(|e| e.into_inner());
                (sink.failed(), sink.backpressured())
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
            thread::yield_now();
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
        let batch = {
            let mut queue = self.retired.lock().unwrap_or_else(|e| e.into_inner());
            let mut batch = std::mem::take(&mut queue.done);
            batch.append(&mut queue.pending);
            batch
        };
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
                    self.serialize(entry, db, epoch);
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

pub fn spawn(
    views: Vec<ThreadDbView>,
    control: Arc<ThreadControl>,
    cpu: Option<usize>,
) -> io::Result<ThreadHandle> {
    let reader_control = Arc::clone(&control);
    let thread = thread::Builder::new()
        .name("snapshot-traversal".into())
        .spawn(move || {
            alloc_acct::set_thread_slot(READER_SLOT);
            let _exit = ReaderExit(Arc::clone(&reader_control));
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                if let Some(cpu) = cpu {
                    snapshot_stream::pin_writer(cpu)?;
                }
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
            reader_control.drain();
            reader_control.finish_sink();
        })?;
    Ok(ThreadHandle {
        control,
        thread: Some(thread),
    })
}
