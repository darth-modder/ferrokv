//! Concurrent string snapshot traversal. All raw-pointer ownership stays in keyspace.
use crate::SnapshotSink;
use crate::entry::EntryPtr;
use crate::snapshot_stream;
use crate::table::SnapshotView;
use alloc_acct::{Category, charge, discharge};
use std::collections::VecDeque;
use std::io;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};

const RETIRE_LIMIT: usize = 8 * 1024 * 1024;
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
    fn release_front(&mut self) {
        if let Some(item) = self.batch.pop_front() {
            // SAFETY: the entry is no longer in either table, this reader has finished
            // any serialization, and no other thread is allowed to free retired entries.
            unsafe { item.entry.destroy() };
            self.control
                .retired_bytes
                .fetch_sub(item.bytes, Ordering::Release);
            discharge(Category::SnapshotBuffer, item.bytes);
        }
    }
}
impl Drop for PendingDrain<'_> {
    fn drop(&mut self) {
        while !self.batch.is_empty() {
            self.release_front();
        }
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
    retired: Mutex<VecDeque<Retired>>,
    wake: Condvar,
    retired_bytes: AtomicUsize,
    limit: usize,
    sink: Mutex<Box<dyn SnapshotSink + Send>>,
    abort: AtomicBool,
    scan_done: AtomicBool,
    reader_exited: AtomicBool,
    /// Longest single `wait_below_limit` block in nanoseconds (HIGH-2 measurement).
    #[cfg(test)]
    pub(crate) max_wait_ns: std::sync::atomic::AtomicU64,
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
            retired: Mutex::new(VecDeque::new()),
            wake: Condvar::new(),
            retired_bytes: AtomicUsize::new(0),
            sink: Mutex::new(sink),
            abort: AtomicBool::new(false),
            scan_done: AtomicBool::new(false),
            reader_exited: AtomicBool::new(false),
            #[cfg(test)]
            max_wait_ns: std::sync::atomic::AtomicU64::new(0),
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

    pub(crate) fn over_limit(&self) -> bool {
        self.retired_bytes.load(Ordering::Acquire) >= self.limit
    }
    pub(crate) fn would_exceed_limit(&self, bytes: usize) -> bool {
        self.retired_bytes
            .load(Ordering::Acquire)
            .saturating_add(bytes)
            > self.limit
    }

    /// The caller must hold the root bucket's odd sequence until this returns.
    pub(crate) fn retire(&self, entry: EntryPtr, bytes: usize, db: u32, epoch: u32) {
        let mut queue = self.retired.lock().unwrap_or_else(|e| e.into_inner());
        queue.push_back(Retired {
            entry,
            bytes,
            db,
            epoch,
        });
        charge(Category::SnapshotBuffer, bytes);
        self.retired_bytes.fetch_add(bytes, Ordering::Release);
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
        }
    }

    /// The executor waits only after the bucket sequence has become even, so the
    /// reader can finish the bucket and reclaim enough retired memory to proceed.
    pub(crate) fn wait_below_limit(&self) {
        #[cfg(test)]
        let started = std::time::Instant::now();
        let mut queue = self.retired.lock().unwrap_or_else(|e| e.into_inner());
        while self.over_limit() && !self.is_aborted() && !self.reader_exited.load(Ordering::Acquire)
        {
            queue = self.wake.wait(queue).unwrap_or_else(|e| e.into_inner());
        }
        #[cfg(test)]
        self.max_wait_ns
            .fetch_max(started.elapsed().as_nanos() as u64, Ordering::Relaxed);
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

    fn wait_output(&self) {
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
            thread::yield_now();
        }
    }

    fn drain(&self) {
        let batch = {
            let mut queue = self.retired.lock().unwrap_or_else(|e| e.into_inner());
            std::mem::take(&mut *queue)
        };
        // If serialization panics, the guard still owns the unprocessed entries and frees
        // them while unwinding (the reader is dying, so nothing reads them again).
        let mut pending = PendingDrain {
            control: self,
            batch,
        };
        while let Some(item) = pending.batch.front() {
            let (entry, db, epoch) = (item.entry, item.db, item.epoch);
            if !self.is_aborted() {
                self.wait_output();
                if !self.is_aborted() {
                    self.serialize(entry, db, epoch);
                }
            }
            pending.release_front();
            self.wake_all();
        }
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
        for item in queue.drain(..) {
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
                            for entry in entries {
                                reader_control.wait_output();
                                if reader_control.is_aborted() {
                                    break;
                                }
                                reader_control.serialize(entry, view.db, view.epoch);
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
