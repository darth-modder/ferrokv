//! Fork-free scheme-C snapshot stream. Records are length-prefixed and checksummed
//! with the CRC64/Jones variant used by Valkey. The format is deliberately small;
//! it is not an RDB file.
use crate::{RawValue, Record, SnapshotSink, ValueRef};
use alloc_acct::{Category, charge, discharge};
use std::collections::{BTreeMap, VecDeque};
use std::fs::{File, remove_file};
use std::io::{self, BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;

const MAGIC: &[u8; 8] = b"KSSNAP01";
const POLY: u64 = 0x95ac_9329_ac4b_c9b5; // reverse_bits(Valkey crc64.c POLY)
const CHUNK: usize = 64 * 1024;
const MAX_RECORD: u64 = 1 << 32;

/// Slicing-by-8 tables, generated exactly like Valkey's `crcspeed64little_init`
/// (`crcspeed.c`): `table[0]` is the byte-wise byte table and each higher table is
/// derived one byte further (`crc = table[0][crc & 0xff] ^ (crc >> 8)`). This is the
/// reflected (little-endian) form matching the byte-wise `crc64` below.
const fn crc_tables() -> [[u64; 256]; 8] {
    let mut tables = [[0u64; 256]; 8];
    let mut i = 0;
    while i < 256 {
        let mut crc = i as u64;
        let mut bit = 0;
        while bit < 8 {
            crc = (crc >> 1) ^ (if crc & 1 != 0 { POLY } else { 0 });
            bit += 1;
        }
        tables[0][i] = crc;
        i += 1;
    }
    let mut n = 0;
    while n < 256 {
        let mut crc = tables[0][n];
        let mut k = 1;
        while k < 8 {
            crc = tables[0][(crc & 0xff) as usize] ^ (crc >> 8);
            tables[k][n] = crc;
            k += 1;
        }
        n += 1;
    }
    tables
}
const CRC_TABLES: [[u64; 256]; 8] = crc_tables();

/// Byte-wise reference implementation (one byte per iteration); the fast path must be
/// bit-for-bit identical to this. Kept public for the differential test.
pub fn crc64_bytewise(mut crc: u64, bytes: &[u8]) -> u64 {
    for &byte in bytes {
        crc = CRC_TABLES[0][((crc as u8) ^ byte) as usize] ^ (crc >> 8);
    }
    crc
}

/// Port of Valkey's `crcspeed64little` (`crcspeed.c`) slicing-by-8 loop for
/// CRC64/Jones. Processes eight bytes per iteration with the nested tables, then a
/// byte-wise tail. Equivalent to [`crc64_bytewise`].
pub fn crc64(mut crc: u64, bytes: &[u8]) -> u64 {
    let (chunks, remainder) = bytes.as_chunks::<8>();
    for chunk in chunks {
        let word = u64::from_le_bytes(*chunk);
        crc ^= word;
        crc = CRC_TABLES[7][(crc & 0xff) as usize]
            ^ CRC_TABLES[6][((crc >> 8) & 0xff) as usize]
            ^ CRC_TABLES[5][((crc >> 16) & 0xff) as usize]
            ^ CRC_TABLES[4][((crc >> 24) & 0xff) as usize]
            ^ CRC_TABLES[3][((crc >> 32) & 0xff) as usize]
            ^ CRC_TABLES[2][((crc >> 40) & 0xff) as usize]
            ^ CRC_TABLES[1][((crc >> 48) & 0xff) as usize]
            ^ CRC_TABLES[0][(crc >> 56) as usize];
    }
    for &byte in remainder {
        crc = CRC_TABLES[0][((crc as u8) ^ byte) as usize] ^ (crc >> 8);
    }
    crc
}

enum Chunk {
    Bytes(Vec<u8>),
    Moved { header: Vec<u8>, value: RawValue },
}
impl Chunk {
    fn bytes(&self) -> usize {
        match self {
            Self::Bytes(v) => v.len(),
            Self::Moved { header, value } => header.len() + value.allocation_bytes(),
        }
    }
}
struct Queue {
    chunks: VecDeque<Chunk>,
    done: Option<bool>,
    /// Test-only gate: while true the writer does not consume queued chunks, so a test can
    /// deterministically fill the queue and then inject a writer failure.
    hold: bool,
}
struct Shared {
    queue: Mutex<Queue>,
    wake: Condvar,
    bytes: AtomicUsize,
    peak: AtomicUsize,
    error: Mutex<Option<String>>,
    failed: std::sync::atomic::AtomicBool,
    hard_cap: usize,
}
impl Shared {
    /// Lock the queue, treating a poisoned mutex (a writer panic while holding it) as a
    /// snapshot failure rather than panicking the executor. The guard is still recovered so
    /// the caller can drain and clean up.
    fn lock_queue(&self) -> std::sync::MutexGuard<'_, Queue> {
        let failed = &self.failed;
        self.queue.lock().unwrap_or_else(|e| {
            failed.store(true, Ordering::Release);
            e.into_inner()
        })
    }
    fn fail(&self, msg: impl Into<String>) {
        self.failed.store(true, Ordering::Release);
        let msg = msg.into();
        let mut slot = self.error.lock().unwrap_or_else(|e| e.into_inner());
        if slot.is_none() {
            *slot = Some(msg);
        }
    }
    fn take_error(&self) -> Option<String> {
        self.error.lock().unwrap_or_else(|e| e.into_inner()).take()
    }
    pub fn is_failed(&self) -> bool {
        self.failed.load(Ordering::Acquire)
    }
    fn enqueue(&self, chunk: Chunk) {
        let len = chunk.bytes();
        if self.bytes.load(Ordering::Acquire).saturating_add(len) > self.hard_cap {
            self.fail("snapshot hard buffer cap exceeded");
            return;
        }
        charge(Category::SnapshotBuffer, len);
        let now = self.bytes.fetch_add(len, Ordering::Relaxed) + len;
        self.peak.fetch_max(now, Ordering::Relaxed);
        self.lock_queue().chunks.push_back(chunk);
        self.wake.notify_one();
    }
    fn complete(&self, success: bool) {
        let mut queue = self.lock_queue();
        // Discharge queued chunks whenever this snapshot is not a success *or* the writer
        // has already failed: a chunk enqueued by the final `flush_pending` after a writer
        // error must not be stranded.
        if !success || self.is_failed() {
            for chunk in queue.chunks.drain(..) {
                let len = chunk.bytes();
                self.bytes.fetch_sub(len, Ordering::Relaxed);
                discharge(Category::SnapshotBuffer, len);
            }
        }
        queue.done = Some(success);
        self.wake.notify_one();
    }
    /// Discharge every chunk still queued once the writer has stopped (write error or
    /// panic) or once a failure is observed in `wait()`/`Drop`. Draining empties the queue
    /// under the lock, so the writer, `wait()` and `Drop` cannot double-discharge a chunk.
    fn drain_remaining(&self) {
        let mut queue = self.lock_queue();
        for chunk in queue.chunks.drain(..) {
            let len = chunk.bytes();
            self.bytes.fetch_sub(len, Ordering::Relaxed);
            discharge(Category::SnapshotBuffer, len);
        }
    }
}

pub struct StreamSink {
    shared: Arc<Shared>,
    pending: Vec<u8>,
    db: Option<u32>,
    limit: usize,
    completed: bool,
}
impl StreamSink {
    fn flush_pending(&mut self) {
        if !self.pending.is_empty() {
            self.shared
                .enqueue(Chunk::Bytes(std::mem::take(&mut self.pending)));
        }
    }
    fn append(&mut self, payload: &[u8]) {
        self.pending
            .extend_from_slice(&(payload.len() as u64).to_le_bytes());
        self.pending.extend_from_slice(payload);
        // Flush at the chunk boundary, and also once the buffer alone reaches the
        // backpressure limit. Otherwise `backpressured()` (queued + pending >= limit) can
        // stay true forever when `limit < CHUNK` and the whole snapshot is smaller than
        // CHUNK: the executor would stop stepping and never flush `pending`, so the writer
        // would wait on the condition variable with an empty queue. Flushing makes room and
        // lets the writer signal progress.
        if self.pending.len() >= CHUNK || self.pending.len() >= self.limit.max(1) {
            self.flush_pending();
        }
    }
}
impl SnapshotSink for StreamSink {
    fn record(&mut self, record: Record) {
        self.record_raw(
            record.db,
            &record.key,
            ValueRef::Bytes(&record.value),
            record.expire,
        );
    }
    fn record_raw(&mut self, db: u32, key: &[u8], value: ValueRef<'_>, expire: Option<i64>) {
        // Once `finish` has run the sink is returned to the caller; a late `record_raw`
        // must not enqueue a chunk after `done` was set.
        if self.completed || self.failed() {
            return;
        }
        if self.db != Some(db) {
            let mut select = [0u8; 5];
            select[0] = 1;
            select[1..].copy_from_slice(&db.to_le_bytes());
            self.append(&select);
            self.db = Some(db);
        }
        let mut integer = [0u8; 20];
        let bytes = match &value {
            ValueRef::Bytes(v) => *v,
            ValueRef::Integer(n) => {
                let mut unsigned = n.unsigned_abs();
                let mut at = integer.len();
                loop {
                    at -= 1;
                    integer[at] = b'0' + (unsigned % 10) as u8;
                    unsigned /= 10;
                    if unsigned == 0 {
                        break;
                    }
                }
                if *n < 0 {
                    at -= 1;
                    integer[at] = b'-';
                }
                &integer[at..]
            }
            ValueRef::Moved(_) => &[],
        };
        let value_len = match &value {
            ValueRef::Moved(v) => v.len(),
            _ => bytes.len(),
        };
        let payload_len = 26usize + key.len() + value_len;
        let mut header = [0u8; 34];
        header[..8].copy_from_slice(&(payload_len as u64).to_le_bytes());
        header[8] = 2;
        header[9] = u8::from(expire.is_some());
        header[10..18].copy_from_slice(&expire.unwrap_or_default().to_le_bytes());
        header[18..26].copy_from_slice(&(key.len() as u64).to_le_bytes());
        header[26..34].copy_from_slice(&(value_len as u64).to_le_bytes());
        match value {
            ValueRef::Moved(raw) => {
                // Earlier records (including SELECTDB) must precede this separately queued SDS.
                self.flush_pending();
                let mut own_header = Vec::with_capacity(header.len() + key.len());
                own_header.extend_from_slice(&header);
                own_header.extend_from_slice(key);
                self.shared.enqueue(Chunk::Moved {
                    header: own_header,
                    value: raw,
                });
            }
            _ => {
                self.pending.extend_from_slice(&header);
                self.pending.extend_from_slice(key);
                self.pending.extend_from_slice(bytes);
                if self.pending.len() >= CHUNK || self.pending.len() >= self.limit.max(1) {
                    self.flush_pending();
                }
            }
        }
    }
    fn backpressured(&self) -> bool {
        self.shared.bytes.load(Ordering::Relaxed) + self.pending.len() >= self.limit
    }
    fn failed(&self) -> bool {
        self.shared.is_failed()
    }
    fn finish(&mut self, success: bool) {
        if self.completed {
            return;
        }
        if success {
            self.flush_pending();
        }
        self.shared.complete(success);
        self.completed = true;
    }
}
impl Drop for StreamSink {
    fn drop(&mut self) {
        self.finish(false);
    }
}

pub struct StreamHandle {
    shared: Arc<Shared>,
    thread: Option<JoinHandle<io::Result<()>>>,
}
impl StreamHandle {
    pub fn is_finished(&self) -> bool {
        self.thread.as_ref().is_some_and(JoinHandle::is_finished)
    }
    pub fn queued_bytes(&self) -> usize {
        self.shared.bytes.load(Ordering::Relaxed)
    }
    pub fn peak_bytes(&self) -> usize {
        self.shared.peak.load(Ordering::Relaxed)
    }
    /// Cheap flag the executor polls during traversal; true once the writer has recorded any
    /// write error or panicked.
    pub fn failed(&self) -> bool {
        self.shared.is_failed()
    }
    pub fn wait(mut self) -> io::Result<()> {
        let thread = self.thread.take().expect("writer thread");
        let mut outcome = thread
            .join()
            .map_err(|_| io::Error::other("snapshot writer panicked"))?;
        // If the writer exited on an error with chunks still queued, discharge them now so
        // the SnapshotBuffer account returns to baseline.
        if self.shared.is_failed() {
            self.shared.drain_remaining();
        }
        if let Some(error) = self.shared.take_error() {
            outcome = Err(io::Error::other(error));
        }
        outcome
    }
    /// Test-only: pause/resume the writer before it consumes queued chunks, so a test can
    /// deterministically build a non-empty queue.
    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    pub fn test_hold_writer(&self, hold: bool) {
        self.shared.lock_queue().hold = hold;
        self.shared.wake.notify_all();
    }
    /// Test-only: inject a writer failure while chunks are queued (a failing-I/O hook).
    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    pub fn test_fail_writer(&self) {
        {
            let mut queue = self.shared.lock_queue();
            queue.hold = false;
        }
        self.shared.fail("injected writer failure");
        self.shared.wake.notify_all();
    }
}
impl Drop for StreamHandle {
    fn drop(&mut self) {
        if let Some(thread) = self.thread.take() {
            if thread.is_finished() {
                let _ = thread.join();
            } else {
                // Do not block: the sink owner will finish/abort, which wakes the writer.
                // If the writer never resumes it is detached rather than deadlocking Drop.
                drop(thread);
            }
        }
        if self.shared.is_failed() {
            self.shared.drain_remaining();
        }
    }
}

/// Accounting slot for the writer thread, so its frees of queued chunks do not land in the
/// executor's slot 0.
const WRITER_SLOT: usize = 1;

/// Valkey writes `temp-<pid>.rdb` then renames it over the destination (rdb.c:1634-1654).
/// Here the temporary sibling is `<path>.tmp-<pid>-<counter>`. The counter makes it unique
/// per snapshot in this process, so a writer that is still finishing (e.g. after its handle
/// was dropped and detached) cannot share a temp file with the next snapshot on the same
/// path and corrupt it.
static TEMP_COUNTER: AtomicUsize = AtomicUsize::new(0);

/// Temp files of writers that are alive in this process. The start-up sweep must not delete
/// a live writer's temp (two writers on one path stay isolated; the server enforces at most
/// one live snapshot per path, which is P0-6's job).
static LIVE_TEMPS: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

fn temp_path_for(path: &Path) -> PathBuf {
    let n = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let mut name = path.as_os_str().to_os_string();
    name.push(format!(".tmp-{}-{}", std::process::id(), n));
    PathBuf::from(name)
}

/// The temp path the next [`writer`] call on `path` will use, without consuming the counter.
/// Test-only, so a test can plant a stale file exactly where the writer will look.
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub fn test_next_temp_path(path: impl AsRef<Path>) -> PathBuf {
    let n = TEMP_COUNTER.load(Ordering::Relaxed);
    let mut name = path.as_ref().as_os_str().to_os_string();
    name.push(format!(".tmp-{}-{}", std::process::id(), n));
    PathBuf::from(name)
}

fn sweep_impl(path: &Path, own_pid_only: bool, live: &[PathBuf]) {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let Some(stem) = path.file_name() else {
        return;
    };
    let stem = stem.to_string_lossy().into_owned();
    let own_prefix = format!("{stem}.tmp-{}-", std::process::id());
    if let Ok(entries) = std::fs::read_dir(parent) {
        for entry in entries.flatten() {
            let candidate = entry.path();
            let name = entry.file_name().to_string_lossy().into_owned();
            // Only our own temp naming scheme (`<stem>.tmp-<digits>-<digits>`): a bare
            // `.tmp-*` prefix would eat unrelated user files such as `dump.rdb.tmp-keep`.
            if !is_temp_name(&stem, &name) {
                continue;
            }
            // In `writer()` we only reclaim temps carrying our own pid, so a second process
            // on the same directory never loses its live temp.
            if own_pid_only && !name.starts_with(&own_prefix) {
                continue;
            }
            // A crash (or a restarted container reusing pid 1) leaves `<path>.tmp-*` files
            // that no live writer owns, so they are safe to remove.
            if !live.contains(&candidate) {
                let _ = remove_file(&candidate);
            }
        }
    }
}

/// True if `name` is `<stem>.tmp-<digits>-<digits>` (our temp-file naming scheme).
fn is_temp_name(stem: &str, name: &str) -> bool {
    let Some(rest) = name
        .strip_prefix(stem)
        .and_then(|r| r.strip_prefix(".tmp-"))
    else {
        return false;
    };
    let mut parts = rest.split('-');
    let (Some(pid), Some(counter), None) = (parts.next(), parts.next(), parts.next()) else {
        return false;
    };
    !pid.is_empty()
        && !counter.is_empty()
        && pid.bytes().all(|b| b.is_ascii_digit())
        && counter.bytes().all(|b| b.is_ascii_digit())
}

/// Create the temp file exclusively; on `AlreadyExists` (a stale file with the same
/// pid+counter, e.g. a constant container pid), remove it and retry once, like Valkey
/// truncating `temp-<pid>.rdb`.
fn create_temp_exclusive(temp: &Path) -> io::Result<File> {
    match File::options().write(true).create_new(true).open(temp) {
        Ok(file) => Ok(file),
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
            remove_file(temp)?;
            File::options().write(true).create_new(true).open(temp)
        }
        Err(e) => Err(e),
    }
}

/// Test-only: exercise the exclusive create + AlreadyExists retry directly, bypassing the
/// writer's own-pid sweep (which would otherwise remove the planted file first).
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub fn test_create_temp_exclusive(path: impl AsRef<Path>) -> io::Result<()> {
    let temp = path.as_ref().to_path_buf();
    let file = create_temp_exclusive(&temp)?;
    drop(file);
    Ok(())
}

/// Remove stale `<path>.tmp-<digits>-<digits>` siblings left behind by a crashed writer.
/// The server layer calls this at start-up; temps owned by a live writer in this process are
/// left alone.
pub fn sweep_stale_temp_files(path: impl AsRef<Path>) -> io::Result<()> {
    let live = LIVE_TEMPS.lock().unwrap_or_else(|e| e.into_inner()).clone();
    sweep_impl(path.as_ref(), false, &live);
    Ok(())
}

fn fsync_dir(file: &Path) -> io::Result<()> {
    // Miri does not model fsync on a directory (only on file-backed descriptors); the
    // durability barrier is a real-filesystem concern, so skip it there.
    #[cfg(miri)]
    {
        let _ = file;
        Ok(())
    }
    #[cfg(all(not(miri), unix))]
    {
        let dir = file
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        File::open(dir)?.sync_all()
    }
    #[cfg(all(not(miri), windows))]
    {
        let _ = file;
        Ok(())
    }
}

#[cfg(unix)]
fn replace_snapshot(temp: &Path, final_path: &Path) -> io::Result<()> {
    std::fs::rename(temp, final_path)
}

#[cfg(windows)]
fn replace_snapshot(temp: &Path, final_path: &Path) -> io::Result<()> {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Storage::FileSystem::{
        MOVEFILE_REPLACE_EXISTING, MOVEFILE_WRITE_THROUGH, MoveFileExW,
    };

    let temp: Vec<u16> = temp.as_os_str().encode_wide().chain(Some(0)).collect();
    let final_path: Vec<u16> = final_path
        .as_os_str()
        .encode_wide()
        .chain(Some(0))
        .collect();
    // SAFETY: both paths are NUL-terminated UTF-16 buffers that remain alive for the call.
    // MoveFileExW only reads these buffers and atomically replaces the destination.
    let moved = unsafe {
        MoveFileExW(
            temp.as_ptr(),
            final_path.as_ptr(),
            MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH,
        )
    };
    if moved == 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

pub fn writer(
    path: impl AsRef<Path>,
    limit: usize,
) -> io::Result<(Box<dyn SnapshotSink>, StreamHandle)> {
    writer_with_cap(path, limit, 512 * 1024 * 1024)
}

pub fn writer_with_cap(
    path: impl AsRef<Path>,
    limit: usize,
    hard_cap: usize,
) -> io::Result<(Box<dyn SnapshotSink>, StreamHandle)> {
    let final_path = path.as_ref().to_path_buf();
    let (temp, file) = {
        let mut live = LIVE_TEMPS.lock().unwrap_or_else(|e| e.into_inner());
        // Reclaim stale temps from our own crashed runs, then create this writer's temp under
        // the live-set lock, so a concurrent writer cannot be swept between its create and
        // its registration. A full sweep over every pid is the explicit start-up call.
        sweep_impl(&final_path, true, &live);
        let temp = temp_path_for(&final_path);
        let file = create_temp_exclusive(&temp)?;
        live.push(temp.clone());
        (temp, file)
    };
    let shared = Arc::new(Shared {
        queue: Mutex::new(Queue {
            chunks: VecDeque::new(),
            done: None,
            hold: false,
        }),
        wake: Condvar::new(),
        bytes: AtomicUsize::new(0),
        peak: AtomicUsize::new(0),
        error: Mutex::new(None),
        failed: std::sync::atomic::AtomicBool::new(false),
        hard_cap,
    });
    let writer_shared = shared.clone();
    let thread = std::thread::Builder::new()
        .name("snapshot-writer".into())
        .spawn(move || {
            alloc_acct::set_thread_slot(WRITER_SLOT);
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                write_loop(file, &temp, &final_path, &writer_shared)
            }))
            .unwrap_or_else(|_| {
                writer_shared.fail("snapshot writer panicked");
                Err(io::Error::other("snapshot writer panicked"))
            });
            if result.is_err() {
                // Never touch an existing complete dump at `final_path` on failure.
                let _ = remove_file(&temp);
            }
            // This temp is no longer a live writer's, so the start-up sweep may reclaim it.
            LIVE_TEMPS
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .retain(|p| p != &temp);
            result
        })?;
    Ok((
        Box::new(StreamSink {
            shared: shared.clone(),
            pending: Vec::new(),
            db: None,
            limit,
            completed: false,
        }),
        StreamHandle {
            shared,
            thread: Some(thread),
        },
    ))
}

fn write_loop(file: File, temp: &Path, final_path: &Path, shared: &Shared) -> io::Result<()> {
    let result = write_loop_inner(file, temp, final_path, shared);
    if let Err(e) = &result {
        shared.fail(e.to_string());
        // The writer has stopped with an error; free every chunk it never popped so the
        // SnapshotBuffer account returns to baseline (exactly once; the drain empties the
        // queue under the lock).
        shared.drain_remaining();
    }
    result
}

fn write_loop_inner(file: File, temp: &Path, final_path: &Path, shared: &Shared) -> io::Result<()> {
    let mut output = BufWriter::new(file);
    let mut crc = crc64(0, MAGIC);
    output.write_all(MAGIC)?;
    loop {
        let (chunk, done) = {
            let mut queue = shared.lock_queue();
            loop {
                if shared.is_failed() {
                    return Err(io::Error::other("snapshot writer failed"));
                }
                if !queue.hold && (!queue.chunks.is_empty() || queue.done.is_some()) {
                    break;
                }
                queue = shared.wake.wait(queue).unwrap_or_else(|e| e.into_inner());
            }
            (queue.chunks.pop_front(), queue.done)
        };
        if let Some(chunk) = chunk {
            let result = match &chunk {
                Chunk::Bytes(bytes) => output.write_all(bytes).map(|_| {
                    crc = crc64(crc, bytes);
                }),
                Chunk::Moved { header, value } => output
                    .write_all(header)
                    .and_then(|_| output.write_all(value.bytes()))
                    .map(|_| {
                        crc = crc64(crc, header);
                        crc = crc64(crc, value.bytes());
                    }),
            };
            let len = chunk.bytes();
            shared.bytes.fetch_sub(len, Ordering::Relaxed);
            discharge(Category::SnapshotBuffer, len);
            // Stop immediately on a write error; the executor sees `failed()` and aborts,
            // freeing anything still queued.
            result?;
            continue;
        }
        if let Some(success) = done {
            // A failure can be recorded after `done = Some(true)` was set: the hard cap can
            // trip while `StreamSink::finish(true)` flushes its last pending bytes, or the
            // writer can fail earlier while chunks were still queued. Never write the trailer
            // or rename over a good dump when failed.
            if !success || shared.is_failed() {
                drop(output);
                remove_file(temp)?;
                return Err(io::Error::other("snapshot aborted"));
            }
            output.write_all(&0u64.to_le_bytes())?;
            output.write_all(&crc64(crc, &0u64.to_le_bytes()).to_le_bytes())?;
            output.flush()?;
            // fsync the temporary file before the atomic rename; a failure here keeps the
            // previous dump intact.
            output.get_ref().sync_all()?;
            drop(output);
            replace_snapshot(temp, final_path)?;
            fsync_dir(final_path)?;
            return Ok(());
        }
    }
}

pub fn load(path: impl AsRef<Path>) -> io::Result<Vec<Record>> {
    let mut records = Vec::new();
    visit(path, |record| {
        records.push(record);
        Ok(())
    })?;
    Ok(records)
}

/// Decode one record at a time, so multi-GB snapshots can be checked without
/// holding another copy of the dataset in memory.
pub fn visit(
    path: impl AsRef<Path>,
    mut on_record: impl FnMut(Record) -> io::Result<()>,
) -> io::Result<()> {
    let mut reader = BufReader::new(File::open(path)?);
    let mut magic = [0; 8];
    reader.read_exact(&mut magic)?;
    if &magic != MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "bad snapshot magic",
        ));
    }
    let mut crc = crc64(0, MAGIC);
    let mut db = None;
    loop {
        let mut size = [0; 8];
        reader.read_exact(&mut size)?;
        crc = crc64(crc, &size);
        let len = u64::from_le_bytes(size);
        if len == 0 {
            let mut check = [0; 8];
            reader.read_exact(&mut check)?;
            if u64::from_le_bytes(check) != crc {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "CRC64 mismatch"));
            }
            if reader.read(&mut [0])? != 0 {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "trailing data"));
            }
            return Ok(());
        }
        if len > MAX_RECORD {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "oversize record",
            ));
        }
        let mut payload = vec![0; len as usize];
        reader.read_exact(&mut payload)?;
        crc = crc64(crc, &payload);
        match payload.first() {
            Some(1) if payload.len() == 5 => {
                db = Some(u32::from_le_bytes(payload[1..5].try_into().expect("size")))
            }
            Some(2) if payload.len() >= 26 => {
                let current_db = db.ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidData, "record before SELECTDB")
                })?;
                let expire = i64::from_le_bytes(payload[2..10].try_into().expect("size"));
                let klen = u64::from_le_bytes(payload[10..18].try_into().expect("size")) as usize;
                let vlen = u64::from_le_bytes(payload[18..26].try_into().expect("size")) as usize;
                if payload[1] > 1
                    || klen.checked_add(vlen).and_then(|n| n.checked_add(26)) != Some(payload.len())
                {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "invalid string record",
                    ));
                }
                on_record(Record {
                    db: current_db,
                    key: payload[26..26 + klen].to_vec(),
                    value: payload[26 + klen..].to_vec(),
                    expire: (payload[1] != 0).then_some(expire),
                })?;
            }
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "unknown snapshot record",
                ));
            }
        }
    }
}

pub type ExpectedState = BTreeMap<(u32, Vec<u8>), (Vec<u8>, Option<i64>)>;

pub fn verify_exact(records: &[Record], expected: &ExpectedState) -> Result<(), String> {
    let mut seen = BTreeMap::new();
    for record in records {
        let key = (record.db, record.key.clone());
        if seen
            .insert(key, (record.value.clone(), record.expire))
            .is_some()
        {
            return Err("duplicate key".into());
        }
    }
    if &seen != expected {
        return Err("snapshot differs from state at T".into());
    }
    Ok(())
}
