// Copyright (c) 2009-2012, Redis Ltd. All rights reserved.
// Copyright (c) 2024-present, Valkey contributors. All rights reserved.
// BSD-3-Clause; see the repository NOTICE and LICENSE.

mod arity;
mod loader;
mod manifest;

use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU64, Ordering};
use std::sync::mpsc;
use std::thread::JoinHandle;

use crate::Server;
use loader::{Load, load_append_only_files, strerror};
use manifest::{Entry, Manifest};

const EBADF: i32 = 9;
const EINVAL: i32 = 22;
const EIO: i32 = 5;
const ENOSPC: i32 = 28;
/// aof.c AOF_WRITE_LOG_ERROR_RATE: seconds between write-error log lines.
const AOF_WRITE_LOG_ERROR_RATE: i64 = 30;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum FsyncPolicy {
    Always,
    Everysec,
    No,
}

impl FsyncPolicy {
    pub(super) fn parse(value: &[u8]) -> Option<Self> {
        if value.eq_ignore_ascii_case(b"always") {
            Some(Self::Always)
        } else if value.eq_ignore_ascii_case(b"everysec") {
            Some(Self::Everysec)
        } else if value.eq_ignore_ascii_case(b"no") {
            Some(Self::No)
        } else {
            None
        }
    }
}

pub(super) struct Options {
    pub(super) dir: PathBuf,
    pub(super) dirname: String,
    pub(super) filename: String,
    pub(super) fsync: FsyncPolicy,
    pub(super) load_truncated: bool,
    /// Crash-campaign negative control only (cargo feature `negctl`): release
    /// replies before the fdatasync instead of after it.
    pub(super) barrier_disabled: bool,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            dir: std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")),
            dirname: "appendonlydir".into(),
            filename: "appendonly.aof".into(),
            fsync: FsyncPolicy::Everysec,
            load_truncated: true,
            barrier_disabled: false,
        }
    }
}

/// The write side of the INCR file. The real implementation is `File`; tests
/// substitute a fault-injecting one.
pub(super) trait AofFile: Send {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize>;
    fn set_len(&mut self, len: u64) -> io::Result<()>;
    fn sync_data(&self) -> io::Result<()>;
}

impl AofFile for File {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        Write::write(self, buf)
    }
    fn set_len(&mut self, len: u64) -> io::Result<()> {
        File::set_len(self, len)
    }
    fn sync_data(&self) -> io::Result<()> {
        File::sync_data(self)
    }
}

/// State shared with the background fsync thread (server.aof_bio_fsync_status,
/// aof_bio_fsync_errno, bioPendingJobsOfType(BIO_AOF_FSYNC) and
/// fsynced_reploff_pending).
struct Bio {
    fsync_failed: AtomicBool,
    fsync_errno: AtomicI32,
    pending: AtomicU64,
    synced: AtomicU64,
}

pub(super) struct Aof {
    file: Box<dyn AofFile>,
    buffer: Vec<u8>,
    selected_db: Option<u32>,
    base_size: u64,
    prior_incr_size: u64,
    /// server.aof_last_incr_size
    last_incr_size: u64,
    /// server.aof_last_incr_fsync_offset
    last_incr_fsync_offset: u64,
    /// server.aof_last_fsync (ms)
    last_fsync: i64,
    /// server.aof_flush_postponed_start (ms)
    flush_postponed_start: i64,
    delayed_fsync: u64,
    pub(super) last_write_ok: bool,
    last_write_errno: i32,
    last_write_error_log: i64,
    /// Stream offsets: bytes fed to the buffer / written to the file / made
    /// durable. Replies are tagged with `fed` and released when the durable
    /// offset reaches the tag (fsynced_reploff semantics).
    fed: u64,
    written: u64,
    policy: FsyncPolicy,
    bio: Arc<Bio>,
    jobs: Option<mpsc::Sender<u64>>,
    thread: Option<JoinHandle<()>>,
    barrier_disabled: bool,
}

impl Aof {
    pub(super) fn current_size(&self) -> u64 {
        self.base_size + self.prior_incr_size + self.last_incr_size
    }
    pub(super) fn base_size(&self) -> u64 {
        self.base_size
    }
    pub(super) fn pending_len(&self) -> usize {
        self.buffer.len()
    }
    pub(super) fn set_policy(&mut self, policy: FsyncPolicy) {
        self.policy = policy;
    }
    pub(super) fn delayed_fsync(&self) -> u64 {
        self.delayed_fsync
    }
    pub(super) fn pending_bio_fsync(&self) -> u64 {
        self.bio.pending.load(Ordering::Acquire)
    }
    /// INFO aof_last_write_status
    pub(super) fn last_write_status_ok(&self) -> bool {
        self.last_write_ok && !self.bio.fsync_failed.load(Ordering::Relaxed)
    }
    /// Offset a reply produced now depends on.
    pub(super) fn reply_tag(&self) -> u64 {
        self.fed
    }
    /// Highest tag that may be released to clients. Under `always` that is
    /// the durable offset; otherwise Valkey sends replies without waiting for
    /// the fsync, so everything fed so far is releasable.
    pub(super) fn release_offset(&self) -> u64 {
        if self.policy == FsyncPolicy::Always {
            self.bio.synced.load(Ordering::Acquire)
        } else {
            self.fed
        }
    }

    // port of valkey-9.1.2 server.c:writeCommandsDeniedByDiskError
    pub(super) fn disk_error(&mut self) -> Option<i32> {
        if !self.last_write_ok {
            return Some(self.last_write_errno);
        }
        if self.bio.fsync_failed.load(Ordering::Acquire) {
            self.last_write_errno = self.bio.fsync_errno.load(Ordering::Relaxed);
            return Some(self.last_write_errno);
        }
        None
    }

    // port of valkey-9.1.2 aof.c:aofLoadManifestFromDisk
    // port of valkey-9.1.2 aof.c:aofOpenIfNeededOnServerStart
    pub(super) fn open(options: &Options, server: &mut Server) -> io::Result<Self> {
        for name in [&options.dirname, &options.filename] {
            if name.is_empty() || name == "." || name == ".." || name.contains(['/', '\\']) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "AOF name must be a basename",
                ));
            }
        }
        let directory = options.dir.join(&options.dirname);
        let manifest_path = directory.join(format!("{}.manifest", options.filename));
        let manifest = if manifest_path.exists() {
            let text = fs::read(&manifest_path).inspect_err(|error| {
                eprintln!(
                    "Fatal error: can't open the AOF manifest file {} for reading: {}",
                    manifest_path.display(),
                    strerror(error)
                );
            })?;
            Manifest::parse(&String::from_utf8_lossy(&text)).map_err(|error| {
                error.log();
                io::Error::new(io::ErrorKind::InvalidData, error.message)
            })?
        } else {
            Manifest::default()
        };
        let manifest = if manifest.base.is_none() && manifest.incr.is_empty() {
            if options.dir.join(&options.filename).exists() {
                return Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    "legacy single-file AOF upgrade is outside P0",
                ));
            }
            fs::create_dir_all(&directory)?;
            // Valkey creates an AOF-format BASE for an empty data set, then INCR.
            let base = format!("{}.1.base.aof", options.filename);
            let incr = format!("{}.1.incr.aof", options.filename);
            let base_file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(directory.join(&base))?;
            base_file.sync_all()?;
            let incr_file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(directory.join(&incr))?;
            incr_file.sync_all()?;
            let manifest = Manifest {
                base: Some(Entry {
                    name: base,
                    seq: 1,
                    kind: 'b',
                }),
                incr: vec![Entry {
                    name: incr,
                    seq: 1,
                    kind: 'i',
                }],
                history: Vec::new(),
            };
            persist_manifest(&directory, &options.filename, &manifest)?;
            manifest
        } else {
            let status =
                load_append_only_files(&directory, &manifest, options.load_truncated, server);
            if matches!(status, Load::Failed | Load::OpenErr) {
                return Err(io::Error::other("failed to load the append only file"));
            }
            if manifest.incr.is_empty() {
                let mut manifest = manifest;
                let incr = format!("{}.1.incr.aof", options.filename);
                let file = OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(directory.join(&incr))?;
                file.sync_all()?;
                manifest.incr.push(Entry {
                    name: incr,
                    seq: 1,
                    kind: 'i',
                });
                persist_manifest(&directory, &options.filename, &manifest)?;
                manifest
            } else {
                manifest
            }
        };
        let incr = manifest.incr.last().ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidData, "manifest has no INCR file")
        })?;
        let file = OpenOptions::new()
            .append(true)
            .open(directory.join(&incr.name))?;
        let size = file.metadata()?.len();
        let base_size = manifest.base.as_ref().map_or(Ok(0), |e| {
            fs::metadata(directory.join(&e.name)).map(|m| m.len())
        })?;
        let prior_incr_size = manifest.incr[..manifest.incr.len() - 1]
            .iter()
            .try_fold(0u64, |total, entry| {
                fs::metadata(directory.join(&entry.name)).map(|m| total + m.len())
            })?;
        let bio = Arc::new(Bio {
            fsync_failed: AtomicBool::new(false),
            fsync_errno: AtomicI32::new(0),
            pending: AtomicU64::new(0),
            synced: AtomicU64::new(0),
        });
        let (jobs, thread) = spawn_bio_fsync(file.try_clone()?, Arc::clone(&bio));
        Ok(Self {
            file: Box::new(file),
            buffer: Vec::new(),
            selected_db: None,
            base_size,
            prior_incr_size,
            last_incr_size: size,
            last_incr_fsync_offset: size,
            last_fsync: crate::unix_ms(),
            flush_postponed_start: 0,
            delayed_fsync: 0,
            last_write_ok: true,
            last_write_errno: 0,
            last_write_error_log: 0,
            fed: 0,
            written: 0,
            policy: options.fsync,
            bio,
            jobs: Some(jobs),
            thread: Some(thread),
            barrier_disabled: options.barrier_disabled,
        })
    }

    // port of valkey-9.1.2 aof.c:feedAppendOnlyFile
    pub(super) fn feed(&mut self, db: Option<u32>, command: &[Vec<u8>]) {
        let before = self.buffer.len();
        if let Some(db) = db
            && self.selected_db != Some(db)
        {
            cat_append_only_generic_command(
                &mut self.buffer,
                &[b"SELECT".to_vec(), db.to_string().into_bytes()],
            );
            self.selected_db = Some(db);
        }
        cat_append_only_generic_command(&mut self.buffer, command);
        self.fed += (self.buffer.len() - before) as u64;
    }

    // port of valkey-9.1.2 aof.c:flushAppendOnlyFile
    pub(super) fn flush(&mut self, force: bool, now: i64) {
        let mut sync_in_progress = false;
        if self.buffer.is_empty() {
            // Check if we need to do fsync even the aof buffer is empty.
            let mut try_fsync = false;
            if self.policy == FsyncPolicy::Everysec
                && self.last_incr_fsync_offset != self.last_incr_size
                && now - self.last_fsync >= 1000
            {
                sync_in_progress = self.fsync_in_progress();
                try_fsync = !sync_in_progress;
            } else if self.policy == FsyncPolicy::Always
                && self.last_incr_fsync_offset != self.last_incr_size
            {
                try_fsync = true;
            }
            if try_fsync {
                return self.try_fsync(now, sync_in_progress);
            }
            // All data is fsync'd already: update the durable offset.
            if !sync_in_progress && self.policy != FsyncPolicy::No {
                self.bio.synced.fetch_max(self.written, Ordering::AcqRel);
            }
            return;
        }

        if self.policy == FsyncPolicy::Everysec {
            sync_in_progress = self.fsync_in_progress();
        }
        if self.policy == FsyncPolicy::Everysec && !force && sync_in_progress {
            // With this append fsync policy we do background fsyncing. If the
            // fsync is still in progress we can try to delay the write for a
            // couple of seconds.
            if self.flush_postponed_start == 0 {
                // No previous write postponing, remember that we are
                // postponing the flush and return.
                self.flush_postponed_start = now;
                return;
            } else if now - self.flush_postponed_start < 2000 {
                // We were already waiting for fsync to finish, but for less
                // than two seconds this is still ok. Postpone again.
                return;
            }
            // Otherwise fall through, and go write since we can't wait over
            // two seconds.
            self.delayed_fsync += 1;
            eprintln!(
                "Asynchronous AOF fsync is taking too long (disk is busy?). Writing the AOF buffer without waiting for fsync to complete, this may slow down the server."
            );
        }

        let expected = self.buffer.len();
        let (mut nwritten, errno) = aof_write(self.file.as_mut(), &self.buffer);
        // We performed the write so reset the postponed flush sentinel to zero.
        self.flush_postponed_start = 0;

        if nwritten != expected as isize {
            let seconds = now / 1000;
            let can_log = seconds - self.last_write_error_log > AOF_WRITE_LOG_ERROR_RATE;
            if can_log {
                self.last_write_error_log = seconds;
            }
            // Log the AOF write error and record the error code.
            if nwritten == -1 {
                if can_log {
                    eprintln!(
                        "Error writing to the AOF file: {}",
                        strerror(&io::Error::from_raw_os_error(errno))
                    );
                }
                self.last_write_errno = errno;
            } else {
                if can_log {
                    eprintln!(
                        "Short write while writing to the AOF file: (nwritten={nwritten}, expected={expected})"
                    );
                }
                match self.file.set_len(self.last_incr_size) {
                    Err(error) => {
                        if can_log {
                            eprintln!(
                                "Could not remove short write from the append-only file. The server may refuse to load the AOF the next time it starts.  ftruncate: {}",
                                strerror(&error)
                            );
                        }
                    }
                    // If the ftruncate() succeeded we can set nwritten to -1
                    // since there is no longer partial data into the AOF.
                    Ok(()) => nwritten = -1,
                }
                self.last_write_errno = ENOSPC;
            }
            // Handle the AOF write error.
            if self.policy == FsyncPolicy::Always {
                // We can't recover when the fsync policy is ALWAYS since the
                // reply for the client is already in the output buffers.
                eprintln!(
                    "Can't recover from AOF write error when the AOF fsync policy is 'always'. Exiting..."
                );
                std::process::exit(1);
            }
            // Recover from failed write leaving data into the buffer. However
            // set an error to stop accepting writes as long as the error
            // condition is not cleared.
            self.last_write_ok = false;
            // Trim the buffer if there was a partial write, and there was no
            // way to undo it with ftruncate(2).
            if nwritten > 0 {
                self.last_incr_size += nwritten as u64;
                self.written += nwritten as u64;
                self.buffer.drain(..nwritten as usize);
            }
            return; // We'll try again on the next call...
        }
        // Successful write(2). If AOF was in error state, restore the OK state
        // and log the event.
        if !self.last_write_ok {
            eprintln!("AOF write error looks solved. The server can write again.");
            self.last_write_ok = true;
        }
        self.last_incr_size += expected as u64;
        self.written += expected as u64;
        // Re-use the buffer when it is small enough.
        if self.buffer.capacity() < 4000 {
            self.buffer.clear();
        } else {
            self.buffer = Vec::new();
        }
        self.try_fsync(now, sync_in_progress);
    }

    // The try_fsync label of aof.c:flushAppendOnlyFile
    fn try_fsync(&mut self, now: i64, sync_in_progress: bool) {
        if self.policy == FsyncPolicy::Always {
            if self.barrier_disabled {
                // Negative control: replies are released without waiting; the
                // fdatasync runs on the background thread (one at a time).
                if !self.fsync_in_progress() {
                    self.bio.pending.fetch_add(1, Ordering::AcqRel);
                    if let Some(jobs) = &self.jobs {
                        let _ = jobs.send(self.written);
                    }
                }
                self.last_incr_fsync_offset = self.last_incr_size;
                self.last_fsync = now;
                self.bio.synced.store(self.written, Ordering::Release);
                return;
            } else if let Err(error) = self.file.sync_data() {
                eprintln!(
                    "Can't persist AOF for fsync error when the AOF fsync policy is 'always': {}. Exiting...",
                    strerror(&error)
                );
                std::process::exit(1);
            }
            self.last_incr_fsync_offset = self.last_incr_size;
            self.last_fsync = now;
            self.bio.synced.store(self.written, Ordering::Release);
        } else if self.policy == FsyncPolicy::Everysec && now - self.last_fsync >= 1000 {
            if !sync_in_progress {
                self.bio.pending.fetch_add(1, Ordering::AcqRel);
                if let Some(jobs) = &self.jobs {
                    let _ = jobs.send(self.written);
                }
                self.last_incr_fsync_offset = self.last_incr_size;
            }
            self.last_fsync = now;
        }
    }

    // port of valkey-9.1.2 aof.c:aofFsyncInProgress
    fn fsync_in_progress(&self) -> bool {
        self.bio.pending.load(Ordering::Acquire) != 0
    }

    // port of valkey-9.1.2 server.c:prepareForShutdown
    pub(super) fn shutdown(&mut self, now: i64) {
        eprintln!("Calling fsync() on the AOF file.");
        self.flush(true, now);
        if let Err(error) = self.file.sync_data() {
            eprintln!("Fail to fsync the AOF file: {}.", strerror(&error));
        }
        self.jobs = None;
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }

    #[cfg(test)]
    fn replace_file(&mut self, file: Box<dyn AofFile>) {
        self.file = file;
    }
}

/// (is_write, arity_ok) lookup for a client command via the generated
/// command table; None for unknown commands/subcommands or bad arity.
pub(super) fn command_flags(argv: &[Vec<u8>]) -> Option<bool> {
    loader::lookup(argv).map(|(_, write)| write)
}

pub(super) fn command_is_write(full_name: &str) -> bool {
    loader::command_is_write(full_name)
}

pub(super) fn strerror_code(errno: i32) -> String {
    strerror(&io::Error::from_raw_os_error(errno))
}

// port of valkey-9.1.2 aof.c:aofWrite
fn aof_write(file: &mut dyn AofFile, mut buf: &[u8]) -> (isize, i32) {
    let mut total = 0isize;
    while !buf.is_empty() {
        match file.write(buf) {
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => {
                let errno = error.raw_os_error().unwrap_or(EIO);
                return (if total != 0 { total } else { -1 }, errno);
            }
            Ok(0) => return (if total != 0 { total } else { -1 }, EIO),
            Ok(n) => {
                buf = &buf[n..];
                total += n as isize;
            }
        }
    }
    (total, 0)
}

// port of valkey-9.1.2 aof.c:catAppendOnlyGenericCommand
fn cat_append_only_generic_command(destination: &mut Vec<u8>, argv: &[Vec<u8>]) {
    let mut digits = itoa_buf();
    destination.push(b'*');
    destination.extend_from_slice(digits.format(argv.len()));
    destination.extend_from_slice(b"\r\n");
    for arg in argv {
        destination.push(b'$');
        destination.extend_from_slice(digits.format(arg.len()));
        destination.extend_from_slice(b"\r\n");
        destination.extend_from_slice(arg);
        destination.extend_from_slice(b"\r\n");
    }
}

struct Digits([u8; 20], usize);
fn itoa_buf() -> Digits {
    Digits([0; 20], 0)
}
impl Digits {
    fn format(&mut self, mut value: usize) -> &[u8] {
        let mut index = self.0.len();
        loop {
            index -= 1;
            self.0[index] = b'0' + (value % 10) as u8;
            value /= 10;
            if value == 0 {
                break;
            }
        }
        self.1 = index;
        &self.0[index..]
    }
}

// redesign of valkey-9.1.2 bio.c:bioProcessBackgroundJobs: one Rust thread
// runs the BIO_AOF_FSYNC jobs; no fork/COW rewrite is used in P0.
fn spawn_bio_fsync(file: File, bio: Arc<Bio>) -> (mpsc::Sender<u64>, JoinHandle<()>) {
    let (jobs, queue) = mpsc::channel::<u64>();
    let handle = std::thread::Builder::new()
        .name("bio_aof_fsync".into())
        .spawn(move || {
            for offset in queue {
                match file.sync_data() {
                    // The fd may be closed by the main thread; ignore EBADF
                    // and EINVAL because the aof fsync did not really fail.
                    Err(error) if !matches!(error.raw_os_error(), Some(EBADF) | Some(EINVAL)) => {
                        let last_failed = bio.fsync_failed.load(Ordering::Relaxed);
                        bio.fsync_errno
                            .store(error.raw_os_error().unwrap_or(EIO), Ordering::Relaxed);
                        bio.fsync_failed.store(true, Ordering::Release);
                        if !last_failed {
                            eprintln!("Fail to fsync the AOF file: {}", strerror(&error));
                        }
                    }
                    _ => {
                        bio.fsync_failed.store(false, Ordering::Relaxed);
                        bio.synced.fetch_max(offset, Ordering::AcqRel);
                    }
                }
                bio.pending.fetch_sub(1, Ordering::AcqRel);
            }
        })
        .expect("spawn bio_aof_fsync");
    (jobs, handle)
}

// port of valkey-9.1.2 aof.c:writeAofManifestFile
fn persist_manifest(directory: &Path, filename: &str, manifest: &Manifest) -> io::Result<()> {
    let temp = directory.join(format!("temp-{filename}.manifest"));
    let destination = directory.join(format!("{filename}.manifest"));
    let mut file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&temp)?;
    file.write_all(manifest.encode().as_bytes())?;
    file.sync_all()?;
    drop(file);
    platform::durable_replace(&temp, &destination)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::array;
    use std::sync::atomic::AtomicUsize;
    static NEXT: AtomicUsize = AtomicUsize::new(0);

    fn options() -> Options {
        Options {
            dir: std::env::var_os("CARGO_TARGET_DIR")
                .map_or_else(std::env::temp_dir, PathBuf::from)
                .join("aof-tests")
                .join(format!(
                    "{}-{}",
                    std::process::id(),
                    NEXT.fetch_add(1, Ordering::Relaxed)
                )),
            fsync: FsyncPolicy::Always,
            ..Options::default()
        }
    }

    fn set_read_only(path: &Path) -> fs::Permissions {
        let original = fs::metadata(path).unwrap().permissions();
        let mut read_only = original.clone();
        read_only.set_readonly(true);
        fs::set_permissions(path, read_only).unwrap();
        original
    }

    #[test]
    fn manifest_roundtrips_base_history_and_incr_in_valkey_order() {
        let manifest = Manifest {
            base: Some(Entry {
                name: "appendonly.aof.2.base.aof".into(),
                seq: 2,
                kind: 'b',
            }),
            history: vec![Entry {
                name: "appendonly.aof.1.incr.aof".into(),
                seq: 1,
                kind: 'h',
            }],
            incr: vec![Entry {
                name: "appendonly.aof.2.incr.aof".into(),
                seq: 2,
                kind: 'i',
            }],
        };
        let expected = "file appendonly.aof.2.base.aof seq 2 type b\nfile appendonly.aof.1.incr.aof seq 1 type h\nfile appendonly.aof.2.incr.aof seq 2 type i\n";
        assert_eq!(manifest.encode(), expected);
        assert_eq!(Manifest::parse(expected).unwrap(), manifest);
    }

    #[test]
    fn manifest_rejects_non_monotonic_increments_and_paths() {
        assert!(Manifest::parse("file x seq 2 type i\nfile y seq 1 type i\n").is_err());
        assert!(Manifest::parse("file ../x seq 1 type i\n").is_err());
    }

    #[test]
    fn manifest_quotes_filename_with_spaces() {
        let manifest = Manifest {
            base: Some(Entry {
                name: "append only.1.base.aof".into(),
                seq: 1,
                kind: 'b',
            }),
            ..Manifest::default()
        };
        let text = "file \"append only.1.base.aof\" seq 1 type b\n";
        assert_eq!(manifest.encode(), text);
        assert_eq!(Manifest::parse(text).unwrap(), manifest);
    }

    #[test]
    fn empty_start_creates_base_manifest_and_append_only_increment() {
        let options = options();
        let mut server = Server::new();
        let mut aof = Aof::open(&options, &mut server).unwrap();
        let directory = options.dir.join(&options.dirname);
        assert_eq!(
            fs::read_to_string(directory.join("appendonly.aof.manifest")).unwrap(),
            "file appendonly.aof.1.base.aof seq 1 type b\nfile appendonly.aof.1.incr.aof seq 1 type i\n"
        );
        aof.feed(Some(1), &[b"SET".to_vec(), b"k".to_vec(), b"v".to_vec()]);
        assert_eq!(aof.current_size(), 0);
        assert!(aof.pending_len() > 0);
        aof.flush(false, 10_000);
        let increment = fs::read(directory.join("appendonly.aof.1.incr.aof")).unwrap();
        assert_eq!(aof.current_size(), increment.len() as u64);
        assert_eq!(
            increment,
            [
                array(&[b"SELECT".to_vec(), b"1".to_vec()]),
                array(&[b"SET".to_vec(), b"k".to_vec(), b"v".to_vec()])
            ]
            .concat()
        );
        fs::remove_dir_all(options.dir).unwrap();
    }

    #[test]
    fn handler_error_replies_do_not_fail_loading() {
        let options = options();
        let mut writer = Server::new();
        let mut aof = Aof::open(&options, &mut writer).unwrap();
        aof.feed(
            Some(0),
            &[b"RENAME".to_vec(), b"nokey".to_vec(), b"x".to_vec()],
        );
        aof.feed(Some(0), &[b"SET".to_vec(), b"k".to_vec(), b"v".to_vec()]);
        aof.flush(false, 10_000);
        drop(aof);
        let mut restored = Server::new();
        let _aof = Aof::open(&options, &mut restored).unwrap();
        assert_eq!(restored.store.db(0).unwrap().get(b"k"), Some(b"v".to_vec()));
        fs::remove_dir_all(options.dir).unwrap();
    }

    fn cmd(parts: &[&str]) -> Vec<Vec<u8>> {
        parts.iter().map(|p| p.as_bytes().to_vec()).collect()
    }

    fn write_incr(options: &Options, commands: &[Vec<Vec<u8>>]) {
        let mut writer = Server::new();
        let mut aof = Aof::open(options, &mut writer).unwrap();
        for command in commands {
            aof.feed(Some(0), command);
        }
        aof.flush(false, 10_000);
    }

    // C1 (review): aof.c loads with server.loading set; db.c:expireIfNeeded and
    // t_string.c/expire.c:checkAlreadyExpired must not delete anything then.
    #[test]
    fn loading_never_expires_keys_or_applies_past_deadlines() {
        let options = options();
        write_incr(
            &options,
            &[
                cmd(&["SET", "k", "1", "PXAT", "1000"]),
                cmd(&["INCR", "k"]),
                cmd(&["SET", "m", "x"]),
                cmd(&["PEXPIREAT", "m", "1000"]),
                cmd(&["SET", "g", "x"]),
                cmd(&["GETEX", "g", "PXAT", "1000"]),
                cmd(&["SET", "s", "x", "PX", "5000"]),
            ],
        );
        let mut restored = Server::new();
        let _aof = Aof::open(&options, &mut restored).unwrap();
        assert!(!restored.loading);
        let db = restored.store.db(0).unwrap();
        assert_eq!(db.get(b"k"), Some(b"2".to_vec()));
        assert_eq!(db.expire(b"k"), Some(1000));
        assert_eq!(db.get(b"m"), Some(b"x".to_vec()));
        assert_eq!(db.expire(b"m"), Some(1000));
        assert_eq!(db.get(b"g"), Some(b"x".to_vec()));
        assert_eq!(db.expire(b"g"), Some(1000));
        fs::remove_dir_all(options.dir).unwrap();
    }

    #[test]
    fn expiry_resumes_after_loading() {
        let mut server = Server::new();
        server.store.db(0).unwrap().set(b"k", b"1", Some(1000));
        server.now_ms = 2000;
        server.loading = true;
        assert!(!server.expire_if_needed(0, b"k"));
        server.expire_cycle(true);
        assert_eq!(server.store.db(0).unwrap().get(b"k"), Some(b"1".to_vec()));
        server.loading = false;
        assert!(server.expire_if_needed(0, b"k"));
        assert_eq!(server.store.db(0).unwrap().get(b"k"), None);
    }

    #[test]
    fn truncated_increment_replays_valid_commands_and_logs_tail() {
        let options = options();
        let mut writer = Server::new();
        let mut aof = Aof::open(&options, &mut writer).unwrap();
        aof.feed(Some(2), &[b"SET".to_vec(), b"k".to_vec(), b"v".to_vec()]);
        aof.flush(false, 10_000);
        drop(aof);
        let path = options
            .dir
            .join(&options.dirname)
            .join("appendonly.aof.1.incr.aof");
        let before = fs::metadata(&path).unwrap().len();
        OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$")
            .unwrap();
        let mut restored = Server::new();
        let _aof = Aof::open(&options, &mut restored).unwrap();
        assert_eq!(restored.store.db(2).unwrap().get(b"k"), Some(b"v".to_vec()));
        assert_eq!(fs::metadata(&path).unwrap().len(), before);
        fs::remove_dir_all(options.dir).unwrap();
    }

    // ---------------------------------------------------------------------
    // Round 2 (review fixes)
    // ---------------------------------------------------------------------

    fn incr_path(options: &Options) -> PathBuf {
        options
            .dir
            .join(&options.dirname)
            .join("appendonly.aof.1.incr.aof")
    }

    fn append_raw(options: &Options, bytes: &[u8]) {
        OpenOptions::new()
            .append(true)
            .open(incr_path(options))
            .unwrap()
            .write_all(bytes)
            .unwrap();
    }

    fn execute_line(server: &mut Server, client: &mut crate::Client, parts: &[&str]) -> Vec<u8> {
        server.process_command(client, resp::Command(cmd(parts)))
    }

    // M2: queue a write while the AOF is healthy, inject the write error,
    // then EXEC. The abort reason must be the disk error (mstate held the
    // queued WRITE), and the transaction state must be cleared.
    #[test]
    fn disk_error_exec_sees_queued_write_flags() {
        let (mut server, aof, _disk, _room, _options) =
            faulty(FsyncPolicy::Everysec, Some(0), usize::MAX, true);
        server.aof = Some(aof);
        let mut client = loader::create_aof_client().unwrap();
        client.id = 7;
        assert_eq!(
            execute_line(&mut server, &mut client, &["SET", "a", "1"]),
            b"+OK\r\n"
        );
        assert_eq!(
            execute_line(&mut server, &mut client, &["MULTI"]),
            b"+OK\r\n"
        );
        assert_eq!(
            execute_line(&mut server, &mut client, &["SET", "b", "1"]),
            b"+QUEUED\r\n"
        );
        assert_ne!(client.mstate_flags & crate::command_flags::CMD_WRITE, 0);
        // Inject the write error without touching the transaction.
        server.durability();
        let aborted = execute_line(&mut server, &mut client, &["EXEC"]);
        assert!(
            aborted.starts_with(
                b"-EXECABORT Transaction discarded because of: MISCONF Errors writing to the AOF file: "
            ),
            "{aborted:?}"
        );
        assert!(client.transaction.is_none());
        assert_eq!(client.mstate_flags, 0);
        // Negative control: a read-only transaction still executes.
        assert_eq!(
            execute_line(&mut server, &mut client, &["MULTI"]),
            b"+OK\r\n"
        );
        assert_eq!(
            execute_line(&mut server, &mut client, &["GET", "a"]),
            b"+QUEUED\r\n"
        );
        assert_eq!(
            execute_line(&mut server, &mut client, &["EXEC"]),
            b"*1\r\n$1\r\n1\r\n"
        );
    }

    // H-1: a dirty transaction under an AOF write error. Delta #2 (M-1) has
    // reset the MULTI state (count = 0, flags = 0), so EXEC must abort for
    // the previous queue-time error, not MISCONF.
    #[test]
    fn disk_error_exec_after_queue_error_reports_previous_errors() {
        let (mut server, aof, _disk, _room, _options) =
            faulty(FsyncPolicy::Everysec, Some(0), usize::MAX, true);
        server.aof = Some(aof);
        let mut client = loader::create_aof_client().unwrap();
        client.id = 7;
        assert_eq!(
            execute_line(&mut server, &mut client, &["SET", "a", "1"]),
            b"+OK\r\n"
        );
        assert_eq!(
            execute_line(&mut server, &mut client, &["MULTI"]),
            b"+OK\r\n"
        );
        assert_eq!(
            execute_line(&mut server, &mut client, &["SET", "b", "1"]),
            b"+QUEUED\r\n"
        );
        assert!(!execute_line(&mut server, &mut client, &["BOGUSCMD"]).is_empty());
        assert!(client.transaction_dirty);
        assert_eq!(client.mstate_flags, 0);
        // Inject the write error without touching the transaction.
        server.durability();
        let aborted = execute_line(&mut server, &mut client, &["EXEC"]);
        assert!(
            aborted.starts_with(b"-EXECABORT Transaction discarded because of previous errors."),
            "{aborted:?}"
        );
        assert!(client.transaction.is_none());
        assert_eq!(client.mstate_flags, 0);
    }

    // L-1: a CAS-dirty EXEC under an AOF write error. Valkey cleared the
    // MULTI state at touch time, so EXEC is read-only and falls through to
    // the null array; main denies it with EXECABORT MISCONF. 1a keeps the
    // queued commands (the toucher cannot reach the queue), so the EXEC's
    // write-ness is cleared at the disk-error check instead.
    #[test]
    fn disk_error_exec_after_cas_dirty_returns_null_array() {
        let (mut server, aof, _disk, _room, _options) =
            faulty(FsyncPolicy::Everysec, Some(0), usize::MAX, true);
        server.aof = Some(aof);
        let mut client = loader::create_aof_client().unwrap();
        client.id = 7;
        let mut other = loader::create_aof_client().unwrap();
        other.id = 8;
        assert_eq!(
            execute_line(&mut server, &mut client, &["WATCH", "k"]),
            b"+OK\r\n"
        );
        assert_eq!(
            execute_line(&mut server, &mut client, &["MULTI"]),
            b"+OK\r\n"
        );
        assert_eq!(
            execute_line(&mut server, &mut client, &["SET", "b", "1"]),
            b"+QUEUED\r\n"
        );
        // The touch dirties the CAS after the write was queued.
        assert_eq!(
            execute_line(&mut server, &mut other, &["SET", "k", "v"]),
            b"+OK\r\n"
        );
        assert!(server.watch_dirty_flag(&client));
        // A write queued after the CAS went dirty is dropped (+QUEUED kept),
        // while the pre-touch write and its flags stay.
        assert_eq!(
            execute_line(&mut server, &mut client, &["SET", "c", "1"]),
            b"+QUEUED\r\n"
        );
        assert_eq!(client.transaction.as_ref().map(Vec::len), Some(1));
        assert_ne!(client.mstate_flags & crate::command_flags::CMD_WRITE, 0);
        // Inject the write error without touching the transaction.
        server.durability();
        assert_eq!(
            execute_line(&mut server, &mut client, &["EXEC"]),
            b"*-1\r\n"
        );
    }

    // L-3 (delta-3): the disk-error EXEC abort unwatches, like Valkey's
    // execCommandAbort → discardTransaction. Main kept the watch here.
    #[test]
    fn disk_error_exec_abort_unwatches() {
        let (mut server, aof, _disk, _room, _options) =
            faulty(FsyncPolicy::Everysec, Some(0), usize::MAX, true);
        server.aof = Some(aof);
        let mut client = loader::create_aof_client().unwrap();
        client.id = 7;
        // A propagated top-level write, so durability() below attempts a real
        // flush against the faulty file and latches the error.
        assert_eq!(
            execute_line(&mut server, &mut client, &["SET", "a", "1"]),
            b"+OK\r\n"
        );
        assert_eq!(
            execute_line(&mut server, &mut client, &["WATCH", "k"]),
            b"+OK\r\n"
        );
        assert_eq!(server.watching_clients(), 1);
        assert_eq!(
            execute_line(&mut server, &mut client, &["MULTI"]),
            b"+OK\r\n"
        );
        assert_eq!(
            execute_line(&mut server, &mut client, &["SET", "b", "1"]),
            b"+QUEUED\r\n"
        );
        // Inject the write error without touching the transaction.
        server.durability();
        let aborted = execute_line(&mut server, &mut client, &["EXEC"]);
        assert!(
            aborted.starts_with(
                b"-EXECABORT Transaction discarded because of: MISCONF Errors writing to the AOF file: "
            ),
            "{aborted:?}"
        );
        assert_eq!(server.watching_clients(), 0);
        assert!(!server.watch_dirty_flag(&client));
    }

    // H1: the loader must accept every argc the server itself accepts and
    // writes (networking.c allows INT_MAX; aof.c has no cap of its own).
    #[test]
    fn loader_accepts_mset_with_500001_pairs() {
        let options = options();
        let mut writer = Server::new();
        let mut aof = Aof::open(&options, &mut writer).unwrap();
        let mut mset = vec![b"MSET".to_vec()];
        for i in 0..=500_000 {
            mset.push(format!("k{i}").into_bytes());
            mset.push(b"v".to_vec());
        }
        assert_eq!(mset.len(), 1_000_003);
        aof.feed(Some(0), &mset);
        aof.flush(false, 10_000);
        drop(aof);
        let mut restored = Server::new();
        let _aof = Aof::open(&options, &mut restored).unwrap();
        assert_eq!(restored.store.db(0).unwrap().len(), 500_001);
        fs::remove_dir_all(options.dir).unwrap();
    }

    // H2 (review case): `*3 \n` is a well-formed header for fgets+atoi.
    #[test]
    fn header_without_cr_is_not_a_truncated_tail() {
        let options = options();
        write_incr(
            &options,
            &[
                cmd(&["SET", "a", "1"]),
                cmd(&["SET", "b", "1"]),
                cmd(&["SET", "c", "1"]),
            ],
        );
        let path = incr_path(&options);
        let mut raw = fs::read(&path).unwrap();
        let second = raw
            .windows(4)
            .enumerate()
            .filter(|(_, w)| *w == b"*3\r\n")
            .nth(1)
            .unwrap()
            .0;
        raw.splice(second..second + 4, b"*3 \n".iter().copied());
        fs::write(&path, &raw).unwrap();
        let before = fs::metadata(&path).unwrap().len();
        let mut restored = Server::new();
        let _aof = Aof::open(&options, &mut restored).unwrap();
        for key in [b"a", b"b", b"c"] {
            assert!(restored.store.db(0).unwrap().get(key).is_some());
        }
        assert_eq!(fs::metadata(&path).unwrap().len(), before);
        fs::remove_dir_all(options.dir).unwrap();
    }

    #[test]
    fn corrupt_middle_is_fatal_and_never_truncates_the_file() {
        let options = options();
        write_incr(&options, &[cmd(&["SET", "a", "1"])]);
        append_raw(&options, b"garbage\r\n");
        write_tail_command(&options, "b");
        let path = incr_path(&options);
        let before = fs::read(&path).unwrap();
        let mut restored = Server::new();
        assert!(Aof::open(&options, &mut restored).is_err());
        assert_eq!(fs::read(&path).unwrap(), before);
        fs::remove_dir_all(options.dir).unwrap();
    }

    fn write_tail_command(options: &Options, key: &str) {
        append_raw(
            options,
            format!("*3\r\n$3\r\nSET\r\n${}\r\n{key}\r\n$1\r\n1\r\n", key.len()).as_bytes(),
        );
    }

    #[test]
    fn real_eof_inside_a_header_truncates_to_the_last_valid_command() {
        let options = options();
        write_incr(&options, &[cmd(&["SET", "a", "1"])]);
        let path = incr_path(&options);
        let valid = fs::metadata(&path).unwrap().len();
        for tail in [&b"*3"[..], b"*3\r", b"*3\r\n$3\r\nSE"] {
            append_raw(&options, tail);
            let mut restored = Server::new();
            let _aof = Aof::open(&options, &mut restored).unwrap();
            assert_eq!(fs::metadata(&path).unwrap().len(), valid, "{tail:?}");
        }
        fs::remove_dir_all(options.dir).unwrap();
    }

    #[test]
    fn truncated_tail_is_left_alone_when_load_truncated_is_off() {
        let mut options = options();
        options.load_truncated = false;
        write_incr(&options, &[cmd(&["SET", "a", "1"])]);
        append_raw(&options, b"*3\r\n$3\r\nSET");
        let path = incr_path(&options);
        let before = fs::read(&path).unwrap();
        let mut restored = Server::new();
        assert!(Aof::open(&options, &mut restored).is_err());
        assert_eq!(fs::read(&path).unwrap(), before);
        fs::remove_dir_all(options.dir).unwrap();
    }

    // H4: nothing in the loader binds a TCP port.
    #[test]
    fn loader_does_not_need_a_tcp_port() {
        let options = options();
        write_incr(&options, &[cmd(&["SET", "a", "1"])]);
        let _held = std::net::TcpListener::bind("127.0.0.1:16599");
        let mut restored = Server::new();
        let _aof = Aof::open(&options, &mut restored).unwrap();
        assert!(restored.store.db(0).unwrap().get(b"a").is_some());
        fs::remove_dir_all(options.dir).unwrap();
    }

    // M4: lookup / arity decide what is fatal, not the reply text.
    #[test]
    fn unknown_command_subcommand_and_arity_are_fatal() {
        for bad in [
            cmd(&["NOSUCHCMD", "x"]),
            cmd(&["CLIENT", "NOSUCHSUB"]),
            cmd(&["GET"]),
            cmd(&["SET", "k"]),
        ] {
            let options = options();
            write_incr(&options, &[cmd(&["SET", "a", "1"]), bad.clone()]);
            let mut restored = Server::new();
            assert!(Aof::open(&options, &mut restored).is_err(), "{bad:?}");
            fs::remove_dir_all(options.dir).unwrap();
        }
    }

    #[test]
    fn loading_leaves_command_stats_untouched() {
        let options = options();
        write_incr(&options, &[cmd(&["SET", "a", "1"]), cmd(&["GET", "a"])]);
        let mut restored = Server::new();
        let _aof = Aof::open(&options, &mut restored).unwrap();
        assert_eq!(restored.total_commands, 0);
        assert_eq!((restored.hits, restored.misses), (0, 0));
        assert!(restored.stats.is_empty());
        fs::remove_dir_all(options.dir).unwrap();
    }

    // M4: one fake client per file, so SELECT does not leak from BASE to INCR.
    #[test]
    fn selected_db_resets_at_file_boundaries() {
        let options = options();
        let directory = options.dir.join(&options.dirname);
        fs::create_dir_all(&directory).unwrap();
        fs::write(
            directory.join("appendonly.aof.1.base.aof"),
            array(&[b"SELECT".to_vec(), b"3".to_vec()])
                .into_iter()
                .chain(array(&cmd(&["SET", "a", "1"])))
                .collect::<Vec<u8>>(),
        )
        .unwrap();
        fs::write(
            directory.join("appendonly.aof.1.incr.aof"),
            array(&cmd(&["SET", "b", "1"])),
        )
        .unwrap();
        fs::write(
            directory.join("appendonly.aof.manifest"),
            "file appendonly.aof.1.base.aof seq 1 type b\nfile appendonly.aof.1.incr.aof seq 1 type i\n",
        )
        .unwrap();
        let mut restored = Server::new();
        let _aof = Aof::open(&options, &mut restored).unwrap();
        assert!(restored.store.db(3).unwrap().get(b"a").is_some());
        assert!(restored.store.db(0).unwrap().get(b"b").is_some());
        assert!(restored.store.db(3).unwrap().get(b"b").is_none());
        fs::remove_dir_all(options.dir).unwrap();
    }

    #[test]
    fn read_only_files_load_and_missing_files_fail() {
        let options = options();
        write_incr(&options, &[cmd(&["SET", "a", "1"])]);
        let path = incr_path(&options);
        let original_permissions = set_read_only(&path);
        // Loading only needs read access (fopen "r"); only the later append-open
        // of the last INCR file would need write permission.
        let manifest = Manifest::parse(
            &fs::read_to_string(
                options
                    .dir
                    .join(&options.dirname)
                    .join("appendonly.aof.manifest"),
            )
            .unwrap(),
        )
        .unwrap();
        let mut restored = Server::new();
        let status = load_append_only_files(
            &options.dir.join(&options.dirname),
            &manifest,
            true,
            &mut restored,
        );
        assert_eq!(status, Load::Ok);
        assert!(restored.store.db(0).unwrap().get(b"a").is_some());
        fs::set_permissions(&path, original_permissions).unwrap();
        fs::remove_file(&path).unwrap();
        let mut again = Server::new();
        assert!(Aof::open(&options, &mut again).is_err());
        assert_eq!(
            loader::load_single(
                &options.dir.join(&options.dirname),
                "nope.aof",
                true,
                &mut again
            ),
            Load::NotExist
        );
        fs::remove_dir_all(options.dir).unwrap();
    }

    #[test]
    fn manifest_errors_use_aof_c_messages() {
        let message = |text: &str| Manifest::parse(text).unwrap_err().message;
        assert_eq!(message(""), "Found an empty AOF manifest");
        assert_eq!(
            message("file a seq 1 type b\nfile b seq 1 type b\n"),
            "Found duplicate base file information"
        );
        assert_eq!(
            message("file x seq 2 type i\nfile y seq 1 type i\n"),
            "Found a non-monotonic sequence number"
        );
        assert_eq!(message("file a seq 1 type z\n"), "Unknown AOF file type");
        assert_eq!(
            message("file a seq 1 type b"),
            "The AOF manifest file contains too long line"
        );
        assert_eq!(message("   \n"), "Invalid AOF manifest file format");
        assert_eq!(
            message("file ../a seq 1 type b\n"),
            "File can't be a path, just a filename"
        );
    }

    // ---- H3 / M2: flushAppendOnlyFile error semantics ----------------------

    /// Scripted INCR file: per-write results, an ftruncate switch, and a log
    /// of everything that reached "disk".
    struct FaultFile {
        disk: Arc<std::sync::Mutex<Vec<u8>>>,
        // Some(limit): accept at most `limit` more bytes total then ENOSPC.
        room: Arc<std::sync::Mutex<Option<usize>>>,
        max_chunk: usize,
        truncate_ok: bool,
    }

    impl AofFile for FaultFile {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            let mut room = self.room.lock().unwrap();
            let mut n = buf.len().min(self.max_chunk);
            if let Some(left) = room.as_mut() {
                if *left == 0 {
                    return Err(io::Error::from_raw_os_error(ENOSPC));
                }
                n = n.min(*left);
                *left -= n;
            }
            self.disk.lock().unwrap().extend_from_slice(&buf[..n]);
            Ok(n)
        }
        fn set_len(&mut self, len: u64) -> io::Result<()> {
            if !self.truncate_ok {
                return Err(io::Error::from_raw_os_error(EIO));
            }
            self.disk.lock().unwrap().truncate(len as usize);
            Ok(())
        }
        fn sync_data(&self) -> io::Result<()> {
            Ok(())
        }
    }

    type Shared<T> = Arc<std::sync::Mutex<T>>;

    fn faulty(
        policy: FsyncPolicy,
        room: Option<usize>,
        max_chunk: usize,
        truncate_ok: bool,
    ) -> (Server, Aof, Shared<Vec<u8>>, Shared<Option<usize>>, Options) {
        let mut options = options();
        options.fsync = policy;
        let mut server = Server::new();
        let mut aof = Aof::open(&options, &mut server).unwrap();
        let disk = Arc::new(std::sync::Mutex::new(Vec::new()));
        let room = Arc::new(std::sync::Mutex::new(room));
        aof.replace_file(Box::new(FaultFile {
            disk: Arc::clone(&disk),
            room: Arc::clone(&room),
            max_chunk,
            truncate_ok,
        }));
        (server, aof, disk, room, options)
    }

    #[test]
    fn aof_write_loops_over_partial_writes() {
        let (_server, mut aof, disk, _room, options) = faulty(FsyncPolicy::Always, None, 3, true);
        aof.feed(Some(0), &cmd(&["SET", "key", "value"]));
        let expected = aof.buffer.clone();
        aof.flush(false, 10_000);
        assert!(aof.last_write_ok);
        assert_eq!(*disk.lock().unwrap(), expected);
        assert_eq!(aof.last_incr_size, expected.len() as u64);
        assert!(aof.buffer.is_empty());
        fs::remove_dir_all(options.dir).unwrap();
    }

    #[test]
    fn everysec_write_error_denies_writes_with_misconf_until_it_clears() {
        let (mut server, aof, disk, room, options) =
            faulty(FsyncPolicy::Everysec, Some(0), usize::MAX, true);
        server.aof = Some(aof);
        let mut client = loader::create_aof_client().unwrap();
        client.id = 7;
        assert_eq!(
            execute_line(&mut server, &mut client, &["SET", "a", "1"]),
            b"+OK\r\n"
        );
        server.durability();
        let denied = execute_line(&mut server, &mut client, &["SET", "b", "1"]);
        assert!(denied.starts_with(b"-MISCONF Errors writing to the AOF file: "));
        assert_eq!(
            execute_line(&mut server, &mut client, &["SET", "c", "1"]),
            denied
        );
        assert_eq!(execute_line(&mut server, &mut client, &["PING"]), denied);
        // Reads still work.
        assert_eq!(
            execute_line(&mut server, &mut client, &["GET", "a"]),
            b"$1\r\n1\r\n"
        );
        // MULTI/EXEC with a write is aborted with the same reason.
        assert_eq!(
            execute_line(&mut server, &mut client, &["MULTI"]),
            b"+OK\r\n"
        );
        assert_eq!(
            execute_line(&mut server, &mut client, &["SET", "d", "1"]),
            denied
        );
        assert!(
            execute_line(&mut server, &mut client, &["EXEC"])
                .starts_with(b"-EXECABORT Transaction discarded because of")
        );
        let info = server.info_persistence();
        let _ = info;
        assert!(
            server
                .info_persistence()
                .contains("aof_last_write_status:err")
        );
        assert!(!server.aof.as_ref().unwrap().buffer.is_empty());
        // The disk recovers: the next flush writes the retained buffer.
        *room.lock().unwrap() = None;
        server.durability();
        assert!(server.aof.as_ref().unwrap().last_write_ok);
        assert!(!disk.lock().unwrap().is_empty());
        assert_eq!(
            execute_line(&mut server, &mut client, &["SET", "b", "1"]),
            b"+OK\r\n"
        );
        assert!(
            server
                .info_persistence()
                .contains("aof_last_write_status:ok")
        );
        fs::remove_dir_all(options.dir).unwrap();
    }

    #[test]
    fn short_write_with_failed_ftruncate_trims_the_buffer_instead_of_duplicating() {
        // 10 bytes land, then ENOSPC; ftruncate fails: Valkey keeps the
        // partial bytes counted and drops them from the buffer.
        let (_server, mut aof, disk, room, options) =
            faulty(FsyncPolicy::Everysec, Some(10), usize::MAX, false);
        aof.feed(Some(0), &cmd(&["SET", "key", "value"]));
        let full = aof.buffer.clone();
        aof.flush(false, 10_000);
        assert!(!aof.last_write_ok);
        assert_eq!(aof.last_incr_size, 10);
        assert_eq!(aof.buffer, full[10..]);
        *room.lock().unwrap() = None;
        aof.flush(false, 12_000);
        assert!(aof.last_write_ok);
        assert_eq!(*disk.lock().unwrap(), full, "no duplicated bytes");
        fs::remove_dir_all(options.dir).unwrap();
    }

    #[test]
    fn short_write_with_working_ftruncate_rolls_back_and_keeps_the_whole_buffer() {
        let (_server, mut aof, disk, _room, options) =
            faulty(FsyncPolicy::Everysec, Some(10), usize::MAX, true);
        aof.feed(Some(0), &cmd(&["SET", "key", "value"]));
        let full = aof.buffer.clone();
        aof.flush(false, 10_000);
        assert!(!aof.last_write_ok);
        assert_eq!(aof.last_incr_size, 0);
        assert!(disk.lock().unwrap().is_empty());
        assert_eq!(aof.buffer, full);
        fs::remove_dir_all(options.dir).unwrap();
    }

    #[test]
    fn everysec_postpones_the_write_for_two_seconds_then_counts_a_delayed_fsync() {
        let (_server, mut aof, disk, _room, options) =
            faulty(FsyncPolicy::Everysec, None, usize::MAX, true);
        aof.feed(Some(0), &cmd(&["SET", "key", "value"]));
        aof.bio.pending.store(1, Ordering::Release); // an fsync job is running
        aof.flush(false, 100_000);
        assert!(
            disk.lock().unwrap().is_empty(),
            "first call only records the postponement"
        );
        assert_eq!(aof.flush_postponed_start, 100_000);
        aof.flush(false, 101_999);
        assert!(disk.lock().unwrap().is_empty());
        assert_eq!(aof.delayed_fsync(), 0);
        aof.flush(false, 102_000);
        assert!(!disk.lock().unwrap().is_empty(), "written after 2 s");
        assert_eq!(aof.delayed_fsync(), 1);
        assert_eq!(aof.flush_postponed_start, 0);
        // force=1 never postpones.
        aof.feed(Some(0), &cmd(&["SET", "k2", "v"]));
        let len = disk.lock().unwrap().len();
        aof.flush(true, 102_001);
        assert!(disk.lock().unwrap().len() > len);
        assert_eq!(aof.delayed_fsync(), 1);
        fs::remove_dir_all(options.dir).unwrap();
    }

    #[test]
    fn everysec_submits_a_background_fsync_once_a_second_and_reports_it() {
        let options = options();
        let mut options = options;
        options.fsync = FsyncPolicy::Everysec;
        let mut server = Server::new();
        let mut aof = Aof::open(&options, &mut server).unwrap();
        aof.feed(Some(0), &cmd(&["SET", "key", "value"]));
        let start = aof.last_fsync;
        aof.flush(false, start + 1_500);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while aof.bio.synced.load(Ordering::Acquire) < aof.written {
            assert!(
                std::time::Instant::now() < deadline,
                "bio fsync never completed"
            );
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        assert_eq!(aof.pending_bio_fsync(), 0);
        assert!(aof.last_write_status_ok());
        fs::remove_dir_all(options.dir).unwrap();
    }

    // M1: replies carry AOF stream offsets and wait for the durable offset.
    #[test]
    fn always_releases_replies_only_up_to_the_durable_offset() {
        let mut options = options();
        options.fsync = FsyncPolicy::Always;
        let mut server = Server::new();
        server.aof = Some(Aof::open(&options, &mut server_for_open()).unwrap());
        let mut client = loader::create_aof_client().unwrap();
        execute_line(&mut server, &mut client, &["SET", "a", "1"]);
        let tag = server.reply_tag();
        assert!(tag > 0, "tag counts AOF bytes");
        assert_eq!(tag, server.aof.as_ref().unwrap().pending_len() as u64);
        assert!(
            server.fsynced_offset < tag,
            "not durable before the barrier"
        );
        server.durability();
        assert_eq!(server.fsynced_offset, tag);
        assert_eq!(
            fs::metadata(incr_path(&options)).unwrap().len(),
            server.fsynced_offset
        );
        // A later write raises the tag above what is durable until the next barrier.
        execute_line(&mut server, &mut client, &["SET", "b", "1"]);
        assert!(server.reply_tag() > server.fsynced_offset);
        fs::remove_dir_all(options.dir).unwrap();
    }

    fn server_for_open() -> Server {
        Server::new()
    }

    // M3: SHUTDOWN flushes and fsyncs under everysec.
    #[test]
    fn shutdown_flushes_and_fsyncs_the_buffer_under_everysec() {
        let mut options = options();
        options.fsync = FsyncPolicy::Everysec;
        let mut server = Server::new();
        let mut aof = Aof::open(&options, &mut server).unwrap();
        aof.feed(Some(0), &cmd(&["SET", "key", "value"]));
        let expected = aof.buffer.clone();
        aof.shutdown(aof.last_fsync + 10);
        assert_eq!(fs::read(incr_path(&options)).unwrap(), expected);
        assert!(aof.thread.is_none());
        fs::remove_dir_all(options.dir).unwrap();
    }

    // P1-2c MEDIUM 3 (red first): field-level `checkAlreadyExpired` respects
    // `!loading`. AOF holds `HPEXPIREAT h 5000` (the absolute propagation of
    // `HPEXPIRE h 5000`) then `HSETEX h KEEPTTL`; replayed after T, f must
    // keep its past expiry (hidden, then reclaimed), never resurrected
    // without a TTL.
    #[test]
    fn loading_keeps_past_field_expiry_through_hsetex_keepttl() {
        use crate::Client;
        use crate::notify::tests::{client, run};
        fn exec(s: &mut Server, c: &mut Client, line: &str) -> String {
            let parts: Vec<&[u8]> = line.split(' ').map(str::as_bytes).collect();
            String::from_utf8_lossy(&run(s, c, &parts)).into_owned()
        }
        let options = options();
        write_incr(
            &options,
            &[
                cmd(&["HSET", "h", "f", "v"]),
                cmd(&["HPEXPIREAT", "h", "5000", "FIELDS", "1", "f"]),
                cmd(&["HSETEX", "h", "KEEPTTL", "FIELDS", "1", "f", "v2"]),
            ],
        );
        // Restart after T and replay.
        let mut restored = Server::new();
        restored.now_ms = 10_000;
        let _aof = Aof::open(&options, &mut restored).unwrap();
        assert!(!restored.loading);
        let mut c = client();
        // f keeps its past expiry: hidden, with no live TTL to read.
        assert_eq!(exec(&mut restored, &mut c, "HGET h f"), "$-1\r\n");
        assert_eq!(exec(&mut restored, &mut c, "HEXISTS h f"), ":0\r\n");
        assert_eq!(
            exec(&mut restored, &mut c, "HTTL h FIELDS 1 f"),
            "*1\r\n:-2\r\n"
        );
        assert_eq!(exec(&mut restored, &mut c, "HLEN h"), ":1\r\n");
        // Later reclaim agrees: the slow cycle reaps the hidden field and the
        // emptied key goes away; the field was never visible without a TTL.
        restored.expire_cycle(true);
        assert_eq!(exec(&mut restored, &mut c, "EXISTS h"), ":0\r\n");
        assert_eq!(restored.expired_fields, 1);
        fs::remove_dir_all(options.dir).unwrap();
    }
}
