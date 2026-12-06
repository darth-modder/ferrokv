#[cfg(test)]
mod adr10_g1b_bench;
#[cfg(all(test, not(feature = "snapshot-thread")))]
mod default_view_tests;
mod entry;
pub mod hash;
pub mod lazyfree;
pub mod list;
#[cfg(all(test, feature = "snapshot-thread"))]
mod list_snapshot_tests;
#[cfg(all(test, feature = "snapshot-thread"))]
mod thread_clone_tests;

/// Test-only wall-clock wait bound under Miri, in seconds. Miri runs ~1000x
/// slower and the 64-seed step runs every seed in parallel, so per-test bounds
/// of 60-600 s flaked (ci 251f542: two different two-thread tests). Under Miri
/// the hang backstop is the check.sh step's MIRI_TIMEOUT; native runs keep their
/// own tight bounds. Used only inside `Duration::from_secs(if cfg!(miri) ...)`.
#[cfg(any(test, feature = "test-hooks"))]
pub(crate) const MIRI_WAIT_SECS: u64 = 10_800;

/// 4c fix round 2: the calling thread's CPU microseconds, for the FQ-14
/// ceiling per-call test in the server crate (which forbids `unsafe`). Linux
/// 64-bit only; `None` elsewhere.
#[cfg(all(
    any(test, feature = "test-hooks"),
    target_os = "linux",
    target_pointer_width = "64"
))]
pub fn test_thread_cpu_us() -> Option<u64> {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `ts` is a valid writable timespec and CLOCK_THREAD_CPUTIME_ID is
    // a valid Linux clock id.
    let rc = unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut ts) };
    (rc == 0).then(|| {
        (ts.tv_sec as u64)
            .saturating_mul(1_000_000)
            .saturating_add((ts.tv_nsec as u64) / 1_000)
    })
}

/// Test-only: a value that differs per call and per Miri seed, for unique
/// scratch-file names. Many-seeds mode runs every seed in one host process, so
/// pid, statics and even the clock can coincide (ci a3e3f4d: two seeds shared an
/// RDB path); with `-Zmiri-disable-isolation` `RandomState` uses host randomness.
#[cfg(test)]
pub(crate) fn test_seed_unique() -> u64 {
    use std::hash::BuildHasher;
    std::collections::hash_map::RandomState::new().hash_one(0u8)
}

/// Test-only counters for the L3 hook-conflict report: how many times the
/// conflict branch was reached, and how many times it actually printed.
#[cfg(any(test, feature = "test-hooks"))]
static HOOK_CONFLICT_REPORTS: AtomicUsize = AtomicUsize::new(0);
#[cfg(any(test, feature = "test-hooks"))]
static HOOK_CONFLICT_PRINTS: AtomicUsize = AtomicUsize::new(0);

#[cfg(any(test, feature = "test-hooks"))]
#[allow(dead_code)] // Read only by the in-crate L3 report test.
pub(crate) fn hook_conflict_reports() -> usize {
    HOOK_CONFLICT_REPORTS.load(Ordering::Relaxed)
}

#[cfg(any(test, feature = "test-hooks"))]
#[allow(dead_code)] // Read only by the in-crate L3 report test.
pub(crate) fn hook_conflict_prints() -> usize {
    HOOK_CONFLICT_PRINTS.load(Ordering::Relaxed)
}

/// Report a foreign bio-hook set. The report prints at most ONCE per process
/// (a save has one Db per tick and must not spam), and the debug build still
/// trips the assertion on every call so the wiring bug is never ignored.
fn report_view_bio_hook_conflict(conflict: &view::BioHooksConflict) {
    #[cfg(any(test, feature = "test-hooks"))]
    HOOK_CONFLICT_REPORTS.fetch_add(1, Ordering::Relaxed);
    static PRINTED: std::sync::OnceLock<()> = std::sync::OnceLock::new();
    if PRINTED.set(()).is_ok() {
        #[cfg(any(test, feature = "test-hooks"))]
        HOOK_CONFLICT_PRINTS.fetch_add(1, Ordering::Relaxed);
        eprintln!("snapshot attach: view bio hooks wiring bug: {conflict:?}");
    }
    debug_assert!(false, "view bio hooks wiring bug: {conflict:?}");
}

#[cfg(all(test, not(feature = "snapshot-thread")))]
mod clone_stream_tests;
#[cfg(test)]
mod large_index_tests;
#[cfg(test)]
mod list_tests;
#[cfg(all(test, loom))]
mod loom_tests;
#[cfg(test)]
mod object_tests;
#[cfg(test)]
mod owner_tests;
#[cfg(any(test, feature = "test-hooks"))]
mod rdb_probe;
#[cfg(test)]
mod step4d_tests;
#[cfg(feature = "test-hooks")]
pub use rdb_probe::{RecordLayout, hash_fields, record_layout};
pub mod set;
pub mod snapshot_stream;
#[cfg(feature = "snapshot-thread")]
pub mod snapshot_thread;
mod table;
#[cfg(any(test, feature = "test-hooks"))]
pub mod test_value;
mod value;
#[cfg(all(test, feature = "snapshot-thread"))]
mod view_lifecycle_tests;
use encodings::hashtable::view;
/// Test-only (invariant #15): this thread's live policy-hold count.
#[cfg(any(test, feature = "test-hooks"))]
pub use encodings::hashtable::view::debug_policy_holds;
pub use encodings::hashtable::view::{
    PolicyHold, Run, RunCounters, SnapshotMetrics, abort_all, abort_run, attached_buckets_total,
    attached_bytes_total, attached_clone_count, attached_entries_total, l1_command_begin,
    l1_command_end, new_run, note_hard_expand_kill, open_count, open_count_for,
    reset_snapshot_metrics, run_open, snapshot_metrics, take_iter_snapshot_activity,
    take_iter_snapshot_activity_ns,
};

thread_local! {
    /// Nanoseconds spent inside executor wait-loop pumps since the last
    /// `snapshot_tick` took them (ADR §2.5(b), N12). Teardown-safe: a read
    /// after TLS teardown reports 0.
    static WAIT_PUMP_NS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Credit one wait-loop pump to this thread's duty-floor accounting.
fn record_wait_pump(elapsed: std::time::Duration) {
    let ns = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX);
    let _ = WAIT_PUMP_NS.try_with(|cell| cell.set(cell.get().saturating_add(ns)));
}

/// Take the wait-loop pump nanoseconds accumulated on this thread since the
/// last call (N12). `snapshot_tick` adds them to `run.traversal_ns`, so a
/// parked executor's pumps count towards `snapshot-min-duty-pct`.
pub fn take_pump_ns() -> u64 {
    WAIT_PUMP_NS.try_with(|cell| cell.replace(0)).unwrap_or(0)
}

/// Reference Valkey paths for the keyspace oracle tests (2b L-e): honour
/// `FERROKV_VALKEY_REF_DIR` / `VALKEY_SERVER` instead of a hard-coded
/// repo-relative path.
#[cfg(test)]
pub(crate) mod reference_paths {
    use std::path::{Path, PathBuf};

    /// The reference Valkey 9.1.2 tree (`.../src`).
    ///
    /// L5: no repo-relative `reference/` fallback (the rule forbids a path from
    /// inside the repo to the sibling tree). `FERROKV_VALKEY_REF_DIR` names it;
    /// `VALKEY_SERVER` alone is accepted by deriving the directory from the
    /// binary. The oracle tests fail with this message when neither is set,
    /// rather than silently using a path that may not exist.
    #[allow(dead_code)] // Used by the non-Miri oracle tests.
    pub(crate) fn dir() -> PathBuf {
        if let Some(dir) = std::env::var_os("FERROKV_VALKEY_REF_DIR") {
            return PathBuf::from(dir);
        }
        if let Some(server) = std::env::var_os("VALKEY_SERVER") {
            return PathBuf::from(server)
                .parent()
                .map_or_else(|| PathBuf::from("."), Path::to_path_buf);
        }
        panic!(
            "the keyspace oracle tests need FERROKV_VALKEY_REF_DIR (the Valkey 9.1.2 src tree) \
             or VALKEY_SERVER"
        )
    }

    /// The `valkey-server` binary: `VALKEY_SERVER` when set, else in `dir`.
    #[allow(dead_code)] // Used by the non-Miri oracle tests.
    pub(crate) fn server(dir: &Path) -> PathBuf {
        std::env::var_os("VALKEY_SERVER").map_or_else(|| dir.join("valkey-server"), PathBuf::from)
    }

    /// The `valkey-check-rdb` binary: beside `VALKEY_SERVER` when set, else in
    /// `dir`.
    #[allow(dead_code)] // Used by the non-Miri oracle tests.
    pub(crate) fn check_rdb(dir: &Path) -> PathBuf {
        std::env::var_os("VALKEY_SERVER").map_or_else(
            || dir.join("valkey-check-rdb"),
            |server| {
                PathBuf::from(server).parent().map_or_else(
                    || dir.join("valkey-check-rdb"),
                    |p| p.join("valkey-check-rdb"),
                )
            },
        )
    }
}

/// Pump the open clones from an executor wait loop (§2.5(b)): 200 µs of copy,
/// with the elapsed time published to [`take_pump_ns`].
///
/// # Safety (I14)
///
/// The caller must prove **both** halves of the I14 premise before calling:
///
/// 1. no keyspace write handle (`HashWrite`/`SetWrite`/`ObjWrite`/`TableMut`
///    or anything minted from one) is live on this thread; and
/// 2. `owner` is the store whose `&mut` the caller holds. Every clone carries
///    the `Owner` it was attached with, and `view::pump(owner, ..)` touches
///    only that owner's clones in all four passes (MED-1), so a second store
///    on the same thread can no longer be copied by this pump.
///
/// A live write handle on any of **this owner's** attached tables defeats the
/// borrow discipline the pump relies on. The sanctioned callers are the
/// executor wait sites that hold `&mut Db` (the lib.rs
/// `record_before_write`/`attach_legacy_view` waits and `wait_sink_pumping`),
/// and `KvStore::snapshot_pump`/`_wait` (`&mut self`). The thread-build reader
/// passes `None` and never calls this function. This function is `unsafe` and
/// clippy-banned outside those sites so a new safe wrapper cannot silently
/// drop the premise.
///
/// **A11 residual.** Premise 2 holds only while the `Db` has not been moved
/// out of its store. A safe `std::mem::swap` can put an owner-A `Db` into
/// store B, so a `wait` reached from that moved `Db` no longer proves which
/// store holds the `&mut` for `owner`. That is the documented A11 residual
/// (ADR-0010 (c) decision Q1(a)); `KvStore::snapshot_pump` catches it with its
/// foreign-`Db` refusal, but this lower-level `Db`-witness path cannot prove
/// it and is the documented convention.
#[allow(clippy::disallowed_methods)] // FUNNEL: pump from an executor wait loop (2b §2.5(b)).
pub(crate) unsafe fn pump_in_wait(owner: view::Owner) {
    // The reader must never pump (MED-1 / A6): its TLS registry belongs to the
    // executor thread, and a reader-side pump would be unscoped. The reader
    // passes `None` to every gate wait, so reaching here on the traversal
    // thread is a wiring bug. This always-on check is a CANARY, not the
    // soundness guard: it is keyed to the literal thread name, so a rename or
    // thread reuse evades it. The real invariant lives in the `Option<Owner>`
    // plumbing (`Role::Executor` is the only `Some`; see `pump_owner_for` and
    // its unit test). It stays always-on so the release gate sees the same
    // canary as debug; the name check is one thread-local lookup.
    assert!(
        std::thread::current().name() != Some("snapshot-traversal"),
        "the snapshot traversal thread must never pump clones"
    );
    let deadline = std::time::Instant::now() + std::time::Duration::from_micros(200);
    // SAFETY: the caller's I14 contract above is the premise `view::pump`
    // needs; this function adds no further unsafe operation.
    let elapsed = unsafe { view::pump(owner, deadline, view::PumpSource::Wait) };
    record_wait_pump(elapsed);
}

/// Wait for the sink's over-cap slot from an executor wait loop, pumping the
/// caller's clones each iteration (§2.5(b)).
///
/// # Safety (I14)
///
/// The caller holds `&mut Db` for the whole wait (the lib.rs
/// `record_before_write`/`attach_legacy_view` sites), so no keyspace write
/// handle is live and `owner` is the store whose clones this pump may touch. A
/// `sink.park_not_hard_blocked` call is a single ≤ 1 ms park with no pump of
/// its own (the server `DbSink` cannot hold the witness), so this loop supplies
/// the pump between parks.
///
/// **A11 residual.** The witness is the `&mut Db`, so this holds only while
/// the `Db` has not been moved out of its store. After a safe
/// `std::mem::swap` of a `Db`, the owner and the store holding the witness can
/// differ: that is the documented A11 residual (decision Q1(a)), caught by
/// `KvStore::snapshot_pump`'s foreign-`Db` refusal but not provable on this
/// lower-level path.
#[allow(clippy::disallowed_methods)] // FUNNEL: I14 executor wait pump (&mut Db witness).
unsafe fn wait_sink_pumping(sink: &dyn SnapshotSink, owner: view::Owner) -> bool {
    loop {
        if sink.failed() || sink.aborted() {
            return false;
        }
        if !sink.hard_blocked() {
            return true;
        }
        // SAFETY: per the I14 contract above, the caller holds `&mut Db` and
        // no write handle is live on this thread.
        unsafe { pump_in_wait(owner) };
        if !sink.park_not_hard_blocked() {
            return false;
        }
    }
}

use entry::StringSpec;
pub use entry::{
    Encoding, ObjType, RawValue, SdsState, StrKind, lru_clock, no_touch, set_lru_clock,
    set_no_touch, size_class,
};
use entry::{EntryPtr, normalize_expire};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use table::HashTable;
pub use table::ResizePolicy;
/// `snapshot-clone-max-bytes`: values up to this many bytes are cloned before a write
/// (thread build) or recorded whole on the executor (default build); larger quicklists go
/// through writer-streamed spine views (ADR-0008) on both builds.
pub const DEFAULT_CLONE_MAX_BYTES: usize = 64 * 1024;
/// The key holds a value object where a string was asked for.
#[derive(Debug, PartialEq, Eq)]
pub struct WrongType;

pub use value::{ObjRef, OwnedObject, ValueOps, register_value_ops};

/// Sizes needed to report a string key's memory like Valkey's `objectComputeSize`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ObjectLayout {
    pub encoding: Encoding,
    pub object_size: usize,
    pub value_len: usize,
    pub sds: Option<SdsState>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Record {
    pub db: u32,
    pub key: Vec<u8>,
    pub value: Vec<u8>,
    pub expire: Option<i64>,
}

pub enum ValueRef<'a> {
    Bytes(&'a [u8]),
    Integer(i64),
    Moved(RawValue),
    /// A non-string value object, serialised through its [`ValueOps`].
    Object(ObjRef<'a>),
}
impl ValueRef<'_> {
    /// The value as bytes: the string itself, or the RDB body of an object.
    pub fn into_bytes(self) -> Vec<u8> {
        match self {
            Self::Bytes(v) => v.to_vec(),
            Self::Integer(v) => v.to_string().into_bytes(),
            Self::Moved(v) => v.bytes().to_vec(),
            Self::Object(o) => {
                let mut body = Vec::new();
                o.rdb_save(&mut body);
                body
            }
        }
    }
}

/// How a sink wants a record that was serialised outside the sink lock (the SNAP_CLAIM path
/// of ADR-0007 section 3). The finished buffer is appended in one O(1) step.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BlobFormat {
    /// The value bytes alone (strings; the RDB body of an object): for sinks that build
    /// their own record, such as test sinks.
    Plain,
    /// The internal `KSSNAP01` record, length prefix included.
    Kss,
    /// One RDB key-value record: optional expire, type, key and value.
    Rdb,
}

/// A value record whose body is produced piece by piece on the thread that writes it
/// (ADR-0008 step 5b), so the whole encoded record never exists in memory.
pub trait StreamedRecord: Send {
    fn db(&self) -> u32;
    fn key(&self) -> &[u8];
    fn expire(&self) -> Option<i64>;
    /// The RDB type byte of the body.
    fn type_byte(&self) -> u8;
    /// An upper-bound estimate of the encoded body, used only for back-pressure.
    fn estimated_bytes(&self) -> usize;
    /// Produces the body (everything after the key) in pieces. `emit` returns `Err` to stop
    /// (a failed or aborted snapshot); the error is returned as is.
    fn write_body(&self, emit: &mut dyn FnMut(&[u8]) -> std::io::Result<()>)
    -> std::io::Result<()>;
}

/// One start-of-save clone placeholder (ADR §2.2, 2a-ii): the db, the key and
/// its expire captured at attach, and the inbox the writer will drain. The
/// keyspace builds these in `Db::start_snapshot_run`; only a clone-capable sink
/// (`supports_clones`) ever sees one.
pub struct CloneRecord {
    pub db: u32,
    pub key: Box<[u8]>,
    pub expire: Option<i64>,
    pub inbox: Arc<view::CloneInbox>,
}

/// RAII guard for start-of-save attach (ADR §2.2 N21): unless disarmed, it
/// aborts the whole run on drop, so a sink refusal, a panic mid-attach, or an
/// unwind leaves `open_count() == 0` and every table attached so far
/// unmarked. Disarmed only after `record_clones` succeeds.
struct AttachGuard {
    run: view::RunId,
    armed: bool,
}

impl Drop for AttachGuard {
    fn drop(&mut self) {
        if self.armed {
            view::abort_run(self.run);
        }
    }
}

pub trait SnapshotSink {
    fn record(&mut self, record: Record);
    /// Whether this sink can write clone placeholders (a writer that drains an
    /// inbox). The KSS and in-memory sinks cannot: they encode the body inline
    /// on the caller's thread, which would block the executor on an inbox, so
    /// they must never attach (invariant #10). Defaults to `false`.
    fn supports_clones(&self) -> bool {
        false
    }
    /// Hand a start-of-save clone batch to the sink, in attach order, before the
    /// first traversal record. Returns the batch back when the sink refuses
    /// (not clone-capable, failed, or aborted), so the caller can abort the run
    /// and unmark every table it attached. The default refuses every batch.
    fn record_clones(&mut self, batch: Vec<CloneRecord>) -> Result<(), Vec<CloneRecord>> {
        Err(batch)
    }
    /// Appends a record whose body is written in pieces later, by the sink's writer. O(1) in the
    /// record size. A record that was not admitted comes back, so the caller frees it outside
    /// the sink lock: `Busy` (the over-cap slot is held: wait with no sink lock held, then
    /// retry) or `Failed` (the sink is finished, failed or aborted: abort, never retry).
    /// The default encodes it at once.
    fn record_streamed(
        &mut self,
        record: Box<dyn StreamedRecord>,
    ) -> snapshot_stream::StreamedStatus {
        use snapshot_stream::StreamedStatus;
        let format = self.blob_format();
        let mut body_error: Option<String> = None;
        let encoded = snapshot_stream::encode_object_record(
            format,
            record.key(),
            record.expire(),
            &mut |out| {
                if let Err(e) = record.write_body(&mut |piece| {
                    out.extend_from_slice(piece);
                    Ok(())
                }) {
                    body_error = Some(e.to_string());
                }
                record.type_byte()
            },
        );
        // A streamed body that failed must not be committed as a truncated record.
        if body_error.is_some() {
            return StreamedStatus::Failed(record);
        }
        self.record_encoded(record.db(), record.key(), record.expire(), encoded, None);
        StreamedStatus::Admitted
    }
    /// The format of buffers this sink accepts in [`SnapshotSink::record_encoded`].
    fn blob_format(&self) -> BlobFormat {
        BlobFormat::Plain
    }
    /// Appends a record that was serialised outside the sink lock, as `blob_format` says.
    /// Must be O(1) in the record size (a move of the buffer). `slot` must be `Some`
    /// exactly when `encoded.len()` exceeds the hard cap; an over-cap chunk without a
    /// token fails the snapshot. The default suits [`BlobFormat::Plain`].
    fn record_encoded(
        &mut self,
        db: u32,
        key: &[u8],
        expire: Option<i64>,
        encoded: Vec<u8>,
        _slot: Option<snapshot_stream::OverCapSlot>,
    ) {
        self.record(Record {
            db,
            key: key.to_vec(),
            value: encoded,
            expire,
        });
    }
    /// The hard buffer cap: only records whose upper-bound estimate exceeds it ever touch
    /// the over-cap slot. Sinks without a cap return `usize::MAX`, so no record ever does.
    fn hard_cap(&self) -> usize {
        usize::MAX
    }
    /// Non-blocking attempt to own the over-cap slot. Sinks without a slot return
    /// `Failed`; callers only call this when their estimate exceeds `hard_cap()`, so the
    /// default is unreachable.
    fn try_acquire_slot(&self) -> snapshot_stream::Acquire {
        snapshot_stream::Acquire::Failed
    }
    fn record_raw(
        &mut self,
        db: u32,
        key: &[u8],
        value: ValueRef<'_>,
        expire: Option<i64>,
    ) -> snapshot_stream::SinkRecord {
        self.record(Record {
            db,
            key: key.to_vec(),
            value: value.into_bytes(),
            expire,
        });
        snapshot_stream::SinkRecord::Admitted
    }
    fn backpressured(&self) -> bool {
        false
    }
    /// True while an over-cap record is queued or held by the writer. Unlike
    /// `backpressured()`, the progress floor may never override it: the caller must not
    /// encode the next record until it clears, so at most one over-cap record is ever
    /// encoded-but-unwritten.
    fn hard_blocked(&self) -> bool {
        false
    }
    /// Waits until `hard_blocked()` clears or the snapshot fails/aborts, by looping over
    /// non-pumping [`park_not_hard_blocked`](Self::park_not_hard_blocked) calls. Returns
    /// false when the caller must abort; true means the gate cleared (or never existed).
    ///
    /// **Never pumps.** This is a public safe trait method, so it is reachable from a
    /// downstream crate that may hold a keyspace write handle. The pump requires the I14
    /// premise (`&mut Db`/`&mut KvStore`), which a sink method cannot demand; the executor
    /// wait sites pump in `wait_sink_pumping` (the keyspace `&mut Db` path) between these
    /// parks. One-park contract, not a pumping wait.
    fn wait_not_hard_blocked(&self) -> bool {
        loop {
            if self.failed() || self.aborted() {
                return false;
            }
            if !self.hard_blocked() {
                return true;
            }
            if !self.park_not_hard_blocked() {
                return false;
            }
        }
    }
    /// One ≤ 1 ms park on the over-cap gate, with **no pump** (I14: the pump needs a
    /// `&mut Db`/`&mut KvStore` witness that a sink method cannot demand). Returns false
    /// only when the caller must abort; true means "retry, the slot may still be held".
    /// The default sleeps 1 ms (non-pumping, so I14-safe): a sink that overrides
    /// `hard_blocked` but forgets this method then parks instead of spinning. A sink with
    /// a real gate should override it to wake on the gate.
    fn park_not_hard_blocked(&self) -> bool {
        std::thread::sleep(std::time::Duration::from_millis(1));
        !(self.failed() || self.aborted())
    }
    /// Marks the sink aborted and wakes any `wait_not_hard_blocked` waiter. Lock-free with
    /// respect to the sink lock: setting the flag then notifying cannot block the aborter
    /// behind a reader holding the sink mutex.
    fn abort_sink(&self) {}
    /// True once the snapshot was aborted (a writer failure, an over-cap admission
    /// failure, or an explicit abort). Unlike `failed()`, which reports writer I/O
    /// errors, this also covers aborts that carry no error.
    fn aborted(&self) -> bool {
        false
    }
    /// Cloneable over-cap wait handle, if this sink has one. Lets a caller park or abort
    /// without holding any sink lock (the traversal thread's pre-encode gate).
    fn hard_wait_handle(&self) -> Option<crate::snapshot_stream::HardWaitHandle> {
        None
    }
    /// Whether the snapshot *reader* must pause before serialising more: the output-side
    /// pressure (buffered bytes, queued view estimates, pending framing) without the
    /// snapshot orphan bytes. The orphans belong to view slots whose views only the reader
    /// can hand to the writer, so blocking the reader on them deadlocks an
    /// executor-attached view behind its own orphans: the reader would sleep in
    /// `wait_output` while the writer idles on its empty queue, and the orphans are freed
    /// only when the view is written. The executor still sees the orphans in
    /// `backpressured` and stops mutating. The default is `backpressured()` (a gated test
    /// sink holds both alike).
    fn reader_backpressured(&self) -> bool {
        self.backpressured()
    }
    /// True once the sink can no longer make progress (writer I/O error or panic). The
    /// executor polls this during traversal and in the write hook, then aborts the snapshot.
    fn failed(&self) -> bool {
        false
    }
    /// B.7 test hook: the executor passes the run's first open clone inbox
    /// address to the writer. Default no-op (sinks without clones).
    #[cfg(any(test, feature = "test-hooks"))]
    fn set_clone_head(&self, _head: usize) {}
    fn finish(&mut self, _success: bool) {}
}

pub struct VecSink(pub Vec<Record>);
impl SnapshotSink for VecSink {
    fn record(&mut self, record: Record) {
        self.0.push(record);
    }
}

struct Snapshot {
    epoch: u32,
    cursor: usize,
    finished: bool,
    sink: Box<dyn SnapshotSink>,
    prior_policy: ResizePolicy,
    /// `snapshot-clone-max-bytes`, clamped to the sink's hard cap: quicklists above it go
    /// through writer-streamed spine views (ADR-0008 step 4), not the whole-value encode.
    clone_max: usize,
    /// Open views of this snapshot (queued in or held by the writer). The writer drops each
    /// view after writing it, which closes its slot and frees its orphans; `finish_snapshot`
    /// reports "still active" while any is open, and the server retries on the next tick.
    open_views: Arc<AtomicUsize>,
    /// Spine views attached so far in this snapshot (tests).
    views_attached: usize,
}

#[cfg(feature = "snapshot-thread")]
struct ThreadSnapshot {
    epoch: u32,
    control: Arc<snapshot_thread::ThreadControl>,
    prior_policy: ResizePolicy,
}

/// Result of [`Db::lookup_unless_due`].
#[derive(Debug, PartialEq, Eq)]
pub enum Lookup {
    Missing,
    Due,
    Hit(Vec<u8>),
    /// The key holds a value object (a list, ...) of this type, which has no string bytes.
    Object(ObjType),
}

/// The dense volatile index with its HIGH 1 regression instrumentation.
///
/// All iteration over the index goes through [`VolatileKeys::iter`] (hot-path
/// scans, counted once per visited element) or
/// [`VolatileKeys::iter_uncounted`] (the debug-only leak check and test
/// helpers, never counted). There is no raw `Vec` access: a reintroduced O(M)
/// hot-path scan must use `iter`, so the tripwire test observes its element
/// visits. `iter` deliberately has no committed callers — it exists for the
/// scan that must never come back — and is exercised by
/// `volatile_scan_counter_counts_element_visits`.
mod volatile_index {
    use super::VolKey;
    #[cfg(any(test, feature = "test-hooks"))]
    use std::cell::Cell;
    use std::ops::Index;
    use std::slice::Iter;

    pub(super) struct VolatileKeys {
        vec: Vec<VolKey>,
        /// Test hook: live element visits over the volatile index on the hot
        /// path. Bumped inside the counting iterator (one per `next()`), never
        /// by a standalone increment at a call site, so the guard test fails
        /// for a real scan and only for a real scan.
        #[cfg(any(test, feature = "test-hooks"))]
        scans: Cell<u64>,
    }

    impl VolatileKeys {
        pub(super) fn new() -> Self {
            Self {
                vec: Vec::new(),
                #[cfg(any(test, feature = "test-hooks"))]
                scans: Cell::new(0),
            }
        }
        pub(super) fn len(&self) -> usize {
            self.vec.len()
        }
        pub(super) fn push(&mut self, key: VolKey) {
            self.vec.push(key);
        }
        pub(super) fn swap_remove(&mut self, idx: usize) -> VolKey {
            self.vec.swap_remove(idx)
        }
        /// Counting iteration: every yielded element bumps the scan counter.
        /// Any O(M) lookup over the index written through this method is
        /// observed element by element. Test hook: the committed code holds
        /// no hot-path scans, so this exists for the scan that must never
        /// come back (and for the tripwire self-test, which is the only
        /// committed caller).
        #[cfg(any(test, feature = "test-hooks"))]
        #[allow(dead_code)]
        pub(super) fn iter(&self) -> CountedIter<'_> {
            CountedIter {
                inner: self.vec.iter(),
                scans: &self.scans,
            }
        }
        /// Uncounted iteration for the debug-only leak check (which has its
        /// own per-call counter) and for test helpers such as `has_volatile`:
        /// not a hot-path scan, so it must not move the tripwire.
        pub(super) fn iter_uncounted(&self) -> Iter<'_, VolKey> {
            self.vec.iter()
        }
        #[cfg(any(test, feature = "test-hooks"))]
        pub(super) fn scan_count(&self) -> u64 {
            self.scans.get()
        }
    }

    impl Index<usize> for VolatileKeys {
        type Output = VolKey;
        fn index(&self, idx: usize) -> &VolKey {
            &self.vec[idx]
        }
    }

    /// `slice::Iter` that bumps `scans` once per visited element.
    #[cfg(any(test, feature = "test-hooks"))]
    pub(super) struct CountedIter<'a> {
        inner: Iter<'a, VolKey>,
        scans: &'a Cell<u64>,
    }

    #[cfg(any(test, feature = "test-hooks"))]
    impl<'a> Iterator for CountedIter<'a> {
        type Item = &'a VolKey;
        fn next(&mut self) -> Option<Self::Item> {
            let next = self.inner.next()?;
            self.scans.set(self.scans.get() + 1);
            Some(next)
        }
        fn size_hint(&self) -> (usize, Option<usize>) {
            self.inner.size_hint()
        }
    }
}
/// A volatile-index key: short keys ride inline (no heap allocation), longer
/// ones fall back to a boxed slice. Gate and real-world keys are short, so
/// the common case costs one dense-vec slot and no heap block (C's
/// `keys_with_volatile_items` entry shares the key object for the same
/// reason; we copy at most 15 bytes instead of heap-allocating).
#[derive(Clone, PartialEq, Eq)]
enum VolKey {
    Short([u8; 15], u8),
    Long(Box<[u8]>),
}

impl VolKey {
    fn of(key: &[u8]) -> Self {
        if key.len() <= 15 {
            let mut buf = [0u8; 15];
            buf[..key.len()].copy_from_slice(key);
            VolKey::Short(buf, key.len() as u8)
        } else {
            VolKey::Long(key.into())
        }
    }

    fn as_bytes(&self) -> &[u8] {
        match self {
            VolKey::Short(buf, len) => &buf[..*len as usize],
            VolKey::Long(boxed) => boxed,
        }
    }
}

/// The Db's key table (`Db::keys`) and expiry index (`Db::expires`), behind
/// one private wrapper so every key an INFO section touches is counted in one
/// place.
///
/// Production builds compile this away: the wrapper is a single-field newtype
/// and every method is a thin `#[inline]` delegation to the same `HashTable`
/// call the Db used to make, with no counter. Under `cfg(any(test, feature =
/// "test-hooks"))` each method that reads, writes, or scans a key bumps
/// `visits` once per key touched; `Db::key_visits` sums the two wrappers. The
/// point is that no per-accessor `note_key_visit()` call is needed (or
/// possible to forget): `Db::object`, `Db::dup_object`, every write lookup,
/// `free_effort_of`, `remove_entry`, the snapshot walks and the volatile
/// helpers all go through here.
///
/// `no_db_method_bypasses_the_key_table_wrapper` reads this file and fails if
/// a `Db` method reaches around the wrapper to the inner table.
struct KeyTable {
    table: HashTable,
    /// Test hook: keys touched through this table so far. Bumped by the
    /// wrapper, never by a caller.
    #[cfg(any(test, feature = "test-hooks"))]
    visits: std::cell::Cell<u64>,
}

impl KeyTable {
    fn new() -> Self {
        Self {
            table: HashTable::new(),
            #[cfg(any(test, feature = "test-hooks"))]
            visits: std::cell::Cell::new(0),
        }
    }

    #[cfg(any(test, feature = "test-hooks"))]
    fn note_visit(&self) {
        self.visits.set(self.visits.get() + 1);
    }

    #[cfg(not(any(test, feature = "test-hooks")))]
    #[inline(always)]
    fn note_visit(&self) {}

    #[cfg(any(test, feature = "test-hooks"))]
    fn visits(&self) -> u64 {
        self.visits.get()
    }

    #[cfg(any(test, feature = "test-hooks"))]
    fn reset_visits(&self) {
        self.visits.set(0);
    }

    // Key-touching accessors: one `note_visit` per key read, written, or
    // yielded by a scan. Production inlines the no-op away.
    fn get(&mut self, key: &[u8]) -> Option<EntryPtr> {
        self.note_visit();
        self.table.get(key)
    }

    fn find_ref(&mut self, key: &[u8]) -> Option<table::FindRef<'_>> {
        self.note_visit();
        self.table.find_ref(key)
    }

    fn insert(&mut self, entry: EntryPtr) {
        self.note_visit();
        self.table.insert(entry);
    }

    fn remove(&mut self, key: &[u8]) -> Option<EntryPtr> {
        self.note_visit();
        self.table.remove(key)
    }

    #[cfg(feature = "snapshot-thread")]
    fn remove_with<F: FnOnce(EntryPtr)>(&mut self, key: &[u8], on_remove: F) -> Option<EntryPtr> {
        self.note_visit();
        self.table.remove_with(key, on_remove)
    }

    fn scan_collect(&mut self, cursor: usize) -> (usize, Vec<EntryPtr>) {
        let (next, entries) = self.table.scan_collect(cursor);
        #[cfg(any(test, feature = "test-hooks"))]
        for _ in 0..entries.len() {
            self.note_visit();
        }
        (next, entries)
    }

    fn for_each<F: FnMut(EntryPtr)>(&self, f: F) {
        #[cfg(any(test, feature = "test-hooks"))]
        {
            let mut f = f;
            self.table.for_each(|entry| {
                self.note_visit();
                f(entry);
            });
        }
        #[cfg(not(any(test, feature = "test-hooks")))]
        self.table.for_each(f);
    }

    // Metadata/index accessors: they do not touch an individual key, so they
    // are not counted.
    fn len(&self) -> usize {
        self.table.len()
    }

    fn is_empty(&self) -> bool {
        self.table.is_empty()
    }

    fn policy(&self) -> ResizePolicy {
        self.table.policy()
    }

    fn set_policy(&mut self, policy: ResizePolicy) {
        self.table.set_policy(policy);
    }

    fn rehashing(&self) -> bool {
        self.table.rehashing()
    }

    fn table_bytes(&self) -> usize {
        self.table.table_bytes()
    }

    fn active_capacity(&self) -> usize {
        self.table.active_capacity()
    }

    fn child_buckets(&self) -> usize {
        self.table.child_buckets()
    }

    fn prefetch_bucket(&self, key: &[u8]) -> u64 {
        self.table.prefetch_bucket(key)
    }

    fn prefetch_entry(&self, hash: u64) {
        self.table.prefetch_entry(hash);
    }

    fn rehash_microseconds(&mut self, budget: u64) -> usize {
        self.table.rehash_microseconds(budget)
    }

    fn rehash_step(&mut self) -> bool {
        self.table.rehash_step()
    }

    #[cfg(feature = "snapshot-thread")]
    fn pause_inc(&mut self) {
        self.table.pause += 1;
    }

    #[cfg(feature = "snapshot-thread")]
    fn pause_dec(&mut self) {
        self.table.pause -= 1;
    }

    fn rehash_cursor(&self) -> Option<usize> {
        self.table.rehash_idx
    }

    #[cfg(feature = "snapshot-thread")]
    fn start_snapshot_access(&mut self) -> table::SnapshotView {
        self.table.start_snapshot_access()
    }

    #[cfg(feature = "snapshot-thread")]
    fn end_snapshot_access(&mut self) {
        self.table.end_snapshot_access();
    }

    #[cfg(feature = "snapshot-thread")]
    fn hard_expand_needed(&self) -> bool {
        self.table.hard_expand_needed()
    }

    #[cfg(feature = "snapshot-thread")]
    fn hard_expand_fill_pct(&self) -> u64 {
        self.table.hard_expand_fill_pct()
    }

    #[cfg(feature = "snapshot-thread")]
    fn snapshot_metadata_bytes(&self) -> usize {
        self.table.snapshot_metadata_bytes()
    }

    #[cfg(all(test, feature = "snapshot-thread"))]
    fn snapshot_chain_publishes(&self) -> usize {
        self.table.snapshot_chain_publishes
    }

    /// Consume the wrapper, e.g. to hand the table to the lazy-free path.
    fn into_inner(self) -> HashTable {
        self.table
    }
}

impl Default for KeyTable {
    fn default() -> Self {
        Self::new()
    }
}

pub struct Db {
    db_index: u32,
    /// The store this Db belongs to (MED-1). Every clone attached by this Db
    /// carries this owner, and every pump filters on it. `KvStore` stamps all
    /// sixteen Dbs with its own owner; a `Db` built standalone (`Db::new`) gets
    /// a fresh one.
    owner: view::Owner,
    keys: KeyTable,
    expires: KeyTable,
    /// `INFO keyspace` `avg_ttl` estimate (port of valkey-9.1.2
    /// `serverDb.expiry[KEYS].avg_ttl`): a running value the active-expire
    /// sampler folds samples into (`expire.c:activeExpireCycle`, the
    /// `avg_ttl_factor` table at expire.c:52-53 and the blend at
    /// expire.c:370-396). INFO reads it, so the read never walks the keyspace.
    avg_ttl: i64,
    /// Test hook: calls to [`Db::expire`] so far. The keyspace INFO regression
    /// test resets this and asserts INFO performs no per-key TTL lookups.
    #[cfg(any(test, feature = "test-hooks"))]
    expire_lookups: u64,
    /// Keys whose hash tracks field expiry (port of valkey-9.1.2
    /// `serverDb.keys_with_volatile_items`): a dense vec of key bytes (no
    /// hash-table slack, no per-key heap for short keys). Each tracked hash
    /// table's metadata holds its dense position (`vidx`), so removal is
    /// O(1); the position travels with the table on the clone-path swap
    /// (unlike C's robj index, nothing needs re-pointing). Iteration is only
    /// through the counting/uncounted accessors (see `volatile_index`), so a
    /// reintroduced O(M) scan is observed per element by `volatile_scan_count`.
    volatile_keys: volatile_index::VolatileKeys,
    /// Test hook: counts O(1) early returns from `update_volatile_tracking`
    /// (the key holds no live hashtable hash). The HIGH 1 regression test
    /// asserts every string overwrite/DEL over a large index takes this path:
    /// reintroducing the O(M) scan in place of the early return drops this
    /// count and fails the test, on top of the per-element scan count.
    #[cfg(any(test, feature = "test-hooks"))]
    volatile_early_returns: u64,
    /// Test hook: counts the debug-only leak-check scans in
    /// `update_volatile_tracking` (the `<= 1024 keys` path). These run only
    /// under `debug_assertions` on small indexes and are not hot-path scans,
    /// so they use this counter instead of `volatile_scans`: sharing one
    /// counter made the HIGH 1 regression test fail under Miri, where the
    /// index is scaled down into the gated range.
    #[cfg(any(test, feature = "test-hooks"))]
    volatile_debug_checks: u64,
    /// Test hook: live lazy set-membership probes (`Db::set_is_member`) so
    /// far. The P1-3a MEDIUM 8 regression test asserts SINTER/SINTERCARD
    /// probe the other inputs instead of materialising them: reintroducing
    /// the copy-every-input path leaves this at zero and fails the test.
    #[cfg(any(test, feature = "test-hooks"))]
    set_probe_count: u64,
    /// ADR-0010 (c) §2.2: keys whose value is a collection table large enough
    /// to attach at snapshot start. Key bytes only (no pointers), so a MOVE
    /// or RENAME moves it like any other key. Hysteresis: insert above
    /// 64 KiB, remove below 32 KiB, on an encoding change, or on unlink.
    large: std::collections::HashSet<Box<[u8]>>,
    /// Maintained charged bytes of `large` (`key.len() + Box overhead`), so
    /// `INFO memory`/`MEMORY` do not walk the index on every call (2b Opus L7).
    /// Updated on every insert/remove and reset with the Db on flush.
    large_index_charged: usize,
    epoch: u32,
    snapshot: Option<Snapshot>,
    #[cfg(feature = "snapshot-thread")]
    thread_snapshot: Option<ThreadSnapshot>,
    /// The control of the previous thread snapshot: a new one opens only after every view
    /// slot of the old one is done (ADR-0008).
    #[cfg(feature = "snapshot-thread")]
    last_control: Option<std::sync::Weak<snapshot_thread::ThreadControl>>,
    /// Hashtable value tables the executor froze for the active thread snapshot
    /// (P1-2b fix1): while a thread snapshot is active, executor reads must never
    /// mutate a hash value table, so the first read of an unvisited hashtable hash
    /// freezes it (`hashtable_freeze`) and records it here. Tables leave the set
    /// when their entry is recorded/retired, or in `end_thread_snapshot`.
    #[cfg(feature = "snapshot-thread")]
    frozen_tables: std::collections::HashSet<*mut encodings::hashtable::Hashtable>,
    entry_bytes: usize,
    /// Whether the next frees may go to the bio thread. The executor sets this from the
    /// `lazyfree-lazy-*` config that owns each site (user-del for DEL, server-del for
    /// overwrites, expire for expiry) before the call and resets it after; the default is
    /// synchronous. UNLINK sets it unconditionally. Single-threaded executor only: the bio
    /// thread never touches a Db.
    allow_async: bool,
}

/// Which open clones an epoch bump is allowed to see, checked inside the two
/// functions that bump (`start_thread_snapshot_inner` and `begin_snapshot`).
///
/// The guard is a parameter, not a caller-side convention: the bump functions
/// refuse an orphan (an open clone of this owner that the start does not own)
/// before the bump. `Unchecked` exists only in test builds; the scaffolds need
/// it to reach the backstops the public entries refuse.
pub(crate) enum BumpGuard {
    /// A non-attaching start: no clone of this owner may be open.
    Plain,
    /// An attaching start of run `r`: only clones counted to `(owner, r)` may
    /// be open.
    SameRun(view::RunId),
    /// Test scaffolds only. Does not exist in production builds.
    #[cfg(test)]
    #[allow(dead_code)] // Not constructed by the default build's test targets.
    Unchecked,
}

impl Db {
    pub fn new() -> Self {
        Self::new_for_index(0)
    }
    fn new_for_index(db_index: u32) -> Self {
        Self::new_for_index_owned(db_index, view::new_owner())
    }
    /// A Db stamped with an existing store owner (MED-1): `KvStore` uses one
    /// owner for all sixteen Dbs, and `flush`/`flush_async` keep it.
    fn new_for_index_owned(db_index: u32, owner: view::Owner) -> Self {
        list::ensure_registered();
        hash::ensure_registered();
        set::ensure_registered();
        Self {
            db_index,
            owner,
            keys: KeyTable::new(),
            expires: KeyTable::new(),
            avg_ttl: 0,
            #[cfg(any(test, feature = "test-hooks"))]
            expire_lookups: 0,
            volatile_keys: volatile_index::VolatileKeys::new(),
            #[cfg(any(test, feature = "test-hooks"))]
            volatile_early_returns: 0,
            #[cfg(any(test, feature = "test-hooks"))]
            volatile_debug_checks: 0,
            #[cfg(any(test, feature = "test-hooks"))]
            set_probe_count: 0,
            large: std::collections::HashSet::new(),
            large_index_charged: 0,
            epoch: 0,
            snapshot: None,
            #[cfg(feature = "snapshot-thread")]
            thread_snapshot: None,
            #[cfg(feature = "snapshot-thread")]
            frozen_tables: std::collections::HashSet::new(),
            #[cfg(feature = "snapshot-thread")]
            last_control: None,
            entry_bytes: 0,
            allow_async: false,
        }
    }
    /// Test-hooks: the owner this Db stamps on its clones (MED-1).
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn owner(&self) -> view::Owner {
        self.owner
    }
    /// Sets the async-free hint for the next mutating calls (see the field docs). The
    /// executor sets this from the owning `lazyfree-lazy-*` config per site.
    pub fn set_allow_async(&mut self, allow: bool) {
        self.allow_async = allow;
    }
    /// ADR-0010 (c) §2.2: a collection table eligible for a start-of-save
    /// attach: hash or set, hashtable-encoded (the same predicate as
    /// `lazyfree::should_free_async`).
    fn is_large_collection(ty: ObjType, enc: Encoding) -> bool {
        matches!(ty, ObjType::Hash | ObjType::Set) && enc == Encoding::Hashtable
    }

    /// ADR-0010 (c) §2.2 crossing-only index note. Insert when a collection
    /// table crosses 64 KiB upward; remove when it crosses 32 KiB downward or
    /// leaves the hashtable encoding — **except** a marked (attached) collection
    /// table, which always stays indexed so the M1 belt sees it at any size. A
    /// write to a small, unmarked collection therefore never hashes its key
    /// (G13 insurance), and the marker read happens only on the remove branch.
    fn note_large(&mut self, key: &[u8], before: usize, after: usize, ty: ObjType, enc: Encoding) {
        const HIGH: usize = 64 * 1024;
        const LOW: usize = 32 * 1024;
        let collection = Self::is_large_collection(ty, enc);
        let remove = (collection && after < LOW && before >= LOW) || (!collection && before >= LOW);
        // The insert path must run from empty; the remove path is guarded so a
        // small write never hashes a key when no large collection exists
        // (G13 insurance).
        if collection && after > HIGH && before <= HIGH {
            if self.large.insert(key.into()) {
                self.large_index_charged += Self::large_key_charge(key);
            }
        } else if !self.large.is_empty() && remove {
            // L3/H1: a marked table must never leave the index (the belt walks
            // the index, not every key). This is the only new marker read and
            // it sits on the remove branch; the non-crossing path is untouched.
            let keep_marked = collection && self.marked_collection_at(key);
            if !keep_marked && self.large.remove(key) {
                self.large_index_charged = self
                    .large_index_charged
                    .saturating_sub(Self::large_key_charge(key));
            }
        }
    }

    /// Whether the collection table currently at `key` is marked (attached to a
    /// clone). Only called from `note_large`'s remove branch, which established
    /// that `key` is a hashtable hash/set.
    fn marked_collection_at(&mut self, key: &[u8]) -> bool {
        let Some(entry) = self.keys.get(key) else {
            return false;
        };
        if entry.is_string() {
            return false;
        }
        let ht = entry.value_ptr().as_ptr() as *const encodings::hashtable::Hashtable;
        // SAFETY: the caller established this is a hashtable hash/set.
        unsafe { view::hashtable_is_marked(ht) }
    }

    /// Charged bytes for one `large` index entry (2b Opus L7).
    fn large_key_charge(key: &[u8]) -> usize {
        key.len() + std::mem::size_of::<Box<[u8]>>()
    }

    /// Test-hooks helper: index `key` as a stale/artificial large entry while
    /// keeping the maintained byte counter consistent (the production insert
    /// path is `note_large`).
    #[cfg(any(test, feature = "test-hooks"))]
    #[allow(dead_code)] // used only by the non-thread clone tests / external test-hooks drivers.
    pub(crate) fn debug_index_large_key(&mut self, key: &[u8]) {
        if self.large.insert(key.into()) {
            self.large_index_charged += Self::large_key_charge(key);
        }
    }

    /// The key index's charged bytes for `MEMORY` accounting: a maintained
    /// counter (not an O(|large|) walk per INFO; 2b Opus L7).
    fn large_index_bytes(&self) -> usize {
        self.large_index_charged
    }

    /// O(n) test-hooks invariant (ADR §2.2, I13/I15): every hashtable hash or
    /// set above 96 KiB has its key in `large`, and every indexed key still
    /// exists.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn debug_check_large_index(&self) {
        // L4: this is a test-only method (`cfg(test)`/`test-hooks`), so run the
        // O(n) walk in release test builds too. It is the only release-mode
        // cross-check of the maintained `large_index_charged` counter; the
        // normal build compiles none of this, so production pays nothing.
        let counted: usize = self.large.iter().map(|k| Self::large_key_charge(k)).sum();
        assert_eq!(
            counted, self.large_index_charged,
            "maintained large-index byte counter drifted"
        );
        let mut existing = std::collections::HashSet::new();
        self.keys.for_each(|e| {
            existing.insert(e.key().to_vec().into_boxed_slice());
            if Self::is_large_collection(e.obj_type(), e.encoding())
                && e.allocation_bytes() > 96 * 1024
            {
                assert!(
                    self.large.contains(e.key()),
                    "large index missing a collection table above 96 KiB"
                );
            }
        });
        for k in &self.large {
            assert!(
                existing.contains(k),
                "large index holds a key that no longer exists"
            );
        }
    }

    /// Test hook (2b L-c): whether the clone attached to `key`'s value table
    /// has started copying. The G12 MOVE test uses it to ensure the MOVE lands
    /// on an already-started Db-3 clone, not merely on any clone.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn debug_clone_started_for(&mut self, key: &[u8]) -> bool {
        let Some(entry) = self.keys.get(key) else {
            return false;
        };
        if entry.is_string() {
            return false;
        }
        // SAFETY: a non-string entry's value is its live table; the hook only
        // reads the executor-owned clone registry.
        let table = entry.value_ptr().as_ptr() as *const encodings::hashtable::Hashtable;
        view::debug_table_copy_started(table)
    }

    /// The free effort of the value at `key` (`None` for a missing key): the
    /// `lazyfreeGetFreeEffort` rule the async decision uses. Test hook.
    #[cfg(test)]
    pub(crate) fn free_effort_of(&mut self, key: &[u8]) -> Option<usize> {
        self.keys.get(key).map(lazyfree::free_effort)
    }
    pub fn len(&self) -> usize {
        self.keys.len()
    }
    pub fn expire_count(&self) -> usize {
        self.expires.len()
    }
    /// The running `avg_ttl` estimate `INFO keyspace` reports.
    /// port of valkey-9.1.2 server.c:genValkeyInfoString (keyspace) reads
    /// `db->expiry[KEYS].avg_ttl` (server.c:6748-6749); the value is O(1).
    pub fn avg_ttl(&self) -> i64 {
        self.avg_ttl
    }
    /// Folds one active-expire TTL sample into the running estimate.
    /// port of valkey-9.1.2 expire.c:activeExpireCycle: the `avg_ttl_factor`
    /// table is expire.c:52-53 and the blend is expire.c:374-394; `times` is
    /// Valkey's `update_avg_ttl_times` (1..=16).
    pub fn observe_avg_ttl(&mut self, sample: i64, times: usize) {
        if self.avg_ttl == 0 {
            self.avg_ttl = sample;
            return;
        }
        const AVG_TTL_FACTOR: [f64; 16] = [
            0.98, 0.9604, 0.941192, 0.922368, 0.903921, 0.885842, 0.868126, 0.850763, 0.833748,
            0.817073, 0.800731, 0.784717, 0.769022, 0.753642, 0.738569, 0.723798,
        ];
        let factor = AVG_TTL_FACTOR[times.clamp(1, 16) - 1];
        // expire.c:394 assigns the whole double expression to the `mstime_t`
        // field, so the sum is truncated only once: `sample + (old - sample) *
        // factor`. Truncating the product first would be off by one while the
        // estimate is rising (old < sample). C wraps on the `long long`
        // subtraction, so a near-`i64::MAX` sample must not panic in a debug
        // build (Opus §6.1).
        self.avg_ttl = (sample as f64 + self.avg_ttl.wrapping_sub(sample) as f64 * factor) as i64;
    }
    /// Clears the estimate when the DB has no expiring keys.
    /// port of valkey-9.1.2 expire.c:activeExpireCycle (`avg_ttl = 0` when
    /// `kvstoreSize(db->expires) == 0`, expire.c:311-313).
    pub fn reset_avg_ttl(&mut self) {
        self.avg_ttl = 0;
    }
    /// Test hook: `Db::expire` calls so far. The INFO keyspace regression test
    /// resets it and asserts the section performs no per-key TTL lookup.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn reset_expire_lookups(&mut self) {
        self.expire_lookups = 0;
    }
    /// Test hook: see [`Db::reset_expire_lookups`].
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn expire_lookups(&self) -> u64 {
        self.expire_lookups
    }
    /// Test hook: clear [`Db::key_visits`] before an INFO section is issued.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn reset_key_visits(&mut self) {
        self.keys.reset_visits();
        self.expires.reset_visits();
    }
    /// Test hook: see [`Db::reset_key_visits`]. Counts every key touched
    /// through the `keys` and `expires` wrappers (reads, writes, scan steps).
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn key_visits(&self) -> u64 {
        self.keys.visits() + self.expires.visits()
    }
    // port of valkey-9.1.2 db.c:dbTrackKeyWithVolatileItems
    /// Records that `key` holds a value with volatile (expiring sub-)items.
    pub fn track_key_with_volatile_items(&mut self, key: &[u8]) {
        self.update_volatile_tracking(key, true);
    }
    // port of valkey-9.1.2 db.c:dbUntrackKeyWithVolatileItems
    /// Records that `key` no longer holds volatile items (or is gone).
    pub fn untrack_key_with_volatile_items(&mut self, key: &[u8]) {
        self.update_volatile_tracking(key, false);
    }
    /// The live hashtable of the hash at `key`, if the key holds one.
    /// A detached shell (its value moved out by `take_object`, not yet
    /// removed) reads as absent; callers untrack while live instead.
    fn volatile_table(&mut self, key: &[u8]) -> Option<*mut encodings::hashtable::Hashtable> {
        let e = self.keys.get(key)?;
        if e.is_string() {
            return None;
        }
        if e.obj_type() != ObjType::Hash || e.encoding() != Encoding::Hashtable {
            return None;
        }
        // The table outlives the call (owned by this Db's keyspace). A
        // detached shell (take_object moved the value out) has a null value
        // pointer; `value_ptr` would panic, so use the nullable read.
        e.value_ptr_opt()
            .map(|p| p.as_ptr() as *mut encodings::hashtable::Hashtable)
    }
    /// Removes the dense entry at `idx` (swap-remove), re-pointing the moved
    /// key's table at its new position.
    fn unindex(&mut self, idx: usize) {
        let last = self.volatile_keys.len() - 1;
        self.volatile_keys.swap_remove(idx);
        if idx != last {
            let moved = self.volatile_keys[idx].as_bytes().to_vec();
            if let Some(ht) = self.volatile_table(&moved) {
                // SAFETY: table live (just looked up); we own the store.
                unsafe { hash::set_volatile_index(ht, Some(idx)) };
            }
            // A moved key without a live table is unreachable (every indexed
            // key holds one; removals untrack while live); it holds owned
            // bytes, so nothing dangles.
        }
    }
    // port of valkey-9.1.2 db.c:dbUpdateObjectWithVolatileItemsTracking
    /// Syncs the volatile index with the hash's current tracking state after a
    /// write (every transition in the E3 list ends here). The dense position
    /// travels with the table on the clone-path swap (unlike C's robj index
    /// at db.c:346-359): the key is unchanged by the swap.
    ///
    /// Like C (`if (old->type == OBJ_HASH && hashTypeHasVolatileFields(old))`
    /// before `dbUntrackKeyWithVolatileItems`, db.c), a key that does not
    /// hold a live hashtable hash returns in O(1) with no index scan:
    /// removals untrack while the table is still live (`remove_entry`,
    /// `take_object` before `detach_value`), so the index never holds such
    /// a key. The scan below only verifies that in small debug builds.
    pub fn update_volatile_tracking(&mut self, key: &[u8], has: bool) {
        let Some(ht) = self.volatile_table(key) else {
            // Gone, string, listpack, non-hash, or a detached shell: O(1)
            // return. Debug-only leak check (size-gated like
            // `debug_check_expires`, so the large-index test stays fast).
            // It is still a linear scan, so it uses the uncounted iterator
            // plus its own per-call counter (`volatile_debug_checks`): the
            // hot-path tripwire counts per visited element, and sharing it
            // would make the HIGH 1 regression test fail under Miri, where
            // the index is scaled into the gated range.
            #[cfg(any(test, feature = "test-hooks"))]
            {
                self.volatile_early_returns += 1;
            }
            if cfg!(debug_assertions) && self.volatile_keys.len() <= 1024 {
                #[cfg(any(test, feature = "test-hooks"))]
                {
                    self.volatile_debug_checks += 1;
                }
                debug_assert!(
                    self.volatile_keys
                        .iter_uncounted()
                        .all(|k| k.as_bytes() != key),
                    "volatile index leaked a dead key"
                );
            }
            return;
        };
        // SAFETY: table live in this Db (just looked up); we own the store.
        unsafe {
            match (hash::volatile_index(ht), has) {
                (None, true) => {
                    self.index_push(ht, key);
                }
                (Some(idx), _) => {
                    let verified =
                        idx < self.volatile_keys.len() && self.volatile_keys[idx].as_bytes() == key;
                    // The position is assigned at push and re-pointed at
                    // swap-remove, so staleness is unreachable; verify in
                    // debug (size-gated) and re-sync in O(1) otherwise. No
                    // release path relies on repair-by-scan.
                    if cfg!(debug_assertions) && self.volatile_keys.len() <= 1024 {
                        debug_assert!(verified, "stale volatile index position");
                    }
                    if verified {
                        // Position verified: already indexed.
                        if !has {
                            self.unindex(idx);
                            hash::set_volatile_index(ht, None);
                        }
                    } else {
                        hash::set_volatile_index(ht, None);
                        if has {
                            self.index_push(ht, key);
                        }
                    }
                }
                (None, false) => {}
            }
        }
    }
    /// Test hook: live element visits over the volatile index on the hot path
    /// so far. The counter is bumped inside the counting iterator (one per
    /// visited element), so a reintroduced O(M) scan shows up here exactly by
    /// its visit count; string overwrites/DELs visit zero elements.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn volatile_scan_count(&self) -> u64 {
        self.volatile_keys.scan_count()
    }
    /// Test hook: O(1) early returns from `update_volatile_tracking` so far.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn volatile_early_return_count(&self) -> u64 {
        self.volatile_early_returns
    }
    /// Test hook: debug-only leak-check scans so far (not hot-path scans).
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn volatile_debug_check_count(&self) -> u64 {
        self.volatile_debug_checks
    }
    /// Pushes `key` to the dense index and records the position in its table.
    ///
    /// # Safety
    /// `ht` is the live table of `key` (just looked up); we own the store.
    unsafe fn index_push(&mut self, ht: *mut encodings::hashtable::Hashtable, key: &[u8]) {
        let idx = self.volatile_keys.len();
        self.volatile_keys.push(VolKey::of(key));
        // SAFETY: caller contract.
        unsafe { hash::set_volatile_index(ht, Some(idx)) };
    }
    /// The number of keys with volatile items (`INFO keyspace`
    /// `keys_with_volatile_items`).
    pub fn volatile_count(&self) -> usize {
        self.volatile_keys.len()
    }
    /// Whether `key` is tracked in the volatile index (test/debug helper;
    /// the write paths use the table metadata directly). It scans, but it is
    /// not a hot-path scan, so it uses the uncounted iterator and never moves
    /// the HIGH 1 tripwire. It is still a key walk, so each visited element
    /// bumps `key_visits` (the INFO no-keys guard).
    pub fn has_volatile(&self, key: &[u8]) -> bool {
        self.volatile_keys.iter_uncounted().any(|k| {
            self.keys.note_visit();
            k.as_bytes() == key
        })
    }
    /// Up to `max` tracked keys starting at `cursor` (wrapping around),
    /// like the FIELDS job's scan from `db->expiry[FIELDS].cursor` over
    /// `db->keys_with_volatile_items`. Returns the keys and the next cursor
    /// (0 after a full pass, like C's cursor wrapping to 0).
    pub fn sample_volatile_keys(&self, cursor: usize, max: usize) -> (Vec<Vec<u8>>, usize) {
        let len = self.volatile_keys.len();
        if len == 0 || max == 0 {
            return (Vec::new(), 0);
        }
        let start = cursor % len;
        let n = max.min(len);
        let mut out = Vec::with_capacity(n);
        for i in 0..n {
            self.keys.note_visit();
            out.push(self.volatile_keys[(start + i) % len].as_bytes().to_vec());
        }
        let next = if start + n >= len { 0 } else { start + n };
        (out, next)
    }
    pub fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }
    pub fn policy(&self) -> ResizePolicy {
        self.keys.policy()
    }
    pub fn set_policy(&mut self, policy: ResizePolicy) {
        #[cfg(feature = "snapshot-thread")]
        if let Some(snapshot) = &mut self.thread_snapshot {
            snapshot.prior_policy = policy;
            return;
        }
        self.keys.set_policy(policy);
        self.expires.set_policy(policy);
    }
    fn active_epoch(&self) -> u32 {
        #[cfg(feature = "snapshot-thread")]
        if let Some(snapshot) = &self.thread_snapshot {
            return snapshot.epoch;
        }
        self.snapshot.as_ref().map_or(0, |s| s.epoch)
    }
    fn lru_needs_cas(&self) -> bool {
        #[cfg(feature = "snapshot-thread")]
        if self.thread_snapshot.is_some() {
            return true;
        }
        self.snapshot.is_some()
    }
    /// The body of both thread-build start entries: check the caller's
    /// [`BumpGuard`], end any previous view slot, bump the epoch and install
    /// the thread snapshot. The guard lives *here*, not in the callers, so the
    /// one function that bumps cannot be reached unguarded. The returned flag
    /// says whether an orphan was refused (the caller adds `request_abort` on
    /// the run-entry path; the plain entry is not itself aborted).
    ///
    /// An orphan is an open clone of this owner that the start does not own: a
    /// leftover clone would leave a table marked while the new epoch makes it
    /// unvisited, and ordered eviction could then free it under that live
    /// reader. `Plain` owns nothing; `SameRun(r)` owns exactly run `r`'s clones
    /// (so a same-run second Db is not refused). On an orphan
    /// [`refuse_orphan_at_start`] aborts every clone (`abort_all`, which clears
    /// the marker synchronously), logs once and counts.
    #[cfg(feature = "snapshot-thread")]
    fn start_thread_snapshot_inner(
        &mut self,
        control: Arc<snapshot_thread::ThreadControl>,
        guard: BumpGuard,
    ) -> (snapshot_thread::ThreadDbView, bool) {
        let open = view::open_count_for(self.owner);
        let own = match guard {
            BumpGuard::Plain => 0,
            BumpGuard::SameRun(run) => view::open_count_for_run(self.owner, run),
            #[cfg(test)]
            BumpGuard::Unchecked => open,
        };
        let mut orphan_refused = false;
        if open != own {
            refuse_orphan_at_start(&control);
            orphan_refused = true;
        }
        assert!(self.snapshot.is_none() && self.thread_snapshot.is_none());
        if let Some(old) = self.last_control.take().and_then(|w| w.upgrade()) {
            assert_eq!(
                old.open_views(),
                0,
                "a new snapshot opened while a view slot of the previous one is still open"
            );
        }
        self.last_control = Some(Arc::downgrade(&control));
        self.epoch = (self.epoch + 1) & ((1 << 29) - 1);
        if self.epoch == 0 {
            self.keys.for_each(|e| e.set_version(0));
            self.epoch = 1;
        }
        let prior_policy = self.keys.policy();
        self.keys.set_policy(ResizePolicy::Forbid);
        self.expires.set_policy(ResizePolicy::Forbid);
        let table = self.keys.start_snapshot_access();
        self.expires.pause_inc();
        self.thread_snapshot = Some(ThreadSnapshot {
            epoch: self.epoch,
            control,
            prior_policy,
        });
        let view = snapshot_thread::ThreadDbView {
            db: self.db_index,
            epoch: self.epoch,
            table,
        };
        (view, orphan_refused)
    }
    /// Thread-build start of a **non-attaching** snapshot.
    ///
    /// The orphan (H1) check is inside [`Db::start_thread_snapshot_inner`] with
    /// [`BumpGuard::Plain`]: a non-attaching start owns no clone, so any open
    /// clone of this owner is an orphan. The bump refuses it (`abort_all`, log
    /// once, count), then runs as usual; the new non-attaching snapshot is not
    /// itself aborted.
    #[cfg(feature = "snapshot-thread")]
    pub fn start_thread_snapshot(
        &mut self,
        control: Arc<snapshot_thread::ThreadControl>,
    ) -> snapshot_thread::ThreadDbView {
        self.start_thread_snapshot_inner(control, BumpGuard::Plain)
            .0
    }
    /// Thread-build start of save: [`Db::start_thread_snapshot`] plus the
    /// start-of-save attach of every large hash/set to the control's bound
    /// `Run`, **before** the reader is spawned (A4). The `Run` is bound by
    /// value to `control` with [`snapshot_thread::ThreadControl::attach_run`]
    /// (M1-1): a caller cannot re-pass a `Run` whose clones are still open.
    /// Attach is reachable only here (the clippy ban
    /// `keyspace::Db::start_thread_snapshot_run` has no production caller until
    /// 3-iv), so tests drive it directly.
    ///
    /// Order (binding):
    /// - (a) a non-clone-capable sink (KSS) is exactly
    ///   [`Db::start_thread_snapshot`] (invariant #10), so the same
    ///   [`BumpGuard::Plain`] orphan check runs;
    /// - (b) no bound `Run` is a release refusal (debug asserts): log once,
    ///   abort the control, and take the plain path (also `Plain`: nothing is
    ///   attached, so any open clone of this owner is an orphan);
    /// - (c) the A4 critical section (gate → sink) is opened **before** the
    ///   bump: on `spawned() || is_aborted() || sink.failed()` the sink lock is
    ///   dropped first, then this control's run is aborted (`abort_run`,
    ///   owner/run-scoped, not `abort_all`), the refusal logged and counted, the
    ///   control aborted, and the view returned without an attach;
    /// - (d) the bump runs under [`BumpGuard::SameRun`] (the guard is inside
    ///   [`Db::start_thread_snapshot_inner`]); an orphan refuses and aborts the
    ///   control with no attach. A same-run second Db legitimately sees the
    ///   first Db's clone in `open_count_for_run`, so it is not refused;
    /// - (e) otherwise the bio hooks, the debug index check, the M1-3 belt and
    ///   `attach_large` run, then the sink is re-locked to record the batch, all
    ///   under the same gate.
    ///
    /// Lock order is gate → sink (never sink → gate). The sink lock is held only
    /// for the pre-check and `record_clones`; `start_thread_snapshot_inner`
    /// takes no control lock.
    ///
    /// M1-3 belt: if a marked table still has `version < epoch` at
    /// `attach_large`, the binding was bypassed (the only reachable case is the
    /// test scaffold): `attach_large` aborts every clone, counts
    /// `orphan_refusals`, aborts the control and returns the refusal shape.
    #[cfg(feature = "snapshot-thread")]
    pub fn start_thread_snapshot_run(
        &mut self,
        control: Arc<snapshot_thread::ThreadControl>,
    ) -> snapshot_thread::ThreadDbView {
        // (a) L10: check clone capability BEFORE reading the bound run. A
        // non-clone-capable sink (KSS) needs no `Run` and must behave exactly
        // like `start_thread_snapshot`, with no panic. Its `Plain` guard refuses
        // an orphan left by an earlier run (A1).
        if !control.supports_clones() {
            return self.start_thread_snapshot(control);
        }
        // (b) L5: no bound run is a release refusal, not a panic. `debug_assert!`
        // catches it in debug; release logs once, aborts the control and starts
        // an unattached snapshot (nothing attaches, `open_count() == 0`). `Plain`
        // also refuses an orphan left by an earlier run (A2).
        let Some(run_id) = control.guard_run_id() else {
            debug_assert!(
                false,
                "start_thread_snapshot_run: bind the Run with control.attach_run first"
            );
            if !NO_RUN_REFUSAL_LOGGED.swap(true, Ordering::Relaxed) {
                eprintln!(
                    "thread snapshot: start_thread_snapshot_run called with no bound Run; \
                     refusing the in-flight save (L5)"
                );
            }
            control.request_abort();
            return self.start_thread_snapshot(control);
        };
        // (c) A4 critical section, opened BEFORE the bump: gate → sink, the same
        // order `spawn` uses. It is held from this pre-bump check through
        // `record_clones`, so a reader cannot appear between the check and the
        // attach. The sink lock is dropped before any registry call.
        let _gate = control.lock_attach_gate();
        let refused = {
            let sink = control.lock_sink();
            control.spawned() || control.is_aborted() || sink.failed()
        };
        if refused {
            // P2: the refusal is owner/run-scoped, not `abort_all`. Abort this
            // control's run before the bump so the table is not left marked
            // below the new epoch. The following `inner` (no attach) returns
            // the refusal shape.
            view::abort_run(run_id);
            if !A4_PREBUMP_REFUSAL_LOGGED.swap(true, Ordering::Relaxed) {
                eprintln!(
                    "thread snapshot: start_thread_snapshot_run refused before the epoch bump \
                     (the reader already spawned, the run is aborted, or the sink failed); \
                     aborting the in-flight save (A4/P2)"
                );
            }
            #[cfg(any(test, feature = "test-hooks"))]
            control.note_orphan_refusal();
            control.request_abort();
            return self
                .start_thread_snapshot_inner(Arc::clone(&control), BumpGuard::SameRun(run_id))
                .0;
        }
        // (d) Bump (self-guarded). An orphan refuses without attaching.
        let (view, orphan_refused) =
            self.start_thread_snapshot_inner(Arc::clone(&control), BumpGuard::SameRun(run_id));
        if orphan_refused {
            control.request_abort();
            return view;
        }
        // (e) Not refused: install hooks, run the belt, attach and record the
        // clones, all under the one A4 gate.
        self.install_attach_bio_hooks();
        #[cfg(any(test, feature = "test-hooks"))]
        if self.keys.len() <= 4096 {
            self.debug_check_large_index();
        }
        // M1-3 belt: refuse a marked, unvisited table before attaching anything.
        if self.attach_large_belt(view.epoch, &control) {
            return view;
        }
        let run = control
            .run()
            .expect("guard_run_id saw a bound run; it cannot vanish");
        let (batch, mut guard) = self.attach_large(run, view.epoch);
        let mut sink = control.lock_sink();
        match sink.record_clones(batch) {
            Ok(()) => guard.armed = false,
            Err(_batch) => {
                // Mark the control terminal and let the guard abort the run
                // (unmarking every table attached above).
                drop(sink);
                control.request_abort();
            }
        }
        view
    }
    /// Test scaffolding (H1): start a thread snapshot **without** the orphan
    /// refusal, so a test can reach `remove_entry`'s marked-but-unvisited
    /// backstop (the state the bump guard now refuses at both public entries).
    /// Never a production entry.
    #[cfg(all(test, feature = "snapshot-thread"))]
    fn start_thread_snapshot_unchecked(
        &mut self,
        control: Arc<snapshot_thread::ThreadControl>,
    ) -> snapshot_thread::ThreadDbView {
        self.start_thread_snapshot_inner(control, BumpGuard::Unchecked)
            .0
    }
    /// Test scaffolding (M3(b)): the real Opus P2d residual. Start a thread
    /// snapshot and attach the large tables while bypassing **both** the M1
    /// epoch-bump guard and the M1-3 `attach_large` belt. This is the only way
    /// to reach a marked-but-unvisited (`version < epoch`) table under a live
    /// reader claim; production refuses it at both entries. The control is also
    /// marked so the debug-only G11 "attached ⇒ visited" assert does not panic
    /// the reader that claims the residual table: G11 documents the production
    /// invariant this scaffold deliberately violates. Never a production entry.
    #[cfg(all(test, feature = "snapshot-thread"))]
    fn start_thread_snapshot_run_bypassing_belt(
        &mut self,
        control: Arc<snapshot_thread::ThreadControl>,
    ) -> snapshot_thread::ThreadDbView {
        assert!(
            control.supports_clones(),
            "the P2d scaffold needs a clone-capable sink"
        );
        control.set_g11_bypass_for_test();
        let view = self
            .start_thread_snapshot_inner(Arc::clone(&control), BumpGuard::Unchecked)
            .0;
        self.install_attach_bio_hooks();
        let _gate = control.lock_attach_gate();
        let mut sink = control.lock_sink();
        let run = control.run().expect("run bound by attach_run");
        // Deliberately no `attach_large_belt` here.
        let (batch, mut guard) = self.attach_large(run, view.epoch);
        match sink.record_clones(batch) {
            Ok(()) => guard.armed = false,
            Err(_batch) => {
                drop(sink);
                control.request_abort();
            }
        }
        view
    }
    #[cfg(feature = "snapshot-thread")]
    pub fn end_thread_snapshot(&mut self) {
        // Ending access frees the sequence side arrays and unpauses compaction, which a
        // live reader still uses. Refuse before touching anything, so the reader's memory
        // stays valid; callers wait for `is_scan_done` (or `abort_thread_snapshot`).
        if let Some(snapshot) = &self.thread_snapshot {
            assert!(
                snapshot.control.is_scan_done(),
                "end_thread_snapshot called before the snapshot scan is done"
            );
        }
        if let Some(snapshot) = self.thread_snapshot.take() {
            self.keys.end_snapshot_access();
            self.expires.pause_dec();
            self.keys.set_policy(snapshot.prior_policy);
            self.expires.set_policy(snapshot.prior_policy);
            // The reader is done (asserted above): release every executor-side table
            // freeze, so rehash/shrink/compaction resume normally.
            self.unfreeze_all_hash_tables();
        }
    }
    /// Abort this Db's thread snapshot: **abort every clone first** (A2), then
    /// wait for the reader and end the snapshot.
    ///
    /// `view::abort_all()` runs before `abort_and_wait` inside the `if let`, so
    /// the reader is never waited for with a clone still open: the clones are
    /// the only thing an executor pump could seal, so waiting first is the C5
    /// triangle. `abort_and_wait` itself never pumps (T5).
    #[cfg(feature = "snapshot-thread")]
    pub fn abort_thread_snapshot(&mut self) {
        if let Some(snapshot) = &self.thread_snapshot {
            // A2: abort the clones FIRST. `abort_and_wait` has no pump, so it
            // must not be entered with a clone open.
            view::abort_all();
            snapshot.control.abort_and_wait();
            self.end_thread_snapshot();
        }
    }
    /// M1-1/Q6: abort only **this Db's** thread snapshot, leaving every clone on
    /// the thread alone. [`Db::drop`] uses this: dropping a scratch Db must not
    /// kill another store's live clone run (Fable 2a §2.4). The public
    /// [`Db::abort_thread_snapshot`] adds the thread-wide `abort_all` first.
    #[cfg(feature = "snapshot-thread")]
    fn abort_thread_snapshot_only(&mut self) {
        if let Some(snapshot) = &self.thread_snapshot {
            // L2/M7: abort ONLY this control's run **before** the wait (A2), so
            // `abort_and_wait` is never entered with a clone of its own run
            // open. A Db drop must not touch another store's clones (Q6), so
            // this is owner/run-scoped, not `abort_all`.
            if let Some(run) = snapshot.control.run() {
                view::abort_run(run.id());
            }
            snapshot.control.abort_and_wait();
            self.end_thread_snapshot();
        }
    }
    /// H1 release backstop shared by `remove_entry`, `swap_entry` and
    /// `make_value_writable`: a **marked** table this run has not visited
    /// (`version < epoch`) must never be detached, swapped or cloned under a
    /// reader claim. Abort every clone first (`view::abort_all` clears the
    /// marker synchronously and never waits), log once and count. Returns
    /// whether it fired; callers then take the unvisited/claim path.
    ///
    /// This is the belt, not the invariant: the epoch-bump guard (and the M1-1
    /// run binding) keeps the state unreachable from production; the debug
    /// asserts at the sites document why. Here so the release build is safe if
    /// a new reachable route appears.
    #[cfg(feature = "snapshot-thread")]
    fn refuse_marked_unvisited(
        &self,
        control: &snapshot_thread::ThreadControl,
        entry: EntryPtr,
        epoch: u32,
    ) -> bool {
        if !(Self::entry_is_marked(entry) && entry.version() < epoch) {
            return false;
        }
        #[cfg(any(test, feature = "test-hooks"))]
        control.note_marked_unvisited_backstop();
        if !MARKED_UNVISITED_BACKSTOP_LOGGED.swap(true, Ordering::Relaxed) {
            eprintln!(
                "thread snapshot: detaching a marked but unvisited table under a \
                 reader claim was refused; aborting the in-flight save (H1)"
            );
        }
        view::abort_all();
        true
    }
    #[cfg(feature = "snapshot-thread")]
    fn abort_for_hard_expand(&mut self, key: &[u8], adds_expire: bool) {
        let key_hit = self.keys.get(key).is_none() && self.keys.hard_expand_needed();
        let expire_hit =
            adds_expire && self.expires.get(key).is_none() && self.expires.hard_expand_needed();
        if self.thread_snapshot.is_some() && (key_hit || expire_hit) {
            // ADR-0010 (c) 4b: count the kill once, not once per Db. The
            // first Db to abort the control is the kill event; later Dbs see
            // the already-aborted control and must not count it again.
            let already_killed = self
                .thread_snapshot
                .as_ref()
                .is_some_and(|snapshot| snapshot.control.is_aborted());
            if !already_killed {
                let fill = if key_hit {
                    self.keys.hard_expand_fill_pct()
                } else {
                    self.expires.hard_expand_fill_pct()
                };
                note_hard_expand_kill(fill);
            }
            self.abort_thread_snapshot();
        }
    }
    /// `expireIfNeeded()` probe and read in one table lookup (the two used to be two lookups
    /// of the same key): a missing key, a key whose deadline `is_due` (the caller then runs
    /// its own deletion path), or the value, with the LRU word refreshed when `touch`.
    // port of valkey-9.1.2 db.c:lookupKey (expireIfNeeded after the single dictFind)
    pub fn lookup_unless_due(
        &mut self,
        key: &[u8],
        touch: bool,
        is_due: impl FnOnce(i64) -> bool,
    ) -> Lookup {
        let Some(entry) = self.keys.get(key) else {
            return Lookup::Missing;
        };
        if entry.expire().is_some_and(is_due) {
            return Lookup::Due;
        }
        if touch && !no_touch() {
            entry.set_lru(lru_clock(), self.lru_needs_cas());
        }
        if !entry.is_string() {
            // A thread snapshot may be streaming this table on the reader: reads must
            // not mutate it (P1-2b fix1). Both hashtable types freeze here; each
            // helper is a no-op for the other type and encoding.
            self.maybe_freeze_hash(entry);
            self.maybe_freeze_set(entry);
            return Lookup::Object(entry.obj_type());
        }
        Lookup::Hit(entry.value())
    }
    /// Prefetch stage 1 for a key about to be looked up; returns the hash for `prefetch_entry`.
    pub fn prefetch_bucket(&self, key: &[u8]) -> u64 {
        self.keys.prefetch_bucket(key)
    }
    /// Prefetch stage 2, see `HashTable::prefetch_entry`.
    pub fn prefetch_entry(&self, hash: u64) {
        self.keys.prefetch_entry(hash)
    }
    /// The string value of `key`. A value object has no string bytes: it reads as absent
    /// here, so use [`Db::key_type`] or [`Db::contains`] to test for existence.
    pub fn get(&mut self, key: &[u8]) -> Option<Vec<u8>> {
        self.keys
            .get(key)
            .filter(|e| e.is_string())
            .map(EntryPtr::value)
    }
    /// Whether `key` exists, whatever its type.
    pub fn contains(&mut self, key: &[u8]) -> bool {
        self.keys.get(key).is_some()
    }
    /// The string value of `key`: `Ok(None)` for a missing key, and a [`WrongType`] error
    /// (not a panic) for a value object, which has no string bytes.
    pub fn get_string(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>, WrongType> {
        match self.keys.get(key) {
            None => Ok(None),
            Some(entry) if entry.is_string() => Ok(Some(entry.value())),
            Some(_) => Err(WrongType),
        }
    }
    /// Read a value and refresh its LRU word (`lookupKey()` without `LOOKUP_NOTOUCH`).
    pub fn get_touch(&mut self, key: &[u8]) -> Option<Vec<u8>> {
        let entry = self.keys.get(key)?;
        if !no_touch() {
            entry.set_lru(lru_clock(), self.lru_needs_cas());
        }
        entry.is_string().then(|| entry.value())
    }
    /// Test-only: refresh the LRU word of a string key, as a read does.
    #[cfg(all(test, feature = "snapshot-thread"))]
    pub(crate) fn get_touch_if_string(&mut self, key: &[u8]) {
        if self.keys.get(key).is_some_and(EntryPtr::is_string) {
            self.get_touch(key);
        }
    }
    /// The LRU word of a key (`robj->lru`).
    pub fn lru(&mut self, key: &[u8]) -> Option<u32> {
        self.keys.get(key).map(EntryPtr::lru)
    }
    pub fn get_ref(&mut self, key: &[u8]) -> Option<&[u8]> {
        let entry = self.keys.get(key)?;
        // SAFETY: `entry` points into `self.keys`, which is uniquely borrowed for this call;
        // nothing frees entries before the returned slice is done with.
        unsafe { entry.value_bytes() }
    }
    pub fn expire(&mut self, key: &[u8]) -> Option<i64> {
        #[cfg(any(test, feature = "test-hooks"))]
        {
            self.expire_lookups += 1;
        }
        self.keys.get(key).and_then(EntryPtr::expire)
    }
    pub fn encoding(&mut self, key: &[u8]) -> Option<Encoding> {
        self.keys.get(key).map(EntryPtr::encoding)
    }
    /// Request size of the key's object allocation (robj, optional expire slot, embedded key and
    /// embedded value) and the byte length of its value. The allocator size class and the
    /// separate SDS allocation of a raw value are the caller's concern.
    pub fn object_layout(&mut self, key: &[u8]) -> Option<ObjectLayout> {
        self.keys.get(key).map(|e| ObjectLayout {
            encoding: e.encoding(),
            object_size: e.size(),
            value_len: e.value_len(),
            sds: e.sds_state(),
        })
    }
    /// Attaches a writer-streamed spine view of a large unvisited quicklist to the
    /// default-build snapshot (ADR-0008 step 4): copies the spine into a view slot, marks the
    /// list and enqueues a `Chunk::View` for the writer, with no whole-value encode. The
    /// caller then mutates at once; the unshare/orphan protocol keeps the view's leaves alive
    /// until the writer drops the view. The sink enqueue never waits; a `Busy` answer (only a
    /// non-RDB sink reports one) retries with no lock held, a `Failed` one aborts.
    ///
    /// The caller checked the entry is unvisited, a large quicklist, and carries no live tag
    /// of a previous snapshot (a live tag is never overwritten: I1).
    #[allow(clippy::disallowed_methods)] // FUNNEL: I14 wait pump; reached only with `&mut Db`.
    fn attach_legacy_view(snapshot: &mut Snapshot, db: u32, owner: view::Owner, entry: EntryPtr) {
        // A write hook never parks, so it attaches regardless of back-pressure: the enqueue
        // below never waits, and the view's estimate charges it exactly as in 5b.
        // SAFETY: the executor owns the list exclusively (`&mut self` at every caller), and
        // the caller checked it is unvisited, so nobody writes it for the copy.
        let view = unsafe {
            list::attach_view(
                entry.value_ptr(),
                entry.key(),
                entry.expire(),
                db,
                &snapshot.open_views,
            )
        };
        // SAFETY: as above; the executor owns the (now visited) list.
        unsafe { list::mark_list(entry.value_ptr()) };
        snapshot.views_attached += 1;
        let epoch = snapshot.epoch;
        let mut pending: Option<Box<dyn StreamedRecord>> = Some(Box::new(view));
        while let Some(record) = pending.take() {
            match snapshot.sink.record_streamed(record) {
                snapshot_stream::StreamedStatus::Admitted => entry.set_version(epoch),
                snapshot_stream::StreamedStatus::Busy(record) => {
                    // SAFETY: `attach_legacy_view` is reached only from
                    // `record_before_write` with `&mut Db`; no write handle is live.
                    if unsafe { wait_sink_pumping(&*snapshot.sink, owner) } {
                        pending = Some(record);
                        continue;
                    }
                    drop(record);
                    snapshot.sink.abort_sink();
                }
                snapshot_stream::StreamedStatus::Failed(record) => {
                    drop(record);
                    snapshot.sink.abort_sink();
                }
            }
        }
    }
    /// Record-before-write for a write that replaces `entry`. `charged` says the write adds
    /// memory (a replacement), so under a thread snapshot it may have to record the pre-image
    /// synchronously when the retire queue is full. A deletion or an overwrite passes `false`:
    /// the whole object is retired and the reader still has it queued (ADR-0007 section 3),
    /// so there is no synchronous record and nothing is charged against the limit. A legacy
    /// (executor-driven) snapshot has no reader and always records here.
    #[allow(clippy::disallowed_methods)] // FUNNEL: I14 wait pump; `&mut self` is the witness.
    fn record_before_write(&mut self, entry: EntryPtr, move_value: bool, charged: bool) {
        #[cfg(feature = "snapshot-thread")]
        if let Some(snapshot) = &self.thread_snapshot {
            if snapshot.control.is_aborted() {
                self.abort_thread_snapshot();
            } else if charged
                && entry.version() < snapshot.epoch
                && snapshot
                    .control
                    .would_exceed_limit(entry.allocation_bytes())
            {
                snapshot.control.record_synchronously(
                    entry,
                    self.db_index,
                    snapshot.epoch,
                    self.owner,
                );
            }
            return;
        }
        let _ = charged;
        if self.snapshot.as_ref().is_some_and(|s| s.sink.failed()) {
            self.abort_snapshot();
            return;
        }
        // A large quicklist met by a write hook (DEL, overwrite, RENAME/MOVE, EXPIRE/PERSIST):
        // attach a writer-streamed spine view and mutate at once (ADR-0008 step 4), with no
        // whole-value encode. A list still tagged by a previous snapshot keeps the old path:
        // its tag is never overwritten while live (I1).
        // SAFETY: the executor owns the entry (`&mut self`); `has_live_view` only reads it.
        let needs_view = self.snapshot.as_ref().is_some_and(|s| {
            entry.version() < s.epoch
                && !entry.is_string()
                && list::is_quicklist(entry.obj_type(), entry.encoding())
                && entry.allocation_bytes() > s.clone_max
                && unsafe { !list::has_live_view(entry.value_ptr()) }
        });
        if needs_view {
            let owner = self.owner;
            if let Some(s) = &mut self.snapshot {
                Self::attach_legacy_view(s, self.db_index, owner, entry);
            }
            if self
                .snapshot
                .as_ref()
                .is_some_and(|s| s.sink.failed() || s.sink.aborted())
            {
                self.abort_snapshot();
            }
            return;
        }
        // `record_raw` never parks: on `Busy` the executor waits with no sink lock held
        // (the default `DbSink` is `Rc<RefCell<...>>`, not a mutex, and its
        // `wait_not_hard_blocked` clones the wait handle under a short borrow that is
        // never held across the wait) and retries; the loop below cannot deadlock a
        // token holder that needs no lock to enqueue.
        let mut abort = false;
        if let Some(s) = &mut self.snapshot
            && entry.version() < s.epoch
        {
            // Invariant #4: computed only on the pre-image path (a write to an
            // attached key sees the marked old entry, but it is already visited
            // and skips the encode).
            debug_assert!(
                !Self::entry_is_marked(entry),
                "attached ⇒ visited: pre-image encode of a marked table"
            );
            // `record_raw` never parks: on `Busy` (the over-cap slot is held) wait with
            // no sink lock held and retry. This runs on the executor without holding any
            // sink mutex or `RefCell` borrow (see `DbSink::park_not_hard_blocked`), so
            // the wait cannot deadlock a token holder. Objects loop below; over-cap
            // strings pre-wait before detaching (a `Busy` retry must never lose a moved
            // SDS), so their single `record_raw` owns the slot on this single-producer
            // thread.
            use snapshot_stream::SinkRecord;
            // Peek the gate before detaching: moving the SDS out of the entry and then
            // hitting `Busy` would lose the pre-image on retry.
            let over_cap_string = entry.is_string()
                && entry
                    .value_len()
                    .saturating_add(entry.key().len())
                    .saturating_add(64)
                    > s.sink.hard_cap();
            // SAFETY: `record_before_write` holds `&mut Db`; no write handle is
            // live, and every attached table belongs to this executor's store.
            if over_cap_string
                && s.sink.hard_blocked()
                && !unsafe { wait_sink_pumping(&*s.sink, self.owner) }
            {
                abort = true;
            } else {
                let value = if move_value && entry.value_len() >= snapshot_stream::MOVE_MIN_BYTES {
                    entry.detach_raw().map(|raw| {
                        self.entry_bytes -= raw.allocation_bytes();
                        ValueRef::Moved(raw)
                    })
                } else {
                    None
                };
                let value = value.unwrap_or_else(|| {
                    // SAFETY: `entry` is live in the table and is not mutated before `value` is
                    // handed to the sink on the next line.
                    unsafe { entry.value_ref() }
                });
                if matches!(&value, ValueRef::Object(_)) {
                    // `ObjRef` is a borrow handle (`Copy`), so a `Busy` retry re-encodes
                    // without moving the original value.
                    let ValueRef::Object(obj) = value else {
                        unreachable!("matched as an object above")
                    };
                    loop {
                        match s.sink.record_raw(
                            self.db_index,
                            entry.key(),
                            ValueRef::Object(obj),
                            entry.expire(),
                        ) {
                            SinkRecord::Admitted => {
                                entry.set_version(s.epoch);
                                break;
                            }
                            SinkRecord::Busy => {
                                // SAFETY: `record_before_write` holds `&mut Db`.
                                if unsafe { wait_sink_pumping(&*s.sink, self.owner) } {
                                    continue;
                                }
                                abort = true;
                                break;
                            }
                            SinkRecord::Failed => {
                                abort = true;
                                break;
                            }
                        }
                    }
                } else {
                    match s
                        .sink
                        .record_raw(self.db_index, entry.key(), value, entry.expire())
                    {
                        SinkRecord::Admitted => entry.set_version(s.epoch),
                        SinkRecord::Busy => {
                            // Backstop: small strings never touch the slot and over-cap
                            // strings pre-waited above, so `Busy` here aborts loudly
                            // instead of losing a moved value on retry.
                            debug_assert!(
                                false,
                                "gated strings pre-wait for the slot before detaching"
                            );
                            abort = true;
                        }
                        SinkRecord::Failed => abort = true,
                    }
                }
            }
        }
        if abort {
            self.abort_snapshot();
        }
    }
    fn remove_entry(&mut self, key: &[u8]) -> bool {
        // ADR-0010 (c) §2.2: first statement, key argument only, before both
        // the retire branch and the destroy (the index never holds a pointer
        // into the value). Guarded so the common path pays no SipHash.
        if !self.large.is_empty() && self.large.remove(key) {
            self.large_index_charged = self
                .large_index_charged
                .saturating_sub(Self::large_key_charge(key));
        }
        #[cfg(feature = "snapshot-thread")]
        if let Some(snapshot) = &self.thread_snapshot {
            let Some(old) = self.keys.get(key) else {
                return false;
            };
            let bytes = old.allocation_bytes();
            if old.expire().is_some() {
                self.expires.remove(key);
            }
            let control = Arc::clone(&snapshot.control);
            let db = self.db_index;
            let epoch = snapshot.epoch;
            // A deletion or overwrite: the pre-image is not charged against the limit while
            // it is unvisited, so this never waits behind a large value.
            let recorded = old.version() >= epoch;
            // The table leaves the keyspace with the retired entry: forget the read
            // freeze (the reader serialises it read-only from the queue; unfreezing
            // could resume a shrink under its iteration).
            self.forget_retired_hash_table(old);
            // Untrack while the table is still live (the dense index needs its
            // metadata position); the retired entry keeps readable state for the
            // snapshot reader, which never touches the index. This must run before
            // the detach below: `update_volatile_tracking` finds the table through
            // the key, and a detached shell returns early, leaking the key in the
            // volatile index (A1/T3).
            self.update_volatile_tracking(key, false);
            #[cfg(any(test, feature = "test-hooks"))]
            if !recorded
                && Self::is_large_collection(old.obj_type(), old.encoding())
                && bytes > 96 * 1024
            {
                control.note_pending_large_retire();
            }
            // A1: a marked (attached) table is detached and freed here, on the
            // executor, so `hashtable_release` adopts and pins it for the clone
            // (AdoptLocal). The reader then frees only the shell; handing it the
            // marked table would panic "hashtable_release on a table marked by
            // another thread" (T2). Retire charges the shell only (T7).
            //
            // H1 backstop (the BELT, not the invariant): a marked table this run
            // has NOT visited must not be detached under a reader claim. That is
            // the P1d shape: the reader won the claim and is reading the live
            // table; `detach_value` would race it (Miri-confirmed data race at
            // entry.rs:523/540) and leave it a null shell the reader then
            // dereferences (P1a). Abort every clone first: `view::abort_all`
            // clears the marker synchronously and never waits, so the detach
            // branch below is skipped and the entry takes the unvisited pending
            // path. The reader finishes its claimed value, then frees the now
            // unmarked table at drain (`classify_marked_release` → `Orphan`, a
            // normal free). The invariant guard at the epoch bump keeps this
            // state from arising in the first place; other sites (`swap_entry`,
            // `make_value_writable`, `clone_into_new_entry`) are why it exists.
            //
            // L5: note the order below — `note_pending_large_retire` above has
            // already run for this `!recorded` entry, so an I13/T11 test on this
            // shape observes `pending_large_retires == 1` before the backstop.
            //
            // L11/A1: `forget_retired_hash_table` and `update_volatile_tracking`
            // above run before this belt on purpose (A1 fixes that order). They
            // touch only executor-side metadata (`HashMeta.vidx`, the volatile
            // index), which the reader's encode never reads, so they are
            // outside the claim protocol. The first dereference the claim
            // actually protects (`detach_value`) is after the belt.
            self.refuse_marked_unvisited(&control, old, epoch);
            let retire_bytes = if Self::entry_is_marked(old) {
                let (ty, enc) = (old.obj_type(), old.encoding());
                let value = old.detach_value();
                // SAFETY: the executor owns the detach; the marked table's clone
                // adopts it inside `hashtable_release`.
                unsafe { value::ops_for(ty, enc).free(value) };
                old.allocation_bytes()
            } else if recorded && list::drop_viewed_quicklist(old) {
                // A visited list whose view is still open: drop the value here
                // (O(nodes), the shared leaves become orphans) and retire only the
                // shell, so the retire limit is not charged with a value the reader
                // would free behind the view encode.
                old.allocation_bytes()
            } else {
                bytes
            };
            self.keys
                .remove_with(key, |entry| {
                    control.retire(entry, retire_bytes, false, db, epoch)
                })
                .expect("entry still present");
            self.entry_bytes -= bytes;
            if recorded {
                control.wait_below_limit(self.owner);
            }
            return true;
        }
        // Untrack while the table is still live (the dense index needs its
        // metadata position).
        self.update_volatile_tracking(key, false);
        let Some(old) = self.keys.remove(key) else {
            return false;
        };
        if old.expire().is_some() {
            self.expires.remove(key);
        }
        self.entry_bytes -= old.allocation_bytes();
        // Port of valkey-9.1.2 db.c:dbGenericDelete's async arm (`freeObjAsync`): above
        // `LAZYFREE_THRESHOLD` the unlinked entry goes to the bio thread when the owning
        // site allowed it (`allow_async`); small values and disallowed sites free here.
        // A value with a live snapshot view is still safe to hand over: after this unlink
        // the executor never touches it again, the reader only reads its spine copy, and
        // the drop orphans shared leaves through the registry mutex (see `lazyfree`).
        if self.allow_async && lazyfree::should_free_async(old) {
            lazyfree::submit(old);
        } else {
            // SAFETY: both indexes have been unlinked; no snapshot reader exists on this path.
            unsafe { old.destroy() };
        }
        true
    }
    /// Debug-only invariant: an entry is in `expires` iff `expire().is_some()`. Counting
    /// walks the whole keyspace, so it only runs on small databases.
    fn debug_check_expires(&self) {
        if cfg!(debug_assertions) && self.keys.len() <= 256 {
            let mut with_expire = 0;
            self.keys
                .for_each(|e| with_expire += usize::from(e.expire().is_some()));
            debug_assert_eq!(self.expires.len(), with_expire, "expires index out of sync");
        }
    }
    pub fn set(&mut self, key: &[u8], value: &[u8], expire: Option<i64>) {
        self.set_string(key, value, expire, StrKind::Auto, None);
    }
    /// Store a string in raw encoding even when its bytes are a canonical integer.
    pub fn set_raw(&mut self, key: &[u8], value: &[u8], expire: Option<i64>) {
        self.set_string(key, value, expire, StrKind::Raw, None);
    }
    /// SDS allocation state of a raw string that was grown after creation.
    pub fn sds_state(&mut self, key: &[u8]) -> Option<SdsState> {
        self.keys.get(key).and_then(EntryPtr::sds_state)
    }
    /// Replace or add a string value the way `db.c:dbSetValue`/`dbAdd` followed by `setExpire`
    /// do: the previous object is kept when neither it nor the new value is an embstr, and
    /// otherwise the new object is created with the previous expire of the key.
    // port of valkey-9.1.2 db.c:dbSetValue
    pub fn set_string(
        &mut self,
        key: &[u8],
        value: &[u8],
        expire: Option<i64>,
        kind: StrKind,
        sds: Option<SdsState>,
    ) {
        // Valkey never stores a negative expire; -1 means none. One rule everywhere:
        // membership in `expires` is `expire().is_some()` on the normalised value.
        let expire = normalize_expire(expire);
        #[cfg(feature = "snapshot-thread")]
        self.abort_for_hard_expand(key, expire.is_some());
        let mut spec = StringSpec {
            kind,
            sds,
            ..StringSpec::default()
        };
        if let Some(old) = self.keys.get(key) {
            // `val->lru = old->lru` (db.c:dbSetValue) after the lookup of the command refreshed
            // the LRU word of the old object: both are the current clock.
            // `val->encoding != EMBSTR` for the keyless value object.
            let value_is_embstr = kind != StrKind::Raw
                && value.len() <= 116
                && !(kind == StrKind::Auto && entry::is_canonical_int(value));
            if old.encoding() != Encoding::Embstr && !value_is_embstr {
                spec.reserve_slot = old.has_expire_slot();
            } else {
                spec.ghost_expire = old.expire().is_some();
            }
            self.record_before_write(old, true, false);
            assert!(self.remove_entry(key));
        }
        let version = self.active_epoch();
        let e = EntryPtr::create(key, value, expire, version, spec);
        self.entry_bytes += e.allocation_bytes();
        self.keys.insert(e);
        if expire.is_some() {
            self.expires.insert(e);
        }
        self.debug_check_expires();
    }
    /// Benchmark hook/replace split for SET of an existing entry.
    pub fn set_timed(
        &mut self,
        key: &[u8],
        value: &[u8],
        expire: Option<i64>,
    ) -> (std::time::Duration, std::time::Duration) {
        let expire = normalize_expire(expire);
        #[cfg(feature = "snapshot-thread")]
        self.abort_for_hard_expand(key, expire.is_some());
        let hook_start = std::time::Instant::now();
        let old = self.keys.get(key);
        if let Some(old) = old {
            self.record_before_write(old, true, false);
        }
        let hook = hook_start.elapsed();
        let replace_start = std::time::Instant::now();
        if old.is_some() {
            assert!(self.remove_entry(key));
        }
        let e = EntryPtr::new(key, value, expire, self.active_epoch());
        self.entry_bytes += e.allocation_bytes();
        self.keys.insert(e);
        if expire.is_some() {
            self.expires.insert(e);
        }
        self.debug_check_expires();
        (hook, replace_start.elapsed())
    }
    pub fn delete(&mut self, key: &[u8]) -> bool {
        let Some(old) = self.keys.get(key) else {
            return false;
        };
        self.record_before_write(old, true, false);
        assert!(self.remove_entry(key));
        self.debug_check_expires();
        true
    }
    pub fn set_expire(&mut self, key: &[u8], expire: Option<i64>) -> bool {
        self.set_expire_shared(key, expire, false)
    }
    /// `setExpire()`; `value_shared` says the value object has another reference (a pending
    /// zero-copy reply), so a raw string is duplicated when the expire slot has to be added.
    // port of valkey-9.1.2 db.c:setExpire
    pub fn set_expire_shared(
        &mut self,
        key: &[u8],
        expire: Option<i64>,
        value_shared: bool,
    ) -> bool {
        let expire = normalize_expire(expire);
        #[cfg(feature = "snapshot-thread")]
        self.abort_for_hard_expand(key, expire.is_some());
        let Some(old) = self.keys.get(key) else {
            return false;
        };
        if old.expire() == expire {
            return true;
        }
        if !old.is_string() {
            return self.set_object_expire(key, old, expire);
        }
        self.record_before_write(old, false, true);
        #[cfg(feature = "snapshot-thread")]
        let unvisited = self
            .thread_snapshot
            .as_ref()
            .is_some_and(|s| old.version() < s.epoch);
        #[cfg(not(feature = "snapshot-thread"))]
        let unvisited = false;
        if !unvisited && old.set_expire_in_place(expire) {
            if old.expire().is_some() {
                if self.expires.get(key).is_none() {
                    self.expires.insert(old);
                }
            } else {
                self.expires.remove(key);
            }
            self.debug_check_expires();
            return true;
        }
        let value = old.value();
        // port of valkey-9.1.2 object.c:objectSetKeyAndExpire (the encoding is preserved)
        let kind = match old.encoding() {
            Encoding::Int => StrKind::Auto,
            Encoding::Embstr => StrKind::NoInt,
            Encoding::Raw => StrKind::Raw,
            enc => unreachable!("set_expire_shared on a {enc:?} value"),
        };
        let spec = StringSpec {
            kind,
            sds: if value_shared { None } else { old.sds_state() },
            lru: Some(old.lru()),
            reserve_slot: old.has_expire_slot(),
            ..StringSpec::default()
        };
        let new = EntryPtr::create(
            key,
            &value,
            expire,
            if unvisited {
                self.active_epoch()
            } else {
                old.version()
            },
            spec,
        );
        let old_bytes = old.allocation_bytes();
        let new_bytes = new.allocation_bytes();
        if old.expire().is_some() {
            self.expires.remove(key);
        }
        let reference = self.keys.find_ref(key).expect("entry still present");
        #[cfg(feature = "snapshot-thread")]
        if let Some(snapshot) = &self.thread_snapshot {
            let control = Arc::clone(&snapshot.control);
            let db = self.db_index;
            let epoch = snapshot.epoch;
            // Strings only: a marked collection table never reaches this retire.
            debug_assert!(!Self::entry_is_marked(old));
            reference.replace_with(new, || control.retire(old, old_bytes, true, db, epoch));
            self.entry_bytes = self.entry_bytes - old_bytes + new_bytes;
            if expire.is_some() {
                self.expires.insert(new);
            }
            control.wait_below_limit(self.owner);
            self.debug_check_expires();
            return true;
        }
        reference.replace(new);
        self.entry_bytes = self.entry_bytes - old_bytes + new_bytes;
        if expire.is_some() {
            self.expires.insert(new);
        }
        // SAFETY: the keys slot now points to new; old had no expire slot (that is why
        // in-place failed), so it was never in `expires`.
        unsafe {
            old.destroy();
        }
        self.debug_check_expires();
        true
    }
    /// The object type of a key (strings are `ObjType::String`).
    pub fn key_type(&mut self, key: &[u8]) -> Option<ObjType> {
        self.keys.get(key).map(EntryPtr::obj_type)
    }

    /// The snapshot epoch a write must respect: values with a lower version are frozen.
    /// Zero when no thread snapshot is active.
    fn frozen_epoch(&self) -> u32 {
        #[cfg(feature = "snapshot-thread")]
        if let Some(snapshot) = &self.thread_snapshot {
            return snapshot.epoch;
        }
        0
    }

    /// Executor-side freeze of a hashtable hash for an active thread snapshot (P1-2b
    /// fix1, CRITICAL): while a thread snapshot is active, executor reads must never
    /// mutate a hash value table, because the reader may be iterating that same table
    /// (`HashtableOps::rdb_dump` walks it with an unsafe iterator). A `hashtable_find`
    /// rehash step, an HSCAN/HRANDFIELD shrink or a compaction under the reader is a
    /// data race (UB) and can miss or duplicate fields.
    ///
    /// The design rule is that executor reads never mutate a hashtable value: the first
    /// executor read of an unvisited hashtable hash freezes it (`hashtable_freeze` =
    /// `pause_rehash` + `pause_auto_shrink` + `pause_compaction`), which makes every
    /// read path non-mutating by construction (find skips its rehash step, scan's
    /// pause/resume pair stays balanced without shrinking, compaction sites are
    /// skipped) and arms M2's abort-shrink guard. A visited hash needs no freeze: the
    /// reader skips it, so visiting also releases an earlier freeze. Tables recorded
    /// here are unfrozen when their entry is recorded/retired, or at snapshot end.
    ///
    /// Soundness: only the executor touches the three counters; the reader's paths
    /// (`rdb_dump`, `hashtable_next`, `hashtable_size`, `hashtable_mem_usage`) never
    /// read them, so the counter writes race with nothing. The fingerprint checked by
    /// `hashtable_cleanup_iterator` covers only table pointers, sizes and bucket
    /// counts, not the pause counters, so freezing never disturbs a live iteration.
    /// In the default build (no concurrent reader) this is a no-op.
    fn maybe_freeze_hash(&mut self, entry: EntryPtr) {
        #[cfg(feature = "snapshot-thread")]
        if let Some(snapshot) = &self.thread_snapshot {
            if entry.is_string()
                || (entry.obj_type() != ObjType::Hash && entry.obj_type() != ObjType::Set)
                || entry.encoding() != Encoding::Hashtable
            {
                return;
            }
            // SAFETY: `entry` is live in this Db (`&mut self`); the value pointer is
            // the live table.
            let ht = entry.value_ptr().as_ptr() as *mut encodings::hashtable::Hashtable;
            if entry.version() >= snapshot.epoch {
                self.unfreeze_hash_table(ht);
            } else if self.frozen_tables.insert(ht) {
                // SAFETY: by the argument above; freezing only pauses future
                // rehash/shrink/compaction, it moves no entry.
                unsafe { encodings::hashtable::hashtable_freeze(ht) };
            }
        }
        #[cfg(not(feature = "snapshot-thread"))]
        let _ = entry;
    }

    /// As [`Db::maybe_freeze_hash`] for a set table: a thread snapshot may be
    /// streaming it on the reader, so executor reads must not mutate it
    /// (rehash/shrink/compaction pause). No-op for other encodings and in the
    /// default build.
    fn maybe_freeze_set(&mut self, entry: EntryPtr) {
        #[cfg(feature = "snapshot-thread")]
        if let Some(snapshot) = &self.thread_snapshot {
            if entry.is_string()
                || entry.obj_type() != ObjType::Set
                || entry.encoding() != Encoding::Hashtable
            {
                return;
            }
            // SAFETY: `entry` is live in this Db (`&mut self`); the value pointer is
            // the live table.
            let ht = entry.value_ptr().as_ptr() as *mut encodings::hashtable::Hashtable;
            if entry.version() >= snapshot.epoch {
                self.unfreeze_hash_table(ht);
            } else if self.frozen_tables.insert(ht) {
                // SAFETY: by the argument above; freezing only pauses future
                // rehash/shrink/compaction, it moves no entry.
                unsafe { encodings::hashtable::hashtable_freeze(ht) };
            }
        }
        #[cfg(not(feature = "snapshot-thread"))]
        let _ = entry;
    }

    /// Releases one executor-side freeze: the table is live in this Db and its entry
    /// is visited, so the reader will never iterate it again and normal rehash/shrink
    /// behaviour can resume. No-op for tables this snapshot did not freeze.
    #[cfg(feature = "snapshot-thread")]
    fn unfreeze_hash_table(&mut self, ht: *mut encodings::hashtable::Hashtable) {
        if self.frozen_tables.remove(&ht) {
            // SAFETY: frozen by `maybe_freeze_hash` on this same executor; the counter
            // writes race nothing (see above), and the entry is visited so the reader
            // skips it: a resumed shrink moves entries no reader looks at.
            unsafe { encodings::hashtable::hashtable_unfreeze(ht) };
        }
    }

    /// Drops a retired entry's table from the freeze set without unfreezing it: the
    /// table is dead (the reader serialises it read-only from the retire queue and
    /// then destroys it), so unfreezing could resume a shrink under the reader's
    /// iteration. Shell retires that move the value to a new entry keep the table
    /// tracked (the pointer stays valid and frozen). Covers hashtable hashes and
    /// hashtable sets alike: a frozen set table left here would be unfrozen after
    /// the reader freed it (use-after-free at snapshot end).
    #[cfg(feature = "snapshot-thread")]
    fn forget_retired_hash_table(&mut self, entry: EntryPtr) {
        if entry.is_string()
            || (entry.obj_type() != ObjType::Hash && entry.obj_type() != ObjType::Set)
            || entry.encoding() != Encoding::Hashtable
        {
            return;
        }
        if self.thread_snapshot.is_none() {
            return;
        }
        if let Some(ptr) = entry.value_ptr_opt() {
            self.frozen_tables
                .remove(&(ptr.as_ptr() as *mut encodings::hashtable::Hashtable));
        }
    }

    /// Unfreezes every table this snapshot froze. The reader has finished its scan
    /// (`end_thread_snapshot` asserts it), so no reader iteration is live; each table
    /// is live in this Db or already forgotten at retire time.
    #[cfg(feature = "snapshot-thread")]
    fn unfreeze_all_hash_tables(&mut self) {
        for ht in std::mem::take(&mut self.frozen_tables) {
            // SAFETY: as in `unfreeze_hash_table`; the set holds only tables frozen by
            // this snapshot that outlived it.
            unsafe { encodings::hashtable::hashtable_unfreeze(ht) };
        }
    }

    /// Test-only: how many executor-frozen tables are currently tracked. A retire
    /// (DEL/overwrite/`swap_entry`) must forget its table, so after one the count
    /// drops; anything left here at snapshot end is unfrozen, which is a
    /// use-after-free when the table already died with its retired entry.
    #[cfg(all(test, feature = "snapshot-thread"))]
    pub(crate) fn frozen_table_count(&self) -> usize {
        self.frozen_tables.len()
    }

    /// Reads a value object without writing it. Under a snapshot an unvisited value is
    /// frozen, so the type must read it without mutating (no in-place decompression, no
    /// rehash step: ADR-0007 section 3).
    pub fn object(&mut self, key: &[u8]) -> Option<ObjRef<'_>> {
        let entry = self.keys.get(key)?;
        if entry.is_string() {
            return None;
        }
        // As in `lookup_unless_due`: a thread-snapshot read must not mutate the table.
        self.maybe_freeze_hash(entry);
        self.maybe_freeze_set(entry);
        // SAFETY: `&mut self` keeps the table, and so the entry, untouched while the handle
        // lives; the entry is live because it was just found.
        Some(unsafe { entry.object() })
    }

    /// Installs a value object at `key`, replacing a value of any type, with the optional
    /// absolute expire. The Db takes ownership of `value`.
    ///
    /// # Safety
    /// `value` must be a live object of exactly the layout the [`ValueOps`] registered for
    /// (`ty`, `enc`) expect, not owned by anything else.
    pub unsafe fn set_object(
        &mut self,
        key: &[u8],
        ty: ObjType,
        enc: Encoding,
        value: std::ptr::NonNull<u8>,
        expire: Option<i64>,
    ) {
        // MED-1 install-side guard (I14 half 2). A marked (attached) table may
        // be installed only into a Db of the store that owns its clone. A
        // same-thread MOVE/RENAME across stores otherwise defeats the `&mut`
        // witness store A's pump relies on: A's pump would copy the table while
        // store B holds a live write handle on it (P1). Kill the in-flight save
        // instead (the same response as `flush`/`swap_dbs`). Same-store moves
        // are unchanged: the clone travels with the table.
        let mut marked_collection = false;
        if Self::is_large_collection(ty, enc) {
            let ht = value.as_ptr() as *const encodings::hashtable::Hashtable;
            // SAFETY: a Hash/Set hashtable value is its live table.
            if unsafe { view::hashtable_is_marked(ht) } {
                marked_collection = true;
                match view::clone_owner(ht) {
                    Some(owner) if owner == self.owner => {}
                    Some(_) => abort_cross_store_move(),
                    None => panic!(
                        "a marked table has no clone in this thread's registry: a marked \
                         table cannot leave its owning thread (`OwnedObject` is !Send)"
                    ),
                }
            }
        }
        let expire = normalize_expire(expire);
        #[cfg(feature = "snapshot-thread")]
        self.abort_for_hard_expand(key, expire.is_some());
        let mut reserve_slot = false;
        if let Some(old) = self.keys.get(key) {
            reserve_slot = old.has_expire_slot();
            self.record_before_write(old, false, false);
            assert!(self.remove_entry(key));
        }
        let e = EntryPtr::create_object(
            key,
            ty,
            enc,
            value,
            expire,
            self.active_epoch(),
            None,
            reserve_slot,
        );
        let installed_bytes = e.allocation_bytes();
        self.entry_bytes += installed_bytes;
        self.keys.insert(e);
        if expire.is_some() {
            self.expires.insert(e);
        }
        // ADR-0010 (c) §2.2: a freshly installed collection table above
        // 64 KiB enters the large index (a MOVEd-in table included).
        self.note_large(key, 0, installed_bytes, ty, enc);
        // L3/H1: a **marked** collection install is indexed at any size, so the
        // index holds every marked collection table of the Db (the M1 belt walks
        // it). This reuses the marker read already done for the cross-store
        // check: no extra marker load. The default build keeps the entry inert.
        if marked_collection && self.large.insert(key.into()) {
            self.large_index_charged += Self::large_key_charge(key);
        }
        // port of valkey-9.1.2 db.c:dbSetValue (db.c:376-383) and
        // dbAddRDBLoad (db.c:290): the installed object decides the tracking.
        self.update_volatile_tracking(key, hash::object_has_volatile(ty, enc, value));
        self.debug_check_expires();
    }

    /// Prepares a value object for mutation and returns the write handle (ADR-0007 section 3).
    ///
    /// While a snapshot is active and the value is unvisited, its internals are frozen:
    /// * a small value (up to `snapshot-clone-max-bytes`) is **cloned into a new entry** that
    ///   replaces the old one in its slot (the old entry is retired for the reader), so the
    ///   handle writes the clone and no pointer is swapped inside a live entry;
    /// * a large value is **recorded before the write** under its SNAP_CLAIM: the pre-image is
    ///   serialised and appended, the version marked, and only then is it mutated in place. If
    ///   the reader is serialising it right now, this waits for that one value only.
    pub fn write_object(&mut self, key: &[u8]) -> Option<ObjWrite<'_>> {
        let entry = self.keys.get(key)?;
        if entry.is_string() {
            return None;
        }
        Some(self.write_entry(key, entry))
    }

    /// [`Db::write_object`] for an entry already found by the caller (one table probe).
    pub(crate) fn write_entry(&mut self, key: &[u8], entry: EntryPtr) -> ObjWrite<'_> {
        let entry = self.make_value_writable(key, entry);
        self.mark_view_list(entry);
        let before = entry.allocation_bytes();
        let epoch = self.frozen_epoch();
        ObjWrite {
            db: self,
            entry,
            before,
            epoch,
        }
    }

    /// Installs `object` at `key`, replacing a value of any type, with the optional absolute
    /// expire. The Db takes ownership of the object.
    pub fn set_owned_object(&mut self, key: &[u8], object: OwnedObject, expire: Option<i64>) {
        let (ty, enc, ptr) = object.into_parts();
        // SAFETY: an `OwnedObject` is a live object of exactly the registered layout, owned by
        // nobody else; ownership moves to the Db here.
        unsafe { self.set_object(key, ty, enc, ptr, expire) };
    }

    /// A deep copy of the value object at `key` (`None` for a string or a missing key). Reads
    /// the original only, so it is allowed on a value a snapshot has not visited.
    pub fn dup_object(&mut self, key: &[u8]) -> Option<OwnedObject> {
        let entry = self.keys.get(key)?;
        if entry.is_string() {
            return None;
        }
        let (ty, enc) = (entry.obj_type(), entry.encoding());
        // SAFETY: `entry` is live; cloning only reads the object, which is either writable
        // (the executor owns it) or frozen and read-only for everybody.
        let copy = unsafe { value::ops_for(ty, enc).clone_value(entry.value_ptr()) };
        // SAFETY: `clone_value` returns an independent object of the same layout.
        Some(unsafe { OwnedObject::from_raw(ty, enc, copy) })
    }

    /// Removes the value object at `key` from the keyspace and returns it (`None` for a string
    /// or a missing key): RENAME and MOVE of a non-string key. The object itself moves (no
    /// copy) unless a snapshot has not visited it yet, in which case the snapshot reader
    /// still needs the original and the caller gets a copy.
    pub fn take_object(&mut self, key: &[u8]) -> Option<OwnedObject> {
        let entry = self.keys.get(key)?;
        if entry.is_string() {
            return None;
        }
        // ADR-0010 (c) §2.2: after the missing/string early returns and
        // before `record_before_write`/`detach_value` (A7). The value leaves
        // this key; `set_object` re-notes it at the destination.
        if !self.large.is_empty() && self.large.remove(key) {
            self.large_index_charged = self
                .large_index_charged
                .saturating_sub(Self::large_key_charge(key));
        }
        let (ty, enc) = (entry.obj_type(), entry.encoding());
        #[cfg(feature = "snapshot-thread")]
        let mut frozen = self
            .thread_snapshot
            .as_ref()
            .is_some_and(|s| entry.version() < s.epoch);
        #[cfg(not(feature = "snapshot-thread"))]
        let frozen = false;
        // A large quicklist is not copied: claim it, attach a spine view for the reader and
        // move the header (the view tag moves with it), ADR-0008.
        #[cfg(feature = "snapshot-thread")]
        if frozen && list::is_quicklist(ty, enc) {
            let snapshot = self
                .thread_snapshot
                .as_ref()
                .expect("frozen implies a snapshot");
            let (control, epoch) = (Arc::clone(&snapshot.control), snapshot.epoch);
            if entry.allocation_bytes() > control.clone_max() {
                if control.is_aborted()
                    || !control.record_for_write(entry, self.db_index, epoch, self.owner)
                {
                    self.abort_thread_snapshot();
                }
                frozen = false;
            }
        }
        // A large hashtable hash is not copied either: recording the pre-image visits
        // it, so the reader skips it and the object itself can move (P1-2b fix1,
        // MEDIUM). Without this the executor deep-copies the whole table here.
        #[cfg(feature = "snapshot-thread")]
        if frozen && ty == ObjType::Hash && enc == Encoding::Hashtable {
            let snapshot = self
                .thread_snapshot
                .as_ref()
                .expect("frozen implies a snapshot");
            let (control, epoch) = (Arc::clone(&snapshot.control), snapshot.epoch);
            if entry.allocation_bytes() > control.clone_max() {
                if control.is_aborted()
                    || !control.record_for_write(entry, self.db_index, epoch, self.owner)
                {
                    self.abort_thread_snapshot();
                } else {
                    // Recorded: the reader will skip it; the move path below releases
                    // the read freeze.
                    self.maybe_freeze_hash(entry);
                }
                frozen = false;
            }
        }
        // A large hashtable set is not copied either: recording the pre-image visits
        // it, so the reader skips it and the object itself can move (the same
        // known limitation as hashes until ADR-0010). Without this the executor
        // deep-copies the whole table here.
        #[cfg(feature = "snapshot-thread")]
        if frozen && ty == ObjType::Set && enc == Encoding::Hashtable {
            let snapshot = self
                .thread_snapshot
                .as_ref()
                .expect("frozen implies a snapshot");
            let (control, epoch) = (Arc::clone(&snapshot.control), snapshot.epoch);
            if entry.allocation_bytes() > control.clone_max() {
                if control.is_aborted()
                    || !control.record_for_write(entry, self.db_index, epoch, self.owner)
                {
                    self.abort_thread_snapshot();
                } else {
                    // Recorded: the reader will skip it; the move path below releases
                    // the read freeze.
                    self.maybe_freeze_set(entry);
                }
                frozen = false;
            }
        }
        let object = if frozen {
            // Invariant #4: an attached value is visited, so the copy path must
            // never run on a marked table (the clone owns the pre-image).
            debug_assert!(
                !Self::entry_is_marked(entry),
                "attached ⇒ visited: take_object copy of a marked table"
            );
            // SAFETY: as in `dup_object`; the original stays with the entry for the reader.
            let copy = unsafe { value::ops_for(ty, enc).clone_value(entry.value_ptr()) };
            // SAFETY: an independent object of the same layout.
            unsafe { OwnedObject::from_raw(ty, enc, copy) }
        } else {
            // A legacy snapshot records the pre-image now; then nobody else reads the value.
            self.record_before_write(entry, false, false);
            self.mark_view_list(entry);
            // The move path runs only on visited entries (the reader skips them), so a
            // frozen table can resume here: the detached object leaves visited.
            self.maybe_freeze_hash(entry);
            self.maybe_freeze_set(entry);
            let before = entry.allocation_bytes();
            // Untrack while the table is still live (O(1) through its
            // `vidx`, like C's `objectHasVolatileItems` guard before
            // untracking); the later `remove_entry` then sees a detached
            // shell and returns in O(1) with no scan.
            self.update_volatile_tracking(key, false);
            let ptr = entry.detach_value();
            self.entry_bytes -= before - entry.allocation_bytes();
            // The moved table leaves untracked: the target key re-tracks on
            // install (`set_owned_object`). The untrack above already
            // cleared a live position; belt-and-braces for clarity.
            if ty == ObjType::Hash && enc == Encoding::Hashtable {
                // SAFETY: `ptr` is the live table just detached; we own it.
                unsafe {
                    hash::set_volatile_index(
                        ptr.as_ptr() as *mut encodings::hashtable::Hashtable,
                        None,
                    )
                };
            }
            // SAFETY: the entry gave up its (live, writable) object to us.
            unsafe { OwnedObject::from_raw(ty, enc, ptr) }
        };
        assert!(self.remove_entry(key));
        self.debug_check_expires();
        Some(object)
    }

    /// Test-only: a write handle with no snapshot preparation, to show that the frozen-value
    /// assertion fires for a mutator that skipped [`Db::write_object`].
    #[cfg(all(test, feature = "snapshot-thread"))]
    pub(crate) fn write_object_unprepared(&mut self, key: &[u8]) -> Option<ObjWrite<'_>> {
        let entry = self.keys.get(key)?;
        let before = entry.allocation_bytes();
        let epoch = self.frozen_epoch();
        Some(ObjWrite {
            db: self,
            entry,
            before,
            epoch,
        })
    }

    /// `ensure_marked` (ADR-0008) for a list a view may share leaves with, before a write, a
    /// take or a drop. The mutators mark as well; this is the explicit entry-point call.
    #[inline]
    fn mark_view_list(&mut self, entry: EntryPtr) {
        let snapshot_active = self.snapshot.is_some();
        #[cfg(feature = "snapshot-thread")]
        let snapshot_active = snapshot_active || self.thread_snapshot.is_some();
        if snapshot_active
            && !entry.is_string()
            && list::is_quicklist(entry.obj_type(), entry.encoding())
        {
            // SAFETY: the executor owns the list (`&mut self`).
            unsafe { list::mark_list(entry.value_ptr()) };
        }
        let _ = entry;
    }

    /// Returns the entry whose value may now be mutated: `entry` itself, or its clone.
    fn make_value_writable(&mut self, key: &[u8], entry: EntryPtr) -> EntryPtr {
        #[cfg(feature = "snapshot-thread")]
        if let Some(snapshot) = &self.thread_snapshot {
            let (control, epoch) = (Arc::clone(&snapshot.control), snapshot.epoch);
            if control.is_aborted() {
                self.abort_thread_snapshot();
                return entry;
            }
            if entry.version() >= epoch {
                // Visited: the reader will skip it, so release any read freeze (a
                // concurrent reader-record may have frozen it after our last look).
                self.maybe_freeze_hash(entry);
                self.maybe_freeze_set(entry);
                return entry;
            }
            // Invariant #4 for the thread build: an attached (marked) table is
            // visited at attach, so the unvisited branch below never sees one.
            // The release backstop keeps a new route safe.
            self.refuse_marked_unvisited(&control, entry, epoch);
            debug_assert!(
                !Self::entry_is_marked(entry),
                "attached ⇒ visited: make_value_writable on a marked table"
            );
            if entry.allocation_bytes() <= control.clone_max() {
                return self.clone_into_new_entry(key, entry, &control, epoch);
            }
            if !control.record_for_write(entry, self.db_index, epoch, self.owner) {
                self.abort_thread_snapshot();
            } else {
                // Recorded: the reader will skip it, so resume normal table behaviour.
                self.maybe_freeze_hash(entry);
                self.maybe_freeze_set(entry);
            }
            return entry;
        }
        let _ = key;
        // A legacy snapshot records the pre-image synchronously; with none active this
        // does nothing.
        self.record_before_write(entry, false, true);
        entry
    }

    /// Clone-then-mutate for a small unvisited value: a deep copy goes into a new entry with
    /// version `epoch`, which takes the old entry's slot; `expires` is re-pointed and the old
    /// entry retired. A hash's volatile-field index would be re-pointed here too.
    #[cfg(feature = "snapshot-thread")]
    fn clone_into_new_entry(
        &mut self,
        key: &[u8],
        old: EntryPtr,
        control: &Arc<snapshot_thread::ThreadControl>,
        epoch: u32,
    ) -> EntryPtr {
        // A replacement adds memory, so it is charged against the limit like the other
        // replacements and may record the pre-image synchronously when the queue is full.
        self.record_before_write(old, false, true);
        if old.version() >= epoch || self.thread_snapshot.is_none() {
            // Recorded synchronously (now visited and writable in place), or the
            // snapshot ended: release any read freeze in both cases.
            self.maybe_freeze_hash(old);
            self.maybe_freeze_set(old);
            return old; // recorded synchronously: writable in place, or the snapshot ended
        }
        let (ty, enc) = (old.obj_type(), old.encoding());
        // SAFETY: `old` is a live unvisited entry; unvisited values are frozen, so reading
        // and cloning it is race-free.
        let copy = unsafe { value::ops_for(ty, enc).clone_value(old.value_ptr()) };
        // The clone replaces the entry at the same key, so the dense
        // volatile-index position travels with the table (unlike COPY and
        // frozen-`take_object` copies, which start untracked): the dense
        // slot keeps pointing at this key.
        if ty == ObjType::Hash && enc == Encoding::Hashtable {
            // SAFETY: both tables live and owned here (`old` by the Db,
            // `copy` by us until it is installed below).
            unsafe {
                hash::set_volatile_index(
                    copy.as_ptr() as *mut encodings::hashtable::Hashtable,
                    hash::volatile_index(
                        old.value_ptr().as_ptr() as *mut encodings::hashtable::Hashtable
                    ),
                )
            };
        }
        let new = EntryPtr::create_object(
            key,
            ty,
            enc,
            copy,
            old.expire(),
            epoch,
            Some(old.lru()),
            old.has_expire_slot(),
        );
        self.swap_entry(key, old, new, control, epoch);
        new
    }

    /// Puts `new` in `old`'s slot of `keys`, re-points `expires`, retires `old` and fixes the
    /// byte count. `old` stays readable for the reader until it frees it.
    #[cfg(feature = "snapshot-thread")]
    fn swap_entry(
        &mut self,
        key: &[u8],
        old: EntryPtr,
        new: EntryPtr,
        control: &Arc<snapshot_thread::ThreadControl>,
        epoch: u32,
    ) {
        let (old_bytes, new_bytes) = (old.allocation_bytes(), new.allocation_bytes());
        if old.expire().is_some() {
            self.expires.remove(key);
        }
        // As in `remove_entry`: the old table retires with the entry, so forget the
        // read freeze without resuming (the reader serialises it read-only).
        self.forget_retired_hash_table(old);
        // I13/T11: an unvisited large collection is never retired pending.
        #[cfg(any(test, feature = "test-hooks"))]
        if old.version() < epoch
            && Self::is_large_collection(old.obj_type(), old.encoding())
            && old_bytes > 96 * 1024
        {
            control.note_pending_large_retire();
        }
        // Small swap values only: an attached (marked) table takes the other path.
        // The release backstop keeps this safe if a new route reaches it.
        self.refuse_marked_unvisited(control, old, epoch);
        debug_assert!(!Self::entry_is_marked(old));
        let reference = self.keys.find_ref(key).expect("entry still present");
        let db = self.db_index;
        reference.replace_with(new, || control.retire(old, old_bytes, true, db, epoch));
        self.entry_bytes = self.entry_bytes - old_bytes + new_bytes;
        if new.expire().is_some() {
            self.expires.insert(new);
        }
        control.wait_below_limit(self.owner);
        self.debug_check_expires();
    }

    /// `setExpire()` on a value object. The value is first made writable under the snapshot
    /// rule (cloned or recorded); the expire then goes in place when the entry has a slot, and
    /// otherwise a new entry shell is built around the same value object.
    // port of valkey-9.1.2 db.c:setExpire
    fn set_object_expire(&mut self, key: &[u8], old: EntryPtr, expire: Option<i64>) -> bool {
        let entry = self.make_value_writable(key, old);
        if entry.set_expire_in_place(expire) {
            if entry.expire().is_some() {
                if self.expires.get(key).is_none() {
                    self.expires.insert(entry);
                }
            } else {
                self.expires.remove(key);
            }
            self.debug_check_expires();
            return true;
        }
        // No slot: rebuild the shell around the same value. The old shell keeps no value.
        let total = entry.allocation_bytes();
        let (ty, enc) = (entry.obj_type(), entry.encoding());
        let value = entry.detach_value();
        let shell = entry.allocation_bytes();
        let new = EntryPtr::create_object(
            key,
            ty,
            enc,
            value,
            expire,
            entry.version(),
            Some(entry.lru()),
            false,
        );
        // (An entry that had no expire slot was never in `expires`.)
        let reference = self.keys.find_ref(key).expect("entry still present");
        #[cfg(feature = "snapshot-thread")]
        if let Some(snapshot) = &self.thread_snapshot {
            let control = Arc::clone(&snapshot.control);
            let (db, epoch) = (self.db_index, snapshot.epoch);
            // The value was moved to `new`, not freed: the old shell holds no
            // value (so `entry_is_marked` is false for the wrong reason).
            debug_assert!(
                entry.value_ptr_opt().is_none(),
                "a detached shell still holds its value"
            );
            reference.replace_with(new, || control.retire(entry, shell, true, db, epoch));
            self.entry_bytes = self.entry_bytes - total + new.allocation_bytes();
            if expire.is_some() {
                self.expires.insert(new);
            }
            control.wait_below_limit(self.owner);
            self.debug_check_expires();
            return true;
        }
        let _ = shell;
        reference.replace(new);
        self.entry_bytes = self.entry_bytes - total + new.allocation_bytes();
        if expire.is_some() {
            self.expires.insert(new);
        }
        // SAFETY: the slot now points to `new`; the old shell had no expire slot, so it was
        // never in `expires`, and its value pointer is null.
        unsafe { entry.destroy() };
        self.debug_check_expires();
        true
    }
    pub fn start_snapshot(&mut self, sink: Box<dyn SnapshotSink>) {
        self.start_snapshot_with_clone_max(sink, DEFAULT_CLONE_MAX_BYTES);
    }
    /// [`Db::start_snapshot`] with an explicit `snapshot-clone-max-bytes` threshold: quicklists
    /// above it are attached as writer-streamed spine views (ADR-0008 step 4).
    ///
    /// This wrapper never attaches large hashtable clones: v1 is scheme C only,
    /// and production reaches attach exclusively through
    /// [`Db::start_snapshot_run`]. The server calls this wrapper when
    /// `clone_attach` is off (the default).
    pub fn start_snapshot_with_clone_max(&mut self, sink: Box<dyn SnapshotSink>, clone_max: usize) {
        self.begin_snapshot(sink, clone_max, BumpGuard::Plain);
    }
    /// Start a scheme-C snapshot that also attaches every large hashtable
    /// Install the bio view hooks attach needs. Cheap and spawns no thread;
    /// `attach_in` debug-asserts the hooks are installed. `Ok` (including
    /// "already installed by us") is fine; any other `Err` is a wiring bug that
    /// the hook contract says must be reported, never ignored.
    fn install_attach_bio_hooks(&self) {
        if let Err(conflict) = lazyfree::install_view_bio_hooks() {
            #[cfg(any(test, feature = "test-hooks"))]
            let forced = lazyfree::view_bio_hook_conflict_forced();
            #[cfg(not(any(test, feature = "test-hooks")))]
            let forced = false;
            if !forced && lazyfree::view_bio_hooks_installed() {
                // Our own earlier install: the first hook set stays in force.
            } else {
                report_view_bio_hook_conflict(&conflict);
            }
        }
    }

    /// 3-iv default-build belt: before `attach_large`'s already-marked skip,
    /// refuse a marked entry whose `version < epoch`. Such a table was marked by
    /// this run in an earlier Db and MOVEd here before this Db's bump. The index
    /// holds every marked collection table at any size (`set_object` indexes a
    /// marked install). Aborts every clone (`abort_all` clears the marker), logs
    /// once, counts `debug_legacy_orphan_refusals`, and returns `true`; the
    /// caller aborts the sink so the save reports err, and attaches nothing.
    #[cfg(not(feature = "snapshot-thread"))]
    fn begin_snapshot_belt(&mut self, epoch: u32) -> bool {
        let keys: Vec<Box<[u8]>> = self.large.iter().cloned().collect();
        for key in keys {
            let Some(entry) = self.keys.get(&key) else {
                continue;
            };
            if entry.is_string() {
                continue;
            }
            let (ty, enc) = (entry.obj_type(), entry.encoding());
            if !Self::is_large_collection(ty, enc) {
                continue;
            }
            // SAFETY: a non-string entry's value is its live table.
            let ht = entry.value_ptr().as_ptr() as *mut encodings::hashtable::Hashtable;
            // SAFETY: `ht` is a live table; the predicate is "marked at the
            // bump by THIS store, not visited by this run". A table marked by
            // another owner/thread (the stale-index skip shape) is not this
            // save's orphan; `attach_large` skips it as before.
            if !unsafe { view::hashtable_is_marked(ht) } || entry.version() >= epoch {
                continue;
            }
            if view::clone_owner(ht) != Some(self.owner) {
                continue;
            }
            #[cfg(any(test, feature = "test-hooks"))]
            LEGACY_ORPHAN_REFUSALS.fetch_add(1, Ordering::Relaxed);
            if !LEGACY_ORPHAN_REFUSAL_LOGGED.swap(true, Ordering::Relaxed) {
                eprintln!(
                    "snapshot: start found a marked table below the new epoch (a clone of \
                     this run MOVEd into this Db before its bump); aborting the in-flight \
                     save (3-iv belt)"
                );
            }
            view::abort_all();
            return true;
        }
        false
    }

    /// M1-3 belt (thread build): before `attach_large`'s already-marked skip,
    /// refuse a marked entry whose `version < epoch`. Such a table was marked at
    /// the bump but never visited by this run: a clone of this run MOVEd into
    /// this Db before its bump, or a clone of an earlier run. The index holds
    /// every marked collection table of the Db at any size (`set_object` indexes
    /// a marked install, `note_large` never drops a marked table), so there is
    /// no size filter here. Aborts every clone, logs once, counts
    /// `orphan_refusals`, aborts the control and returns `true` (the caller
    /// returns the A4 refusal shape).
    #[cfg(feature = "snapshot-thread")]
    fn attach_large_belt(
        &mut self,
        epoch: u32,
        control: &Arc<snapshot_thread::ThreadControl>,
    ) -> bool {
        let keys: Vec<Box<[u8]>> = self.large.iter().cloned().collect();
        for key in keys {
            let Some(entry) = self.keys.get(&key) else {
                continue;
            };
            if entry.is_string() {
                continue;
            }
            let (ty, enc) = (entry.obj_type(), entry.encoding());
            if !Self::is_large_collection(ty, enc) {
                continue;
            }
            // SAFETY: a non-string entry's value is its live table.
            let ht = entry.value_ptr().as_ptr() as *mut encodings::hashtable::Hashtable;
            // SAFETY: `ht` is a live table. The predicate is exactly "marked at
            // the bump time": marked AND version < epoch. There is no "other
            // run" clause (every marked table in this Db belongs to this run).
            if !unsafe { view::hashtable_is_marked(ht) } || entry.version() >= epoch {
                continue;
            }
            #[cfg(any(test, feature = "test-hooks"))]
            control.note_orphan_refusal();
            if !ORPHAN_REFUSAL_LOGGED.swap(true, Ordering::Relaxed) {
                eprintln!(
                    "thread snapshot: attach found a marked table below the new \
                     epoch (a clone of this run MOVEd into this Db before its bump, \
                     or a clone of an earlier run); aborting the in-flight save \
                     (M1 belt)"
                );
            }
            view::abort_all();
            control.request_abort();
            return true;
        }
        false
    }

    /// Attach every eligible large hash/set in `self.large` to `run` at
    /// `epoch`, returning the clone batch and an armed [`AttachGuard`]. Every
    /// key is re-validated (exists, hashtable hash/set, over 64 KiB, not
    /// marked); a stale index entry or a marked table MOVEd in is skipped.
    #[allow(clippy::disallowed_methods)] // FUNNEL: the sanctioned start-of-save attach_in site (2a-ii).
    fn attach_large(&mut self, run: &view::Run, epoch: u32) -> (Vec<CloneRecord>, AttachGuard) {
        // ADR-0010 (c) §2.2: the start-of-save memory pass is folded into this
        // one walk (M4: no third full walk of `large`). An inert entry (live
        // collection table at or below 32 KiB, **unmarked**) is collected for
        // removal after the loop; a marked table must stay indexed because the
        // M1 belt walks the index. The prune set (≤ 32 KiB) is disjoint from
        // this loop's attach set (> 64 KiB), so an inert entry never attaches.
        let keys: Vec<Box<[u8]>> = self.large.iter().cloned().collect();
        let mut batch: Vec<CloneRecord> = Vec::new();
        let mut inert: Vec<Box<[u8]>> = Vec::new();
        let guard = AttachGuard {
            run: run.id(),
            armed: true,
        };
        for key in keys {
            let Some(entry) = self.keys.get(&key) else {
                continue;
            };
            if entry.is_string() {
                continue;
            }
            let (ty, enc) = (entry.obj_type(), entry.encoding());
            if !Self::is_large_collection(ty, enc) {
                continue;
            }
            // SAFETY: a non-string entry's value is its live table.
            let ht = entry.value_ptr().as_ptr() as *mut encodings::hashtable::Hashtable;
            if entry.allocation_bytes() <= 64 * 1024 {
                // §2.2 prune: an inert table (≤ 32 KiB) is collected for
                // removal after the loop. A marked table is kept (the M1 belt
                // walks the index); a table in (32, 64] KiB is neither inert
                // nor attachable.
                if entry.allocation_bytes() <= 32 * 1024
                    // SAFETY: `ht` is a live table.
                    && !unsafe { view::hashtable_is_marked(ht) }
                {
                    inert.push(key);
                }
                continue;
            }
            // Already attached (e.g. a marked table MOVEd in and indexed here):
            // skip it; the destination is not this attach.
            // SAFETY: `ht` is a live table.
            if unsafe { view::hashtable_is_marked(ht) } {
                continue;
            }
            // SAFETY: `ht` is live; the executor owns the entry and no write
            // handle is live across the attach.
            let head = unsafe {
                if ty == ObjType::Hash {
                    hash::clone_head(ht)
                } else {
                    set::clone_head(ht)
                }
            };
            // SAFETY: same as `head`; the table stays live and unreachable to
            // commands until the clone is sealed or aborted.
            let inbox = unsafe { view::attach_in(ht, run, self.owner, head) };
            // Invariant #4: visited at attach, before the batch is recorded.
            entry.set_version(epoch);
            batch.push(CloneRecord {
                db: self.db_index,
                key,
                expire: entry.expire(),
                inbox,
            });
        }
        for key in inert {
            if self.large.remove(&key) {
                self.large_index_charged = self
                    .large_index_charged
                    .saturating_sub(Self::large_key_charge(&key));
            }
        }
        (batch, guard)
    }

    /// Start a scheme-C snapshot that also attaches every large hashtable
    /// hash/set in `self.large` to `run` (ADR §2.2, 2a-ii).
    ///
    /// A scope guard aborts the whole run if the sink refuses the batch (or a
    /// panic unwinds), so every table attached so far is unmarked and
    /// `view::open_count() == 0`. On success it is disarmed.
    ///
    /// SAFETY-adjacent: attach requires no keyspace write handle live on this
    /// thread and runs only at snapshot start, before the first traversal step.
    pub fn start_snapshot_run(
        &mut self,
        sink: Box<dyn SnapshotSink>,
        clone_max: usize,
        run: &view::Run,
    ) {
        self.begin_snapshot(sink, clone_max, BumpGuard::SameRun(run.id()));
        let supports = self
            .snapshot
            .as_ref()
            .is_some_and(|s| s.sink.supports_clones());
        if !supports {
            return;
        }
        // 3-iv default-build belt (the residual in ADR §14 "Marked ⇒ visited"):
        // a same-run cross-Db MOVE of an attached table before this Db's start
        // leaves a marked table whose version is below the new epoch. `attach_large`
        // skips already-marked tables, so the release traversal would record it
        // as well as its clone (a duplicate key; not UB). Refuse it: abort every
        // clone, count, log once, abort the sink so the save reports err, and
        // attach nothing. The check is after the bump (the epoch is what makes
        // the stale table identifiable) and before `attach_large`.
        #[cfg(not(feature = "snapshot-thread"))]
        {
            let epoch = self.snapshot.as_ref().expect("active snapshot").epoch;
            if self.begin_snapshot_belt(epoch) {
                if let Some(s) = self.snapshot.as_ref() {
                    s.sink.abort_sink();
                }
                return;
            }
        }
        self.install_attach_bio_hooks();
        let epoch = self.snapshot.as_ref().expect("active snapshot").epoch;
        let (batch, mut guard) = self.attach_large(run, epoch);
        let recorded = self
            .snapshot
            .as_mut()
            .expect("active snapshot")
            .sink
            .record_clones(batch);
        match recorded {
            Ok(()) => guard.armed = false,
            Err(_batch) => {
                // The sink aborted/refused: mark it terminal and let the guard
                // abort the run (unmarking every table attached above).
                if let Some(s) = self.snapshot.as_ref() {
                    s.sink.abort_sink();
                    // A clone-capable sink that refuses a batch must mark
                    // itself abort/failed: the entries are already at the new
                    // epoch, so a silent refusal would drop them from the dump
                    // while the traversal skipped them (2a-ii L1).
                    debug_assert!(
                        s.sink.aborted() || s.sink.failed(),
                        "a sink that refuses record_clones must abort or fail"
                    );
                }
            }
        }
    }
    /// The shared snapshot setup (ADR-0008 / §2.2): arm the policy, bump the
    /// epoch and install an empty `Snapshot`.
    ///
    /// The [`BumpGuard`] check runs **before** the bump, in both builds, like
    /// the thread-build entry. An orphan (an open clone of this owner that the
    /// start does not own) would leave its table marked at the old epoch while
    /// the new epoch makes it unvisited; `abort_all` clears the marker and the
    /// abort log/count records it. The new save then proceeds normally.
    /// `start_snapshot_with_clone_max` passes `Plain` (no clone belongs to a
    /// non-attaching start); `start_snapshot_run` passes `SameRun(run.id())`
    /// (a same-run second Db legitimately has the first Db's clone open, and
    /// the check is owner-scoped so a second store's run does not misfire).
    fn begin_snapshot(&mut self, sink: Box<dyn SnapshotSink>, clone_max: usize, guard: BumpGuard) {
        assert!(self.snapshot.is_none());
        // A new snapshot begins: restart the orphan high-water mark (INFO
        // `snapshot_orphan_bytes_peak`), as the thread build does in
        // `ThreadControl::with_options`. Done here so every default-build run,
        // however it was started, measures only its own orphans.
        encodings::quicklist::reset_orphan_bytes_peak();
        // A legacy snapshot mutates versions with plain stores and detaches raw values,
        // which would race a traversal thread.
        #[cfg(feature = "snapshot-thread")]
        assert!(self.thread_snapshot.is_none());
        let open = view::open_count_for(self.owner);
        let own = match guard {
            BumpGuard::Plain => 0,
            BumpGuard::SameRun(run) => view::open_count_for_run(self.owner, run),
            #[cfg(test)]
            BumpGuard::Unchecked => open,
        };
        if open != own {
            #[cfg(any(test, feature = "test-hooks"))]
            LEGACY_ORPHAN_REFUSALS.fetch_add(1, Ordering::Relaxed);
            if !LEGACY_ORPHAN_REFUSAL_LOGGED.swap(true, Ordering::Relaxed) {
                eprintln!(
                    "snapshot: an epoch bump found an open clone of this owner from an \
                     earlier run; aborting every clone (H1: marked implies visited)"
                );
            }
            // Aborts every clone and clears its marker synchronously; the new
            // save proceeds.
            view::abort_all();
        }
        self.epoch = (self.epoch + 1) & ((1 << 29) - 1);
        if self.epoch == 0 {
            self.keys.for_each(|e| e.set_version(0));
            self.epoch = 1;
        }
        let prior_policy = self.keys.policy();
        self.set_policy(ResizePolicy::Avoid);
        // Clamp to at most the hard cap: the small path never takes the over-cap slot, so a
        // small record must always fit (`ThreadControl` clamps the same way).
        let clone_max = clone_max.min(sink.hard_cap());
        self.snapshot = Some(Snapshot {
            epoch: self.epoch,
            cursor: 0,
            finished: false,
            sink,
            prior_policy,
            clone_max,
            open_views: Arc::new(AtomicUsize::new(0)),
            views_attached: 0,
        });
    }
    /// Whether `entry`'s value is a marked (attached) hashtable hash/set. Used
    /// by `debug_assert!`s that pin "attached ⇒ visited" (invariant #4) **and on
    /// the release path**: `remove_entry`'s H1 backstop decides between detach
    /// and the unvisited pending path from it.
    fn entry_is_marked(entry: EntryPtr) -> bool {
        if entry.is_string() {
            return false;
        }
        let (ty, enc) = (entry.obj_type(), entry.encoding());
        if !Self::is_large_collection(ty, enc) {
            return false;
        }
        let Some(value) = entry.value_ptr_opt() else {
            return false;
        };
        // SAFETY: a non-string entry's value is its live table.
        unsafe {
            view::hashtable_is_marked(value.as_ptr() as *const encodings::hashtable::Hashtable)
        }
    }
    pub fn snapshot_step(&mut self) -> bool {
        let Some(s) = &self.snapshot else {
            return false;
        };
        if s.finished {
            return false;
        }
        // `Acquire::Failed` (and any abort) is terminal: mark the sink and stop, but
        // leave the snapshot for `finish_snapshot`/`abort_snapshot` to take (M-2).
        // Taking it here made `finish_snapshot` panic after `while snapshot_step() {}`.
        if s.sink.failed() || s.sink.aborted() {
            s.sink.abort_sink();
            return false;
        }
        // Hard over-cap gate before encoding each entry (never overridden): while an
        // over-cap record is in flight, leave the entry unvisited and return without
        // advancing, so the next tick retries after the writer releases the slot. Already
        // visited entries in this batch stay marked and are skipped on retry.
        if s.sink.hard_blocked() {
            return true;
        }
        let (next, to_record) = self.keys.scan_collect(s.cursor);
        let s = self.snapshot.as_mut().expect("active snapshot");
        for e in to_record {
            // Test-only fault injection for the exactly-once RED (M2): write a
            // SECOND whole-value record for an already-attached (marked) key.
            // Enabled only by the `CLONE_DUP_INJECT` env var under test hooks.
            // `duplicate_value_injection()` is first so an unset env var short-circuits
            // before `entry_is_marked` (no test-build timing change when off).
            #[cfg(any(test, feature = "test-hooks"))]
            if snapshot_stream::duplicate_value_injection()
                && e.version() >= s.epoch
                && Self::entry_is_marked(e)
            {
                // SAFETY: the executor owns the entry and its table is live.
                let value = unsafe { e.value_ref() };
                let encoded = snapshot_stream::encode_record(
                    s.sink.blob_format(),
                    e.key(),
                    &value,
                    e.expire(),
                );
                s.sink
                    .record_encoded(self.db_index, e.key(), e.expire(), encoded, None);
            }
            if e.version() < s.epoch {
                // Invariant #4: an attached table is visited at attach, so the
                // whole-value encode below must never run on it.
                debug_assert!(
                    !Self::entry_is_marked(e),
                    "attached ⇒ visited: whole-value encode of a marked table"
                );
                if s.sink.hard_blocked() {
                    // Leave `e` unvisited and the cursor unadvanced for the retry.
                    return true;
                }
                // Large quicklists ride writer-streamed spine views (ADR-0008 step 4), never
                // the whole-value encode below: attach (copy the spine, mark, enqueue a
                // `Chunk::View`) and visit at once. While back-pressured the entry stays
                // unvisited for the next tick; views are charged by their estimate exactly
                // as in 5b. A list still tagged by a previous snapshot keeps the old path.
                if !e.is_string()
                    && list::is_quicklist(e.obj_type(), e.encoding())
                    && e.allocation_bytes() > s.clone_max
                {
                    // SAFETY: the executor owns the entry; `has_live_view` only reads it.
                    if unsafe { list::has_live_view(e.value_ptr()) } || s.sink.backpressured() {
                        return true;
                    }
                    Self::attach_legacy_view(s, self.db_index, self.owner, e);
                    if s.sink.failed() || s.sink.aborted() {
                        s.sink.abort_sink();
                        return true;
                    }
                    continue;
                }
                // Upper-bound estimate of the encoded record: allocation plus key and
                // framing. Only records whose estimate exceeds the cap ever touch the slot;
                // the rest never do. An overestimate only costs an acquire-then-drop.
                // SAFETY: `e` is live in the table and `scan_collect` handed back a batch
                // of pointers with no mutation possible until this batch is recorded.
                let hard_cap = s.sink.hard_cap();
                let est = e
                    .allocation_bytes()
                    .saturating_add(e.key().len())
                    .saturating_add(64);
                if est > hard_cap {
                    match s.sink.try_acquire_slot() {
                        crate::snapshot_stream::Acquire::Got(slot) => {
                            let encoded = unsafe {
                                crate::snapshot_stream::encode_record(
                                    s.sink.blob_format(),
                                    e.key(),
                                    &e.value_ref(),
                                    e.expire(),
                                )
                            };
                            if encoded.len() <= hard_cap {
                                drop(slot);
                                s.sink.record_encoded(
                                    self.db_index,
                                    e.key(),
                                    e.expire(),
                                    encoded,
                                    None,
                                );
                            } else {
                                s.sink.record_encoded(
                                    self.db_index,
                                    e.key(),
                                    e.expire(),
                                    encoded,
                                    Some(slot),
                                );
                            }
                            if s.sink.failed() {
                                return true;
                            }
                            e.set_version(s.epoch);
                        }
                        crate::snapshot_stream::Acquire::Busy => {
                            // Slot busy: leave `e` unvisited for the next tick, never park.
                            return true;
                        }
                        crate::snapshot_stream::Acquire::Failed => {
                            // Writer failed/aborted: mark the sink; the terminal check at
                            // the top (and the budget/slice/finish loops) aborts the
                            // snapshot instead of retrying (no busy-spin, no unbounded loop).
                            s.sink.abort_sink();
                            return true;
                        }
                    }
                } else {
                    // `record_raw` never parks: on `Busy` leave `e` unvisited and retry on
                    // the next tick; on `Failed` mark the sink for the terminal abort.
                    // SAFETY: as above.
                    match s.sink.record_raw(
                        self.db_index,
                        e.key(),
                        unsafe { e.value_ref() },
                        e.expire(),
                    ) {
                        crate::snapshot_stream::SinkRecord::Admitted => e.set_version(s.epoch),
                        crate::snapshot_stream::SinkRecord::Busy => return true,
                        crate::snapshot_stream::SinkRecord::Failed => {
                            s.sink.abort_sink();
                            return true;
                        }
                    }
                    // A small record's encode cannot exceed the cap (estimate fits and the
                    // estimate is an upper bound); if the sink failed, the next gate aborts.
                }
            }
        }
        s.cursor = next;
        s.finished = next == 0;
        !s.finished
    }
    /// Advance scan batches until the time budget expires or queued output reaches its limit.
    /// One bucket batch or one value can exceed the budget, as required by scheme C.
    pub fn snapshot_step_budget(&mut self, budget: std::time::Duration) -> bool {
        let deadline = std::time::Instant::now() + budget;
        loop {
            let (failed, hard_blocked, backpressured, finished) = {
                let Some(s) = &self.snapshot else {
                    return false;
                };
                (
                    s.sink.failed() || s.sink.aborted(),
                    s.sink.hard_blocked(),
                    s.sink.backpressured(),
                    s.finished,
                )
            };
            if finished {
                return false;
            }
            // Terminal failure: mark the sink and stop, leaving the snapshot for
            // `finish_snapshot`/`abort_snapshot` to take (M-2).
            if failed {
                if let Some(s) = &self.snapshot {
                    s.sink.abort_sink();
                }
                return false;
            }
            // The hard over-cap gate may never be overridden: return without encoding while
            // an over-cap record is still queued or held by the writer.
            if hard_blocked {
                return true;
            }
            if backpressured || std::time::Instant::now() >= deadline {
                return true;
            }
            if !self.snapshot_step() {
                return false;
            }
        }
    }
    /// Advance at most `buckets` scan batches, stopping at the supplied deadline.
    /// Each batch is atomic because scheme C must mark its entries as visited together.
    pub fn snapshot_step_slice(&mut self, deadline: std::time::Instant, buckets: usize) -> bool {
        self.snapshot_step_slice_forced(deadline, buckets, false)
    }
    /// As [`Db::snapshot_step_slice`]; with `ignore_backpressure` the progress floor can take
    /// a deadline-bounded slice even while the writer queue is full (the hard cap still binds).
    /// `ignore_backpressure` never bypasses the hard over-cap gate: while `hard_blocked()`
    /// holds the slice returns without encoding, whatever `due` says.
    pub fn snapshot_step_slice_forced(
        &mut self,
        deadline: std::time::Instant,
        buckets: usize,
        ignore_backpressure: bool,
    ) -> bool {
        for _ in 0..buckets.max(1) {
            let Some(s) = &self.snapshot else {
                return false;
            };
            // Terminal failure: mark the sink and stop, leaving the snapshot for
            // `finish_snapshot`/`abort_snapshot` to take (M-2).
            if s.sink.failed() || s.sink.aborted() {
                s.sink.abort_sink();
                return false;
            }
            if s.finished {
                return false;
            }
            // Hard gate before encoding and before the deadline/due logic: break the slice
            // loop whatever `due` (`ignore_backpressure`) says. The next tick retries after
            // the writer releases the over-cap slot.
            if s.sink.hard_blocked() {
                return true;
            }
            if (!ignore_backpressure && s.sink.backpressured())
                || std::time::Instant::now() >= deadline
            {
                return true;
            }
            if !self.snapshot_step() {
                return false;
            }
        }
        true
    }
    /// Whether an unfinished snapshot exists on this Db (scheme C or the
    /// thread build). The server classifies a destructive command's kill
    /// **before** the Db operation (ADR-0010 (c) G8/A2): a command that will
    /// abort this Db's traversal is a kill, not a failure.
    pub fn snapshot_present(&self) -> bool {
        if self.snapshot.is_some() {
            return true;
        }
        #[cfg(feature = "snapshot-thread")]
        {
            self.thread_snapshot.is_some()
        }
        #[cfg(not(feature = "snapshot-thread"))]
        {
            false
        }
    }
    pub fn snapshot_backpressured(&self) -> bool {
        self.snapshot
            .as_ref()
            .is_some_and(|s| s.sink.backpressured())
    }
    /// True once the scan wrapped; views may still be queued in or held by the writer.
    pub fn snapshot_scan_finished(&self) -> bool {
        self.snapshot.as_ref().is_some_and(|s| s.finished)
    }
    /// True while writer-held views are still open (queued or mid-write): the server must not
    /// poll with a zero timeout (it would spin), and `finish_snapshot` stays "still active".
    pub fn snapshot_views_pending(&self) -> bool {
        self.snapshot
            .as_ref()
            .is_some_and(|s| s.open_views.load(Ordering::Acquire) != 0)
    }
    /// Open writer-held views of the running snapshot (tests): the count `finish_snapshot`
    /// polls before committing.
    pub fn snapshot_open_views(&self) -> usize {
        self.snapshot
            .as_ref()
            .map_or(0, |s| s.open_views.load(Ordering::Acquire))
    }
    /// The shared open-view count, still observable after `abort_snapshot`/`flush` took the
    /// snapshot (tests): queued and writer-held views keep the `Arc` alive until their slots
    /// close, so polling it (bounded) proves the count reaches 0 instead of asserting
    /// through the now-missing `Db::snapshot`.
    pub fn snapshot_open_views_shared(&self) -> Option<Arc<AtomicUsize>> {
        self.snapshot.as_ref().map(|s| Arc::clone(&s.open_views))
    }
    /// Spine views attached so far in this snapshot (tests).
    pub fn snapshot_views_attached(&self) -> usize {
        self.snapshot.as_ref().map_or(0, |s| s.views_attached)
    }
    /// True while an over-cap record is queued or held by the writer. The progress floor
    /// may never override it.
    pub fn snapshot_hard_blocked(&self) -> bool {
        self.snapshot
            .as_ref()
            .is_some_and(|s| s.sink.hard_blocked())
    }
    /// Finish the traversal and commit the dump. Returns the sink when the snapshot is
    /// done (committed) or terminally failed/aborted, and `None` while an over-cap
    /// record is still in flight, the writer is back-pressured, writer-held views are
    /// still open, or a step made no progress (back-pressured leave-unvisited, a live
    /// view of a previous snapshot, a busy over-cap slot): retry on the next tick, or
    /// when no snapshot is active.
    /// Never blocks and never panics: the step functions only mark a terminally failed
    /// sink, so the snapshot is still here for this call (or `abort_snapshot`) to take.
    pub fn finish_snapshot(&mut self) -> Option<Box<dyn SnapshotSink>> {
        if self
            .snapshot
            .as_ref()
            .is_some_and(|s| s.sink.failed() || s.sink.aborted())
        {
            return self.abort_snapshot();
        }
        // Never park the event loop: while the over-cap slot is busy, the writer is
        // back-pressured, or writer-held views are still open, the snapshot stays active
        // and the server retries on the next tick.
        if self.snapshot.as_ref().is_some_and(|s| {
            s.sink.hard_blocked()
                || s.sink.backpressured()
                || s.open_views.load(Ordering::Acquire) != 0
        }) {
            return None;
        }
        loop {
            // `Acquire::Failed` is terminal: a step that marked the sink must abort the
            // snapshot here instead of spinning on retries.
            if self
                .snapshot
                .as_ref()
                .is_some_and(|s| s.sink.failed() || s.sink.aborted())
            {
                return self.abort_snapshot();
            }
            if self.snapshot.as_ref().is_some_and(|s| {
                s.sink.hard_blocked()
                    || s.sink.backpressured()
                    || s.open_views.load(Ordering::Acquire) != 0
            }) {
                return None;
            }
            let before = self.snapshot.as_ref().map(|s| (s.cursor, s.finished));
            if !self.snapshot_step() {
                break;
            }
            // A step that failed the sink aborts at once instead of retrying below.
            if self
                .snapshot
                .as_ref()
                .is_some_and(|s| s.sink.failed() || s.sink.aborted())
            {
                return self.abort_snapshot();
            }
            // A step with no advance (back-pressured leave-unvisited, a live view of a
            // previous snapshot, a busy over-cap slot) made no progress: the next call
            // would take the same path, so stay active and retry on the next tick
            // instead of spinning on the caller's thread.
            if self.snapshot.as_ref().map(|s| (s.cursor, s.finished)) == before {
                return None;
            }
        }
        // The final drain can trip the hard cap (or the writer can fail) partway through.
        // Re-check after the drain so a failed snapshot is aborted, never committed over a
        // good dump.
        if self
            .snapshot
            .as_ref()
            .is_some_and(|s| s.sink.failed() || s.sink.aborted())
        {
            return self.abort_snapshot();
        }
        // The last record may have filled the slot or back-pressured the writer, or its
        // view may still be queued in or held by the writer: do not park, retry next tick.
        if self.snapshot.as_ref().is_some_and(|s| {
            s.sink.hard_blocked()
                || s.sink.backpressured()
                || s.open_views.load(Ordering::Acquire) != 0
        }) {
            return None;
        }
        let mut s = self.snapshot.take()?;
        self.set_policy(s.prior_policy);
        s.sink.finish(true);
        Some(s.sink)
    }
    /// Abort this Db's snapshot and every clone on the calling thread, then
    /// hand back the sink.
    ///
    /// C1 (Fable §2.2): `view::abort_all()` runs **unconditionally**, even
    /// when `self.snapshot` is already `None` (the clone tail, or a table
    /// MOVEd in from another `Db` with a different run id), so no marked
    /// table can reach the inline destroy or bio unmarked. A no-op while
    /// nothing is attached.
    ///
    /// [`Db::drop`] deliberately does **not** use this thread-wide form: it
    /// calls [`Db::abort_snapshot_only`], because a dropped `Db` destroys its
    /// tables inline (which adopts locally) and must not kill an unrelated
    /// live clone run on the same thread (Fable §2.4).
    pub fn abort_snapshot(&mut self) -> Option<Box<dyn SnapshotSink>> {
        // L-1: abort the snapshot's own sink first, then the thread-wide
        // clones, so a writer racing the end sees the sink abort before the
        // clone teardown (Fable §2.2's "after abort_snapshot()'s own work").
        // `abort_all` is still unconditional (the tail case).
        let sink = self.abort_snapshot_only();
        view::abort_all();
        sink
    }
    /// Abort only this `Db`'s snapshot, leaving every clone on the thread
    /// alone. [`Db::drop`] uses this: inline destroy adopts marked tables
    /// locally, so the thread-wide `view::abort_all()` is unnecessary there
    /// and would kill a live run whenever a scratch `Db` is dropped.
    fn abort_snapshot_only(&mut self) -> Option<Box<dyn SnapshotSink>> {
        let mut s = self.snapshot.take()?;
        self.set_policy(s.prior_policy);
        s.sink.finish(false);
        Some(s.sink)
    }
    pub fn flush(&mut self) {
        #[cfg(feature = "snapshot-thread")]
        self.abort_thread_snapshot();
        self.abort_snapshot();
        // C1: abort every clone on this thread before the swap frees the old
        // Db's tables inline (a marked table must not be released here).
        view::abort_all();
        let mut old = Self::new_for_index_owned(self.db_index, self.owner);
        std::mem::swap(self, &mut old);
    }
    /// Port of valkey-9.1.2 lazyfree.c:`emptyDbAsync`: swap in empty tables on the executor
    /// in O(1) and free the old ones on the bio thread. Snapshot interaction: a running
    /// snapshot is aborted first, exactly as the synchronous path does (FLUSHALL kills it).
    pub fn flush_async(&mut self) {
        #[cfg(feature = "snapshot-thread")]
        self.abort_thread_snapshot();
        self.abort_snapshot();
        // C1 (Fable §2.2): no marked table may reach bio through
        // `Job::Tables`, by construction: every clone on this thread is
        // aborted before the submit, including a table MOVEd into this Db
        // from a different run.
        view::abort_all();
        let count = self.keys.len();
        let mut old = Self::new_for_index_owned(self.db_index, self.owner);
        std::mem::swap(self, &mut old);
        let keys = std::mem::take(&mut old.keys).into_inner();
        let expires = std::mem::take(&mut old.expires).into_inner();
        // `old` now holds empty tables: dropping it frees nothing. The expires index holds
        // no ownership (see `Db::drop`); the bio thread destroys the entries through `keys`
        // and drops both tables.
        drop(old);
        debug_assert_eq!(
            view::open_count(),
            0,
            "flush_async must abort every clone before submit_tables"
        );
        lazyfree::submit_tables(keys, expires, count);
    }
    /// The callback gets no access to the database, so the batch of entry pointers cannot
    /// be invalidated while it is being visited.
    pub(crate) fn scan<F: FnMut(EntryPtr)>(&mut self, cursor: usize, mut f: F) -> usize {
        let (next, entries) = self.keys.scan_collect(cursor);
        for e in entries {
            f(e);
        }
        next
    }
    pub fn scan_keys<F: FnMut(&mut Self, &[u8])>(&mut self, cursor: usize, mut f: F) -> usize {
        let mut keys = Vec::new();
        let next = self.scan(cursor, |e| keys.push(e.key().to_vec()));
        for key in keys {
            f(self, &key);
        }
        next
    }
    /// Scan the expiry index, returning only keys with an expiration deadline.
    pub fn scan_expiring<F: FnMut(&mut Self, &[u8], i64)>(
        &mut self,
        cursor: usize,
        mut f: F,
    ) -> usize {
        let (next, entries) = self.expires.scan_collect(cursor);
        let items = entries
            .into_iter()
            .map(|entry| (entry.key().to_vec(), entry.expire().unwrap_or_default()))
            .collect::<Vec<_>>();
        for (key, deadline) in items {
            f(self, &key, deadline);
        }
        next
    }
    pub fn rehash_microseconds(&mut self, budget: u64) -> usize {
        self.keys.rehash_microseconds(budget) + self.expires.rehash_microseconds(budget)
    }
    pub fn rehashing(&self) -> bool {
        self.keys.rehashing() || self.expires.rehashing()
    }
    /// Number of buckets in the larger of the two tables. Test-only observability for
    /// structural changes (expand and shrink) during a snapshot.
    #[doc(hidden)]
    pub fn table_capacity(&self) -> usize {
        self.keys
            .active_capacity()
            .max(self.expires.active_capacity())
    }
    /// Number of chained child buckets across both tables. Test-only.
    #[doc(hidden)]
    pub fn child_buckets(&self) -> usize {
        self.keys.child_buckets() + self.expires.child_buckets()
    }
    /// Chains the key table published while a snapshot's access was active. Test-only.
    #[cfg(all(test, feature = "snapshot-thread"))]
    pub(crate) fn snapshot_chain_publishes(&self) -> usize {
        self.keys.snapshot_chain_publishes()
    }
    /// Position of the rehash cursor, or `None` when not rehashing. Test-only.
    #[doc(hidden)]
    pub fn rehash_cursor(&self) -> Option<usize> {
        self.keys.rehash_cursor()
    }
    /// Advance both tables' incremental rehash by one bucket regardless of resize policy.
    /// Test-only hook so a snapshot test can force rehash under `Avoid`; mirrors the two
    /// tables that [`Db::rehashing`] reports on.
    #[doc(hidden)]
    pub fn force_rehash_step(&mut self) -> bool {
        let keys = self.keys.rehash_step();
        let expires = self.expires.rehash_step();
        keys || expires
    }
    pub fn memory(&self) -> Memory {
        Memory {
            entry: self.entry_bytes,
            table: self.keys.table_bytes(),
            expires_index: self.expires.table_bytes(),
            large_index: self.large_index_bytes(),
            version_metadata: {
                #[cfg(feature = "snapshot-thread")]
                {
                    self.keys.snapshot_metadata_bytes()
                }
                #[cfg(not(feature = "snapshot-thread"))]
                {
                    0
                }
            },
        }
    }
}
impl Default for Db {
    fn default() -> Self {
        Self::new()
    }
}
impl Drop for Db {
    /// Drops this Db's snapshot (snapshot-only abort) and destroys its tables
    /// inline on the dropping thread.
    ///
    /// A Db that holds **marked** (attached) tables must be dropped on the
    /// attaching (executor) thread, or after `view::abort_run`/`view::abort_all`:
    /// an inline destroy on another thread classifies the release as `Foreign`
    /// and aborts the process (the clone's registry is thread-local). The
    /// server keeps one executor thread and drops its store there after
    /// `abort_snapshot_for_shutdown`.
    fn drop(&mut self) {
        #[cfg(feature = "snapshot-thread")]
        self.abort_thread_snapshot_only();
        // C1 (Fable §2.4): Drop aborts only its own snapshot. A thread-wide
        // `view::abort_all()` here would kill a live clone run whenever a
        // scratch/temporary Db is dropped; the inline destroy below instead
        // adopts any marked table on this thread.
        self.abort_snapshot_only();
        self.keys.for_each(|e| {
            // SAFETY: keys is the sole owner and expires is dropped without dereferencing entries.
            unsafe {
                e.destroy();
            }
        });
    }
}

/// Write access to a value object, returned by [`Db::write_object`]. The value is writable
/// (not frozen by a snapshot) for the life of the handle. Dropping it settles the Db's byte
/// count with whatever the mutation allocated or freed.
pub struct ObjWrite<'a> {
    db: &'a mut Db,
    entry: EntryPtr,
    before: usize,
    epoch: u32,
}
impl ObjWrite<'_> {
    pub fn ty(&self) -> ObjType {
        self.entry.obj_type()
    }
    pub fn enc(&self) -> Encoding {
        self.entry.encoding()
    }
    /// The raw type object. Valid until `set_value` or `convert` replaces it.
    pub fn value(&self) -> std::ptr::NonNull<u8> {
        self.entry.value_ptr()
    }
    /// The frozen-value hook: every mutator calls this before it writes. While a snapshot is
    /// active the internals of an unvisited value (version below the epoch) must not be
    /// written, so a mutator that skipped [`Db::write_object`] trips this in debug builds.
    #[inline]
    pub fn assert_writable(&self) {
        debug_assert!(
            self.epoch == 0 || self.entry.version() >= self.epoch,
            "write to a value frozen by an active snapshot (version below the epoch)"
        );
    }
    /// Records that the type object moved (an exact realloc) or was rebuilt in place.
    pub fn set_value(&mut self, value: std::ptr::NonNull<u8>) {
        self.assert_writable();
        self.entry.set_value_ptr(value);
    }
    /// Replaces the object by one of another encoding (a listpack to quicklist conversion),
    /// freeing the old object through its ops.
    ///
    /// # Safety
    /// `value` is a live object of the layout registered for (this type, `enc`), owned by
    /// nothing else.
    pub unsafe fn convert(&mut self, enc: Encoding, value: std::ptr::NonNull<u8>) {
        self.assert_writable();
        let _ = value::ops_for(self.entry.obj_type(), enc);
        let old_enc = self.entry.encoding();
        let old = self.entry.value_ptr();
        self.entry.set_encoding(enc);
        self.entry.set_value_ptr(value);
        // SAFETY: the entry owned `old`, which the registered ops of the old encoding free.
        unsafe { value::ops_for(self.entry.obj_type(), old_enc).free(old) };
    }
}
impl ObjWrite<'_> {
    /// Re-points the entry at an object of another encoding that took over the contents of
    /// the old one (a listpack moved into a quicklist or back): unlike [`ObjWrite::convert`]
    /// the old object is **not** freed, because the caller already moved or released it.
    ///
    /// # Safety
    /// `value` is a live object of the layout registered for (this type, `enc`), owned by
    /// nothing else, and the previous object is no longer owned by the entry (moved into
    /// `value` or already freed).
    pub unsafe fn adopt(&mut self, enc: Encoding, value: std::ptr::NonNull<u8>) {
        self.assert_writable();
        let _ = value::ops_for(self.entry.obj_type(), enc);
        self.entry.set_encoding(enc);
        self.entry.set_value_ptr(value);
    }
}
impl Drop for ObjWrite<'_> {
    fn drop(&mut self) {
        let after = self.entry.allocation_bytes();
        self.db.entry_bytes = self.db.entry_bytes - self.before + after;
        // ADR-0010 (c) §2.2: crossing-only index note (this covers both
        // `convert` and `adopt`). A write that only shrinks a still-large
        // table, or a small write, touches nothing.
        let key = self.entry.key();
        let (ty, enc) = (self.entry.obj_type(), self.entry.encoding());
        self.db.note_large(key, self.before, after, ty, enc);
    }
}

/// H1/M1 invariant guard: the epoch bump is the only visited→unvisited
/// transition. If a clone from an earlier run is still open, its table stays
/// marked while the new epoch makes it unvisited; ordered eviction (`remove_entry`
/// on a delete/overwrite that never visited it) could then free the table under
/// that live reader. Both thread-build start entries abort the leftovers before
/// the bump. Logs once per process; tests read the per-control counter.
#[cfg(feature = "snapshot-thread")]
static ORPHAN_REFUSAL_LOGGED: AtomicBool = AtomicBool::new(false);

/// L5: `start_thread_snapshot_run` reached with no bound `Run` (release refusal,
/// debug assert). Logs once per process; tests read `is_aborted`.
#[cfg(feature = "snapshot-thread")]
static NO_RUN_REFUSAL_LOGGED: AtomicBool = AtomicBool::new(false);

/// P2/A4: `start_thread_snapshot_run` refused inside the A4 critical section
/// because the reader already spawned, the run was aborted, or the sink failed.
/// Logs once per process; tests read `orphan_refusals` and `is_aborted`.
#[cfg(feature = "snapshot-thread")]
static A4_PREBUMP_REFUSAL_LOGGED: AtomicBool = AtomicBool::new(false);

/// H1 legacy path: `begin_snapshot` found an open clone of this owner that the
/// start does not own (the default build's `start_snapshot_run` legacy start, or
/// the thread build's `start_snapshot`). Aborts every clone and logs once per
/// process; tests read `debug_legacy_orphan_refusals()`.
static LEGACY_ORPHAN_REFUSAL_LOGGED: AtomicBool = AtomicBool::new(false);

/// Test-hooks: how many times `begin_snapshot` aborted an orphan clone (the log
/// is once-only, so a plain counter lets tests prove every abort happened).
#[cfg(any(test, feature = "test-hooks"))]
static LEGACY_ORPHAN_REFUSALS: AtomicUsize = AtomicUsize::new(0);

/// Test-hooks: the number of legacy-start orphan refusals so far.
#[cfg(any(test, feature = "test-hooks"))]
pub fn debug_legacy_orphan_refusals() -> usize {
    LEGACY_ORPHAN_REFUSALS.load(Ordering::Relaxed)
}

/// Test-hooks (3-iv server C5): whether `key` in `db` currently carries a
/// reader/executor SNAP_CLAIM. Read-only; never compiled into production.
#[cfg(all(any(test, feature = "test-hooks"), feature = "snapshot-thread"))]
#[doc(hidden)]
pub fn debug_key_is_claimed(db: &mut Db, key: &[u8]) -> bool {
    db.keys.get(key).is_some_and(|entry| entry.is_claimed())
}

/// Test-hooks (3-iv server C5): whether `key` in `db` is a marked collection
/// table that a pump has begun copying. Read-only; never compiled into
/// production.
#[cfg(any(test, feature = "test-hooks"))]
#[doc(hidden)]
pub fn debug_key_clone_started(db: &mut Db, key: &[u8]) -> bool {
    let Some(entry) = db.keys.get(key) else {
        return false;
    };
    if entry.is_string() {
        return false;
    }
    let Some(value) = entry.value_ptr_opt() else {
        return false;
    };
    let ht = value.as_ptr() as *const encodings::hashtable::Hashtable;
    // SAFETY: a non-string entry's value is its live table; the marker and
    // copy state are atomic reads.
    unsafe { view::hashtable_is_marked(ht) && view::debug_table_copy_started(ht) }
}

/// H1 backstop: a marked table the current run never visited reached
/// `remove_entry`. Logs once per process; tests read the per-control counter.
#[cfg(feature = "snapshot-thread")]
static MARKED_UNVISITED_BACKSTOP_LOGGED: AtomicBool = AtomicBool::new(false);

#[cfg(feature = "snapshot-thread")]
fn refuse_orphan_at_start(control: &snapshot_thread::ThreadControl) {
    #[cfg(any(test, feature = "test-hooks"))]
    control.note_orphan_refusal();
    if !ORPHAN_REFUSAL_LOGGED.swap(true, Ordering::Relaxed) {
        eprintln!(
            "thread snapshot: an epoch bump found an open clone of this owner \
             from an earlier run; aborting the in-flight save (H1: marked implies visited)"
        );
    }
    // Aborts every clone on this thread and clears its marker synchronously;
    // never waits. The same trade as every other abort (a second store's clones
    // on this thread die too), accepted since 3-i.
    view::abort_all();
}

/// MED-1 install-side guard: the cross-store MOVE/RENAME abort logs once per
/// process (the per-event detail would flood a save under a hot RENAME loop).
static CROSS_STORE_MOVE_LOGGED: AtomicBool = AtomicBool::new(false);

/// Test-hooks: how many times `Db::set_object` aborted a marked table moved in
/// from another store (the log is once-only, so a plain counter lets tests
/// prove every abort happened).
#[cfg(any(test, feature = "test-hooks"))]
static CROSS_STORE_MOVE_ABORTS: AtomicUsize = AtomicUsize::new(0);

/// Test-hooks: the number of cross-store install aborts so far.
#[cfg(any(test, feature = "test-hooks"))]
pub fn debug_cross_store_move_aborts() -> usize {
    CROSS_STORE_MOVE_ABORTS.load(Ordering::Relaxed)
}

/// Refuse a same-thread cross-store MOVE/RENAME of a marked table (MED-1, I14
/// half 2). The destination store is not the one whose clone is attached, so
/// the origin store's pump would copy a table the destination may be writing.
/// Abort every clone (thread-wide, like every other abort) and then let the
/// caller install the now-unmarked table (refusing would strand it in the
/// caller's hand: `set_object` returns nothing).
fn abort_cross_store_move() {
    #[cfg(any(test, feature = "test-hooks"))]
    CROSS_STORE_MOVE_ABORTS.fetch_add(1, Ordering::Relaxed);
    if !CROSS_STORE_MOVE_LOGGED.swap(true, Ordering::Relaxed) {
        eprintln!(
            "db set_object: a marked table was MOVEd/RENAMEd into another store; \
             aborting the in-flight save (MED-1: a marked table belongs to its store)"
        );
    }
    view::abort_all();
}

/// Q1(a): the store-scoping refusal logs once per process (MED-1).
static PUMP_REFUSAL_LOGGED: AtomicBool = AtomicBool::new(false);

/// Test-hooks: how many times [`KvStore::snapshot_pump`] refused (the log is
/// once-only, so a plain counter lets tests prove the refusal happened).
#[cfg(any(test, feature = "test-hooks"))]
static PUMP_REFUSALS: AtomicUsize = AtomicUsize::new(0);

/// Test-hooks: the number of store-scoping refusals so far.
#[cfg(any(test, feature = "test-hooks"))]
pub fn debug_pump_refusals() -> usize {
    PUMP_REFUSALS.load(Ordering::Relaxed)
}

/// Refuse a pump when this store holds a Db whose owner is not its own
/// (MED-1 residual, Q1(a)). That can only happen after safe code swapped a Db
/// out of its store: the store's own attached tables then live elsewhere with
/// no `&mut` witness here, so pumping would break I14. Abort every clone
/// (thread-wide, like every other abort) and return `ZERO`.
fn refuse_foreign_db_pump() -> std::time::Duration {
    #[cfg(any(test, feature = "test-hooks"))]
    PUMP_REFUSALS.fetch_add(1, Ordering::Relaxed);
    if !PUMP_REFUSAL_LOGGED.swap(true, Ordering::Relaxed) {
        eprintln!(
            "snapshot pump: refusing to pump a store that holds a Db from another owner \
             (MED-1: a Db was moved out of its store); aborting all clones"
        );
    }
    view::abort_all();
    std::time::Duration::ZERO
}

/// One executor's keyspace: sixteen `Db`s that share an owner, used to scope
/// snapshot pumps (MED-1). Dropping a store mid-save on a thread that still has
/// other stores leaks its pinned clones: only its owner can reclaim them, and
/// this wrapper does not abort them (deferred to 3-iii).
pub struct KvStore {
    dbs: [Db; 16],
    /// The owner stamped on every clone this store attaches (MED-1). One store
    /// per executor thread in production; all sixteen Dbs share it.
    owner: view::Owner,
}
impl KvStore {
    pub fn new() -> Self {
        let owner = view::new_owner();
        Self {
            dbs: std::array::from_fn(|index| Db::new_for_index_owned(index as u32, owner)),
            owner,
        }
    }
    pub fn db(&mut self, index: u32) -> Option<&mut Db> {
        self.dbs.get_mut(index as usize)
    }
    /// The owner stamped on this store's clones. The server's run-start
    /// refusal passes it to [`open_count_for`] (owner-scoped, not thread-wide).
    pub fn owner(&self) -> view::Owner {
        self.owner
    }
    /// Key bytes held by every Db's start-of-save large index (INFO, `&self`).
    pub fn large_index_bytes(&self) -> usize {
        self.dbs.iter().map(|db| db.memory().large_index).sum()
    }
    /// The only safe entry to `view::pump` (ADR §2.5 I14, 2a-ii): runs the
    /// clone copy/reclaim walks until `deadline` and returns the elapsed time.
    ///
    /// # Safety premise (I14, store scoping)
    ///
    /// - Registry entries carry an `Owner` stamped per `KvStore`. `pump(owner)`
    ///   touches only that owner's clones, in all four passes (head, pinned
    ///   reclaim, pending flush, seal).
    /// - A marked table is pinned to the thread that holds its clone and to the
    ///   store whose owner the clone carries. The keyspace enforces both at the
    ///   safe boundary: `OwnedObject` is `!Send`, so a taken value cannot leave
    ///   the thread; and `Db::set_object` refuses to install a marked table
    ///   whose clone belongs to another store on this thread (`abort_all`, log
    ///   once, count), so a cross-store MOVE/RENAME of an attached table kills
    ///   the in-flight save instead of letting the origin store's pump copy a
    ///   table the destination store may be writing. Same-store MOVE/RENAME is
    ///   unchanged: the clone travels with the table.
    /// - Under that invariant `KvStore::snapshot_pump` is sound for any number
    ///   of stores per thread: I14 half 2 is closed for distinct stores on
    ///   every safe path; the one residual is the A11 Db swap on the Db-wait
    ///   path. It refuses (`abort_all`, log once) when a Db's owner differs
    ///   from the store's.
    /// - Residual (A11): Db-level waits (`pump_in_wait`, `wait_sink_pumping`) of
    ///   a `Db` moved out of its store by `mem::swap`. The `&mut Db` witness
    ///   cannot prove which store holds it; only the `KvStore::snapshot_pump`
    ///   path detects the foreign Db. Documented, not closed.
    pub fn snapshot_pump(&mut self, deadline: std::time::Instant) -> std::time::Duration {
        self.snapshot_pump_source(deadline, view::PumpSource::Tick)
    }
    /// Pump from an executor wait loop (ADR-0010 (c) 4b fix1b): the same pump,
    /// tagged `Wait` so it lands in `snapshot_pump_wait_calls` rather than the
    /// tick-only ahead-gated denominator.
    #[allow(clippy::disallowed_methods)] // FUNNEL: the sanctioned safe pump wrapper (2a-ii).
    fn snapshot_pump_source(
        &mut self,
        deadline: std::time::Instant,
        source: view::PumpSource,
    ) -> std::time::Duration {
        if self.dbs.iter().any(|db| db.owner != self.owner) {
            return refuse_foreign_db_pump();
        }
        // SAFETY: per the premise above, no keyspace write handle is live on
        // this thread and every attached clone belongs to `self.owner`.
        let elapsed = unsafe { view::pump(self.owner, deadline, source) };
        // B.7 writer-side head hook: refresh every clone writer's expected head
        // after the pump sealed the previous one (the registry is thread-local,
        // so the writer thread cannot read it itself). Owner-scoped (MED-1): a
        // second store on this thread must not publish its own head here.
        #[cfg(any(test, feature = "test-hooks"))]
        if let Some(&head) = view::debug_open_inboxes_for(self.owner).first() {
            for db in &self.dbs {
                if let Some(snapshot) = &db.snapshot {
                    snapshot.sink.set_clone_head(head);
                }
                // A10a: the thread-build writer cannot read this thread's
                // registry, so publish the head through the Db's last control
                // too (sink lock on the executor). Owner-scoped above.
                #[cfg(feature = "snapshot-thread")]
                if let Some(control) = db.last_control.as_ref().and_then(|w| w.upgrade()) {
                    control.set_clone_head(head);
                }
            }
        }
        elapsed
    }
    /// Pump 200 µs from an executor wait loop and publish the elapsed time to
    /// [`take_pump_ns`] (§2.5(b), N12). Safe: `&mut self` is the same premise
    /// as [`KvStore::snapshot_pump`].
    pub fn snapshot_pump_wait(&mut self) -> std::time::Duration {
        let deadline = std::time::Instant::now() + std::time::Duration::from_micros(200);
        let elapsed = self.snapshot_pump_source(deadline, view::PumpSource::Wait);
        record_wait_pump(elapsed);
        elapsed
    }
    pub fn swap_dbs(&mut self, first: u32, second: u32) -> bool {
        let (Some(_), Some(_)) = (self.dbs.get(first as usize), self.dbs.get(second as usize))
        else {
            return false;
        };
        // A snapshot follows its Db struct, which is about to change index, so the
        // snapshot cannot continue; abort it (the server treats this as a kill, not an error).
        for db in &mut self.dbs {
            #[cfg(feature = "snapshot-thread")]
            db.abort_thread_snapshot();
            db.abort_snapshot();
        }
        // C1: thread-wide, so a marked table MOVEd into any Db is unmarked
        // before the swap moves Dbs between indices.
        view::abort_all();
        self.dbs.swap(first as usize, second as usize);
        for (index, db) in self.dbs.iter_mut().enumerate() {
            db.db_index = index as u32;
        }
        true
    }
}
impl Default for KvStore {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(all(test, feature = "snapshot-thread"))]
mod thread_snapshot_tests {
    use super::*;
    #[cfg(not(miri))]
    use proptest::prelude::*;
    use std::sync::{Arc, Mutex};

    struct Records(Arc<Mutex<Vec<Record>>>);
    impl SnapshotSink for Records {
        fn record(&mut self, record: Record) {
            self.0.lock().unwrap().push(record);
        }
    }

    struct BlockingRecord {
        records: Arc<Mutex<Vec<Record>>>,
        entered: std::sync::mpsc::Sender<()>,
        release: std::sync::mpsc::Receiver<()>,
    }
    impl SnapshotSink for BlockingRecord {
        fn record(&mut self, record: Record) {
            self.records.lock().unwrap().push(record);
        }
        fn record_raw(
            &mut self,
            db: u32,
            key: &[u8],
            value: ValueRef<'_>,
            expire: Option<i64>,
        ) -> snapshot_stream::SinkRecord {
            self.entered.send(()).unwrap();
            self.release.recv().unwrap();
            self.records.lock().unwrap().push(Record {
                db,
                key: key.to_vec(),
                value: value.into_bytes(),
                expire,
            });
            snapshot_stream::SinkRecord::Admitted
        }
    }

    #[test]
    fn reader_mid_record_keeps_unvisited_entry_immutable() {
        let records = Arc::new(Mutex::new(Vec::new()));
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let control = snapshot_thread::ThreadControl::new(Box::new(BlockingRecord {
            records: records.clone(),
            entered: entered_tx,
            release: release_rx,
        }));
        let mut db = Db::new();
        db.set(b"k", b"before", None);
        let view = db.start_thread_snapshot(control.clone());
        let reader = snapshot_thread::spawn(vec![view], control, None).unwrap();
        entered_rx.recv().unwrap();
        assert!(db.lru_needs_cas());
        assert_eq!(db.get_touch(b"k"), Some(b"before".to_vec()));
        assert!(matches!(
            db.lookup_unless_due(b"k", true, |_| false),
            Lookup::Hit(_)
        ));
        db.set(b"k", b"after", None);
        release_tx.send(()).unwrap();
        while !reader.is_scan_done() {
            std::thread::yield_now();
        }
        db.end_thread_snapshot();
        reader.stop();
        reader.join().unwrap();
        assert_eq!(records.lock().unwrap()[0].value, b"before");
        assert_eq!(records.lock().unwrap().len(), 1);
    }

    #[test]
    fn thread_snapshot_keeps_prewrite_strings_and_expiry_once() {
        let records = Arc::new(Mutex::new(Vec::new()));
        let control = snapshot_thread::ThreadControl::new(Box::new(Records(records.clone())));
        let mut db = Db::new();
        let large = vec![b'a'; 16 * 1024];
        db.set(b"large", &large, None);
        db.set(b"expiring", b"old", Some(1000));
        let view = db.start_thread_snapshot(control.clone());
        let reader = snapshot_thread::spawn(vec![view], control, None).unwrap();

        db.set(b"large", &vec![b'b'; 16 * 1024], None);
        db.set_expire(b"expiring", Some(2000));
        db.delete(b"expiring");
        db.set(b"inserted", b"new", None);
        while !reader.is_scan_done() {
            std::thread::yield_now();
        }
        db.end_thread_snapshot();
        reader.stop();
        reader.join().unwrap();

        let mut got = records.lock().unwrap().clone();
        got.sort_by(|a, b| a.key.cmp(&b.key));
        assert_eq!(
            got,
            vec![
                Record {
                    db: 0,
                    key: b"expiring".to_vec(),
                    value: b"old".to_vec(),
                    expire: Some(1000),
                },
                Record {
                    db: 0,
                    key: b"large".to_vec(),
                    value: large,
                    expire: None,
                },
            ]
        );
        assert_eq!(db.get(b"inserted"), Some(b"new".to_vec()));
    }

    #[cfg(not(miri))]
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(64))]
        #[test]
        fn thread_snapshot_proptest_exactly_once(
            ops in proptest::collection::vec((0u8..6, 0u8..5, any::<u8>(), 0u16..8192), 1..40)
        ) {
            let records = Arc::new(Mutex::new(Vec::new()));
            let control = snapshot_thread::ThreadControl::new(Box::new(Records(records.clone())));
            let mut db = Db::new();
            let originals: Vec<_> = (0..4u8)
                .map(|i| {
                    let key = vec![b'k', b'0' + i];
                    let value = vec![b'a' + i; if i == 0 { 8192 } else { 8 }];
                    let expire = (i % 2 == 0).then_some(1000 + i64::from(i));
                    db.set(&key, &value, expire);
                    Record { db: 0, key, value, expire }
                })
                .collect();
            let view = db.start_thread_snapshot(control.clone());
            let reader = snapshot_thread::spawn(vec![view], control, None).unwrap();
            for (kind, slot, byte, len) in ops {
                let key = vec![b'k', b'0' + slot];
                match kind {
                    0 => db.set(&key, &vec![byte; 4096 + usize::from(len)], None),
                    1 => { db.delete(&key); },
                    2 => { db.set_expire(&key, Some(2000 + i64::from(len))); },
                    3 => { db.set_expire(&key, None); },
                    4 => { db.get_touch(&key); },
                    _ => db.set_raw(&key, &vec![byte; usize::from(len)], Some(3000)),
                }
            }
            while !reader.is_scan_done() {
                std::thread::yield_now();
            }
            db.end_thread_snapshot();
            reader.stop();
            reader.join().unwrap();
            let mut got = records.lock().unwrap().clone();
            got.sort_by(|a, b| a.key.cmp(&b.key));
            prop_assert_eq!(got, originals);
            prop_assert_eq!(db.memory().version_metadata, 0);
        }
    }

    /// Regression: `stop()` used to notify the condvar without taking the queue mutex, so
    /// a reader between its "stop?" check and its wait missed the wakeup and `join()` hung
    /// forever. A watchdog turns the hang into a failure.
    #[test]
    fn stop_never_loses_the_reader_wakeup() {
        let rounds = if cfg!(miri) { 8 } else { 3000 };
        for round in 0..rounds {
            let control = snapshot_thread::ThreadControl::new(Box::new(Records(Arc::new(
                Mutex::new(Vec::new()),
            ))));
            let mut db = Db::new();
            db.set(b"k", b"v", None);
            let view = db.start_thread_snapshot(control.clone());
            let reader = snapshot_thread::spawn(vec![view], control, None).unwrap();
            for _ in 0..(round % 7) {
                std::thread::yield_now();
            }
            while !reader.is_scan_done() {
                std::thread::yield_now();
            }
            db.end_thread_snapshot();
            reader.stop();
            let (tx, rx) = std::sync::mpsc::channel();
            std::thread::spawn(move || {
                let _ = tx.send(reader.join());
            });
            let joined = rx
                .recv_timeout(std::time::Duration::from_secs(if cfg!(miri) {
                    crate::MIRI_WAIT_SECS
                } else {
                    20
                }))
                .unwrap_or_else(|_| panic!("reader missed the stop wakeup in round {round}"));
            joined.unwrap();
        }
    }

    /// How the pre-snapshot keyspace is shaped.
    #[cfg(not(miri))]
    #[derive(Clone, Copy, Debug)]
    enum Shape {
        /// Growth forbidden once the table has two root buckets, so every bucket chains.
        Chained,
        /// Snapshot starts with an incremental rehash part-way through (keys in table 1).
        Rehashing(u8),
    }

    #[cfg(not(miri))]
    fn expiry_of(i: usize) -> Option<i64> {
        i.is_multiple_of(4).then_some(1000 + i as i64)
    }

    /// Fills `db` shaped per `shape` and returns how many keys it holds, or `None` when the
    /// shape could not be produced (the proptest then rejects the case). `Chained` inserts
    /// `n` keys; `Rehashing` inserts until the first growth begins (about 112 keys), so the
    /// next 16 root buckets are still being migrated and the key that triggered it sits in
    /// table 1.
    #[cfg(not(miri))]
    fn populate(db: &mut Db, n: usize, shape: Shape) -> Option<usize> {
        let mut forbidden = false;
        let mut count = 0;
        for i in 0..n.max(400) {
            if let Shape::Chained = shape
                && i == n
            {
                break;
            }
            if let Shape::Rehashing(_) = shape
                && db.rehash_cursor().is_some()
            {
                break;
            }
            let key = format!("k{}-{i:03}", db.db_index).into_bytes();
            let value = vec![b'a' + (i % 26) as u8; if i % 16 == 0 { 5000 } else { 8 + i % 40 }];
            db.set(&key, &value, expiry_of(i));
            count += 1;
            if let Shape::Chained = shape
                && !forbidden
                && db.table_capacity() >= 2
            {
                db.set_policy(ResizePolicy::Forbid);
                forbidden = true;
            }
        }
        match shape {
            Shape::Chained => (forbidden && db.child_buckets() > 0).then_some(count),
            Shape::Rehashing(steps) => {
                for _ in 0..steps {
                    if db.rehash_cursor().is_none() {
                        break;
                    }
                    db.force_rehash_step();
                }
                db.rehash_cursor().is_some().then_some(count)
            }
        }
    }

    /// Counters that show a case really exercised the path it targets.
    #[cfg(not(miri))]
    #[derive(Clone, Copy, Default)]
    struct PathStats {
        chain_publishes: usize,
        rehash_active_at_start: usize,
        ops_during_scan: usize,
        sync_records: u64,
        limit_waits: u64,
    }

    /// Runs `cases` random cases of `strategy` and sums the path counters, so the caller
    /// can assert the targeted path was hit (a path-silent proptest would still pass).
    #[cfg(not(miri))]
    fn run_cases<S: Strategy>(
        strategy: S,
        case: impl Fn(S::Value) -> Result<PathStats, TestCaseError>,
    ) -> PathStats {
        let mut runner = proptest::test_runner::TestRunner::new(ProptestConfig {
            cases: 128,
            max_global_rejects: 100_000,
            ..ProptestConfig::default()
        });
        let total = std::cell::RefCell::new(PathStats::default());
        runner
            .run(&strategy, |value| {
                let s = case(value)?;
                let mut total = total.borrow_mut();
                total.chain_publishes += s.chain_publishes;
                total.rehash_active_at_start += s.rehash_active_at_start;
                total.ops_during_scan += s.ops_during_scan;
                total.sync_records += s.sync_records;
                total.limit_waits += s.limit_waits;
                Ok(())
            })
            .unwrap();
        total.into_inner()
    }

    /// Runs `ops` against a two-DB store while a reader traverses a snapshot taken after
    /// `populate`. Invariant: the records are exactly the keys that existed at T, each once,
    /// with their value and expiry at T.
    #[cfg(not(miri))]
    fn run_exactly_once(
        shape: Shape,
        n: usize,
        limit: usize,
        ops: &[(u8, u8, u8, u8, u16)],
    ) -> Result<PathStats, TestCaseError> {
        let records = Arc::new(Mutex::new(Vec::new()));
        let control =
            snapshot_thread::ThreadControl::with_limit(Box::new(Records(records.clone())), limit);
        let mut store = KvStore::new();
        let mut originals = Vec::new();
        let mut counts = [0usize; 2];
        for index in 0..2u32 {
            let db = store.db(index).unwrap();
            let count = populate(db, n, shape);
            prop_assume!(count.is_some());
            counts[index as usize] = count.unwrap();
            for i in 0..counts[index as usize] {
                let key = format!("k{index}-{i:03}").into_bytes();
                let value =
                    vec![b'a' + (i % 26) as u8; if i % 16 == 0 { 5000 } else { 8 + i % 40 }];
                originals.push(Record {
                    db: index,
                    key,
                    value,
                    expire: expiry_of(i),
                });
            }
        }
        originals.sort_by(|a, b| (a.db, &a.key).cmp(&(b.db, &b.key)));
        let mut stats = PathStats::default();
        for index in 0..2u32 {
            stats.rehash_active_at_start +=
                usize::from(store.db(index).unwrap().rehash_cursor().is_some());
        }
        let views = (0..2u32)
            .map(|index| {
                store
                    .db(index)
                    .unwrap()
                    .start_thread_snapshot(control.clone())
            })
            .collect();
        let reader = snapshot_thread::spawn(views, control.clone(), None).unwrap();
        for &(db_sel, kind, slot, byte, len) in ops {
            stats.ops_during_scan += usize::from(!reader.is_scan_done());
            let index = u32::from(db_sel % 2);
            let kind = kind % 8;
            let i = usize::from(slot) % counts[index as usize];
            // Few brand-new keys, so the 5x hard-expansion abort stays out of the picture.
            let key = if kind == 6 {
                format!("new{index}-{}", slot % 4).into_bytes()
            } else {
                format!("k{index}-{i:03}").into_bytes()
            };
            let db = store.db(index).unwrap();
            let may_gain_expire = kind == 6 || expiry_of(i).is_some();
            match kind {
                0 => db.set(&key, &vec![byte; usize::from(len) % 2048], None),
                1 => {
                    db.delete(&key);
                }
                2 if may_gain_expire => {
                    db.set_expire(&key, Some(2000 + i64::from(len)));
                }
                3 => {
                    db.set_expire(&key, None);
                }
                4 => {
                    db.get_touch(&key);
                }
                5 if may_gain_expire => {
                    db.set_raw(&key, &vec![byte; usize::from(len) % 512], Some(3000))
                }
                6 => db.set(&key, &vec![byte; usize::from(len) % 700], None),
                _ => {
                    db.lookup_unless_due(&key, true, |_| false);
                }
            }
        }
        while !reader.is_scan_done() {
            std::thread::yield_now();
        }
        prop_assert!(!control.is_aborted(), "unexpected abort");
        for index in 0..2u32 {
            store.db(index).unwrap().end_thread_snapshot();
        }
        reader.stop();
        reader.join().unwrap();
        let mut got = records.lock().unwrap().clone();
        got.sort_by(|a, b| (a.db, &a.key).cmp(&(b.db, &b.key)));
        prop_assert_eq!(got.len(), originals.len());
        prop_assert!(got == originals, "snapshot differs from the state at T");
        for index in 0..2u32 {
            prop_assert_eq!(store.db(index).unwrap().memory().version_metadata, 0);
            stats.chain_publishes += store.db(index).unwrap().snapshot_chain_publishes();
        }
        stats.sync_records = control.sync_records();
        stats.limit_waits = control.limit_waits();
        Ok(stats)
    }

    #[cfg(not(miri))]
    type Ops = Vec<(u8, u8, u8, u8, u16)>;
    #[cfg(not(miri))]
    fn ops_strategy() -> impl Strategy<Value = Ops> {
        proptest::collection::vec(
            (
                any::<u8>(),
                any::<u8>(),
                any::<u8>(),
                any::<u8>(),
                any::<u16>(),
            ),
            1..120,
        )
    }

    // >= 64 keys per DB in forced chains; two DBs interleaved.
    #[cfg(not(miri))]
    #[test]
    fn thread_snapshot_chained_two_dbs_exactly_once() {
        let total = run_cases((64usize..=66, ops_strategy()), |(n, ops)| {
            run_exactly_once(Shape::Chained, n, usize::MAX / 2, &ops)
        });
        assert!(total.chain_publishes > 0, "no chain was published mid-scan");
        assert!(total.ops_during_scan > 0, "no op ran before the scan ended");
    }

    // The snapshot starts while an incremental rehash is part-way through.
    #[cfg(not(miri))]
    #[test]
    fn thread_snapshot_during_rehash_exactly_once() {
        let total = run_cases(
            (64usize..=100, 0u8..4, ops_strategy()),
            |(n, steps, ops)| run_exactly_once(Shape::Rehashing(steps), n, usize::MAX / 2, &ops),
        );
        assert!(
            total.rehash_active_at_start > 0,
            "the rehash cursor was never active at snapshot start"
        );
        assert!(total.ops_during_scan > 0, "no op ran before the scan ended");
    }

    // Tiny retire limit: scheme C (record_synchronously + wait_below_limit) fires
    // between ordinary retirements. Chained and rehashing shapes alternate by n.
    #[cfg(not(miri))]
    #[test]
    fn thread_snapshot_backpressure_fallback_exactly_once() {
        let total = run_cases(
            (64usize..=80, 64usize..4096, ops_strategy()),
            |(n, limit, ops)| {
                let shape = if n % 2 == 0 {
                    Shape::Chained
                } else {
                    Shape::Rehashing(0)
                };
                run_exactly_once(shape, n, limit, &ops)
            },
        );
        assert!(total.sync_records > 0, "scheme C never recorded");
        assert!(
            total.limit_waits > 0,
            "the executor never waited at the limit"
        );
        assert!(total.ops_during_scan > 0, "no op ran before the scan ended");
    }

    /// A reader that dies in its post-scan drain loop (outside `catch_unwind`) while the
    /// executor sits in `wait_below_limit` must release the executor and fail the snapshot.
    #[test]
    fn reader_death_after_scan_releases_waiting_executor() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let mut db = Db::new();
        db.set(b"a", b"old", None);
        // The limit equals the entry's size, so one retirement leaves the executor waiting.
        let control = snapshot_thread::ThreadControl::with_limit(
            Box::new(Records(Arc::new(Mutex::new(Vec::new())))),
            db.memory().entry,
        );
        let view = db.start_thread_snapshot(control.clone());
        let reader = snapshot_thread::spawn(vec![view], control.clone(), None).unwrap();
        while !reader.is_scan_done() {
            std::thread::yield_now();
        }
        // The post-scan drain loop panics on its next wakeup (the retirement below).
        control.inject_drain_panic.store(true, Ordering::SeqCst);
        // Watchdog: if the executor is stuck, abort so the test fails instead of hanging.
        let done = Arc::new(AtomicBool::new(false));
        let hung = Arc::new(AtomicBool::new(false));
        let watchdog = {
            let (control, done, hung) = (control.clone(), done.clone(), hung.clone());
            std::thread::spawn(move || {
                let start = std::time::Instant::now();
                while !done.load(Ordering::SeqCst) {
                    if start.elapsed()
                        > std::time::Duration::from_secs(if cfg!(miri) {
                            crate::MIRI_WAIT_SECS
                        } else {
                            20
                        })
                    {
                        hung.store(true, Ordering::SeqCst);
                        control.request_abort();
                        return;
                    }
                    std::thread::sleep(std::time::Duration::from_millis(10));
                }
            })
        };
        db.set_expire(b"a", Some(5000)); // records the pre-image synchronously
        db.set(b"a", b"new", None); // retires the recorded entry, then waits below the limit
        done.store(true, Ordering::SeqCst);
        watchdog.join().unwrap();
        assert!(
            !hung.load(Ordering::SeqCst),
            "executor hung in wait_below_limit"
        );
        assert!(control.is_aborted(), "a dead reader must fail the snapshot");
        db.abort_thread_snapshot();
        reader.stop();
        assert!(reader.join().is_err());
    }

    /// A sink that copies like the real `StreamSink` (memcpy, never blocks in `record_raw`)
    /// and reports output backpressure through `backpressured()` while `stalled` is set.
    #[cfg(not(miri))]
    struct MemcpySink {
        records: Arc<Mutex<Vec<Record>>>,
        stalled: Arc<std::sync::atomic::AtomicBool>,
    }
    #[cfg(not(miri))]
    impl SnapshotSink for MemcpySink {
        fn record(&mut self, record: Record) {
            self.records.lock().unwrap().push(record);
        }
        fn backpressured(&self) -> bool {
            self.stalled.load(std::sync::atomic::Ordering::Acquire)
        }
    }

    /// The longest `wait_below_limit` the stall tests accept. Release builds keep a tight
    /// wall-clock bound; the debug profile (several times slower, and flaky under host load)
    /// only checks that the scenario completes without an executor wait over 5 s.
    #[cfg(not(miri))]
    const MAX_LIMIT_WAIT_US: u64 = if cfg!(debug_assertions) {
        5_000_000
    } else {
        200_000
    };

    /// The bound the stall tests enforce, from [`MAX_LIMIT_WAIT_US`] unless the
    /// `FERROKV_TEST_MAX_LIMIT_WAIT_US` override is set. The override exists for shared
    /// CI runners only, whose scheduling tails are host load rather than product
    /// behaviour; PC CI and developer machines set nothing and always enforce the
    /// tight bound.
    #[cfg(not(miri))]
    fn max_limit_wait_us() -> u64 {
        std::env::var("FERROKV_TEST_MAX_LIMIT_WAIT_US")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(MAX_LIMIT_WAIT_US)
    }

    /// Output-stall regression (HIGH-2 / H1): `keys` values of `value_len` bytes are
    /// overwritten while the output writer is stalled for `stall`. The reader must keep
    /// freeing already-recorded retired entries, so the executor never waits long in
    /// `wait_below_limit`. Returns (longest wait_below_limit us, longest set() ms, waits,
    /// syncs, starved frees, longest free_recorded destroy us, longest reader gap us).
    #[cfg(not(miri))]
    fn overwrite_burst_under_output_stall(
        keys: usize,
        value_len: usize,
        stall: std::time::Duration,
    ) -> (u64, f64, u64, u64, u64, u64, u64) {
        let (wait_us, max_set_ms, waits, syncs, _, starved, free_max_us, reader_gap_us) =
            overwrite_burst_with_limit(
                keys,
                value_len,
                stall,
                snapshot_thread::DEFAULT_RETIRE_LIMIT,
            );
        (
            wait_us,
            max_set_ms,
            waits,
            syncs,
            starved,
            free_max_us,
            reader_gap_us,
        )
    }

    /// As [`overwrite_burst_under_output_stall`] with a chosen retire limit; also returns
    /// the retired-bytes peak.
    #[cfg(not(miri))]
    fn overwrite_burst_with_limit(
        keys: usize,
        value_len: usize,
        stall: std::time::Duration,
        limit: usize,
    ) -> (u64, f64, u64, u64, usize, u64, u64, u64) {
        use std::sync::atomic::{AtomicBool, Ordering};
        let records = Arc::new(Mutex::new(Vec::new()));
        let stalled = Arc::new(AtomicBool::new(true));
        let control = snapshot_thread::ThreadControl::with_limit(
            Box::new(MemcpySink {
                records: records.clone(),
                stalled: stalled.clone(),
            }),
            limit,
        );
        let mut db = Db::new();
        let old = vec![b'o'; value_len];
        // Every key already has an expire, so replacing an entry (EXPIRE with a new deadline)
        // does not add to the expires index, which would trigger a hard-expansion abort.
        for i in 0..keys {
            db.set(format!("big{i:06}").as_bytes(), &old, Some(900));
        }
        let view = db.start_thread_snapshot(control.clone());
        let begin = std::time::Instant::now();
        let reader = snapshot_thread::spawn(vec![view], control.clone(), None).unwrap();
        // The stall lasts until the burst is done and at least `stall`, but never more than
        // 10 s, so a regression shows up as a long wait instead of a deadlock.
        let burst_done = Arc::new(AtomicBool::new(false));
        let releaser = {
            let (stalled, burst_done) = (stalled.clone(), burst_done.clone());
            std::thread::spawn(move || {
                while begin.elapsed() < stall
                    || (!burst_done.load(Ordering::Acquire)
                        && begin.elapsed()
                            < std::time::Duration::from_secs(if cfg!(debug_assertions) {
                                60
                            } else {
                                10
                            }))
                {
                    std::thread::sleep(std::time::Duration::from_millis(1));
                }
                stalled.store(false, Ordering::Release);
            })
        };
        let new = vec![b'n'; value_len];
        let mut max_set = std::time::Duration::ZERO;
        // Write from the far end so most keys are still unvisited when written. An overwrite
        // of an unvisited value by SET is no longer charged against the retire limit
        // (ADR-0007 section 3), so each key first goes through EXPIRE, a replacement whose
        // retired pre-image is charged and which records synchronously at the limit, and is
        // then overwritten by SET, which retires the already recorded entry to the `done`
        // queue the reader frees without waiting for the output.
        for i in (0..keys).rev() {
            let t = std::time::Instant::now();
            let key = format!("big{i:06}");
            db.set_expire(key.as_bytes(), Some(1000 + i as i64));
            db.set(key.as_bytes(), &new, Some(900));
            max_set = max_set.max(t.elapsed());
        }
        let burst = begin.elapsed();
        let still_stalled = stalled.load(Ordering::Acquire);
        burst_done.store(true, Ordering::Release);
        // Report the counters before the wall-clock assert: a real H1 regression
        // panics at `still_stalled`, so without this the starved/free-max/reader-gap
        // diagnosis would be lost for exactly the failure it targets.
        {
            use std::sync::atomic::Ordering as Ord;
            eprintln!(
                "stall-test {keys} x {value_len} B: burst {burst:?}, longest wait_below_limit {} us ({} waits), longest set() {:.1} ms, sync records {syncs}, retired peak {} B, starved {starved}, free-max {free_max_us} us, reader-gap {reader_gap_us} us",
                control.limit_wait_max_us(),
                control.limit_waits(),
                max_set.as_secs_f64() * 1000.0,
                control.retired_peak_bytes(),
                starved = control.starved_frees.load(Ord::SeqCst),
                free_max_us = control.free_max_us.load(Ord::SeqCst),
                reader_gap_us = control.reader_gap_max_us.load(Ord::SeqCst),
                syncs = control.sync_records(),
            );
        }
        // Wall-clock assertion: release builds only (see MAX_LIMIT_WAIT_US).
        if !cfg!(debug_assertions) {
            assert!(
                still_stalled,
                "the burst ({burst:?}) must finish inside the output stall"
            );
        }
        releaser.join().unwrap();
        while !reader.is_scan_done() {
            std::thread::yield_now();
        }
        db.end_thread_snapshot();
        reader.stop();
        reader.join().expect("snapshot reader");
        let got = records.lock().unwrap();
        assert_eq!(got.len(), keys, "every key exactly once");
        assert!(got.iter().all(|r| r.value == old), "point-in-time values");
        let waits = control.limit_waits();
        let syncs = control.sync_records();
        let starved = control.starved_frees.load(Ordering::SeqCst);
        let free_max_us = control.free_max_us.load(Ordering::SeqCst);
        let reader_gap_us = control.reader_gap_max_us.load(Ordering::SeqCst);
        eprintln!(
            "stall-test {keys} x {value_len} B: burst {burst:?}, longest wait_below_limit {} us ({} waits), longest set() {:.1} ms, sync records {syncs}, retired peak {} B, starved {starved}, free-max {free_max_us} us, reader-gap {reader_gap_us} us",
            control.limit_wait_max_us(),
            waits,
            max_set.as_secs_f64() * 1000.0,
            control.retired_peak_bytes()
        );
        (
            control.limit_wait_max_us(),
            max_set.as_secs_f64() * 1000.0,
            waits,
            syncs,
            control.retired_peak_bytes(),
            starved,
            free_max_us,
            reader_gap_us,
        )
    }

    #[cfg(not(miri))]
    #[test]
    fn output_stall_does_not_hold_the_executor_large_values() {
        let (wait_us, _, waits, syncs, starved, free_max_us, reader_gap_us) =
            overwrite_burst_under_output_stall(40, 1 << 20, std::time::Duration::from_millis(500));
        assert!(
            waits > 0 && syncs > 0,
            "the burst must hit the limit path ({waits} waits, {syncs} syncs)"
        );
        assert_eq!(
            starved, 0,
            "executor waited with nothing freeable (wait {wait_us} us, free-max {free_max_us} us, reader-gap {reader_gap_us} us)"
        );
        assert!(
            wait_us < max_limit_wait_us(),
            "wait_below_limit blocked {wait_us} us (starved {starved}, free-max {free_max_us} us, reader-gap {reader_gap_us} us)"
        );
    }

    #[cfg(not(miri))]
    #[test]
    fn output_stall_does_not_hold_the_executor_many_small_values() {
        let (wait_us, _, waits, syncs, starved, free_max_us, reader_gap_us) =
            overwrite_burst_under_output_stall(60_000, 100, std::time::Duration::from_millis(500));
        assert!(
            waits > 0 && syncs > 0,
            "the burst must hit the limit path ({waits} waits, {syncs} syncs)"
        );
        assert_eq!(
            starved, 0,
            "executor waited with nothing freeable (wait {wait_us} us, free-max {free_max_us} us, reader-gap {reader_gap_us} us)"
        );
        assert!(
            wait_us < max_limit_wait_us(),
            "wait_below_limit blocked {wait_us} us (starved {starved}, free-max {free_max_us} us, reader-gap {reader_gap_us} us)"
        );
    }

    /// Finds a value length whose entry allocation (as the executor accounts it) is as
    /// close as possible to `target` bytes, with the allocation it really gets, so the
    /// test respects allocator size classes (jemalloc, mimalloc).
    #[cfg(not(miri))]
    fn value_len_for_allocation(target: usize) -> (usize, usize) {
        let alloc_of = |len: usize| {
            let mut probe = Db::new();
            probe.set(b"big000000", &vec![b'o'; len], Some(900));
            probe.memory().entry
        };
        let mut len = target.saturating_sub(100).max(1);
        let mut best = (len, alloc_of(len));
        for _ in 0..8 {
            if best.1 == target {
                break;
            }
            len = (len as isize + (target as isize - best.1 as isize)).max(1) as usize;
            let a = alloc_of(len);
            if a.abs_diff(target) < best.1.abs_diff(target) {
                best = (len, a);
            }
        }
        best
    }

    /// Review 3 H1: when the unvisited preimages sum to exactly the retire limit, the
    /// executor must not wait for the disk. The limit is set to a whole number of entry
    /// allocations (about 8 MiB for 64 B and 128 B, 8 entries for 1 MiB) so the burst lands
    /// on it for 64 B, 128 B and 1 MiB allocations whatever the allocator's size classes.
    #[cfg(not(miri))]
    #[test]
    fn output_stall_does_not_hold_the_executor_exact_limit() {
        for target in [64usize, 128, 1 << 20] {
            let (value_len, a) = value_len_for_allocation(target);
            let fit = (8 * 1024 * 1024usize).div_ceil(a);
            let limit = fit * a;
            let keys = fit + 64;
            let (wait_us, _, waits, syncs, peak, starved, free_max_us, reader_gap_us) =
                overwrite_burst_with_limit(
                    keys,
                    value_len,
                    std::time::Duration::from_millis(500),
                    limit,
                );
            eprintln!(
                "exact-limit target {target}: value_len {value_len}, allocation {a}, keys {keys}, limit {limit}, peak {peak}"
            );
            assert!(
                waits > 0 && syncs > 0 && peak >= limit,
                "{target} B: the burst must reach the limit ({waits} waits, {syncs} syncs, peak {peak})"
            );
            assert_eq!(
                starved, 0,
                "{target} B: executor waited with nothing freeable (wait {wait_us} us, free-max {free_max_us} us, reader-gap {reader_gap_us} us)"
            );
            assert!(
                wait_us < max_limit_wait_us(),
                "{target} B (allocation {a}): wait_below_limit blocked {wait_us} us (starved {starved}, free-max {free_max_us} us, reader-gap {reader_gap_us} us)"
            );
        }
    }

    /// Review 3 M1: the drain must wake the executor when its free crosses the limit even
    /// if a retire pushed the total over the limit while the reader was busy destroying the
    /// entry. The hook widens that window to `GAP_MS`; the executor, waiting on the limit
    /// during it, must be released when the free completes and not held until the stalled
    /// output recovers (1 s here).
    #[cfg(not(miri))]
    #[test]
    fn drain_wakes_executor_that_crossed_the_limit_during_a_free() {
        use std::sync::atomic::{AtomicBool, Ordering};
        const GAP_MS: u64 = 100;
        let mut probe = Db::new();
        probe.set(b"k00000", &vec![b'o'; 1024], Some(900));
        let a = probe.memory().entry;
        let records = Arc::new(Mutex::new(Vec::new()));
        let stalled = Arc::new(AtomicBool::new(true));
        let control = snapshot_thread::ThreadControl::with_limit(
            Box::new(MemcpySink {
                records: records.clone(),
                stalled: stalled.clone(),
            }),
            10 * a + a / 2,
        );
        let mut db = Db::new();
        let old = vec![b'o'; 1024];
        let n = 2000;
        for i in 0..n {
            db.set(format!("k{i:05}").as_bytes(), &old, Some(900));
        }
        let view = db.start_thread_snapshot(control.clone());
        let reader = snapshot_thread::spawn(vec![view], control.clone(), None).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(50));
        // Ten pending preimages: under the limit, so no synchronous record.
        for i in 0..10 {
            db.set_expire(
                format!("k{:05}", n - 1 - i).as_bytes(),
                Some(5000 + i as i64),
            );
        }
        assert_eq!(control.sync_records(), 0);
        control.drain_gap_ms.store(GAP_MS, Ordering::SeqCst);
        control.drain_gap_armed.store(true, Ordering::SeqCst);
        stalled.store(false, Ordering::Release);
        while !control.drain_gap_entered.load(Ordering::SeqCst) {
            std::thread::yield_now();
        }
        // The reader is now inside the gap; stall the output again, as the disk would.
        stalled.store(true, Ordering::Release);
        let releaser = {
            let stalled = stalled.clone();
            std::thread::spawn(move || {
                std::thread::sleep(std::time::Duration::from_millis(1000));
                stalled.store(false, Ordering::Release);
            })
        };
        let t = std::time::Instant::now();
        db.set_expire(format!("k{:05}", n - 20).as_bytes(), Some(6000));
        db.set(format!("k{:05}", n - 20).as_bytes(), b"new", Some(900));
        let took = t.elapsed();
        releaser.join().unwrap();
        while !reader.is_scan_done() {
            std::thread::yield_now();
        }
        db.end_thread_snapshot();
        reader.stop();
        reader.join().unwrap();
        assert_eq!(records.lock().unwrap().len(), n);
        assert!(
            took < std::time::Duration::from_millis(GAP_MS + 250),
            "set() blocked {took:?}; the hook alone is {GAP_MS} ms"
        );
    }

    /// Review 4: a crossing retire (scheme C, `done`) queued after the unvisited ones must
    /// not sit behind them in the drain's batch. The hook holds the drain just before it
    /// takes the queues; the output then stalls for 1.5 s. The drain must free the `done`
    /// entry first, so the executor waits for the hook only and not for the output.
    #[cfg(not(miri))]
    #[test]
    fn drain_frees_done_entries_before_blocking_on_unvisited_ones() {
        use std::sync::atomic::{AtomicBool, Ordering};
        const HOOK_MS: u64 = 300;
        // The reader runs concurrently and may visit the eleventh key before the executor
        // retires it; that run proves nothing, so repeat (as the server counter test does).
        for _attempt in 0..30 {
            let mut probe = Db::new();
            probe.set(b"k00000", &vec![b'o'; 1024], Some(900));
            let a = probe.memory().entry;
            let records = Arc::new(Mutex::new(Vec::new()));
            let stalled = Arc::new(AtomicBool::new(true));
            let control = snapshot_thread::ThreadControl::with_limit(
                Box::new(MemcpySink {
                    records: records.clone(),
                    stalled: stalled.clone(),
                }),
                10 * a + a / 2,
            );
            let mut db = Db::new();
            let old = vec![b'o'; 1024];
            let n = 2000;
            for i in 0..n {
                db.set(format!("k{i:05}").as_bytes(), &old, Some(900));
            }
            let view = db.start_thread_snapshot(control.clone());
            let reader = snapshot_thread::spawn(vec![view], control.clone(), None).unwrap();
            std::thread::sleep(std::time::Duration::from_millis(50));
            // Ten pending preimages: under the limit, so no synchronous record.
            for i in 0..10 {
                db.set_expire(
                    format!("k{:05}", n - 1 - i).as_bytes(),
                    Some(5000 + i as i64),
                );
            }
            assert_eq!(control.sync_records(), 0);
            control.drain_take_ms.store(HOOK_MS, Ordering::SeqCst);
            control.drain_take_armed.store(true, Ordering::SeqCst);
            stalled.store(false, Ordering::Release);
            while !control.drain_take_entered.load(Ordering::SeqCst) {
                std::thread::yield_now();
            }
            stalled.store(true, Ordering::Release);
            let releaser = {
                let stalled = stalled.clone();
                std::thread::spawn(move || {
                    std::thread::sleep(std::time::Duration::from_millis(1500));
                    stalled.store(false, Ordering::Release);
                })
            };
            // The eleventh retire reaches the limit: recorded synchronously, queued as `done`,
            // and the executor then waits for retired bytes to fall below the limit.
            let t = std::time::Instant::now();
            db.set_expire(format!("k{:05}", n - 11).as_bytes(), Some(6000));
            db.set(format!("k{:05}", n - 11).as_bytes(), b"new", Some(900));
            let took = t.elapsed();
            let reached_limit = control.sync_records() == 1;
            releaser.join().unwrap();
            while !reader.is_scan_done() {
                std::thread::yield_now();
            }
            db.end_thread_snapshot();
            reader.stop();
            reader.join().unwrap();
            assert_eq!(records.lock().unwrap().len(), n);
            if !reached_limit {
                // The reader got to the eleventh key before the executor did, so its retire was
                // not the crossing one; the scenario needs the executor to be first. Try again.
                continue;
            }
            assert!(
                took < std::time::Duration::from_millis(HOOK_MS + 250),
                "set() blocked {took:?}; the hook alone is {HOOK_MS} ms"
            );
            return;
        }
        panic!("the executor never reached the eleventh key before the reader");
    }

    /// Ending access under a live reader would free its memory: it must refuse, leave the
    /// snapshot intact, and work once the scan is done.
    #[test]
    fn end_thread_snapshot_before_scan_done_refuses_and_keeps_state() {
        let control = snapshot_thread::ThreadControl::new(Box::new(Records(Arc::new(Mutex::new(
            Vec::new(),
        )))));
        let mut db = Db::new();
        db.set(b"k", b"v", None);
        let _view = db.start_thread_snapshot(control.clone());
        assert!(!control.is_scan_done());
        let refused = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            db.end_thread_snapshot();
        }));
        assert!(refused.is_err(), "ending before scan_done must panic");
        assert!(
            db.thread_snapshot.is_some(),
            "the snapshot must stay active"
        );
        control.abort_without_reader();
        db.end_thread_snapshot();
        assert!(db.thread_snapshot.is_none());
        assert_eq!(db.get(b"k"), Some(b"v".to_vec()));
    }

    #[test]
    fn hard_expand_aborts_thread_snapshot_before_resizing() {
        let records = Arc::new(Mutex::new(Vec::new()));
        let control = snapshot_thread::ThreadControl::new(Box::new(Records(records)));
        let mut db = Db::new();
        db.set(b"seed", b"v", None);
        let view = db.start_thread_snapshot(control.clone());
        let reader = snapshot_thread::spawn(vec![view], control.clone(), None).unwrap();
        for i in 0..40 {
            db.set(format!("key{i}").as_bytes(), b"v", None);
        }
        assert!(control.is_aborted());
        assert_eq!(db.len(), 41);
        reader.stop();
        assert!(reader.join().is_err());
    }

    /// ADR-0010 (c) 4b: `snapshot_hard_expand_kills` counts the hard-expand
    /// kill (`abort_for_hard_expand`). Guard-removed, the counter stays 0.
    #[test]
    fn snapshot_hard_expand_kills_counts_the_abort() {
        reset_snapshot_metrics();
        let records = Arc::new(Mutex::new(Vec::new()));
        let control = snapshot_thread::ThreadControl::new(Box::new(Records(records)));
        let mut db = Db::new();
        db.set(b"seed", b"v", None);
        let view = db.start_thread_snapshot(control.clone());
        let reader = snapshot_thread::spawn(vec![view], control.clone(), None).unwrap();
        for i in 0..40 {
            db.set(format!("key{i}").as_bytes(), b"v", None);
        }
        assert!(
            control.is_aborted(),
            "precondition: the expand killed the save"
        );
        assert!(
            snapshot_metrics().hard_expand_kills >= 1,
            "the hard-expand kill is counted"
        );
        assert!(
            snapshot_metrics().hard_expand_kill_fill_pct >= 500,
            "the fill at the kill is the ~500% hard-expand threshold"
        );
        reader.stop();
        let _ = reader.join();
    }

    #[test]
    fn snapshot_hard_expand_kills_count_once_per_event() {
        reset_snapshot_metrics();
        let records = Arc::new(Mutex::new(Vec::new()));
        let control = snapshot_thread::ThreadControl::new(Box::new(Records(records)));
        let mut db0 = Db::new();
        let mut db1 = Db::new();
        db0.set(b"seed0", b"v", None);
        db1.set(b"seed1", b"v", None);
        let v0 = db0.start_thread_snapshot(control.clone());
        let v1 = db1.start_thread_snapshot(control.clone());
        let reader = snapshot_thread::spawn(vec![v0, v1], control.clone(), None).unwrap();
        for i in 0..40 {
            db0.set(format!("a{i}").as_bytes(), b"v", None);
        }
        assert!(
            control.is_aborted(),
            "precondition: the first Db killed the save"
        );
        // The second Db still holds a snapshot view and reaches its own hard
        // expand. The save is already killed, so it must not count again.
        for i in 0..40 {
            db1.set(format!("b{i}").as_bytes(), b"v", None);
        }
        assert_eq!(
            snapshot_metrics().hard_expand_kills,
            1,
            "one kill event is counted once, not once per Db"
        );
        reader.stop();
        let _ = reader.join();
    }

    #[test]
    fn flush_and_swap_abort_before_freeing_table_arrays() {
        let control = snapshot_thread::ThreadControl::new(Box::new(Records(Arc::new(Mutex::new(
            Vec::new(),
        )))));
        let mut store = KvStore::new();
        store.db(0).unwrap().set(b"left", b"a", None);
        store.db(1).unwrap().set(b"right", b"b", None);
        let views = [0, 1]
            .into_iter()
            .map(|index| {
                store
                    .db(index)
                    .unwrap()
                    .start_thread_snapshot(control.clone())
            })
            .collect();
        let reader = snapshot_thread::spawn(views, control, None).unwrap();
        assert!(store.swap_dbs(0, 1));
        store.db(0).unwrap().flush();
        reader.stop();
        assert!(reader.join().is_err());
        assert!(store.db(0).unwrap().is_empty());
        assert_eq!(store.db(1).unwrap().get(b"left"), Some(b"a".to_vec()));
    }

    #[cfg(not(miri))]
    #[test]
    fn large_retirement_uses_synchronous_hook_once() {
        let records = Arc::new(Mutex::new(Vec::new()));
        let control = snapshot_thread::ThreadControl::new(Box::new(Records(records.clone())));
        let mut db = Db::new();
        let old = vec![b'o'; 9 * 1024 * 1024];
        db.set(b"large", &old, None);
        let view = db.start_thread_snapshot(control.clone());
        let reader = snapshot_thread::spawn(vec![view], control, None).unwrap();
        db.set_expire(b"large", Some(5000));
        while !reader.is_scan_done() {
            std::thread::yield_now();
        }
        db.end_thread_snapshot();
        reader.stop();
        reader.join().unwrap();
        assert_eq!(
            records.lock().unwrap().as_slice(),
            &[Record {
                db: 0,
                key: b"large".to_vec(),
                value: old,
                expire: None,
            }]
        );
    }

    /// A table pinned to a single root bucket (growth forbidden after the first key), so
    /// `n` keys form a chain of child buckets. Returns the point-in-time records.
    fn chained_db(n: usize) -> (Db, Vec<Record>) {
        chained_db_with(n, None)
    }

    /// As [`chained_db`], every key with the given expire.
    fn chained_db_with(n: usize, expire: Option<i64>) -> (Db, Vec<Record>) {
        let mut db = Db::new();
        let mut originals = Vec::new();
        for i in 0..n {
            let key = format!("c{i:03}").into_bytes();
            let value = format!("v{i:03}").into_bytes();
            db.set(&key, &value, expire);
            if i == 0 {
                db.set_policy(ResizePolicy::Forbid);
            }
            originals.push(Record {
                db: 0,
                key,
                value,
                expire,
            });
        }
        assert!(db.child_buckets() > 0, "keys must form a chain");
        originals.sort_by(|a, b| a.key.cmp(&b.key));
        (db, originals)
    }

    #[test]
    fn miri_two_thread_chained_table() {
        let records = Arc::new(Mutex::new(Vec::new()));
        let control = snapshot_thread::ThreadControl::new(Box::new(Records(records.clone())));
        let (mut db, originals) = chained_db(24);
        let view = db.start_thread_snapshot(control.clone());
        let reader = snapshot_thread::spawn(vec![view], control, None).unwrap();
        for i in (0..24).step_by(3) {
            db.set(format!("c{i:03}").as_bytes(), b"new", None);
        }
        for i in (1..24).step_by(5) {
            db.delete(format!("c{i:03}").as_bytes());
        }
        for i in 0..4 {
            db.set(format!("post{i}").as_bytes(), b"p", None);
        }
        while !reader.is_scan_done() {
            std::thread::yield_now();
        }
        db.end_thread_snapshot();
        reader.stop();
        reader.join().unwrap();
        let mut got = records.lock().unwrap().clone();
        got.sort_by(|a, b| a.key.cmp(&b.key));
        assert_eq!(got, originals);
    }

    /// The chain is created while the reader scans: five keys in one root bucket, then ten
    /// new keys during the snapshot publish a child bucket (Release store the reader must
    /// Acquire). Asserts the publish happened in the window, so the case cannot silently
    /// stop covering it.
    #[test]
    fn miri_two_thread_chain_created_during_scan() {
        let records = Arc::new(Mutex::new(Vec::new()));
        let control = snapshot_thread::ThreadControl::new(Box::new(Records(records.clone())));
        let mut db = Db::new();
        let mut originals = Vec::new();
        for i in 0..5 {
            let key = format!("c{i:03}").into_bytes();
            let value = format!("v{i:03}").into_bytes();
            db.set(&key, &value, None);
            if i == 0 {
                db.set_policy(ResizePolicy::Forbid);
            }
            originals.push(Record {
                db: 0,
                key,
                value,
                expire: None,
            });
        }
        assert_eq!(db.child_buckets(), 0, "no chain before the snapshot");
        let view = db.start_thread_snapshot(control.clone());
        let reader = snapshot_thread::spawn(vec![view], control, None).unwrap();
        for i in 0..10 {
            db.set(format!("new{i}").as_bytes(), b"p", None);
        }
        assert!(
            db.snapshot_chain_publishes() > 0 && db.child_buckets() > 0,
            "a chain must be published while the snapshot is active"
        );
        for i in (0..5).step_by(2) {
            db.set(format!("c{i:03}").as_bytes(), b"overwritten", None);
        }
        db.delete(b"c001");
        while !reader.is_scan_done() {
            std::thread::yield_now();
        }
        db.end_thread_snapshot();
        reader.stop();
        reader.join().unwrap();
        let mut got = records.lock().unwrap().clone();
        got.sort_by(|a, b| a.key.cmp(&b.key));
        assert_eq!(got, originals);
    }

    /// Backpressured for the first `budget` polls, then free-flowing.
    struct BudgetSink {
        records: Arc<Mutex<Vec<Record>>>,
        budget: Arc<std::sync::atomic::AtomicUsize>,
    }
    impl SnapshotSink for BudgetSink {
        fn record(&mut self, record: Record) {
            self.records.lock().unwrap().push(record);
        }
        fn backpressured(&self) -> bool {
            use std::sync::atomic::Ordering;
            loop {
                let b = self.budget.load(Ordering::SeqCst);
                if b == 0 {
                    return false;
                }
                if self
                    .budget
                    .compare_exchange(b, b - 1, Ordering::SeqCst, Ordering::SeqCst)
                    .is_ok()
                {
                    return true;
                }
            }
        }
    }

    /// Review 3 M2: `free_recorded` and the removal of freed entries from the reader's
    /// held batch under Miri. A tiny limit makes every write take the synchronous-record
    /// path while the output is backpressured and the reader holds a 24-entry chained
    /// bucket, so the executor's overwrites and deletes put recorded entries of that bucket
    /// on the `done` queue for the reader to free while it still holds them.
    #[test]
    fn miri_two_thread_free_recorded_with_held_batch() {
        use std::sync::atomic::Ordering;
        let records = Arc::new(Mutex::new(Vec::new()));
        let budget = Arc::new(std::sync::atomic::AtomicUsize::new(if cfg!(miri) {
            400
        } else {
            100_000
        }));
        let control = snapshot_thread::ThreadControl::with_limit(
            Box::new(BudgetSink {
                records: records.clone(),
                budget,
            }),
            1,
        );
        let (mut db, originals) = chained_db_with(24, Some(900));
        let view = db.start_thread_snapshot(control.clone());
        let reader = snapshot_thread::spawn(vec![view], control.clone(), None).unwrap();
        for i in (0..24).rev().step_by(2) {
            db.set_expire(format!("c{i:03}").as_bytes(), Some(7000 + i as i64));
            db.set(format!("c{i:03}").as_bytes(), b"new", Some(900));
        }
        for i in (1..24).step_by(4) {
            db.set_expire(format!("c{i:03}").as_bytes(), Some(7500 + i as i64));
            db.delete(format!("c{i:03}").as_bytes());
        }
        for i in (0..24).step_by(3) {
            db.set_expire(format!("c{i:03}").as_bytes(), Some(8000 + i as i64));
            db.set(format!("c{i:03}").as_bytes(), b"again", Some(900));
        }
        while !reader.is_scan_done() {
            std::thread::yield_now();
        }
        db.end_thread_snapshot();
        reader.stop();
        reader.join().unwrap();
        let mut got = records.lock().unwrap().clone();
        got.sort_by(|a, b| a.key.cmp(&b.key));
        assert_eq!(got, originals);
        assert!(
            control.freed_recorded.load(Ordering::SeqCst) > 0,
            "the reader must have freed recorded entries during the output stall"
        );
        assert!(
            control.held_removed.load(Ordering::SeqCst) > 0,
            "the held-batch removal path must have been exercised"
        );
    }

    #[cfg(miri)]
    #[test]
    fn miri_two_thread_small_table() {
        let records = Arc::new(Mutex::new(Vec::new()));
        let control = snapshot_thread::ThreadControl::new(Box::new(Records(records.clone())));
        let mut db = Db::new();
        db.set(b"a", b"0", None);
        db.set(b"b", b"1", None);
        let view = db.start_thread_snapshot(control.clone());
        let reader = snapshot_thread::spawn(vec![view], control, None).unwrap();
        db.set(b"a", b"2", None);
        db.delete(b"b");
        db.set(b"c", b"3", None);
        while !reader.is_scan_done() {
            std::thread::yield_now();
        }
        db.end_thread_snapshot();
        reader.stop();
        reader.join().unwrap();
        let mut got = records.lock().unwrap().clone();
        got.sort_by(|a, b| a.key.cmp(&b.key));
        assert_eq!(
            got.iter().map(|r| r.value.as_slice()).collect::<Vec<_>>(),
            [b"0", b"1"]
        );
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Memory {
    pub entry: usize,
    pub table: usize,
    pub expires_index: usize,
    pub version_metadata: usize,
    /// ADR-0010 (c) §2.2: key bytes held by the start-of-save large index.
    pub large_index: usize,
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn lookup_unless_due_matches_expire_then_get() {
        let mut db = Db::new();
        db.set(b"plain", b"v", None);
        db.set(b"later", b"w", Some(2_000));
        db.set(b"gone", b"x", Some(500));
        let due = |deadline: i64| deadline <= 1_000;
        assert_eq!(
            db.lookup_unless_due(b"plain", true, due),
            Lookup::Hit(b"v".to_vec())
        );
        assert_eq!(
            db.lookup_unless_due(b"later", false, due),
            Lookup::Hit(b"w".to_vec())
        );
        assert_eq!(db.lookup_unless_due(b"gone", true, due), Lookup::Due);
        assert_eq!(db.lookup_unless_due(b"nope", true, due), Lookup::Missing);
        // Due is a probe only: the key is still there for the caller's deletion path.
        assert_eq!(db.get(b"gone"), Some(b"x".to_vec()));
    }

    #[test]
    fn prefetch_is_a_pure_hint_on_empty_growing_and_chained_tables() {
        let mut db = Db::new();
        // Empty table: no bucket array yet.
        let hash = db.prefetch_bucket(b"missing");
        db.prefetch_entry(hash);
        // Enough keys to grow and to rehash incrementally, with chained buckets.
        let keys: Vec<Vec<u8>> = (0..3000).map(|i| format!("key:{i}").into_bytes()).collect();
        for (i, key) in keys.iter().enumerate() {
            db.set(key, b"v", None);
            if i % 7 == 0 {
                let hash = db.prefetch_bucket(key);
                db.prefetch_entry(hash);
            }
        }
        for key in &keys {
            let hash = db.prefetch_bucket(key);
            db.prefetch_entry(hash);
            assert_eq!(db.get(key), Some(b"v".to_vec()));
        }
        let hash = db.prefetch_bucket(b"absent");
        db.prefetch_entry(hash);
        assert_eq!(db.get(b"absent"), None);
        assert_eq!(db.len(), keys.len());
    }

    #[test]
    fn scan_expiring_skips_persistent_keys_and_returns_deadlines() {
        let mut db = Db::new();
        db.set(b"persistent", b"v", None);
        db.set(b"volatile", b"v", Some(10_000));
        let mut found = Vec::new();
        let mut cursor = 0;
        loop {
            cursor = db.scan_expiring(cursor, |_, key, deadline| {
                found.push((key.to_vec(), deadline));
            });
            if cursor == 0 {
                break;
            }
        }
        assert_eq!(found, vec![(b"volatile".to_vec(), 10_000)]);
    }

    // expire.c:394 converts the whole `avg_ttl + (old - avg_ttl) * factor`
    // double expression to `long long`, so the product is never truncated
    // before the addition. old=1000, sample=2001, factor=0.98:
    //   2001 + (1000 - 2001) * 0.98 = 1020.02 -> 1020.
    #[test]
    fn avg_ttl_blend_truncates_the_whole_sum_like_expire_c() {
        let mut db = Db::new();
        db.observe_avg_ttl(1_000, 1);
        assert_eq!(db.avg_ttl(), 1_000);
        db.observe_avg_ttl(2_001, 1);
        assert_eq!(db.avg_ttl(), 1_020);
    }

    // Drives the blend through rising, falling and reset steps and compares
    // every result with a direct transcription of expire.c:53 and 394.
    #[test]
    fn avg_ttl_blend_matches_expire_c_for_rising_falling_and_reset() {
        const AVG_TTL_FACTOR: [f64; 16] = [
            0.98, 0.9604, 0.941192, 0.922368, 0.903921, 0.885842, 0.868126, 0.850763, 0.833748,
            0.817073, 0.800731, 0.784717, 0.769022, 0.753642, 0.738569, 0.723798,
        ];
        fn c_blend(old: i64, sample: i64, times: usize) -> i64 {
            let factor = AVG_TTL_FACTOR[times - 1];
            (sample as f64 + (old - sample) as f64 * factor) as i64
        }

        enum Step {
            Observe(i64, usize),
            Reset,
        }
        let script = [
            Step::Observe(5_000, 1),
            // Rising: sample above the old estimate (C differs from the old
            // product-then-add form by one here).
            Step::Observe(9_001, 1),
            // Falling with a multi-batch factor.
            Step::Observe(1_999, 3),
            // Rising at the largest table index.
            Step::Observe(8_003, 16),
            // Falling again.
            Step::Observe(1_001, 2),
            // `avg_ttl = 0` restarts from the next sample.
            Step::Reset,
            Step::Observe(7_777, 1),
            Step::Observe(7_001, 4),
        ];

        let mut db = Db::new();
        let mut expected = 0i64;
        for step in script {
            match step {
                Step::Reset => {
                    db.reset_avg_ttl();
                    expected = 0;
                }
                Step::Observe(sample, times) => {
                    expected = if expected == 0 {
                        sample
                    } else {
                        c_blend(expected, sample, times)
                    };
                    db.observe_avg_ttl(sample, times);
                    assert_eq!(
                        db.avg_ttl(),
                        expected,
                        "avg_ttl after sample={sample}, times={times}"
                    );
                }
            }
        }
    }

    #[test]
    fn string_encodings_and_expire() {
        let mut db = Db::new();
        db.set(b"small", b"12", None);
        assert_eq!(db.encoding(b"small"), Some(Encoding::Int));
        db.set(b"other", b"hello", None);
        assert_eq!(db.encoding(b"other"), Some(Encoding::Embstr));
        let before_replace = db.keys.get(b"other").expect("entry").as_ptr();
        db.set(b"long", &[b'x'; 200], None);
        assert_eq!(db.encoding(b"long"), Some(Encoding::Raw));
        assert!(db.set_expire(b"other", Some(123)));
        assert_ne!(
            db.keys.get(b"other").expect("entry").as_ptr(),
            before_replace
        );
        assert_eq!(db.expire(b"other"), Some(123));
        assert!(db.set_expire(b"other", None));
        assert_eq!(db.expire(b"other"), None);
        assert_eq!(db.get(b"other"), Some(b"hello".to_vec()));
        db.set(b"leading", b"0012", None);
        assert_eq!(db.encoding(b"leading"), Some(Encoding::Embstr));
        let long_key = [b'k'; 128];
        db.set(&long_key, b"v", None);
        assert!(db.keys.get(&long_key).expect("entry").has_expire_slot());
        let before_expire = db.keys.get(&long_key).expect("entry").as_ptr();
        assert!(db.set_expire(&long_key, Some(500)));
        assert_eq!(
            db.keys.get(&long_key).expect("entry").as_ptr(),
            before_expire
        );
        db.set(b"0123456789abcdef", &[b'x'; 100], None);
        assert_eq!(db.encoding(b"0123456789abcdef"), Some(Encoding::Raw));
    }
    #[test]
    fn incremental_rehash_and_scan() {
        let mut db = Db::new();
        for i in 0..200 {
            db.set(format!("key{i}").as_bytes(), b"payload", None);
        }
        while db.rehashing() {
            db.rehash_microseconds(1000);
        }
        let mut cursor = 0;
        let mut seen = std::collections::HashSet::new();
        loop {
            cursor = db.scan(cursor, |e| {
                seen.insert(e.key().to_vec());
            });
            if cursor == 0 {
                break;
            }
        }
        assert_eq!(seen.len(), 200);
        for i in 0..200 {
            assert!(db.delete(format!("key{i}").as_bytes()), "missing key{i}");
        }
        assert!(db.is_empty());
    }
    #[test]
    #[cfg_attr(miri, ignore)]
    fn ttl_insert_time_scales_near_linearly() {
        use std::time::{Duration, Instant};

        // One run: cumulative insert time at 50k, 100k and 200k keys.
        fn run() -> [Duration; 3] {
            let mut db = Db::new();
            let started = Instant::now();
            let mut elapsed = [Duration::ZERO; 3];
            for i in 0..200_000 {
                let key = format!("ttl:{i}");
                db.set(key.as_bytes(), b"v", Some(4_000_000_000_000));
                if let Some(slot) = [50_000, 100_000, 200_000].iter().position(|n| *n == i + 1) {
                    elapsed[slot] = started.elapsed();
                }
            }
            assert_eq!(db.expires.len(), 200_000);
            elapsed
        }
        // The whole test takes well under a second, so a loaded CI runner can slow one
        // checkpoint of one run by several times. Noise only ever adds time, so the minimum
        // over 3 runs at each checkpoint is the stable estimate.
        let mut best = [Duration::MAX; 3];
        for _ in 0..3 {
            for (b, t) in best.iter_mut().zip(run()) {
                *b = (*b).min(t);
            }
        }
        eprintln!("ttl_insert best totals at 50k/100k/200k: {best:?}");
        // Compare the per-key time of the 100k..200k segment with that of the 0..50k segment.
        // Linear behaviour gives a ratio near 1 (rehash steps add some); quadratic behaviour
        // gives about 6 (average position 150k against 25k). The 3x bound sits between them.
        let first = best[0].as_secs_f64() / 50_000.0;
        let last = (best[2] - best[1]).as_secs_f64() / 100_000.0;
        assert!(
            last <= first * 3.0,
            "TTL insert per-key time grew {:.2}x (totals at 50k/100k/200k: {best:?})",
            last / first
        );
    }
    fn force_rehashing(db: &mut Db, n: usize) {
        // Policy Forbid keeps the single initial bucket so entries chain; Allow then starts
        // an expansion, leaving both indexes mid-rehash.
        db.set(b"seed", b"v", Some(1));
        db.set_policy(ResizePolicy::Forbid);
        for i in 0..n {
            db.set(format!("c{i}").as_bytes(), b"payload", None);
        }
        assert!(
            db.keys.table.children[0] > 0,
            "chained child buckets expected"
        );
        db.set_policy(ResizePolicy::Allow);
        db.set(b"trigger", b"v", Some(2));
        assert!(db.keys.rehashing());
    }
    #[test]
    fn negative_expire_regression() {
        for neg in [-1i64, -2, -1000, i64::MIN] {
            let mut db = Db::new();
            db.set(b"a", b"v", Some(neg));
            assert_eq!(db.expire(b"a"), None);
            assert!(db.expires.is_empty());
            assert!(db.delete(b"a"));
            db.set(b"a", b"w", Some(5));
            assert_eq!(db.expire(b"a"), Some(5));
            assert!(db.delete(b"a"));
            assert!(db.expires.is_empty());
            db.set(b"a", b"w", Some(5));
            assert!(db.set_expire(b"a", Some(neg)));
            assert_eq!(db.expire(b"a"), None);
            assert!(db.expires.is_empty());
            db.set(b"b", b"x", None);
            assert!(db.set_expire(b"b", Some(neg)));
            assert!(db.expires.is_empty());
            assert!(db.delete(b"b"));
            assert!(db.delete(b"a"));
        }
    }
    #[test]
    fn drop_while_rehashing_with_chains() {
        let mut db = Db::new();
        force_rehashing(&mut db, 60);
        drop(db);
    }
    #[test]
    fn set_expire_realloc_while_rehashing() {
        let mut db = Db::new();
        force_rehashing(&mut db, 60);
        for i in 0..60 {
            assert!(db.set_expire(format!("c{i}").as_bytes(), Some(100 + i)));
        }
        for i in 0..60 {
            assert_eq!(db.expire(format!("c{i}").as_bytes()), Some(100 + i));
        }
        assert_eq!(db.expires.len(), 60 + 2);
        for i in 0..60 {
            assert!(db.set_expire(format!("c{i}").as_bytes(), None));
        }
        assert_eq!(db.expires.len(), 2);
        while db.rehashing() {
            db.rehash_microseconds(1000);
        }
        assert_eq!(db.get(b"c7"), Some(b"payload".to_vec()));
    }
    #[test]
    fn set_expire_realloc_during_snapshot() {
        let mut db = Db::new();
        for i in 0..80 {
            db.set(format!("s{i}").as_bytes(), b"payload", None);
        }
        let sink = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
        struct Shared(std::rc::Rc<std::cell::RefCell<Vec<Record>>>);
        impl SnapshotSink for Shared {
            fn record(&mut self, r: Record) {
                self.0.borrow_mut().push(r);
            }
        }
        db.start_snapshot(Box::new(Shared(sink.clone())));
        db.snapshot_step();
        for i in 0..80 {
            assert!(db.set_expire(format!("s{i}").as_bytes(), Some(7)));
            if i % 9 == 0 {
                db.snapshot_step();
            }
            if i % 4 == 0 {
                db.rehash_microseconds(1);
            }
        }
        db.finish_snapshot().expect("snapshot finished");
        let recs = sink.borrow();
        assert_eq!(recs.len(), 80);
        assert!(
            recs.iter()
                .all(|r| r.expire.is_none() && r.value == b"payload")
        );
        let keys: std::collections::HashSet<_> = recs.iter().map(|r| r.key.clone()).collect();
        assert_eq!(keys.len(), 80);
        assert_eq!(db.expires.len(), 80);
    }
    #[test]
    fn snapshot_epoch_wraparound() {
        let mut db = Db::new();
        for i in 0..50 {
            db.set(format!("w{i}").as_bytes(), b"v", None);
        }
        db.epoch = (1 << 29) - 1;
        db.keys.for_each(|e| e.set_version((1 << 29) - 1));
        let rec = std::rc::Rc::new(std::cell::Cell::new(0usize));
        struct Count(std::rc::Rc<std::cell::Cell<usize>>);
        impl SnapshotSink for Count {
            fn record(&mut self, _: Record) {
                self.0.set(self.0.get() + 1);
            }
        }
        db.start_snapshot(Box::new(Count(rec.clone())));
        assert_eq!(db.epoch, 1);
        db.keys.for_each(|e| assert_eq!(e.version(), 0));
        db.finish_snapshot().expect("snapshot finished");
        assert_eq!(rec.get(), 50);
        db.keys.for_each(|e| assert_eq!(e.version(), 1));
    }
    #[test]
    fn key_and_value_length_boundaries() {
        let lens = [
            0usize, 1, 31, 32, 127, 128, 252, 253, 255, 256, 65535, 65536,
        ];
        let mut db = Db::new();
        // Every key length with a small and a Raw value, then every value length with a short
        // key (the full cross product is needlessly slow under Miri).
        let pairs = lens
            .iter()
            .flat_map(|&kl| [(kl, 5), (kl, 300)])
            .chain(lens.iter().map(|&vl| (1, vl)));
        for (kl, vl) in pairs {
            let key = vec![b'k'; kl.max(1)];
            let value = vec![b'x'; vl];
            db.set(&key, &value, None);
            assert_eq!(db.get(&key), Some(value.clone()), "key {kl} value {vl}");
            assert!(db.set_expire(&key, Some(9)));
            assert_eq!(db.get(&key), Some(value), "key {kl} value {vl} expire");
            assert_eq!(db.expire(&key), Some(9));
            assert!(db.delete(&key));
        }
        assert!(db.is_empty() && db.expires.is_empty());
        let big = vec![b'x'; 300];
        assert_eq!(
            {
                db.set(b"raw", &big, None);
                db.encoding(b"raw")
            },
            Some(Encoding::Raw)
        );
    }
    #[test]
    fn raw_value_roundtrip() {
        let mut db = Db::new();
        let v = vec![b'r'; 1000];
        for i in 0..100 {
            db.set(format!("raw{i}").as_bytes(), &v, None);
            assert_eq!(
                db.encoding(format!("raw{i}").as_bytes()),
                Some(Encoding::Raw)
            );
        }
        assert!(db.memory().entry > 100 * 1000);
        for i in 0..100 {
            assert!(db.delete(format!("raw{i}").as_bytes()));
        }
        assert_eq!(db.memory().entry, 0);
    }
    #[test]
    fn size_classes_follow_the_reference_jemalloc() {
        for (request, class) in [
            (1, 8),
            (20, 24),
            (64, 64),
            (65, 80),
            (113, 128),
            (129, 160),
            (4097, 5120),
            (65_536, 65_536),
            (65_537, 81_920),
        ] {
            assert_eq!(size_class(request), class, "request {request}");
            let state = SdsState {
                sds_type: 2,
                bufsize: class,
            };
            let round = SdsState::decode(state.encode()).unwrap();
            assert_eq!(round.bufsize, class, "class index round trip for {class}");
        }
    }

    #[test]
    fn overwrite_follows_dbsetvalue_object_reuse_rules() {
        let mut db = Db::new();
        let layout = |db: &mut Db| db.object_layout(b"k").unwrap();
        db.set(b"k", b"v", Some(1_000));
        let with_slot = layout(&mut db).object_size;
        // Embstr overwritten by an embstr: the new object is created with the old expire.
        db.set(b"k", b"w", None);
        assert_eq!(layout(&mut db).object_size, with_slot);
        // A second overwrite no longer sees an expire.
        db.set(b"k", b"x", None);
        assert_eq!(layout(&mut db).object_size, with_slot - 8);
        // Two non-embstr objects keep the old object and its expire slot.
        db.set(b"r", &[b'a'; 200], Some(1_000));
        db.set(b"r", &[b'b'; 300], None);
        assert!(db.expire(b"r").is_none());
        let kept = db.object_layout(b"r").unwrap().object_size;
        let mut fresh = Db::new();
        fresh.set(b"r", &[b'b'; 300], None);
        assert_eq!(kept, fresh.object_layout(b"r").unwrap().object_size + 8);
    }

    #[test]
    fn lru_word_is_set_on_creation_and_refreshed_by_touch() {
        let mut db = Db::new();
        set_lru_clock(500);
        db.set(b"k", b"v", None);
        set_lru_clock(507);
        assert_eq!(db.lru(b"k"), Some(500));
        db.get_touch(b"k");
        assert_eq!(db.lru(b"k"), Some(507));
        // Changing the expire keeps the LRU word.
        set_lru_clock(520);
        db.set_expire(b"k", Some(9_000));
        assert_eq!(db.lru(b"k"), Some(507));
    }
    /// With the jemalloc feature the accounted allocator is the global one, so the per-thread
    /// slot must return to its starting value after a create/destroy round trip.
    #[cfg(all(feature = "jemalloc", not(miri)))]
    #[test]
    fn raw_value_roundtrip_jemalloc_accounting() {
        alloc_acct::set_thread_slot(9);
        let before = alloc_acct::slot_bytes(9);
        let e = EntryPtr::new(b"key", &[b'z'; 500], None, 0);
        assert!(alloc_acct::slot_bytes(9) >= before + 500);
        assert_eq!(e.encoding(), Encoding::Raw);
        // SAFETY: e is not referenced by any table.
        unsafe { e.destroy() };
        assert_eq!(alloc_acct::slot_bytes(9), before);
    }
    #[cfg(all(any(feature = "jemalloc", feature = "mimalloc"), not(miri)))]
    alloc_acct::install_global_allocator!();
}

/// The source-level guard for the one-place key-table instrumentation.
#[cfg(test)]
mod key_table_guard_tests {
    const SRC: &str = include_str!("lib.rs");

    /// The byte index of the `}` matching the `{` at `open`.
    fn matching_brace(src: &str, open: usize) -> usize {
        let bytes = src.as_bytes();
        assert_eq!(bytes[open], b'{', "expected a block open");
        let mut depth = 0usize;
        for (i, &byte) in bytes.iter().enumerate().skip(open) {
            match byte {
                b'{' => depth += 1,
                b'}' => {
                    depth -= 1;
                    if depth == 0 {
                        return i;
                    }
                }
                _ => {}
            }
        }
        panic!("unbalanced braces in the scanned source");
    }

    /// The body of `fn name` as found in `impl_body` (from the first `{` to its
    /// match).
    fn method_body<'a>(impl_body: &'a str, name: &str) -> &'a str {
        let needle = format!("fn {name}");
        let start = impl_body
            .find(&needle)
            .unwrap_or_else(|| panic!("wrapper has no `{needle}`"));
        let rest = &impl_body[start..];
        let open = start + rest.find('{').expect("method has no body");
        let end = matching_brace(impl_body, open);
        &impl_body[open..=end]
    }

    /// Every `Db` access to the key table or the expiry index must go through
    /// the single private `KeyTable` wrapper (`Db::keys` / `Db::expires`),
    /// whose methods count each key touched in `key_visits`. This test reads
    /// the crate source and fails if a `Db` method reaches around the wrapper
    /// to the inner `HashTable` (or calls a method the wrapper does not
    /// define).
    ///
    /// The allowlist is exactly the wrapper itself: `impl KeyTable`. Its
    /// methods are the only names a `Db` field access may call, and only that
    /// block may name the inner `table` field.
    #[test]
    fn no_db_method_bypasses_the_key_table_wrapper() {
        let needles = [concat!("self.", "keys"), concat!("self.", "expires")];
        let impl_start = SRC
            .find("\nimpl KeyTable {")
            .expect("KeyTable wrapper impl not found")
            + 1;
        let open = impl_start + SRC[impl_start..].find('{').expect("impl has no body");
        let close = matching_brace(SRC, open);
        let impl_body = &SRC[open..=close];

        // The wrapper surface: every `fn` in the impl. A `Db` field access may
        // only call one of these.
        let mut methods = std::collections::HashSet::new();
        for part in impl_body.split("fn ").skip(1) {
            let name: String = part
                .chars()
                .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
                .collect();
            assert!(!name.is_empty(), "malformed `fn` in the wrapper impl");
            methods.insert(name);
        }
        assert!(
            methods.contains("get") && methods.contains("for_each"),
            "wrapper surface missing key accessors: {methods:?}"
        );

        // Each method that reads, writes, or scans a key must bump the counter.
        for name in [
            "get",
            "find_ref",
            "insert",
            "remove",
            "remove_with",
            "scan_collect",
            "for_each",
        ] {
            assert!(
                method_body(impl_body, name).contains("note_visit"),
                "KeyTable::{name} does not count the key it touches"
            );
        }

        for needle in needles {
            let mut search = 0usize;
            while let Some(rel) = SRC[search..].find(needle) {
                let at = search + rel;
                search = at + needle.len();
                if (open..=close).contains(&at) {
                    continue;
                }
                let line_start = SRC[..at].rfind('\n').map_or(0, |i| i + 1);
                if SRC[line_start..].trim_start().starts_with("//") {
                    continue;
                }
                let line = SRC[..at].matches('\n').count() + 1;
                let after = &SRC[at + needle.len()..];
                let after = after.trim_start();
                let Some(after) = after.strip_prefix('.') else {
                    panic!(
                        "line {line}: bare `{needle}` outside the KeyTable wrapper; \
                         every key access must go through a wrapper method"
                    );
                };
                let method: String = after
                    .trim_start()
                    .chars()
                    .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
                    .collect();
                assert!(
                    methods.contains(&method),
                    "line {line}: `{needle}.{method}` is not a KeyTable wrapper \
                     method; route the access through the wrapper so it is counted"
                );
            }
        }
    }
}
