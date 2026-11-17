//! ADR-0010 (c) step 3-ii: thread-build attach and detach (keyspace level).
//!
//! The thread-build reader never attaches; `Db::start_thread_snapshot_run`
//! attaches the large tables before `spawn`, and `remove_entry` detaches a
//! marked table on the executor (adopt and pin) and retires only the shell.
//! Every test uses the default 512 MiB writer cap (no over-cap record, so no
//! C5 park), drives `KvStore::snapshot_pump` from the test body, and sets
//! `set_test_wait_deadline` so a forgotten pump fails instead of hanging.
#![allow(clippy::disallowed_methods)] // FUNNEL TEST: the clippy-banned thread-build attach entry.

use super::*;
use crate::rdb_probe::{DumpValue, records_by_key};
use crate::snapshot_stream::{
    self, Acquire, OverCapSlot, SinkRecord, StreamHandle, StreamedStatus, writer_kss_thread_capped,
    writer_rdb_thread, writer_rdb_thread_capped,
};
use alloc_acct::{Category, category_bytes};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

/// Serialises every read of a process-global counter in this file.
/// `category_bytes` is process-wide; libtest runs tests in one process, so a
/// baseline/compare pair must hold this lock across both reads (nextest's
/// one-process-per-test isolation is the only other safe option).
static PROCESS_COUNTER_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn process_counter_lock() -> std::sync::MutexGuard<'static, ()> {
    PROCESS_COUNTER_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner())
}

fn bound_secs() -> u64 {
    if cfg!(miri) {
        crate::MIRI_WAIT_SECS
    } else {
        30
    }
}

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(bound_secs())
}

/// Sets this thread's over-cap test wait deadline for the test's lifetime
/// (3-ii builds no over-cap record, but a forgotten pump must still fail).
/// Also joins the bio worker at test end (Miri's remaining-threads check).
struct WaitBound {
    _bio: crate::lazyfree::BioGuard,
}

impl WaitBound {
    fn new() -> Self {
        let secs = if cfg!(miri) { crate::MIRI_WAIT_SECS } else { 5 };
        snapshot_stream::set_test_wait_deadline(Some(Instant::now() + Duration::from_secs(secs)));
        Self {
            _bio: crate::lazyfree::BioGuard::new(),
        }
    }
}

impl Drop for WaitBound {
    fn drop(&mut self) {
        snapshot_stream::set_test_wait_deadline(None);
    }
}

fn scratch_path(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join("ferro-thread-clone-tests");
    std::fs::create_dir_all(&dir).expect("create test scratch directory");
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let n = NEXT.fetch_add(1, Ordering::Relaxed);
    dir.join(format!(
        "{tag}-{}-{n}-{:016x}.rdb",
        std::process::id(),
        crate::test_seed_unique()
    ))
}

fn empty_counts() -> [(usize, usize); 16] {
    [(0, 0); 16]
}

fn rdb_writer(path: &Path) -> (Box<dyn SnapshotSink + Send>, StreamHandle) {
    writer_rdb_thread(path, 8 << 20, empty_counts(), None).expect("rdb thread writer")
}

fn control_and_writer(tag: &str) -> (Arc<snapshot_thread::ThreadControl>, StreamHandle, PathBuf) {
    let path = scratch_path(tag);
    let (sink, handle) = rdb_writer(&path);
    (snapshot_thread::ThreadControl::new(sink), handle, path)
}

fn cleanup(path: &Path) {
    let _ = std::fs::remove_file(path);
}

/// A hashtable-encoded hash of `fields` fields with `value_len` bytes each.
fn make_hash(db: &mut Db, key: &[u8], fields: usize, value_len: usize) {
    let value = vec![b'v'; value_len];
    let mut h = db.hash_create(key);
    for i in 0..fields {
        h.set(format!("f{i}").as_bytes(), &value, -1, false);
    }
}

/// As [`make_hash`], with one field carrying a far-future TTL (HASH_2).
fn make_volatile_hash(db: &mut Db, key: &[u8], fields: usize, value_len: usize) {
    let value = vec![b'v'; value_len];
    let mut h = db.hash_create(key);
    for i in 0..fields {
        let expiry = if i == 0 { 4_000_000_000_000 } else { -1 };
        h.set(format!("f{i}").as_bytes(), &value, expiry, false);
    }
    drop(h);
    // The server's write tail syncs the volatile index after every hash
    // command; a raw keyspace user does the same explicitly.
    db.update_volatile_tracking(key, true);
}

/// A hashtable-encoded set of `members` distinct members of `member_len` bytes.
fn make_set(db: &mut Db, key: &[u8], members: usize, member_len: usize) {
    let first = {
        let mut v = b"m00000000".to_vec();
        v.resize(member_len.max(8), b'x');
        v
    };
    let mut w = db.set_create_for_add(key, &first, members);
    for i in 1..members {
        let mut m = format!("m{i:08}").into_bytes();
        m.resize(member_len.max(8), b'x');
        assert!(w.add(&m));
    }
}

fn hash_preimage(db: &mut Db, key: &[u8]) -> DumpValue {
    let mut pairs = Vec::new();
    let r = db.hash_ref(key).expect("hash").expect("present");
    r.for_each(|field, value| {
        let value = match value {
            crate::hash::HashValue::Str(v) => v.to_vec(),
            crate::hash::HashValue::Int(n) => n.to_string().into_bytes(),
        };
        pairs.push((field.to_vec(), value));
    });
    let mut map = BTreeMap::new();
    for (field, value) in pairs {
        // Query expiry after the iteration ends: the find may rehash, which an
        // unsafe iterator would turn into a fingerprint mismatch on cleanup.
        let expiry = r
            .field_expiry(&field)
            .filter(|&e| e != crate::hash::EXPIRY_NONE);
        map.insert(field, (value, expiry));
    }
    DumpValue::Hash(map)
}

fn set_preimage(db: &mut Db, key: &[u8]) -> DumpValue {
    let members = db
        .set_ref(key)
        .expect("set")
        .expect("present")
        .members()
        .into_iter()
        .collect();
    DumpValue::Set(members)
}

/// Assert `key` has exactly one decoded record in `db`, equal to `want`.
fn assert_one_record(dump: &[u8], db: u32, key: &[u8], want: &DumpValue) {
    let (by_key, _) = records_by_key(dump).expect("parse dump");
    let recs = by_key
        .get(&(db, key.to_vec()))
        .unwrap_or_else(|| panic!("no record for {db}:{:?}", String::from_utf8_lossy(key)));
    assert_eq!(
        recs.len(),
        1,
        "{db}:{:?} appears exactly once",
        String::from_utf8_lossy(key)
    );
    assert_eq!(
        &recs[0].value,
        want,
        "{db}:{:?} decoded pre-image",
        String::from_utf8_lossy(key)
    );
}

/// Wait until the reader has finished its scan and every attached clone is
/// sealed, pumping from the test body. `store.snapshot_pump` is the only
/// executor entry at keyspace level (there is no tick).
fn drive_to_completion(
    store: &mut KvStore,
    run: &view::Run,
    reader: &snapshot_thread::ThreadHandle,
) {
    let end = deadline();
    while !reader.is_scan_done() || view::run_open(run.id()) != 0 {
        assert!(Instant::now() < end, "snapshot never completed");
        let now = Instant::now();
        store.snapshot_pump(now + Duration::from_millis(20));
        std::thread::yield_now();
    }
}

fn end_all(store: &mut KvStore, dbs: &[u32]) {
    for &db in dbs {
        store.db(db).expect("db").end_thread_snapshot();
    }
}

fn wait_freed_done(control: &snapshot_thread::ThreadControl, at_least: usize) {
    let end = deadline();
    while control.freed_done() < at_least {
        assert!(
            Instant::now() < end,
            "the reader never freed {at_least} retired shell(s)"
        );
        std::thread::yield_now();
    }
}

fn wait_charges_zero(run: &view::Run) {
    let end = deadline();
    while run.bytes() != 0 || run.pin() != 0 {
        assert!(Instant::now() < end, "run charges never drained");
        std::thread::yield_now();
    }
}

/// A deterministic output gate: the reader parks in `wait_output` (the gate
/// makes `reader_backpressured` true) before serialising anything, so the
/// executor can retire tables genuinely mid-scan. Every other method forwards
/// to the real writer, so the dump is unchanged.
struct GatedSink {
    inner: Box<dyn SnapshotSink + Send>,
    gate: Arc<AtomicBool>,
    probes: Arc<AtomicUsize>,
}

impl GatedSink {
    fn new(inner: Box<dyn SnapshotSink + Send>) -> (Self, Arc<AtomicBool>, Arc<AtomicUsize>) {
        let gate = Arc::new(AtomicBool::new(true));
        let probes = Arc::new(AtomicUsize::new(0));
        (
            Self {
                inner,
                gate: Arc::clone(&gate),
                probes: Arc::clone(&probes),
            },
            gate,
            probes,
        )
    }
}

impl SnapshotSink for GatedSink {
    fn record(&mut self, record: Record) {
        self.inner.record(record);
    }
    fn supports_clones(&self) -> bool {
        self.inner.supports_clones()
    }
    #[cfg(any(test, feature = "test-hooks"))]
    fn set_clone_head(&self, head: usize) {
        self.inner.set_clone_head(head);
    }
    fn record_clones(&mut self, batch: Vec<CloneRecord>) -> Result<(), Vec<CloneRecord>> {
        self.inner.record_clones(batch)
    }
    fn record_streamed(&mut self, record: Box<dyn StreamedRecord>) -> StreamedStatus {
        self.inner.record_streamed(record)
    }
    fn blob_format(&self) -> BlobFormat {
        self.inner.blob_format()
    }
    fn record_encoded(
        &mut self,
        db: u32,
        key: &[u8],
        expire: Option<i64>,
        encoded: Vec<u8>,
        slot: Option<OverCapSlot>,
    ) {
        self.inner.record_encoded(db, key, expire, encoded, slot);
    }
    fn hard_cap(&self) -> usize {
        self.inner.hard_cap()
    }
    fn try_acquire_slot(&self) -> Acquire {
        self.inner.try_acquire_slot()
    }
    fn record_raw(
        &mut self,
        db: u32,
        key: &[u8],
        value: ValueRef<'_>,
        expire: Option<i64>,
    ) -> SinkRecord {
        self.inner.record_raw(db, key, value, expire)
    }
    fn backpressured(&self) -> bool {
        self.gate.load(Ordering::Acquire) || self.inner.backpressured()
    }
    fn reader_backpressured(&self) -> bool {
        if self.gate.load(Ordering::Acquire) {
            self.probes.fetch_add(1, Ordering::Relaxed);
            true
        } else {
            self.inner.reader_backpressured()
        }
    }
    fn hard_blocked(&self) -> bool {
        self.inner.hard_blocked()
    }
    fn park_not_hard_blocked(&self) -> bool {
        self.inner.park_not_hard_blocked()
    }
    fn wait_not_hard_blocked(&self) -> bool {
        self.inner.wait_not_hard_blocked()
    }
    fn hard_wait_handle(&self) -> Option<snapshot_stream::HardWaitHandle> {
        self.inner.hard_wait_handle()
    }
    fn abort_sink(&self) {
        self.inner.abort_sink();
    }
    fn aborted(&self) -> bool {
        self.inner.aborted()
    }
    fn failed(&self) -> bool {
        self.inner.failed()
    }
    fn finish(&mut self, success: bool) {
        self.inner.finish(success);
    }
}

fn wait_reader_parked(probes: &AtomicUsize) {
    let end = deadline();
    while probes.load(Ordering::Acquire) == 0 {
        assert!(Instant::now() < end, "the reader never parked on the gate");
        std::thread::yield_now();
    }
}

/// A clone-capable sink that refuses every batch, to drive the attach guard.
struct RefuseSink;

impl SnapshotSink for RefuseSink {
    fn record(&mut self, _record: Record) {}
    fn supports_clones(&self) -> bool {
        true
    }
    fn record_clones(&mut self, batch: Vec<CloneRecord>) -> Result<(), Vec<CloneRecord>> {
        Err(batch)
    }
}

// ---------------------------------------------------------------------------------------
// T2: no marked table is freed off the executor.
// ---------------------------------------------------------------------------------------

#[derive(Clone, Copy, Debug)]
enum AdoptShape {
    Del,
    SetOver,
    RenameOver,
    LazyExpire,
}

fn reader_adopt_shape(shape: AdoptShape) {
    let _bound = WaitBound::new();
    let (control, handle, path) = control_and_writer(&format!("reader-adopt-{shape:?}"));
    let run = control.attach_run(view::new_run());
    let mut store = KvStore::new();
    {
        let db = store.db(0).expect("db0");
        make_hash(db, b"h", 900, 96);
        if matches!(shape, AdoptShape::RenameOver) {
            make_set(db, b"src", 8, 32);
        }
    }
    let want_hash = hash_preimage(store.db(0).unwrap(), b"h");
    let want_src =
        matches!(shape, AdoptShape::RenameOver).then(|| set_preimage(store.db(0).unwrap(), b"src"));

    let view = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot_run(Arc::clone(&control));
    {
        let db = store.db(0).expect("db0");
        let entry = db.keys.get(b"h").expect("h");
        assert!(
            Db::entry_is_marked(entry),
            "precondition: h is marked (attached) before the op"
        );
        assert_eq!(
            entry.version(),
            db.active_epoch(),
            "attach marked h visited"
        );
    }
    assert_eq!(
        view::run_open(run.id()),
        1,
        "precondition: H's clone is open"
    );
    assert!(!control.debug_spawned(), "precondition: not spawned yet");

    let reader = snapshot_thread::spawn(vec![view], Arc::clone(&control), None).expect("spawn");
    assert!(control.debug_spawned(), "the reader was spawned");

    {
        let db = store.db(0).expect("db0");
        match shape {
            AdoptShape::Del => assert!(db.delete(b"h")),
            AdoptShape::SetOver => db.set(b"h", b"new-value", None),
            AdoptShape::RenameOver => {
                let object = db.take_object(b"src").expect("src object");
                assert!(
                    db.delete(b"h"),
                    "RENAME-over deletes the attached destination"
                );
                db.set_owned_object(b"h", object, None);
            }
            AdoptShape::LazyExpire => {
                assert!(db.set_expire(b"h", Some(1)));
                assert!(matches!(
                    db.lookup_unless_due(b"h", false, |_| true),
                    Lookup::Due
                ));
                assert!(db.delete(b"h"));
            }
        }
        match shape {
            AdoptShape::Del | AdoptShape::LazyExpire => {
                assert!(!db.contains(b"h"), "the attached table left the keyspace");
            }
            AdoptShape::SetOver => {
                assert_eq!(db.key_type(b"h"), Some(ObjType::String));
            }
            AdoptShape::RenameOver => {
                assert_eq!(db.key_type(b"h"), Some(ObjType::Set));
            }
        }
    }

    // Rule 5: the reader itself frees the retired shell (before stop), so the
    // RED cannot pass by freeing it on the executor in ThreadControl::drop.
    wait_freed_done(&control, 1);

    drive_to_completion(&mut store, run, &reader);
    end_all(&mut store, &[0]);
    reader.stop();
    reader.join().expect("reader join");
    assert!(
        control.freed_done_ok() >= 1,
        "the reader must have destroyed the retired shell before joining Ok"
    );
    handle.wait().expect("writer commits");

    let dump = std::fs::read(&path).expect("dump");
    assert_one_record(&dump, 0, b"h", &want_hash);
    if let Some(src) = &want_src {
        assert_one_record(&dump, 0, b"src", src);
    }
    drop(store);
    wait_charges_zero(run);
    cleanup(&path);
}

#[cfg_attr(
    miri,
    ignore = "native 3-ii shape; the Miri targets are the scaled miri_two_thread_rclone_* tests"
)]
#[test]
fn reader_adopt() {
    for shape in [
        AdoptShape::Del,
        AdoptShape::SetOver,
        AdoptShape::RenameOver,
        AdoptShape::LazyExpire,
    ] {
        reader_adopt_shape(shape);
    }
}

// ---------------------------------------------------------------------------------------
// T11: no unvisited large collection is ever retired pending.
// ---------------------------------------------------------------------------------------

/// Temporarily raise the listpack limits so a 70 KiB hash stays listpack.
struct ListpackLimits {
    entries: i64,
    value: i64,
}

impl ListpackLimits {
    fn raise() -> Self {
        let entries = hash::max_listpack_entries() as i64;
        let value = hash::max_listpack_value() as i64;
        hash::set_max_listpack_entries(40_000);
        hash::set_max_listpack_value(4096);
        Self { entries, value }
    }
}

impl Drop for ListpackLimits {
    fn drop(&mut self) {
        hash::set_max_listpack_entries(self.entries);
        hash::set_max_listpack_value(self.value);
    }
}

fn make_listpack_hash_70k(db: &mut Db, key: &[u8]) {
    let mut h = db.hash_create(key);
    let pad = vec![b'p'; 12];
    for i in 0..4000 {
        let field = format!("lf{i:05}").into_bytes();
        h.set(&field, &pad, -1, false);
    }
    assert!(h.as_ref().alloc_bytes() > 64 * 1024);
    drop(h);
    assert_eq!(
        db.encoding(key),
        Some(Encoding::Listpack),
        "the 70 KiB hash must stay listpack"
    );
}

#[cfg_attr(
    miri,
    ignore = "native 3-ii shape; the Miri targets are the scaled miri_two_thread_rclone_* tests"
)]
#[test]
fn retire_unvisited_large() {
    let _bound = WaitBound::new();
    let path = scratch_path("retire-unvisited-large");
    let (sink, handle) = rdb_writer(&path);
    let (gated, gate, probes) = GatedSink::new(sink);
    let control = snapshot_thread::ThreadControl::new(Box::new(gated));
    let run = control.attach_run(view::new_run());
    let mut store = KvStore::new();
    {
        let db = store.db(0).expect("db0");
        // 65 KiB (< 96 KiB): attached but not counted if it ever retired pending.
        make_hash(db, b"h65", 700, 96);
        make_set(db, b"s65", 700, 96);
        // Over 96 KiB: attach is what keeps these out of the pending queue.
        make_hash(db, b"h96", 1000, 120);
        make_set(db, b"s96", 1000, 120);
        make_hash(db, b"h200", 1500, 140);
        make_set(db, b"s200", 1500, 140);
        make_hash(db, b"h1m", 1600, 700);
        make_set(db, b"s1m", 1600, 700);
    }
    {
        // Raise the listpack limits only for the 70 KiB listpack hash; the
        // large collection tables above must be created while the defaults
        // still force the hashtable encoding.
        let _limits = ListpackLimits::raise();
        make_listpack_hash_70k(store.db(0).expect("db0"), b"lp70");
    }
    let keys: [&[u8]; 9] = [
        b"h65", b"s65", b"h96", b"s96", b"h200", b"s200", b"h1m", b"s1m", b"lp70",
    ];
    let view = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot_run(Arc::clone(&control));
    let reader = snapshot_thread::spawn(vec![view], Arc::clone(&control), None).expect("spawn");
    wait_reader_parked(&probes);
    assert!(!reader.is_scan_done(), "the reader is parked mid-scan");
    for key in [b"h65".as_slice(), b"h96", b"h200", b"h1m"] {
        let db = store.db(0).expect("db0");
        let entry = db.keys.get(key).expect("large collection");
        assert!(
            Db::entry_is_marked(entry),
            "precondition: {key:?} is attached"
        );
    }
    // L6: the 65 KiB set is above the 64 KiB attach threshold but below the
    // 96 KiB counter threshold, so asserting it is marked is the only way to
    // see a 64-96 KiB set attachment regression (the counter stays 0). The
    // > 96 KiB sets remain covered by the pending counter instead: skipping
    // their attach must fail on `pending_large_retires`.
    {
        let db = store.db(0).expect("db0");
        assert!(
            Db::entry_is_marked(db.keys.get(b"s65").expect("s65")),
            "precondition: the 65 KiB set is attached"
        );
    }
    let lp = store.db(0).expect("db0");
    let lp_entry = lp.keys.get(b"lp70").expect("lp70");
    assert!(
        !Db::entry_is_marked(lp_entry),
        "a listpack hash is not attached"
    );

    let db = store.db(0).expect("db0");
    for key in keys {
        assert!(db.delete(key), "delete {key:?}");
    }
    assert_eq!(
        control.pending_large_retires(),
        0,
        "no unvisited large collection may be retired pending (I13/T11)"
    );

    gate.store(false, Ordering::Release);
    drive_to_completion(&mut store, run, &reader);
    end_all(&mut store, &[0]);
    reader.stop();
    reader.join().expect("reader join");
    handle.wait().expect("writer commits");
    drop(store);
    wait_charges_zero(run);
    cleanup(&path);
}

// ---------------------------------------------------------------------------------------
// T3: DEL of an attached HASH_2 leaves no dead key in volatile_keys.
// ---------------------------------------------------------------------------------------

#[cfg_attr(
    miri,
    ignore = "native 3-ii shape; the Miri targets are the scaled miri_two_thread_rclone_* tests"
)]
#[test]
fn volatile_order_on_attached_del() {
    let _bound = WaitBound::new();
    let path = scratch_path("volatile-order");
    let (sink, handle) = rdb_writer(&path);
    let (gated, gate, probes) = GatedSink::new(sink);
    let control = snapshot_thread::ThreadControl::new(Box::new(gated));
    let run = control.attach_run(view::new_run());
    let mut store = KvStore::new();
    {
        let db = store.db(0).expect("db0");
        make_volatile_hash(db, b"h", 900, 96);
        // An unvisited string gives the reader a value to pause on, so the gate
        // provably parks it mid-scan before the DEL below.
        db.set(b"k", b"value", None);
    }
    let want = hash_preimage(store.db(0).unwrap(), b"h");
    let view = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot_run(Arc::clone(&control));
    let reader = snapshot_thread::spawn(vec![view], Arc::clone(&control), None).expect("spawn");
    wait_reader_parked(&probes);
    {
        let db = store.db(0).expect("db0");
        assert!(
            Db::entry_is_marked(db.keys.get(b"h").expect("h")),
            "precondition: h is attached"
        );
        assert!(db.has_volatile(b"h"), "precondition: h is volatily tracked");
    }

    {
        let db = store.db(0).expect("db0");
        assert!(db.delete(b"h"));
        assert!(
            !db.has_volatile(b"h"),
            "DEL of an attached HASH_2 leaked a dead key in volatile_keys"
        );
        assert_eq!(db.volatile_count(), 0);
    }

    gate.store(false, Ordering::Release);
    drive_to_completion(&mut store, run, &reader);
    end_all(&mut store, &[0]);
    reader.stop();
    reader.join().expect("reader join");
    handle.wait().expect("writer commits");
    let dump = std::fs::read(&path).expect("dump");
    assert_one_record(&dump, 0, b"h", &want);
    drop(store);
    wait_charges_zero(run);
    cleanup(&path);
}

// ---------------------------------------------------------------------------------------
// T1: attach precedes spawn.
// ---------------------------------------------------------------------------------------

#[cfg_attr(
    miri,
    ignore = "native 3-ii shape; the Miri targets are the scaled miri_two_thread_rclone_* tests"
)]
#[test]
fn attach_after_spawn_refused_at_entry() {
    let _bound = WaitBound::new();
    let (control, handle, path) = control_and_writer("attach-after-spawn-entry");
    let run = control.attach_run(view::new_run());
    let mut store = KvStore::new();
    make_hash(store.db(0).expect("db0"), b"a", 900, 96);
    let v0 = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot_run(Arc::clone(&control));
    assert_eq!(view::run_open(run.id()), 1, "precondition: one clone open");
    let reader = snapshot_thread::spawn(vec![v0], Arc::clone(&control), None).expect("spawn");
    assert!(
        control.debug_spawned(),
        "precondition: the reader was spawned"
    );

    // A second Db of the same store (its own attach tables, same owner) shares
    // the control and calls the FULL entry point after spawn. A4 says attach
    // precedes spawn: it must attach nothing, and (P2) the refusal aborts this
    // control's run, so the previously attached clone is closed and unmarked.
    make_hash(store.db(1).expect("db1"), b"h", 900, 96);
    let owner = store.owner();
    assert_eq!(
        view::open_count_for(owner),
        1,
        "precondition: one clone for the owner"
    );
    let _v1 = store
        .db(1)
        .expect("db1")
        .start_thread_snapshot_run(Arc::clone(&control));

    assert!(
        !Db::entry_is_marked(store.db(1).expect("db1").keys.get(b"h").expect("h")),
        "a post-spawn attach must mark no table"
    );
    assert!(
        control.is_aborted(),
        "a post-spawn attach via the entry point must abort the control"
    );
    assert_eq!(
        view::open_count_for(owner),
        0,
        "the P2 refusal aborts this control's run, so the owner has no open clone"
    );
    assert_eq!(
        view::run_open(run.id()),
        0,
        "the P2 refusal aborts this control's run"
    );
    assert_eq!(
        control.orphan_refusals(),
        1,
        "the A4 pre-bump refusal counts one orphan refusal"
    );

    view::abort_run(run.id());
    reader.stop();
    reader
        .join()
        .expect_err("the save aborts after a post-spawn attach refusal");
    store.db(0).expect("db0").end_thread_snapshot();
    store.db(1).expect("db1").end_thread_snapshot();
    drop(store);
    drop(handle);
    cleanup(&path);
}

#[cfg_attr(
    miri,
    ignore = "native 3-ii shape; the Miri targets are the scaled miri_two_thread_rclone_* tests"
)]
#[test]
fn reader_claims_attached() {
    let _bound = WaitBound::new();
    let (control, handle, path) = control_and_writer("reader-claims-attached");
    let run = control.attach_run(view::new_run());
    let mut store = KvStore::new();
    make_hash(store.db(0).expect("db0"), b"h", 900, 96);
    let want = hash_preimage(store.db(0).unwrap(), b"h");
    let view = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot_run(Arc::clone(&control));
    {
        let db = store.db(0).expect("db0");
        assert!(Db::entry_is_marked(db.keys.get(b"h").expect("h")));
    }
    let reader = snapshot_thread::spawn(vec![view], Arc::clone(&control), None).expect("spawn");
    // Let the reader walk the keyspace before pumping: a missing
    // `set_version(epoch)` makes it claim and serialise the marked table too,
    // so the dump holds key `h` twice.
    let end = deadline();
    while !reader.is_scan_done() {
        assert!(Instant::now() < end, "reader never finished the scan");
        std::thread::yield_now();
    }
    drive_to_completion(&mut store, run, &reader);
    end_all(&mut store, &[0]);
    reader.stop();
    reader.join().expect("reader join");
    handle.wait().expect("writer commits");
    let dump = std::fs::read(&path).expect("dump");
    assert_one_record(&dump, 0, b"h", &want);
    drop(store);
    wait_charges_zero(run);
    cleanup(&path);
}

#[cfg_attr(
    miri,
    ignore = "native 3-ii shape; the Miri targets are the scaled miri_two_thread_rclone_* tests"
)]
#[test]
fn attach_refusal_aborts_run() {
    let _bound = WaitBound::new();
    let control = snapshot_thread::ThreadControl::new(Box::new(RefuseSink));
    let run = control.attach_run(view::new_run());
    let mut store = KvStore::new();
    make_hash(store.db(0).expect("db0"), b"h", 900, 96);
    let view = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot_run(Arc::clone(&control));
    assert!(control.is_aborted(), "a refusal aborts the control");
    // L2: the run bytes/pin and `SnapshotBuffer` asserts were vacuous here
    // (nothing was ever pumped after the refusal), so only the open clone count
    // is evidence. `thread_clone_charges_balance` covers the charge balance.
    let open_after_refusal = view::open_count();
    // Spawn before the assertions and before abort_all: on a RED failure the
    // reader is already there to acknowledge the abort, so `Db::drop`'s
    // `abort_and_wait` returns instead of hanging until the nextest timeout.
    let reader = snapshot_thread::spawn(vec![view], Arc::clone(&control), None).expect("spawn");
    // Clean teardown before asserting, so the RED fails on the value, not on a
    // leaked clone during drop.
    view::abort_all();
    assert_eq!(
        open_after_refusal, 0,
        "a refused attach must leave open_count()==0 (the guard aborted the run)"
    );
    assert_eq!(view::run_open(run.id()), 0, "the run was aborted");

    reader.stop();
    reader
        .join()
        .expect_err("the save fails after an attach refusal");
    drop(store);
}

// ---------------------------------------------------------------------------------------
// T7: retire charges the shell only.
// ---------------------------------------------------------------------------------------

#[cfg_attr(
    miri,
    ignore = "native 3-ii shape; the Miri targets are the scaled miri_two_thread_rclone_* tests"
)]
#[test]
fn shell_only_retire_charge() {
    let _bound = WaitBound::new();
    let path = scratch_path("shell-only-retire");
    let (sink, handle) = rdb_writer(&path);
    let control = snapshot_thread::ThreadControl::with_limit(sink, 64 * 1024);
    let run = control.attach_run(view::new_run());
    let mut store = KvStore::new();
    make_hash(store.db(0).expect("db0"), b"h", 1400, 800);
    let want = hash_preimage(store.db(0).unwrap(), b"h");
    let view = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot_run(Arc::clone(&control));
    {
        let db = store.db(0).expect("db0");
        let entry = db.keys.get(b"h").expect("h");
        assert!(Db::entry_is_marked(entry));
        assert!(
            entry.allocation_bytes() > 64 * 1024,
            "precondition: the attached value exceeds the 64 KiB retire limit"
        );
    }
    let reader = snapshot_thread::spawn(vec![view], Arc::clone(&control), None).expect("spawn");
    let before = control.limit_waits();
    assert!(store.db(0).expect("db0").delete(b"h"));
    wait_freed_done(&control, 1);
    assert_eq!(
        control.limit_waits(),
        before,
        "retire charges the shell only: a 1 MiB attached hash must not wait on a 64 KiB retire limit"
    );

    drive_to_completion(&mut store, run, &reader);
    end_all(&mut store, &[0]);
    reader.stop();
    reader.join().expect("reader join");
    handle.wait().expect("writer commits");
    let dump = std::fs::read(&path).expect("dump");
    assert_one_record(&dump, 0, b"h", &want);
    drop(store);
    wait_charges_zero(run);
    cleanup(&path);
}

// ---------------------------------------------------------------------------------------
// Acceptance: charges balance (T7).
// ---------------------------------------------------------------------------------------

#[cfg_attr(
    miri,
    ignore = "native 3-ii shape; the Miri targets are the scaled miri_two_thread_rclone_* tests"
)]
#[test]
fn thread_clone_charges_balance() {
    let _bound = WaitBound::new();
    // The baseline and the final compare must be a delta read under one lock:
    // `category_bytes` is process-wide and libtest runs tests in-process.
    let _counters = process_counter_lock();
    let baseline = category_bytes(Category::SnapshotBuffer);
    let (control, handle, path) = control_and_writer("charges-balance");
    let run = control.attach_run(view::new_run());
    let mut store = KvStore::new();
    {
        let db = store.db(0).expect("db0");
        make_hash(db, b"h", 900, 96);
        make_set(db, b"s", 900, 96);
        db.set(b"str", b"value", None);
    }
    let view = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot_run(Arc::clone(&control));
    let reader = snapshot_thread::spawn(vec![view], Arc::clone(&control), None).expect("spawn");
    assert!(store.db(0).expect("db0").delete(b"h"));
    store.db(0).expect("db0").set(b"str", b"new", None);
    drive_to_completion(&mut store, run, &reader);
    end_all(&mut store, &[0]);
    reader.stop();
    reader.join().expect("reader join");
    handle.wait().expect("writer commits");
    drop(store);
    wait_charges_zero(run);
    assert_eq!(run.bytes(), 0, "run.bytes()");
    assert_eq!(run.pin(), 0, "run.pin()");
    assert_eq!(
        category_bytes(Category::SnapshotBuffer),
        baseline,
        "SnapshotBuffer returned to baseline"
    );
    assert_eq!(control.debug_retired_bytes(), 0, "retired_bytes");
    assert_eq!(control.debug_uncharged_bytes(), 0, "uncharged_bytes");
    cleanup(&path);
}

// ---------------------------------------------------------------------------------------
// Acceptance: KSS never attaches.
// ---------------------------------------------------------------------------------------

#[cfg_attr(
    miri,
    ignore = "native 3-ii shape; the Miri targets are the scaled miri_two_thread_rclone_* tests"
)]
#[test]
fn thread_kss_sink_never_attaches() {
    let _bound = WaitBound::new();
    let path = scratch_path("kss-never-attaches");
    let (sink, handle) =
        writer_kss_thread_capped(&path, 8 << 20, 512 << 20, None).expect("kss writer");
    let control = snapshot_thread::ThreadControl::new(sink);
    let run = control.attach_run(view::new_run());
    let mut store = KvStore::new();
    make_hash(store.db(0).expect("db0"), b"h", 900, 96);
    let view = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot_run(Arc::clone(&control));
    assert!(!control.supports_clones(), "KSS cannot stream clones");
    assert_eq!(view::open_count(), 0, "KSS must never attach");
    assert_eq!(view::run_open(run.id()), 0);
    assert!(!Db::entry_is_marked(
        store.db(0).expect("db0").keys.get(b"h").expect("h")
    ));
    let reader = snapshot_thread::spawn(vec![view], Arc::clone(&control), None).expect("spawn");
    drive_to_completion(&mut store, run, &reader);
    end_all(&mut store, &[0]);
    reader.stop();
    reader.join().expect("reader join");
    handle.wait().expect("writer commits");
    drop(store);
    cleanup(&path);
}

// ---------------------------------------------------------------------------------------
// Acceptance: multi-Db layout and attach-before-spawn.
// ---------------------------------------------------------------------------------------

#[cfg_attr(
    miri,
    ignore = "native 3-ii shape; the Miri targets are the scaled miri_two_thread_rclone_* tests"
)]
#[test]
fn thread_multi_db_layout() {
    let _bound = WaitBound::new();
    let (control, handle, path) = control_and_writer("multi-db-layout");
    let run = control.attach_run(view::new_run());
    let mut store = KvStore::new();
    make_hash(store.db(0).expect("db0"), b"h0", 900, 96);
    make_set(store.db(1).expect("db1"), b"s1", 900, 96);
    let want0 = hash_preimage(store.db(0).unwrap(), b"h0");
    let want1 = set_preimage(store.db(1).unwrap(), b"s1");
    let v0 = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot_run(Arc::clone(&control));
    let v1 = store
        .db(1)
        .expect("db1")
        .start_thread_snapshot_run(Arc::clone(&control));
    assert_eq!(view::run_open(run.id()), 2, "one clone per Db in the run");
    assert_eq!(view::open_count_for(store.owner()), 2);
    let reader = snapshot_thread::spawn(vec![v0, v1], Arc::clone(&control), None).expect("spawn");
    drive_to_completion(&mut store, run, &reader);
    end_all(&mut store, &[0, 1]);
    reader.stop();
    reader.join().expect("reader join");
    handle.wait().expect("writer commits");
    let dump = std::fs::read(&path).expect("dump");
    assert_one_record(&dump, 0, b"h0", &want0);
    assert_one_record(&dump, 1, b"s1", &want1);
    drop(store);
    wait_charges_zero(run);
    cleanup(&path);
}

#[cfg_attr(
    miri,
    ignore = "native 3-ii shape; the Miri targets are the scaled miri_two_thread_rclone_* tests"
)]
#[test]
fn thread_attach_marks_visited_before_spawn() {
    let _bound = WaitBound::new();
    let (control, handle, path) = control_and_writer("attach-before-spawn");
    let run = control.attach_run(view::new_run());
    let mut store = KvStore::new();
    make_hash(store.db(0).expect("db0"), b"h", 900, 96);
    make_set(store.db(0).expect("db0"), b"s", 900, 96);
    let want_h = hash_preimage(store.db(0).unwrap(), b"h");
    let want_s = set_preimage(store.db(0).unwrap(), b"s");
    let v = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot_run(Arc::clone(&control));
    assert!(
        !control.debug_spawned(),
        "precondition: attach precedes spawn"
    );
    {
        let db = store.db(0).expect("db0");
        let epoch = db.active_epoch();
        for key in [b"h".as_slice(), b"s"] {
            let entry = db.keys.get(key).expect("attached");
            assert!(Db::entry_is_marked(entry), "{key:?} is marked at attach");
            assert_eq!(entry.version(), epoch, "{key:?} is visited at attach");
        }
    }
    assert_eq!(view::run_open(run.id()), 2);
    let reader = snapshot_thread::spawn(vec![v], Arc::clone(&control), None).expect("spawn");
    assert!(control.debug_spawned());
    drive_to_completion(&mut store, run, &reader);
    end_all(&mut store, &[0]);
    reader.stop();
    reader.join().expect("reader join");
    handle.wait().expect("writer commits");
    let dump = std::fs::read(&path).expect("dump");
    assert_one_record(&dump, 0, b"h", &want_h);
    assert_one_record(&dump, 0, b"s", &want_s);
    drop(store);
    wait_charges_zero(run);
    cleanup(&path);
}

// ---------------------------------------------------------------------------------------
// Three-thread Miri (reader, executor, file writer).
// ---------------------------------------------------------------------------------------

#[cfg(miri)]
fn miri_hash_fields() -> usize {
    4
}

#[cfg(not(miri))]
fn miri_hash_fields() -> usize {
    900
}

#[cfg(miri)]
fn miri_set_members() -> usize {
    // 4 x 20 KiB stores ~60 KiB of accounted bytes, below the 64 KiB attach
    // threshold; 6 crosses it under Miri's smaller scaling.
    6
}

#[cfg(not(miri))]
fn miri_set_members() -> usize {
    900
}

#[test]
fn miri_two_thread_rclone_reader_vs_del_attached_hash() {
    let _bound = WaitBound::new();
    let (control, handle, path) = control_and_writer("rclone-reader-vs-del");
    let run = control.attach_run(view::new_run());
    let mut store = KvStore::new();
    make_hash(store.db(0).expect("db0"), b"h", miri_hash_fields(), 20_000);
    let want = hash_preimage(store.db(0).unwrap(), b"h");
    let view = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot_run(Arc::clone(&control));
    let reader = snapshot_thread::spawn(vec![view], Arc::clone(&control), None).expect("spawn");
    {
        let db = store.db(0).expect("db0");
        assert!(
            Db::entry_is_marked(db.keys.get(b"h").expect("h")),
            "precondition: h is attached (marked) before the DEL"
        );
    }
    assert!(
        view::run_open(run.id()) >= 1,
        "precondition: H's clone is open before the DEL"
    );
    assert!(store.db(0).expect("db0").delete(b"h"));
    drive_to_completion(&mut store, run, &reader);
    end_all(&mut store, &[0]);
    reader.stop();
    reader.join().expect("reader join");
    assert!(
        control.freed_done_ok() >= 1,
        "the reader must have destroyed the retired shell (A1 detach) before joining Ok"
    );
    handle.wait().expect("writer commits");
    let dump = std::fs::read(&path).expect("dump");
    assert_one_record(&dump, 0, b"h", &want);
    drop(store);
    wait_charges_zero(run);
    cleanup(&path);
}

#[test]
fn miri_two_thread_rclone_set_retire_paths() {
    let _bound = WaitBound::new();
    let (control, handle, path) = control_and_writer("rclone-set-retire");
    let run = control.attach_run(view::new_run());
    let mut store = KvStore::new();
    make_set(store.db(0).expect("db0"), b"s", miri_set_members(), 20_000);
    let want = set_preimage(store.db(0).unwrap(), b"s");
    let view = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot_run(Arc::clone(&control));
    let reader = snapshot_thread::spawn(vec![view], Arc::clone(&control), None).expect("spawn");
    {
        let db = store.db(0).expect("db0");
        assert!(
            Db::entry_is_marked(db.keys.get(b"s").expect("s")),
            "precondition: s is attached (marked) before the DEL"
        );
    }
    assert!(
        view::run_open(run.id()) >= 1,
        "precondition: S's clone is open before the DEL"
    );
    // DEL the key, not just a member: the set detach and retire branch
    // (`value::ops_for(Set, Hashtable).free`) must run under Miri.
    assert!(store.db(0).expect("db0").delete(b"s"));
    drive_to_completion(&mut store, run, &reader);
    end_all(&mut store, &[0]);
    reader.stop();
    reader.join().expect("reader join");
    assert!(
        control.freed_done_ok() >= 1,
        "the reader must have destroyed the retired set shell (A1 detach) before joining Ok"
    );
    handle.wait().expect("writer commits");
    let dump = std::fs::read(&path).expect("dump");
    assert_one_record(&dump, 0, b"s", &want);
    drop(store);
    wait_charges_zero(run);
    cleanup(&path);
}

// ---------------------------------------------------------------------------------------
// T12: exactly-once in the thread build (a real reader + writer, a model).
// ---------------------------------------------------------------------------------------

#[cfg(not(miri))]
#[derive(Clone, Debug, PartialEq, Eq)]
enum MVal {
    Hash(BTreeMap<Vec<u8>, Vec<u8>>),
    Set(std::collections::BTreeSet<Vec<u8>>),
    Str(Vec<u8>),
}

#[cfg(not(miri))]
type Model = BTreeMap<(u32, Vec<u8>), MVal>;

#[cfg(not(miri))]
fn hash_value_bytes(v: crate::hash::HashValue<'_>) -> Vec<u8> {
    match v {
        crate::hash::HashValue::Str(s) => s.to_vec(),
        crate::hash::HashValue::Int(n) => n.to_string().into_bytes(),
    }
}

#[cfg(not(miri))]
fn read_db_model(db: &mut Db) -> BTreeMap<Vec<u8>, MVal> {
    let mut keys = Vec::new();
    db.keys.for_each(|e| keys.push(e.key().to_vec()));
    let mut out = BTreeMap::new();
    for key in keys {
        let val = match db.key_type(&key).expect("type") {
            ObjType::String => MVal::Str(db.get(&key).expect("string")),
            ObjType::Hash => {
                let mut map = BTreeMap::new();
                db.hash_ref(&key)
                    .expect("hash")
                    .expect("present")
                    .for_each(|field, value| {
                        map.insert(field.to_vec(), hash_value_bytes(value));
                    });
                MVal::Hash(map)
            }
            ObjType::Set => MVal::Set(
                db.set_ref(&key)
                    .expect("set")
                    .expect("present")
                    .members()
                    .into_iter()
                    .collect(),
            ),
            other => panic!("unexpected type {other:?}"),
        };
        out.insert(key, val);
    }
    out
}

#[cfg(not(miri))]
fn to_dump_value(v: &MVal) -> DumpValue {
    match v {
        MVal::Hash(map) => DumpValue::Hash(
            map.iter()
                .map(|(f, v)| (f.clone(), (v.clone(), None)))
                .collect(),
        ),
        MVal::Set(set) => DumpValue::Set(set.clone()),
        MVal::Str(s) => DumpValue::String(s.clone()),
    }
}

#[cfg(not(miri))]
fn hset(db: &mut Db, key: &[u8], field: &[u8], value: &[u8]) {
    match db.key_type(key) {
        None => {
            let mut h = db.hash_create(key);
            h.set(field, value, -1, false);
        }
        Some(ObjType::Hash) => {
            let mut h = db.hash_write(key).expect("hash").expect("present");
            h.set(field, value, -1, false);
        }
        Some(_) => {
            assert!(db.delete(key));
            let mut h = db.hash_create(key);
            h.set(field, value, -1, false);
        }
    }
}

#[cfg(not(miri))]
fn rename_key(db: &mut Db, src: &[u8], dst: &[u8]) {
    if src == dst || !db.contains(src) {
        return;
    }
    let ttl = db.expire(src);
    let is_string = db.key_type(src) == Some(ObjType::String);
    if is_string {
        let value = db.get(src).expect("string");
        assert!(db.delete(src));
        if db.contains(dst) {
            assert!(db.delete(dst));
        }
        db.set(dst, &value, ttl);
    } else {
        let object = db.take_object(src).expect("object");
        if db.contains(dst) {
            assert!(db.delete(dst));
        }
        db.set_owned_object(dst, object, ttl);
    }
}

#[cfg(not(miri))]
fn move_key(store: &mut KvStore, src_db: u32, key: &[u8], dst_db: u32) {
    if src_db == dst_db || !store.db(src_db).expect("src").contains(key) {
        return;
    }
    let ttl = store.db(src_db).expect("src").expire(key);
    let is_string = store.db(src_db).expect("src").key_type(key) == Some(ObjType::String);
    if is_string {
        let value = store.db(src_db).expect("src").get(key).expect("string");
        assert!(store.db(src_db).expect("src").delete(key));
        if store.db(dst_db).expect("dst").contains(key) {
            assert!(store.db(dst_db).expect("dst").delete(key));
        }
        store.db(dst_db).expect("dst").set(key, &value, ttl);
    } else {
        let object = store
            .db(src_db)
            .expect("src")
            .take_object(key)
            .expect("object");
        if store.db(dst_db).expect("dst").contains(key) {
            assert!(store.db(dst_db).expect("dst").delete(key));
        }
        store
            .db(dst_db)
            .expect("dst")
            .set_owned_object(key, object, ttl);
    }
}

#[cfg(not(miri))]
struct Rng(u64);

#[cfg(not(miri))]
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
}

#[cfg(not(miri))]
fn model_insert(model: &mut Model, db: u32, key: &[u8], val: MVal) {
    model.insert((db, key.to_vec()), val);
}

/// One T12 seed: a real reader and writer run 500 model-checked operations
/// against two Dbs of one store.
///
/// M2 (round 2, partial): `run_open == 3` is asserted, so the exactly-once
/// claim is made only after all three large tables (`h` in db0, `h` in db1,
/// `s` in db0) really attached.
///
/// 3-iii T12: the reader is gated by [`GatedSink`] and parked for the first
/// `GATED_OPS` operations, so the scan provably overlaps them (the 3-ii note
/// "the scan often finishes before most ops" is gone). Field TTL is explicitly
/// **unchecked**: the model holds no per-field TTL, `to_dump_value` compares
/// with `None`, and the HEXPIRE op only exercises the claim/copy path.
#[cfg(not(miri))]
const GATED_OPS: usize = 64;

#[cfg(not(miri))]
fn thread_clone_one_seed(seed: u64) {
    let _bound = WaitBound::new();
    let path = scratch_path(&format!("proptest-{seed:02}"));
    let (sink, handle) = rdb_writer(&path);
    let (gated, gate, probes) = GatedSink::new(sink);
    let control = snapshot_thread::ThreadControl::new(Box::new(gated));
    let run = control.attach_run(view::new_run());
    let mut store = KvStore::new();
    for db in [0u32, 1u32] {
        let d = store.db(db).expect("db");
        make_hash(d, b"h", 700, 100);
        d.set(b"str", format!("seed-{seed}").as_bytes(), None);
    }
    make_set(store.db(0).expect("db0"), b"s", 800, 100);
    let mut model: Model = BTreeMap::new();
    for db in [0u32, 1u32] {
        for (k, v) in read_db_model(store.db(db).expect("db")) {
            model.insert((db, k), v);
        }
    }
    let pre = model.clone();

    let v0 = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot_run(Arc::clone(&control));
    let v1 = store
        .db(1)
        .expect("db1")
        .start_thread_snapshot_run(Arc::clone(&control));
    assert_eq!(
        view::run_open(run.id()),
        3,
        "seed {seed}: three large tables attached (h in db0, h in db1, s in db0)"
    );
    let reader = snapshot_thread::spawn(vec![v0, v1], Arc::clone(&control), None).expect("spawn");
    // T12: hold the reader until it is provably parked mid-scan, then run the
    // first ops against a live scan.
    wait_reader_parked(&probes);

    let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    for i in 0..500usize {
        if i == GATED_OPS {
            gate.store(false, Ordering::Release);
        }
        let db = if rng.below(2) == 0 { 0 } else { 1 };
        // Only db0 carries the big set.
        let set_db = 0u32;
        match rng.below(10) {
            0 => {
                let field = format!("f{}", rng.below(60)).into_bytes();
                let value = vec![b'x'; 48];
                hset(store.db(db).expect("db"), b"h", &field, &value);
                match model.get_mut(&(db, b"h".to_vec())) {
                    Some(MVal::Hash(map)) => {
                        map.insert(field, value);
                    }
                    _ => {
                        let mut map = BTreeMap::new();
                        map.insert(field, value);
                        model_insert(&mut model, db, b"h", MVal::Hash(map));
                    }
                }
            }
            1 => {
                let field = model.get(&(db, b"h".to_vec())).and_then(|v| match v {
                    MVal::Hash(map) if map.len() >= 2 => map.keys().next().cloned(),
                    _ => None,
                });
                if let Some(field) = field {
                    let mut h = store
                        .db(db)
                        .expect("db")
                        .hash_write(b"h")
                        .expect("hash")
                        .expect("present");
                    h.delete(&field);
                    if let Some(MVal::Hash(map)) = model.get_mut(&(db, b"h".to_vec())) {
                        map.remove(&field);
                    }
                }
            }
            2 => {
                if !model.is_empty() {
                    let idx = rng.below(model.len());
                    let ((target_db, key), _) = model
                        .iter()
                        .nth(idx)
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .unwrap();
                    assert!(
                        store.db(target_db).expect("db").delete(&key),
                        "seed {seed}: DEL of a model key"
                    );
                    model.remove(&(target_db, key));
                }
            }
            3 => {
                let key = [b"h".as_slice(), b"s", b"str"][rng.below(3)];
                let target_db = if key == b"s" { set_db } else { db };
                let value = format!("v{i}").into_bytes();
                store.db(target_db).expect("db").set(key, &value, None);
                model_insert(&mut model, target_db, key, MVal::Str(value));
            }
            4 => {
                let (src, dst) = if rng.below(2) == 0 {
                    (b"h".as_slice(), b"h2".as_slice())
                } else {
                    (b"h2".as_slice(), b"h".as_slice())
                };
                rename_key(store.db(db).expect("db"), src, dst);
                if let Some(v) = model.remove(&(db, src.to_vec())) {
                    model.remove(&(db, dst.to_vec()));
                    model_insert(&mut model, db, dst, v);
                }
            }
            5 => {
                let src_db = if rng.below(2) == 0 { 0 } else { 1 };
                let dst_db = 1 - src_db;
                move_key(&mut store, src_db, b"s", dst_db);
                if let Some(v) = model.remove(&(src_db, b"s".to_vec())) {
                    model.remove(&(dst_db, b"s".to_vec()));
                    model_insert(&mut model, dst_db, b"s", v);
                }
            }
            6 => {
                let field = model.get(&(db, b"h".to_vec())).and_then(|v| match v {
                    MVal::Hash(map) if !map.is_empty() => {
                        let f = map.keys().next().cloned().unwrap();
                        let val = map[&f].clone();
                        Some((f, val))
                    }
                    _ => None,
                });
                if let Some((field, value)) = field {
                    let mut h = store
                        .db(db)
                        .expect("db")
                        .hash_write(b"h")
                        .expect("hash")
                        .expect("present");
                    h.set(&field, &value, 4_000_000_000_000, false);
                }
            }
            7 => {
                let member = model.get(&(set_db, b"s".to_vec())).and_then(|v| match v {
                    MVal::Set(set) if set.len() >= 2 => set.iter().next().cloned(),
                    _ => None,
                });
                if let Some(member) = member {
                    let mut w = store
                        .db(set_db)
                        .expect("db")
                        .set_write(b"s")
                        .expect("set")
                        .expect("present");
                    assert!(w.remove(&member));
                    if let Some(MVal::Set(set)) = model.get_mut(&(set_db, b"s".to_vec())) {
                        set.remove(&member);
                    }
                }
            }
            8 => {
                let room = model.get(&(set_db, b"s".to_vec())).and_then(|v| match v {
                    MVal::Set(set) if set.len() >= 2 => Some(()),
                    _ => None,
                });
                if room.is_some() {
                    let popped = store
                        .db(set_db)
                        .expect("db")
                        .set_write(b"s")
                        .expect("set")
                        .expect("present")
                        .pop_random();
                    if let Some(member) = popped
                        && let Some(MVal::Set(set)) = model.get_mut(&(set_db, b"s".to_vec()))
                    {
                        set.remove(&member);
                    }
                }
            }
            _ => {}
        }
        if i % 16 == 0 {
            store.snapshot_pump(Instant::now() + Duration::from_millis(5));
        }
    }

    drive_to_completion(&mut store, run, &reader);
    end_all(&mut store, &[0, 1]);
    reader.stop();
    reader.join().expect("reader join");
    handle.wait().expect("writer commits");

    let dump = std::fs::read(&path).expect("dump");
    let (by_key, _) = records_by_key(&dump).expect("parse dump");
    assert_eq!(
        by_key.len(),
        pre.len(),
        "seed {seed}: the dump holds exactly the pre-image keys"
    );
    for ((db, key), val) in &pre {
        assert_one_record(&dump, *db, key, &to_dump_value(val));
    }

    for db in [0u32, 1u32] {
        let live: BTreeMap<u32, BTreeMap<Vec<u8>, MVal>> =
            [(db, read_db_model(store.db(db).expect("db")))]
                .into_iter()
                .collect();
        let want: BTreeMap<Vec<u8>, MVal> = model
            .iter()
            .filter(|((d, _), _)| *d == db)
            .map(|((_, k), v)| (k.clone(), v.clone()))
            .collect();
        assert_eq!(
            live[&db], want,
            "seed {seed}: live db{db} equals the post-image"
        );
    }

    drop(store);
    wait_charges_zero(run);
    cleanup(&path);
}

#[cfg(not(miri))]
#[test]
fn thread_clone_proptest_exactly_once() {
    for seed in 0..32u64 {
        thread_clone_one_seed(seed);
    }
}

// ---------------------------------------------------------------------------------------
// H1: the orphan (marked, unvisited) shape.
// ---------------------------------------------------------------------------------------

/// Build the orphan state directly (the bump guard's and the backstop's input):
/// run 1 attaches `h`, then the run is aborted and the snapshot is torn down
/// **without** aborting the clones, so `h` stays marked and its clone open.
///
/// This is exactly what the hard-expand abort (`abort_for_hard_expand`, the
/// 34-SET storm in the Opus probes) left behind. 3-iii's A2 closes that source;
/// this constructor only reaches the two guards.
fn build_orphan(tag: &str, fields: usize, value_len: usize) -> (KvStore, view::RunId) {
    let (control, handle, path) = control_and_writer(tag);
    let run = control.attach_run(view::new_run());
    let run_id = run.id();
    let mut store = KvStore::new();
    make_hash(store.db(0).expect("db0"), b"h", fields, value_len);
    let v = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot_run(Arc::clone(&control));
    let reader = snapshot_thread::spawn(vec![v], Arc::clone(&control), None).expect("spawn");
    // Explicit orphan (1e): do not use the hard-expand storm (A2 in 3-iii closes
    // that route), and do not abort the clones (`abort_all`) either.
    control.request_abort();
    reader.stop();
    let join = reader.join();
    assert!(
        join.is_err(),
        "the aborted run-1 reader must join Err (the save was killed)"
    );
    store.db(0).expect("db0").end_thread_snapshot();
    let _ = handle.wait();
    cleanup(&path);
    let owner = store.owner();
    assert_eq!(
        view::open_count_for(owner),
        1,
        "precondition: run 1's clone is still open (the orphan)"
    );
    assert!(
        Db::entry_is_marked(store.db(0).expect("db0").keys.get(b"h").expect("h")),
        "precondition: the orphan table is still marked"
    );
    (store, run_id)
}

/// P1d shape: the run-2 reader claims the still-marked orphan `h`, then the
/// executor DELs it. Without the backstop this detaches the live table under
/// the reader (P1a null shell; P1d Miri data race at entry.rs:523/540).
///
/// Release: the reader finishes the claimed value, `h` is in the dump exactly
/// once and equals the pre-image, the backstop fired once, no clone survives.
/// Debug: the G11 guard panics the reader first (so the join is Err), the DEL
/// still completes through the backstop, and nothing hangs.
#[test]
fn miri_two_thread_rclone_orphan_del_under_claim() {
    let _bound = WaitBound::new();
    let (mut store, _run1) = build_orphan("orphan-del-under-claim", miri_hash_fields(), 20_000);
    let want = hash_preimage(store.db(0).unwrap(), b"h");
    let (control, handle, path) = control_and_writer("orphan-del-under-claim-run2");
    // Test scaffolding: bypass the bump guard so the backstop is reachable.
    let v = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot_unchecked(Arc::clone(&control));
    let epoch = store.db(0).expect("db0").active_epoch();
    let reader = snapshot_thread::spawn(vec![v], Arc::clone(&control), None).expect("spawn");
    let end = deadline();
    let mut saw_claim = false;
    loop {
        let entry = store.db(0).expect("db0").keys.get(b"h").expect("h");
        if entry.is_claimed() {
            saw_claim = true;
            break;
        }
        if entry.version() >= epoch || Instant::now() >= end {
            break;
        }
        std::thread::yield_now();
    }
    assert!(
        saw_claim,
        "precondition: the run-2 reader claimed the orphan h"
    );
    assert!(
        Db::entry_is_marked(store.db(0).expect("db0").keys.get(b"h").expect("h")),
        "precondition: the orphan table is still marked at the DEL"
    );
    assert!(store.db(0).expect("db0").delete(b"h"), "the DEL completes");

    let end = deadline();
    while !reader.is_scan_done() {
        assert!(Instant::now() < end, "run-2 scan never finished");
        store.snapshot_pump(Instant::now() + Duration::from_millis(5));
        std::thread::yield_now();
    }
    for _ in 0..50 {
        store.snapshot_pump(Instant::now() + Duration::from_millis(5));
    }
    store.db(0).expect("db0").end_thread_snapshot();
    reader.stop();
    let join = reader.join();
    let _ = handle.wait();
    assert_eq!(
        view::open_count_for(store.owner()),
        0,
        "no clone may survive the DEL (the backstop or A2 abort_all clears it)"
    );
    if cfg!(debug_assertions) {
        // G11 fires before the executor's DEL: the reader join is Err.
        let err = join.expect_err("debug: the G11 guard must panic the reader");
        assert!(
            err.to_string().contains("panicked"),
            "debug: reader join must carry the traversal panic: {err}"
        );
        // A2: if the reader's panic set the control aborted before the DEL
        // entered `remove_entry`, `record_before_write`'s abort path runs
        // `abort_thread_snapshot` -> `abort_all`, which clears the mark before
        // the belt is reached. The other interleaving (DEL first) takes the
        // belt. Both are safe; only the release path exercises the belt under
        // a live claim deterministically (no G11 there). The `== 1` belt case
        // is pinned by `thread_orphan_del_reaches_backstop_in_debug`; here we
        // pin which path cleared the marker when the belt did not fire.
        let backstops = control.marked_unvisited_backstop();
        assert!(
            backstops <= 1,
            "the debug DEL may take the belt at most once (saw {backstops})"
        );
        if backstops == 0 {
            assert!(
                control.is_aborted(),
                "debug: the only way the belt is skipped is A2's aborted path \
                 (the reader's G11 panic must have aborted the control before \
                 the DEL entered remove_entry); saw backstop=0 without abort"
            );
        }
    } else {
        assert_eq!(
            control.marked_unvisited_backstop(),
            1,
            "release: the DEL must take the marked-but-unvisited backstop exactly once"
        );
        join.expect("release: the reader finishes the claimed pre-image value");
        let dump = std::fs::read(&path).expect("dump");
        assert_one_record(&dump, 0, b"h", &want);
    }
    drop(store);
    cleanup(&path);
}

/// M2 fix: deterministic debug belt evidence. The concurrent P1d shape above
/// cannot promise the DEL reaches the belt in debug: the reader's G11 panic
/// aborts the control, and A2's aborted path then `abort_all`s (clearing the
/// marker) before `remove_entry`. This test removes that race: it starts a new
/// snapshot over the orphan `h` with **no reader spawned**, so nothing can
/// abort the control or clear the marker before the DEL. The DEL therefore
/// always reaches the marked-but-unvisited belt, in debug and release.
///
/// Guard: the `refuse_marked_unvisited` call in `remove_entry` (the belt).
/// RED: remove that call and `marked_unvisited_backstop() == 1` fails.
#[cfg_attr(
    miri,
    ignore = "native debug-belt shape; Miri covers the concurrent release belt in miri_two_thread_rclone_orphan_del_under_claim"
)]
#[test]
fn thread_orphan_del_reaches_backstop_in_debug() {
    let _bound = WaitBound::new();
    let (mut store, _run1) = build_orphan("orphan-del-backstop", miri_hash_fields(), 20_000);
    let owner = store.owner();
    // A fresh run over the still-marked orphan. No reader is spawned, so the
    // control cannot be aborted by a G11 panic and A2's aborted path cannot
    // clear the marker before the DEL.
    let (control, handle, path) = control_and_writer("orphan-del-backstop-run2");
    let _run2 = control.attach_run(view::new_run());
    let _v = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot_unchecked(Arc::clone(&control));
    let epoch = store.db(0).expect("db0").active_epoch();
    let entry = store.db(0).expect("db0").keys.get(b"h").expect("h");
    assert!(
        Db::entry_is_marked(entry),
        "precondition: the orphan h is still marked"
    );
    assert!(
        entry.version() < epoch,
        "precondition: the orphan h is unvisited under run 2"
    );
    assert_eq!(
        control.marked_unvisited_backstop(),
        0,
        "precondition: nothing has reached the belt yet"
    );

    assert!(store.db(0).expect("db0").delete(b"h"), "the DEL completes");
    assert_eq!(
        control.marked_unvisited_backstop(),
        1,
        "the DEL must take the marked-but-unvisited backstop exactly once in BOTH builds \
         (the belt is the guard this test pins)"
    );
    assert_eq!(
        view::open_count_for(owner),
        0,
        "the backstop aborts the orphan clone"
    );

    drop(store);
    let _ = handle.wait();
    cleanup(&path);
}

/// The invariant guard at the run entry: an orphan clone of this owner (not
/// this run) refuses the bump, aborts the clone and the control, attaches
/// nothing, and the next honest run on the same store still completes.
#[cfg_attr(
    miri,
    ignore = "native 3-ii shape; the Miri targets are the scaled miri_two_thread_rclone_* tests"
)]
#[test]
fn orphan_refused_at_run_start() {
    // This is also the runtime shape of Opus's P4: a **fresh** control binds a
    // genuinely new `Run` over a table whose clone (from an earlier run) is
    // still open. The owner-scoped guard sees `open_count_for(owner) !=
    // open_count_for_run(new_run)` and refuses. P4's bypass required recovering
    // the old `Run` by value; that no longer type-checks (see the `compile_fail`
    // doctest on `ThreadControl::attach_run`).
    let _bound = WaitBound::new();
    let (mut store, _run1) = build_orphan("orphan-refused-run", miri_hash_fields(), 20_000);
    let owner = store.owner();
    let want = hash_preimage(store.db(0).unwrap(), b"h");
    let (control, handle, path) = control_and_writer("orphan-refused-run2");
    let run = control.attach_run(view::new_run());
    let v = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot_run(Arc::clone(&control));
    // Spawn before the assertions: on a RED (refusal removed) the store keeps the
    // orphan clone and the reader is live, so a failed assertion's `Db::drop`
    // `abort_and_wait` sees `scan_done` instead of waiting for a reader that was
    // never spawned (the same prompt-exit rule as the T10 RED).
    let reader = snapshot_thread::spawn(vec![v], Arc::clone(&control), None).expect("spawn");
    assert_eq!(
        view::open_count_for(owner),
        0,
        "the run-start guard aborts the orphan clone"
    );
    assert_eq!(
        control.orphan_refusals(),
        1,
        "one orphan refusal at the run start"
    );
    assert!(
        control.is_aborted(),
        "a refused run start aborts its control"
    );
    assert_eq!(
        view::run_open(run.id()),
        0,
        "a refused run start attaches nothing"
    );
    assert!(
        !Db::entry_is_marked(store.db(0).expect("db0").keys.get(b"h").expect("h")),
        "nothing stays marked after the refusal"
    );
    // The refusal still returns a view; the reader spawned for it exits at once.
    reader.stop();
    let _ = reader.join();
    store.db(0).expect("db0").end_thread_snapshot();
    let _ = handle.wait();
    cleanup(&path);

    // A second honest run on the same store completes.
    let (control2, handle2, path2) = control_and_writer("orphan-refused-run3");
    let run2 = control2.attach_run(view::new_run());
    let v2 = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot_run(Arc::clone(&control2));
    assert_eq!(view::run_open(run2.id()), 1, "the honest run re-attaches h");
    let reader2 = snapshot_thread::spawn(vec![v2], Arc::clone(&control2), None).expect("spawn");
    drive_to_completion(&mut store, run2, &reader2);
    end_all(&mut store, &[0]);
    reader2.stop();
    reader2.join().expect("honest reader join");
    handle2.wait().expect("honest writer commits");
    let dump = std::fs::read(&path2).expect("dump");
    assert_one_record(&dump, 0, b"h", &want);
    drop(store);
    wait_charges_zero(run2);
    cleanup(&path2);
}

/// The invariant guard at the plain (non-attaching) entry: the same orphan is
/// refused and aborted, the new snapshot is not itself aborted and serialises
/// the keyspace normally, and a second honest run completes.
#[cfg_attr(
    miri,
    ignore = "native 3-ii shape; the Miri targets are the scaled miri_two_thread_rclone_* tests"
)]
#[test]
fn orphan_refused_at_plain_start() {
    let _bound = WaitBound::new();
    let (mut store, _run1) = build_orphan("orphan-refused-plain", miri_hash_fields(), 20_000);
    let owner = store.owner();
    let want = hash_preimage(store.db(0).unwrap(), b"h");
    let (control, handle, path) = control_and_writer("orphan-refused-plain2");
    let v = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot(Arc::clone(&control));
    // Spawn before the assertions: on a RED the orphan clone stays and the
    // reader (which may panic at G11 in debug) finishes the scan, so `Db::drop`
    // does not wait on a `scan_done` no reader will ever set.
    let reader = snapshot_thread::spawn(vec![v], Arc::clone(&control), None).expect("spawn");
    assert_eq!(
        view::open_count_for(owner),
        0,
        "the plain-start guard aborts the orphan clone"
    );
    assert_eq!(
        control.orphan_refusals(),
        1,
        "one orphan refusal at the plain start"
    );
    assert!(
        !control.is_aborted(),
        "a non-attaching start is not itself aborted"
    );
    assert!(
        !Db::entry_is_marked(store.db(0).expect("db0").keys.get(b"h").expect("h")),
        "nothing stays marked after the refusal"
    );
    // The new non-attaching snapshot reads the keyspace normally.
    let end = deadline();
    while !reader.is_scan_done() {
        assert!(Instant::now() < end, "plain run scan never finished");
        store.snapshot_pump(Instant::now() + Duration::from_millis(5));
        std::thread::yield_now();
    }
    store.db(0).expect("db0").end_thread_snapshot();
    reader.stop();
    reader.join().expect("plain reader join");
    handle.wait().expect("plain writer commits");
    let dump = std::fs::read(&path).expect("dump");
    assert_one_record(&dump, 0, b"h", &want);
    cleanup(&path);

    // A second honest run on the same store completes.
    let (control2, handle2, path2) = control_and_writer("orphan-refused-plain3");
    let run = control2.attach_run(view::new_run());
    let v2 = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot_run(Arc::clone(&control2));
    assert_eq!(view::run_open(run.id()), 1, "the honest run re-attaches h");
    let reader2 = snapshot_thread::spawn(vec![v2], Arc::clone(&control2), None).expect("spawn");
    drive_to_completion(&mut store, run, &reader2);
    end_all(&mut store, &[0]);
    reader2.stop();
    reader2.join().expect("honest reader join");
    handle2.wait().expect("honest writer commits");
    let dump = std::fs::read(&path2).expect("dump");
    assert_one_record(&dump, 0, b"h", &want);
    drop(store);
    wait_charges_zero(run);
    cleanup(&path2);
}

// ---------------------------------------------------------------------------------------
// M1: the reused-`Run` blocker (bind, per-(owner, run), belt).
// ---------------------------------------------------------------------------------------

/// M1-4: the Opus P2 shape under the M1-1 binding. A reused `Run` cannot be
/// passed to a second control (the run is bound by value), so this test uses
/// the `force_guard_run_id` scaffold to simulate it: the bump predicate sees
/// the orphan as this run's and passes, then `attach_large`'s M1-3 belt refuses
/// the marked, unvisited table.
///
/// This is the **scaffold** path (it needs `force_guard_run_id`). The belt's
/// primary, non-scaffold test is `same_run_cross_db_move_refused_at_bump`
/// (P1b); the A4 pre-bump refusal (P2) is `reused_control_refused_before_bump`.
///
/// Asserts: `orphan_refusals == 1`, nothing marked, the control aborted, no
/// clone open, and a later honest run completes.
#[cfg_attr(
    miri,
    ignore = "native M1 shape; the Miri target is miri_two_thread_rclone_reused_run_hset_under_claim"
)]
#[test]
fn reused_run_refused_at_run_start() {
    let _bound = WaitBound::new();
    let (mut store, run1_id) = build_orphan("reused-run-refused", miri_hash_fields(), 20_000);
    let owner = store.owner();
    let want = hash_preimage(store.db(0).unwrap(), b"h");
    let (control, handle, path) = control_and_writer("reused-run-refused-run2");
    let run = control.attach_run(view::new_run());
    // Test scaffold (M1-4/RED-D): count run 1's id in the bump predicate, the
    // pre-M1-1 reused-`Run` shape, so the predicate passes and the belt fires.
    control.force_guard_run_id(run1_id);
    let v = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot_run(Arc::clone(&control));
    // Spawn before the assertions: on a RED (belt removed) the store keeps the
    // orphan clone and the reader is live, so `Db::drop` does not wait for a
    // `scan_done` that no reader will ever set.
    let reader = snapshot_thread::spawn(vec![v], Arc::clone(&control), None).expect("spawn");

    assert_eq!(
        control.orphan_refusals(),
        1,
        "M1-3 belt: a marked table below the new epoch must refuse the attach"
    );
    assert!(
        control.is_aborted(),
        "the belt aborts the control (the refusal shape)"
    );
    assert_eq!(
        view::open_count_for(owner),
        0,
        "the belt aborts every clone of the owner"
    );
    assert_eq!(view::run_open(run.id()), 0, "the belt attaches nothing");
    assert!(
        !Db::entry_is_marked(store.db(0).expect("db0").keys.get(b"h").expect("h")),
        "nothing stays marked after the belt"
    );

    reader.stop();
    let _ = reader.join();
    store.db(0).expect("db0").end_thread_snapshot();
    let _ = handle.wait();
    cleanup(&path);

    // A second honest run on the same store completes.
    let (control2, handle2, path2) = control_and_writer("reused-run-refused-run3");
    let run2 = control2.attach_run(view::new_run());
    let v2 = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot_run(Arc::clone(&control2));
    assert_eq!(view::run_open(run2.id()), 1, "the honest run re-attaches h");
    let reader2 = snapshot_thread::spawn(vec![v2], Arc::clone(&control2), None).expect("spawn");
    drive_to_completion(&mut store, run2, &reader2);
    end_all(&mut store, &[0]);
    reader2.stop();
    reader2.join().expect("honest reader join");
    handle2.wait().expect("honest writer commits");
    let dump = std::fs::read(&path2).expect("dump");
    assert_one_record(&dump, 0, b"h", &want);
    drop(store);
    wait_charges_zero(run2);
    cleanup(&path2);
}

/// M1-2: the predicate is per (owner, run), not per run. Another owner's open
/// clone of the *same* run id must not refuse this owner's start.
///
/// Guard: reverting `open_count_for_run(owner, run_id)` to `run_open(run_id)`
/// makes this start refuse (`run_open == 1` while this owner has 0), so
/// `orphan_refusals` is 1 instead of 0.
#[cfg_attr(
    miri,
    ignore = "direct attach scaffold; the M1 Miri coverage is the rclone reused-run test"
)]
#[test]
fn thread_cross_owner_run_clone_does_not_refuse() {
    let _bound = WaitBound::new();
    let (control, handle, path) = control_and_writer("cross-owner-run-clone");
    let run = control.attach_run(view::new_run());
    let mut store_a = KvStore::new();
    let mut store_b = KvStore::new();
    let (fields, value_len) = (8, 16 * 1024);
    make_hash(store_a.db(0).expect("a0"), b"h", fields, value_len);
    make_hash(store_b.db(0).expect("b0"), b"h", fields, value_len);
    let owner_a = store_a.owner();

    // A foreign owner attaches a clone of this control's run directly (test
    // scaffold). This is the cross-owner shape: one run id, two owners.
    {
        store_a.db(0).expect("a0").install_attach_bio_hooks();
        let entry = store_a.db(0).expect("a0").keys.get(b"h").expect("h");
        let ht = entry.value_ptr().as_ptr() as *mut encodings::hashtable::Hashtable;
        // SAFETY: the table is live and owned by store A; no write handle is
        // live across the attach, and the clone is aborted at the end.
        let _inbox = unsafe {
            view::attach_in(
                ht,
                run,
                owner_a,
                view::CloneHead {
                    type_byte: crate::hash::RDB_TYPE_HASH,
                    len: fields,
                    with_expiry: false,
                },
            )
        };
    }

    let v = store_b
        .db(0)
        .expect("b0")
        .start_thread_snapshot_run(Arc::clone(&control));
    // Spawn before the assertions so a RED (false refusal) cannot hang Db::drop.
    let reader = snapshot_thread::spawn(vec![v], Arc::clone(&control), None).expect("spawn");
    assert_eq!(
        control.orphan_refusals(),
        0,
        "another owner's clone of the same run must not refuse this owner (M1-2)"
    );
    assert_eq!(
        view::open_count_for_run(store_b.owner(), run.id()),
        1,
        "B attached its own clone to the same run"
    );
    assert_eq!(
        view::run_open(run.id()),
        2,
        "A's foreign clone and B's clone are both open"
    );

    control.request_abort();
    view::abort_all();
    reader.stop();
    let _ = reader.join();
    store_b.db(0).expect("b0").end_thread_snapshot();
    let _ = handle.wait();
    drop(store_a);
    drop(store_b);
    assert_eq!(view::open_count(), 0, "every clone is closed");
    cleanup(&path);
}

/// M1(b): a pre-spawn refusal leaves a `thread_snapshot` whose reader does not
/// exist. `Db::drop` -> `abort_and_wait` must behave like
/// `abort_without_reader` when `!spawned`, or the drop waits on a `scan_done`
/// no reader will ever set.
///
/// RED: remove the `!spawned` branch and this test hangs; nextest's 8-minute
/// terminate is the deadline.
#[cfg_attr(miri, ignore = "native drop-liveness shape; no Miri-specific state")]
#[test]
fn thread_prespawn_refusal_drop_does_not_hang() {
    let _bound = WaitBound::new();
    let (mut store, _run1) = build_orphan("prespawn-refusal", miri_hash_fields(), 20_000);
    let owner = store.owner();
    let (control, handle, path) = control_and_writer("prespawn-refusal2");
    let _run = control.attach_run(view::new_run());
    let v = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot_run(Arc::clone(&control));
    // The orphan guard refuses before the bump: nothing to attach, the control
    // is aborted, and the reader is deliberately never spawned.
    assert_eq!(
        control.orphan_refusals(),
        1,
        "precondition: the pre-spawn refusal fired"
    );
    assert!(control.is_aborted(), "precondition: the control is aborted");
    assert_eq!(
        view::open_count_for(owner),
        0,
        "precondition: the refusal aborted the orphan clone"
    );
    let _ = v;
    // The drop must return: `abort_and_wait` sees `!spawned` and sets
    // `scan_done` instead of waiting for a reader.
    drop(store);
    let _ = handle.wait();
    cleanup(&path);
    assert_eq!(view::open_count(), 0, "every clone is closed");
}

/// M1-5 belt-refusal shape: a reused `Run` start is refused by the M1-3 belt
/// before anything attaches or the reader spawns. The executor HSET then sees
/// an aborted control and takes `make_value_writable`'s abort path. This test
/// proves the **belt refusal**, not a live-claim HSET; the live-claim residual
/// is `miri_two_thread_rclone_bypassed_belt_hset_under_claim` (M3(b)).
#[test]
fn miri_two_thread_rclone_reused_run_belt_refuses() {
    let _bound = WaitBound::new();
    let (mut store, run1_id) = build_orphan("rclone-reused-run", miri_hash_fields(), 20_000);
    let (control, handle, path) = control_and_writer("rclone-reused-run2");
    let _run = control.attach_run(view::new_run());
    control.force_guard_run_id(run1_id);
    let v = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot_run(Arc::clone(&control));
    let reader = snapshot_thread::spawn(vec![v], Arc::clone(&control), None).expect("spawn");
    assert_eq!(
        control.orphan_refusals(),
        1,
        "the M1-3 belt fires on the reused-run start"
    );
    assert!(
        control.is_aborted(),
        "the belt aborts the control before the HSET"
    );
    assert!(
        !Db::entry_is_marked(store.db(0).expect("db0").keys.get(b"h").expect("h")),
        "the belt unmarks the orphan before the HSET"
    );

    // The HSET sees the aborted control, so `make_value_writable` aborts and
    // waits for the reader instead of detaching under its claim (P2d).
    {
        let mut w = store
            .db(0)
            .expect("db0")
            .hash_write(b"h")
            .expect("hash")
            .expect("present");
        w.set(b"f0", b"new", -1, false);
    }

    let end = deadline();
    while !reader.is_scan_done() {
        assert!(Instant::now() < end, "the aborted reader never finished");
        std::thread::yield_now();
    }
    reader.stop();
    let _ = reader.join();
    store.db(0).expect("db0").end_thread_snapshot();
    let _ = handle.wait();
    assert_eq!(
        view::open_count_for(store.owner()),
        0,
        "the belt aborts every clone of the owner"
    );
    drop(store);
    cleanup(&path);
}

/// M3(b), the real Opus P2d residual: the M1 guard **and** the `attach_large`
/// belt are bypassed by the test scaffold, leaving `h` marked-but-unvisited
/// under run 2. The reader claims `h` and is held in the over-cap gate (the
/// test owns the slot) **while still holding the claim**, then the executor
/// HSETs `h`. The write-site backstop unmarks/unfreezes the table, and the
/// HSET then takes `record_for_write` -> `wait_claim` under the live claim.
///
/// Asserts: the claim was seen, `claim_waits` rose, both threads finish OK, the
/// dump has `h` once and equals the pre-image. Runs in debug and release, natively
/// and under Miri SB/TB; no UB is acceptable.
#[test]
fn miri_two_thread_rclone_bypassed_belt_hset_under_claim() {
    let _bound = WaitBound::new();
    let (mut store, _run1) = build_orphan("bypassed-belt", miri_hash_fields(), 20_000);
    let owner = store.owner();
    let want = hash_preimage(store.db(0).expect("db0"), b"h");

    // A clone-capable writer whose over-cap slot this test can hold, plus a
    // tiny `clone_max` so the large hash takes the gate-checked large path
    // (the default `clone_max` would take the small path, which never parks).
    let path = scratch_path("bypassed-belt-run2");
    let (sink, handle) = rdb_writer(&path);
    let hard_wait = sink
        .hard_wait_handle()
        .expect("the rdb writer has an over-cap handle");
    let control = snapshot_thread::ThreadControl::with_clone_max(sink, 4 * 1024);
    let run2 = control.attach_run(view::new_run());
    let v = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot_run_bypassing_belt(Arc::clone(&control));
    let epoch = store.db(0).expect("db0").active_epoch();
    {
        let entry = store.db(0).expect("db0").keys.get(b"h").expect("h");
        assert!(
            Db::entry_is_marked(entry),
            "precondition: the bypassed attach left h marked"
        );
        assert!(
            entry.version() < epoch,
            "precondition: h is unvisited under run 2"
        );
    }
    assert_eq!(
        view::open_count_for(owner),
        1,
        "precondition: run 1's orphan clone is the only open one"
    );
    assert_eq!(
        view::run_open(run2.id()),
        0,
        "precondition: the bypassed attach attached nothing to run 2"
    );

    // Hold the one over-cap slot. The reader claims h, then needs the slot for
    // the large record and parks holding the claim.
    let held = match hard_wait.try_acquire_slot() {
        Acquire::Got(slot) => slot,
        Acquire::Busy => panic!("precondition: the over-cap slot is free (Busy)"),
        Acquire::Failed => panic!("precondition: the over-cap slot is free (Failed)"),
    };
    let reader = snapshot_thread::spawn(vec![v], Arc::clone(&control), None).expect("spawn");
    let end = deadline();
    loop {
        if store
            .db(0)
            .expect("db0")
            .keys
            .get(b"h")
            .expect("h")
            .is_claimed()
        {
            break;
        }
        assert!(Instant::now() < end, "the reader never claimed h");
        std::thread::yield_now();
    }
    assert!(
        store
            .db(0)
            .expect("db0")
            .keys
            .get(b"h")
            .expect("h")
            .is_claimed(),
        "precondition: the reader holds h's claim while the executor HSETs it"
    );
    let claim_waits0 = control.claim_waits();

    // Release the slot only once the HSET is provably inside `wait_claim`.
    let release_control = Arc::clone(&control);
    let releaser = std::thread::spawn(move || {
        let end = Instant::now() + std::time::Duration::from_secs(bound_secs());
        while release_control.claim_waits() == claim_waits0 {
            assert!(
                Instant::now() < end,
                "the HSET never entered wait_claim under the live reader claim"
            );
            std::thread::yield_now();
        }
        drop(held);
    });
    {
        let mut w = store
            .db(0)
            .expect("db0")
            .hash_write(b"h")
            .expect("hash")
            .expect("present");
        w.set(b"f0", b"new", -1, false);
    }
    releaser.join().expect("releaser thread");
    assert!(
        control.claim_waits() > claim_waits0,
        "the HSET must take the claim-wait path under the reader's live claim"
    );

    let end = deadline();
    while !reader.is_scan_done() {
        assert!(Instant::now() < end, "the reader never finished");
        store.snapshot_pump(Instant::now() + Duration::from_millis(5));
        std::thread::yield_now();
    }
    for _ in 0..50 {
        store.snapshot_pump(Instant::now() + Duration::from_millis(5));
    }
    store.db(0).expect("db0").end_thread_snapshot();
    reader.stop();
    reader
        .join()
        .expect("the reader finishes OK under the claim (no UB)");
    handle.wait().expect("the writer commits");
    assert_eq!(view::open_count_for(owner), 0, "every clone is closed");
    let dump = std::fs::read(&path).expect("dump");
    assert_one_record(&dump, 0, b"h", &want);
    drop(store);
    wait_charges_zero(run2);
    cleanup(&path);
}

// ---------------------------------------------------------------------------------------
// T4: the C5 deadlock shapes (map §E). The reader is parked behind H's clone
// while holding an over-cap slot / db1's `e` claim; only an executor pump can
// seal H, so each shape must park the named executor site and then complete.
// ---------------------------------------------------------------------------------------

#[derive(Clone, Copy, Debug)]
enum C5Shape {
    /// The reader holds `e`'s claim; `EXPIRE e` waits in `wait_claim`.
    Claim,
    /// The reader holds the over-cap slot; `SET t` + `DEL t` retires a `done`
    /// entry and the executor waits in `wait_below_limit`.
    Limit,
    /// The reader holds the slot; `EXPIRE x` in db2 takes the executor's
    /// over-cap gate loop.
    ExecutorOverCap,
}

struct C5Params {
    fields: usize,
    h_value: usize,
    s_over: usize,
    e_len: usize,
    x_len: usize,
    hard_cap: usize,
    writer_limit: usize,
    retire_limit: usize,
}

fn c5_params(big: bool) -> C5Params {
    if cfg!(miri) {
        // Scaled down but the shape is identical: clone_max is clamped to the
        // 4 KiB hard cap, so `s_over`/`e`/`x` take the same paths.
        C5Params {
            fields: 4,
            h_value: 20_000,
            s_over: 8 * 1024,
            e_len: 8 * 1024,
            x_len: 8 * 1024,
            hard_cap: 4 * 1024,
            writer_limit: 64 * 1024,
            retire_limit: 4 * 1024,
        }
    } else {
        C5Params {
            fields: 3000,
            // ~4 MiB native; ~100 MiB for the ignored variants.
            h_value: if big { 34_952 } else { 1_400 },
            s_over: 300 * 1024,
            e_len: 100 * 1024,
            x_len: 300 * 1024,
            hard_cap: 256 * 1024,
            writer_limit: 8 << 20,
            retire_limit: 64 * 1024,
        }
    }
}

fn c5_site(shape: C5Shape) -> &'static str {
    match shape {
        C5Shape::Claim => "wait_claim",
        C5Shape::Limit => "wait_below_limit",
        C5Shape::ExecutorOverCap => "exec_gate",
    }
}

/// Runs one C5 shape. Rules 1-4 of map §E: assert the parked state before the
/// triggering op, assert the exact site parked after it, complete the save, and
/// check H's decoded fields against the pre-image.
fn c5_run(shape: C5Shape, big: bool) -> Duration {
    let _bound = WaitBound::new();
    let p = c5_params(big);
    let path = scratch_path(&format!(
        "c5-{shape:?}-{}",
        if big { "100mb" } else { "4m" }
    ));
    let (sink, handle) =
        writer_rdb_thread_capped(&path, p.writer_limit, p.hard_cap, empty_counts(), None)
            .expect("rdb thread writer");
    let control = snapshot_thread::ThreadControl::with_limit(sink, p.retire_limit);
    control.attach_run(view::new_run());
    let run_id = control.run().expect("run bound").id();
    let mut store = KvStore::new();
    make_hash(store.db(0).expect("db0"), b"h", p.fields, p.h_value);
    store
        .db(0)
        .expect("db0")
        .set(b"s_over", &vec![b'o'; p.s_over], None);
    store
        .db(1)
        .expect("db1")
        .set(b"e", &vec![b'e'; p.e_len], None);
    let with_db2 = matches!(shape, C5Shape::ExecutorOverCap);
    if with_db2 {
        store
            .db(2)
            .expect("db2")
            .set(b"x", &vec![b'x'; p.x_len], None);
    }
    let want_h = hash_preimage(store.db(0).expect("db0"), b"h");

    let v0 = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot_run(Arc::clone(&control));
    let v1 = store
        .db(1)
        .expect("db1")
        .start_thread_snapshot_run(Arc::clone(&control));
    if with_db2 {
        // Started so `EXPIRE x` sees an unvisited value under a snapshot, but
        // never scanned: the reader's views are db0 and db1 only.
        let _v2 = store
            .db(2)
            .expect("db2")
            .start_thread_snapshot_run(Arc::clone(&control));
    }
    // Rule 1(a): H is the only clone and nothing has pumped it.
    assert_eq!(view::run_open(run_id), 1, "{shape:?}: only H is attached");
    let h_ptr = store
        .db(0)
        .expect("db0")
        .keys
        .get(b"h")
        .expect("h")
        .value_ptr()
        .as_ptr() as *const encodings::hashtable::Hashtable;
    assert!(
        !view::debug_table_copy_started(h_ptr),
        "{shape:?}: nothing may have pumped H before the op"
    );

    let reader = snapshot_thread::spawn(vec![v0, v1], Arc::clone(&control), None).expect("spawn");

    // Rule 1(b)(c): the writer is parked on H and the reader has claimed `e`
    // and parked on the over-cap gate at least three times.
    let park0 = handle.test_gate_parks();
    let end = deadline();
    loop {
        let claimed = store
            .db(1)
            .expect("db1")
            .keys
            .get(b"e")
            .expect("e")
            .is_claimed();
        let parks = handle.test_gate_parks().saturating_sub(park0);
        if claimed && parks >= 3 && handle.test_clone_writes() == 1 && handle.test_clone_parks() > 0
        {
            break;
        }
        assert!(
            Instant::now() < end,
            "{shape:?}: the reader never parked behind H (claimed={claimed}, gate park delta={parks}, \
             clone_writes={}, clone_parks={})",
            handle.test_clone_writes(),
            handle.test_clone_parks()
        );
        std::thread::yield_now();
    }
    // Rule 1(a)(d): still nothing pumped H, and no save/pump call ran.
    assert!(
        !view::debug_table_copy_started(h_ptr),
        "{shape:?}: a pump ran between setup and the op"
    );
    assert_eq!(view::run_open(run_id), 1);

    let claim_waits0 = control.claim_waits();
    let claim_parks0 = control.claim_wait_parks();
    let limit_parks0 = control.limit_wait_parks();
    let exec_parks0 = control.exec_gate_parks();

    let started = Instant::now();
    match shape {
        C5Shape::Claim => {
            assert!(
                store
                    .db(1)
                    .expect("db1")
                    .set_expire(b"e", Some(4_000_000_000_000)),
                "the claim-shape EXPIRE returns"
            );
        }
        C5Shape::Limit => {
            store
                .db(1)
                .expect("db1")
                .set(b"t", &vec![b't'; 70 * 1024], None);
            assert!(
                store.db(1).expect("db1").delete(b"t"),
                "the limit-shape DEL returns"
            );
        }
        C5Shape::ExecutorOverCap => {
            assert!(
                store
                    .db(2)
                    .expect("db2")
                    .set_expire(b"x", Some(4_000_000_000_000)),
                "the executor over-cap EXPIRE returns"
            );
        }
    }

    // Rule 2: the exact site was parked and no deadline fired.
    assert_eq!(
        control.deadline_hit(),
        None,
        "{shape:?}: the executor wait hit its test deadline; the {} pump is the guard",
        c5_site(shape)
    );
    match shape {
        C5Shape::Claim => {
            assert!(
                control.claim_waits() > claim_waits0,
                "the claim shape must enter wait_claim"
            );
            assert!(
                control.claim_wait_parks() > claim_parks0,
                "the claim shape must park in wait_claim"
            );
        }
        C5Shape::Limit => assert!(
            control.limit_wait_parks() > limit_parks0,
            "the limit shape must park in wait_below_limit"
        ),
        C5Shape::ExecutorOverCap => assert!(
            control.exec_gate_parks() > exec_parks0,
            "the over-cap shape must park in the executor gate loop"
        ),
    }

    let run = control.run().expect("run bound");
    drive_to_completion(&mut store, run, &reader);
    end_all(&mut store, if with_db2 { &[0, 1, 2] } else { &[0, 1] });
    reader.stop();
    reader.join().expect("reader join");
    handle.wait().expect("writer commits");
    let elapsed = started.elapsed();

    let dump = std::fs::read(&path).expect("dump");
    assert_one_record(&dump, 0, b"h", &want_h);
    drop(store);
    wait_charges_zero(control.run().expect("run bound"));
    cleanup(&path);
    elapsed
}

#[cfg_attr(
    miri,
    ignore = "native C5 shape; Miri uses miri_two_thread_rclone_wait_claim_pumps"
)]
#[test]
fn thread_c5_claim_shape() {
    c5_run(C5Shape::Claim, false);
}

#[cfg_attr(
    miri,
    ignore = "native C5 shape; the scaled Miri target is miri_two_thread_rclone_wait_claim_pumps"
)]
#[test]
fn thread_c5_limit_shape() {
    c5_run(C5Shape::Limit, false);
}

#[cfg_attr(
    miri,
    ignore = "native C5 shape; the Miri coverage is miri_two_thread_rclone_wait_claim_pumps"
)]
#[test]
fn thread_c5_executor_over_cap_shape() {
    c5_run(C5Shape::ExecutorOverCap, false);
}

#[ignore = "100 MiB G14/C5 timing cell; run explicitly in release with no other heavy job"]
#[test]
fn thread_c5_claim_shape_100mb() {
    // L8: the `< 1 s` cells are a release-only timing gate; a deliberate
    // debug `--run-ignored` run must skip, not fail on debug speed.
    if cfg!(debug_assertions) {
        eprintln!("C5 claim 100 MB: skipped (release-only timing gate)");
        return;
    }
    let elapsed = c5_run(C5Shape::Claim, true);
    eprintln!("C5 claim 100 MB: {elapsed:?}");
    assert!(
        elapsed < Duration::from_secs(1),
        "C5 claim 100 MB must finish in < 1 s, took {elapsed:?}"
    );
}

#[ignore = "100 MiB G14/C5 timing cell; run explicitly in release with no other heavy job"]
#[test]
fn thread_c5_limit_shape_100mb() {
    if cfg!(debug_assertions) {
        eprintln!("C5 limit 100 MB: skipped (release-only timing gate)");
        return;
    }
    let elapsed = c5_run(C5Shape::Limit, true);
    eprintln!("C5 limit 100 MB: {elapsed:?}");
    assert!(
        elapsed < Duration::from_secs(1),
        "C5 limit 100 MB must finish in < 1 s, took {elapsed:?}"
    );
}

#[ignore = "100 MiB G14/C5 timing cell; run explicitly in release with no other heavy job"]
#[test]
fn thread_c5_executor_over_cap_shape_100mb() {
    if cfg!(debug_assertions) {
        eprintln!("C5 executor over-cap 100 MB: skipped (release-only timing gate)");
        return;
    }
    let elapsed = c5_run(C5Shape::ExecutorOverCap, true);
    eprintln!("C5 executor over-cap 100 MB: {elapsed:?}");
    assert!(
        elapsed < Duration::from_secs(1),
        "C5 executor over-cap 100 MB must finish in < 1 s, took {elapsed:?}"
    );
}

/// T5: `abort_thread_snapshot` aborts every clone before `abort_and_wait`, so
/// FLUSHALL returns promptly, `abort_wait_saw_open == 0`, and the next BGSAVE
/// works.
#[cfg_attr(
    miri,
    ignore = "native T5 shape; the Miri target is miri_two_thread_rclone_flush_with_reader_parked"
)]
#[test]
fn thread_flush_with_reader_parked_behind_head_clone() {
    let _bound = WaitBound::new();
    let p = c5_params(false);
    let path = scratch_path("flush-reader-parked");
    let (sink, handle) =
        writer_rdb_thread_capped(&path, p.writer_limit, p.hard_cap, empty_counts(), None)
            .expect("rdb thread writer");
    let control = snapshot_thread::ThreadControl::with_limit(sink, p.retire_limit);
    control.attach_run(view::new_run());
    let mut store = KvStore::new();
    make_hash(store.db(0).expect("db0"), b"h", p.fields, p.h_value);
    store
        .db(0)
        .expect("db0")
        .set(b"s_over", &vec![b'o'; p.s_over], None);
    store
        .db(1)
        .expect("db1")
        .set(b"e", &vec![b'e'; p.e_len], None);
    let v0 = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot_run(Arc::clone(&control));
    let v1 = store
        .db(1)
        .expect("db1")
        .start_thread_snapshot_run(Arc::clone(&control));
    let reader = snapshot_thread::spawn(vec![v0, v1], Arc::clone(&control), None).expect("spawn");
    let end = deadline();
    while !store
        .db(1)
        .expect("db1")
        .keys
        .get(b"e")
        .expect("e")
        .is_claimed()
    {
        assert!(Instant::now() < end, "the reader never claimed e");
        std::thread::yield_now();
    }

    let started = Instant::now();
    store.db(0).expect("db0").flush();
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_secs(1),
        "FLUSHALL with the reader parked behind H took {elapsed:?}"
    );
    assert_eq!(
        control.abort_wait_saw_open(),
        0,
        "abort_all must run before abort_and_wait (T5)"
    );
    reader.stop();
    let _ = reader.join();
    store.db(1).expect("db1").end_thread_snapshot();
    let _ = handle.wait();
    cleanup(&path);

    // The next BGSAVE works.
    let (control2, handle2, path2) = control_and_writer("flush-reader-parked-next");
    let run2 = control2.attach_run(view::new_run());
    make_hash(store.db(0).expect("db0"), b"h", p.fields, p.h_value);
    let want = hash_preimage(store.db(0).expect("db0"), b"h");
    let v = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot_run(Arc::clone(&control2));
    let reader2 = snapshot_thread::spawn(vec![v], Arc::clone(&control2), None).expect("spawn");
    drive_to_completion(&mut store, run2, &reader2);
    end_all(&mut store, &[0]);
    reader2.stop();
    reader2.join().expect("next reader join");
    handle2.wait().expect("next writer commits");
    let dump = std::fs::read(&path2).expect("dump");
    assert_one_record(&dump, 0, b"h", &want);
    drop(store);
    wait_charges_zero(run2);
    cleanup(&path2);
}

/// Miri T4: the claim shape, scaled. Asserts liveness and the site counters; no
/// wall-clock assertion.
#[test]
fn miri_two_thread_rclone_wait_claim_pumps() {
    c5_run(C5Shape::Claim, false);
}

/// Miri T5: flush with the reader parked behind H, scaled. Asserts
/// `abort_wait_saw_open == 0` and liveness; no timing.
#[test]
fn miri_two_thread_rclone_flush_with_reader_parked() {
    let _bound = WaitBound::new();
    let p = c5_params(false);
    let path = scratch_path("miri-flush-reader-parked");
    let (sink, handle) =
        writer_rdb_thread_capped(&path, p.writer_limit, p.hard_cap, empty_counts(), None)
            .expect("rdb thread writer");
    let control = snapshot_thread::ThreadControl::with_limit(sink, p.retire_limit);
    control.attach_run(view::new_run());
    let mut store = KvStore::new();
    make_hash(store.db(0).expect("db0"), b"h", p.fields, p.h_value);
    store
        .db(0)
        .expect("db0")
        .set(b"s_over", &vec![b'o'; p.s_over], None);
    store
        .db(1)
        .expect("db1")
        .set(b"e", &vec![b'e'; p.e_len], None);
    let v0 = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot_run(Arc::clone(&control));
    let v1 = store
        .db(1)
        .expect("db1")
        .start_thread_snapshot_run(Arc::clone(&control));
    let reader = snapshot_thread::spawn(vec![v0, v1], Arc::clone(&control), None).expect("spawn");
    let end = deadline();
    while !store
        .db(1)
        .expect("db1")
        .keys
        .get(b"e")
        .expect("e")
        .is_claimed()
    {
        assert!(Instant::now() < end, "the reader never claimed e");
        std::thread::yield_now();
    }
    store.db(0).expect("db0").flush();
    assert_eq!(
        control.abort_wait_saw_open(),
        0,
        "abort_all must run before abort_and_wait (T5)"
    );
    reader.stop();
    let _ = reader.join();
    store.db(1).expect("db1").end_thread_snapshot();
    let _ = handle.wait();
    drop(store);
    cleanup(&path);
}

/// Q6/M1(a): dropping a scratch `Db` that holds its **own** thread snapshot
/// must not abort another store's live clone. `Db::drop` calls
/// `abort_thread_snapshot_only`; with the public `abort_thread_snapshot`
/// (which abort_alls thread-wide) the other store's clone closes.
///
/// Guard: the `abort_thread_snapshot_only` call in `Db::drop`.
#[cfg_attr(miri, ignore = "native two-store drop shape; no Miri-specific state")]
#[test]
fn thread_drop_scratch_snapshot_keeps_other_store_clone() {
    let _bound = WaitBound::new();
    let (control_a, handle_a, path_a) = control_and_writer("drop-scratch-a");
    let run_a = control_a.attach_run(view::new_run());
    let mut store_a = KvStore::new();
    make_hash(store_a.db(0).expect("a0"), b"h", miri_hash_fields(), 20_000);
    let va = store_a
        .db(0)
        .expect("a0")
        .start_thread_snapshot_run(Arc::clone(&control_a));
    let reader_a = snapshot_thread::spawn(vec![va], Arc::clone(&control_a), None).expect("spawn A");
    assert!(
        view::run_open(run_a.id()) >= 1,
        "precondition: A's clone is open"
    );

    // Store B is the scratch store: its Db0 has its own thread snapshot and no
    // clones. Stop its reader first so `Db::drop` only has to end the snapshot.
    let (control_b, handle_b, path_b) = control_and_writer("drop-scratch-b");
    control_b.attach_run(view::new_run());
    let mut store_b = KvStore::new();
    let vb = store_b
        .db(0)
        .expect("b0")
        .start_thread_snapshot(Arc::clone(&control_b));
    let reader_b = snapshot_thread::spawn(vec![vb], Arc::clone(&control_b), None).expect("spawn B");
    reader_b.stop();
    reader_b.join().expect("B reader join");

    drop(store_b);
    assert!(
        view::run_open(run_a.id()) >= 1,
        "dropping a scratch Db with its own thread snapshot must not abort \
         another store's clone (Db::drop uses abort_thread_snapshot_only)"
    );

    control_a.request_abort();
    view::abort_all();
    reader_a.stop();
    let _ = reader_a.join();
    store_a.db(0).expect("a0").end_thread_snapshot();
    let _ = handle_a.wait();
    drop(store_a);
    drop(handle_b);
    cleanup(&path_a);
    cleanup(&path_b);
    assert_eq!(view::open_count(), 0, "every clone is closed");
}

/// M6: `thread::Builder::spawn` fails after `spawned = true`. The control must
/// be closed (like a pre-spawn refusal) so `Db::drop` cannot wait for a reader
/// that never started. The drop runs on a helper thread under a bounded
/// channel deadline so the RED is a reported timeout, not a CI stall.
///
/// Guard: the `abort_without_reader` call on the failed-spawn path in `spawn`.
/// RED: remove it and this test panics after 60 s ("Db::drop hung").
#[cfg_attr(
    miri,
    ignore = "native spawn-failure drop shape; no Miri-specific state"
)]
#[test]
fn thread_spawn_failure_drop_does_not_hang() {
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let _bound = WaitBound::new();
        let (control, handle, path) = control_and_writer("spawn-failure");
        let _run = control.attach_run(view::new_run());
        let mut store = KvStore::new();
        make_hash(store.db(0).expect("db0"), b"h", miri_hash_fields(), 20_000);
        let owner = store.owner();
        let v = store
            .db(0)
            .expect("db0")
            .start_thread_snapshot_run(Arc::clone(&control));
        assert_eq!(
            view::open_count_for(owner),
            1,
            "precondition: the attach bound one clone"
        );
        snapshot_thread::fail_next_spawn();
        let _err = match snapshot_thread::spawn(vec![v], Arc::clone(&control), None) {
            Ok(_) => panic!("the injected spawn must fail"),
            Err(err) => err,
        };
        assert!(
            control.is_scan_done(),
            "a failed spawn must close the control before returning (M6)"
        );
        // L1: `spawn` aborts this control's run on the Err path, so the attached
        // clone is closed and unmarked before the drop. Without it
        // `open_count_for(owner)` is 1 here (the RED).
        assert_eq!(
            view::open_count_for(owner),
            0,
            "a failed spawn must abort its own run's clone (L1)"
        );
        assert!(
            !Db::entry_is_marked(store.db(0).expect("db0").keys.get(b"h").expect("h")),
            "a failed spawn must leave nothing marked (L1)"
        );
        // The RED hangs here (abort_and_wait waits for a reader that never ran).
        drop(store);
        let _ = handle.wait();
        cleanup(&path);
        let open_after = view::open_count_for(owner);
        let backstop = control.marked_unvisited_backstop();
        tx.send((open_after, backstop))
            .expect("report the drop result");
    });
    match rx.recv_timeout(Duration::from_secs(60)) {
        Ok((open_after, backstop)) => {
            assert_eq!(
                open_after, 0,
                "Db::drop after a failed spawn must abort its own run's clone (M7)"
            );
            assert_eq!(
                backstop, 0,
                "the drop must not take a marked-unvisited backstop (the L1 \
                 abort_without_reader left nothing marked)"
            );
        }
        Err(_) => panic!(
            "Db::drop hung after a failed thread spawn; the failed-spawn \
             abort_without_reader is the guard"
        ),
    }
}

/// M7: dropping a Db mid-save must abort **only its own** run's clones. Store A
/// is mid-save with an attached table; store B has its own live clone. Dropping
/// A's Db closes A's run (`run_open == 0`) and nothing of A was marked/refused,
/// while B's clone stays open (Q6).
///
/// Guard: the `view::abort_run(run.id())` in `abort_thread_snapshot_only`.
/// RED: remove it and `run_open(run_a) == 0` fails (A's clone is still open).
#[cfg_attr(miri, ignore = "native two-store drop shape; no Miri-specific state")]
#[test]
fn thread_drop_mid_save_aborts_own_run_only() {
    let _bound = WaitBound::new();
    let (control_a, handle_a, path_a) = control_and_writer("drop-mid-save-a");
    let run_a = control_a.attach_run(view::new_run());
    let mut store_a = KvStore::new();
    make_hash(store_a.db(0).expect("a0"), b"h", miri_hash_fields(), 20_000);
    let v_a = store_a
        .db(0)
        .expect("a0")
        .start_thread_snapshot_run(Arc::clone(&control_a));
    let reader_a =
        snapshot_thread::spawn(vec![v_a], Arc::clone(&control_a), None).expect("spawn A");
    assert!(
        view::run_open(run_a.id()) >= 1,
        "precondition: A's clone is open mid-save"
    );

    let (control_b, handle_b, path_b) = control_and_writer("drop-mid-save-b");
    let run_b = control_b.attach_run(view::new_run());
    let mut store_b = KvStore::new();
    make_hash(store_b.db(0).expect("b0"), b"h", miri_hash_fields(), 20_000);
    let v_b = store_b
        .db(0)
        .expect("b0")
        .start_thread_snapshot_run(Arc::clone(&control_b));
    let reader_b =
        snapshot_thread::spawn(vec![v_b], Arc::clone(&control_b), None).expect("spawn B");
    assert!(
        view::run_open(run_b.id()) >= 1,
        "precondition: B's clone is open"
    );

    drop(store_a);
    reader_a.stop();
    let _ = reader_a.join();
    assert_eq!(
        view::run_open(run_a.id()),
        0,
        "dropping A's Db mid-save must abort A's run's clones (M7)"
    );
    // L2: `abort_thread_snapshot_only` aborts its run BEFORE `abort_and_wait`,
    // so neither wait loop is entered with a clone of its own run open. RED:
    // moving `abort_run` back after the wait sets this to 1.
    assert_eq!(
        control_a.abort_wait_saw_own_open(),
        0,
        "the drop path must never wait with a clone of its own run open (L2/T5)"
    );
    assert_eq!(
        control_a.marked_unvisited_backstop(),
        0,
        "nothing of A may be marked/refused by the drop"
    );
    assert!(
        view::run_open(run_b.id()) >= 1,
        "dropping A's Db must not abort B's live clone (Q6)"
    );

    control_b.request_abort();
    reader_b.stop();
    let _ = reader_b.join();
    drop(store_b);
    let _ = handle_b.wait();
    let _ = handle_a.wait();
    cleanup(&path_a);
    cleanup(&path_b);
    assert_eq!(view::open_count(), 0, "every clone is closed");
}

/// L10: a non-clone-capable sink (KSS) with **no bound `Run`** must behave
/// exactly like `start_thread_snapshot` and never panic. Before the fix,
/// `start_thread_snapshot_run` read `guard_run_id().expect(...)` first.
#[cfg_attr(
    miri,
    ignore = "native KSS shape; the Miri targets are the scaled rclone tests"
)]
#[test]
fn thread_kss_sink_without_run_does_not_panic() {
    let _bound = WaitBound::new();
    let path = scratch_path("kss-no-run");
    let (sink, handle) =
        writer_kss_thread_capped(&path, 8 << 20, 512 << 20, None).expect("kss writer");
    let control = snapshot_thread::ThreadControl::new(sink);
    assert!(
        control.run().is_none(),
        "precondition: no Run was bound with attach_run"
    );
    let mut store = KvStore::new();
    make_hash(store.db(0).expect("db0"), b"h", 900, 96);
    // L10: must not panic on the missing run.
    let view = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot_run(Arc::clone(&control));
    assert!(!control.supports_clones(), "KSS cannot stream clones");
    assert_eq!(view::open_count(), 0, "KSS must never attach");
    let reader = snapshot_thread::spawn(vec![view], Arc::clone(&control), None).expect("spawn");
    let end = deadline();
    while !reader.is_scan_done() {
        assert!(Instant::now() < end, "the KSS scan never finished");
        store.snapshot_pump(Instant::now() + Duration::from_millis(5));
        std::thread::yield_now();
    }
    store.db(0).expect("db0").end_thread_snapshot();
    reader.stop();
    reader.join().expect("reader join");
    handle.wait().expect("writer commits");
    drop(store);
    cleanup(&path);
}

// ---------------------------------------------------------------------------------------
// Fix round 2 (H1 closure): P2 (A4 pre-bump refusal), P1a/P1b (the belt at any
// size) and L5 (release refusal with no bound run). Each is cut from the final
// code head as a RED in the fix2 report. These tests are NOT the Opus probes;
// they are the committed regression coverage.
// ---------------------------------------------------------------------------------------

/// P2 (H1-b): a control reused after its own reader finished the scan with the
/// clone still open (the tail), then started again. The A4 critical section now
/// opens **before** the bump and refuses (`spawned()`): it aborts this control's
/// run (`abort_run`, owner-scoped), logs, counts one orphan refusal, aborts the
/// control, and starts an unattached snapshot. The table is not left marked
/// below the new epoch, and the following DEL takes no backstop.
///
/// RED: move the `spawned() || is_aborted() || sink.failed()` check back after
/// the bump (the old order) -> `h` is `marked && version < epoch` (P2's state)
/// and the DEL's backstop counter rises.
#[cfg_attr(
    miri,
    ignore = "native P2 tail shape; the A4 refusal is pinned in debug and release"
)]
#[test]
fn reused_control_refused_before_bump() {
    let _bound = WaitBound::new();
    let (control, handle, path) = control_and_writer("reused-control-before-bump");
    let run = control.attach_run(view::new_run());
    let mut store = KvStore::new();
    make_hash(store.db(0).expect("db0"), b"h", miri_hash_fields(), 20_000);
    let v0 = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot_run(Arc::clone(&control));
    let reader = snapshot_thread::spawn(vec![v0], Arc::clone(&control), None).expect("spawn");
    let end = deadline();
    while !reader.is_scan_done() {
        assert!(Instant::now() < end, "the first scan never finished");
        std::thread::yield_now();
    }
    assert_eq!(
        view::run_open(run.id()),
        1,
        "precondition: the tail keeps h's clone open"
    );
    store.db(0).expect("db0").end_thread_snapshot();

    // Reuse the same control (its reader is spawned). The A4 critical section
    // must refuse before the bump.
    let _v1 = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot_run(Arc::clone(&control));
    let (marked, version, epoch) = {
        let d = store.db(0).expect("db0");
        let e = d.keys.get(b"h").expect("h");
        (Db::entry_is_marked(e), e.version(), d.active_epoch())
    };
    assert_eq!(
        control.orphan_refusals(),
        1,
        "the A4 pre-bump refusal must count exactly one orphan refusal (P2)"
    );
    assert!(control.is_aborted(), "the refusal aborts the control (P2)");
    assert_eq!(
        view::run_open(run.id()),
        0,
        "the refusal aborts this control's run (P2)"
    );
    assert!(
        !(marked && version < epoch),
        "reusing a spawned control must not leave h marked and unvisited (P2)"
    );
    assert!(!marked, "nothing stays marked after the A4 refusal (P2)");

    // The following DEL must take no backstop: the table is not marked.
    let backstop_before = control.marked_unvisited_backstop();
    assert!(store.db(0).expect("db0").delete(b"h"));
    assert_eq!(
        control.marked_unvisited_backstop(),
        backstop_before,
        "the DEL after the A4 refusal must take no marked-unvisited backstop (P2)"
    );

    reader.stop();
    let _ = reader.join();
    store.db(0).expect("db0").end_thread_snapshot();
    let _ = handle.wait();
    drop(store);
    cleanup(&path);
    assert_eq!(view::open_count(), 0, "every clone is closed");
}

#[cfg(not(miri))]
#[derive(Clone, Copy, PartialEq, Eq)]
enum MoveShrink {
    /// P1b: no shrink; the belt's normal path (no scaffold).
    None,
    /// P1a: shrink the attached table in the source, then MOVE it (small).
    Source,
    /// The `note_large` route: MOVE the large table, then shrink it in the
    /// destination before the destination's bump.
    Destination,
}

/// One same-run cross-Db MOVE of an attached `h`, then db1's bump. The belt must
/// refuse (marked AND `version < epoch`) at any size and leave nothing marked.
#[cfg(not(miri))]
fn same_run_move_refused(tag: &str, shrink: MoveShrink) {
    let _bound = WaitBound::new();
    let (control, handle, path) = control_and_writer(tag);
    let run = control.attach_run(view::new_run());
    let mut store = KvStore::new();
    make_hash(store.db(0).expect("db0"), b"h", 900, 96);
    let owner = store.owner();
    let v0 = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot_run(Arc::clone(&control));
    assert_eq!(
        view::run_open(run.id()),
        1,
        "precondition: h is attached in db0"
    );
    let shrink_table = |store: &mut KvStore, db: u32| {
        let mut w = store
            .db(db)
            .expect("db")
            .hash_write(b"h")
            .expect("hash")
            .expect("present");
        for i in 0..880 {
            w.delete(format!("f{i}").as_bytes());
        }
    };
    match shrink {
        MoveShrink::None => move_key(&mut store, 0, b"h", 1),
        MoveShrink::Source => {
            shrink_table(&mut store, 0);
            move_key(&mut store, 0, b"h", 1);
        }
        MoveShrink::Destination => {
            move_key(&mut store, 0, b"h", 1);
            shrink_table(&mut store, 1);
        }
    }
    let (marked, version, epoch, bytes, indexed) = {
        let d = store.db(1).expect("db1");
        let e = d.keys.get(b"h").expect("h");
        (
            Db::entry_is_marked(e),
            e.version(),
            d.active_epoch(),
            e.allocation_bytes(),
            d.large.contains(&b"h"[..]),
        )
    };
    assert!(marked, "precondition: the moved table is still marked");
    assert!(
        indexed,
        "precondition: a marked collection table is indexed at any size \
         (bytes={bytes})"
    );
    assert_eq!(
        (version, epoch),
        (0, 0),
        "precondition: db1 has not bumped yet; the incoming table is version 0"
    );

    let v1 = store
        .db(1)
        .expect("db1")
        .start_thread_snapshot_run(Arc::clone(&control));
    assert_eq!(
        control.orphan_refusals(),
        1,
        "the belt must refuse a marked table below the new epoch ({tag}, bytes={bytes})"
    );
    assert!(control.is_aborted(), "the belt aborts the control ({tag})");
    assert_eq!(
        view::open_count_for(owner),
        0,
        "the belt aborts every clone of the owner ({tag})"
    );
    assert_eq!(
        view::run_open(run.id()),
        0,
        "the belt attaches nothing ({tag})"
    );
    assert!(
        !Db::entry_is_marked(store.db(1).expect("db1").keys.get(b"h").expect("h")),
        "nothing stays marked after the belt ({tag})"
    );

    let reader = snapshot_thread::spawn(vec![v0, v1], Arc::clone(&control), None).expect("spawn");
    reader.stop();
    let _ = reader.join();
    end_all(&mut store, &[0, 1]);
    let _ = handle.wait();
    drop(store);
    cleanup(&path);
    assert_eq!(view::open_count(), 0, "every clone is closed ({tag})");
}

/// P1b: a same-run cross-Db MOVE with no shrink; the belt must fire on the
/// normal (non-scaffold) path. This is the belt's primary test.
#[cfg(not(miri))]
#[test]
fn same_run_cross_db_move_refused_at_bump() {
    same_run_move_refused("same-run-move-large", MoveShrink::None);
    same_run_move_refused("same-run-move-shrink-source", MoveShrink::Source);
    same_run_move_refused("same-run-move-shrink-dest", MoveShrink::Destination);
}

/// L5: with no bound `Run`, `start_thread_snapshot_run` must not panic in
/// release. It logs once, aborts the control and starts an unattached snapshot
/// (`open_count() == 0`). Debug hits the `debug_assert!`, so this is a release
/// test.
#[cfg_attr(
    debug_assertions,
    ignore = "L5 is a release refusal; debug asserts on a missing Run"
)]
#[test]
fn thread_no_bound_run_refused_without_panic() {
    let _bound = WaitBound::new();
    let (control, handle, path) = control_and_writer("no-bound-run-refused");
    assert!(
        control.run().is_none(),
        "precondition: no Run was bound with attach_run"
    );
    let mut store = KvStore::new();
    make_hash(store.db(0).expect("db0"), b"h", 900, 96);
    let v = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot_run(Arc::clone(&control));
    assert!(
        control.is_aborted(),
        "a missing bound Run aborts the control (L5)"
    );
    assert_eq!(
        view::open_count(),
        0,
        "a missing bound Run attaches nothing (L5)"
    );
    let reader = snapshot_thread::spawn(vec![v], Arc::clone(&control), None).expect("spawn");
    let end = deadline();
    while !reader.is_scan_done() {
        assert!(Instant::now() < end, "the refused scan never finished");
        std::thread::yield_now();
    }
    store.db(0).expect("db0").end_thread_snapshot();
    reader.stop();
    let _ = reader.join();
    let _ = handle.wait();
    drop(store);
    cleanup(&path);
}

// ---------------------------------------------------------------------------------------
// DR1 (H1 closure): the KSS (A1), L5 (A2), abort-without-reader (A7) and legacy
// begin_snapshot (A8) routes through the one guard inside the bump functions.
// Each is cut from the final head as a RED in the dr1 report.
// ---------------------------------------------------------------------------------------

/// Leave db0 in the P2 "tail": the reader finished the scan, `h`'s clone is
/// still open, and db0's snapshot has ended. The next start on this owner must
/// see an orphan.
fn tail_clone_open(
    store: &mut KvStore,
    tag: &str,
) -> (
    Arc<snapshot_thread::ThreadControl>,
    StreamHandle,
    PathBuf,
    snapshot_thread::ThreadHandle,
    view::RunId,
) {
    let (control, handle, path) = control_and_writer(tag);
    let run_id = control.attach_run(view::new_run()).id();
    make_hash(store.db(0).expect("db0"), b"h", 900, 96);
    let v0 = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot_run(Arc::clone(&control));
    let reader = snapshot_thread::spawn(vec![v0], Arc::clone(&control), None).expect("spawn");
    let end = deadline();
    while !reader.is_scan_done() {
        assert!(Instant::now() < end, "the tail scan never finished");
        std::thread::yield_now();
    }
    assert_eq!(
        view::run_open(run_id),
        1,
        "precondition: the tail keeps h's clone open"
    );
    store.db(0).expect("db0").end_thread_snapshot();
    (control, handle, path, reader, run_id)
}

/// A1: a KSS (non-clone-capable) start in the tail of an attaching run. The KSS
/// branch is the plain path, so the `Plain` guard inside
/// `start_thread_snapshot_inner` must refuse the orphan: one refusal on the KSS
/// control, every clone aborted, nothing marked, and the control is **not**
/// itself aborted. The following DEL takes no backstop.
///
/// Guard: `BumpGuard::Plain` computes `own = 0` inside the bump.
/// RED: make the `Plain` arm compute `own = open`; the bump then leaves `h`
/// marked with `version < epoch` and the refusal count is 0.
#[cfg_attr(
    miri,
    ignore = "native KSS tail shape; A1 is pinned in debug and release"
)]
#[test]
fn kss_start_in_clone_tail_refuses_orphans() {
    let _bound = WaitBound::new();
    let mut store = KvStore::new();
    let (control, handle, path, reader, _run_id) = tail_clone_open(&mut store, "kss-tail");
    let owner = store.owner();
    let kpath = scratch_path("kss-tail-kss");
    let (ksink, khandle) =
        writer_kss_thread_capped(&kpath, 8 << 20, 512 << 20, None).expect("kss writer");
    let kss = snapshot_thread::ThreadControl::new(ksink);
    let _kv = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot_run(Arc::clone(&kss));
    assert_eq!(
        kss.orphan_refusals(),
        1,
        "a KSS start in the clone tail must take the Plain orphan guard (A1)"
    );
    assert_eq!(
        view::open_count_for(owner),
        0,
        "the Plain guard aborts the tail clone (A1)"
    );
    assert!(
        !Db::entry_is_marked(store.db(0).expect("db0").keys.get(b"h").expect("h")),
        "nothing stays marked after the KSS tail refusal (A1)"
    );
    assert!(
        !kss.is_aborted(),
        "a non-attaching start is not itself aborted (A1)"
    );
    let backstop_before = kss.marked_unvisited_backstop();
    assert!(store.db(0).expect("db0").delete(b"h"));
    assert_eq!(
        kss.marked_unvisited_backstop(),
        backstop_before,
        "the DEL after the KSS tail refusal takes no backstop (A1)"
    );
    view::abort_all();
    kss.abort_without_reader();
    store.db(0).expect("db0").end_thread_snapshot();
    control.request_abort();
    reader.stop();
    let _ = reader.join();
    let _ = handle.wait();
    let _ = khandle.wait();
    drop(store);
    cleanup(&path);
    cleanup(&kpath);
    assert_eq!(view::open_count(), 0, "every clone is closed (A1)");
}

/// A2: the L5 branch (a clone-capable control with no bound `Run`) in the tail
/// of an attaching run. It takes the plain path, whose `Plain` guard refuses the
/// orphan; the control is aborted by the L5 refusal.
///
/// Guard: the `Plain` guard at the `start_thread_snapshot` fallback.
/// RED: the same `Plain` arm change; the table stays marked below the new epoch
/// and the refusal count is 0.
#[cfg_attr(
    debug_assertions,
    ignore = "L5 is a release refusal; debug asserts on a missing Run"
)]
#[cfg_attr(miri, ignore = "native L5 tail shape; A2 is pinned in release")]
#[test]
fn no_bound_run_start_in_clone_tail_refuses_orphans() {
    let _bound = WaitBound::new();
    let mut store = KvStore::new();
    let (control, handle, path, reader, _run_id) = tail_clone_open(&mut store, "l5-tail");
    let owner = store.owner();
    let (c2, handle2, path2) = control_and_writer("l5-tail-norun");
    assert!(c2.run().is_none(), "precondition: no Run was bound");
    let _v = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot_run(Arc::clone(&c2));
    assert_eq!(
        c2.orphan_refusals(),
        1,
        "the L5 branch must take the Plain orphan guard in the tail (A2)"
    );
    assert!(c2.is_aborted(), "the L5 refusal aborts the control (A2)");
    assert_eq!(
        view::open_count_for(owner),
        0,
        "the Plain guard aborts the tail clone (A2)"
    );
    assert!(
        !Db::entry_is_marked(store.db(0).expect("db0").keys.get(b"h").expect("h")),
        "nothing stays marked after the L5 tail refusal (A2)"
    );
    view::abort_all();
    c2.abort_without_reader();
    store.db(0).expect("db0").end_thread_snapshot();
    control.request_abort();
    reader.stop();
    let _ = reader.join();
    let _ = handle.wait();
    let _ = handle2.wait();
    drop(store);
    cleanup(&path);
    cleanup(&path2);
    assert_eq!(view::open_count(), 0, "every clone is closed (A2)");
}

/// A7: the public `abort_without_reader` must abort the bound run first; a
/// control closed without a reader then leaves `run_open == 0`,
/// `open_count_for(owner) == 0` and nothing marked. A later KSS start sees no
/// orphan and is not refused.
///
/// Guard: the `view::abort_run(run.id())` at the top of `abort_without_reader`.
/// RED: remove it; `run_open` stays 1 and the test fails on the first assert.
#[cfg_attr(
    miri,
    ignore = "native abort-without-reader shape; A7 is pinned in debug and release"
)]
#[test]
fn abort_without_reader_aborts_bound_run() {
    let _bound = WaitBound::new();
    let (control, handle, path) = control_and_writer("abort-without-reader");
    let run = control.attach_run(view::new_run());
    let mut store = KvStore::new();
    make_hash(store.db(0).expect("db0"), b"h", miri_hash_fields(), 20_000);
    let owner = store.owner();
    let _v0 = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot_run(Arc::clone(&control));
    assert_eq!(
        view::run_open(run.id()),
        1,
        "precondition: the attach bound one clone"
    );
    control.abort_without_reader();
    assert_eq!(
        view::run_open(run.id()),
        0,
        "abort_without_reader must abort the bound run first (A7)"
    );
    assert_eq!(
        view::open_count_for(owner),
        0,
        "abort_without_reader leaves no open clone of the owner (A7)"
    );
    assert!(
        !Db::entry_is_marked(store.db(0).expect("db0").keys.get(b"h").expect("h")),
        "abort_without_reader leaves nothing marked (A7)"
    );
    store.db(0).expect("db0").end_thread_snapshot();

    let kpath = scratch_path("abort-without-reader-kss");
    let (ksink, khandle) =
        writer_kss_thread_capped(&kpath, 8 << 20, 512 << 20, None).expect("kss writer");
    let kss = snapshot_thread::ThreadControl::new(ksink);
    let _kv = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot_run(Arc::clone(&kss));
    assert_eq!(
        kss.orphan_refusals(),
        0,
        "a cleared tail must not be refused by the next Plain start (A7)"
    );
    assert!(
        !Db::entry_is_marked(store.db(0).expect("db0").keys.get(b"h").expect("h")),
        "nothing is marked after the follow-up start (A7)"
    );
    view::abort_all();
    kss.abort_without_reader();
    store.db(0).expect("db0").end_thread_snapshot();
    let _ = handle.wait();
    let _ = khandle.wait();
    drop(store);
    cleanup(&path);
    cleanup(&kpath);
    assert_eq!(view::open_count(), 0, "every clone is closed (A7)");
}

/// A8: the legacy `start_snapshot` (thread build) in the tail of an attaching
/// run. `begin_snapshot`'s `Plain` guard must refuse the orphan: the counted
/// legacy refusal rises by one, every clone is aborted and nothing is marked.
///
/// Guard: the `BumpGuard` check before the bump in `begin_snapshot`.
/// RED: remove it; the counter does not rise and `h` stays marked (its marker is
/// live in both builds).
#[cfg_attr(
    miri,
    ignore = "native legacy tail shape; A8 is pinned in debug and release"
)]
#[test]
fn legacy_start_in_thread_tail_refuses_orphans() {
    let _bound = WaitBound::new();
    let mut store = KvStore::new();
    let (control, handle, path, reader, _run_id) = tail_clone_open(&mut store, "legacy-tail");
    let owner = store.owner();
    // The lock covers the start and both counter reads: the counter is
    // process-wide and libtest runs tests in-process (DR1 nit).
    let _serial = process_counter_lock();
    let before = crate::debug_legacy_orphan_refusals();
    store
        .db(0)
        .expect("db0")
        .start_snapshot(Box::new(VecSink(Vec::new())));
    let after = crate::debug_legacy_orphan_refusals();
    drop(_serial);
    assert_eq!(
        after,
        before + 1,
        "the legacy begin_snapshot must refuse the tail orphan (A8)"
    );
    assert_eq!(
        view::open_count_for(owner),
        0,
        "the legacy guard aborts the tail clone (A8)"
    );
    assert!(
        !Db::entry_is_marked(store.db(0).expect("db0").keys.get(b"h").expect("h")),
        "nothing stays marked after the legacy tail refusal (A8)"
    );
    view::abort_all();
    store.db(0).expect("db0").abort_snapshot();
    control.request_abort();
    reader.stop();
    let _ = reader.join();
    let _ = handle.wait();
    drop(store);
    cleanup(&path);
    assert_eq!(view::open_count(), 0, "every clone is closed (A8)");
}

/// 3-iv: `abort_without_reader` refuses once a live reader thread exists. After
/// a successful spawn the reader owns the side arrays; setting `scan_done`
/// unconditionally would let `end_thread_snapshot` free them under it. The call
/// must be a no-op there (not abort the run, not set `scan_done`, not close the
/// writer).
///
/// Guard: the `reader_started` refusal at the top of `abort_without_reader`.
/// RED: remove it; the call aborts the run and the test fails on
/// `!control.is_aborted()`.
#[cfg_attr(
    miri,
    ignore = "native reader-tail shape; the refusal is pinned in debug and release"
)]
#[test]
fn abort_without_reader_after_spawn_refuses() {
    let _bound = WaitBound::new();
    let (control, handle, path) = control_and_writer("abort-without-reader-after-spawn");
    let run = control.attach_run(view::new_run());
    let run_id = run.id();
    let mut store = KvStore::new();
    make_hash(store.db(0).expect("db0"), b"h", 900, 96);
    let v0 = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot_run(Arc::clone(&control));
    assert_eq!(
        view::run_open(run_id),
        1,
        "precondition: the attach bound one clone"
    );
    let reader = snapshot_thread::spawn(vec![v0], Arc::clone(&control), None).expect("spawn");
    let end = deadline();
    while !reader.is_scan_done() {
        assert!(Instant::now() < end, "the scan never finished");
        std::thread::yield_now();
    }
    assert_eq!(
        view::run_open(run_id),
        1,
        "precondition: the scan tail keeps the clone open"
    );

    control.abort_without_reader();

    assert!(
        !control.is_aborted(),
        "abort_without_reader must refuse once a reader thread exists (3-iv)"
    );
    assert_eq!(
        view::run_open(run_id),
        1,
        "the refused call leaves the bound run alone"
    );
    assert!(
        reader.is_scan_done(),
        "the reader still owns a finished scan; scan_done was already set by it"
    );

    store.db(0).expect("db0").end_thread_snapshot();
    reader.stop();
    reader.join().expect("reader join");
    view::abort_all();
    let _ = handle.wait();
    drop(store);
    cleanup(&path);
    assert_eq!(view::open_count(), 0, "every clone is closed");
}
