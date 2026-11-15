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
    writer_rdb_thread,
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
    let run = view::new_run();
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
        .start_thread_snapshot_run(Arc::clone(&control), &run);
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

    drive_to_completion(&mut store, &run, &reader);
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
    wait_charges_zero(&run);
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
    let run = view::new_run();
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
        .start_thread_snapshot_run(Arc::clone(&control), &run);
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
    drive_to_completion(&mut store, &run, &reader);
    end_all(&mut store, &[0]);
    reader.stop();
    reader.join().expect("reader join");
    handle.wait().expect("writer commits");
    drop(store);
    wait_charges_zero(&run);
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
    let run = view::new_run();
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
        .start_thread_snapshot_run(Arc::clone(&control), &run);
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
    drive_to_completion(&mut store, &run, &reader);
    end_all(&mut store, &[0]);
    reader.stop();
    reader.join().expect("reader join");
    handle.wait().expect("writer commits");
    let dump = std::fs::read(&path).expect("dump");
    assert_one_record(&dump, 0, b"h", &want);
    drop(store);
    wait_charges_zero(&run);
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
    let run = view::new_run();
    let mut store = KvStore::new();
    make_hash(store.db(0).expect("db0"), b"a", 900, 96);
    let v0 = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot_run(Arc::clone(&control), &run);
    assert_eq!(view::run_open(run.id()), 1, "precondition: one clone open");
    let reader = snapshot_thread::spawn(vec![v0], Arc::clone(&control), None).expect("spawn");
    assert!(
        control.debug_spawned(),
        "precondition: the reader was spawned"
    );

    // A second Db of the same store (its own attach tables, same owner) shares
    // the control and calls the FULL entry point after spawn. A4 says attach
    // precedes spawn: it must attach nothing.
    make_hash(store.db(1).expect("db1"), b"h", 900, 96);
    let owner = store.owner();
    let open_before = view::open_count_for(owner);
    assert_eq!(open_before, 1, "precondition: one clone for the owner");
    let open_run_before = view::run_open(run.id());
    let _v1 = store
        .db(1)
        .expect("db1")
        .start_thread_snapshot_run(Arc::clone(&control), &run);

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
        open_before,
        "a post-spawn attach must open no clone for the owner"
    );
    assert_eq!(
        view::run_open(run.id()),
        open_run_before,
        "a post-spawn attach must add no clone to the run"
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
    let run = view::new_run();
    let mut store = KvStore::new();
    make_hash(store.db(0).expect("db0"), b"h", 900, 96);
    let want = hash_preimage(store.db(0).unwrap(), b"h");
    let view = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot_run(Arc::clone(&control), &run);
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
    drive_to_completion(&mut store, &run, &reader);
    end_all(&mut store, &[0]);
    reader.stop();
    reader.join().expect("reader join");
    handle.wait().expect("writer commits");
    let dump = std::fs::read(&path).expect("dump");
    assert_one_record(&dump, 0, b"h", &want);
    drop(store);
    wait_charges_zero(&run);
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
    let run = view::new_run();
    let mut store = KvStore::new();
    make_hash(store.db(0).expect("db0"), b"h", 900, 96);
    let view = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot_run(Arc::clone(&control), &run);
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
    let run = view::new_run();
    let mut store = KvStore::new();
    make_hash(store.db(0).expect("db0"), b"h", 1400, 800);
    let want = hash_preimage(store.db(0).unwrap(), b"h");
    let view = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot_run(Arc::clone(&control), &run);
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

    drive_to_completion(&mut store, &run, &reader);
    end_all(&mut store, &[0]);
    reader.stop();
    reader.join().expect("reader join");
    handle.wait().expect("writer commits");
    let dump = std::fs::read(&path).expect("dump");
    assert_one_record(&dump, 0, b"h", &want);
    drop(store);
    wait_charges_zero(&run);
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
    let run = view::new_run();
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
        .start_thread_snapshot_run(Arc::clone(&control), &run);
    let reader = snapshot_thread::spawn(vec![view], Arc::clone(&control), None).expect("spawn");
    assert!(store.db(0).expect("db0").delete(b"h"));
    store.db(0).expect("db0").set(b"str", b"new", None);
    drive_to_completion(&mut store, &run, &reader);
    end_all(&mut store, &[0]);
    reader.stop();
    reader.join().expect("reader join");
    handle.wait().expect("writer commits");
    drop(store);
    wait_charges_zero(&run);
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
    let run = view::new_run();
    let mut store = KvStore::new();
    make_hash(store.db(0).expect("db0"), b"h", 900, 96);
    let view = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot_run(Arc::clone(&control), &run);
    assert!(!control.supports_clones(), "KSS cannot stream clones");
    assert_eq!(view::open_count(), 0, "KSS must never attach");
    assert_eq!(view::run_open(run.id()), 0);
    assert!(!Db::entry_is_marked(
        store.db(0).expect("db0").keys.get(b"h").expect("h")
    ));
    let reader = snapshot_thread::spawn(vec![view], Arc::clone(&control), None).expect("spawn");
    drive_to_completion(&mut store, &run, &reader);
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
    let run = view::new_run();
    let mut store = KvStore::new();
    make_hash(store.db(0).expect("db0"), b"h0", 900, 96);
    make_set(store.db(1).expect("db1"), b"s1", 900, 96);
    let want0 = hash_preimage(store.db(0).unwrap(), b"h0");
    let want1 = set_preimage(store.db(1).unwrap(), b"s1");
    let v0 = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot_run(Arc::clone(&control), &run);
    let v1 = store
        .db(1)
        .expect("db1")
        .start_thread_snapshot_run(Arc::clone(&control), &run);
    assert_eq!(view::run_open(run.id()), 2, "one clone per Db in the run");
    assert_eq!(view::open_count_for(store.owner()), 2);
    let reader = snapshot_thread::spawn(vec![v0, v1], Arc::clone(&control), None).expect("spawn");
    drive_to_completion(&mut store, &run, &reader);
    end_all(&mut store, &[0, 1]);
    reader.stop();
    reader.join().expect("reader join");
    handle.wait().expect("writer commits");
    let dump = std::fs::read(&path).expect("dump");
    assert_one_record(&dump, 0, b"h0", &want0);
    assert_one_record(&dump, 1, b"s1", &want1);
    drop(store);
    wait_charges_zero(&run);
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
    let run = view::new_run();
    let mut store = KvStore::new();
    make_hash(store.db(0).expect("db0"), b"h", 900, 96);
    make_set(store.db(0).expect("db0"), b"s", 900, 96);
    let want_h = hash_preimage(store.db(0).unwrap(), b"h");
    let want_s = set_preimage(store.db(0).unwrap(), b"s");
    let v = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot_run(Arc::clone(&control), &run);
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
    drive_to_completion(&mut store, &run, &reader);
    end_all(&mut store, &[0]);
    reader.stop();
    reader.join().expect("reader join");
    handle.wait().expect("writer commits");
    let dump = std::fs::read(&path).expect("dump");
    assert_one_record(&dump, 0, b"h", &want_h);
    assert_one_record(&dump, 0, b"s", &want_s);
    drop(store);
    wait_charges_zero(&run);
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
    let run = view::new_run();
    let mut store = KvStore::new();
    make_hash(store.db(0).expect("db0"), b"h", miri_hash_fields(), 20_000);
    let want = hash_preimage(store.db(0).unwrap(), b"h");
    let view = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot_run(Arc::clone(&control), &run);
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
    drive_to_completion(&mut store, &run, &reader);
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
    wait_charges_zero(&run);
    cleanup(&path);
}

#[test]
fn miri_two_thread_rclone_set_retire_paths() {
    let _bound = WaitBound::new();
    let (control, handle, path) = control_and_writer("rclone-set-retire");
    let run = view::new_run();
    let mut store = KvStore::new();
    make_set(store.db(0).expect("db0"), b"s", miri_set_members(), 20_000);
    let want = set_preimage(store.db(0).unwrap(), b"s");
    let view = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot_run(Arc::clone(&control), &run);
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
    drive_to_completion(&mut store, &run, &reader);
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
    wait_charges_zero(&run);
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
/// `s` in db0) really attached. Known limits, deferred to 3-iii: the scan often
/// finishes before most ops (little overlap unless the reader is gated), and
/// field TTL is not modelled (the HEXPIRE op only re-sets an existing field).
#[cfg(not(miri))]
fn thread_clone_one_seed(seed: u64) {
    let _bound = WaitBound::new();
    let (control, handle, path) = control_and_writer(&format!("proptest-{seed:02}"));
    let run = view::new_run();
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
        .start_thread_snapshot_run(Arc::clone(&control), &run);
    let v1 = store
        .db(1)
        .expect("db1")
        .start_thread_snapshot_run(Arc::clone(&control), &run);
    assert_eq!(
        view::run_open(run.id()),
        3,
        "seed {seed}: three large tables attached (h in db0, h in db1, s in db0)"
    );
    let reader = snapshot_thread::spawn(vec![v0, v1], Arc::clone(&control), None).expect("spawn");

    let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    for i in 0..500usize {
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

    drive_to_completion(&mut store, &run, &reader);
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
    wait_charges_zero(&run);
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
fn build_orphan(tag: &str, fields: usize, value_len: usize) -> KvStore {
    let (control, handle, path) = control_and_writer(tag);
    let run = view::new_run();
    let mut store = KvStore::new();
    make_hash(store.db(0).expect("db0"), b"h", fields, value_len);
    let v = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot_run(Arc::clone(&control), &run);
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
    store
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
    let mut store = build_orphan("orphan-del-under-claim", miri_hash_fields(), 20_000);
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
        control.marked_unvisited_backstop(),
        1,
        "the DEL must take the marked-but-unvisited backstop exactly once"
    );
    assert_eq!(
        view::open_count_for(store.owner()),
        0,
        "the backstop aborts every clone"
    );
    if cfg!(debug_assertions) {
        // G11 fires before the executor's DEL: the reader join is Err.
        let err = join.expect_err("debug: the G11 guard must panic the reader");
        assert!(
            err.to_string().contains("panicked"),
            "debug: reader join must carry the traversal panic: {err}"
        );
    } else {
        join.expect("release: the reader finishes the claimed pre-image value");
        let dump = std::fs::read(&path).expect("dump");
        assert_one_record(&dump, 0, b"h", &want);
    }
    drop(store);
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
    let _bound = WaitBound::new();
    let mut store = build_orphan("orphan-refused-run", miri_hash_fields(), 20_000);
    let owner = store.owner();
    let want = hash_preimage(store.db(0).unwrap(), b"h");
    let (control, handle, path) = control_and_writer("orphan-refused-run2");
    let run = view::new_run();
    let v = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot_run(Arc::clone(&control), &run);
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
    let run2 = view::new_run();
    let v2 = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot_run(Arc::clone(&control2), &run2);
    assert_eq!(view::run_open(run2.id()), 1, "the honest run re-attaches h");
    let reader2 = snapshot_thread::spawn(vec![v2], Arc::clone(&control2), None).expect("spawn");
    drive_to_completion(&mut store, &run2, &reader2);
    end_all(&mut store, &[0]);
    reader2.stop();
    reader2.join().expect("honest reader join");
    handle2.wait().expect("honest writer commits");
    let dump = std::fs::read(&path2).expect("dump");
    assert_one_record(&dump, 0, b"h", &want);
    drop(store);
    wait_charges_zero(&run2);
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
    let mut store = build_orphan("orphan-refused-plain", miri_hash_fields(), 20_000);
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
    let run = view::new_run();
    let v2 = store
        .db(0)
        .expect("db0")
        .start_thread_snapshot_run(Arc::clone(&control2), &run);
    assert_eq!(view::run_open(run.id()), 1, "the honest run re-attaches h");
    let reader2 = snapshot_thread::spawn(vec![v2], Arc::clone(&control2), None).expect("spawn");
    drive_to_completion(&mut store, &run, &reader2);
    end_all(&mut store, &[0]);
    reader2.stop();
    reader2.join().expect("honest reader join");
    handle2.wait().expect("honest writer commits");
    let dump = std::fs::read(&path2).expect("dump");
    assert_one_record(&dump, 0, b"h", &want);
    drop(store);
    wait_charges_zero(&run);
    cleanup(&path2);
}
