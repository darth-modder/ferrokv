//! ADR-0010 (c) step 2a-ii: keyspace-level attach, the clone write/charge
//! protocol, C1 site coverage, G7, and the exactly-once proptest.
//!
//! Tests drive `Db::start_snapshot_run` with a real `StreamSink` writer and
//! `KvStore::snapshot_pump`; the clone items stream through `write_clone`.
#![allow(clippy::disallowed_methods)] // FUNNEL TEST: direct attach in the marked-skip case.

use super::*;
use crate::hash::ExpireFlag;
use crate::lazyfree;
use crate::snapshot_stream::{self, writer_rdb_with_cap};
use alloc_acct::{Category, category_bytes};
use encodings::hashtable::Hashtable;
use std::cell::RefCell;
use std::path::PathBuf;
use std::rc::Rc;
use std::time::{Duration, Instant};

fn deadline() -> Instant {
    let secs = if cfg!(miri) {
        crate::MIRI_WAIT_SECS
    } else {
        120
    };
    Instant::now() + Duration::from_secs(secs)
}

/// Wait (bounded by `deadline()`) until every clone charge has discharged.
/// `lazyfree::drain` only waits for key frees (`PENDING`); the view jobs
/// (`Job::Entries`/`ValueTable`/`CloneItems`) do not move `PENDING`, so a
/// parallel test can observe the charges briefly after `drain` returns.
fn wait_charges_zero(run: &view::Run) {
    let end = deadline();
    while run.bytes() != 0 {
        assert!(Instant::now() < end, "run charges never drained");
        std::thread::yield_now();
    }
    while run.pin() != 0 {
        assert!(Instant::now() < end, "run pin never drained");
        std::thread::yield_now();
    }
}

fn artifact(name: &str) -> PathBuf {
    // L5: no repo-relative `artifacts/` path (a clean checkout/CI has none).
    // The crate's test-scratch convention is a per-process temp directory with
    // `test_seed_unique()` in the file name (many-seeds runs share a host
    // process, so the pid alone is not unique).
    let dir = std::env::temp_dir().join("ferro-clone-stream-tests");
    std::fs::create_dir_all(&dir).expect("create test scratch directory");
    static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    dir.join(format!(
        "{name}-{}-{n}-{:016x}.rdb",
        std::process::id(),
        crate::test_seed_unique()
    ))
}

fn counts_for(n: usize) -> [(usize, usize); 16] {
    let mut counts = [(0, 0); 16];
    counts[0] = (n, 0);
    counts
}

/// One expected pre-image record: its decoded value plus the two header facts
/// the clone freezes at attach, the key TTL (`0xFC`) and the RDB type byte.
struct Expected {
    db: u32,
    key: Vec<u8>,
    value: crate::rdb_probe::DumpValue,
    expire: Option<i64>,
    type_byte: u8,
}

/// The RDB type byte for a hash pre-image: `HASH_2` (22) if any field is
/// volatile at attach, else `HASH` (4).
fn hash_type_byte(map: &std::collections::BTreeMap<Vec<u8>, (Vec<u8>, Option<i64>)>) -> u8 {
    if map.values().any(|(_, expiry)| expiry.is_some()) {
        crate::hash::RDB_TYPE_HASH_2
    } else {
        crate::hash::RDB_TYPE_HASH
    }
}

/// M2: the exactly-once check. Parse the whole dump sequentially (not
/// `find_*`, which returns the first match), then require exactly one value
/// record per pre-image key, no record for any other key, equal decoded
/// content, and the same frozen key TTL and RDB type byte.
fn assert_dump_preimage(dump: &[u8], expected: &[Expected]) {
    let (by_key, _) = crate::rdb_probe::records_by_key(dump).expect("parse the dump sequentially");
    assert_eq!(
        by_key.len(),
        expected.len(),
        "dump has a record for a (db, key) outside the pre-image"
    );
    for want in expected {
        let id = (want.db, want.key.clone());
        let recs = by_key
            .get(&id)
            .unwrap_or_else(|| panic!("no record for pre-image key {:?}", want.key));
        assert_eq!(
            recs.len(),
            1,
            "key {:?} appears exactly once in db {}",
            want.key,
            want.db
        );
        assert_eq!(
            recs[0].db, want.db,
            "key {:?} under db {}",
            want.key, want.db
        );
        assert_eq!(
            &recs[0].value, &want.value,
            "key {:?} decoded content is the pre-image in db {}",
            want.key, want.db
        );
        assert_eq!(
            recs[0].expire, want.expire,
            "key {:?} key TTL is the pre-image in db {}",
            want.key, want.db
        );
        assert_eq!(
            recs[0].type_byte, want.type_byte,
            "key {:?} frozen RDB type byte in db {}",
            want.key, want.db
        );
    }
}

fn make_hash(db: &mut Db, key: &[u8], fields: usize, big: bool) {
    let mut h = db.hash_create(key);
    for i in 0..fields {
        let value = if big && i == 0 {
            vec![b'v'; 70 * 1024]
        } else {
            format!("value-{i}").into_bytes()
        };
        h.set(format!("f{i}").as_bytes(), &value, -1, false);
    }
}

/// A hashtable hash below the attach threshold (a 1 KiB value forces the
/// hashtable encoding while the total stays under 64 KiB).
fn make_small_hashtable_hash(db: &mut Db, key: &[u8]) {
    let mut h = db.hash_create(key);
    h.set(b"small", &vec![b'v'; 1024], -1, false);
}

fn make_listpack_hash(db: &mut Db, key: &[u8]) {
    let mut h = db.hash_create(key);
    h.set(b"a", b"1", -1, false);
    h.set(b"b", b"2", -1, false);
}

/// A small intset-encoded set (integer members only, few of them).
fn make_intset(db: &mut Db, key: &[u8]) {
    let mut w = db.set_create_for_add(key, b"1", 3);
    assert!(w.add(b"2"));
    assert!(w.add(b"3"));
}

/// A small listpack-encoded set (a non-integer member forces listpack).
fn make_listpack_set(db: &mut Db, key: &[u8]) {
    let mut w = db.set_create_for_add(key, b"alpha", 3);
    assert!(w.add(b"beta"));
    assert!(w.add(b"gamma"));
}

fn make_set(db: &mut Db, key: &[u8], members: usize, big: bool) {
    let first = if big {
        vec![b's'; 70 * 1024]
    } else {
        b"m0".to_vec()
    };
    let mut w = db.set_create_for_add(key, &first, members);
    for i in 1..members {
        let m = if big && i == 1 {
            vec![b't'; 70 * 1024]
        } else {
            format!("m{i}").into_bytes()
        };
        w.add(&m);
    }
}

fn finish_with_writer(db: &mut Db) {
    let end = deadline();
    loop {
        if db.finish_snapshot().is_some() {
            return;
        }
        assert!(Instant::now() < end, "finish_snapshot never completed");
        std::thread::yield_now();
    }
}

/// A sink wrapper that forwards to a real `StreamSink` and separately retains
/// the attached inboxes. Retaining them makes "discard must take the items"
/// observable: dropping only the chunk's `Arc` would leave the items owned by
/// this wrapper (ADR §2.6 `discard_queued`).
struct ForwardSink {
    inner: Box<dyn SnapshotSink>,
    kept: Arc<std::sync::Mutex<Vec<Arc<view::CloneInbox>>>>,
}

impl SnapshotSink for ForwardSink {
    fn record(&mut self, record: Record) {
        self.inner.record(record);
    }
    fn supports_clones(&self) -> bool {
        self.inner.supports_clones()
    }
    fn record_clones(&mut self, batch: Vec<CloneRecord>) -> Result<(), Vec<CloneRecord>> {
        // Retain the inboxes before forwarding: the inner sink moves its copies
        // into `Chunk::Clone`s, so this wrapper stays a second owner.
        self.kept
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .extend(batch.iter().map(|r| Arc::clone(&r.inbox)));
        self.inner.record_clones(batch)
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
        slot: Option<snapshot_stream::OverCapSlot>,
    ) {
        self.inner.record_encoded(db, key, expire, encoded, slot);
    }
    fn record_streamed(
        &mut self,
        record: Box<dyn StreamedRecord>,
    ) -> snapshot_stream::StreamedStatus {
        self.inner.record_streamed(record)
    }
    fn hard_cap(&self) -> usize {
        self.inner.hard_cap()
    }
    fn try_acquire_slot(&self) -> snapshot_stream::Acquire {
        self.inner.try_acquire_slot()
    }
    fn record_raw(
        &mut self,
        db: u32,
        key: &[u8],
        value: ValueRef<'_>,
        expire: Option<i64>,
    ) -> snapshot_stream::SinkRecord {
        self.inner.record_raw(db, key, value, expire)
    }
    fn backpressured(&self) -> bool {
        self.inner.backpressured()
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
    fn abort_sink(&self) {
        self.inner.abort_sink();
    }
    fn aborted(&self) -> bool {
        self.inner.aborted()
    }
    fn hard_wait_handle(&self) -> Option<snapshot_stream::HardWaitHandle> {
        self.inner.hard_wait_handle()
    }
    fn reader_backpressured(&self) -> bool {
        self.inner.reader_backpressured()
    }
    fn failed(&self) -> bool {
        self.inner.failed()
    }
    #[cfg(any(test, feature = "test-hooks"))]
    fn set_clone_head(&self, head: usize) {
        self.inner.set_clone_head(head);
    }
    fn finish(&mut self, success: bool) {
        self.inner.finish(success);
    }
}

/// A `Send` wrapper for a raw table pointer handed to another thread once, for
/// the cross-thread "already marked" attach case. The channel orders every
/// access, so the pointer is never used by two threads at once.
struct SendPtr(*mut Hashtable);
// SAFETY: see the type comment; the pointer is not `Sync`, and this test moves
// it to exactly one other thread.
unsafe impl Send for SendPtr {}
impl SendPtr {
    fn into_ptr(self) -> *mut Hashtable {
        self.0
    }
}

/// A sink whose `record_clones` always refuses, to prove the attach guard
/// unmarks every table it attached and leaves `open_count() == 0`.
#[derive(Default)]
struct RefuseSink {
    aborted: std::sync::atomic::AtomicBool,
}
impl SnapshotSink for RefuseSink {
    fn record(&mut self, _record: Record) {}
    fn supports_clones(&self) -> bool {
        true
    }
    fn record_clones(&mut self, batch: Vec<CloneRecord>) -> Result<(), Vec<CloneRecord>> {
        Err(batch)
    }
    fn abort_sink(&self) {
        self.aborted
            .store(true, std::sync::atomic::Ordering::Release);
    }
    fn aborted(&self) -> bool {
        self.aborted.load(std::sync::atomic::Ordering::Acquire)
    }
}

/// A sink that captures the clone batch and writes nothing.
struct CaptureSink {
    batches: Arc<std::sync::Mutex<Vec<Vec<CloneRecord>>>>,
}
impl SnapshotSink for CaptureSink {
    fn record(&mut self, _record: Record) {}
    fn supports_clones(&self) -> bool {
        true
    }
    fn record_clones(&mut self, batch: Vec<CloneRecord>) -> Result<(), Vec<CloneRecord>> {
        self.batches
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(batch);
        Ok(())
    }
}

/// Records the attached inbox addresses and the B.7 `set_clone_head`
/// publications, writing nothing.
struct HeadSink {
    inboxes: Arc<std::sync::Mutex<Vec<usize>>>,
    heads: Arc<std::sync::Mutex<Vec<usize>>>,
}
impl SnapshotSink for HeadSink {
    fn record(&mut self, _record: Record) {}
    fn supports_clones(&self) -> bool {
        true
    }
    fn record_clones(&mut self, batch: Vec<CloneRecord>) -> Result<(), Vec<CloneRecord>> {
        self.inboxes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .extend(batch.iter().map(|r| Arc::as_ptr(&r.inbox) as usize));
        Ok(())
    }
    #[cfg(any(test, feature = "test-hooks"))]
    fn set_clone_head(&self, head: usize) {
        self.heads
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(head);
    }
}

/// B.7 / MED-1 (L1): the pump's head hook publishes **this** store's head, not
/// the thread-oldest store's. Store B attaches first, so a thread-wide
/// `debug_open_inboxes().first()` would publish B's head when store A pumps.
/// Guard: the owner filter in `KvStore::snapshot_pump`'s head hook
/// (`debug_open_inboxes_for(self.owner)`). With `.first()`, `heads_a` gets B's
/// inbox and the assertion fails.
///
/// L3: the two stores use two DISTINCT `Run`s, so the `start_snapshot_run`
/// assertion must be owner-scoped (`open_count_for(self.owner)`). With the old
/// thread-wide `open_count()` it would fire when store A starts while store B's
/// clone of another run is open. The head/owner question under test is a
/// separate concern (each store keeps its own `Db` snapshot sink).
#[test]
fn clone_head_hook_is_owner_scoped() {
    let mut store_a = KvStore::new();
    let mut store_b = KvStore::new();
    let inboxes_a = Arc::new(std::sync::Mutex::new(Vec::new()));
    let heads_a = Arc::new(std::sync::Mutex::new(Vec::new()));
    let inboxes_b = Arc::new(std::sync::Mutex::new(Vec::new()));
    let heads_b = Arc::new(std::sync::Mutex::new(Vec::new()));
    let run_a = view::new_run();
    let run_b = view::new_run();
    // One field larger than a copy step, so the pump below opens a partial
    // instead of draining (and sealing) the clone: the head must still be open
    // when the hook runs.
    let value_len = if cfg!(miri) { 128 * 1024 } else { 512 * 1024 };
    let make_head = |store: &mut KvStore, key: &[u8]| {
        let mut h = store.db(0).expect("db").hash_create(key);
        h.set(b"f0", &vec![b'v'; value_len], -1, false);
    };
    // B first: its clone is the thread-wide (unscoped) head.
    make_head(&mut store_b, b"hb");
    store_b.db(0).expect("db").start_snapshot_run(
        Box::new(HeadSink {
            inboxes: Arc::clone(&inboxes_b),
            heads: Arc::clone(&heads_b),
        }),
        DEFAULT_CLONE_MAX_BYTES,
        &run_b,
    );
    make_head(&mut store_a, b"ha");
    store_a.db(0).expect("db").start_snapshot_run(
        Box::new(HeadSink {
            inboxes: Arc::clone(&inboxes_a),
            heads: Arc::clone(&heads_a),
        }),
        DEFAULT_CLONE_MAX_BYTES,
        &run_a,
    );
    let inbox_a = inboxes_a.lock().unwrap_or_else(|e| e.into_inner()).clone();
    let inbox_b = inboxes_b.lock().unwrap_or_else(|e| e.into_inner()).clone();
    assert_eq!(inbox_a.len(), 1, "store A attached exactly one clone");
    assert_eq!(inbox_b.len(), 1, "store B attached exactly one clone");
    assert_ne!(inbox_a[0], inbox_b[0], "the two stores have distinct heads");
    // Precondition: the thread-wide head is B's clone, and the owner-scoped
    // query already sees only A's.
    assert_eq!(
        view::debug_open_inboxes().first().copied(),
        Some(inbox_b[0]),
        "B's clone is the thread-wide (unscoped) head"
    );
    assert_eq!(
        view::debug_open_inboxes_for(store_a.owner()),
        inbox_a,
        "the owner-scoped query returns only A's head"
    );
    // Trigger: store A's own pump must publish A's head on A's sink.
    let refusals = crate::debug_pump_refusals();
    store_a.snapshot_pump(Instant::now());
    assert_eq!(
        crate::debug_pump_refusals(),
        refusals,
        "store A's pump was not refused (no foreign Db)"
    );
    let published = heads_a.lock().unwrap_or_else(|e| e.into_inner()).clone();
    assert!(
        published.contains(&inbox_a[0]),
        "store A's pump publishes A's head, got {published:?} expected {:?}",
        inbox_a[0]
    );
    assert!(
        !published.contains(&inbox_b[0]),
        "store A's pump must not publish store B's head"
    );
    assert!(
        heads_b.lock().unwrap_or_else(|e| e.into_inner()).is_empty(),
        "store B's sink was never touched by store A's pump"
    );
    abort_all();
    assert_eq!(view::open_count(), 0, "every clone is closed");
}

/// The attach guard: a sink refusal aborts the run and unmarks every table
/// attached so far. Guard: `AttachGuard`'s `Drop`/refusal abort; without it
/// `open_count()` stays 1 and the table stays marked.
#[test]
fn attach_guard_on_sink_refusal() {
    let mut db = Db::new();
    make_hash(&mut db, b"h", 4, true);
    assert!(db.large.contains(b"h".as_slice()), "the key is indexed");
    let entry = db.keys.get(b"h").expect("hash");
    let ht = entry.value_ptr().as_ptr() as *const Hashtable;
    let run = view::new_run();
    db.start_snapshot_run(
        Box::new(RefuseSink::default()),
        DEFAULT_CLONE_MAX_BYTES,
        &run,
    );
    assert_eq!(view::open_count(), 0, "the guard aborts the run");
    assert_eq!(view::run_open(run.id()), 0);
    // SAFETY: the table is live and owned by `db`.
    assert!(
        !unsafe { view::hashtable_is_marked(ht) },
        "the refused table is unmarked"
    );
    assert_eq!(run.bytes(), 0, "no clone charge survives the refusal");
    let _ = db.abort_snapshot();
}

/// Attach re-validates every index entry and SKIPS, never asserts, a stale one:
/// shrunk below the threshold, listpack-encoded, deleted, and one that another
/// thread's registry already marked (the MOVEd-in shape). Only the real large
/// hashtable is attached.
#[test]
fn attach_skips_stale_index_keys() {
    // The cross-thread attach hits `attach_in`'s production debug assertion
    // that the process-global bio hooks are installed; install them first.
    lazyfree::install_view_bio_hooks().expect("install view bio hooks");
    let mut db = Db::new();
    make_hash(&mut db, b"real", 4, true);
    make_small_hashtable_hash(&mut db, b"small");
    make_listpack_hash(&mut db, b"lp");
    db.debug_index_large_key(b"small");
    db.debug_index_large_key(b"lp");
    db.debug_index_large_key(b"gone");

    // A table another thread has marked: it is indexed here but must be
    // skipped (the destination Db did not attach it).
    make_hash(&mut db, b"marked", 4, true);
    let marked_ptr = db
        .keys
        .get(b"marked")
        .expect("marked hash")
        .value_ptr()
        .as_ptr() as *mut Hashtable;
    let marked_run = view::new_run();
    let marked_owner = view::new_owner();
    let (attached_tx, attached_rx) = std::sync::mpsc::channel();
    let (abort_tx, abort_rx) = std::sync::mpsc::channel();
    let p = SendPtr(marked_ptr);
    let other = std::thread::spawn(move || {
        // `into_ptr` consumes the wrapper, so the closure captures the `Send`
        // wrapper rather than its raw `Copy` field (disjoint capture).
        let ht = p.into_ptr();
        // SAFETY: the table is live and owned by the main thread's `Db`; no
        // write handle is live, and this thread only attaches then aborts.
        let _inbox = unsafe {
            view::attach_in(
                ht,
                &marked_run,
                marked_owner,
                view::CloneHead {
                    type_byte: hash::RDB_TYPE_HASH,
                    len: 5,
                    with_expiry: false,
                },
            )
        };
        attached_tx.send(()).expect("signal attach");
        abort_rx.recv().expect("wait for abort");
        view::abort_run(marked_run.id());
    });
    attached_rx.recv().expect("other thread attached");

    let run = view::new_run();
    let batches = Arc::new(std::sync::Mutex::new(Vec::new()));
    db.start_snapshot_run(
        Box::new(CaptureSink {
            batches: Arc::clone(&batches),
        }),
        DEFAULT_CLONE_MAX_BYTES,
        &run,
    );
    let batch = {
        let guard = batches.lock().unwrap_or_else(|e| e.into_inner());
        guard
            .iter()
            .flat_map(|b| {
                b.iter().map(|r| CloneRecord {
                    db: r.db,
                    key: r.key.clone(),
                    expire: r.expire,
                    inbox: Arc::clone(&r.inbox),
                })
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(batch.len(), 1, "only the real large hashtable attaches");
    assert_eq!(batch[0].key.as_ref(), b"real");
    assert_eq!(view::run_open(run.id()), 1);
    view::abort_run(run.id());
    assert_eq!(view::open_count(), 0);
    abort_tx.send(()).expect("tell the other thread to abort");
    other.join().expect("attach thread");
    assert_eq!(view::open_count(), 0, "the other thread's clone is closed");
}

/// A non-clone sink (KSS) never attaches: it encodes the collection inline and
/// the dump holds a whole-value record (invariant #10). Guard: `supports_clones`
/// returning false for KSS; with it true the attach would open a clone.
#[test]
fn kss_sink_never_attaches() {
    let _serial = lazyfree::SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let _bio = lazyfree::BioGuard::new();
    let path = artifact("kss-no-attach");
    let mut db = Db::new();
    make_hash(&mut db, b"h", 4, true);
    let (sink, handle) =
        snapshot_stream::writer_with_cap(&path, 8 << 20, 512 << 20).expect("kss writer");
    let run = view::new_run();
    db.start_snapshot_run(sink, DEFAULT_CLONE_MAX_BYTES, &run);
    assert_eq!(view::open_count(), 0, "a KSS sink never attaches");
    assert_eq!(db.snapshot_views_attached(), 0);
    finish_with_writer(&mut db);
    handle.wait().expect("kss dump commits");
    let records = snapshot_stream::load(&path).expect("load kss");
    assert_eq!(records.len(), 1, "the hash is written as one whole record");
    assert_eq!(records[0].key, b"h");
    assert!(!records[0].value.is_empty());
    assert_eq!(run.bytes(), 0);
    std::fs::remove_file(&path).expect("remove dump");
}

/// Invariant #12: back-pressure counts unwritten clone bytes, not the pin. A
/// deleted 8 MiB attached hash is fully pinned, so with a 1 MiB limit the sink
/// must NOT report back-pressure. Guard: `clone_unwritten` (bytes - pin); using
/// the run's total bytes makes this back-pressured.
#[cfg(not(miri))]
#[test]
fn pin_does_not_backpressure() {
    let _serial = lazyfree::SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let _bio = lazyfree::BioGuard::new();
    lazyfree::ensure_started();
    let path = artifact("pin-no-bp");
    let mut store = KvStore::new();
    {
        let db = store.db(0).expect("db");
        let mut h = db.hash_create(b"h");
        for i in 0..8 {
            h.set(
                format!("f{i}").as_bytes(),
                &vec![b'p'; 1024 * 1024],
                -1,
                false,
            );
        }
    }
    let (sink, handle) =
        writer_rdb_with_cap(&path, 1 << 20, 512 << 20, counts_for(1), None).expect("rdb writer");
    let run = view::new_run();
    store
        .db(0)
        .expect("db")
        .start_snapshot_run(sink, DEFAULT_CLONE_MAX_BYTES, &run);
    {
        let db = store.db(0).expect("db");
        db.set_allow_async(true);
        assert!(db.delete(b"h"), "the attached hash is deleted");
    }
    assert!(run.pin() > 0, "the adopted table is pinned");
    assert!(
        run.unwritten() < 1 << 20,
        "the pin is not part of the unwritten total"
    );
    assert!(
        !store.db(0).expect("db").snapshot_backpressured(),
        "a pinned table does not back-pressure"
    );
    // Drive traversal AND keep pumping the pinned reclaim: `finish_snapshot`
    // can commit while the pinned clone is still reclaiming, and the writer
    // then blocks on that clone until the pump seals it.
    let end = deadline();
    loop {
        if store.db(0).expect("db").snapshot_scan_finished() && view::run_open(run.id()) == 0 {
            break;
        }
        assert!(Instant::now() < end, "pinned clone never finished");
        store.snapshot_pump(Instant::now() + Duration::from_millis(20));
        if !store.db(0).expect("db").snapshot_scan_finished() {
            store.db(0).expect("db").snapshot_step();
        }
    }
    // Finish may still report "active" while the writer drains the last
    // unwritten clone items; retry instead of committing under a live writer.
    loop {
        if store.db(0).expect("db").finish_snapshot().is_some() {
            break;
        }
        assert!(Instant::now() < end, "finish never completed");
        std::thread::yield_now();
    }
    handle.wait().expect("dump commits");
    assert!(lazyfree::drain(Duration::from_secs(60)));
    wait_charges_zero(&run);
    assert_eq!(run.bytes(), 0);
    assert_eq!(run.pin(), 0);
    std::fs::remove_file(&path).expect("remove dump");
}

/// G14 / C5 (2b): a parked executor pumps the head clone. A 100 MB head clone
/// is unsealed; an over-cap record queued behind it holds the writer's over-cap
/// slot, so the executor's next over-cap record parks in
/// `wait_not_hard_blocked`. The pump inside that wait seals the clone, the
/// writer reaches the slot, and the wait returns. Guard: the `pump_in_wait()`
/// call in `Shared::wait_not_hard_blocked`; without it the wait never returns
/// (the test's own 5 s bound fails) because nothing else pumps.
///
/// `q8` separates the always-run liveness gate from the `#[ignore]` 100 MiB
/// release acceptance: only the latter asserts the ADR's "< 1 s" Q8 bound, so
/// a loaded parallel release run cannot flake the always-run test.
fn g14_parked_executor_pumps_the_head_clone_impl(q8: bool) {
    let _serial = lazyfree::SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let _bio = lazyfree::BioGuard::new();
    lazyfree::ensure_started();
    let path = artifact("g14-parked");
    // Native: 200 × 512 KiB ≈ 100 MiB. Miri: 8 × 16 KiB = 128 KiB (the copy
    // step and the whole test stay bounded).
    let (fields, value_len) = if cfg!(miri) {
        (8, 16 * 1024)
    } else {
        (200, 512 * 1024)
    };
    let mut store = KvStore::new();
    {
        let db = store.db(0).expect("db");
        let mut h = db.hash_create(b"h");
        for i in 0..fields {
            h.set(
                format!("f{i:04}").as_bytes(),
                &vec![b'v'; value_len],
                -1,
                false,
            );
        }
    }
    // A small hard cap makes the two trailing strings over-cap records; they
    // are queued *behind* the head clone.
    // `writer_rdb_with_cap(path, limit, hard_cap, ..)`: the hard cap makes the
    // trailing strings over-cap records; the large limit keeps back-pressure out.
    let (sink, handle) =
        writer_rdb_with_cap(&path, 512 << 20, 64 * 1024, counts_for(3), None).expect("rdb writer");
    let wait = sink.hard_wait_handle().expect("writer has a wait handle");
    let shared: Rc<RefCell<Box<dyn SnapshotSink>>> = Rc::new(RefCell::new(sink));
    let cancelled = Rc::new(std::cell::Cell::new(false));
    let run = view::new_run();
    store.db(0).expect("db").start_snapshot_run(
        Box::new(SharedForwardSink::new(shared.clone(), cancelled.clone())),
        DEFAULT_CLONE_MAX_BYTES,
        &run,
    );
    assert_eq!(view::run_open(run.id()), 1, "the head clone is open");
    // Incompressible payloads: an all-'x' value would LZF below the 64 KiB cap
    // and never hold the over-cap slot.
    let mut x = 0x9e37_79b9u32;
    let mut incompressible = |len: usize| {
        (0..len)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 17;
                x ^= x << 5;
                (x & 0xff) as u8
            })
            .collect::<Vec<u8>>()
    };
    let big1 = incompressible(128 * 1024);
    assert_eq!(
        shared
            .borrow_mut()
            .record_raw(0, b"big1", ValueRef::Bytes(&big1), None),
        snapshot_stream::SinkRecord::Admitted,
        "the first over-cap record owns the slot behind the unsealed clone"
    );
    assert!(
        shared.borrow().hard_blocked(),
        "the over-cap slot is held by a record behind the unsealed clone"
    );
    let big2 = incompressible(128 * 1024);
    assert_eq!(
        shared
            .borrow_mut()
            .record_raw(0, b"big2", ValueRef::Bytes(&big2), None),
        snapshot_stream::SinkRecord::Busy,
        "the executor's next over-cap record must park"
    );
    let parks0 = wait.test_gate_parks();
    let wakes0 = wait.test_gate_wakes();
    // Bounded RED: with the pump removed the wait parks until this deadline and
    // returns false, so the test fails in <= 5 s instead of hanging CI. Miri is
    // not wall-clock timeable, so it gets the Miri wait budget instead.
    let wait_bound = if cfg!(miri) {
        Duration::from_secs(crate::MIRI_WAIT_SECS)
    } else {
        Duration::from_secs(5)
    };
    snapshot_stream::set_test_wait_deadline(Some(Instant::now() + wait_bound));
    let started = Instant::now();
    let released = wait.wait_not_hard_blocked(Some(store.owner()));
    snapshot_stream::set_test_wait_deadline(None);
    let elapsed = started.elapsed();
    assert!(
        released,
        "G14 bounded: the wait-loop pump released the slot within 5 s (a pump-less wait times out)"
    );
    assert!(
        wait.test_gate_parks() > parks0,
        "the executor actually parked in wait_not_hard_blocked"
    );
    assert!(
        wait.test_gate_wakes() > wakes0,
        "a wait_timeout in the over-cap gate actually returned (a real park, not just entering the branch)"
    );
    assert_eq!(
        view::run_open(run.id()),
        0,
        "the head clone sealed while the executor was parked"
    );
    // Q8: only the ignored 100 MiB release gate asserts the ADR's "< 1 s"
    // acceptance. Debug keeps the 5 s liveness/regression bound (the
    // unoptimised copy is slower); Miri is not wall-clock timeable and keeps
    // its budget.
    eprintln!("G14 elapsed: {elapsed:?} q8={q8}");
    #[cfg(all(not(miri), not(debug_assertions)))]
    if q8 {
        assert!(
            elapsed < Duration::from_secs(1),
            "Q8 G14 acceptance: a 100 MB head clone completes in < 1 s in release, took {elapsed:?}"
        );
    }
    #[cfg(not(miri))]
    assert!(
        elapsed < Duration::from_secs(5),
        "G14 regression bound: a 100 MB head clone completes in < 5 s, took {elapsed:?}"
    );
    #[cfg(miri)]
    assert!(
        elapsed < Duration::from_secs(crate::MIRI_WAIT_SECS),
        "G14 Miri bound: a 100 MB head clone completes in < {} s, took {elapsed:?}",
        crate::MIRI_WAIT_SECS
    );
    // The second record is admitted now that the writer popped the first.
    assert_eq!(
        shared
            .borrow_mut()
            .record_raw(0, b"big2", ValueRef::Bytes(&big2), None),
        snapshot_stream::SinkRecord::Admitted
    );
    // Clean up: abort the traversal, discard the queued records, join the writer.
    let sink = store.db(0).expect("db").abort_snapshot();
    assert!(sink.is_some(), "the traversal snapshot was still active");
    shared.borrow_mut().finish(false);
    drop(sink);
    drop(shared);
    drop(cancelled);
    let _ = handle.wait();
    assert_eq!(view::open_count(), 0, "abort left no clone open");
    wait_charges_zero(&run);
    // The run was aborted, so no dump was committed.
    let _ = std::fs::remove_file(&path);
}

/// The always-run G14 liveness gate: the 5 s bound only. A loaded parallel
/// release run cannot flake it on the Q8 `< 1 s` acceptance.
#[test]
fn g14_parked_executor_pumps_the_head_clone() {
    g14_parked_executor_pumps_the_head_clone_impl(false);
}

/// The true G14 scale (100 MiB) with the ADR Q8 `< 1 s` release acceptance
/// (mirrors the server's `_100mb` pair). Ignored by default; run explicitly in
/// release with no other heavy job running.
#[test]
#[ignore = "100 MiB G14 measurement; run explicitly in release"]
fn g14_parked_executor_pumps_the_head_clone_100mb() {
    g14_parked_executor_pumps_the_head_clone_impl(true);
}

/// Aborting with items still queued discharges every charge: after the bio
/// drain `run.bytes() == 0` and `SnapshotBuffer` is at baseline. The wrapper
/// retains the inboxes, so this only holds if `discard_queued` takes the items
/// (`take_items`) instead of dropping the `Arc`. Guard: the `Chunk::Clone` arm
/// of `discard_queued`.
#[test]
fn abort_leaves_charge() {
    let _serial = lazyfree::SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let _bio = lazyfree::BioGuard::new();
    lazyfree::ensure_started();
    let path = artifact("abort-charge");
    let mut store = KvStore::new();
    make_hash(store.db(0).expect("db"), b"h", 4, true);
    let baseline = category_bytes(Category::SnapshotBuffer);
    let (sink, handle) =
        writer_rdb_with_cap(&path, 8 << 20, 512 << 20, counts_for(1), None).expect("rdb writer");
    // Keep the writer from popping the placeholder, so the items pile up in the
    // inbox while the executor pumps to seal.
    handle.test_hold_writer(true);
    let kept = Arc::new(std::sync::Mutex::new(Vec::new()));
    let wrapped = ForwardSink {
        inner: sink,
        kept: Arc::clone(&kept),
    };
    let run = view::new_run();
    store
        .db(0)
        .expect("db")
        .start_snapshot_run(Box::new(wrapped), DEFAULT_CLONE_MAX_BYTES, &run);
    let end = deadline();
    while view::run_open(run.id()) > 0 {
        assert!(Instant::now() < end, "clone never sealed");
        store.snapshot_pump(Instant::now() + Duration::from_millis(20));
    }
    assert!(kept.lock().unwrap()[0].queued() > 0, "items are queued");
    let jobs0 = lazyfree::clone_item_jobs_done();
    let inline0 = lazyfree::clone_item_inline_drops();
    // Abort the snapshot and its queued clone chunk.
    let sink = store.db(0).expect("db").abort_snapshot();
    assert!(sink.is_some(), "the snapshot was still active");
    drop(sink);
    handle.test_hold_writer(false);
    let _ = handle.wait();
    assert!(lazyfree::drain(Duration::from_secs(if cfg!(miri) {
        crate::MIRI_WAIT_SECS
    } else {
        30
    })));
    wait_charges_zero(&run);
    assert_eq!(run.bytes(), 0, "discarded items discharged on bio");
    assert!(
        lazyfree::clone_item_jobs_done() - jobs0 >= 1,
        "the discarded items ran as a bio CloneItems job"
    );
    assert_eq!(
        lazyfree::clone_item_inline_drops(),
        inline0,
        "the items were not dropped inline on the executor"
    );
    assert_eq!(
        category_bytes(Category::SnapshotBuffer),
        baseline,
        "SnapshotBuffer is back at baseline"
    );
    assert_eq!(view::open_count(), 0);
    let _ = std::fs::remove_file(&path);
}

/// A writer parked in `pop_wait` on an unsealed, empty inbox exits with "clone
/// aborted" after `abort_run`. Guard: the per-wait `inbox.is_aborted()` re-check
/// (and its `Pop::Aborted` return); without it the writer spins and the bounded
/// wait fails (5 s native / `MIRI_WAIT_SECS` under Miri).
#[test]
fn abort_with_parked_writer() {
    let _serial = lazyfree::SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let _bio = lazyfree::BioGuard::new();
    lazyfree::ensure_started();
    let path = artifact("parked-writer");
    let mut store = KvStore::new();
    make_hash(store.db(0).expect("db"), b"h", 4, true);
    let (sink, handle) =
        writer_rdb_with_cap(&path, 8 << 20, 512 << 20, counts_for(1), None).expect("rdb writer");
    let run = view::new_run();
    store
        .db(0)
        .expect("db")
        .start_snapshot_run(sink, DEFAULT_CLONE_MAX_BYTES, &run);
    // Wait until the writer is provably inside `write_clone`, parked on the
    // empty inbox (do NOT pump: the clone stays unsealed).
    let end =
        Instant::now() + Duration::from_secs(if cfg!(miri) { crate::MIRI_WAIT_SECS } else { 5 });
    while handle.test_clone_parks() == 0 {
        assert!(
            Instant::now() < end,
            "the writer never parked in the clone inbox"
        );
        std::thread::yield_now();
    }
    view::abort_run(run.id());
    while !handle.is_finished() {
        assert!(Instant::now() < end, "the aborted writer never exited");
        std::thread::yield_now();
    }
    let err = handle.wait().expect_err("an aborted clone fails the dump");
    assert!(
        err.to_string().contains("clone aborted"),
        "unexpected writer error: {err}"
    );
    let _ = store.db(0).expect("db").abort_snapshot();
    assert!(lazyfree::drain(Duration::from_secs(if cfg!(miri) {
        crate::MIRI_WAIT_SECS
    } else {
        30
    })));
    wait_charges_zero(&run);
    assert_eq!(run.bytes(), 0);
    assert_eq!(view::open_count(), 0);
    let _ = std::fs::remove_file(&path);
}

/// C1: FLUSHDB (sync) with an attached table aborts it, so `open_count() == 0`
/// before the old Db frees its tables inline.
#[test]
fn flush_sync_aborts_attached_table() {
    let mut db = Db::new();
    make_hash(&mut db, b"h", 4, true);
    let run = view::new_run();
    let batches = Arc::new(std::sync::Mutex::new(Vec::new()));
    db.start_snapshot_run(
        Box::new(CaptureSink {
            batches: Arc::clone(&batches),
        }),
        DEFAULT_CLONE_MAX_BYTES,
        &run,
    );
    assert_eq!(view::run_open(run.id()), 1);
    db.flush();
    assert_eq!(view::open_count(), 0, "flush aborts the clone");
    assert_eq!(view::run_open(run.id()), 0);
    assert!(db.large.is_empty(), "the flushed Db starts empty");
    assert_eq!(run.bytes(), 0);
}

/// C1: SWAPDB with an attached table aborts it before the Db structs move.
#[test]
fn swapdb_aborts_attached_table() {
    let mut store = KvStore::new();
    make_hash(store.db(0).expect("db"), b"h", 4, true);
    let run = view::new_run();
    let batches = Arc::new(std::sync::Mutex::new(Vec::new()));
    store.db(0).expect("db").start_snapshot_run(
        Box::new(CaptureSink {
            batches: Arc::clone(&batches),
        }),
        DEFAULT_CLONE_MAX_BYTES,
        &run,
    );
    assert_eq!(view::run_open(run.id()), 1);
    assert!(store.swap_dbs(0, 1));
    assert_eq!(view::open_count(), 0, "SWAPDB aborts the clone");
    assert_eq!(view::run_open(run.id()), 0);
    assert_eq!(run.bytes(), 0);
}

/// C1 tail case: `abort_snapshot()` with `self.snapshot == None` still aborts
/// the clones (they outlive `finish_snapshot`).
#[test]
fn abort_snapshot_tail_still_aborts_clones() {
    let mut db = Db::new();
    make_hash(&mut db, b"h", 4, true);
    let path = artifact("tail-abort");
    let (sink, handle) =
        writer_rdb_with_cap(&path, 8 << 20, 512 << 20, counts_for(1), None).expect("rdb writer");
    let run = view::new_run();
    db.start_snapshot_run(sink, DEFAULT_CLONE_MAX_BYTES, &run);
    assert_eq!(view::run_open(run.id()), 1);
    // Commit the traversal; the clone is still open (unsealed).
    let _sink = db.finish_snapshot().expect("finish commits");
    assert!(db.snapshot.is_none());
    assert_eq!(
        view::run_open(run.id()),
        1,
        "the clone is still open in the tail"
    );
    // The snapshot is gone; a plain abort must still reach the clone.
    let tail = db.abort_snapshot();
    assert!(tail.is_none(), "there is no Db snapshot left to take");
    assert_eq!(view::open_count(), 0, "the tail abort closes the clone");
    let _ = handle.wait();
    let _ = std::fs::remove_file(&path);
}

// ---------------------------------------------------------------------------
// H1: one Run spans the whole save (one attach per Db)
// ---------------------------------------------------------------------------

/// The server hands every Db a `DbSink` sharing one writer. This test double
/// mirrors that shape: one `StreamSink` behind an `Rc<RefCell<..>>`, one
/// forwarding box per Db, and `finish(true)` is a no-op — only a failure sets
/// `cancelled`; the shared sink is finished ONCE after the last Db.
struct SharedForwardSink {
    shared: Rc<RefCell<Box<dyn SnapshotSink>>>,
    cancelled: Rc<std::cell::Cell<bool>>,
}
impl SharedForwardSink {
    fn new(
        shared: Rc<RefCell<Box<dyn SnapshotSink>>>,
        cancelled: Rc<std::cell::Cell<bool>>,
    ) -> Self {
        Self { shared, cancelled }
    }
}
impl SnapshotSink for SharedForwardSink {
    fn record(&mut self, record: Record) {
        self.shared.borrow_mut().record(record);
    }
    fn supports_clones(&self) -> bool {
        self.shared.borrow().supports_clones()
    }
    fn record_clones(&mut self, batch: Vec<CloneRecord>) -> Result<(), Vec<CloneRecord>> {
        self.shared.borrow_mut().record_clones(batch)
    }
    fn record_streamed(
        &mut self,
        record: Box<dyn crate::StreamedRecord>,
    ) -> snapshot_stream::StreamedStatus {
        self.shared.borrow_mut().record_streamed(record)
    }
    fn blob_format(&self) -> BlobFormat {
        self.shared.borrow().blob_format()
    }
    fn record_encoded(
        &mut self,
        db: u32,
        key: &[u8],
        expire: Option<i64>,
        encoded: Vec<u8>,
        slot: Option<snapshot_stream::OverCapSlot>,
    ) {
        self.shared
            .borrow_mut()
            .record_encoded(db, key, expire, encoded, slot);
    }
    fn hard_cap(&self) -> usize {
        self.shared.borrow().hard_cap()
    }
    fn try_acquire_slot(&self) -> snapshot_stream::Acquire {
        self.shared.borrow().try_acquire_slot()
    }
    fn record_raw(
        &mut self,
        db: u32,
        key: &[u8],
        value: ValueRef<'_>,
        expire: Option<i64>,
    ) -> snapshot_stream::SinkRecord {
        self.shared.borrow_mut().record_raw(db, key, value, expire)
    }
    fn backpressured(&self) -> bool {
        self.shared.borrow().backpressured()
    }
    fn hard_blocked(&self) -> bool {
        self.shared.borrow().hard_blocked()
    }
    fn park_not_hard_blocked(&self) -> bool {
        self.shared.borrow().park_not_hard_blocked()
    }
    fn wait_not_hard_blocked(&self) -> bool {
        self.shared.borrow().wait_not_hard_blocked()
    }
    fn abort_sink(&self) {
        self.shared.borrow().abort_sink();
    }
    fn aborted(&self) -> bool {
        self.shared.borrow().aborted()
    }
    fn hard_wait_handle(&self) -> Option<snapshot_stream::HardWaitHandle> {
        self.shared.borrow().hard_wait_handle()
    }
    fn reader_backpressured(&self) -> bool {
        self.shared.borrow().reader_backpressured()
    }
    fn failed(&self) -> bool {
        self.cancelled.get() || self.shared.borrow().failed()
    }
    #[cfg(any(test, feature = "test-hooks"))]
    fn set_clone_head(&self, head: usize) {
        self.shared.borrow().set_clone_head(head);
    }
    fn finish(&mut self, success: bool) {
        // Mirror the server's `DbSink::finish`: a success is a no-op (the
        // shared sink is finished once after the last Db); only a failure
        // cancels this Db.
        if !success {
            self.cancelled.set(true);
        }
    }
}

/// H1: the server starts ONE run and attaches once per Db in `dbs` order. The
/// second and third `start_snapshot_run` must see the earlier Dbs' clones (same
/// run), not a stale/foreign set. The StreamSink enqueues each batch as
/// `Chunk::Clone` in attach order, so the dump's value records span the Dbs in
/// attach order and every key appears exactly once.
#[test]
fn attach_across_dbs_in_one_run() {
    let _serial = lazyfree::SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let _bio = lazyfree::BioGuard::new();
    lazyfree::ensure_started();
    let path = artifact("multi-db");
    let dbs = [0u32, 1, 2];
    let mut store = KvStore::new();
    for &db in &dbs {
        // The SAME key name in every Db: the exactly-once check must key on
        // `(db, key)`, not on the key alone (M3).
        make_hash(store.db(db).expect("db"), b"h", 4, true);
        make_set(store.db(db).expect("db"), b"s", 4, true);
    }
    // Non-attached small keys in the later Dbs: a hash listpack, an intset, a
    // listpack set and a string. Their whole-value traversal records only land
    // after the later Db's SELECTDB, so the shared sink must stay open past
    // Db 0 (the server `DbSink::finish(true)` no-op shape).
    for db in [1u32, 2] {
        let d = store.db(db).expect("db");
        make_listpack_hash(d, b"lph");
        make_intset(d, b"is");
        make_listpack_set(d, b"lps");
        d.set(b"str", b"small", None);
    }
    // Capture the pre-images before attach.
    let mut pre: Vec<Expected> = Vec::new();
    for &db in &dbs {
        for &prefix in b"hs" {
            let key = [prefix];
            let expire = store.db(db).expect("db").expire(&key);
            let value = if prefix == b'h' {
                crate::rdb_probe::DumpValue::Hash(crate::rdb_probe::expected_hash(
                    store.db(db).expect("db"),
                    &key,
                ))
            } else {
                crate::rdb_probe::DumpValue::Set(crate::rdb_probe::expected_set(
                    store.db(db).expect("db"),
                    &key,
                ))
            };
            let type_byte = match &value {
                crate::rdb_probe::DumpValue::Hash(map) => hash_type_byte(map),
                _ => crate::set::RDB_TYPE_SET,
            };
            pre.push(Expected {
                db,
                key: key.to_vec(),
                value,
                expire,
                type_byte,
            });
        }
    }
    for db in [1u32, 2] {
        let d = store.db(db).expect("db");
        let expire = d.expire(b"lph");
        pre.push(Expected {
            db,
            key: b"lph".to_vec(),
            value: crate::rdb_probe::DumpValue::Hash(crate::rdb_probe::expected_hash(d, b"lph")),
            expire,
            type_byte: 16,
        });
        let expire = d.expire(b"is");
        pre.push(Expected {
            db,
            key: b"is".to_vec(),
            value: crate::rdb_probe::DumpValue::Set(crate::rdb_probe::expected_set(d, b"is")),
            expire,
            type_byte: 11,
        });
        let expire = d.expire(b"lps");
        pre.push(Expected {
            db,
            key: b"lps".to_vec(),
            value: crate::rdb_probe::DumpValue::Set(crate::rdb_probe::expected_set(d, b"lps")),
            expire,
            type_byte: 20,
        });
        let expire = d.expire(b"str");
        pre.push(Expected {
            db,
            key: b"str".to_vec(),
            value: crate::rdb_probe::DumpValue::String(b"small".to_vec()),
            expire,
            type_byte: 0,
        });
    }
    let mut counts = [(0usize, 0usize); 16];
    for &db in &dbs {
        let d = store.db(db).expect("db");
        counts[db as usize] = (d.len(), d.expire_count());
    }
    let (sink, handle) =
        writer_rdb_with_cap(&path, 8 << 20, 512 << 20, counts, None).expect("rdb writer");
    let sink = Rc::new(RefCell::new(sink));
    let cancelled = Rc::new(std::cell::Cell::new(false));
    let run = view::new_run();
    for &db in &dbs {
        store.db(db).expect("db").start_snapshot_run(
            Box::new(SharedForwardSink::new(
                Rc::clone(&sink),
                Rc::clone(&cancelled),
            )),
            DEFAULT_CLONE_MAX_BYTES,
            &run,
        );
    }
    assert_eq!(
        view::run_open(run.id()),
        6,
        "all six clones belong to the run"
    );
    assert_eq!(view::open_count(), 6);
    let end = deadline();
    while view::run_open(run.id()) > 0 {
        assert!(Instant::now() < end, "clones never sealed");
        store.snapshot_pump(Instant::now() + Duration::from_millis(20));
    }
    let mut finished = Vec::new();
    for &db in &dbs {
        loop {
            if let Some(s) = store.db(db).expect("db").finish_snapshot() {
                finished.push(s);
                break;
            }
            assert!(Instant::now() < end, "finish never completed");
            store.snapshot_pump(Instant::now() + Duration::from_millis(20));
        }
    }
    assert!(
        !cancelled.get(),
        "no Db cancelled the save (finish(true) is a no-op)"
    );
    // The server finishes the SHARED sink once, after the last Db.
    sink.borrow_mut().finish(true);
    handle.wait().expect("dump commits");
    drop(finished);
    drop(sink);
    let dump = std::fs::read(&path).expect("dump");
    let (_, db_order) = crate::rdb_probe::records_by_key(&dump).expect("parse the multi-Db dump");
    // The clone placeholders span the Dbs in attach order (invariant #3). The
    // later Dbs' traversal records follow them, so the full group sequence is
    // not simply `dbs`; the first `dbs.len()` groups still are.
    let mut groups = Vec::new();
    for db in db_order {
        if groups.last() != Some(&db) {
            groups.push(db);
        }
    }
    assert_eq!(
        &groups[..dbs.len()],
        &dbs[..],
        "clone placeholders span Dbs in attach order"
    );
    for &db in &dbs {
        assert!(groups.contains(&db), "Db {db} has value records");
    }
    // Every pre-image `(db, key)` exactly once, no other record, equal content
    // (the db-aware exactly-once check exercises the later-Db SELECTDB and
    // traversal records, including the small encodings).
    assert_dump_preimage(&dump, &pre);
    assert_eq!(run.bytes(), 0, "every charge discharged");
    assert_eq!(run.pin(), 0);
    assert_eq!(view::open_count(), 0, "no clone left open");
    let _ = std::fs::remove_file(&path);
}

/// Serialises the reads of the process-global legacy-refusal counter, so a
/// libtest process (which runs both default-build tests together) cannot
/// interleave the two deltas.
static LEGACY_ORPHAN_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// H1 companion: a clone left open by ANOTHER run means the previous save has
/// not finished; `begin_snapshot`'s `SameRun` guard aborts it before the second
/// run's bump (the old `debug_assert_eq!` is gone, DR1). The stale table is
/// unmarked and the second save attaches its own table.
///
/// Guard: the `BumpGuard::SameRun` check in `begin_snapshot`.
#[test]
fn attach_with_another_runs_clone_open_refuses() {
    let mut store = KvStore::new();
    make_hash(store.db(0).expect("db"), b"h0", 4, true);
    make_hash(store.db(1).expect("db"), b"h1", 4, true);
    let batches = Arc::new(std::sync::Mutex::new(Vec::new()));
    let stale = view::new_run();
    store.db(0).expect("db").start_snapshot_run(
        Box::new(CaptureSink {
            batches: Arc::clone(&batches),
        }),
        DEFAULT_CLONE_MAX_BYTES,
        &stale,
    );
    assert_eq!(view::run_open(stale.id()), 1, "the stale clone is open");
    let run = view::new_run();
    let _serial = LEGACY_ORPHAN_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let before = crate::debug_legacy_orphan_refusals();
    store.db(1).expect("db").start_snapshot_run(
        Box::new(CaptureSink {
            batches: Arc::clone(&batches),
        }),
        DEFAULT_CLONE_MAX_BYTES,
        &run,
    );
    let after = crate::debug_legacy_orphan_refusals();
    drop(_serial);
    assert_eq!(
        after,
        before + 1,
        "the legacy guard aborts another run's open clone before the bump"
    );
    assert_eq!(
        view::run_open(stale.id()),
        0,
        "the stale run's clone is aborted"
    );
    assert_eq!(
        view::run_open(run.id()),
        1,
        "the second run attaches its own table"
    );
    assert!(
        !Db::entry_is_marked(store.db(0).expect("db").keys.get(b"h0").expect("h0")),
        "the stale table is not left marked"
    );
    let _ = store.db(0).expect("db").abort_snapshot();
    let _ = store.db(1).expect("db").abort_snapshot();
    assert_eq!(view::open_count(), 0, "every clone is closed");
}

/// L3: a foreign bio-hook set is a wiring bug. The report prints at most once
/// per process even though every Db of a save reaches the branch. Guard: the
/// process-wide `OnceLock` print gate (and the test-hook forced conflict).
#[cfg(debug_assertions)]
#[test]
fn view_bio_hook_conflict_reports_once() {
    let _serial = lazyfree::SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    lazyfree::force_view_bio_hook_conflict();
    let reports0 = hook_conflict_reports();
    let prints0 = hook_conflict_prints();
    // The print gate is process-wide, so an earlier test may already have
    // printed. Measure the deltas: every conflict branch is reached, but at
    // most one print happens over the whole process (order-independent).
    for i in 0..2u8 {
        let mut store = KvStore::new();
        make_hash(
            store.db(0).expect("db"),
            format!("hook{i}").as_bytes(),
            4,
            true,
        );
        let batches = Arc::new(std::sync::Mutex::new(Vec::new()));
        let run = view::new_run();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            store.db(0).expect("db").start_snapshot_run(
                Box::new(CaptureSink {
                    batches: Arc::clone(&batches),
                }),
                DEFAULT_CLONE_MAX_BYTES,
                &run,
            );
        }));
        assert!(result.is_err(), "the wiring-bug debug_assert fires");
        let _ = store.db(0).expect("db").abort_snapshot();
    }
    lazyfree::clear_view_bio_hook_conflict();
    assert_eq!(
        hook_conflict_reports() - reports0,
        2,
        "both Dbs reached the conflict branch"
    );
    let prints = hook_conflict_prints() - prints0;
    assert!(
        prints <= 1,
        "the report prints at most once per process (delta {prints})"
    );
    if prints0 == 0 {
        assert_eq!(prints, 1, "the first conflict in the process prints");
    }
}

// ---------------------------------------------------------------------------
// B.6 end-to-end marked_to_bio, and the G7 per-op set
// ---------------------------------------------------------------------------

fn make_many_hash(db: &mut Db) {
    let mut h = db.hash_create(b"h");
    for i in 0..65 {
        let value = if i == 0 {
            vec![b'v'; 70 * 1024]
        } else {
            format!("v{i}").into_bytes()
        };
        h.set(format!("f{i:02}").as_bytes(), &value, -1, false);
    }
}

fn make_many_set(db: &mut Db) {
    let first = vec![b's'; 70 * 1024];
    let mut w = db.set_create_for_add(b"s", &first, 65);
    // `set_create_for_add` creates the set EMPTY (the first member only picks
    // the encoding); add it explicitly.
    assert!(w.add(&first));
    for i in 1..65 {
        w.add(format!("m{i:02}").as_bytes());
    }
}

fn drive_to_finish(store: &mut KvStore, run: &view::Run) {
    let end = deadline();
    loop {
        let scan_done = { store.db(0).expect("db").snapshot_scan_finished() };
        if scan_done && view::run_open(run.id()) == 0 {
            break;
        }
        assert!(Instant::now() < end, "clone never finished");
        store.snapshot_pump(Instant::now() + Duration::from_millis(20));
        if !store.db(0).expect("db").snapshot_scan_finished() {
            store.db(0).expect("db").snapshot_step();
        }
    }
    loop {
        if store.db(0).expect("db").finish_snapshot().is_some() {
            break;
        }
        assert!(Instant::now() < end, "finish never completed");
        std::thread::yield_now();
    }
}

/// B.6 end-to-end: a >64-field hash and a >64-member set, each with one ≥64 KiB
/// entry, are attached, then UNLINKed with async free allowed. Both adopt on the
/// executor, the reclaim goes to bio (`view_jobs_done` ≥ 2), the dump is the
/// pre-image, and `run.bytes() == 0`.
#[test]
fn marked_to_bio_hash_and_set() {
    let _serial = lazyfree::SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let _bio = lazyfree::BioGuard::new();
    lazyfree::ensure_started();
    let path = artifact("marked-to-bio");
    let mut store = KvStore::new();
    make_many_hash(store.db(0).expect("db"));
    make_many_set(store.db(0).expect("db"));
    let expected_hash = crate::rdb_probe::expected_hash(store.db(0).expect("db"), b"h");
    let expected_set = crate::rdb_probe::expected_set(store.db(0).expect("db"), b"s");
    let baseline = category_bytes(Category::SnapshotBuffer);
    let (sink, handle) =
        writer_rdb_with_cap(&path, 8 << 20, 512 << 20, counts_for(2), None).expect("rdb writer");
    let run = view::new_run();
    store
        .db(0)
        .expect("db")
        .start_snapshot_run(sink, DEFAULT_CLONE_MAX_BYTES, &run);
    // The marked check makes `should_free_async` false for both.
    for key in [b"h".as_slice(), b"s".as_slice()] {
        let entry = store.db(0).expect("db").keys.get(key).expect("entry");
        assert!(
            !lazyfree::should_free_async(entry),
            "a marked table must not go to bio through the key path"
        );
    }
    let jobs0 = lazyfree::view_jobs_done();
    {
        let db = store.db(0).expect("db");
        db.set_allow_async(true);
        assert!(db.delete(b"h"), "hash deleted");
        assert!(db.delete(b"s"), "set deleted");
    }
    assert!(run.pin() > 0, "the adopted tables are pinned");
    drive_to_finish(&mut store, &run);
    handle.wait().expect("dump commits");
    assert!(lazyfree::drain(Duration::from_secs(if cfg!(miri) {
        crate::MIRI_WAIT_SECS
    } else {
        60
    })));
    wait_charges_zero(&run);
    let dump = std::fs::read(&path).expect("dump");
    assert_dump_preimage(
        &dump,
        &[
            Expected {
                db: 0,
                key: b"h".to_vec(),
                value: crate::rdb_probe::DumpValue::Hash(expected_hash),
                expire: None,
                type_byte: 4,
            },
            Expected {
                db: 0,
                key: b"s".to_vec(),
                value: crate::rdb_probe::DumpValue::Set(expected_set),
                expire: None,
                type_byte: 2,
            },
        ],
    );
    assert!(
        lazyfree::view_jobs_done() - jobs0 >= 2,
        "the reclaim handed entries and table remainders to bio"
    );
    assert_eq!(run.bytes(), 0, "charges balance");
    assert_eq!(run.pin(), 0, "the pin balances");
    assert_eq!(view::open_count(), 0);
    assert_eq!(category_bytes(Category::SnapshotBuffer), baseline);
    let _ = std::fs::remove_file(&path);
}

/// The G7 harness: build a large hash `h` and set `s`, optionally prepare them
/// (`pre`), capture the pre-image records, attach, apply `op`, finish, and
/// assert the dump holds each pre-image exactly once with the run balanced.
fn run_g7(name: &str, pre: impl FnOnce(&mut Db), op: impl FnOnce(&mut KvStore)) {
    let _serial = lazyfree::SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let _bio = lazyfree::BioGuard::new();
    lazyfree::ensure_started();
    let path = artifact(name);
    let mut store = KvStore::new();
    make_hash(store.db(0).expect("db"), b"h", 4, true);
    make_set(store.db(0).expect("db"), b"s", 4, true);
    pre(store.db(0).expect("db"));
    let expected_hash = crate::rdb_probe::expected_hash(store.db(0).expect("db"), b"h");
    let expected_set = crate::rdb_probe::expected_set(store.db(0).expect("db"), b"s");
    let hash_type = hash_type_byte(&expected_hash);
    let expire_h = store.db(0).expect("db").expire(b"h");
    let expire_s = store.db(0).expect("db").expire(b"s");
    let baseline = category_bytes(Category::SnapshotBuffer);
    let (sink, handle) =
        writer_rdb_with_cap(&path, 8 << 20, 512 << 20, counts_for(2), None).expect("rdb writer");
    let run = view::new_run();
    store
        .db(0)
        .expect("db")
        .start_snapshot_run(sink, DEFAULT_CLONE_MAX_BYTES, &run);
    op(&mut store);
    drive_to_finish(&mut store, &run);
    handle.wait().expect("dump commits");
    assert!(lazyfree::drain(Duration::from_secs(if cfg!(miri) {
        crate::MIRI_WAIT_SECS
    } else {
        60
    })));
    wait_charges_zero(&run);
    let dump = std::fs::read(&path).expect("dump");
    let _ = name;
    assert_dump_preimage(
        &dump,
        &[
            Expected {
                db: 0,
                key: b"h".to_vec(),
                value: crate::rdb_probe::DumpValue::Hash(expected_hash),
                expire: expire_h,
                type_byte: hash_type,
            },
            Expected {
                db: 0,
                key: b"s".to_vec(),
                value: crate::rdb_probe::DumpValue::Set(expected_set),
                expire: expire_s,
                type_byte: 2,
            },
        ],
    );
    assert_eq!(run.bytes(), 0, "charges balance");
    assert_eq!(run.pin(), 0, "{name}: pin balances");
    assert_eq!(view::open_count(), 0, "{name}: no open clone");
    assert_eq!(
        category_bytes(Category::SnapshotBuffer),
        baseline,
        "{name}: SnapshotBuffer baseline"
    );
    let _ = std::fs::remove_file(&path);
}

#[test]
fn g7_del_hash() {
    run_g7(
        "g7-del",
        |_| {},
        |store| {
            assert!(store.db(0).expect("db").delete(b"h"));
        },
    );
}

#[test]
fn g7_overwrite_hash_with_string() {
    run_g7(
        "g7-overwrite",
        |_| {},
        |store| {
            store.db(0).expect("db").set(b"h", b"replacement", None);
        },
    );
}

#[test]
fn g7_rename_hash() {
    run_g7(
        "g7-rename",
        |_| {},
        |store| {
            let db = store.db(0).expect("db");
            let obj = db.take_object(b"h").expect("take");
            db.set_owned_object(b"h2", obj, None);
            // Post-image: the old key is gone and the new one is live.
            assert!(db.object(b"h").is_none(), "the renamed key is gone");
            assert!(db.object(b"h2").is_some(), "the destination key is live");
        },
    );
}

#[test]
fn g7_move_hash_to_another_db() {
    run_g7(
        "g7-move",
        |_| {},
        |store| {
            let obj = store.db(0).expect("db").take_object(b"h").expect("take");
            store.db(1).expect("db1").set_owned_object(b"h", obj, None);
            // Post-image: the source Db lost the key; the destination has it.
            assert!(
                store.db(0).expect("db0").object(b"h").is_none(),
                "the moved key left the source Db"
            );
            assert!(
                store.db(1).expect("db1").object(b"h").is_some(),
                "the moved key is live in the destination Db"
            );
        },
    );
}

#[test]
fn g7_expire_key() {
    run_g7(
        "g7-expire",
        |_| {},
        |store| {
            let db = store.db(0).expect("db");
            assert!(db.set_expire(b"h", Some(4_000_000_000_000)));
            assert_eq!(
                db.expire(b"h"),
                Some(4_000_000_000_000),
                "post-image: the key is volatile"
            );
        },
    );
}

#[test]
fn g7_persist_key() {
    run_g7(
        "g7-persist",
        |db| assert!(db.set_expire(b"h", Some(4_000_000_000_000))),
        |store| {
            let db = store.db(0).expect("db");
            assert!(db.set_expire(b"h", None));
            assert_eq!(db.expire(b"h"), None, "post-image: the key is persistent");
        },
    );
}

#[test]
fn g7_hexpire_field_after_attach() {
    // The head is frozen without expiry at attach; a HEXPIRE after attach must
    // not add an expiry to the pre-image (invariant #16).
    run_g7(
        "g7-hexpire",
        |_| {},
        |store| {
            let mut w = store
                .db(0)
                .expect("db")
                .hash_write(b"h")
                .expect("hash")
                .expect("live");
            assert_eq!(
                w.set_expire(b"f0", 4_000_000_000_000, ExpireFlag::Always),
                crate::hash::SetExpireResult::Successful
            );
        },
    );
}

#[test]
fn g7_hpersist_field_after_attach() {
    // Build with a volatile field BEFORE attach (head is HASH_2), then HPERSIST
    // after attach: the pre-image still carries the expiry (invariant #16).
    run_g7(
        "g7-hpersist",
        |db| {
            let mut h = db.hash_write(b"h").expect("hash").expect("live");
            assert_eq!(
                h.set_expire(b"f0", 4_000_000_000_000, ExpireFlag::Always),
                crate::hash::SetExpireResult::Successful
            );
        },
        |store| {
            let mut w = store
                .db(0)
                .expect("db")
                .hash_write(b"h")
                .expect("hash")
                .expect("live");
            let _ = w.persist(b"f0");
        },
    );
}

#[test]
fn g7_srem() {
    run_g7(
        "g7-srem",
        |_| {},
        |store| {
            let mut w = store
                .db(0)
                .expect("db")
                .set_write(b"s")
                .expect("set")
                .expect("live");
            assert!(w.remove(b"m2"));
            assert!(!w.contains(b"m2"), "post-image: the member is gone");
        },
    );
}

#[test]
fn g7_spop() {
    run_g7(
        "g7-spop",
        |_| {},
        |store| {
            let mut w = store
                .db(0)
                .expect("db")
                .set_write(b"s")
                .expect("set")
                .expect("live");
            let popped = w.pop_random().expect("the set is non-empty");
            assert!(
                !w.contains(&popped),
                "post-image: the popped member is gone"
            );
        },
    );
}

// ---------------------------------------------------------------------------
// Exactly-once at keyspace level: random G7 ops interleaved with the pump and
// a real writer thread. Native-only (a real file writer per case).
// ---------------------------------------------------------------------------

#[cfg(not(miri))]
mod exactly_once {
    use super::*;
    use proptest::prelude::*;
    use std::collections::{BTreeMap, BTreeSet};

    const CASES: u32 = 256;

    #[derive(Clone)]
    enum Model {
        Hash(BTreeMap<Vec<u8>, Vec<u8>>),
        Set(BTreeSet<Vec<u8>>),
    }

    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            let mut x = self.0.max(1);
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            self.0 = x;
            x
        }
        fn below(&mut self, n: u64) -> u64 {
            self.next() % n.max(1)
        }
    }

    fn build(store: &mut KvStore) {
        // 40 entries keep the clone open across many single-step pumps, so ops
        // land on a clone that is genuinely part-way through its copy (M4).
        make_hash(store.db(0).expect("db"), b"h0", 40, true);
        make_hash(store.db(0).expect("db"), b"h1", 40, true);
        make_set(store.db(0).expect("db"), b"s0", 40, true);
    }

    fn model_of(db: &mut Db) -> BTreeMap<Vec<u8>, Model> {
        let mut m = BTreeMap::new();
        for key in [b"h0".as_slice(), b"h1".as_slice()] {
            let fields = crate::rdb_probe::expected_hash(db, key)
                .into_iter()
                .map(|(f, (v, _))| (f, v))
                .collect();
            m.insert(key.to_vec(), Model::Hash(fields));
        }
        m.insert(
            b"s0".to_vec(),
            Model::Set(crate::rdb_probe::expected_set(db, b"s0")),
        );
        m
    }

    fn check_live(db: &mut Db, model: &BTreeMap<Vec<u8>, Model>) {
        for (key, want) in model {
            match want {
                Model::Hash(fields) => {
                    let h = db
                        .hash_ref(key)
                        .unwrap_or_else(|_| panic!("{:?} changed type", key))
                        .unwrap_or_else(|| panic!("{:?} vanished", key));
                    let mut got = BTreeMap::new();
                    h.for_each(|f, v| {
                        got.insert(f.to_vec(), v.to_vec());
                    });
                    assert_eq!(&got, fields, "live hash {:?}", key);
                }
                Model::Set(members) => {
                    let s = db
                        .set_ref(key)
                        .unwrap_or_else(|_| panic!("{:?} changed type", key))
                        .unwrap_or_else(|| panic!("{:?} vanished", key));
                    let mut got = BTreeSet::new();
                    s.for_each(|m| {
                        got.insert(m.bytes());
                    });
                    assert_eq!(&got, members, "live set {:?}", key);
                }
            }
        }
    }

    fn step(store: &mut KvStore, model: &mut BTreeMap<Vec<u8>, Model>, rng: &mut Rng) {
        let live: Vec<Vec<u8>> = model.keys().cloned().collect();
        let choice = rng.below(10);
        let key = if live.is_empty() {
            return;
        } else {
            live[rng.below(live.len() as u64) as usize].clone()
        };
        match choice {
            // DEL / EXPIRE / PERSIST on the key.
            0 => {
                assert!(store.db(0).expect("db").delete(&key));
                model.remove(&key);
            }
            1 => {
                let _ = store
                    .db(0)
                    .expect("db")
                    .set_expire(&key, Some(4_000_000_000_000));
            }
            2 => {
                let _ = store.db(0).expect("db").set_expire(&key, None);
            }
            // Hash operations.
            _ => match model.get_mut(&key) {
                Some(Model::Hash(fields)) => match choice {
                    3 | 4 => {
                        let f = format!("n{}", rng.below(6));
                        let v = format!("v{}", rng.below(1000)).into_bytes();
                        let mut w = store
                            .db(0)
                            .expect("db")
                            .hash_write(&key)
                            .expect("hash")
                            .expect("live");
                        w.set(f.as_bytes(), &v, -1, false);
                        fields.insert(f.into_bytes(), v);
                    }
                    5 => {
                        if let Some(f) = fields.keys().next().cloned() {
                            let mut w = store
                                .db(0)
                                .expect("db")
                                .hash_write(&key)
                                .expect("hash")
                                .expect("live");
                            let _ = w.delete(&f);
                            fields.remove(&f);
                        }
                    }
                    _ => {
                        let f = fields.keys().next().cloned();
                        if let Some(f) = f {
                            let mut w = store
                                .db(0)
                                .expect("db")
                                .hash_write(&key)
                                .expect("hash")
                                .expect("live");
                            let _ = w.set_expire(&f, 4_000_000_000_000, ExpireFlag::Always);
                        }
                    }
                },
                Some(Model::Set(members)) => match choice {
                    3 | 4 => {
                        let m = format!("m{}", rng.below(1000)).into_bytes();
                        let mut w = store
                            .db(0)
                            .expect("db")
                            .set_write(&key)
                            .expect("set")
                            .expect("live");
                        w.add(&m);
                        members.insert(m);
                    }
                    5 => {
                        if let Some(m) = members.iter().next().cloned() {
                            let mut w = store
                                .db(0)
                                .expect("db")
                                .set_write(&key)
                                .expect("set")
                                .expect("live");
                            let _ = w.remove(&m);
                            members.remove(&m);
                        }
                    }
                    _ => {
                        let mut w = store
                            .db(0)
                            .expect("db")
                            .set_write(&key)
                            .expect("set")
                            .expect("live");
                        if let Some(m) = w.pop_random() {
                            members.remove(&m);
                        }
                    }
                },
                None => {}
            },
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(CASES))]
        #[test]
        fn proptest_clone_exactly_once(seed in any::<u64>()) {
            let _serial = lazyfree::SERIAL.lock().unwrap_or_else(|e| e.into_inner());
            let _bio = lazyfree::BioGuard::new();
            lazyfree::ensure_started();
            let path = artifact("exactly-once");
            let mut store = KvStore::new();
            build(&mut store);
            // Pin M2: a key TTL present BEFORE attach must survive into the
            // dump even though the ops below may PERSIST the live key.
            assert!(store
                .db(0)
                .expect("db")
                .set_expire(b"h0", Some(4_000_000_000_000)));
            let pre_hash0 = crate::rdb_probe::expected_hash(store.db(0).expect("db"), b"h0");
            let pre_hash1 = crate::rdb_probe::expected_hash(store.db(0).expect("db"), b"h1");
            let pre_set = crate::rdb_probe::expected_set(store.db(0).expect("db"), b"s0");
            let pre_expire0 = store.db(0).expect("db").expire(b"h0");
            let pre_expire1 = store.db(0).expect("db").expire(b"h1");
            let pre_expire_set = store.db(0).expect("db").expire(b"s0");
            let mut model = model_of(store.db(0).expect("db"));

            let (sink, handle) =
                writer_rdb_with_cap(&path, 8 << 20, 512 << 20, counts_for(3), None)
                    .expect("rdb writer");
            let run = view::new_run();
            store
                .db(0)
                .expect("db")
                .start_snapshot_run(sink, DEFAULT_CLONE_MAX_BYTES, &run);
            let mut rng = Rng(seed | 1);
            let ops = 20 + rng.below(40);
            let mut mid_copy_ops = 0usize;
            for _ in 0..ops {
                // M4: count this op if a clone of the run is open and has
                // actually started copying (cursor moved or an item queued).
                let (started, open) = view::debug_run_copy_started(run.id());
                if open > 0 && started > 0 {
                    mid_copy_ops += 1;
                }
                step(&mut store, &mut model, &mut rng);
                // Interleave the executor pump and traversal with the ops. One
                // copy step per pump keeps clones part-copied across ops.
                store.snapshot_pump(Instant::now());
                store.db(0).expect("db").snapshot_step();
            }
            assert!(
                mid_copy_ops > 0,
                "the proptest never wrote to a clone that was open and partly copied"
            );
            eprintln!("MID_COPY_OPS {mid_copy_ops} of {ops}");
            check_live(store.db(0).expect("db"), &model);
            drive_to_finish(&mut store, &run);
            handle.wait().expect("dump commits");
            assert!(lazyfree::drain(Duration::from_secs(60)));
            wait_charges_zero(&run);
            let dump = std::fs::read(&path).expect("dump");
            assert_dump_preimage(
                &dump,
                &[
                    Expected {
                        db: 0,
                        key: b"h0".to_vec(),
                        value: crate::rdb_probe::DumpValue::Hash(pre_hash0),
                        expire: pre_expire0,
                        type_byte: 4,
                    },
                    Expected {
                        db: 0,
                        key: b"h1".to_vec(),
                        value: crate::rdb_probe::DumpValue::Hash(pre_hash1),
                        expire: pre_expire1,
                        type_byte: 4,
                    },
                    Expected {
                        db: 0,
                        key: b"s0".to_vec(),
                        value: crate::rdb_probe::DumpValue::Set(pre_set),
                        expire: pre_expire_set,
                        type_byte: 2,
                    },
                ],
            );
            assert_eq!(run.bytes(), 0, "charges balances");
            assert_eq!(run.pin(), 0, "pin balances");
            assert_eq!(view::open_count(), 0, "no open clone");
            let _ = std::fs::remove_file(&path);
        }
    }
}

// ---------------------------------------------------------------------------
// DR1 (H1 closure, default build): the legacy `begin_snapshot` guard
// ---------------------------------------------------------------------------

/// A foreign run's clone left open in the C1 tail must be refused before the
/// next run's bump. Run 1 attaches `h`, its traversal commits, and its clone
/// stays open (`finish_snapshot` leaves the unsealed clone). Run 2 then starts
/// with a fresh `Run`: `SameRun(run2)` sees run 1's clone as an orphan,
/// `abort_all` clears it (counted), and the new save's attach proceeds.
///
/// Guard: the `BumpGuard` check before the bump in `begin_snapshot`.
/// RED: remove it; the counted refusal does not rise, `run_open(run1)` stays 1
/// and run 2 attaches nothing (the still-marked table is skipped).
#[test]
fn scheme_c_start_with_foreign_run_clone_open_refuses() {
    let mut db = Db::new();
    make_hash(&mut db, b"h", 4, true);
    let path1 = artifact("foreign-run-tail-1");
    let (sink1, handle1) =
        writer_rdb_with_cap(&path1, 8 << 20, 512 << 20, counts_for(1), None).expect("rdb writer 1");
    let run1 = view::new_run();
    db.start_snapshot_run(sink1, DEFAULT_CLONE_MAX_BYTES, &run1);
    assert_eq!(view::run_open(run1.id()), 1, "run 1 attaches h");
    // Commit the traversal; h's clone is still open (the C1 tail).
    finish_with_writer(&mut db);
    assert!(db.snapshot.is_none(), "run 1's snapshot is gone");
    assert_eq!(
        view::run_open(run1.id()),
        1,
        "precondition: run 1's clone is still open in the tail"
    );

    let path2 = artifact("foreign-run-tail-2");
    let (sink2, handle2) =
        writer_rdb_with_cap(&path2, 8 << 20, 512 << 20, counts_for(1), None).expect("rdb writer 2");
    let run2 = view::new_run();
    let _serial = LEGACY_ORPHAN_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let before = crate::debug_legacy_orphan_refusals();
    db.start_snapshot_run(sink2, DEFAULT_CLONE_MAX_BYTES, &run2);
    let after = crate::debug_legacy_orphan_refusals();
    drop(_serial);
    assert_eq!(
        after,
        before + 1,
        "begin_snapshot must refuse run 1's still-open clone before run 2's bump"
    );
    assert_eq!(
        view::run_open(run1.id()),
        0,
        "the legacy guard aborts the foreign run's clone"
    );
    assert_eq!(
        view::run_open(run2.id()),
        1,
        "the fresh attach proceeds after the refusal"
    );
    let (marked, version, epoch) = {
        let e = db.keys.get(b"h").expect("h");
        (Db::entry_is_marked(e), e.version(), db.active_epoch())
    };
    assert!(
        !(marked && version < epoch),
        "nothing is left marked below the new epoch (marked={marked}, {version} < {epoch})"
    );
    // Finish run 2 and clean up.
    finish_with_writer(&mut db);
    let _ = db.abort_snapshot();
    let _ = handle1.wait();
    let _ = handle2.wait();
    let _ = std::fs::remove_file(&path1);
    let _ = std::fs::remove_file(&path2);
    assert_eq!(view::open_count(), 0, "every clone is closed");
}

// ---------------------------------------------------------------------------
// 3-iv: the default-build start-of-save belt
// ---------------------------------------------------------------------------

/// Move a non-string key between Dbs of one store (the MOVE path the server
/// uses: `take_object` detaches, `set_owned_object` re-installs).
fn move_key_default(store: &mut KvStore, src_db: u32, key: &[u8], dst_db: u32) {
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

/// 3-iv: a same-run cross-Db MOVE of an attached table before the destination's
/// `start_snapshot_run` is refused by the default-build belt: every clone is
/// aborted, the refusal is counted, the sink is aborted (the save will report
/// err), and nothing stays marked. Without the belt the destination's traversal
/// would record the moved table as well as its clone (a duplicate key).
///
/// Guard: `begin_snapshot_belt` (marked AND `version < epoch` after the bump).
/// RED: remove the belt call from `start_snapshot_run`; the refusal count does
/// not rise, `run_open(run)` stays 1 and the moved table stays marked.
#[test]
fn scheme_c_same_run_cross_db_move_refused_at_start() {
    let mut store = KvStore::new();
    make_hash(store.db(0).expect("db0"), b"h", 4, true);
    let path1 = artifact("same-run-move-default-1");
    let (sink1, handle1) =
        writer_rdb_with_cap(&path1, 8 << 20, 512 << 20, counts_for(1), None).expect("writer 1");
    let run = view::new_run();
    store
        .db(0)
        .expect("db0")
        .start_snapshot_run(sink1, DEFAULT_CLONE_MAX_BYTES, &run);
    assert_eq!(
        view::run_open(run.id()),
        1,
        "precondition: db0 attached h in this run"
    );

    move_key_default(&mut store, 0, b"h", 1);
    {
        let d = store.db(1).expect("db1");
        let e = d.keys.get(b"h").expect("h");
        assert!(
            Db::entry_is_marked(e),
            "precondition: the moved table is marked"
        );
        assert!(
            d.large.contains(&b"h"[..]),
            "precondition: a marked install is indexed at any size"
        );
    }

    let path2 = artifact("same-run-move-default-2");
    let (sink2, handle2) =
        writer_rdb_with_cap(&path2, 8 << 20, 512 << 20, counts_for(1), None).expect("writer 2");
    let _serial = LEGACY_ORPHAN_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let before = crate::debug_legacy_orphan_refusals();
    store
        .db(1)
        .expect("db1")
        .start_snapshot_run(sink2, DEFAULT_CLONE_MAX_BYTES, &run);
    let after = crate::debug_legacy_orphan_refusals();
    drop(_serial);
    assert_eq!(
        after,
        before + 1,
        "the default-build belt must refuse a marked table below the new epoch"
    );
    assert_eq!(
        view::run_open(run.id()),
        0,
        "the belt aborts the run's clone"
    );
    assert!(
        !Db::entry_is_marked(store.db(1).expect("db1").keys.get(b"h").expect("h")),
        "nothing stays marked after the belt"
    );
    assert!(
        store
            .db(1)
            .expect("db1")
            .snapshot
            .as_ref()
            .expect("db1 snapshot")
            .sink
            .aborted(),
        "the belt aborts the sink so the save reports err"
    );

    // Cleanup: db0's traversal still needs finishing; db1's snapshot is aborted.
    finish_with_writer(store.db(0).expect("db0"));
    finish_with_writer(store.db(1).expect("db1"));
    let _ = store.db(0).expect("db0").abort_snapshot();
    let _ = store.db(1).expect("db1").abort_snapshot();
    let _ = handle1.wait();
    let _ = handle2.wait();
    let _ = std::fs::remove_file(&path1);
    let _ = std::fs::remove_file(&path2);
    assert_eq!(view::open_count(), 0, "every clone is closed");
}

/// 4c-B FQ-14 (release only): the per-call budget assertion uses the thread's
/// own `CLOCK_THREAD_CPUTIME_ID` bracket, so a descheduled call is excluded
/// (wall − cpu > 100 µs) instead of failing on host jitter. A call is also
/// excluded when the engine reports no work left (the run's `run_open` count
/// reached 0, i.e. the head drained) or when it ended at the CLONE_AHEAD gate
/// (`pump_ahead_gated` advanced): those calls legitimately return before the
/// budget, and counting them made this RED host-dependent (4c fix3 F3).
/// At least 180 calls with work left and not gated must remain, and every one
/// must stay within `budget + copy_step_max + 100 µs` of CPU and 90 % of them
/// reach 0.8 × budget; one violation fails, with no retries. With FQ-1's
/// O(dirty) tail the honest tail is ≤ 25 µs.
#[cfg(all(target_os = "linux", target_pointer_width = "64"))]
fn thread_cpu_ns() -> u64 {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `ts` is a valid writable timespec; CLOCK_THREAD_CPUTIME_ID is a
    // valid clock id on Linux.
    let rc = unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut ts) };
    assert_eq!(rc, 0, "clock_gettime(CLOCK_THREAD_CPUTIME_ID) failed");
    (ts.tv_sec as u64)
        .saturating_mul(1_000_000_000)
        .saturating_add(ts.tv_nsec as u64)
}

#[cfg_attr(debug_assertions, ignore)]
#[cfg(not(miri))]
#[cfg(all(target_os = "linux", target_pointer_width = "64"))]
#[test]
fn pump_call_cpu_bracket_within_budget() {
    let _serial = lazyfree::SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let _bio = lazyfree::BioGuard::new();
    lazyfree::ensure_started();
    let path = artifact("fq14-cpu-bracket");
    let mut store = KvStore::new();
    {
        let db = store.db(0).expect("db");
        let mut h = db.hash_create(b"h");
        // Tiny entries (4c fix round 1 item 5): a step copies many small
        // entries, so CLONE_AHEAD is not driven by one 512 KiB item and the
        // calls actually reach their budget. 2M entries outlast the 180 kept
        // calls below even when a fast host spends the budget with few calls.
        for i in 0..2_000_000u32 {
            h.set(format!("f{i:07}").as_bytes(), &[b'v'; 16], -1, false);
        }
    }
    let (sink, handle) =
        snapshot_stream::writer_rdb_with_cap(&path, 1 << 20, 512 << 20, counts_for(1), None)
            .expect("rdb writer");
    let run = view::new_run();
    store
        .db(0)
        .expect("db")
        .start_snapshot_run(sink, DEFAULT_CLONE_MAX_BYTES, &run);
    reset_snapshot_metrics();
    const BUDGET_US: u64 = 200;
    const TARGET: usize = 180;
    // A gated call returns at once without spending work, so a slow writer on
    // a busy host can turn many of the first 200 calls into gate hits. Loop for
    // more calls rather than shrink the required sample; a genuinely drained
    // data set still fails loudly below.
    const MAX_CALLS: usize = 4_000;
    let mut kept = 0usize;
    let mut reaching = 0usize;
    let mut violations = 0usize;
    let mut drained = 0usize;
    let mut gated_calls = 0usize;
    for _ in 0..MAX_CALLS {
        if kept >= TARGET {
            break;
        }
        if view::run_open(run.id()) == 0 {
            break;
        }
        let gated0 = snapshot_metrics().pump_ahead_gated;
        let w0 = Instant::now();
        let c0 = thread_cpu_ns();
        store.snapshot_pump(w0 + Duration::from_micros(BUDGET_US));
        let wall_us = u64::try_from(w0.elapsed().as_micros()).unwrap_or(u64::MAX);
        let cpu_us = thread_cpu_ns().saturating_sub(c0) / 1_000;
        let open_after = view::run_open(run.id());
        let gated = snapshot_metrics().pump_ahead_gated > gated0;
        // Exclude a call the host descheduled for more than the slack.
        if wall_us.saturating_sub(cpu_us) > 100 {
            continue;
        }
        // The engine reports no clone of this run left: the call drained its
        // work and owed the budget nothing (4c fix3 F3).
        if open_after == 0 {
            drained += 1;
            continue;
        }
        // The engine reports the call ended at the CLONE_AHEAD gate: it was
        // stopped by back-pressure, not by budget under-use (4c fix3 F3).
        if gated {
            gated_calls += 1;
            continue;
        }
        // Precondition: work remained (open_after > 0) and the gate did not
        // bind, so this call is a fair budget sample.
        kept += 1;
        let step_us = snapshot_metrics().copy_step_max_us;
        // FQ-14: on the kept calls the WALL elapsed is within budget + step +
        // 100 µs (4c fix round 1 item 5).
        if wall_us > BUDGET_US + step_us + 100 {
            violations += 1;
        }
        // And the calls actually use their budget: at least 90 % reach
        // 0.8 x budget, so the assertion above is not vacuous.
        if wall_us * 10 >= BUDGET_US * 8 {
            reaching += 1;
        }
    }
    assert!(
        kept >= TARGET,
        "only {kept} calls had work left and were not CLONE_AHEAD-gated \
         (need >= {TARGET}; drained {drained}, gated {gated_calls}, max {MAX_CALLS})"
    );
    assert_eq!(
        violations, 0,
        "{violations} calls exceeded budget {BUDGET_US} + copy_step_max + 100 µs wall"
    );
    assert!(
        reaching * 10 >= kept * 9,
        "only {reaching}/{kept} kept calls reached 0.8 x budget {BUDGET_US} µs"
    );
    // Finish the run normally so the writer commits and the charges drain.
    let end = deadline();
    loop {
        if store.db(0).expect("db").snapshot_scan_finished() && view::run_open(run.id()) == 0 {
            break;
        }
        assert!(Instant::now() < end, "the save never finished");
        store.snapshot_pump(Instant::now() + Duration::from_millis(50));
        if !store.db(0).expect("db").snapshot_scan_finished() {
            store.db(0).expect("db").snapshot_step();
        }
    }
    finish_with_writer(store.db(0).expect("db"));
    handle.wait().expect("the dump commits");
    std::fs::remove_file(&path).ok();
}
