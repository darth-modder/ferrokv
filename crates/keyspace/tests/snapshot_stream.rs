#![forbid(unsafe_code)]
use alloc_acct::{Category, category_bytes};
use keyspace::snapshot_stream::Acquire;
use keyspace::snapshot_stream::{
    ExpectedState, crc64, crc64_bytewise, load, rdb_length, sweep_stale_temp_files,
    test_create_temp_exclusive, test_next_temp_path, test_reset_sync_fs_ops, test_sync_fs_ops,
    verify_exact, writer, writer_rdb, writer_rdb_with_cap, writer_with_cap,
};
use keyspace::{Db, KvStore, Record, ResizePolicy, SnapshotSink, StreamedRecord, ValueRef};
use proptest::prelude::*;
use std::cell::Cell;
#[cfg(miri)]
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

// The jemalloc/mimalloc runs query block size classes, which is only defined for blocks
// from AccountedAllocator, so the test binary installs it globally like the lib tests;
// under Miri (or without those features) the macro is a no-op.
#[cfg(all(any(feature = "jemalloc", feature = "mimalloc"), not(miri)))]
alloc_acct::install_global_allocator!();

#[cfg(miri)]
const N: u32 = 128;
#[cfg(not(miri))]
const N: u32 = 10_000;

#[cfg(miri)]
const CHAIN: u32 = 24;
#[cfg(not(miri))]
const CHAIN: u32 = 96;

#[cfg(miri)]
const PROPTEST_CASES: u32 = 8;
#[cfg(not(miri))]
const PROPTEST_CASES: u32 = 1000;

#[cfg(miri)]
const RANDOM_OPS: u32 = 48;
#[cfg(not(miri))]
const RANDOM_OPS: u32 = 400;

static SERIAL: Mutex<()> = Mutex::new(());
fn serial() -> MutexGuard<'static, ()> {
    SERIAL.lock().unwrap_or_else(|e| e.into_inner())
}

fn key(i: u32) -> Vec<u8> {
    format!("{i:016x}").into_bytes()
}

/// Random per call: Miri's many-seeds mode runs every seed in one host process,
/// so pid, statics and even the clock can coincide across seeds; with
/// `-Zmiri-disable-isolation` (every Miri step) `RandomState` draws from the
/// host's random source and differs per seed.
fn seed_unique() -> u64 {
    use std::hash::BuildHasher;
    std::collections::hash_map::RandomState::new().hash_one(0u8)
}

fn artifact_path(name: &str) -> PathBuf {
    // L4: a temp dir, not a repo-relative artifacts path (no path from inside
    // the repo to a sibling tree). The file name is unique per call.
    let dir = std::env::temp_dir().join("ferrokv-keyspace-test-files");
    std::fs::create_dir_all(&dir).expect("create test artifact directory");
    // Unique per call and per Miri seed: the many-seeds mode runs each seed as a separate
    // interpreter in one host process, so statics restart at 0 in every seed and only the
    // clock tells them apart.
    static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let n = format!("{n}-{nanos}");
    dir.join(format!(
        "{name}-{}-{n}-{:016x}.bin",
        std::process::id(),
        seed_unique()
    ))
}

// Big-list construction shared by the over-cap gate tests: each list must stay well
// over the 16 KiB hard cap and on the quicklist object path. Smaller fills under Miri
// (fix8: a 3 x 225 KiB drain took ~75 s wall-clock under Miri, tripping the 30 s bound
// — slow, not a hang — so Miri uses ~50 KiB lists and a wider drain bound).
#[cfg(miri)]
const BIG_FILL: usize = 2000;
#[cfg(not(miri))]
const BIG_FILL: usize = 9000;

// Big-string construction for the whole-record over-cap gate tests: each string must stay
// well over the 16 KiB hard cap. Since ADR-0008 step 4, large quicklists stream through
// writer-held views and never touch the over-cap slot, so these tests use incompressible
// strings (an LZF-friendly pattern would encode small and never trip the gate).
fn push_big_string(db: &mut Db, key: &[u8]) {
    let mut x = 0x9e37_79b9u32.wrapping_add((key.len() as u32).wrapping_mul(0x85eb_ca6b));
    let bytes: Vec<u8> = (0..25 * BIG_FILL)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 17;
            x ^= x << 5;
            (x % 251) as u8
        })
        .collect();
    db.set(key, &bytes, None);
}

#[test]
fn rdb_writer_frames_multiple_databases_and_checksum() {
    let _guard = serial();
    // Aborts (and drops with an active snapshot) hand queued views and large
    // buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = keyspace::lazyfree::BioGuard::new();
    let path = artifact_path("rdb-framing");
    let mut counts = [(0, 0); 16];
    counts[0] = (1, 1);
    counts[2] = (1, 0);
    let (mut sink, handle) = writer_rdb(&path, 1 << 20, counts, None).expect("rdb writer");
    sink.record(Record {
        db: 0,
        key: b"a".to_vec(),
        value: b"one".to_vec(),
        expire: Some(123),
    });
    sink.record(Record {
        db: 2,
        key: b"b".to_vec(),
        value: b"two".to_vec(),
        expire: None,
    });
    sink.finish(true);
    handle.wait().expect("committed rdb");
    let bytes = std::fs::read(&path).expect("rdb bytes");
    assert!(bytes.starts_with(b"VALKEY080"));
    assert_eq!(bytes[bytes.len() - 9], 0xff);
    assert_eq!(
        u64::from_le_bytes(bytes[bytes.len() - 8..].try_into().unwrap()),
        crc64(0, &bytes[..bytes.len() - 8])
    );
    assert!(bytes.windows(5).any(|w| w == [0xfe, 0, 0xfb, 1, 1]));
    assert!(bytes.windows(5).any(|w| w == [0xfe, 2, 0xfb, 1, 0]));
    assert!(
        bytes
            .windows(11)
            .any(|w| w == [0xfc, 123, 0, 0, 0, 0, 0, 0, 0, 0, 1])
    );
    std::fs::remove_file(path).expect("remove rdb");
}

#[test]
fn rdb_length_boundaries_follow_valkey_encoding() {
    // No snapshots here, but every test in this binary holds a guard so no binary
    // ends with the bio thread alive under Miri.
    let _bio = keyspace::lazyfree::BioGuard::new();
    for (length, expected) in [
        (63, vec![63]),
        (64, vec![0x40, 64]),
        (16_383, vec![0x7f, 0xff]),
        (16_384, vec![0x80, 0, 0, 0x40, 0]),
        (u32::MAX as usize + 1, vec![0x81, 0, 0, 0, 1, 0, 0, 0, 0]),
    ] {
        let mut out = Vec::new();
        rdb_length(&mut out, length);
        assert_eq!(out, expected, "length {length}");
    }
}

#[test]
fn rdb_moved_record_keeps_prewrite_value_in_original_database() {
    let _guard = serial();
    // Aborts (and drops with an active snapshot) hand queued views and large
    // buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = keyspace::lazyfree::BioGuard::new();
    let path = artifact_path("rdb-moved");
    let mut store = KvStore::new();
    let db = store.db(2).unwrap();
    let old = vec![b'a'; 300];
    let new = vec![b'b'; 300];
    db.set(b"big", &old, None);
    let mut counts = [(0, 0); 16];
    counts[2] = (1, 0);
    let (sink, handle) = writer_rdb(&path, 1 << 20, counts, None).unwrap();
    db.start_snapshot(sink);
    db.set(b"big", &new, None);
    db.finish_snapshot().expect("snapshot finished");
    handle.wait().unwrap();
    let bytes = std::fs::read(&path).unwrap();
    assert!(bytes.windows(5).any(|w| w == [0xfe, 2, 0xfb, 1, 0]));
    assert!(bytes.windows(old.len()).any(|w| w == old));
    assert!(!bytes.windows(new.len()).any(|w| w == new));
    std::fs::remove_file(path).unwrap();
}

#[cfg(target_os = "linux")]
#[test]
fn rdb_writer_pin_failure_does_not_replace_a_good_file() {
    let _guard = serial();
    // Aborts (and drops with an active snapshot) hand queued views and large
    // buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = keyspace::lazyfree::BioGuard::new();
    let path = artifact_path("rdb-pin-error");
    std::fs::write(&path, b"good").unwrap();
    let (mut sink, handle) = writer_rdb(&path, 1 << 20, [(0, 0); 16], Some(usize::MAX)).unwrap();
    sink.finish(true);
    assert!(handle.wait().is_err());
    assert_eq!(std::fs::read(&path).unwrap(), b"good");
    std::fs::remove_file(path).unwrap();
}

fn next_rand(state: &mut u64) -> u64 {
    let mut x = *state;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    *state = x;
    x
}

/// In-memory sink used under Miri (a writer thread plus a file per case is far too slow for
/// Miri); normal runs use the real `StreamSink`/writer below.
#[cfg(miri)]
struct Collector {
    records: Rc<RefCell<Vec<Record>>>,
    moved: Rc<Cell<usize>>,
}
#[cfg(miri)]
impl SnapshotSink for Collector {
    fn record(&mut self, record: Record) {
        self.records.borrow_mut().push(record);
    }
    fn record_raw(
        &mut self,
        db: u32,
        key: &[u8],
        value: ValueRef<'_>,
        expire: Option<i64>,
    ) -> keyspace::snapshot_stream::SinkRecord {
        if matches!(&value, ValueRef::Moved(_)) {
            self.moved.set(self.moved.get() + 1);
        }
        self.record(Record {
            db,
            key: key.to_vec(),
            value: value.into_bytes(),
            expire,
        });
        keyspace::snapshot_stream::SinkRecord::Admitted
    }
}

/// Wraps a real `StreamSink`/writer so the proptest can count zero-copy moved-Raw records
/// while the file-backed writer runs, and still forward every record unchanged.
#[cfg(not(miri))]
struct CountingSink {
    inner: Box<dyn SnapshotSink>,
    moved: Rc<Cell<usize>>,
}
#[cfg(not(miri))]
impl SnapshotSink for CountingSink {
    fn record(&mut self, record: Record) {
        self.inner.record(record);
    }
    fn record_raw(
        &mut self,
        db: u32,
        key: &[u8],
        value: ValueRef<'_>,
        expire: Option<i64>,
    ) -> keyspace::snapshot_stream::SinkRecord {
        if matches!(&value, ValueRef::Moved(_)) {
            self.moved.set(self.moved.get() + 1);
        }
        self.inner.record_raw(db, key, value, expire)
    }
    fn backpressured(&self) -> bool {
        self.inner.backpressured()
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

#[test]
fn crc_jones_check() {
    // No snapshots here, but every test in this binary holds a guard so no binary
    // ends with the bio thread alive under Miri.
    let _bio = keyspace::lazyfree::BioGuard::new();
    assert_eq!(crc64(0, b"123456789"), 0xe9c6_d914_c4b8_d9ca);
}

#[test]
fn crc_slicing8_matches_bytewise() {
    // No snapshots here, but every test in this binary holds a guard so no binary
    // ends with the bio thread alive under Miri.
    let _bio = keyspace::lazyfree::BioGuard::new();
    let mut seed = 0x9e37_79b9_7f4a_7c15u64;
    for len in 0..=200usize {
        let buf: Vec<u8> = (0..len)
            .map(|_| {
                next_rand(&mut seed);
                seed as u8
            })
            .collect();
        assert_eq!(crc64(0, &buf), crc64_bytewise(0, &buf), "len {len}");
        let crc = next_rand(&mut seed);
        assert_eq!(crc64(crc, &buf), crc64_bytewise(crc, &buf), "crc len {len}");
    }
    for _ in 0..64 {
        let len = (next_rand(&mut seed) % 4096) as usize;
        let buf: Vec<u8> = (0..len)
            .map(|_| {
                next_rand(&mut seed);
                seed as u8
            })
            .collect();
        let crc = next_rand(&mut seed);
        assert_eq!(crc64(crc, &buf), crc64_bytewise(crc, &buf));
        let first = crc64(crc, &buf[..len / 2]);
        assert_eq!(crc64(first, &buf[len / 2..]), crc64_bytewise(crc, &buf));
    }
}

#[test]
fn three_interleaved_snapshots_exactly_once() {
    let _guard = serial();
    // Aborts (and drops with an active snapshot) hand queued views and large
    // buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = keyspace::lazyfree::BioGuard::new();
    let mut db = Db::new();
    let mut state = BTreeMap::new();
    for i in 0..N {
        let value = format!("initial-{i}").into_bytes();
        db.set(&key(i), &value, None);
        state.insert((0, key(i)), (value, None));
    }
    for round in 0..3 {
        let expected = state.clone();
        let path = artifact_path(&format!("snapshot-{round}"));
        let (sink, handle) = writer(&path, 64 * 1024).expect("create writer");
        db.start_snapshot(sink);
        for i in 0..N {
            let victim = (i.wrapping_mul(7919) + round * 101) % N;
            let replacement = format!("round-{round}-write-{i}").into_bytes();
            db.set(&key(victim), &replacement, None);
            state.insert((0, key(victim)), (replacement, None));
            if i.is_multiple_of(7) {
                db.snapshot_step_budget(Duration::from_micros(50));
            }
        }
        // `finish_snapshot` is non-blocking: while the writer is back-pressured it
        // stays active and returns `None` (the server retries on the next tick),
        // so retry here instead of expecting it at once.
        let started = std::time::Instant::now();
        loop {
            if db.finish_snapshot().is_some() {
                break;
            }
            assert!(
                started.elapsed() < Duration::from_secs(30),
                "snapshot did not commit after the writer drained"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
        handle.wait().expect("write complete");
        let records = load(&path).expect("load and check CRC");
        verify_exact(&records, &expected).expect("state at T, exactly once");
        std::fs::remove_file(path).expect("remove test snapshot");
    }
}

#[test]
fn flush_aborts_and_removes_partial_file() {
    let _guard = serial();
    // Aborts (and drops with an active snapshot) hand queued views and large
    // buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = keyspace::lazyfree::BioGuard::new();
    let mut db = Db::new();
    db.set(b"key", b"value", None);
    let path = artifact_path("abort");
    let (sink, handle) = writer(&path, 1024).expect("writer");
    db.start_snapshot(sink);
    db.snapshot_step();
    db.flush();
    assert!(handle.wait().is_err());
    assert!(!path.exists(), "no complete dump left at the destination");
    assert!(!temp_leftovers(&path), "temporary file removed on abort");
}

fn temp_leftovers(path: &Path) -> bool {
    let name = path.file_name().unwrap().to_string_lossy().into_owned();
    let stem = name.strip_suffix(".bin").unwrap_or(&name).to_owned();
    std::fs::read_dir(path.parent().unwrap())
        .unwrap()
        .filter_map(|e| e.ok())
        .any(|e| {
            let n = e.file_name().to_string_lossy().into_owned();
            n.starts_with(&stem) && n.contains(".tmp-")
        })
}

#[test]
fn structural_change_exactly_once() {
    let _guard = serial();
    // Aborts (and drops with an active snapshot) hand queued views and large
    // buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = keyspace::lazyfree::BioGuard::new();
    let mut db = Db::new();
    db.set_policy(ResizePolicy::Forbid);
    db.set(b"seed", b"v", Some(1));
    let mut state = BTreeMap::new();
    state.insert((0u32, b"seed".to_vec()), (b"v".to_vec(), Some(1)));
    for i in 0..CHAIN {
        let k = format!("c{i:04}").into_bytes();
        let v = format!("v{i}").into_bytes();
        let e = if i.is_multiple_of(3) {
            Some(i as i64 + 1)
        } else {
            None
        };
        db.set(&k, &v, e);
        state.insert((0, k), (v, e));
    }
    let initial_children = db.child_buckets();
    assert!(initial_children > 0, "chained buckets expected");

    let expected = state.clone();
    let path = artifact_path("structural");
    let (sink, handle) = writer(&path, 64 * 1024).expect("writer");
    db.start_snapshot(sink);

    db.set_policy(ResizePolicy::Allow);
    let mut deleted: u32 = 0;
    for i in (0..CHAIN).step_by(2) {
        assert!(db.delete(&format!("c{i:04}").into_bytes()));
        deleted += 1;
        if deleted.is_multiple_of(3) {
            db.snapshot_step();
        }
    }
    assert!(
        db.child_buckets() < initial_children,
        "child-bucket compaction reduced the chain ({} -> {})",
        initial_children,
        db.child_buckets()
    );

    let cap_before_expand = db.table_capacity();
    let mut added = 0u32;
    while !db.rehashing() {
        db.set(&format!("new{added:04}").into_bytes(), b"nv", None);
        added += 1;
        assert!(added < 10_000, "expansion should trigger");
    }
    assert!(
        db.table_capacity() > cap_before_expand,
        "table expanded during the snapshot"
    );
    let mut step = 0u64;
    while db.rehashing() {
        db.force_rehash_step();
        db.snapshot_step();
        if step.is_multiple_of(5) {
            db.set(
                &format!("c{:04}", (step * 2) % CHAIN as u64).into_bytes(),
                b"ov",
                Some(42),
            );
            db.set(
                &format!("c{:04}", (step * 2 + 1) % CHAIN as u64).into_bytes(),
                b"ov2",
                None,
            );
            db.delete(&format!("new{:04}", step % added.max(1) as u64).into_bytes());
        }
        step += 1;
    }

    let cap_before_shrink = db.table_capacity();
    for i in (1..CHAIN).step_by(2) {
        db.delete(&format!("c{i:04}").into_bytes());
        if i.is_multiple_of(6) {
            db.snapshot_step();
        }
        while db.rehashing() {
            db.force_rehash_step();
        }
    }
    for i in 0..added {
        db.delete(&format!("new{i:04}").into_bytes());
        while db.rehashing() {
            db.force_rehash_step();
        }
    }
    assert!(
        db.table_capacity() < cap_before_shrink,
        "table shrank during the snapshot ({} -> {})",
        cap_before_shrink,
        db.table_capacity()
    );

    db.finish_snapshot().expect("snapshot finished");
    handle.wait().expect("write complete");
    let records = load(&path).expect("load and check CRC");
    verify_exact(&records, &expected).expect("state at T, exactly once");
    std::fs::remove_file(path).expect("remove test snapshot");
}

fn run_random_case(seed: u64) -> Result<(), TestCaseError> {
    let _guard = serial();
    // Aborts (and drops with an active snapshot) hand queued views and large
    // buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = keyspace::lazyfree::BioGuard::new();
    let before = category_bytes(Category::SnapshotBuffer);
    let mut rng = seed | 1;
    let mut db = Db::new();
    let mut t_state: ExpectedState = BTreeMap::new();
    // Build the T state on an expanding table (the default policy allows resize), so the
    // snapshot starts on a multi-bucket table and a single `snapshot_step` visits only part
    // of it. Values > 252 B are Raw, so overwrite/delete during the snapshot exercises the
    // zero-copy moved-SDS hand-off across expansion and shrink.
    for i in 0..CHAIN {
        let k = format!("c{i:04}").into_bytes();
        let v = if i.is_multiple_of(4) {
            vec![b'R'; 4096]
        } else {
            format!("v{i}").into_bytes()
        };
        let e = if i.is_multiple_of(3) {
            Some(i as i64 + 1)
        } else {
            None
        };
        db.set(&k, &v, e);
        t_state.insert((0, k), (v, e));
    }
    prop_assert!(
        db.table_capacity() > 1,
        "the snapshot must start on a multi-bucket table (cap {})",
        db.table_capacity()
    );
    let moved = Rc::new(Cell::new(0usize));
    // Normal runs exercise the real StreamSink/writer (and the alloc-acct cross-check);
    // Miri uses the in-memory collector, because a writer thread plus a file per case makes
    // the Miri job far too slow.
    #[cfg(not(miri))]
    let (mut handle, path) = {
        let path = artifact_path(&format!("proptest-{seed:016x}"));
        let (sink, handle) =
            writer(&path, 1 << 20).map_err(|e| TestCaseError::fail(e.to_string()))?;
        db.start_snapshot(Box::new(CountingSink {
            inner: sink,
            moved: moved.clone(),
        }));
        (Some(handle), path)
    };
    #[cfg(miri)]
    let collected = {
        let collected = Rc::new(RefCell::new(Vec::new()));
        db.start_snapshot(Box::new(Collector {
            records: collected.clone(),
            moved: moved.clone(),
        }));
        collected
    };
    db.set_policy(ResizePolicy::Allow);

    let cap_start = db.table_capacity();
    let mut saw_shrink = false;
    let mut new_keys: Vec<Vec<u8>> = Vec::new();
    let mut idx = 0u32;

    // The scan is still at its first bucket, so nothing is visited yet. Force a table
    // expansion with fresh keys (created at the snapshot epoch, so the scan skips them),
    // then move unvisited Raw chain values. That makes the moved-Raw path provably run
    // after an expansion, on a scan that has only partially covered a multi-bucket table.
    while db.table_capacity() == cap_start {
        let k = format!("n{idx:04}").into_bytes();
        idx += 1;
        db.set(&k, b"nv", None);
        new_keys.push(k);
        prop_assert!(new_keys.len() < 4096, "an expansion should trigger");
    }
    let mut max_cap = db.table_capacity();
    let moved_at_expand = moved.get();
    for i in (0..CHAIN).step_by(4) {
        if i.is_multiple_of(8) {
            db.delete(&format!("c{i:04}").into_bytes());
        } else {
            db.set(
                &format!("c{i:04}").into_bytes(),
                b"moved-after-expand",
                None,
            );
        }
    }
    let saw_expand = max_cap > cap_start;

    for op in 0..RANDOM_OPS {
        let pick = (next_rand(&mut rng) % CHAIN.max(1) as u64) as u32;
        match next_rand(&mut rng) % 8 {
            0 => {
                let k = format!("n{idx:04}").into_bytes();
                idx += 1;
                db.set(&k, b"nv", None);
                new_keys.push(k);
            }
            1 => {
                db.set(&format!("c{pick:04}").into_bytes(), b"ov", Some(7));
            }
            2 => {
                db.delete(&format!("c{pick:04}").into_bytes());
            }
            3 => {
                db.set_expire(&format!("c{pick:04}").into_bytes(), Some(9));
            }
            4 => {
                db.set_expire(&format!("c{pick:04}").into_bytes(), None);
            }
            5 => {
                let _ = db.get(&format!("c{pick:04}").into_bytes());
            }
            6 => {
                db.force_rehash_step();
            }
            _ => {
                db.snapshot_step();
            }
        }
        if op.is_multiple_of(3) {
            db.snapshot_step();
        }
        if op.is_multiple_of(5) {
            db.force_rehash_step();
        }
        max_cap = max_cap.max(db.table_capacity());
    }

    for i in 0..CHAIN {
        db.delete(&format!("c{i:04}").into_bytes());
        if i.is_multiple_of(4) {
            db.snapshot_step();
        }
        while db.rehashing() {
            db.force_rehash_step();
        }
        if db.table_capacity() < max_cap {
            saw_shrink = true;
        }
    }
    for k in &new_keys {
        db.delete(k);
        while db.rehashing() {
            db.force_rehash_step();
        }
        if db.table_capacity() < max_cap {
            saw_shrink = true;
        }
    }
    let final_cap = db.table_capacity();
    db.finish_snapshot().expect("snapshot finished");
    #[cfg(not(miri))]
    {
        handle
            .take()
            .expect("writer handle")
            .wait()
            .map_err(|e| TestCaseError::fail(e.to_string()))?;
        let records = load(&path).map_err(|e| TestCaseError::fail(e.to_string()))?;
        verify_exact(&records, &t_state).map_err(TestCaseError::fail)?;
        std::fs::remove_file(&path).ok();
    }
    #[cfg(miri)]
    verify_exact(&collected.borrow(), &t_state).map_err(TestCaseError::fail)?;

    prop_assert_eq!(
        category_bytes(Category::SnapshotBuffer),
        before,
        "StreamSink/writer must return SnapshotBuffer to baseline"
    );
    prop_assert!(
        moved.get() > 0,
        "the structural run must actually exercise the moved Raw path (got {} moves)",
        moved.get()
    );
    prop_assert!(
        saw_expand && max_cap > cap_start,
        "expected an expansion during the snapshot ({} -> {})",
        cap_start,
        max_cap
    );
    let moves_after_expand = moved.get() - moved_at_expand;
    prop_assert!(
        moves_after_expand > 0,
        "expected a moved Raw after the expansion (saw_expand={saw_expand}, moves={})",
        moved.get()
    );
    prop_assert!(
        saw_shrink && final_cap < max_cap,
        "expected a shrink after deleting the T keys ({} -> {})",
        max_cap,
        final_cap
    );
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(PROPTEST_CASES))]
    #[test]
    fn proptest_exactly_once_structural(seed in any::<u64>()) {
        run_random_case(seed).unwrap();
    }
}

struct FailingSink {
    records: Rc<Cell<usize>>,
    finished: Rc<Cell<Option<bool>>>,
}
impl SnapshotSink for FailingSink {
    fn record(&mut self, _record: Record) {
        self.records.set(self.records.get() + 1);
    }
    fn failed(&self) -> bool {
        true
    }
    fn finish(&mut self, success: bool) {
        self.finished.set(Some(success));
    }
}

#[test]
fn executor_aborts_when_sink_failed() {
    // Aborts (and drops with an active snapshot) hand queued views and large
    // buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = keyspace::lazyfree::BioGuard::new();
    let mut db = Db::new();
    for i in 0..64 {
        db.set(&key(i), b"v", None);
    }
    let records = Rc::new(Cell::new(0));
    let finished = Rc::new(Cell::new(None));
    db.start_snapshot(Box::new(FailingSink {
        records: records.clone(),
        finished: finished.clone(),
    }));
    assert!(!db.snapshot_step_budget(Duration::from_millis(1)));
    // M-2: the step marks the terminal sink but never takes the snapshot; finish
    // takes it and reports the failure.
    let sink = db
        .finish_snapshot()
        .expect("finish reports the failed snapshot");
    assert!(sink.failed() || sink.aborted());
    drop(sink);
    assert_eq!(finished.get(), Some(false), "snapshot aborted");
    assert_eq!(records.get(), 0, "no records after failure");

    let mut db = Db::new();
    for i in 0..64 {
        db.set(&key(i), b"v", None);
    }
    let finished = Rc::new(Cell::new(None));
    db.start_snapshot(Box::new(FailingSink {
        records: Rc::new(Cell::new(0)),
        finished: finished.clone(),
    }));
    let _ = db.finish_snapshot().expect("snapshot finished");
    assert_eq!(
        finished.get(),
        Some(false),
        "finish_snapshot aborts on failure"
    );
}

#[test]
fn rename_failure_keeps_existing_dump_and_removes_temp() {
    let _guard = serial();
    // Aborts (and drops with an active snapshot) hand queued views and large
    // buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = keyspace::lazyfree::BioGuard::new();
    let mut db = Db::new();
    for i in 0..256 {
        db.set(&key(i), b"v", None);
    }
    let path = artifact_path("rename-target");
    if path.exists() {
        std::fs::remove_file(&path).ok();
    }
    std::fs::create_dir_all(&path).expect("existing dump directory");
    let (sink, handle) = writer(&path, 4096).expect("writer");
    db.start_snapshot(sink);
    while db.snapshot_step_budget(Duration::from_millis(20)) {}
    db.finish_snapshot().expect("snapshot finished");
    assert!(handle.wait().is_err(), "rename onto a directory fails");
    assert!(path.is_dir(), "existing dump path left untouched");
    assert!(
        !temp_leftovers(&path),
        "temporary file removed after failure"
    );
    std::fs::remove_dir(&path).expect("remove test directory");
}

#[test]
fn snapshot_buffer_accounting_returns_to_baseline() {
    let _guard = serial();
    // Aborts (and drops with an active snapshot) hand queued views and large
    // buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = keyspace::lazyfree::BioGuard::new();
    let before = category_bytes(Category::SnapshotBuffer);

    let mut db = Db::new();
    for i in 0..1000 {
        db.set(&key(i), &[b'x'; 64], None);
    }
    let path = artifact_path("acct-complete");
    let (sink, handle) = writer(&path, 16 * 1024).expect("writer");
    db.start_snapshot(sink);
    while db.snapshot_step_budget(Duration::from_millis(20)) {}
    db.finish_snapshot().expect("snapshot finished");
    assert!(!handle.failed());
    handle.wait().expect("complete");
    assert_eq!(category_bytes(Category::SnapshotBuffer), before);
    std::fs::remove_file(&path).expect("remove snapshot");

    let mut db = Db::new();
    for i in 0..1000 {
        db.set(&key(i), &[b'y'; 64], None);
    }
    let path = artifact_path("acct-abort");
    let (sink, handle) = writer(&path, 4 * 1024).expect("writer");
    db.start_snapshot(sink);
    db.snapshot_step();
    db.flush();
    assert!(handle.wait().is_err());
    assert_eq!(category_bytes(Category::SnapshotBuffer), before);
    assert!(!path.exists());
}

#[test]
fn moved_raw_value_is_freed_on_abort() {
    let _guard = serial();
    // Aborts (and drops with an active snapshot) hand queued views and large
    // buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = keyspace::lazyfree::BioGuard::new();
    let before = category_bytes(Category::SnapshotBuffer);
    let mut db = Db::new();
    let large = vec![b'a'; 256 * 1024];
    db.set(b"raw", &large, None);
    let entry_before = db.memory().entry;
    let path = artifact_path("moved-abort");
    let (sink, handle) = writer(&path, 4096).expect("writer");
    db.start_snapshot(sink);
    db.set(b"raw", b"new", None);
    assert!(db.memory().entry < entry_before);
    assert!(handle.peak_bytes() >= large.len());
    db.abort_snapshot();
    assert!(handle.wait().is_err());
    assert_eq!(category_bytes(Category::SnapshotBuffer), before);
    assert!(!path.exists());
}

#[test]
fn moved_raw_value_completes_after_selectdb() {
    let _guard = serial();
    // Aborts (and drops with an active snapshot) hand queued views and large
    // buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = keyspace::lazyfree::BioGuard::new();
    let before = category_bytes(Category::SnapshotBuffer);
    let mut db = Db::new();
    db.set(b"small", b"first", None);
    let old = vec![b'a'; 4096];
    db.set(b"raw", &old, Some(77));
    let expected = ExpectedState::from([
        ((0, b"small".to_vec()), (b"first".to_vec(), None)),
        ((0, b"raw".to_vec()), (old, Some(77))),
    ]);
    let path = artifact_path("moved-complete");
    let (sink, handle) = writer(&path, 1024).expect("writer");
    db.start_snapshot(sink);
    db.set(b"raw", b"replacement", None);
    // `finish_snapshot` stays still-active while the writer drains the queued record
    // (back-pressured), then commits on a later tick; retry instead of expecting it at
    // once.
    let started = std::time::Instant::now();
    loop {
        if db.finish_snapshot().is_some() {
            break;
        }
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "snapshot did not commit after the writer drained"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    handle.wait().expect("write complete");
    verify_exact(&load(&path).expect("load"), &expected).expect("moved record order");
    assert_eq!(category_bytes(Category::SnapshotBuffer), before);
    std::fs::remove_file(path).expect("remove snapshot");
}

/// M-1: an over-cap moved value is admitted whole through the slot (not refused),
/// and its SDS is freed exactly once by the writer. Before the fix the hook queued
/// the move with no token and the admission refused it, failing the snapshot.
#[test]
fn over_cap_moved_value_admits_through_slot_and_frees() {
    let _guard = serial();
    // Aborts (and drops with an active snapshot) hand queued views and large
    // buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = keyspace::lazyfree::BioGuard::new();
    let before = category_bytes(Category::SnapshotBuffer);
    let mut db = Db::new();
    db.set(b"raw", &vec![b'a'; 256 * 1024], None);
    let path = artifact_path("over-cap-move-admits");
    let (sink, handle) = writer_with_cap(&path, 4096, 64 * 1024).expect("writer");
    db.start_snapshot(sink);
    // Overwrite before the traversal visits: the hook moves the 256 KiB SDS into one
    // whole over-cap record instead of failing the snapshot.
    db.set(b"raw", b"new", None);
    assert!(
        !handle.failed(),
        "over-cap move is admitted through the slot"
    );
    loop {
        while db.snapshot_step_slice_forced(
            std::time::Instant::now() + Duration::from_secs(10),
            usize::MAX,
            false,
        ) {}
        if db.snapshot_hard_blocked() {
            std::thread::sleep(Duration::from_millis(5));
            continue;
        }
        match db.finish_snapshot() {
            Some(_s) => break,
            None => std::thread::sleep(Duration::from_millis(5)),
        }
    }
    assert!(!handle.failed());
    assert_eq!(handle.recorded_keys(), 1, "pre-image recorded once");
    handle
        .wait()
        .expect("dump with the moved pre-image commits");
    assert!(path.exists(), "admitted record commits a dump");
    drop(db);
    assert_eq!(category_bytes(Category::SnapshotBuffer), before);
    let _ = std::fs::remove_file(path);
}

#[test]
fn failed_snapshot_never_replaces_good_dump() {
    let _guard = serial();
    // Aborts (and drops with an active snapshot) hand queued views and large
    // buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = keyspace::lazyfree::BioGuard::new();
    let before = category_bytes(Category::SnapshotBuffer);

    let mut db = Db::new();
    for i in 0..64 {
        db.set(&key(i), b"v", None);
    }
    let path = artifact_path("never-commit");
    let (sink, handle) = writer_with_cap(&path, 1 << 20, 64 << 10).expect("writer");
    db.start_snapshot(sink);
    db.finish_snapshot().expect("snapshot finished");
    handle.wait().expect("first dump completes");
    let good = std::fs::read(&path).expect("good dump bytes");

    // Small-chunk accumulation trips the 64 KiB hard cap during the drain: the failed
    // snapshot must not be committed over the existing good dump. (A single 256 KiB record
    // alone would now be admitted as over-cap via its token; failure needs accumulation.)
    for i in 0..64 {
        db.set(&key(i), &vec![b'b'; 2048], None);
    }
    db.set(b"big", &vec![b'a'; 256 * 1024], None);
    let (sink, handle) = writer_with_cap(&path, 1 << 20, 64 << 10).expect("writer");
    db.start_snapshot(sink);
    // Non-blocking finish: loop until it completes (here it completes with failure, since
    // the capped accumulation trips; the over-cap big record alone would succeed).
    loop {
        while db.snapshot_step_slice_forced(
            std::time::Instant::now() + Duration::from_secs(10),
            usize::MAX,
            false,
        ) {}
        if handle.failed() {
            // The cap trip already aborted the Db snapshot (step_slice took it); no finish.
            let _ = db.abort_snapshot();
            break;
        }
        match db.finish_snapshot() {
            Some(_s) => break,
            None => std::thread::sleep(Duration::from_millis(5)),
        }
    }
    assert!(handle.wait().is_err(), "failed snapshot must not commit");
    assert_eq!(
        std::fs::read(&path).expect("old dump still present"),
        good,
        "existing good dump must be byte-identical"
    );
    assert!(!temp_leftovers(&path), "temporary file removed on failure");
    assert_eq!(category_bytes(Category::SnapshotBuffer), before);
    std::fs::remove_file(path).expect("remove snapshot");
}

#[test]
fn cap_trip_in_finish_flush_keeps_good_dump() {
    let _guard = serial();
    // Aborts (and drops with an active snapshot) hand queued views and large
    // buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = keyspace::lazyfree::BioGuard::new();
    let before = category_bytes(Category::SnapshotBuffer);

    // Existing good dump.
    let mut db = Db::new();
    db.set(b"seed", b"v", None);
    let path = artifact_path("finish-flush-cap");
    let (sink, handle) = writer_with_cap(&path, 1 << 20, 64 << 10).expect("writer");
    db.start_snapshot(sink);
    db.finish_snapshot().expect("snapshot finished");
    handle.wait().expect("good dump");
    let good = std::fs::read(&path).expect("good dump bytes");

    // ~27 KiB of small records stays below CHUNK and below `limit`, so nothing is enqueued
    // during the drain; the 16 KiB hard cap can only trip in `finish(true)`'s final
    // `flush_pending`, which runs *after* the Db-level failure re-check. This exercises the
    // writer-side commit guard on its own.
    let mut db = Db::new();
    for i in 0..400 {
        db.set(&key(i), &[b'x'; 20], None);
    }
    let (sink, handle) = writer_with_cap(&path, 1 << 20, 16 << 10).expect("writer");
    db.start_snapshot(sink);
    db.finish_snapshot().expect("snapshot finished");
    assert!(
        handle.wait().is_err(),
        "cap trip during the final flush must not commit"
    );
    assert_eq!(
        std::fs::read(&path).expect("old dump still present"),
        good,
        "existing good dump must be byte-identical"
    );
    assert!(!temp_leftovers(&path), "temporary file removed on failure");
    assert_eq!(category_bytes(Category::SnapshotBuffer), before);
    std::fs::remove_file(path).expect("remove snapshot");
}

#[test]
fn writer_failure_leaves_no_queued_accounting() {
    let _guard = serial();
    // Aborts (and drops with an active snapshot) hand queued views and large
    // buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = keyspace::lazyfree::BioGuard::new();
    let before = category_bytes(Category::SnapshotBuffer);
    let mut db = Db::new();
    let big = vec![b'z'; 4096];
    for i in 0..4 {
        db.set(&key(i), &big, None);
    }
    let path = artifact_path("writer-fail");
    let (sink, handle) = writer_with_cap(&path, 1 << 20, 1 << 30).expect("writer");
    // Hold the writer so the moved chunks accumulate instead of draining as they arrive.
    handle.test_hold_writer(true);
    db.start_snapshot(sink);
    for i in 0..4 {
        db.set(&key(i), b"small", None);
    }
    assert!(
        handle.queued_bytes() > 0,
        "moved chunks queued behind the hold"
    );
    assert!(category_bytes(Category::SnapshotBuffer) > before);

    // Fail the writer with the queue non-empty (a failing-I/O hook). It must discharge
    // every queued chunk exactly once.
    handle.test_fail_writer();
    assert!(handle.wait().is_err(), "injected writer failure");
    assert_eq!(
        category_bytes(Category::SnapshotBuffer),
        before,
        "queued chunks discharged after writer failure"
    );
    drop(db.abort_snapshot());
    assert!(!path.exists());
}

#[test]
fn concurrent_snapshots_same_path_do_not_interfere() {
    let _guard = serial();
    // Aborts (and drops with an active snapshot) hand queued views and large
    // buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = keyspace::lazyfree::BioGuard::new();
    let path = artifact_path("same-path");

    // Writer A is held with a queued Moved chunk, so its writer thread is still live (and
    // still holds its temp file) while writer B runs on the same destination path.
    let mut db_a = Db::new();
    db_a.set(b"raw", &vec![b'a'; 4096], None);
    let (sink_a, handle_a) = writer_with_cap(&path, 1 << 20, 1 << 30).expect("writer A");
    handle_a.test_hold_writer(true);
    db_a.start_snapshot(sink_a);
    db_a.set(b"raw", b"replacement", None);
    assert!(handle_a.queued_bytes() > 0, "A has queued work");

    // Writer B completes a good dump at `path` while A is still live.
    let mut db_b = Db::new();
    db_b.set(b"b", b"value-b", None);
    let (sink_b, handle_b) = writer(&path, 1 << 20).expect("writer B");
    db_b.start_snapshot(sink_b);
    db_b.finish_snapshot().expect("snapshot finished");
    handle_b.wait().expect("B commits its dump");

    // Let A finish too. With a unique temp name A renames its own complete file over the
    // destination; with a shared temp name it would append into B's inode and corrupt it.
    handle_a.test_hold_writer(false);
    db_a.finish_snapshot().expect("snapshot finished");
    assert!(handle_a.wait().is_ok(), "A commits its own complete dump");

    // Whatever writer won, the destination must be one complete, valid snapshot.
    let records = load(&path).expect("destination is a complete, valid dump, not a mix");
    assert_eq!(records.len(), 1, "exactly one record in the winning dump");
    assert!(!temp_leftovers(&path), "no temporary files left behind");
    std::fs::remove_file(path).expect("remove snapshot");
}

#[test]
fn eexist_is_removed_and_retried() {
    let _guard = serial();
    // Aborts (and drops with an active snapshot) hand queued views and large
    // buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = keyspace::lazyfree::BioGuard::new();
    let path = artifact_path("eexist-temp");
    // A stale file with the same pid+counter (constant container pid). A writer's own-pid
    // sweep would delete it first, so exercise the retry helper directly: without the
    // AlreadyExists branch this returns Err and the test fails.
    let stale = test_next_temp_path(&path);
    std::fs::write(&stale, b"stale").expect("plant stale temp");
    assert!(stale.exists());
    test_create_temp_exclusive(&stale).expect("EEXIST must be removed and retried");
    assert!(stale.exists(), "a fresh temp exists at the same path");
    std::fs::remove_file(&stale).expect("cleanup");
}

#[test]
fn writer_sweeps_its_own_stale_temp() {
    let _guard = serial();
    // Aborts (and drops with an active snapshot) hand queued views and large
    // buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = keyspace::lazyfree::BioGuard::new();
    let path = artifact_path("own-sweep");
    let stale = test_next_temp_path(&path);
    std::fs::write(&stale, b"stale").expect("plant stale temp");

    let mut db = Db::new();
    db.set(b"k", b"v", None);
    let (sink, handle) = writer(&path, 4096).expect("writer after own-pid sweep");
    db.start_snapshot(sink);
    db.finish_snapshot().expect("snapshot finished");
    handle.wait().expect("write complete");
    assert!(!stale.exists(), "own stale temp reclaimed");
    assert!(!temp_leftovers(&path), "no temp files left behind");
    verify_exact(
        &load(&path).expect("load"),
        &ExpectedState::from([((0, b"k".to_vec()), (b"v".to_vec(), None))]),
    )
    .expect("complete dump");
    std::fs::remove_file(path).expect("remove snapshot");
}

#[test]
fn full_sweep_removes_only_our_temp_scheme() {
    let _guard = serial();
    // Aborts (and drops with an active snapshot) hand queued views and large
    // buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = keyspace::lazyfree::BioGuard::new();
    let path = artifact_path("sweep-temp");
    let mut stale = Vec::new();
    for i in 0..3 {
        let p = PathBuf::from(format!("{}.tmp-999999-{i}", path.display()));
        std::fs::write(&p, b"stale").expect("plant stale temp");
        stale.push(p);
    }
    // A user file that merely resembles a temp name must survive.
    let keep = PathBuf::from(format!("{}.tmp-keep", path.display()));
    std::fs::write(&keep, b"user").expect("plant user file");
    // The explicit start-up sweep reclaims every pid's temps, and nothing else.
    sweep_stale_temp_files(&path).expect("sweep");
    for p in &stale {
        assert!(!p.exists(), "stale temp {p:?} swept at start-up");
    }
    assert!(keep.exists(), "non-matching name kept");
    std::fs::remove_file(&keep).expect("cleanup");
}

#[derive(Debug, PartialEq, Eq)]
enum Item {
    SelectDb(u32),
    Record {
        key: Vec<u8>,
        value: Vec<u8>,
        expire: Option<i64>,
    },
}

/// Parse the stream file record by record, preserving order (unlike `load`, which drops
/// SELECTDB and returns only records).
fn parse_items(path: &Path) -> Vec<Item> {
    let data = std::fs::read(path).expect("read snapshot");
    assert_eq!(&data[..8], b"KSSNAP01", "magic");
    let mut at = 8usize;
    let mut items = Vec::new();
    loop {
        let len = u64::from_le_bytes(data[at..at + 8].try_into().expect("len")) as usize;
        at += 8;
        if len == 0 {
            break; // trailer length; CRC + trailing check not needed for ordering
        }
        let payload = &data[at..at + len];
        at += len;
        match payload[0] {
            1 => items.push(Item::SelectDb(u32::from_le_bytes(
                payload[1..5].try_into().expect("db"),
            ))),
            2 => {
                let expire = i64::from_le_bytes(payload[2..10].try_into().expect("expire"));
                let klen = u64::from_le_bytes(payload[10..18].try_into().expect("klen")) as usize;
                items.push(Item::Record {
                    key: payload[26..26 + klen].to_vec(),
                    value: payload[26 + klen..].to_vec(),
                    expire: (payload[1] != 0).then_some(expire),
                });
            }
            other => panic!("unexpected record type {other}"),
        }
    }
    items
}

#[test]
fn moved_record_follows_selectdb_and_pending_records_in_order() {
    let _guard = serial();
    // Aborts (and drops with an active snapshot) hand queued views and large
    // buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = keyspace::lazyfree::BioGuard::new();
    let mut db = Db::new();
    db.set(b"small", b"first", None);
    let old = vec![b'a'; 4096];
    db.set(b"raw", &old, Some(77));
    let path = artifact_path("order");
    let (sink, handle) = writer(&path, 1 << 20).expect("writer");
    db.start_snapshot(sink);
    // Build a pending record (SELECTDB + the old `small`), then move the old Raw value: the
    // moved SDS must be queued *after* everything already pending.
    db.set(b"small", b"second", None);
    db.set(b"raw", b"replacement", None);
    db.finish_snapshot().expect("snapshot finished");
    handle.wait().expect("write complete");

    let items = parse_items(&path);
    assert_eq!(
        items,
        vec![
            Item::SelectDb(0),
            Item::Record {
                key: b"small".to_vec(),
                value: b"first".to_vec(),
                expire: None,
            },
            Item::Record {
                key: b"raw".to_vec(),
                value: old,
                expire: Some(77),
            },
        ]
    );
    std::fs::remove_file(path).expect("remove snapshot");
}

#[test]
fn sixteen_databases_are_addressable() {
    // No snapshots here, but every test in this binary holds a guard so no binary
    // ends with the bio thread alive under Miri.
    let _bio = keyspace::lazyfree::BioGuard::new();
    let mut store = keyspace::KvStore::new();
    for index in 0..16 {
        assert!(store.db(index).is_some());
    }
    assert!(store.db(16).is_none());
}

#[test]
fn drop_without_finish_or_abort_is_clean() {
    let _guard = serial();
    // Aborts (and drops with an active snapshot) hand queued views and large
    // buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = keyspace::lazyfree::BioGuard::new();
    let before = category_bytes(Category::SnapshotBuffer);
    let mut db = Db::new();
    let big = vec![b'z'; 4096];
    for i in 0..8 {
        db.set(&key(i), &big, None);
    }
    let path = artifact_path("drop-no-finish");
    let (sink, handle) = writer_with_cap(&path, 1 << 20, 1 << 30).expect("writer");
    // Hold the writer so the moved chunks actually queue.
    handle.test_hold_writer(true);
    db.start_snapshot(sink);
    for i in 0..8 {
        db.set(&key(i), b"small", None);
    }
    assert!(
        handle.queued_bytes() > 0,
        "moved chunks must be queued, otherwise this test proves nothing"
    );
    assert!(category_bytes(Category::SnapshotBuffer) > before);

    // Release nothing yet: drop the db while the writer is still held, so the sink's Drop
    // aborts with the queue non-empty. `Shared::complete(false)` must discharge the queued
    // chunks synchronously (under the queue lock) before we release the writer; asserting
    // immediately is what makes this test able to fail if that drain is removed.
    drop(db);
    assert_eq!(
        category_bytes(Category::SnapshotBuffer),
        before,
        "drop(db) while the writer is held must discharge queued chunks immediately"
    );

    // Now release the held writer; it wakes, sees the abort, and removes its temp file.
    handle.test_hold_writer(false);
    assert!(handle.wait().is_err(), "held writer observes the abort");
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while (path.exists() || temp_leftovers(&path)) && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(!path.exists(), "no complete dump");
    assert!(!temp_leftovers(&path), "temporary file cleaned up");
}

#[test]
fn entry_bytes_returns_exactly_to_baseline() {
    let _guard = serial();
    // Aborts (and drops with an active snapshot) hand queued views and large
    // buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = keyspace::lazyfree::BioGuard::new();
    let mut db = Db::new();
    let baseline = db.memory().entry;
    for i in 0..8 {
        db.set(&key(i), &vec![b'r'; 4096], None);
    }
    let path = artifact_path("entry-exact");
    let (sink, handle) = writer(&path, 1 << 20).expect("writer");
    db.start_snapshot(sink);
    for i in 0..8 {
        db.delete(&key(i));
    }
    db.finish_snapshot().expect("snapshot finished");
    handle.wait().expect("write complete");
    assert_eq!(
        db.memory().entry,
        baseline,
        "moved Raw values must not leave entry_bytes above baseline"
    );
    std::fs::remove_file(path).expect("remove snapshot");
}

#[test]
fn integer_records_roundtrip_without_heap_framing() {
    let _guard = serial();
    // Aborts (and drops with an active snapshot) hand queued views and large
    // buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = keyspace::lazyfree::BioGuard::new();
    let mut db = Db::new();
    let mut expected = ExpectedState::new();
    for (key, value) in [
        (b"min".as_slice(), i64::MIN.to_string()),
        (b"max".as_slice(), i64::MAX.to_string()),
        (b"zero".as_slice(), "0".to_owned()),
    ] {
        db.set(key, value.as_bytes(), None);
        expected.insert((0, key.to_vec()), (value.into_bytes(), None));
    }
    let path = artifact_path("integer-records");
    let (sink, handle) = writer(&path, 4096).expect("writer");
    db.start_snapshot(sink);
    db.finish_snapshot().expect("snapshot finished");
    handle.wait().expect("write complete");
    verify_exact(&load(&path).expect("load"), &expected).expect("integer values");
    std::fs::remove_file(path).expect("remove snapshot");
}

#[test]
fn small_raw_values_are_copied_and_large_ones_moved() {
    let _guard = serial();
    // Aborts (and drops with an active snapshot) hand queued views and large
    // buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = keyspace::lazyfree::BioGuard::new();
    let mut db = Db::new();
    db.set_raw(b"small", &vec![b'a'; 300], None);
    db.set_raw(b"large", &vec![b'b'; 8192], None);
    let path = artifact_path("move-threshold");
    let (sink, handle) = writer(&path, 1 << 20).expect("writer");
    handle.test_hold_writer(true);
    db.start_snapshot(sink);
    db.set(b"small", b"x", None);
    assert_eq!(
        handle.queued_bytes(),
        0,
        "small value goes to pending, not a Moved chunk"
    );
    db.set(b"large", b"y", None);
    assert!(handle.queued_bytes() >= 8192, "large value is still moved");
    handle.test_hold_writer(false);
    db.finish_snapshot().expect("snapshot finished");
    handle.wait().expect("write complete");
    std::fs::remove_file(path).expect("remove snapshot");
}

#[test]
fn writer_bytes_counter_matches_file_size() {
    let _guard = serial();
    // Aborts (and drops with an active snapshot) hand queued views and large
    // buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = keyspace::lazyfree::BioGuard::new();
    let mut db = Db::new();
    for i in 0..500u32 {
        db.set(&key(i), &[b'v'; 100], None);
    }
    let mut counts = [(0, 0); 16];
    counts[0] = (500, 0);
    let path = artifact_path("writer-bytes");
    let (sink, handle) = writer_rdb(&path, 1 << 20, counts, None).expect("writer");
    db.start_snapshot(sink);
    db.finish_snapshot().expect("snapshot finished");
    let (result, written) = handle.wait_counted();
    result.expect("write complete");
    assert_eq!(written as u64, std::fs::metadata(&path).unwrap().len());
    std::fs::remove_file(path).expect("remove snapshot");
}

// ---------------------------------------------------------------------------------------
// Streamed records (ADR-0008 step 5b): the writer produces the body piece by piece.
// ---------------------------------------------------------------------------------------

/// A streamed record with a fixed body in pieces. `est` is the back-pressure estimate it
/// reports. `gate`, when closed, blocks the record's own code before each piece after the
/// first (a stand-in for a slow read), so a test can hold the writer inside the record.
struct Fake {
    key: Vec<u8>,
    expire: Option<i64>,
    pieces: Vec<Vec<u8>>,
    est: usize,
    gate: Option<Arc<AtomicBool>>,
    emitted: Arc<AtomicUsize>,
    drops: Arc<AtomicUsize>,
}
impl Fake {
    fn new(key: &[u8], pieces: Vec<Vec<u8>>, drops: &Arc<AtomicUsize>) -> Self {
        Self {
            key: key.to_vec(),
            expire: None,
            pieces,
            est: 0,
            gate: None,
            emitted: Arc::new(AtomicUsize::new(0)),
            drops: Arc::clone(drops),
        }
    }
    /// The RDB record the writer must produce for it.
    fn expected(&self) -> Vec<u8> {
        let mut out = Vec::new();
        if let Some(ms) = self.expire {
            out.push(0xfc);
            out.extend_from_slice(&ms.to_le_bytes());
        }
        out.push(18);
        rdb_length(&mut out, self.key.len());
        out.extend_from_slice(&self.key);
        for piece in &self.pieces {
            out.extend_from_slice(piece);
        }
        out
    }
}
impl Drop for Fake {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::SeqCst);
    }
}
impl StreamedRecord for Fake {
    fn db(&self) -> u32 {
        0
    }
    fn key(&self) -> &[u8] {
        &self.key
    }
    fn expire(&self) -> Option<i64> {
        self.expire
    }
    fn type_byte(&self) -> u8 {
        18
    }
    fn estimated_bytes(&self) -> usize {
        self.est
    }
    fn write_body(
        &self,
        emit: &mut dyn FnMut(&[u8]) -> std::io::Result<()>,
    ) -> std::io::Result<()> {
        for (i, piece) in self.pieces.iter().enumerate() {
            if i > 0
                && let Some(gate) = &self.gate
            {
                while !gate.load(Ordering::Acquire) {
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
            emit(piece)?;
            self.emitted.fetch_add(1, Ordering::SeqCst);
        }
        Ok(())
    }
}

fn wait_until(what: &str, mut cond: impl FnMut() -> bool) {
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    while !cond() {
        assert!(std::time::Instant::now() < deadline, "timed out: {what}");
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn counts_for(keys: usize, expires: usize) -> [(usize, usize); 16] {
    let mut counts = [(0, 0); 16];
    counts[0] = (keys, expires);
    counts
}

/// The writer frames a streamed record exactly as an encoded one (expire, type, key, body), in
/// queue order with the records around it, and the checksum covers all of it. Every queued
/// view is written before the trailer (I7).
#[test]
fn streamed_records_are_framed_in_order_and_all_written_before_the_trailer() {
    let _guard = serial();
    // Aborts (and drops with an active snapshot) hand queued views and large
    // buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = keyspace::lazyfree::BioGuard::new();
    let drops = Arc::new(AtomicUsize::new(0));
    let path = artifact_path("streamed-order");
    let (mut sink, handle) = writer_rdb(&path, 1 << 20, counts_for(5, 1), None).expect("writer");
    let mut a = Fake::new(
        b"first",
        vec![vec![1; 10], vec![2; 20_000], vec![3; 5]],
        &drops,
    );
    a.expire = Some(77);
    let b = Fake::new(b"second", vec![vec![4; 7]], &drops);
    let c = Fake::new(b"third", vec![vec![5; 30_000], vec![6; 1]], &drops);
    let expected = [a.expected(), b.expected(), c.expected()];
    sink.record(Record {
        db: 0,
        key: b"plain-before".to_vec(),
        value: b"x".to_vec(),
        expire: None,
    });
    handle.test_hold_writer(true);
    for record in [a, b, c] {
        assert!(matches!(
            sink.record_streamed(Box::new(record)),
            keyspace::snapshot_stream::StreamedStatus::Admitted
        ));
    }
    sink.record(Record {
        db: 0,
        key: b"plain-after".to_vec(),
        value: b"y".to_vec(),
        expire: None,
    });
    handle.test_hold_writer(false);
    sink.finish(true);
    handle.wait().expect("committed rdb");
    assert_eq!(
        drops.load(Ordering::SeqCst),
        3,
        "the writer dropped every view"
    );
    let bytes = std::fs::read(&path).expect("rdb bytes");
    assert_eq!(
        u64::from_le_bytes(bytes[bytes.len() - 8..].try_into().unwrap()),
        crc64(0, &bytes[..bytes.len() - 8]),
        "the checksum covers the streamed pieces"
    );
    let at: Vec<usize> = expected
        .iter()
        .map(|e| {
            bytes
                .windows(e.len())
                .position(|w| w == e.as_slice())
                .expect("the record is in the file")
        })
        .collect();
    assert!(at[0] < at[1] && at[1] < at[2], "queue order is file order");
    let before = bytes
        .windows(12)
        .position(|w| w == b"plain-before")
        .unwrap();
    let after = bytes.windows(11).position(|w| w == b"plain-after").unwrap();
    assert!(
        before < at[0] && at[2] < after,
        "records around the views keep their place"
    );
    std::fs::remove_file(path).expect("remove rdb");
}

/// A queued view is charged to back-pressure at its estimate, not to the buffer account or the
/// hard cap, and the charge falls as the writer writes it.
#[test]
fn a_queued_view_charges_back_pressure_but_no_memory() {
    let _guard = serial();
    // Aborts (and drops with an active snapshot) hand queued views and large
    // buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = keyspace::lazyfree::BioGuard::new();
    let before = category_bytes(Category::SnapshotBuffer);
    let drops = Arc::new(AtomicUsize::new(0));
    let path = artifact_path("streamed-backpressure");
    let (mut sink, handle) = writer_rdb(&path, 1 << 20, counts_for(1, 0), None).expect("writer");
    handle.test_hold_writer(true);
    assert!(!sink.backpressured());
    let mut fake = Fake::new(b"huge", vec![vec![9; 1000]], &drops);
    fake.est = 600 << 20; // the estimate of a 600 MB value, far above the 512 MiB cap
    assert!(matches!(
        sink.record_streamed(Box::new(fake)),
        keyspace::snapshot_stream::StreamedStatus::Admitted
    ));
    assert!(
        sink.backpressured(),
        "the view's estimate holds the reader back"
    );
    assert_eq!(handle.test_view_estimate(), 600 << 20);
    // The queued metric counts the view (red: it used to stay at the framing size), while
    // only the 5-byte SELECTDB framing is buffered in memory.
    assert!(
        handle.queued_bytes() >= 600 << 20,
        "queued views count in the queue metric"
    );
    assert!(
        handle.peak_bytes() >= 600 << 20,
        "queued views count in the peak metric"
    );
    assert!(
        handle.peak_memory_bytes() <= 16,
        "no buffered value bytes in the memory peak"
    );
    assert!(
        category_bytes(Category::SnapshotBuffer) - before <= 16,
        "nothing but the SELECTDB framing is charged to memory"
    );
    assert!(!handle.failed(), "the hard cap does not apply to a view");
    handle.test_hold_writer(false);
    wait_until("back-pressure released", || !sink.backpressured());
    assert_eq!(handle.test_view_estimate(), 0);
    sink.finish(true);
    handle.wait().expect("committed rdb");
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    std::fs::remove_file(path).expect("remove rdb");
}

/// Aborting while the writer is inside a record: it stops between two pieces, drops the record
/// it holds and the ones still queued, and commits nothing.
#[test]
fn an_abort_stops_the_writer_between_pieces_and_drops_every_view() {
    let _guard = serial();
    // Aborts (and drops with an active snapshot) hand queued views and large
    // buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = keyspace::lazyfree::BioGuard::new();
    let drops = Arc::new(AtomicUsize::new(0));
    let path = artifact_path("streamed-abort");
    let (mut sink, handle) = writer_rdb(&path, 1 << 20, counts_for(2, 0), None).expect("writer");
    let gate = Arc::new(AtomicBool::new(false));
    let mut held = Fake::new(
        b"held",
        vec![vec![1; 100], vec![2; 100], vec![3; 100]],
        &drops,
    );
    held.gate = Some(Arc::clone(&gate));
    held.est = 300;
    let emitted = Arc::clone(&held.emitted);
    let queued = Fake::new(b"queued", vec![vec![4; 10]], &drops);
    assert!(matches!(
        sink.record_streamed(Box::new(held)),
        keyspace::snapshot_stream::StreamedStatus::Admitted
    ));
    assert!(matches!(
        sink.record_streamed(Box::new(queued)),
        keyspace::snapshot_stream::StreamedStatus::Admitted
    ));
    wait_until("the writer is inside the first record", || {
        emitted.load(Ordering::SeqCst) == 1
    });
    sink.finish(false); // the queued view goes to the bio thread; the writer holds the other
    wait_until("the bio thread dropped the queued view", || {
        drops.load(Ordering::SeqCst) == 1
    });
    gate.store(true, Ordering::Release);
    assert!(
        handle.wait().is_err(),
        "an aborted snapshot reports an error"
    );
    assert_eq!(
        drops.load(Ordering::SeqCst),
        2,
        "the writer dropped the view it held"
    );
    assert_eq!(
        emitted.load(Ordering::SeqCst),
        1,
        "no piece after the abort"
    );
    assert!(!path.exists(), "nothing was committed");
}

/// A hold inside the record (the test hook) is released by an abort too.
#[test]
fn an_abort_releases_a_writer_held_inside_a_view() {
    let _guard = serial();
    // Aborts (and drops with an active snapshot) hand queued views and large
    // buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = keyspace::lazyfree::BioGuard::new();
    let drops = Arc::new(AtomicUsize::new(0));
    let path = artifact_path("streamed-hold-abort");
    let (mut sink, handle) = writer_rdb(&path, 1 << 20, counts_for(1, 0), None).expect("writer");
    handle.test_hold_in_view(true);
    let fake = Fake::new(b"k", vec![vec![1; 100], vec![2; 100]], &drops);
    let emitted = Arc::clone(&fake.emitted);
    assert!(matches!(
        sink.record_streamed(Box::new(fake)),
        keyspace::snapshot_stream::StreamedStatus::Admitted
    ));
    wait_until("first piece written", || {
        emitted.load(Ordering::SeqCst) == 1
    });
    sink.finish(false);
    assert!(handle.wait().is_err());
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    assert_eq!(emitted.load(Ordering::SeqCst), 1);
}

/// An abort queued before the writer takes a view writes not even its head (red: the head
/// was written before the first abort check, so an aborted view still grew the temp file),
/// and every error path leaves no temp file behind.
#[test]
fn an_aborted_view_writes_no_head_and_leaves_no_temp() {
    let _guard = serial();
    // Aborts (and drops with an active snapshot) hand queued views and large
    // buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = keyspace::lazyfree::BioGuard::new();
    let drops = Arc::new(AtomicUsize::new(0));
    // Prefix size of an empty aborted dump: the writer writes the prefix, then removes it.
    let empty_path = artifact_path("streamed-abort-prefix");
    let (mut empty_sink, empty_handle) =
        writer_rdb(&empty_path, 1 << 20, counts_for(0, 0), None).expect("writer");
    empty_sink.finish(false);
    let (empty_outcome, empty_written) = empty_handle.wait_counted();
    assert!(empty_outcome.is_err());
    assert!(!empty_path.exists());
    assert!(!temp_leftovers(&empty_path));
    let _ = std::fs::remove_file(&empty_path);
    // A view aborted while the writer is held: nothing but the prefix is ever written.
    let path = artifact_path("streamed-abort-head");
    let (mut sink, handle) = writer_rdb(&path, 1 << 20, counts_for(1, 0), None).expect("writer");
    handle.test_hold_writer(true);
    let fake = Fake::new(b"aborted-head", vec![vec![9; 100]], &drops);
    assert!(matches!(
        sink.record_streamed(Box::new(fake)),
        keyspace::snapshot_stream::StreamedStatus::Admitted
    ));
    sink.finish(false);
    handle.test_hold_writer(false);
    let (outcome, written) = handle.wait_counted();
    assert!(outcome.is_err());
    assert_eq!(
        written, empty_written,
        "an aborted view must not write even its head"
    );
    wait_until("the bio thread dropped the aborted view", || {
        drops.load(Ordering::SeqCst) == 1
    });
    assert!(!path.exists(), "nothing was committed");
    assert!(!temp_leftovers(&path), "temporary file cleaned up");
    let _ = std::fs::remove_file(&path);
}

/// A streamed body that fails is never committed as a truncated record (red: the KSS and
/// default fallbacks swallowed the error with `let _` and recorded the partial body).
#[test]
fn a_failing_streamed_body_is_not_committed() {
    let _guard = serial();
    // Aborts (and drops with an active snapshot) hand queued views and large
    // buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = keyspace::lazyfree::BioGuard::new();
    struct Failing {
        drops: Arc<AtomicUsize>,
    }
    impl Drop for Failing {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::SeqCst);
        }
    }
    impl StreamedRecord for Failing {
        fn db(&self) -> u32 {
            0
        }
        fn key(&self) -> &[u8] {
            b"bad"
        }
        fn expire(&self) -> Option<i64> {
            None
        }
        fn type_byte(&self) -> u8 {
            18
        }
        fn estimated_bytes(&self) -> usize {
            100
        }
        fn write_body(
            &self,
            emit: &mut dyn FnMut(&[u8]) -> std::io::Result<()>,
        ) -> std::io::Result<()> {
            emit(&[1; 10])?;
            Err(std::io::Error::other("injected body failure"))
        }
    }
    // KSS fallback: the error fails the snapshot and the record comes back.
    let drops = Arc::new(AtomicUsize::new(0));
    let path = artifact_path("streamed-body-fail-kss");
    let (mut sink, handle) = writer_with_cap(&path, 1 << 20, 16 << 10).expect("writer");
    assert!(
        matches!(
            sink.record_streamed(Box::new(Failing {
                drops: Arc::clone(&drops)
            })),
            keyspace::snapshot_stream::StreamedStatus::Failed(_)
        ),
        "a failing body must not be committed"
    );
    assert!(handle.failed(), "the snapshot fails");
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    sink.finish(false);
    assert!(handle.wait().is_err());
    let _ = std::fs::remove_file(path);
    // Default fallback (VecSink): the same, with nothing recorded.
    let drops = Arc::new(AtomicUsize::new(0));
    let mut vec_sink = keyspace::VecSink(Vec::new());
    assert!(matches!(
        vec_sink.record_streamed(Box::new(Failing {
            drops: Arc::clone(&drops)
        })),
        keyspace::snapshot_stream::StreamedStatus::Failed(_)
    ));
    assert!(vec_sink.0.is_empty(), "no truncated record may be kept");
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}

/// A `write_body` panic still releases the view's back-pressure charge (red: the panic
/// unwound past the remainder `fetch_sub`, leaving `view_est` stuck high).
#[test]
fn a_panicking_view_releases_its_estimate() {
    let _guard = serial();
    // Aborts (and drops with an active snapshot) hand queued views and large
    // buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = keyspace::lazyfree::BioGuard::new();
    struct Panicker {
        est: usize,
        drops: Arc<AtomicUsize>,
    }
    impl Drop for Panicker {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::SeqCst);
        }
    }
    impl StreamedRecord for Panicker {
        fn db(&self) -> u32 {
            0
        }
        fn key(&self) -> &[u8] {
            b"panic"
        }
        fn expire(&self) -> Option<i64> {
            None
        }
        fn type_byte(&self) -> u8 {
            18
        }
        fn estimated_bytes(&self) -> usize {
            self.est
        }
        fn write_body(
            &self,
            emit: &mut dyn FnMut(&[u8]) -> std::io::Result<()>,
        ) -> std::io::Result<()> {
            emit(&[1; 10])?;
            panic!("injected view panic");
        }
    }
    let drops = Arc::new(AtomicUsize::new(0));
    let path = artifact_path("streamed-panic-est");
    let (mut sink, handle) = writer_rdb(&path, 1 << 20, counts_for(1, 0), None).expect("writer");
    assert!(matches!(
        sink.record_streamed(Box::new(Panicker {
            est: 1000,
            drops: Arc::clone(&drops)
        })),
        keyspace::snapshot_stream::StreamedStatus::Admitted
    ));
    assert_eq!(handle.test_view_estimate(), 1000);
    sink.finish(true);
    wait_until("panic releases the estimate", || {
        handle.test_view_estimate() == 0
    });
    assert!(
        handle.wait().is_err(),
        "a panicking view fails the snapshot"
    );
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    assert!(!path.exists());
    assert!(!temp_leftovers(&path));
    let _ = std::fs::remove_file(&path);
}

/// A write failure in the middle of a view fails the snapshot and drops the view.
#[test]
fn a_writer_failure_inside_a_view_drops_it() {
    let _guard = serial();
    // Aborts (and drops with an active snapshot) hand queued views and large
    // buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = keyspace::lazyfree::BioGuard::new();
    let drops = Arc::new(AtomicUsize::new(0));
    let path = artifact_path("streamed-fail");
    let (mut sink, handle) = writer_rdb(&path, 1 << 20, counts_for(1, 0), None).expect("writer");
    handle.test_hold_in_view(true);
    let fake = Fake::new(b"k", vec![vec![1; 100], vec![2; 100]], &drops);
    let emitted = Arc::clone(&fake.emitted);
    assert!(matches!(
        sink.record_streamed(Box::new(fake)),
        keyspace::snapshot_stream::StreamedStatus::Admitted
    ));
    wait_until("first piece written", || {
        emitted.load(Ordering::SeqCst) == 1
    });
    handle.test_fail_writer();
    assert!(handle.wait().is_err());
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    assert!(
        matches!(
            sink.record_streamed(Box::new(Fake::new(b"late", vec![], &drops))),
            keyspace::snapshot_stream::StreamedStatus::Failed(_)
        ),
        "a failed sink gives the record back"
    );
    assert_eq!(drops.load(Ordering::SeqCst), 2);
    sink.finish(false);
}

/// Three over-cap records commit through the production gates (`Db` step, not by driving
/// the sink directly): the hard gate sits before encoding, so while the writer is held the
/// second and third are not even built — no 2-3 uncounted 600 MB buffers (M1) and no
/// event-loop park (M2). The high-water mark of encoded-but-unwritten over-cap bytes stays
/// under two records, counting the in-progress encode (category bytes never reach two
/// records while blocked). (Red: without the pre-encode gate the `due` slice encodes the
/// second while blocked.)
#[test]
fn three_over_cap_records_commit_via_production_gates() {
    let _guard = serial();
    // Aborts (and drops with an active snapshot) hand queued views and large
    // buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = keyspace::lazyfree::BioGuard::new();
    let before = category_bytes(Category::SnapshotBuffer);
    let mut db = Db::new();
    for key in [b"big1".as_slice(), b"big2".as_slice(), b"big3".as_slice()] {
        push_big_string(&mut db, key);
    }
    let mut counts = [(0, 0); 16];
    counts[0] = (3, 0);
    let path = artifact_path("record-above-cap-production-3");
    let (cap, limit) = (16 << 10, 1 << 20);
    let (sink, handle) = writer_rdb_with_cap(&path, limit, cap, counts, None).expect("writer");
    handle.test_hold_writer(true);
    // Watchdog for the promptness assertions below (`Db` is `!Send`, so the slice
    // calls cannot move to a thread): if a revert ever parks a due slice while the
    // slot is held, abort the sink after 15 s so the test fails on the elapsed
    // assertions instead of hanging the binary. Disarmed before the drain.
    let due_watchdog_wait = sink.hard_wait_handle().expect("a wait handle");
    let due_watchdog_done = Arc::new(AtomicBool::new(false));
    let due_watchdog_flag = Arc::clone(&due_watchdog_done);
    let _due_watchdog = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_secs(15));
        if !due_watchdog_flag.load(Ordering::Acquire) {
            due_watchdog_wait.abort();
        }
    });
    db.start_snapshot(sink);
    // Admit the first over-cap record via one forced slice, then the gate must hold: no
    // second big buffer is built while blocked (category bytes stay flat).
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    assert!(db.snapshot_step_slice_forced(deadline, usize::MAX, false));
    assert!(
        db.snapshot_hard_blocked(),
        "one over-cap record in flight hard-blocks"
    );
    let queued = category_bytes(Category::SnapshotBuffer);
    // Due slices (progress floor) must return promptly without encoding more.
    for _ in 0..5 {
        let start = std::time::Instant::now();
        let active = db.snapshot_step_slice_forced(
            std::time::Instant::now() + Duration::from_secs(10),
            usize::MAX,
            true,
        );
        let elapsed = start.elapsed();
        assert!(active, "still active while hard-blocked");
        assert!(
            elapsed < Duration::from_secs(2),
            "due slice must not park, took {elapsed:?}"
        );
        assert!(db.snapshot_hard_blocked(), "slot still held");
        assert_eq!(
            category_bytes(Category::SnapshotBuffer),
            queued,
            "blocked slices must not encode another big buffer"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    handle.test_hold_writer(false);
    due_watchdog_done.store(true, Ordering::Release);
    // Drain via production gates: step until done, then finish (which now returns None
    // while blocked instead of parking, so loop until Some).
    let start = std::time::Instant::now();
    loop {
        while db.snapshot_step_slice_forced(
            std::time::Instant::now() + Duration::from_secs(10),
            usize::MAX,
            false,
        ) {}
        if db.snapshot_hard_blocked() {
            // Miri runs ~100x slower (fix8 measured a ~75 s drain): the native bound
            // stays tight, Miri gets headroom. A real hang still fails via this bound.
            assert!(
                start.elapsed() < Duration::from_secs(if cfg!(miri) { 300 } else { 30 }),
                "writer did not release the slot"
            );
            std::thread::sleep(Duration::from_millis(5));
            continue;
        }
        match db.finish_snapshot() {
            Some(_sink) => break,
            None => {
                std::thread::sleep(Duration::from_millis(5));
                continue;
            }
        }
    }
    handle.wait().expect("all three over-cap records commit");
    let bytes = std::fs::read(&path).expect("bytes");
    for key in [b"big1".to_vec(), b"big2".to_vec(), b"big3".to_vec()] {
        assert!(
            bytes.windows(key.len()).any(|w| w == key.as_slice()),
            "all large objects are in the dump"
        );
    }
    drop(db);
    assert_eq!(category_bytes(Category::SnapshotBuffer), before);
    let _ = std::fs::remove_file(path);
}

/// The event loop is not blocked: with the writer held on a big record, a
/// progress-floor-due slice returns promptly without encoding and the hard gate holds,
/// whatever `due` says (M2).
#[test]
fn hard_gate_blocks_due_slice_without_encoding() {
    let _guard = serial();
    // Aborts (and drops with an active snapshot) hand queued views and large
    // buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = keyspace::lazyfree::BioGuard::new();
    let before = category_bytes(Category::SnapshotBuffer);
    let mut db = Db::new();
    for key in [b"big1".as_slice(), b"big2".as_slice()] {
        push_big_string(&mut db, key);
    }
    let mut counts = [(0, 0); 16];
    counts[0] = (2, 0);
    let path = artifact_path("hard-gate-due");
    let (sink, handle) =
        writer_rdb_with_cap(&path, 1 << 20, 16 << 10, counts, None).expect("writer");
    handle.test_hold_writer(true);
    db.start_snapshot(sink);
    // Admit the first over-cap record via one forced slice, then the gate must hold.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    assert!(db.snapshot_step_slice_forced(deadline, usize::MAX, false));
    assert!(
        db.snapshot_hard_blocked(),
        "one over-cap record in flight hard-blocks"
    );
    let queued = category_bytes(Category::SnapshotBuffer);
    let recorded = db.snapshot_hard_blocked() as usize;
    assert_eq!(recorded, 1);
    // A due slice (ignore_backpressure) must still return promptly without encoding more.
    let start = std::time::Instant::now();
    let active = db.snapshot_step_slice_forced(
        std::time::Instant::now() + Duration::from_secs(10),
        usize::MAX,
        true,
    );
    let elapsed = start.elapsed();
    assert!(active, "the snapshot is still active while hard-blocked");
    assert!(
        elapsed < Duration::from_secs(2),
        "a due slice must not park behind the writer, took {elapsed:?}"
    );
    assert!(
        db.snapshot_hard_blocked(),
        "the slot is still held after the due slice"
    );
    assert_eq!(
        category_bytes(Category::SnapshotBuffer),
        queued,
        "a blocked due slice must not encode a second big buffer"
    );
    handle.test_hold_writer(false);
    // finish is non-blocking: loop until it completes after the release.
    loop {
        while db.snapshot_step_slice_forced(
            std::time::Instant::now() + Duration::from_secs(10),
            usize::MAX,
            false,
        ) {}
        match db.finish_snapshot() {
            Some(_s) => break,
            None => std::thread::sleep(Duration::from_millis(5)),
        }
    }
    handle.wait().expect("both records commit after release");
    assert_eq!(category_bytes(Category::SnapshotBuffer), before);
    let _ = std::fs::remove_file(path);
}

/// One over-cap record alone still commits (the 600 MB list saves on the scheme-C path).
#[test]
fn a_single_whole_encoded_record_above_the_hard_cap_commits() {
    let _guard = serial();
    // Aborts (and drops with an active snapshot) hand queued views and large
    // buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = keyspace::lazyfree::BioGuard::new();
    let before = category_bytes(Category::SnapshotBuffer);
    let path = artifact_path("record-above-cap-single");
    let (mut sink, handle) = writer_with_cap(&path, 1 << 20, 16 << 10).expect("writer");
    handle.test_hold_writer(true);
    let big = vec![7u8; 200 << 10];
    let slot = match sink.try_acquire_slot() {
        Acquire::Got(s) => Some(s),
        Acquire::Busy | Acquire::Failed => panic!("slot must be free for a lone record"),
    };
    sink.record_encoded(0, b"a", None, big.clone(), slot);
    assert!(!handle.failed(), "a lone over-cap record is admitted");
    handle.test_hold_writer(false);
    sink.finish(true);
    handle.wait().expect("a lone record above the cap commits");
    let bytes = std::fs::read(&path).expect("bytes");
    assert!(bytes.len() >= 200 << 10);
    assert_eq!(category_bytes(Category::SnapshotBuffer), before);
    std::fs::remove_file(path).expect("remove");
}

/// M-1: the default-build write hook gates over-cap strings on the over-cap slot.
/// One over-cap record is held in flight then other over-cap strings are overwritten,
/// deleted and expired. The dump must succeed with the pre-images, and at most one
/// over-cap record is ever in flight. Before the fix the hook built the second record
/// with no token and the flush refused it, failing the snapshot.
#[test]
fn write_hook_gates_over_cap_strings_on_the_slot() {
    let _guard = serial();
    // Aborts (and drops with an active snapshot) hand queued views and large
    // buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = keyspace::lazyfree::BioGuard::new();
    let before = category_bytes(Category::SnapshotBuffer);
    // Smaller values under Miri (still over the 1024 cap and over MOVE_MIN_BYTES, so
    // the gated Bytes and Moved paths are both exercised).
    #[cfg(miri)]
    const VALUE_LEN: usize = 5000;
    #[cfg(not(miri))]
    const VALUE_LEN: usize = 8192;
    // Plain strings are stored verbatim (no integer/LZF recode on this path), so an
    // ASCII marker at the front of each value is findable in the dump.
    fn marked(marker: &[u8], fill: u8) -> Vec<u8> {
        let mut v = vec![fill; VALUE_LEN];
        v[..marker.len()].copy_from_slice(marker);
        v
    }
    let mut db = Db::new();
    // Two keys per op type: the first forced slice visits exactly one key, so every op
    // still has an unvisited key exercising the hook whatever the scan order is.
    for (key, marker) in [
        (b"o1".as_slice(), b"OLD-O1-MARKER-0001".as_slice()),
        (b"o2".as_slice(), b"OLD-O2-MARKER-0002".as_slice()),
        (b"d1".as_slice(), b"OLD-D1-MARKER-0003".as_slice()),
        (b"d2".as_slice(), b"OLD-D2-MARKER-0004".as_slice()),
        (b"e1".as_slice(), b"OLD-E1-MARKER-0005".as_slice()),
        (b"e2".as_slice(), b"OLD-E2-MARKER-0006".as_slice()),
    ] {
        db.set(key, &marked(marker, b'a'), None);
    }
    let mut counts = [(0, 0); 16];
    counts[0] = (6, 0);
    let path = artifact_path("write-hook-over-cap-gate");
    let (sink, handle) = writer_rdb_with_cap(&path, 1 << 20, 1024, counts, None).expect("writer");
    handle.test_hold_writer(true);
    db.start_snapshot(sink);
    // Admit exactly one over-cap record, then the gate must hold: it stays queued
    // (the writer is held) with the slot owned.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    assert!(db.snapshot_step_slice_forced(deadline, usize::MAX, false));
    assert!(
        db.snapshot_hard_blocked(),
        "one over-cap record in flight hard-blocks"
    );
    // Release before the hook writes below: they wait (bounded by the writer draining
    // the held record) and the gate serialises the rest, one at a time.
    handle.test_hold_writer(false);
    // Overwrite (moved SDS), delete (moved SDS) and expire (borrowed copy) over-cap
    // strings while the first record is still in flight or just drained.
    db.set(b"o1", &marked(b"NEW-O1-MARKER-1001", b'b'), None);
    db.set(b"o2", &marked(b"NEW-O2-MARKER-1002", b'b'), None);
    assert!(db.delete(b"d1"));
    assert!(db.delete(b"d2"));
    assert!(db.set_expire(b"e1", Some(1_234_567_890_123)));
    assert!(db.set_expire(b"e2", Some(1_234_567_890_124)));
    // Drain via production gates.
    let start = std::time::Instant::now();
    loop {
        while db.snapshot_step_slice_forced(
            std::time::Instant::now() + Duration::from_secs(10),
            usize::MAX,
            false,
        ) {}
        if db.snapshot_hard_blocked() {
            assert!(
                start.elapsed() < Duration::from_secs(30),
                "writer did not release the slot"
            );
            std::thread::sleep(Duration::from_millis(5));
            continue;
        }
        match db.finish_snapshot() {
            Some(_sink) => break,
            None => std::thread::sleep(Duration::from_millis(5)),
        }
    }
    assert_eq!(handle.recorded_keys(), 6, "every key is recorded once");
    // At most one over-cap record was ever encoded-but-unwritten: two values at once
    // would peak at twice the value.
    let peak = handle.over_cap_bytes_peak();
    assert!(
        peak < VALUE_LEN + 2500,
        "peak over-cap bytes {peak} exceeds one record"
    );
    handle
        .wait()
        .expect("dump with hooked over-cap strings commits");
    let bytes = std::fs::read(&path).expect("dump bytes");
    let contains = |needle: &[u8]| bytes.windows(needle.len()).any(|w| w == needle);
    for key in [
        b"o1".to_vec(),
        b"o2".to_vec(),
        b"d1".to_vec(),
        b"d2".to_vec(),
        b"e1".to_vec(),
        b"e2".to_vec(),
    ] {
        assert!(
            contains(&key),
            "key {} is in the dump",
            String::from_utf8_lossy(&key)
        );
    }
    // Pre-images, not the replacements: whichever key the first slice visited was
    // recorded by the traversal, the rest by the hook; replacements are skipped.
    for marker in [
        b"OLD-O1-MARKER-0001".as_slice(),
        b"OLD-O2-MARKER-0002".as_slice(),
        b"OLD-D1-MARKER-0003".as_slice(),
        b"OLD-D2-MARKER-0004".as_slice(),
        b"OLD-E1-MARKER-0005".as_slice(),
        b"OLD-E2-MARKER-0006".as_slice(),
    ] {
        assert!(
            contains(marker),
            "pre-image {} is in the dump",
            String::from_utf8_lossy(marker)
        );
    }
    for marker in [
        b"NEW-O1-MARKER-1001".as_slice(),
        b"NEW-O2-MARKER-1002".as_slice(),
    ] {
        assert!(
            !contains(marker),
            "replacement {} must not be in the dump",
            String::from_utf8_lossy(marker)
        );
    }
    drop(db);
    assert_eq!(category_bytes(Category::SnapshotBuffer), before);
    let _ = std::fs::remove_file(path);
}

/// M-2: the step functions must not consume the snapshot on a terminal abort.
/// Fail the writer, run the crate's own `while snapshot_step() {}` idiom, then finish:
/// it must not panic and must report the failure. Before the fix the step took the
/// snapshot and `finish_snapshot` panicked on `expect("active snapshot")`.
#[test]
fn finish_snapshot_after_failed_steps_reports_failure_without_panicking() {
    let _guard = serial();
    // Aborts (and drops with an active snapshot) hand queued views and large
    // buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = keyspace::lazyfree::BioGuard::new();
    let before = category_bytes(Category::SnapshotBuffer);
    let mut db = Db::new();
    db.set(b"k1", b"v1", None);
    db.set(b"k2", b"v2", None);
    let mut counts = [(0, 0); 16];
    counts[0] = (2, 0);
    let path = artifact_path("finish-after-failed-steps");
    let (sink, handle) = writer_rdb_with_cap(&path, 1 << 20, 1024, counts, None).expect("writer");
    db.start_snapshot(sink);
    handle.test_fail_writer();
    // The crate's own traversal idiom: steps mark the terminal sink and stop.
    while db.snapshot_step() {}
    // The budget and slice variants mark, not take, either.
    assert!(!db.snapshot_step_budget(Duration::from_secs(1)));
    assert!(!db.snapshot_step_slice(std::time::Instant::now() + Duration::from_secs(1), 4));
    let sink = db.finish_snapshot();
    let mut sink = sink.expect("finish reports the failed snapshot");
    assert!(sink.failed() || sink.aborted(), "failure is reported");
    sink.finish(false);
    drop(sink);
    drop(db);
    assert!(handle.wait().is_err(), "writer reports the failure");
    assert_eq!(category_bytes(Category::SnapshotBuffer), before);
    let _ = std::fs::remove_file(path);
}

/// L-3: an aborted-but-not-failed sink can never commit. Abort, then `finish(true)`:
/// the writer must refuse the trailer/rename and report the abort instead of leaving
/// a partial dump. Before the fix `complete(true)` and the writer's commit check
/// ignored `aborted`, so the partial dump was renamed over any good one.
#[test]
fn aborted_sink_refuses_commit_on_finish_true() {
    let _guard = serial();
    // Aborts (and drops with an active snapshot) hand queued views and large
    // buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = keyspace::lazyfree::BioGuard::new();
    let before = category_bytes(Category::SnapshotBuffer);
    let mut counts = [(0, 0); 16];
    counts[0] = (1, 0);
    let path = artifact_path("aborted-no-commit");
    let (mut sink, handle) =
        writer_rdb_with_cap(&path, 1 << 20, 1024, counts, None).expect("writer");
    sink.record(Record {
        db: 0,
        key: b"k".to_vec(),
        value: b"v".to_vec(),
        expire: None,
    });
    sink.abort_sink();
    assert!(sink.aborted());
    sink.finish(true);
    assert!(handle.wait().is_err(), "aborted snapshot reports the abort");
    assert!(!path.exists(), "no partial dump is left behind");
    assert_eq!(category_bytes(Category::SnapshotBuffer), before);
    let _ = std::fs::remove_file(path);
}

/// L-5: a direct KSS `record_streamed` reports a held slot as retryable `Busy` and a
/// dead sink as terminal `Failed`, not the same `Err`. The writer distinguishes them
/// the way `record_raw` callers do: wait with no lock held, then retry on `Busy`.
#[test]
fn kss_record_streamed_distinguishes_busy_from_failed() {
    use keyspace::snapshot_stream::StreamedStatus;
    let _guard = serial();
    // Aborts (and drops with an active snapshot) hand queued views and large
    // buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = keyspace::lazyfree::BioGuard::new();
    let drops = Arc::new(AtomicUsize::new(0));
    let path = artifact_path("streamed-busy-vs-failed");
    let (mut sink, handle) = writer_with_cap(&path, 1 << 20, 1024).expect("writer");
    // Hold the slot directly: an over-cap record is retryable, and the sink is fine.
    let slot = match sink.try_acquire_slot() {
        Acquire::Got(s) => s,
        Acquire::Busy | Acquire::Failed => panic!("slot must be free"),
    };
    let mut big = Fake::new(b"big", vec![vec![1; 10]], &drops);
    big.est = 2048;
    match sink.record_streamed(Box::new(big)) {
        StreamedStatus::Busy(record) => {
            assert_eq!(record.key(), b"big", "Busy gives the record back untouched");
        }
        StreamedStatus::Admitted => panic!("slot is held: must not admit"),
        StreamedStatus::Failed(_) => panic!("slot held is retryable, not terminal"),
    }
    assert!(!sink.failed());
    drop(slot);
    // After an abort the same record is terminal.
    sink.abort_sink();
    let mut big = Fake::new(b"big", vec![vec![1; 10]], &drops);
    big.est = 2048;
    assert!(matches!(
        sink.record_streamed(Box::new(big)),
        StreamedStatus::Failed(_)
    ));
    sink.finish(false);
    assert!(handle.wait().is_err());
    let _ = std::fs::remove_file(path);
}

/// Small chunks still accumulate against the cap while a big record is queued, through the
/// `pending_records` path (`record_raw` small records buffered, then a refused flush), so
/// a revert of the L3 counting fix fails.
#[test]
fn small_chunks_still_trip_the_cap_next_to_a_big_record() {
    let _guard = serial();
    // Aborts (and drops with an active snapshot) hand queued views and large
    // buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = keyspace::lazyfree::BioGuard::new();
    let before = category_bytes(Category::SnapshotBuffer);
    let path = artifact_path("small-chunks-cap");
    // Small limit forces `pending` to flush in small chunks, so each flush is admitted
    // separately and the L3 `pending_records` counting (only on admission) is exercised.
    let (mut sink, handle) = writer_with_cap(&path, 8 << 10, 16 << 10).expect("writer");
    handle.test_hold_writer(true);
    let slot = match sink.try_acquire_slot() {
        Acquire::Got(s) => Some(s),
        _ => panic!("slot must be free"),
    };
    sink.record_encoded(0, b"big", None, vec![1u8; 100 << 10], slot);
    // Small strings via the buffered `record_raw` path (KSS small chunks): they sit in
    // `pending` with `pending_records` uncounted until the containing chunk is admitted.
    for _ in 0..4 {
        sink.record_raw(0, b"k", ValueRef::Bytes(&[2u8; 6 << 10]), None);
    }
    // Force the last pending bytes out: the flush is refused (capped), and the refused
    // records never bump `recorded_keys`.
    sink.finish(false);
    assert!(handle.failed(), "6 KiB records past a 16 KiB cap trip it");
    // L3: only the admitted records count (the big over-cap plus the two 6 KiB chunks that
    // fit under the 16 KiB cap); refused chunks never bump `recorded_keys`.
    assert_eq!(handle.recorded_keys(), 3);
    handle.test_hold_writer(false);
    assert!(handle.wait().is_err());
    assert_eq!(category_bytes(Category::SnapshotBuffer), before);
}

/// An over-cap record on the production RDB admission path (Db record_raw of two large
/// strings through record_encoded; large lists stream via views since step 4): the first is admitted alone and the second
/// waits for the writer to release the slot, so both commit and accumulation stays bounded
/// to one over-cap record (red: both were admitted before the one-in-flight bound; the
/// interim fix failed the second instead of waiting for it).
#[test]
fn production_rdb_admission_bounds_over_cap_records() {
    let _guard = serial();
    // Aborts (and drops with an active snapshot) hand queued views and large
    // buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = keyspace::lazyfree::BioGuard::new();
    let before = category_bytes(Category::SnapshotBuffer);
    let mut db = Db::new();
    for key in [b"big1".as_slice(), b"big2".as_slice()] {
        push_big_string(&mut db, key);
    }
    let mut counts = [(0, 0); 16];
    counts[0] = (2, 0);
    let path = artifact_path("production-over-cap");
    let (sink, handle) =
        writer_rdb_with_cap(&path, 1 << 20, 16 << 10, counts, None).expect("writer");
    handle.test_hold_writer(true);
    let handle = Arc::new(Mutex::new(handle));
    // The writer is held, so the second over-cap record must wait (not fail) until the
    // releaser lets the writer drain the first.
    let releaser = {
        let handle = Arc::clone(&handle);
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(300));
            let handle = handle.lock().unwrap();
            assert!(
                !handle.failed(),
                "a waiting second record must not trip the cap"
            );
            handle.test_hold_writer(false);
        })
    };
    db.start_snapshot(sink);
    // Non-blocking finish: the snapshot stays active while blocked; retry until done.
    // The releaser frees the writer after 300 ms; the gate waits instead of failing.
    let start = std::time::Instant::now();
    loop {
        // Miri runs ~100x slower (fix8 measured a ~75 s drain on the sibling
        // three-record test): the native bound stays tight, Miri gets headroom.
        assert!(
            start.elapsed() < Duration::from_secs(if cfg!(miri) { 300 } else { 30 }),
            "snapshot did not complete after release"
        );
        if db.snapshot_hard_blocked() {
            std::thread::sleep(Duration::from_millis(5));
            continue;
        }
        // Step until the slice says done (false) or blocked (true with hard_blocked set
        // on the next check). A single slice may admit the next over-cap record and then
        // report active; the outer loop retries after the writer drains it.
        let mut stepped = false;
        while db.snapshot_step_slice_forced(
            std::time::Instant::now() + Duration::from_secs(10),
            usize::MAX,
            false,
        ) {
            stepped = true;
            if db.snapshot_hard_blocked() {
                break;
            }
        }
        if db.snapshot_hard_blocked() {
            std::thread::sleep(Duration::from_millis(5));
            continue;
        }
        // No more entries and no slot held: finish must complete.
        if !stepped {
            match db.finish_snapshot() {
                Some(_s) => break,
                None => {
                    std::thread::sleep(Duration::from_millis(5));
                    continue;
                }
            }
        }
    }
    // Ensure the releaser ran before asserting the peak (it releases the hold).
    releaser.join().expect("releaser");
    let handle = match Arc::try_unwrap(handle) {
        Ok(h) => h.into_inner().expect("unpoisoned"),
        Err(_) => panic!("the releaser still holds the handle"),
    };
    // At most one over-cap record is ever in flight: native records are ~225 KiB
    // (two would peak at ~450 KiB), Miri records ~50 KiB. Two at once would peak at
    // twice the value either way.
    let one_record_peak = if cfg!(miri) { 100 << 10 } else { 400 << 10 };
    assert!(
        handle.over_cap_bytes_peak() < one_record_peak,
        "at most one over-cap record is ever in flight, got {}",
        handle.over_cap_bytes_peak()
    );
    assert_eq!(handle.recorded_keys(), 2, "both records are counted");
    handle.wait().expect("both over-cap records commit");
    // RDB compresses the repetitive payloads, so look for the literal keys (as the
    // writer-view streaming test does) rather than asserting on file size.
    let bytes = std::fs::read(&path).expect("dump");
    for key in [b"big1".to_vec(), b"big2".to_vec()] {
        assert!(
            bytes.windows(key.len()).any(|w| w == key.as_slice()),
            "both large objects are in the dump"
        );
    }
    drop(db);
    assert_eq!(category_bytes(Category::SnapshotBuffer), before);
    let _ = std::fs::remove_file(path);
}

/// `finish_snapshot` with the last record over the cap and the writer held returns
/// promptly without parking; the snapshot completes on later ticks.
#[test]
fn finish_snapshot_with_last_record_over_cap_returns_promptly() {
    let _guard = serial();
    // Aborts (and drops with an active snapshot) hand queued views and large
    // buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = keyspace::lazyfree::BioGuard::new();
    let before = category_bytes(Category::SnapshotBuffer);
    let mut db = Db::new();
    push_big_string(&mut db, b"big");
    let mut counts = [(0, 0); 16];
    counts[0] = (1, 0);
    let path = artifact_path("finish-prompt");
    let (sink, handle) =
        writer_rdb_with_cap(&path, 1 << 20, 16 << 10, counts, None).expect("writer");
    handle.test_hold_writer(true);
    // Watchdog for the promptness assertion below (`Db` is `!Send`, so the `finish`
    // call itself cannot move to a thread): if a revert ever parks the finish while
    // the slot is held, abort the sink after 10 s so the test fails on the elapsed
    // assertion instead of hanging the binary. Disarmed right after the call.
    let watchdog_wait = sink.hard_wait_handle().expect("a wait handle");
    let watchdog_done = Arc::new(AtomicBool::new(false));
    let watchdog_flag = Arc::clone(&watchdog_done);
    let _watchdog = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_secs(10));
        if !watchdog_flag.load(Ordering::Acquire) {
            watchdog_wait.abort();
        }
    });
    db.start_snapshot(sink);
    // Step until only the hard-blocked tail remains.
    while db.snapshot_step_slice_forced(
        std::time::Instant::now() + Duration::from_secs(10),
        usize::MAX,
        false,
    ) {}
    assert!(
        db.snapshot_hard_blocked(),
        "the last record must be over-cap in flight"
    );
    let start = std::time::Instant::now();
    let early = db.finish_snapshot();
    let elapsed = start.elapsed();
    watchdog_done.store(true, Ordering::Release);
    assert!(
        early.is_none(),
        "finish must return still-active while blocked, not park"
    );
    assert!(
        elapsed < Duration::from_secs(2),
        "finish must not park behind the writer, took {elapsed:?}"
    );
    handle.test_hold_writer(false);
    // Later ticks complete it.
    loop {
        while db.snapshot_step_slice_forced(
            std::time::Instant::now() + Duration::from_secs(10),
            usize::MAX,
            false,
        ) {}
        match db.finish_snapshot() {
            Some(_s) => break,
            None => std::thread::sleep(Duration::from_millis(5)),
        }
    }
    handle.wait().expect("dump commits after release");
    drop(db);
    assert_eq!(category_bytes(Category::SnapshotBuffer), before);
    let _ = std::fs::remove_file(path);
}

/// The over-cap gate across two threads: the waiter acquires the token before encoding
/// (holding only the queue lock while waiting) and the writer's token drop wakes it
/// without needing any sink-side lock. Runs in the 64-seed `miri_two_thread` gate, so
/// sizes stay tiny.
#[cfg(feature = "snapshot-thread")]
#[test]
fn miri_two_thread_over_cap_wait_admits_one_at_a_time() {
    let _guard = serial();
    // Aborts (and drops with an active snapshot) hand queued views and large
    // buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = keyspace::lazyfree::BioGuard::new();
    let before = category_bytes(Category::SnapshotBuffer);
    let path = artifact_path("record-over-cap-two-thread");
    let (sink, handle) = keyspace::snapshot_stream::writer_rdb_thread_capped(
        &path,
        1 << 10,
        32,
        counts_for(2, 0),
        None,
    )
    .expect("writer");
    handle.test_hold_writer(true);
    let sink = Arc::new(Mutex::new(sink));
    let first_slot = {
        let guard = sink.lock().unwrap();
        match guard.try_acquire_slot() {
            Acquire::Got(s) => Some(s),
            _ => panic!("slot must be free"),
        }
    };
    sink.lock()
        .unwrap()
        .record_encoded(0, b"a", None, vec![7u8; 64], first_slot);
    assert!(!handle.failed(), "the first over-cap record is admitted");
    assert!(
        sink.lock().unwrap().hard_blocked(),
        "the slot stays held while the writer is held"
    );
    // Gate-aware waiter: acquires before allocating, so no second 64 B buffer exists
    // while blocked; admitted only after the writer releases the slot.
    let sink2 = Arc::clone(&sink);
    let waiter = std::thread::spawn(move || {
        let slot = loop {
            let acquire = {
                let guard = sink2.lock().unwrap();
                if guard.failed() {
                    return;
                }
                guard.try_acquire_slot()
            };
            match acquire {
                Acquire::Got(s) => break Some(s),
                Acquire::Busy => {
                    let h = sink2.lock().unwrap().hard_wait_handle().unwrap();
                    // Test-harness thread (empty registry): a non-pumping park is
                    // enough; the production pump needs the executor `&mut Db`.
                    if !h.park_not_hard_blocked() {
                        return;
                    }
                    continue;
                }
                Acquire::Failed => return,
            }
        };
        // Allocate only after owning the slot.
        let buf = vec![7u8; 64];
        let mut guard = sink2.lock().unwrap();
        if guard.failed() {
            return;
        }
        guard.record_encoded(0, b"b", None, buf, slot);
    });
    let started = std::time::Instant::now();
    while started.elapsed() < Duration::from_millis(200) {
        assert!(!handle.failed(), "the waiter must not trip the cap");
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(
        !waiter.is_finished(),
        "the second record waits while the writer holds the first"
    );
    handle.test_hold_writer(false);
    waiter.join().expect("waiter admitted after release");
    assert!(
        handle.over_cap_bytes_peak() < 128,
        "one over-cap record at a time, got {}",
        handle.over_cap_bytes_peak()
    );
    sink.lock().unwrap().finish(true);
    handle.wait().expect("both records commit");
    assert_eq!(category_bytes(Category::SnapshotBuffer), before);
    std::fs::remove_file(path).expect("remove");
}

/// `Acquire::Failed` is terminal: with the writer failed and the slot free
/// (`over_cap == 0`), a pending acquire reports `Failed` instead of spinning. The
/// round-3 `reserve()` returned false here (`over_cap == 0 && failed`) and the caller
/// retried forever as a "lost reserve race", so the acquire loop runs in a thread with
/// a bounded `recv_timeout`: on the old code the timeout fires instead of hanging the
/// test binary.
#[test]
fn failed_sink_with_free_slot_reports_failed_not_busy() {
    let _guard = serial();
    // Aborts (and drops with an active snapshot) hand queued views and large
    // buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = keyspace::lazyfree::BioGuard::new();
    let before = category_bytes(Category::SnapshotBuffer);
    let path = artifact_path("failed-free-slot");
    let (sink, handle) =
        writer_rdb_with_cap(&path, 1 << 20, 1024, counts_for(0, 0), None).expect("writer");
    // Fail the writer with the slot free.
    handle.test_fail_writer();
    assert!(handle.failed(), "writer failure is visible");
    assert!(
        !sink.hard_blocked(),
        "no over-cap record is in flight (over_cap == 0)"
    );
    // Direct: a failed sink reports `Failed`, never `Busy`, when the slot is free.
    assert!(
        matches!(sink.try_acquire_slot(), Acquire::Failed),
        "a failed sink must report Failed, not Busy"
    );
    // Production loop shape (acquire, wait outside any sink lock, retry; abort on
    // `Failed`): it terminates promptly instead of spinning.
    let hard_wait = sink.hard_wait_handle().expect("a wait handle");
    let (tx, rx) = std::sync::mpsc::channel();
    let waiter = std::thread::spawn(move || {
        let admitted = loop {
            match hard_wait.try_acquire_slot() {
                Acquire::Got(slot) => {
                    drop(slot);
                    break true;
                }
                Acquire::Busy => {
                    // Test-harness thread: park only (no attached tables to pump).
                    if !hard_wait.park_not_hard_blocked() {
                        break false;
                    }
                }
                Acquire::Failed => break false,
            }
        };
        let _ = tx.send(admitted);
    });
    assert!(
        !rx.recv_timeout(Duration::from_secs(10))
            .expect("the pending acquire must terminate"),
        "a failed sink must report Failed, not spin"
    );
    waiter.join().expect("waiter thread joins");
    drop(sink);
    assert!(handle.wait().is_err(), "injected writer failure");
    assert_eq!(category_bytes(Category::SnapshotBuffer), before);
    let _ = std::fs::remove_file(path);
}

// Fix2 (scheme C): BGSAVE must do no filesystem work on the calling thread. Fresh temp
// folders only; every path below is removed by its own test.
fn fix2_fresh_dir(name: &str) -> PathBuf {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let n = NEXT.fetch_add(1, Ordering::Relaxed);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let dir = std::env::temp_dir().join(format!(
        "ferrokv-fix2-{name}-{}-{n}-{nanos}-{:016x}",
        std::process::id(),
        seed_unique()
    ));
    std::fs::create_dir_all(&dir).expect("fresh temp dir");
    dir
}

fn fix2_temp_names(path: &Path) -> Vec<PathBuf> {
    let stem = path
        .file_name()
        .expect("file name")
        .to_string_lossy()
        .into_owned();
    let Some(parent) = path.parent() else {
        return Vec::new();
    };
    std::fs::read_dir(parent)
        .map(|entries| {
            entries
                .flatten()
                .map(|e| e.path())
                .filter(|p| {
                    p.file_name().is_some_and(|n| {
                        let n = n.to_string_lossy().into_owned();
                        n.starts_with(&stem) && n.contains(".tmp-")
                    })
                })
                .collect()
        })
        .unwrap_or_default()
}

/// The synchronous part of `writer()` performs no filesystem calls: the stale-temp
/// reclaim and the exclusive temp create run in the writer thread before its first
/// write. Fails if the caller thread issued even one fs op.
#[test]
fn fix2_writer_sync_path_performs_no_fs_calls() {
    let _guard = serial();
    // Aborts (and drops with an active snapshot) hand queued views and large
    // buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = keyspace::lazyfree::BioGuard::new();
    let dir = fix2_fresh_dir("nofs");
    let path = dir.join("dump.rdb");
    test_reset_sync_fs_ops();
    let (mut sink, handle) = writer(&path, 1024).expect("writer stays sync-Ok");
    assert_eq!(
        test_sync_fs_ops(),
        0,
        "writer() must do no fs on the calling thread"
    );
    test_reset_sync_fs_ops();
    let mut counts = [(0usize, 0usize); 16];
    counts[0] = (1, 0);
    let (mut rdb_sink, rdb_handle) =
        writer_rdb(&path, 1024, counts, None).expect("rdb writer stays sync-Ok");
    assert_eq!(
        test_sync_fs_ops(),
        0,
        "writer_rdb() must do no fs on the calling thread"
    );
    sink.record(Record {
        db: 0,
        key: b"k".to_vec(),
        value: b"v".to_vec(),
        expire: None,
    });
    sink.finish(true);
    handle.wait().expect("kss writer commits");
    rdb_sink.record(Record {
        db: 0,
        key: b"k".to_vec(),
        value: b"v".to_vec(),
        expire: None,
    });
    rdb_sink.finish(true);
    rdb_handle.wait().expect("rdb writer commits");
    assert!(fix2_temp_names(&path).is_empty(), "no temp left behind");
    std::fs::remove_file(&path).ok();
    std::fs::remove_dir_all(&dir).ok();
}

/// A temp-create failure is reported asynchronously: `writer()` still succeeds
/// synchronously and the error surfaces in `wait()`, like Valkey's failed child.
#[test]
fn fix2_writer_temp_create_failure_is_async() {
    let _guard = serial();
    // Aborts (and drops with an active snapshot) hand queued views and large
    // buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = keyspace::lazyfree::BioGuard::new();
    let dir = fix2_fresh_dir("asyncfail");
    // The parent directory does not exist, so the exclusive create fails with NotFound
    // in the writer thread, never on the caller.
    let path = dir.join("no-such-dir").join("dump.rdb");
    test_reset_sync_fs_ops();
    let (mut sink, handle) =
        writer(&path, 1024).expect("temp-create failure must not fail synchronously");
    assert_eq!(
        test_sync_fs_ops(),
        0,
        "no fs on the calling thread even when the create will fail"
    );
    sink.record(Record {
        db: 0,
        key: b"k".to_vec(),
        value: b"v".to_vec(),
        expire: None,
    });
    sink.finish(true);
    let error = handle
        .wait()
        .expect_err("missing parent must fail asynchronously");
    assert!(
        !path.exists(),
        "no partial dump at the destination: {error}"
    );
    assert!(fix2_temp_names(&path).is_empty(), "no temp left behind");
    std::fs::remove_dir_all(&dir).ok();
}

/// A concurrent writer is never swept: while writer A's temp exists on disk, creating
/// writer B (whose thread sweeps before its own first write) must leave A's temp alone,
/// and both writers then commit. (On Windows the two commits race `MoveFileExW` onto
/// the same final path, which can fail transiently with access/sharing violations when
/// the other rename is in flight; `platform::durable_replace` retries those boundedly.)
#[test]
fn fix2_concurrent_writer_is_never_swept() {
    let _guard = serial();
    // Aborts (and drops with an active snapshot) hand queued views and large
    // buffers to the bio thread; join it at test end so Miri sees no live thread.
    let _bio = keyspace::lazyfree::BioGuard::new();
    let dir = fix2_fresh_dir("nosweep");
    let path = dir.join("dump.rdb");
    let (mut sink_a, handle_a) = writer(&path, 1024).expect("writer A");
    // Wait (bounded) until A's writer thread has created its temp on disk.
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    let temp_a = loop {
        let temps = fix2_temp_names(&path);
        if let Some(first) = temps.into_iter().next() {
            break first;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "writer A never created its temp"
        );
        std::thread::sleep(Duration::from_millis(1));
    };
    assert!(temp_a.exists(), "writer A's temp is on disk");
    let (mut sink_b, handle_b) = writer(&path, 1024).expect("writer B");
    // Wait (bounded) until B's writer thread has created its own temp: B's sweep ran
    // before that create, so A's temp must have survived it.
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        let temps = fix2_temp_names(&path);
        if temps.len() >= 2 {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "writer B never created its temp"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    assert!(
        temp_a.exists(),
        "writer B's sweep must not delete writer A's live temp"
    );
    for (sink, key) in [
        (&mut sink_a, b"a".as_slice()),
        (&mut sink_b, b"b".as_slice()),
    ] {
        sink.record(Record {
            db: 0,
            key: key.to_vec(),
            value: b"v".to_vec(),
            expire: None,
        });
        sink.finish(true);
    }
    handle_a.wait().expect("writer A commits");
    handle_b.wait().expect("writer B commits");
    assert!(fix2_temp_names(&path).is_empty(), "no temp left behind");
    let records = load(&path).expect("destination is a complete dump");
    assert_eq!(records.len(), 1, "last writer wins with one record");
    std::fs::remove_file(&path).ok();
    std::fs::remove_dir_all(&dir).ok();
}
