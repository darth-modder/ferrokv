#![forbid(unsafe_code)]
use keyspace::{Db, Record, ResizePolicy, SnapshotSink};
use proptest::prelude::*;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

// The jemalloc/mimalloc runs query block size classes, which is only defined for blocks
// from AccountedAllocator, so the test binary installs it globally like the lib tests;
// under Miri (or without those features) the macro is a no-op.
#[cfg(all(any(feature = "jemalloc", feature = "mimalloc"), not(miri)))]
alloc_acct::install_global_allocator!();

struct SharedSink(Arc<Mutex<Vec<Record>>>);
impl SnapshotSink for SharedSink {
    fn record(&mut self, record: Record) {
        self.0.lock().expect("sink mutex").push(record);
    }
}
fn key(i: u8) -> Vec<u8> {
    format!("key-{i:03}").into_bytes()
}

// Miri is ~1000x slower, so it runs a small number of cases (still every code path).
#[cfg(miri)]
const CASES: u32 = 12;
#[cfg(not(miri))]
const CASES: u32 = 10_000;

proptest! {
    #![proptest_config(ProptestConfig { cases: CASES, max_shrink_iters: 0, failure_persistence: None, ..ProptestConfig::default() })]
    #[test]
    fn scan_guarantee(actions in prop::collection::vec(any::<u8>(), 24..48)) {
        // Small values only, but hold a guard so this binary never ends with the
        // bio thread alive under Miri.
        let _bio = keyspace::lazyfree::BioGuard::new();
        let mut db = Db::new();
        for i in 0..16 { db.set(&key(i), b"stable", None); }
        for i in 16..112 { db.set(&key(i), b"temporary", None); }
        let mut seen = BTreeSet::new();
        let mut cursor = 0;
        let mut step = 0;
        loop {
            let action = actions[step % actions.len()];
            if step == 1 {
                for i in 112..144 { db.set(&key(i), b"temporary", None); }
                while db.rehashing() { db.rehash_microseconds(1_000); }
            }
            if step == 2 {
                for i in 16..144 { db.delete(&key(i)); }
                while db.rehashing() { db.rehash_microseconds(1_000); }
            }
            if action & 1 == 0 { db.set(&key(16 + action % 64), b"temporary", None); }
            else { db.delete(&key(16 + action % 64)); }
            if action & 2 != 0 { db.rehash_microseconds(1); }
            cursor = db.scan_keys(cursor, |db, k| {
                let k = k.to_vec();
                if k < key(16) { seen.insert(k); }
                else if action & 4 != 0 { db.delete(&k); }
            });
            step += 1;
            prop_assert!(step < 1_000_000, "scan did not finish");
            if cursor == 0 { break; }
        }
        for i in 0..16 { prop_assert!(seen.contains(&key(i))); }
        for i in 0..16 { prop_assert_eq!(db.get(&key(i)), Some(b"stable".to_vec())); }
    }

    #[test]
    fn snapshot_exactly_once(actions in prop::collection::vec(any::<u8>(), 24..48)) {
        // Aborts hand queued views to the bio thread; join it at test end so Miri
        // sees no live thread.
        let _bio = keyspace::lazyfree::BioGuard::new();
        let mut db = Db::new();
        for i in 0..113 { db.set(&key(i), format!("v{i}").as_bytes(), if i % 2 == 0 { Some(1000 + i as i64) } else { None }); }
        let mut expected: BTreeMap<_,_> = (0..113).map(|i| (key(i), (format!("v{i}").into_bytes(), if i % 2 == 0 { Some(1000 + i as i64) } else { None }))).collect();
        if actions[0] & 1 != 0 {
            while db.rehashing() { db.rehash_microseconds(1_000); }
            for i in 29..113 { db.delete(&key(i)); expected.remove(&key(i)); }
        }
        prop_assert!(db.rehashing(), "snapshot must start during expand or shrink");
        let records = Arc::new(Mutex::new(Vec::new()));
        db.start_snapshot(Box::new(SharedSink(records.clone())));
        prop_assert_eq!(db.policy(), ResizePolicy::Avoid);
        for action in actions {
            let k = key(action % 40);
            match action % 4 {
                0 => db.set(&k, format!("overwrite-{action}").as_bytes(), None),
                1 => { db.delete(&k); },
                2 => { db.set_expire(&k, Some(5000 + action as i64)); },
                _ => { db.set_expire(&k, None); },
            }
            if action & 8 != 0 { db.snapshot_step(); }
            if action & 16 != 0 { db.rehash_microseconds(1); }
        }
        db.finish_snapshot().expect("snapshot finished");
        let got = records.lock().expect("sink mutex");
        let mut actual = BTreeMap::new();
        for r in got.iter() {
            prop_assert_eq!(r.db, 0);
            prop_assert!(actual.insert(r.key.clone(), (r.value.clone(), r.expire)).is_none(), "duplicate snapshot key");
        }
        prop_assert_eq!(actual, expected);
    }
}
