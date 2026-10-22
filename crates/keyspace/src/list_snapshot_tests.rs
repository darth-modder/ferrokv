//! Lists under a thread snapshot (ADR-0007 section 3): a small unvisited list is cloned before
//! its first write, a large one is recorded under its SNAP_CLAIM, a read during the snapshot
//! uses only the frozen API, and every key shows up exactly once with its value at T.
use super::*;
use crate::list::*;
use crate::list_tests::{Config, push_all};
use std::sync::{Arc, Mutex};

struct Records(Arc<Mutex<Vec<Record>>>);
impl SnapshotSink for Records {
    fn record(&mut self, record: Record) {
        self.0.lock().unwrap().push(record);
    }
}

fn body_of(db: &mut Db, key: &[u8]) -> Vec<u8> {
    let mut body = Vec::new();
    db.object(key).unwrap().rdb_save(&mut body);
    body
}

fn elements(seed: u8, count: usize, len: usize) -> Vec<Vec<u8>> {
    (0..count)
        .map(|i| vec![seed.wrapping_add(i as u8); len + i % 3])
        .collect()
}

/// One write or read on the list at `key` (a no-op when the key is gone).
fn touch(db: &mut Db, key: &[u8], kind: u8, byte: u8) {
    if db.key_type(key).is_some_and(|t| t != ObjType::List) {
        return; // overwritten by a string
    }
    match kind % 7 {
        0 => {
            if db.contains(key) {
                push_all(db, key, &[vec![byte; 5]], End::Tail);
            }
        }
        1 => {
            if db.contains(key) {
                push_all(db, key, &[vec![byte; 300]], End::Head);
            }
        }
        2 => {
            if let Some(mut w) = db.list_write(key).unwrap() {
                w.pop(End::Tail);
                w.try_convert_shrinking();
            }
        }
        3 => {
            if let Some(mut w) = db.list_write(key).unwrap() {
                w.del_range(1, 2);
            }
        }
        4 => {
            if let Some(mut w) = db.list_write(key).unwrap() {
                let _ = w.as_ref().find(&[byte; 7], false);
                w.remove_equal(&[byte.wrapping_add(1); 7], 1, true);
            }
        }
        5 => {
            // A read: the frozen API only, never a write handle.
            if let Ok(Some(l)) = db.list_ref(key) {
                let mut n = 0;
                l.iterate(0, false, |_| {
                    n += 1;
                    true
                });
                assert_eq!(n, l.len());
                let mut scratch = Scratch::new();
                let _ = l.get(-1, &mut scratch);
            }
        }
        _ => {
            if let Some(mut w) = db.list_write(key).unwrap() {
                let _ = w.replace_at_index(0, &[byte; 11]);
            }
        }
    }
}

/// RENAME (to a new key, over another list), COPY, EXPIRE/PERSIST and a two-key LMOVE
/// (ADR-0008 step 3): all take the attach path on a large unvisited list.
fn move_ops(db: &mut Db, key: &[u8], kind: u8, slot: u8, byte: u8) {
    let with = |suffix: &[u8]| [key, suffix].concat();
    match kind {
        11 | 12 => {
            let dest = if kind == 11 {
                with(b"r")
            } else {
                vec![b'k', b'0' + (slot + 1) % 6]
            };
            if dest == key {
                return;
            }
            let expire = db.expire(key);
            if let Some(object) = db.take_object(key) {
                db.set_owned_object(&dest, object, expire);
            }
        }
        13 => {
            if let Some(object) = db.dup_object(key) {
                let expire = db.expire(key);
                db.set_owned_object(&with(b"c"), object, expire);
            }
        }
        14 => {
            if db.key_type(key) == Some(ObjType::List) {
                let expire = (byte % 2 == 0).then_some(5000 + i64::from(byte));
                db.set_expire(key, expire);
            }
        }
        _ => {
            let moved = db
                .list_write(key)
                .ok()
                .flatten()
                .and_then(|mut w| w.pop(End::Tail));
            if let Some(element) = moved {
                let dest = with(b"m");
                if db.key_type(&dest).is_none_or(|t| t == ObjType::List) {
                    push_all(db, &dest, &[element], End::Head);
                }
            }
        }
    }
}

fn run_exactly_once(clone_max: usize, ops: &[(u8, u8, u8)]) {
    let _cfg = Config::set(4, 1);
    let records = Arc::new(Mutex::new(Vec::new()));
    let control = snapshot_thread::ThreadControl::with_clone_max(
        Box::new(Records(records.clone())),
        clone_max,
    );
    let mut db = Db::new();
    // Small and large lists, listpack and quicklist, with and without a deadline.
    let shapes: [(usize, usize); 6] = [(2, 3), (3, 400), (12, 6), (30, 200), (9, 4000), (1, 1)];
    let mut originals = Vec::new();
    for (i, (count, len)) in shapes.iter().enumerate() {
        let key = vec![b'k', b'0' + i as u8];
        push_all(
            &mut db,
            &key,
            &elements(i as u8 * 10, *count, *len),
            End::Tail,
        );
        if i % 2 == 0 {
            db.set_expire(&key, Some(1000 + i as i64));
        }
        originals.push(Record {
            db: 0,
            key: key.clone(),
            value: body_of(&mut db, &key),
            expire: (i % 2 == 0).then_some(1000 + i as i64),
        });
    }
    let view = db.start_thread_snapshot(control.clone());
    let reader = snapshot_thread::spawn(vec![view], control.clone(), None).unwrap();
    for &(kind, slot, byte) in ops {
        let key = vec![b'k', b'0' + slot % 6];
        match kind % 16 {
            9 => {
                db.delete(&key);
            }
            10 => {
                db.set(&key, b"overwritten", None);
            }
            11..=15 => move_ops(&mut db, &key, kind, slot, byte),
            other => touch(&mut db, &key, other, byte),
        }
    }
    while !reader.is_scan_done() {
        std::thread::yield_now();
    }
    assert!(!control.is_aborted(), "unexpected abort");
    db.end_thread_snapshot();
    reader.stop();
    reader.join().unwrap();
    let mut got = records.lock().unwrap().clone();
    got.sort_by(|a, b| a.key.cmp(&b.key));
    assert_eq!(got.len(), originals.len());
    assert!(got == originals, "snapshot differs from the lists at T");
    assert_eq!(db.memory().version_metadata, 0);
    assert_eq!(control.open_views(), 0, "a view slot outlived its snapshot");
}

#[test]
fn miri_two_thread_lists_are_recorded_or_cloned_exactly_once() {
    // Clone threshold 64: the big lists take the SNAP_CLAIM path, the small ones are cloned.
    run_exactly_once(
        64,
        &[
            (0, 0, 1),
            (1, 1, 2),
            (2, 2, 3),
            (3, 3, 4),
            (5, 4, 5),
            (6, 5, 6),
            (0, 4, 7),
            (9, 3, 0),
            (10, 1, 0),
            (4, 2, 8),
            (5, 0, 9),
            (1, 4, 10),
            (11, 1, 0),
            (12, 2, 0),
            (13, 3, 0),
            (14, 4, 2),
            (15, 0, 0),
            (11, 4, 0),
        ],
    );
}

#[test]
fn an_lrange_during_a_snapshot_of_a_large_list_reads_without_writing() {
    let _cfg = Config::set(-2, 1);
    let records = Arc::new(Mutex::new(Vec::new()));
    let control =
        snapshot_thread::ThreadControl::with_clone_max(Box::new(Records(records.clone())), 0);
    let mut db = Db::new();
    let items = elements(1, 300, 100);
    push_all(&mut db, b"big", &items, End::Tail);
    assert_eq!(db.encoding(b"big"), Some(Encoding::Quicklist));
    let before = body_of(&mut db, b"big");
    let _view = db.start_thread_snapshot(control.clone());
    // The reader never ran: the list stays unvisited, and a read must not record or clone it.
    let entry_before = db.keys.get(b"big").unwrap();
    {
        let l = db.list_ref(b"big").unwrap().unwrap();
        let mut got = Vec::new();
        l.range(10, 50, false, |v| got.push(value_to_vec(v)));
        assert_eq!(got, items[10..60].to_vec());
        let mut rev = Vec::new();
        l.range(-1, 5, true, |v| rev.push(value_to_vec(v)));
        assert_eq!(rev[0], items[299]);
    }
    let entry_after = db.keys.get(b"big").unwrap();
    assert_eq!(
        entry_before, entry_after,
        "a read must not replace the entry"
    );
    assert_eq!(
        entry_after.version(),
        0,
        "a read must not mark the list visited"
    );
    assert!(!entry_after.is_claimed());
    assert_eq!(control.sync_records(), 0);
    assert!(records.lock().unwrap().is_empty(), "a read must not record");
    assert_eq!(body_of(&mut db, b"big"), before);
    control.abort_without_reader();
    db.end_thread_snapshot();
}

#[cfg(not(miri))]
mod proptest_lists {
    use super::*;
    use proptest::prelude::*;
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(48))]
        #[test]
        fn thread_snapshot_proptest_exactly_once_with_lists(
            clone_max in prop_oneof![Just(0usize), Just(64usize), Just(2000usize), Just(1usize << 16)],
            ops in proptest::collection::vec((0u8..16, 0u8..6, any::<u8>()), 1..50)
        ) {
            run_exactly_once(clone_max, &ops);
        }
    }
}
