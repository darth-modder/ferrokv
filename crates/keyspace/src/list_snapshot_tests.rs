//! Lists under a thread snapshot (ADR-0007 section 3): a small unvisited list is cloned before
//! its first write, a large one is recorded under its SNAP_CLAIM, a read during the snapshot
//! uses only the frozen API, and every key shows up exactly once with its value at T.
use super::*;
use crate::list::*;
use crate::list_tests::{Config, push_all};
use std::sync::{Arc, Mutex};

struct Records(Arc<Mutex<Vec<Record>>>);
/// A sink that holds the reader back (`backpressured`) while `GATE` is set by a test.
struct Gated(Arc<Mutex<Vec<Record>>>, Arc<std::sync::atomic::AtomicBool>);
impl SnapshotSink for Gated {
    fn record(&mut self, record: Record) {
        self.0.lock().unwrap().push(record);
    }
    fn backpressured(&self) -> bool {
        self.1.load(std::sync::atomic::Ordering::Acquire)
    }
}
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
                let expire = (byte.is_multiple_of(2)).then_some(5000 + i64::from(byte));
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

/// A write storm against a real reader on large lists (ADR-0008): LPUSH, RPOP, LSET, LINSERT,
/// LTRIM, LREM on `a`, DEL on `c`, RENAME / MOVE of `b` and EXPIRE / PERSIST, all while the
/// reader serialises. The record of every list must equal its pre-snapshot RDB body (the
/// digest invariant), exactly once, and no view slot may outlive the snapshot.
fn view_storm(
    fill: i32,
    depth: i32,
    plain_above: Option<usize>,
    nodes: usize,
    rounds: usize,
    late_reader: bool,
    lean: bool,
) {
    let _cfg = Config::set(fill, depth);
    if let Some(t) = plain_above {
        assert!(set_packed_threshold(t));
    }
    let orphans0 = snapshot_orphan_bytes().0;
    let records = Arc::new(Mutex::new(Vec::new()));
    // `late_reader`: the reader is held back until the storm is over, so the executor claims
    // every list itself (the executor-claimant path); else the reader wins some claims.
    let gate = Arc::new(std::sync::atomic::AtomicBool::new(late_reader));
    let control = snapshot_thread::ThreadControl::with_clone_max(
        Box::new(Gated(records.clone(), gate.clone())),
        4096,
    );
    let mut db = Db::new();
    let mut originals = Vec::new();
    for key in [&b"a"[..], b"b", b"c"] {
        // `lean` (Miri): `a` has about `nodes` nodes, half of them PLAIN (2600 bytes above the
        // 2500 threshold); `b` and `c` are just large enough for the view path.
        let plain_len = plain_above.map_or(100, |t| t + 100);
        let items: Vec<Vec<u8>> = match (lean, key == b"a") {
            (true, true) => (0..nodes * 2)
                .map(|i| {
                    vec![key[0].wrapping_add(i as u8); if i % 2 == 0 { plain_len } else { 100 }]
                })
                .collect(),
            (true, false) => (0..14)
                .map(|i| vec![key[0].wrapping_add(i as u8); 3000])
                .collect(),
            _ => (0..nodes * 2)
                .map(|i| vec![key[0].wrapping_add(i as u8); if i % 5 == 0 { 3000 } else { 100 }])
                .collect(),
        };
        push_all(&mut db, key, &items, End::Tail);
        assert_eq!(db.encoding(key), Some(Encoding::Quicklist));
        if lean && key == b"a" {
            let nodes_now = db
                .list_ref(key)
                .unwrap()
                .unwrap()
                .quicklist_info()
                .unwrap()
                .nodes;
            assert!(nodes_now >= 200, "only {nodes_now} nodes");
        }
        let expire = (key == b"b").then_some(777);
        if expire.is_some() {
            db.set_expire(key, expire);
        }
        originals.push(Record {
            db: 0,
            key: key.to_vec(),
            value: body_of(&mut db, key),
            expire,
        });
    }
    let view = db.start_thread_snapshot(control.clone());
    let reader = snapshot_thread::spawn(vec![view], control.clone(), None).unwrap();
    let mut x = 12345u32;
    let mut next = move || {
        x = x.wrapping_mul(1664525).wrapping_add(1013904223);
        (x >> 8) as usize
    };
    let mut bkey: &[u8] = b"b";
    for round in 0..rounds {
        let r = next();
        let mut w = db.list_write(b"a").unwrap().unwrap();
        match r % 7 {
            0 => w.push(End::Head, &vec![b'h'; 50 + r % 40]).unwrap(),
            1 => drop(w.pop(End::Tail)),
            2 => {
                let n = w.len() as i64;
                let _ = w.replace_at_index((r % 1000) as i64 % n, &vec![b'r'; 20 + r % 3500]);
            }
            3 => {
                let n = w.len() as i64;
                w.insert_at((r % 997) as i64 % n, &[b'i'; 33], r % 2 == 0)
                    .unwrap();
            }
            4 => {
                let n = w.len() as i64;
                if n > 8 {
                    w.del_range((r % 7) as i64, 3);
                }
            }
            5 => {
                w.remove_equal(&[b'a'.wrapping_add((r % 90) as u8); 100], 1, r % 2 == 0);
            }
            _ => w.push(End::Tail, &[b't'; 200]).unwrap(),
        }
        drop(w);
        match round % 6 {
            0 => {
                let expire = db.expire(bkey);
                if let Some(o) = db.take_object(bkey) {
                    let to: &[u8] = if bkey == b"b" { b"b2" } else { b"b" };
                    db.set_owned_object(to, o, expire);
                    bkey = to;
                }
            }
            1 => {
                db.set_expire(bkey, Some(9000 + round as i64));
            }
            2 => {
                db.set_expire(bkey, None);
            }
            // `c` is visited first (a push claims it, or the reader got there), deleted later.
            3 if round == 3 => push_all(&mut db, b"c", &[vec![b'v'; 77]], End::Head),
            3 if round > rounds / 2 => {
                db.delete(b"c");
            }
            4 => {
                if let Some(o) = db.dup_object(b"a") {
                    db.set_owned_object(b"copy", o, None);
                }
            }
            // `b` (renamed, expired) is also written while its view is pending.
            5 => {
                if let Some(mut w) = db.list_write(bkey).unwrap() {
                    w.push(End::Head, &vec![b'b'; 120 + round % 50]).unwrap();
                    let n = w.len() as i64;
                    let _ = w.replace_at_index((round as i64 * 7) % n, &vec![b'q'; 300]);
                    w.pop(End::Tail);
                }
            }
            _ => {}
        }
    }
    // ... and deleted while its view is still pending (late reader) or just emitted.
    assert!(db.delete(bkey));
    gate.store(false, std::sync::atomic::Ordering::Release);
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
    for (g, o) in got.iter().zip(&originals) {
        assert!(
            g == o,
            "the record of {:?} differs from its pre-image",
            o.key
        );
    }
    assert_eq!(control.open_views(), 0);
    assert!(control.views_attached() >= 1, "no view was attached");
    drop(db);
    assert_eq!(
        snapshot_orphan_bytes().0,
        orphans0,
        "snapshot_orphan_bytes did not return to 0"
    );
}

/// MOVE across databases during a snapshot of both: a large list moves 0 -> 1 and a second one
/// 1 -> 0 (twice each), with writes between the moves. Both pre-images are in the dump under
/// their original database, exactly once, and the orphan bytes return to 0.
fn move_across_dbs_storm(late_reader: bool) {
    let _cfg = Config::set(-2, 0);
    let orphans0 = snapshot_orphan_bytes().0;
    let records = Arc::new(Mutex::new(Vec::new()));
    let gate = Arc::new(std::sync::atomic::AtomicBool::new(late_reader));
    let control = snapshot_thread::ThreadControl::with_clone_max(
        Box::new(Gated(records.clone(), gate.clone())),
        4096,
    );
    let mut store = KvStore::new();
    let mut originals = Vec::new();
    for (index, key) in [(0u32, &b"m0"[..]), (1, b"m1")] {
        let db = store.db(index).unwrap();
        let items: Vec<Vec<u8>> = (0..300)
            .map(|i| vec![key[1].wrapping_add(i as u8); 150])
            .collect();
        push_all(db, key, &items, End::Tail);
        assert_eq!(db.encoding(key), Some(Encoding::Quicklist));
        originals.push(Record {
            db: index,
            key: key.to_vec(),
            value: body_of(db, key),
            expire: None,
        });
    }
    let views = vec![
        store.db(0).unwrap().start_thread_snapshot(control.clone()),
        store.db(1).unwrap().start_thread_snapshot(control.clone()),
    ];
    let reader = snapshot_thread::spawn(views, control.clone(), None).unwrap();
    for round in 0..4u8 {
        for (from, to, key) in [(0u32, 1u32, &b"m0"[..]), (1, 0, b"m1")] {
            // Wherever the key is now: move it to the other database.
            let (from, to) = if round % 2 == 0 {
                (from, to)
            } else {
                (to, from)
            };
            let expire = store.db(from).unwrap().expire(key);
            if let Some(object) = store.db(from).unwrap().take_object(key) {
                store.db(to).unwrap().set_owned_object(key, object, expire);
            }
            let db = store.db(to).unwrap();
            if let Some(mut w) = db.list_write(key).unwrap() {
                w.push(End::Head, &[b'w'; 90]).unwrap();
                w.pop(End::Tail);
            }
        }
    }
    gate.store(false, std::sync::atomic::Ordering::Release);
    while !reader.is_scan_done() {
        std::thread::yield_now();
    }
    assert!(!control.is_aborted(), "unexpected abort");
    for index in 0..2 {
        store.db(index).unwrap().end_thread_snapshot();
    }
    reader.stop();
    reader.join().unwrap();
    let mut got = records.lock().unwrap().clone();
    got.sort_by(|a, b| (a.db, &a.key).cmp(&(b.db, &b.key)));
    assert_eq!(got.len(), originals.len(), "every key exactly once");
    for (g, o) in got.iter().zip(&originals) {
        assert!(g == o, "the record of {:?} in db {} differs", o.key, o.db);
    }
    assert_eq!(control.open_views(), 0);
    drop(store);
    assert_eq!(snapshot_orphan_bytes().0, orphans0);
}

#[test]
fn miri_two_thread_move_across_dbs_during_a_snapshot_late_reader() {
    move_across_dbs_storm(true);
}

#[test]
fn miri_two_thread_move_across_dbs_during_a_snapshot_racing_reader() {
    move_across_dbs_storm(false);
}

#[cfg(not(miri))]
#[test]
fn a_write_storm_leaves_the_snapshot_digest_unchanged() {
    for fill in [-2, -5] {
        for depth in [0, 1] {
            for late in [false, true] {
                view_storm(fill, depth, None, 200, 400, late, false);
                view_storm(fill, depth, Some(2500), 200, 400, late, false);
            }
        }
    }
}

/// Fill -2 with PLAIN nodes (elements above 2500 bytes) and packed ones, about 200 nodes.
fn storm_200(depth: i32, late: bool) {
    let rounds = if cfg!(miri) { 24 } else { 120 };
    // Depth 1 compresses (LZF is slow under Miri): smaller PLAIN elements there.
    let threshold = if depth == 0 { 2500 } else { 250 };
    view_storm(-2, depth, Some(threshold), 200, rounds, late, true);
}

#[test]
fn miri_two_thread_view_storm_200_nodes_depth_0() {
    storm_200(0, false);
}

#[test]
fn miri_view_storm_200_nodes_depth_1() {
    storm_200(1, false);
}

#[test]
fn miri_view_storm_200_nodes_depth_0_executor_claims() {
    storm_200(0, true);
}

#[test]
fn miri_view_storm_200_nodes_depth_1_executor_claims() {
    storm_200(1, true);
}

/// The cheap LZF case for Miri (review 2b L3): fill 4 and depth 1 give nodes of 4 elements of 64
/// bytes, about 8 nodes per list, and the interior ones are LZF-compressed (a 256-byte listpack
/// of repeated bytes compresses). Writes decompress, recompress, split and merge nodes while the
/// views read the shared blobs. Takes milliseconds under Miri, so it joins the 64-seed step.
fn lzf_storm(late_reader: bool) {
    let _cfg = Config::set(4, 1);
    let orphans0 = snapshot_orphan_bytes().0;
    let records = Arc::new(Mutex::new(Vec::new()));
    let gate = Arc::new(std::sync::atomic::AtomicBool::new(late_reader));
    let control = snapshot_thread::ThreadControl::with_clone_max(
        Box::new(Gated(records.clone(), gate.clone())),
        256,
    );
    let mut db = Db::new();
    let mut originals = Vec::new();
    for key in [&b"a"[..], b"b", b"c"] {
        let items: Vec<Vec<u8>> = (0..32).map(|i| vec![key[0] + (i / 4) as u8; 64]).collect();
        push_all(&mut db, key, &items, End::Tail);
        let info = db.list_ref(key).unwrap().unwrap().quicklist_info().unwrap();
        assert!(
            info.nodes >= 8 && info.compressed,
            "{} nodes, compressed {}",
            info.nodes,
            info.compressed
        );
        originals.push(Record {
            db: 0,
            key: key.to_vec(),
            value: body_of(&mut db, key),
            expire: None,
        });
    }
    let view = db.start_thread_snapshot(control.clone());
    let reader = snapshot_thread::spawn(vec![view], control.clone(), None).unwrap();
    for round in 0..16usize {
        let mut w = db.list_write(b"a").unwrap().unwrap();
        let n = w.len() as i64;
        match round % 4 {
            0 => w.push(End::Head, &[b'h'; 64]).unwrap(),
            1 => drop(w.pop(End::Tail)),
            2 => {
                let _ = w.replace_at_index((round as i64 * 5) % n, &[b'r'; 70]);
            }
            _ => w
                .insert_at((round as i64 * 3) % n, &[b'i'; 64], round % 2 == 0)
                .unwrap(),
        }
        drop(w);
        match round {
            2 => {
                let expire = db.expire(b"b");
                if let Some(o) = db.take_object(b"b") {
                    db.set_owned_object(b"b2", o, expire);
                }
            }
            5 => {
                db.delete(b"c");
            }
            _ => {}
        }
    }
    gate.store(false, std::sync::atomic::Ordering::Release);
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
    for (g, o) in got.iter().zip(&originals) {
        assert!(
            g == o,
            "the record of {:?} differs from its pre-image",
            o.key
        );
    }
    assert!(control.views_attached() >= 1, "no view was attached");
    assert_eq!(control.open_views(), 0);
    drop(db);
    assert_eq!(snapshot_orphan_bytes().0, orphans0);
}

#[test]
fn miri_two_thread_view_storm_lzf_depth_1_fill_4() {
    lzf_storm(false);
}

#[test]
fn miri_two_thread_view_storm_lzf_depth_1_fill_4_executor_claims() {
    lzf_storm(true);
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

/// Under a thread snapshot a delete retires to the reader instead of the bio thread: the
/// `allow_async` hint is ignored (the reader already frees off the executor), the dump
/// still holds the pre-image, and the bio counters do not move.
#[test]
fn delete_large_list_while_thread_snapshot_open_retires_to_reader() {
    let _serial = crate::lazyfree::SERIAL
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    #[cfg(miri)]
    let _cfg = Config::set(1, 0);
    let elem = if cfg!(miri) { 16 } else { 9000 };
    let mut db = Db::new();
    let items: Vec<Vec<u8>> = (0..70).map(|i| vec![(i % 251) as u8; elem]).collect();
    push_all(&mut db, b"big", &items, End::Tail);
    drop(items);
    assert_eq!(db.encoding(b"big"), Some(Encoding::Quicklist));
    assert!(
        db.free_effort_of(b"big").expect("list") > crate::lazyfree::LAZYFREE_THRESHOLD,
        "the list must be over the lazyfree threshold"
    );
    let pre = body_of(&mut db, b"big");
    let records = Arc::new(Mutex::new(Vec::new()));
    let control = snapshot_thread::ThreadControl::new(Box::new(Records(records.clone())));
    let view = db.start_thread_snapshot(control.clone());
    let reader = snapshot_thread::spawn(vec![view], control, None).unwrap();
    let (pending0, freed0) = (crate::lazyfree::pending(), crate::lazyfree::freed());
    db.set_allow_async(true);
    assert!(db.delete(b"big"));
    db.set_allow_async(false);
    assert!(!db.contains(b"big"), "the key must be gone on return");
    assert_eq!(
        crate::lazyfree::pending() - pending0,
        0,
        "a delete under a thread snapshot retires to the reader, never the bio thread"
    );
    while !reader.is_scan_done() {
        std::thread::yield_now();
    }
    db.end_thread_snapshot();
    reader.stop();
    reader.join().unwrap();
    let got = records.lock().unwrap().clone();
    assert_eq!(got.len(), 1, "the dump holds exactly the pre-image");
    assert_eq!(got[0].key, b"big");
    assert_eq!(got[0].value, pre, "the dump holds the pre-image value");
    assert_eq!(db.memory().version_metadata, 0);
    assert_eq!(
        (
            crate::lazyfree::pending(),
            crate::lazyfree::freed() - freed0
        ),
        (pending0, 0),
        "the bio thread freed nothing for a retired delete"
    );
}
