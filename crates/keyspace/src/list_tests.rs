//! The list type in the keyspace: encodings and conversions, every mutator against a model,
//! the byte counter, RDB bodies, moving and copying objects.
use super::*;
use crate::list::*;
use proptest::prelude::*;
use std::collections::VecDeque;
use std::sync::{Mutex, MutexGuard};

/// `list-max-listpack-size` and `list-compress-depth` are process-wide, like Valkey's server
/// globals, so tests that change them run one at a time and restore them.
static CONFIG: Mutex<()> = Mutex::new(());
pub(crate) struct Config<'a> {
    _guard: MutexGuard<'a, ()>,
    saved: (i32, i32, bool),
}
impl Config<'_> {
    pub(crate) fn set(fill: i32, compress: i32) -> Self {
        let guard = CONFIG.lock().unwrap_or_else(|e| e.into_inner());
        let saved = (max_listpack_size(), list::compress_depth(), true);
        set_max_listpack_size(fill);
        list::set_compress_depth(compress);
        Self {
            _guard: guard,
            saved,
        }
    }
}
impl Drop for Config<'_> {
    fn drop(&mut self) {
        set_max_listpack_size(self.saved.0);
        list::set_compress_depth(self.saved.1);
        let _ = set_packed_threshold(0);
    }
}

fn contents(db: &mut Db, key: &[u8]) -> Vec<Vec<u8>> {
    let mut out = Vec::new();
    db.list_ref(key).unwrap().unwrap().iterate(0, false, |v| {
        out.push(value_to_vec(v));
        true
    });
    out
}

fn entry_bytes_sum(db: &Db) -> usize {
    let mut total = 0;
    db.keys.for_each(|e| total += e.allocation_bytes());
    total
}

fn check_counter(db: &Db) {
    assert_eq!(
        db.memory().entry,
        entry_bytes_sum(db),
        "Db byte counter disagrees with the entries"
    );
}

pub(crate) fn push_all(db: &mut Db, key: &[u8], elements: &[Vec<u8>], end: End) {
    let add: usize = elements.iter().map(Vec::len).sum();
    if !db.contains(key) {
        drop(db.list_create(key));
    }
    let mut w = db.list_write(key).unwrap().unwrap();
    w.try_convert_growing(add, elements.len());
    for e in elements {
        w.push(end, e).unwrap();
    }
}

#[test]
fn a_new_list_is_a_listpack_and_grows_into_a_quicklist_at_the_node_limit() {
    let _cfg = Config::set(-2, 0);
    let mut db = Db::new();
    push_all(&mut db, b"l", &[b"a".to_vec(), b"b".to_vec()], End::Tail);
    assert_eq!(db.key_type(b"l"), Some(ObjType::List));
    assert_eq!(db.encoding(b"l"), Some(Encoding::Listpack));
    assert_eq!(contents(&mut db, b"l"), vec![b"a".to_vec(), b"b".to_vec()]);
    // Fill -2 allows 8 KiB per node: one 9000 byte element converts the list.
    push_all(&mut db, b"l", &[vec![b'x'; 9000]], End::Tail);
    assert_eq!(db.encoding(b"l"), Some(Encoding::Quicklist));
    assert_eq!(db.list_ref(b"l").unwrap().unwrap().len(), 3);
    check_counter(&db);
    // Pop the big element and the list shrinks back to a listpack.
    {
        let mut w = db.list_write(b"l").unwrap().unwrap();
        assert_eq!(w.pop(End::Tail).unwrap().len(), 9000);
        w.try_convert_shrinking();
        assert_eq!(w.encoding(), Encoding::Listpack);
    }
    assert_eq!(db.encoding(b"l"), Some(Encoding::Listpack));
    assert_eq!(contents(&mut db, b"l"), vec![b"a".to_vec(), b"b".to_vec()]);
    check_counter(&db);
}

#[test]
fn shrinking_uses_half_the_limit_so_the_encoding_does_not_flap() {
    let _cfg = Config::set(4, 0);
    let mut db = Db::new();
    let items: Vec<Vec<u8>> = (0..5).map(|i| vec![b'a' + i; 3]).collect();
    push_all(&mut db, b"l", &items, End::Tail);
    assert_eq!(db.encoding(b"l"), Some(Encoding::Quicklist));
    for expected in [Encoding::Quicklist, Encoding::Quicklist, Encoding::Listpack] {
        // 5 -> 4 -> 3 -> 2 entries: converts only once at most 2 (= 4 / 2) remain.
        let mut w = db.list_write(b"l").unwrap().unwrap();
        w.pop(End::Tail).unwrap();
        w.try_convert_shrinking();
        assert_eq!(w.encoding(), expected);
    }
    check_counter(&db);
}

#[test]
fn a_config_change_applies_to_new_lists_only() {
    let _cfg = Config::set(4, 0);
    let mut db = Db::new();
    let items: Vec<Vec<u8>> = (0..9).map(|i| vec![b'a' + i; 3]).collect();
    push_all(&mut db, b"old", &items, End::Tail);
    let before = db
        .list_ref(b"old")
        .unwrap()
        .unwrap()
        .quicklist_info()
        .unwrap();
    assert_eq!((before.fill, before.nodes), (4, 3));
    set_max_listpack_size(2);
    list::set_compress_depth(1);
    push_all(&mut db, b"old", &[b"zzz".to_vec()], End::Tail);
    push_all(&mut db, b"new", &items, End::Tail);
    let old = db
        .list_ref(b"old")
        .unwrap()
        .unwrap()
        .quicklist_info()
        .unwrap();
    let new = db
        .list_ref(b"new")
        .unwrap()
        .unwrap()
        .quicklist_info()
        .unwrap();
    assert_eq!(
        (old.fill, old.compressed),
        (4, false),
        "a live list keeps its fill"
    );
    assert_eq!(
        (new.fill, new.compressed),
        (2, true),
        "a new list takes the config"
    );
    check_counter(&db);
}

#[test]
fn rdb_body_of_a_listpack_is_a_one_node_quicklist() {
    let _cfg = Config::set(-2, 0);
    let mut db = Db::new();
    push_all(&mut db, b"l", &[b"one".to_vec(), b"2".to_vec()], End::Tail);
    let obj = db.object(b"l").unwrap();
    let mut body = Vec::new();
    assert_eq!(obj.rdb_save(&mut body), RDB_TYPE_LIST_QUICKLIST_2);
    // 1 node, container PACKED, then the listpack as a raw string.
    assert_eq!(&body[..3], &[1, 2, body[2]]);
    let lp_len = usize::from(body[2]);
    assert_eq!(body.len(), 3 + lp_len);
    // SAFETY: the bytes are a listpack made by lp_*; validate and read them back.
    unsafe {
        let copy = encodings::listpack::lp_from_bytes(&body[3..]);
        assert!(encodings::listpack::lp_validate_integrity(
            copy, lp_len, None
        ));
        assert_eq!(encodings::listpack::lp_length(copy), 2);
        encodings::listpack::lp_free(copy);
    }
}

#[test]
fn rdb_body_of_a_quicklist_writes_compressed_nodes_from_their_lzf_form() {
    let _cfg = Config::set(-2, 1);
    let mut db = Db::new();
    let items: Vec<Vec<u8>> = (0..9).map(|_| vec![b'q'; 4000]).collect();
    push_all(&mut db, b"l", &items, End::Tail);
    let info = db
        .list_ref(b"l")
        .unwrap()
        .unwrap()
        .quicklist_info()
        .unwrap();
    assert!(info.nodes >= 4 && info.compressed);
    let obj = db.object(b"l").unwrap();
    // The file path honours the live `rdbcompression` like C's
    // `rdbSaveObject`: with it off the raw end nodes stay raw, with it on
    // they compress exactly like DUMP with compression on.
    crate::snapshot_stream::set_rdb_compression(false);
    let mut plain = Vec::new();
    assert_eq!(obj.rdb_save(&mut plain), RDB_TYPE_LIST_QUICKLIST_2);
    crate::snapshot_stream::set_rdb_compression(true);
    let mut body = Vec::new();
    assert_eq!(obj.rdb_save(&mut body), RDB_TYPE_LIST_QUICKLIST_2);
    // The interior nodes were saved as LZF blobs (0xC3), much smaller than the raw nodes.
    assert!(body.len() < 9 * 4000 / 2, "body {} bytes", body.len());
    assert!(body.contains(&0xc3));
    assert!(
        plain.len() > body.len(),
        "plain {} body {}",
        plain.len(),
        body.len()
    );
    // The dump form with compression on matches the file form with it on.
    let mut dump = Vec::new();
    obj.rdb_dump(&mut dump, true);
    assert_eq!(dump, body);
}

#[test]
fn take_and_dup_move_a_list_between_keys_and_keep_the_byte_counter() {
    let _cfg = Config::set(4, 0);
    let mut db = Db::new();
    let items: Vec<Vec<u8>> = (0..9).map(|i| vec![b'a' + i; 5]).collect();
    push_all(&mut db, b"a", &items, End::Tail);
    db.set_expire(b"a", Some(123_456));
    let copy = db.dup_object(b"a").unwrap();
    db.set_owned_object(b"copy", copy, Some(1));
    assert_eq!(contents(&mut db, b"copy"), items);
    check_counter(&db);
    let moved = db.take_object(b"a").unwrap();
    assert!(!db.contains(b"a"));
    check_counter(&db);
    db.set_owned_object(b"b", moved, None);
    assert_eq!(contents(&mut db, b"b"), items);
    assert_eq!(db.expire(b"copy"), Some(1));
    assert_eq!(db.take_object(b"missing").map(|_| ()), None);
    db.set(b"s", b"string", None);
    assert!(db.take_object(b"s").is_none() && db.dup_object(b"s").is_none());
    check_counter(&db);
}

#[test]
fn string_reads_of_a_list_key_do_not_panic() {
    let mut db = Db::new();
    push_all(&mut db, b"l", &[b"x".to_vec()], End::Tail);
    assert_eq!(db.get(b"l"), None);
    assert_eq!(db.get_touch(b"l"), None);
    assert_eq!(db.get_string(b"l"), Err(WrongType));
    assert_eq!(
        db.lookup_unless_due(b"l", true, |_| false),
        Lookup::Object(ObjType::List)
    );
    assert!(db.contains(b"l"));
}

#[test]
fn lookups_report_missing_due_wrong_type_and_list() {
    let mut db = Db::new();
    db.set(b"s", b"v", None);
    push_all(&mut db, b"l", &[b"x".to_vec()], End::Tail);
    db.set_expire(b"l", Some(500));
    assert!(matches!(
        db.lookup_list_unless_due(b"none", true, |_| false),
        ListLookup::Missing
    ));
    assert!(matches!(
        db.lookup_list_unless_due(b"s", true, |_| false),
        ListLookup::WrongType
    ));
    assert!(matches!(
        db.lookup_list_unless_due(b"l", true, |t| t <= 600),
        ListLookup::Due
    ));
    assert!(matches!(
        db.lookup_list_unless_due(b"l", true, |t| t <= 100),
        ListLookup::List(_)
    ));
    assert!(matches!(
        db.lookup_list_write_unless_due(b"s", |_| false),
        ListWriteLookup::WrongType
    ));
    assert!(matches!(
        db.lookup_list_write_unless_due(b"l", |t| t <= 600),
        ListWriteLookup::Due
    ));
    assert!(matches!(
        db.lookup_list_write_unless_due(b"l", |_| false),
        ListWriteLookup::List(_)
    ));
}

#[test]
fn remove_equal_follows_the_listpack_and_quicklist_iterators() {
    for fill in [-2, 3] {
        let _cfg = Config::set(fill, 0);
        let mut db = Db::new();
        let items: Vec<Vec<u8>> = "a b a c a d a e a"
            .split(' ')
            .map(|s| s.as_bytes().to_vec())
            .collect();
        push_all(&mut db, b"l", &items, End::Tail);
        let enc = db.encoding(b"l").unwrap();
        assert_eq!(enc == Encoding::Listpack, fill == -2);
        // From the head, two of them.
        assert_eq!(
            db.list_write(b"l")
                .unwrap()
                .unwrap()
                .remove_equal(b"a", 2, false),
            2
        );
        assert_eq!(contents(&mut db, b"l").concat(), b"bcadaea");
        // From the tail, one.
        assert_eq!(
            db.list_write(b"l")
                .unwrap()
                .unwrap()
                .remove_equal(b"a", 1, true),
            1
        );
        assert_eq!(contents(&mut db, b"l").concat(), b"bcadae");
        // All of them.
        assert_eq!(
            db.list_write(b"l")
                .unwrap()
                .unwrap()
                .remove_equal(b"a", 0, false),
            2
        );
        assert_eq!(contents(&mut db, b"l").concat(), b"bcde");
        assert_eq!(
            db.list_write(b"l")
                .unwrap()
                .unwrap()
                .remove_equal(b"zz", 0, true),
            0
        );
        check_counter(&db);
    }
}

#[test]
fn integer_entries_compare_by_canonical_text() {
    assert!(value_eq(ListValue::Int(12), b"12"));
    assert!(!value_eq(ListValue::Int(12), b"012"));
    assert!(!value_eq(ListValue::Int(12), b"12 "));
    assert!(value_eq(ListValue::Str(b"012"), b"012"));
    let _cfg = Config::set(-2, 0);
    let mut db = Db::new();
    push_all(&mut db, b"l", &[b"12".to_vec(), b"abc".to_vec()], End::Tail);
    let r = db.list_ref(b"l").unwrap().unwrap();
    assert_eq!(r.find(b"12", false), Some(0));
    assert_eq!(r.find(b"012", false), None);
    assert_eq!(r.find(b"abc", true), Some(1));
}

#[test]
fn memory_usage_follows_object_compute_size_with_valkeys_struct_sizes() {
    let _cfg = Config::set(4, 0);
    let mut db = Db::new();
    // A listpack list: the block at its size class (7 + 3 * 3 bytes, class 16).
    push_all(
        &mut db,
        b"lp",
        &[b"a".to_vec(), b"b".to_vec(), b"c".to_vec()],
        End::Tail,
    );
    assert_eq!(db.list_ref(b"lp").unwrap().unwrap().memory_usage(0, 5), 16);
    // A quicklist of 3 alike nodes: sizeof(quicklist) 40 + 3 * (40 + class(entry)).
    let items: Vec<Vec<u8>> = (0..12).map(|_| vec![b'm'; 10]).collect();
    push_all(&mut db, b"l", &items, End::Tail);
    let r = db.list_ref(b"l").unwrap().unwrap();
    let info = r.quicklist_info().unwrap();
    assert_eq!(info.nodes, 3);
    // Each node: 7 + 4 * 11 = 51 bytes, class 56.
    assert_eq!(r.memory_usage(0, 5), 40 + 3 * (40 + 56));
    // A sample of one node gives the same, because the nodes are alike.
    assert_eq!(r.memory_usage(0, 1), 40 + 3 * (40 + 56));
    assert!(r.alloc_bytes() > 0, "the real byte counter is separate");
}

#[derive(Clone, Debug)]
#[cfg_attr(miri, allow(dead_code))]
enum Op {
    Push(bool, Vec<u8>),
    Pop(bool),
    Insert(usize, bool, Vec<u8>),
    Replace(i64, Vec<u8>),
    Remove(Vec<u8>, usize, bool),
    DelRange(i64, i64),
    Shrink,
}

#[cfg(not(miri))]
fn element() -> impl Strategy<Value = Vec<u8>> {
    prop_oneof![
        3 => proptest::collection::vec(0u8..4, 0..4),
        2 => (0i64..2000).prop_map(|n| n.to_string().into_bytes()),
        1 => proptest::collection::vec(any::<u8>(), 100..600),
    ]
}

#[cfg(not(miri))]
fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        4 => (any::<bool>(), element()).prop_map(|(h, e)| Op::Push(h, e)),
        2 => any::<bool>().prop_map(Op::Pop),
        2 => (0usize..64, any::<bool>(), element()).prop_map(|(i, a, e)| Op::Insert(i, a, e)),
        2 => (-70i64..70, element()).prop_map(|(i, e)| Op::Replace(i, e)),
        1 => (element(), 0usize..4, any::<bool>()).prop_map(|(e, n, t)| Op::Remove(e, n, t)),
        2 => (-70i64..70, -3i64..30).prop_map(|(s, c)| Op::DelRange(s, c)),
        1 => Just(Op::Shrink),
    ]
}

fn apply_model(model: &mut VecDeque<Vec<u8>>, op: &Op) {
    match op {
        Op::Push(head, e) => {
            if *head {
                model.push_front(e.clone())
            } else {
                model.push_back(e.clone())
            }
        }
        Op::Pop(head) => {
            if *head {
                model.pop_front();
            } else {
                model.pop_back();
            }
        }
        Op::Insert(i, after, e) => {
            if model.is_empty() {
                return;
            }
            let i = i % model.len();
            model.insert(if *after { i + 1 } else { i }, e.clone());
        }
        Op::Replace(i, e) => {
            let len = model.len() as i64;
            let at = if *i < 0 { len + i } else { *i };
            if at >= 0 && at < len {
                model[at as usize] = e.clone();
            }
        }
        Op::Remove(e, n, tail) => {
            let mut left = if *n == 0 { usize::MAX } else { *n };
            let mut idx: Vec<usize> = (0..model.len()).collect();
            if *tail {
                idx.reverse();
            }
            let mut kill = Vec::new();
            for i in idx {
                if left > 0 && model[i] == *e {
                    kill.push(i);
                    left -= 1;
                }
            }
            kill.sort_unstable_by(|a, b| b.cmp(a));
            for i in kill {
                model.remove(i);
            }
        }
        Op::DelRange(s, c) => {
            let len = model.len() as i64;
            let start = if *s < 0 { len + s } else { *s };
            if *c <= 0 || start < 0 || start >= len {
                return;
            }
            let end = (start + c).min(len);
            model.drain(start as usize..end as usize);
        }
        Op::Shrink => {}
    }
}

fn apply_real(db: &mut Db, op: &Op) {
    match op {
        Op::Push(head, e) => push_all(
            db,
            b"l",
            std::slice::from_ref(e),
            if *head { End::Head } else { End::Tail },
        ),
        Op::Pop(head) => {
            let mut w = db.list_write(b"l").unwrap().unwrap();
            w.pop(if *head { End::Head } else { End::Tail });
            w.try_convert_shrinking();
        }
        Op::Insert(i, after, e) => {
            let mut w = db.list_write(b"l").unwrap().unwrap();
            if w.is_empty() {
                return;
            }
            let i = (i % w.len()) as i64;
            w.try_convert_growing(e.len(), 1);
            w.insert_at(i, e, *after).unwrap();
        }
        Op::Replace(i, e) => {
            let mut w = db.list_write(b"l").unwrap().unwrap();
            w.try_convert_growing(e.len(), 1);
            if w.replace_at_index(*i, e).unwrap() {
                w.try_convert_shrinking();
            }
        }
        Op::Remove(e, n, tail) => {
            let mut w = db.list_write(b"l").unwrap().unwrap();
            if w.remove_equal(e, *n, *tail) > 0 {
                w.try_convert_shrinking();
            }
        }
        Op::DelRange(s, c) => {
            let mut w = db.list_write(b"l").unwrap().unwrap();
            w.del_range(*s, *c);
            w.try_convert_shrinking();
        }
        Op::Shrink => {
            db.list_write(b"l")
                .unwrap()
                .unwrap()
                .try_convert_shrinking();
        }
    }
}

fn run_model(fill: i32, compress: i32, ops: &[Op]) -> Result<(), TestCaseError> {
    let _cfg = Config::set(fill, compress);
    let mut db = Db::new();
    push_all(&mut db, b"l", &[b"seed".to_vec()], End::Tail);
    let mut model: VecDeque<Vec<u8>> = VecDeque::from([b"seed".to_vec()]);
    for op in ops {
        apply_real(&mut db, op);
        apply_model(&mut model, op);
        let want: Vec<Vec<u8>> = model.iter().cloned().collect();
        if model.is_empty() {
            // The server deletes an emptied key; keep the key alive for the next op.
            prop_assert_eq!(db.list_ref(b"l").unwrap().unwrap().len(), 0);
            push_all(&mut db, b"l", &[b"seed".to_vec()], End::Tail);
            model.push_back(b"seed".to_vec());
            continue;
        }
        prop_assert_eq!(contents(&mut db, b"l"), want);
        // Index reads, both directions, agree with the model.
        let mut scratch = Scratch::new();
        let r = db.list_ref(b"l").unwrap().unwrap();
        prop_assert_eq!(r.len(), model.len());
        let last = value_to_vec(r.get(-1, &mut scratch).unwrap());
        prop_assert_eq!(&last, model.back().unwrap());
        let mut rev = Vec::new();
        r.range(-1, model.len(), true, |v| rev.push(value_to_vec(v)));
        let mut fwd: Vec<Vec<u8>> = model.iter().cloned().collect();
        fwd.reverse();
        prop_assert_eq!(rev, fwd);
        check_counter(&db);
    }
    Ok(())
}

#[cfg(not(miri))]
proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]
    #[test]
    fn every_mutator_agrees_with_a_vecdeque_in_both_encodings(
        fill in prop_oneof![Just(-2), Just(-1), Just(1), Just(3), Just(8)],
        compress in 0i32..3,
        ops in proptest::collection::vec(op(), 1..60),
    ) {
        run_model(fill, compress, &ops)?;
    }
}

/// A fixed pseudo-random walk over the same operations, small enough for Miri.
#[test]
fn miri_walk_every_mutator_agrees_with_a_vecdeque() {
    let mut x = 0x9e37_79b9_7f4a_7c15u64;
    let mut next = move |n: u64| {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x % n
    };
    for (fill, compress) in [(-2, 0), (3, 1), (1, 2)] {
        let mut ops = Vec::new();
        for _ in 0..40 {
            let e = match next(3) {
                0 => vec![next(4) as u8; next(4) as usize],
                1 => next(2000).to_string().into_bytes(),
                _ => vec![next(250) as u8; 100 + next(100) as usize],
            };
            ops.push(match next(7) {
                0 | 1 => Op::Push(next(2) == 0, e),
                2 => Op::Pop(next(2) == 0),
                3 => Op::Insert(next(64) as usize, next(2) == 0, e),
                4 => Op::Replace(next(40) as i64 - 20, e),
                5 => Op::Remove(e, next(3) as usize, next(2) == 0),
                _ => Op::DelRange(next(40) as i64 - 20, next(10) as i64 - 2),
            });
        }
        run_model(fill, compress, &ops).unwrap();
    }
}

fn zl_strings(entries: &[encodings::ziplist::Entry<'_>]) -> Vec<Vec<u8>> {
    entries
        .iter()
        .map(|e| match e {
            encodings::ziplist::Entry::Str(s) => s.to_vec(),
            encodings::ziplist::Entry::Int(v) => v.to_string().into_bytes(),
        })
        .collect()
}

fn db_with(ql: encodings::quicklist::Quicklist, convert: bool) -> Db {
    let obj = if convert {
        list_object_from_quicklist(ql)
    } else {
        list_object_from_quicklist_unconverted(ql)
    };
    let mut db = Db::new();
    db.set_owned_object(b"k", obj, None);
    db
}

#[test]
fn ziplists_convert_to_listpack_nodes_and_to_a_quicklist_of_strings() {
    use encodings::ziplist::{Entry, build};
    let _cfg = Config::set(-2, 0);
    let big = vec![b'b'; 300];
    let entries = [
        Entry::Str(b"a"),
        Entry::Int(5),
        Entry::Int(-70_000),
        Entry::Str(&big),
        Entry::Int(i64::MIN),
        Entry::Str(b""),
    ];
    let want = zl_strings(&entries);
    let zl = build(&entries);
    // Type 14: one listpack node per ziplist, empty ziplists skipped, then auto-conversion.
    let mut ql = new_quicklist();
    assert_eq!(append_ziplist_nodes(&mut ql, &zl), Ok(true));
    assert_eq!(append_ziplist_nodes(&mut ql, &build(&[])), Ok(false));
    assert_eq!((ql.count(), ql.node_count()), (6, 1));
    let mut db = db_with(ql, true);
    assert_eq!(db.encoding(b"k"), Some(Encoding::Listpack));
    assert_eq!(contents(&mut db, b"k"), want);
    check_counter(&db);
    // Type 10: elements pushed one by one; the object stays a quicklist.
    let mut ql = new_quicklist();
    push_ziplist(&mut ql, &zl).unwrap();
    let mut db = db_with(ql, false);
    assert_eq!(db.encoding(b"k"), Some(Encoding::Quicklist));
    assert_eq!(contents(&mut db, b"k"), want);
    check_counter(&db);
}

#[test]
fn a_ziplist_of_70000_entries_becomes_two_nodes() {
    use encodings::ziplist::{Entry, build};
    let _cfg = Config::set(-2, 0);
    let n = if cfg!(miri) {
        ZIPLIST_NODE_ENTRIES + 3
    } else {
        70_000
    };
    let entries: Vec<Entry> = (0..n as i64).map(|i| Entry::Int(i % 13)).collect();
    let zl = build(&entries);
    let mut ql = new_quicklist();
    assert_eq!(append_ziplist_nodes(&mut ql, &zl), Ok(true));
    assert_eq!((ql.count(), ql.node_count()), (n, 2));
    let mut db = db_with(ql, true);
    assert_eq!(contents(&mut db, b"k"), zl_strings(&entries));
    check_counter(&db);
}

/// A split ziplist must not reserve (node count x blob) bytes: with a size-class allocator
/// every finished node is shrunk and later nodes are sized from the bytes that remain.
#[cfg(all(feature = "jemalloc", not(miri)))]
#[test]
fn a_split_ziplist_allocates_about_its_blob_size() {
    use encodings::ziplist::{Entry, build};
    let _cfg = Config::set(-2, 0);
    let entries: Vec<Entry> = (0..400_000i64).map(|i| Entry::Int(i % 13)).collect();
    let zl = build(&entries);
    let mut ql = new_quicklist();
    assert_eq!(append_ziplist_nodes(&mut ql, &zl), Ok(true));
    assert_eq!(ql.node_count(), 7);
    let db = db_with(ql, true);
    let mut total = 0;
    db.keys.for_each(|e| total += e.allocation_bytes());
    assert!(
        total <= 2 * zl.len(),
        "allocated {total} bytes for a {} byte blob",
        zl.len()
    );
}

#[test]
fn corrupt_ziplists_are_refused_without_leaks_or_ub() {
    use encodings::ziplist::{Entry, build};
    let _cfg = Config::set(-2, 0);
    let big = vec![b'z'; 70];
    let zl = build(&[
        Entry::Str(b"abc"),
        Entry::Int(300),
        Entry::Str(&big),
        Entry::Int(i64::MAX),
    ]);
    let step = if cfg!(miri) { 29 } else { 1 };
    for i in 0..zl.len() {
        for v in (0..=255u8).step_by(step) {
            let mut z = zl.clone();
            z[i] = v;
            let mut ql = new_quicklist();
            let r1 = append_ziplist_nodes(&mut ql, &z);
            let mut ql2 = new_quicklist();
            let r2 = push_ziplist(&mut ql2, &z);
            // Both loaders judge the blob the same way, and a refusal appends nothing.
            assert_eq!(r1.is_ok(), r2.is_ok(), "pos {i} value {v}");
            if r1.is_err() {
                assert_eq!(ql.count(), 0, "pos {i} value {v}");
            }
        }
    }
    for cut in 0..zl.len() {
        let mut ql = new_quicklist();
        assert!(append_ziplist_nodes(&mut ql, &zl[..cut]).is_err());
        assert_eq!(ql.count(), 0);
        assert!(push_ziplist(&mut new_quicklist(), &zl[..cut]).is_err());
    }
}
