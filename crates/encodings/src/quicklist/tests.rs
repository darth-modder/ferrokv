use super::*;
use std::collections::VecDeque;
use std::sync::{Mutex, MutexGuard};

/// The packed threshold is process-global (as in Valkey): tests that depend on it, or change
/// it, hold this lock so they do not see each other's setting under `cargo test` threads.
static GLOBAL: Mutex<()> = Mutex::new(());
fn guard() -> MutexGuard<'static, ()> {
    let g = GLOBAL.lock().unwrap_or_else(|e| e.into_inner());
    set_packed_threshold(0);
    g
}

struct Rng(u64);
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

fn val_bytes(v: Value<'_>) -> Vec<u8> {
    match v {
        Value::Int(i) => i.to_string().into_bytes(),
        Value::Str(s) => s.to_vec(),
    }
}

fn contents(ql: &Quicklist) -> Vec<Vec<u8>> {
    let mut scratch = Scratch::new();
    let mut it = ql.frozen_iter(Direction::StartHead, &mut scratch);
    let mut out = vec![];
    while let Some(v) = it.next() {
        out.push(val_bytes(v));
    }
    out
}

fn contents_rev(ql: &Quicklist) -> Vec<Vec<u8>> {
    let mut scratch = Scratch::new();
    let mut it = ql.frozen_iter(Direction::StartTail, &mut scratch);
    let mut out = vec![];
    while let Some(v) = it.next() {
        out.push(val_bytes(v));
    }
    out
}

type NodeState = (NodeEncoding, Vec<u8>, (bool, bool, bool));

fn compressible(i: usize, len: usize) -> Vec<u8> {
    let mut v = format!("value-{i:06}-").into_bytes();
    while v.len() < len {
        v.extend_from_slice(b"abcabcabcabc");
    }
    v.truncate(len);
    v
}

#[test]
fn node_is_32_bytes_and_the_header_64() {
    assert_eq!(std::mem::size_of::<Node>(), 32);
    assert_eq!(std::mem::size_of::<Header>(), 64);
    assert_eq!(std::mem::size_of::<Quicklist>(), 8);
}

#[test]
fn push_pop_both_ends_and_counts() {
    let _g = guard();
    let mut ql = Quicklist::new(4, 0);
    for i in 0..10 {
        ql.push_tail(format!("t{i}").as_bytes()).unwrap();
        ql.push_head(format!("h{i}").as_bytes()).unwrap();
    }
    assert_eq!(ql.count(), 20);
    ql.check_invariants();
    assert!(ql.node_count() >= 5);
    assert_eq!(ql.pop(End::Head), Some(OwnedValue::Str(b"h9".to_vec())));
    assert_eq!(ql.pop(End::Tail), Some(OwnedValue::Str(b"t9".to_vec())));
    ql.push_tail(b"123").unwrap();
    assert_eq!(ql.pop(End::Tail), Some(OwnedValue::Int(123)));
    while ql.pop(End::Head).is_some() {}
    assert_eq!(ql.count(), 0);
    assert_eq!(ql.node_count(), 0);
    ql.check_invariants();
    assert_eq!(ql.pop(End::Tail), None);
}

#[test]
fn fill_limits_negative_and_positive() {
    let _g = guard();
    // count limit
    let mut ql = Quicklist::new(3, 0);
    for i in 0..10 {
        ql.push_tail(format!("{i}x").as_bytes()).unwrap();
    }
    let counts: Vec<usize> = ql.nodes().map(|n| n.count()).collect();
    assert_eq!(counts, vec![3, 3, 3, 1]);
    // fill 0 means one entry per node
    let mut ql = Quicklist::new(0, 0);
    for i in 0..4 {
        ql.push_tail(format!("{i}x").as_bytes()).unwrap();
    }
    assert_eq!(ql.node_count(), 4);
    // size limit -1 = 4096 bytes
    let mut ql = Quicklist::new(-1, 0);
    for i in 0..100 {
        ql.push_tail(&compressible(i, 500)).unwrap();
    }
    for n in ql.nodes() {
        assert!(n.sz() <= 4096, "{}", n.sz());
    }
    assert!(ql.node_count() >= 12);
    assert_eq!(node_limit(-1), (4096, u32::MAX));
    assert_eq!(node_limit(-5), (65536, u32::MAX));
    assert_eq!(node_limit(-9), (65536, u32::MAX));
    assert_eq!(node_limit(0), (usize::MAX, 1));
    assert_eq!(node_limit(7), (usize::MAX, 7));
    assert!(node_exceeds_limit(7, 9000, 1));
    assert!(!node_exceeds_limit(7, 8000, 7));
    assert!(node_exceeds_limit(7, 8000, 8));
    assert!(node_exceeds_limit(-2, 8193, 1));
    // clamping
    let mut ql = Quicklist::new(100_000, 100_000);
    assert_eq!(ql.fill(), FILL_MAX);
    assert_eq!(ql.compress_depth(), COMPRESS_MAX);
    ql.set_options(-100, -3);
    assert_eq!((ql.fill(), ql.compress_depth()), (-5, 0));
}

#[test]
fn compress_depth_compresses_the_interior_and_keeps_the_ends_raw() {
    let _g = guard();
    let mut ql = Quicklist::new(8, 1);
    let mut model = VecDeque::new();
    for i in 0..100 {
        let v = compressible(i, 200);
        ql.push_tail(&v).unwrap();
        model.push_back(v);
        ql.check_invariants();
    }
    let encs: Vec<NodeEncoding> = ql.nodes().map(|n| n.encoding()).collect();
    assert_eq!(encs[0], NodeEncoding::Raw);
    assert_eq!(*encs.last().unwrap(), NodeEncoding::Raw);
    assert!(
        encs[1..encs.len() - 1]
            .iter()
            .all(|e| *e == NodeEncoding::Lzf)
    );
    assert_eq!(contents(&ql), model.iter().cloned().collect::<Vec<_>>());
    // the frozen read left every node alone
    let encs2: Vec<NodeEncoding> = ql.nodes().map(|n| n.encoding()).collect();
    assert_eq!(encs, encs2);
    // depth 2 keeps two nodes raw at each end
    let mut ql = Quicklist::new(8, 2);
    for i in 0..100 {
        ql.push_head(&compressible(i, 200)).unwrap();
    }
    let encs: Vec<NodeEncoding> = ql.nodes().map(|n| n.encoding()).collect();
    assert!(encs[..2].iter().all(|e| *e == NodeEncoding::Raw));
    assert!(
        encs[encs.len() - 2..]
            .iter()
            .all(|e| *e == NodeEncoding::Raw)
    );
    assert!(
        encs[2..encs.len() - 2]
            .iter()
            .all(|e| *e == NodeEncoding::Lzf)
    );
    // a compressed node's view reports LZF bytes that expand to its listpack
    let mut scratch = Scratch::new();
    let view = ql.nodes().nth(3).unwrap();
    assert_eq!(view.encoding(), NodeEncoding::Lzf);
    assert!(view.stored().len() < view.sz());
    let raw = view.contents(&mut scratch);
    assert_eq!(raw.len(), view.sz());
    assert_eq!(raw[raw.len() - 1], 0xFF);
}

#[test]
fn plain_nodes_for_large_elements_and_the_packed_threshold() {
    let _g = guard();
    let mut ql = Quicklist::new(-2, 0);
    ql.push_tail(b"small").unwrap();
    let big = vec![b'x'; 9000]; // above the 8 KiB limit for -2
    ql.push_tail(&big).unwrap();
    ql.push_head(&big).unwrap();
    ql.push_tail(b"small2").unwrap();
    let kinds: Vec<Container> = ql.nodes().map(|n| n.container()).collect();
    assert_eq!(
        kinds,
        vec![
            Container::Plain,
            Container::Packed,
            Container::Plain,
            Container::Packed
        ]
    );
    ql.check_invariants();
    assert_eq!(ql.count(), 4);
    assert_eq!(
        contents(&ql),
        vec![
            big.clone(),
            b"small".to_vec(),
            big.clone(),
            b"small2".to_vec()
        ]
    );
    assert_eq!(contents_rev(&ql).len(), 4);
    assert_eq!(ql.pop(End::Tail), Some(OwnedValue::Str(b"small2".to_vec())));
    assert_eq!(ql.pop(End::Tail), Some(OwnedValue::Str(big.clone())));
    // threshold: even a small element becomes plain
    assert!(set_packed_threshold(64));
    ql.push_tail(&[b'y'; 64]).unwrap();
    ql.push_tail(&[b'y'; 63]).unwrap();
    assert_eq!(ql.nodes().last().unwrap().container(), Container::Packed);
    assert_eq!(
        ql.nodes().nth(ql.node_count() - 2).unwrap().container(),
        Container::Plain
    );
    assert!(!set_packed_threshold((1 << 32) - (1 << 20) + 1));
    assert_eq!(packed_threshold(), 64);
    set_packed_threshold(0);
    ql.check_invariants();
}

#[test]
fn elements_of_4gib_are_refused() {
    assert_eq!(MAX_ELEMENT_SIZE, (1usize << 32) - (1 << 20));
    assert_eq!(Quicklist::check_size(&[]), Ok(()));
}

/// Every mutator must refuse an element of `MAX_ELEMENT_SIZE` bytes before touching the list
/// (`sz` is a `u32`, so a missed check would truncate it and corrupt the allocation layout).
/// The buffer is calloc'd and never touched, so it costs address space, not memory. Not run
/// under Miri, which would really zero 4 GiB.
#[cfg(all(target_pointer_width = "64", not(miri)))]
#[test]
fn every_mutator_refuses_an_element_of_4gib_and_leaves_the_list_unchanged() {
    let _g = guard();
    // Touches about 8 GiB (the buffer and its clone): a memory-capped host sets this to skip it.
    if std::env::var_os("FERROKV_SKIP_4GIB_TESTS").is_some() {
        return;
    }
    let huge = vec![0u8; MAX_ELEMENT_SIZE];
    for fill in [-2, 4] {
        let mut ql = Quicklist::new(fill, 1);
        for i in 0..12 {
            ql.push_tail(&compressible(i, 600)).unwrap();
        }
        let before = contents(&ql);
        let bytes = ql.alloc_bytes();
        let nodes = ql.node_count();
        let same = |ql: &Quicklist| {
            ql.check_invariants();
            assert_eq!(contents(ql), before);
            assert_eq!(ql.count(), before.len());
            assert_eq!(ql.node_count(), nodes);
            assert_eq!(ql.alloc_bytes(), bytes);
        };
        assert_eq!(ql.push_head(&huge), Err(ElementTooLarge));
        same(&ql);
        assert_eq!(ql.push_tail(&huge), Err(ElementTooLarge));
        same(&ql);
        assert_eq!(ql.push(&huge, End::Head), Err(ElementTooLarge));
        assert_eq!(ql.push(&huge, End::Tail), Err(ElementTooLarge));
        same(&ql);
        assert_eq!(
            ql.append_plain_node(huge.clone().into_boxed_slice()),
            Err(ElementTooLarge)
        );
        same(&ql);
        assert_eq!(ql.replace_at_index(5, &huge), Err(ElementTooLarge));
        assert_eq!(ql.replace_at_index(-1, &huge), Err(ElementTooLarge));
        same(&ql);
        for idx in [0, 6, -1] {
            let mut it = ql.iter_entry_at_idx(idx).unwrap();
            assert_eq!(it.insert_before_current(&huge), Err(ElementTooLarge));
            assert_eq!(it.insert_after_current(&huge), Err(ElementTooLarge));
            assert_eq!(it.replace_current(&huge), Err(ElementTooLarge));
            drop(it);
            same(&ql);
        }
        // An empty list too.
        let mut empty = Quicklist::new(fill, 0);
        assert_eq!(empty.push_head(&huge), Err(ElementTooLarge));
        assert_eq!(empty.push_tail(&huge), Err(ElementTooLarge));
        assert_eq!(
            empty.append_plain_node(huge.clone().into_boxed_slice()),
            Err(ElementTooLarge)
        );
        assert_eq!(empty.count(), 0);
        empty.check_invariants();
    }
}

#[test]
fn append_listpack_rejects_more_than_65535_entries() {
    let _g = guard();
    let build = |n: usize| unsafe {
        let mut zl = lp::lp_new(0);
        for _ in 0..n {
            zl = lp::lp_append(zl, b"x");
        }
        zl
    };
    // The boundary is accepted.
    let mut ql = Quicklist::new(-2, 0);
    // SAFETY: a fresh, valid listpack of 65535 entries, handed over once.
    unsafe { ql.append_listpack(build(65535)) };
    assert_eq!(ql.count(), 65535);
    ql.check_invariants();
    // 65537 entries: refused, and the list is unchanged. The listpack is ours to free.
    let zl = build(65537);
    let zp = zl;
    let p = std::panic::AssertUnwindSafe(&mut ql);
    let r = std::panic::catch_unwind(move || {
        let p = p;
        // SAFETY: valid listpack; the call panics before taking it over.
        unsafe { p.0.append_listpack(zl) }
    });
    assert!(r.is_err());
    assert_eq!(ql.count(), 65535);
    assert_eq!(ql.node_count(), 1);
    ql.check_invariants();
    // SAFETY: the rejected listpack was not taken over (the panic comes before that), so it is
    // still ours to free.
    unsafe { lp::lp_free(zp) };
}

#[test]
fn plain_nodes_compress_in_the_interior() {
    let _g = guard();
    let mut ql = Quicklist::new(4, 1);
    let big = compressible(1, 9000);
    for _ in 0..5 {
        ql.push_tail(&big).unwrap();
    }
    let encs: Vec<NodeEncoding> = ql.nodes().map(|n| n.encoding()).collect();
    assert_eq!(
        encs,
        vec![
            NodeEncoding::Raw,
            NodeEncoding::Lzf,
            NodeEncoding::Lzf,
            NodeEncoding::Lzf,
            NodeEncoding::Raw
        ]
    );
    assert_eq!(contents(&ql), vec![big.clone(); 5]);
    let mut scratch = Scratch::new();
    assert_eq!(
        ql.frozen_get(2, &mut scratch).map(val_bytes),
        Some(big.clone())
    );
    ql.check_invariants();
}

#[test]
fn insert_before_and_after_with_splits_and_merges() {
    let _g = guard();
    let mut ql = Quicklist::new(4, 0);
    let mut model: Vec<Vec<u8>> = vec![];
    for i in 0..12 {
        let v = format!("e{i}").into_bytes();
        ql.push_tail(&v).unwrap();
        model.push(v);
    }
    // insert after / before the element at a given index via the iterator
    for (idx, after) in [
        (3usize, true),
        (0, false),
        (4, false),
        (11, true),
        (5, true),
    ] {
        let v = format!("n{idx}{after}").into_bytes();
        let mut it = ql.iter_entry_at_idx(idx as i64).expect("in range");
        if after {
            it.insert_after_current(&v).unwrap();
            model.insert(idx + 1, v);
        } else {
            it.insert_before_current(&v).unwrap();
            model.insert(idx, v);
        }
        drop(it);
        ql.check_invariants();
        assert_eq!(contents(&ql), model);
    }
}

#[test]
fn replace_at_index_all_shapes() {
    let _g = guard();
    let mut ql = Quicklist::new(4, 1);
    let mut model: Vec<Vec<u8>> = vec![];
    for i in 0..30 {
        let v = compressible(i, 100);
        ql.push_tail(&v).unwrap();
        model.push(v);
    }
    let big = vec![b'B'; 9000];
    for (idx, v) in [
        (0i64, b"first".to_vec()),
        (-1, b"last".to_vec()),
        (7, compressible(99, 300)),
        (12, big.clone()),
        (12, b"back to small".to_vec()),
        (-5, big.clone()),
        (28, compressible(7, 4000)),
    ] {
        assert_eq!(ql.replace_at_index(idx, &v), Ok(true));
        let i = if idx < 0 {
            (model.len() as i64 + idx) as usize
        } else {
            idx as usize
        };
        model[i] = v;
        ql.check_invariants();
        assert_eq!(contents(&ql), model, "idx {idx}");
    }
    assert_eq!(ql.replace_at_index(30, b"x"), Ok(false));
    assert_eq!(ql.replace_at_index(-31, b"x"), Ok(false));
}

#[test]
fn delete_entry_and_range() {
    let _g = guard();
    let mut ql = Quicklist::new(5, 1);
    let mut model: Vec<Vec<u8>> = vec![];
    for i in 0..60 {
        let v = compressible(i, 80);
        ql.push_tail(&v).unwrap();
        model.push(v);
    }
    // delete every 7th via the iterator, walking head to tail
    let mut it = ql.iter(Direction::StartHead);
    let mut i = 0usize;
    let mut kept = vec![];
    while let Some(v) = it.next() {
        let b = val_bytes(v);
        if i.is_multiple_of(7) {
            it.del_current();
        } else {
            kept.push(b);
        }
        i += 1;
    }
    drop(it);
    ql.check_invariants();
    assert_eq!(contents(&ql), kept);
    model = kept;

    for (start, count) in [(2i64, 3i64), (-4, 2), (0, 1), (5, 100), (-100, 3), (100, 1)] {
        let before = model.len();
        let deleted = ql.del_range(start, count);
        if start >= 0 {
            let s = start as usize;
            if s < before {
                let e = (s + count as usize).min(before);
                model.drain(s..e);
            }
        } else if (-start) as usize <= before {
            let s = before - (-start) as usize;
            let e = (s + count as usize).min(before);
            model.drain(s..e);
        }
        assert_eq!(deleted, model.len() != before, "{start} {count}");
        ql.check_invariants();
        assert_eq!(contents(&ql), model);
    }
    assert!(!ql.del_range(0, 0));
    assert!(ql.del_range(0, 1_000_000));
    assert_eq!(ql.count(), 0);
    ql.check_invariants();
}

#[test]
fn delete_while_iterating_tail_to_head() {
    let _g = guard();
    let mut ql = Quicklist::new(3, 0);
    for i in 0..20 {
        ql.push_tail(format!("{i}").as_bytes()).unwrap();
    }
    let mut it = ql.iter(Direction::StartTail);
    let mut seen = vec![];
    while let Some(v) = it.next() {
        let b = val_bytes(v);
        if b.len() == 1 {
            it.del_current();
        }
        seen.push(b);
    }
    drop(it);
    assert_eq!(seen.len(), 20);
    assert_eq!(ql.count(), 10);
    ql.check_invariants();
}

#[test]
fn rotate_moves_the_tail_to_the_head() {
    let _g = guard();
    for nodes in [1usize, 3] {
        let mut ql = Quicklist::new(if nodes == 1 { 100 } else { 2 }, 0);
        let mut model: VecDeque<Vec<u8>> = VecDeque::new();
        for i in 0..6 {
            let v = if i == 3 {
                b"12345".to_vec()
            } else {
                format!("val-{i}").into_bytes()
            };
            ql.push_tail(&v).unwrap();
            model.push_back(v);
        }
        for _ in 0..9 {
            ql.rotate();
            let t = model.pop_back().unwrap();
            model.push_front(t);
            assert_eq!(contents(&ql), model.iter().cloned().collect::<Vec<_>>());
            ql.check_invariants();
        }
    }
    // a plain tail
    let mut ql = Quicklist::new(-2, 0);
    ql.push_tail(b"a").unwrap();
    ql.push_tail(&vec![b'z'; 10_000]).unwrap();
    ql.rotate();
    assert_eq!(ql.nodes().next().unwrap().container(), Container::Plain);
    assert_eq!(ql.count(), 2);
    ql.check_invariants();
    let mut one = Quicklist::new(-2, 0);
    one.push_tail(b"a").unwrap();
    one.rotate();
    assert_eq!(contents(&one), vec![b"a".to_vec()]);
}

#[test]
fn index_both_directions_and_iterators_at_index() {
    let _g = guard();
    let mut ql = Quicklist::new(4, 1);
    let mut model: Vec<Vec<u8>> = vec![];
    for i in 0..37 {
        let v = compressible(i, 150);
        ql.push_tail(&v).unwrap();
        model.push(v);
    }
    let mut scratch = Scratch::new();
    for i in 0..37i64 {
        assert_eq!(
            ql.frozen_get(i, &mut scratch).map(val_bytes),
            Some(model[i as usize].clone())
        );
        assert_eq!(
            ql.frozen_get(i - 37, &mut scratch).map(val_bytes),
            Some(model[i as usize].clone())
        );
    }
    assert!(ql.frozen_get(37, &mut scratch).is_none());
    assert!(ql.frozen_get(-38, &mut scratch).is_none());
    // iterate from the middle in both directions
    let mut it = ql
        .frozen_iter_at_idx(Direction::StartHead, 10, &mut scratch)
        .unwrap();
    let mut got = vec![];
    while let Some(v) = it.next() {
        got.push(val_bytes(v));
    }
    assert_eq!(got, model[10..].to_vec());
    let mut it = ql
        .frozen_iter_at_idx(Direction::StartTail, -20, &mut scratch)
        .unwrap();
    let mut got = vec![];
    while let Some(v) = it.next() {
        got.push(val_bytes(v));
    }
    let mut want = model[..=17].to_vec();
    want.reverse();
    assert_eq!(got, want);
}

#[test]
fn dup_copies_everything_and_leaves_the_original_alone() {
    let _g = guard();
    let mut ql = Quicklist::new(6, 1);
    for i in 0..80 {
        ql.push_tail(&compressible(i, 120)).unwrap();
    }
    ql.push_tail(&vec![b'q'; 20_000]).unwrap();
    let encs: Vec<_> = ql.nodes().map(|n| n.encoding()).collect();
    let copy = ql.dup();
    assert_eq!(ql.nodes().map(|n| n.encoding()).collect::<Vec<_>>(), encs);
    assert_eq!(contents(&copy), contents(&ql));
    assert_eq!(copy.fill(), ql.fill());
    assert_eq!(copy.compress_depth(), ql.compress_depth());
    copy.check_invariants();
}

#[test]
fn append_listpack_and_plain_node() {
    let _g = guard();
    let mut ql = Quicklist::new(-2, 0);
    // SAFETY: a fresh listpack, handed over to the quicklist.
    unsafe {
        let mut zl = lp::lp_new(0);
        zl = lp::lp_append(zl, b"one");
        zl = lp::lp_append_integer(zl, 2);
        ql.append_listpack(zl);
    }
    ql.append_plain_node(b"plain element".to_vec().into_boxed_slice())
        .unwrap();
    assert_eq!(ql.count(), 3);
    assert_eq!(
        contents(&ql),
        vec![b"one".to_vec(), b"2".to_vec(), b"plain element".to_vec()]
    );
    ql.check_invariants();
}

#[test]
#[should_panic(expected = "frozen")]
fn a_frozen_quicklist_panics_on_push() {
    let mut ql = Quicklist::new(4, 0);
    ql.push_tail(b"a").unwrap();
    ql.set_frozen(true);
    let _ = ql.push_tail(b"b");
}

#[test]
fn every_mutator_panics_when_frozen_and_reads_still_work() {
    let _g = guard();
    let mut ql = Quicklist::new(4, 1);
    for i in 0..40 {
        ql.push_tail(&compressible(i, 100)).unwrap();
    }
    let before = contents(&ql);
    let encs: Vec<_> = ql.nodes().map(|n| n.encoding()).collect();
    let bytes_before = ql.alloc_bytes();
    ql.set_frozen(true);
    assert!(ql.is_frozen());
    fn panics(f: impl FnOnce() + std::panic::UnwindSafe) -> bool {
        std::panic::catch_unwind(f).is_err()
    }
    let p = AssertUnwindSafe(&mut ql);
    use std::panic::AssertUnwindSafe;
    assert!(panics(move || {
        let p = p;
        let _ = p.0.push_head(b"x");
    }));
    let p = AssertUnwindSafe(&mut ql);
    assert!(panics(move || {
        let p = p;
        let _ = p.0.push_tail(b"x");
    }));
    let p = AssertUnwindSafe(&mut ql);
    assert!(panics(move || {
        let p = p;
        let _ = p.0.push(b"x", End::Head);
    }));
    let p = AssertUnwindSafe(&mut ql);
    assert!(panics(move || {
        let p = p;
        let _ = p.0.pop(End::Head);
    }));
    let p = AssertUnwindSafe(&mut ql);
    assert!(panics(move || {
        let p = p;
        p.0.rotate();
    }));
    let p = AssertUnwindSafe(&mut ql);
    assert!(panics(move || {
        let p = p;
        let _ = p.0.del_range(0, 2);
    }));
    let p = AssertUnwindSafe(&mut ql);
    assert!(panics(move || {
        let p = p;
        let _ = p.0.replace_at_index(0, b"x");
    }));
    let p = AssertUnwindSafe(&mut ql);
    assert!(panics(move || {
        let p = p;
        let _ = p.0.iter(Direction::StartHead);
    }));
    let p = AssertUnwindSafe(&mut ql);
    assert!(panics(move || {
        let p = p;
        let _ = p.0.iter_at_idx(Direction::StartHead, 1);
    }));
    let p = AssertUnwindSafe(&mut ql);
    assert!(panics(move || {
        let p = p;
        p.0.set_fill(3);
    }));
    let p = AssertUnwindSafe(&mut ql);
    assert!(panics(move || {
        let p = p;
        p.0.set_compress_depth(3);
    }));
    let p = AssertUnwindSafe(&mut ql);
    assert!(panics(move || {
        let p = p;
        let _ = p.0.append_plain_node(vec![1u8].into_boxed_slice());
    }));
    let p = AssertUnwindSafe(&mut ql);
    assert!(panics(move || {
        let p = p;
        let _ = p.0.repr(true);
    }));
    // nothing changed, and every read still works
    assert_eq!(contents(&ql), before);
    assert_eq!(ql.nodes().map(|n| n.encoding()).collect::<Vec<_>>(), encs);
    assert_eq!(ql.alloc_bytes(), bytes_before);
    let copy = ql.dup();
    assert!(!copy.is_frozen());
    assert_eq!(contents(&copy), before);
    ql.set_frozen(false);
    ql.push_tail(b"ok").unwrap();
}

#[test]
fn frozen_reads_never_change_a_node() {
    let _g = guard();
    let mut ql = Quicklist::new(4, 1);
    for i in 0..60 {
        ql.push_tail(&compressible(i, 200)).unwrap();
    }
    let snapshot: Vec<NodeState> = ql
        .nodes()
        .map(|n| (n.encoding(), n.stored().to_vec(), n.flags()))
        .collect();
    let bytes = ql.alloc_bytes();
    let mut scratch = Scratch::new();
    for dir in [Direction::StartHead, Direction::StartTail] {
        let mut it = ql.frozen_iter(dir, &mut scratch);
        let mut n = 0;
        while it.next().is_some() {
            n += 1;
        }
        assert_eq!(n, 60);
    }
    for i in 0..60 {
        assert!(ql.frozen_get(i, &mut scratch).is_some());
    }
    for n in ql.nodes() {
        let _ = n.contents(&mut scratch);
    }
    let after: Vec<NodeState> = ql
        .nodes()
        .map(|n| (n.encoding(), n.stored().to_vec(), n.flags()))
        .collect();
    assert_eq!(snapshot, after);
    assert_eq!(ql.alloc_bytes(), bytes);
}

#[test]
fn frozen_reads_from_two_threads_are_safe() {
    let _g = guard();
    let mut ql = Quicklist::new(4, 1);
    for i in 0..60 {
        ql.push_tail(&compressible(i, 200)).unwrap();
    }
    let want = contents(&ql);
    std::thread::scope(|s| {
        for _ in 0..2 {
            s.spawn(|| assert_eq!(contents(&ql), want));
        }
    });
}

/// A list with compressed interior nodes: the depth is lowered, raised, and switched off, each
/// time followed by every kind of end operation (the pops make a formerly compressed node the
/// head or tail). With the old code, depth 1 -> 0 left an LZF head that `push_head` then used
/// as a listpack (found by the P1-1c-1 review; Miri reports the dealloc layout mismatch).
fn lzf_ends_scenario(first: i32, then: i32) {
    let mut ql = Quicklist::new(-2, first);
    let mut model: VecDeque<Vec<u8>> = VecDeque::new();
    for i in 0..20 {
        let v = compressible(i, 3000);
        ql.push_tail(&v).unwrap();
        model.push_back(v);
    }
    ql.check_invariants();
    ql.set_compress_depth(then);
    ql.check_invariants();
    assert_eq!(ql.compress_depth(), then.clamp(0, COMPRESS_MAX));
    let expect_lzf = then > 0 && ql.node_count() > 2 * then.clamp(0, COMPRESS_MAX) as usize;
    let any_lzf = ql.nodes().any(|n| n.encoding() == NodeEncoding::Lzf);
    assert_eq!(any_lzf, expect_lzf);
    assert_eq!(contents(&ql), model.iter().cloned().collect::<Vec<_>>());
    // Pop head nodes (and the tail) so that former interior nodes become the ends.
    for _ in 0..6 {
        let a = ql.pop(End::Head);
        assert_eq!(a.map(own_bytes), model.pop_front());
        ql.check_invariants();
    }
    let a = ql.pop(End::Tail);
    assert_eq!(a.map(own_bytes), model.pop_back());
    ql.push_head(b"x").unwrap();
    model.push_front(b"x".to_vec());
    ql.push_tail(b"y").unwrap();
    model.push_back(b"y".to_vec());
    ql.rotate();
    let t = model.pop_back().unwrap();
    model.push_front(t);
    assert!(ql.del_range(0, 2));
    model.drain(..2);
    ql.check_invariants();
    assert_eq!(contents(&ql), model.iter().cloned().collect::<Vec<_>>());
    drop(ql);
}

#[test]
fn lowering_the_compress_depth_of_a_non_empty_list_keeps_the_ends_raw() {
    let _g = guard();
    lzf_ends_scenario(1, 0);
    lzf_ends_scenario(2, 0);
}

#[test]
fn raising_the_compress_depth_of_a_non_empty_list_keeps_the_ends_raw() {
    let _g = guard();
    lzf_ends_scenario(1, 100);
    lzf_ends_scenario(1, 3);
    lzf_ends_scenario(0, 2);
    lzf_ends_scenario(3, 1);
}

/// The reviewer's exact reproduction.
#[test]
fn review_repro_depth_1_to_0_then_pop_head_and_push_head() {
    let _g = guard();
    let mut ql = Quicklist::new(-2, 1);
    for i in 0..20 {
        ql.push_tail(&compressible(i, 3000)).unwrap();
    }
    ql.set_compress_depth(0);
    // Pop the whole head node, so that the next (formerly compressed) node becomes the head.
    let nodes = ql.node_count();
    while ql.node_count() == nodes {
        ql.pop(End::Head).unwrap();
    }
    ql.push_head(b"x").unwrap();
    ql.check_invariants();
    assert_eq!(ql.count(), 19);
}

/// A compressed end node (which only an unsound caller could create) is refused loudly,
/// also in release builds, before any listpack operation touches it.
#[test]
fn end_node_assert_fires_on_a_compressed_head() {
    let _g = guard();
    let mut ql = Quicklist::new(-2, 1);
    for i in 0..20 {
        ql.push_tail(&compressible(i, 3000)).unwrap();
    }
    // SAFETY: test-only; switch compression off by writing the header field directly (what the
    // old set_compress_depth did), so that popping exposes a compressed node as the head.
    unsafe { (*ql.hp()).compress = 0 };
    while ql.nodes().next().unwrap().encoding() != NodeEncoding::Lzf {
        ql.pop(End::Head).unwrap();
    }
    let p = std::panic::AssertUnwindSafe(&mut ql);
    let r = std::panic::catch_unwind(move || {
        let p = p;
        let _ = p.0.push_head(b"x");
    });
    assert!(r.is_err());
    // SAFETY: restore the invariant so the drop and the checks are normal.
    unsafe {
        let h = ql.hp();
        decompress_node(h, (*h).head);
    }
    ql.check_invariants();
}

/// Random operations against a `VecDeque` model, comparing contents and the node invariants
/// after every operation, for several fill / depth settings.
#[test]
fn random_operations_match_a_model() {
    let _g = guard();
    let steps = if cfg!(miri) { 120 } else { 4000 };
    for (seed, fill, depth) in [
        (1u64, -2, 0),
        (2, 4, 1),
        (3, -1, 2),
        (4, 2, 1),
        (5, 0, 0),
        (6, -5, 1),
    ] {
        let mut r = Rng(0x9E37_79B9_7F4A_7C15 ^ seed);
        let mut ql = Quicklist::new(fill, depth);
        let mut model: VecDeque<Vec<u8>> = VecDeque::new();
        for step in 0..steps {
            let kind = r.below(14);
            let len = match r.below(10) {
                0 => 9000 + r.below(3000), // plain-sized for the small fills
                1 | 2 => 60 + r.below(400),
                _ => 1 + r.below(40),
            };
            let v: Vec<u8> = if r.below(6) == 0 {
                (r.below(100_000) as i64 - 50_000).to_string().into_bytes()
            } else {
                compressible(step, len)
            };
            match kind {
                0 | 1 => {
                    ql.push_tail(&v).unwrap();
                    model.push_back(v);
                }
                2 | 3 => {
                    ql.push_head(&v).unwrap();
                    model.push_front(v);
                }
                4 => {
                    let a = ql.pop(End::Head);
                    let b = model.pop_front();
                    assert_eq!(a.map(own_bytes), b);
                }
                5 => {
                    let a = ql.pop(End::Tail);
                    let b = model.pop_back();
                    assert_eq!(a.map(own_bytes), b);
                }
                6 | 7 if !model.is_empty() => {
                    let idx = r.below(model.len());
                    let after = kind == 6;
                    let mut it = ql.iter_entry_at_idx(idx as i64).unwrap();
                    if after {
                        it.insert_after_current(&v).unwrap();
                        model.insert(idx + 1, v);
                    } else {
                        it.insert_before_current(&v).unwrap();
                        model.insert(idx, v);
                    }
                }
                8 if !model.is_empty() => {
                    let idx = r.below(model.len());
                    assert_eq!(ql.replace_at_index(idx as i64, &v), Ok(true));
                    model[idx] = v;
                }
                9 if !model.is_empty() => {
                    let start =
                        r.below(model.len()) as i64 - r.below(2) as i64 * model.len() as i64;
                    let count = 1 + r.below(12) as i64;
                    let n = model.len();
                    let s = if start < 0 {
                        (n as i64 + start) as usize
                    } else {
                        start as usize
                    };
                    let e = (s + count as usize).min(n);
                    model.drain(s..e);
                    assert!(ql.del_range(start, count));
                }
                10 => {
                    ql.rotate();
                    if let Some(t) = model.pop_back() {
                        model.push_front(t);
                    }
                }
                11 if !model.is_empty() => {
                    let idx = r.below(model.len());
                    let mut it = ql.iter_entry_at_idx(idx as i64).unwrap();
                    it.del_current();
                    model.remove(idx);
                }
                12 => {
                    // Change the fill and the depth on a list that has nodes (raise, lower
                    // and switch off compression), as CONFIG SET could.
                    let nf = [-5, -2, -1, 0, 3, 8][r.below(6)];
                    let nd = [0, 1, 2, 100][r.below(4)];
                    ql.set_options(nf, nd);
                    ql.check_invariants();
                }
                13 if !model.is_empty() && r.below(8) == 0 => {
                    let copy = ql.dup();
                    assert_eq!(contents(&copy), model.iter().cloned().collect::<Vec<_>>());
                }
                _ => {}
            }
            if std::env::var("QLDBG").is_ok() {
                eprintln!(
                    "seed {seed} step {step} kind {kind} len {} nodes {:?}",
                    model.len(),
                    ql.nodes()
                        .map(|n| (n.encoding(), n.container(), n.count(), n.sz(), n.flags()))
                        .collect::<Vec<_>>()
                );
            }
            ql.check_invariants();
            assert_eq!(ql.count(), model.len());
            if step % 7 == 0 || cfg!(miri) {
                assert_eq!(
                    contents(&ql),
                    model.iter().cloned().collect::<Vec<_>>(),
                    "step {step}"
                );
                let mut rev = contents_rev(&ql);
                rev.reverse();
                assert_eq!(rev, model.iter().cloned().collect::<Vec<_>>());
            }
        }
    }
}

fn own_bytes(v: OwnedValue) -> Vec<u8> {
    match v {
        OwnedValue::Int(i) => i.to_string().into_bytes(),
        OwnedValue::Str(s) => s,
    }
}

/// The O(1) counter equals the structure at every step, and (with a size-class allocator or
/// the system one) the global allocator's own slot accounting for this thread.
#[test]
fn byte_counter_is_exact_and_matches_the_allocator_slot() {
    let _g = guard();
    const SLOT: usize = 13;
    alloc_acct::set_thread_slot(SLOT);
    let steps = if cfg!(miri) { 60 } else { 1500 };
    let pool: Vec<Vec<u8>> = (0..64)
        .map(|i| match i % 4 {
            0 => compressible(i, 300),
            1 => format!("{}", i * 977).into_bytes(),
            2 => compressible(i, 9500),
            _ => compressible(i, 40),
        })
        .collect();
    let mut model_len = 0usize;
    for (fill, depth) in [(-2, 0), (4, 1), (-1, 2)] {
        let base = alloc_acct::slot_bytes(SLOT);
        let mut r = Rng(77u64.wrapping_add(fill as u64));
        let mut ql = Quicklist::new(fill, depth);
        let slots = cfg!(not(miri)); // Miri has no AccountedAllocator installed
        let slot_delta = || alloc_acct::slot_bytes(SLOT) - base;
        if slots {
            assert_eq!(slot_delta(), ql.alloc_bytes() as isize);
        }
        for _ in 0..steps {
            let v = &pool[r.below(pool.len())];
            match r.below(8) {
                0 | 1 => {
                    ql.push_tail(v).unwrap();
                    model_len += 1;
                }
                2 => {
                    ql.push_head(v).unwrap();
                    model_len += 1;
                }
                3 => {
                    ql.pop_with(End::Head, |_| ());
                }
                4 => {
                    ql.pop_with(End::Tail, |_| ());
                }
                5 if ql.count() > 0 => {
                    let idx = r.below(ql.count()) as i64;
                    ql.replace_at_index(idx, v).unwrap();
                }
                6 if ql.count() > 0 => {
                    let idx = r.below(ql.count()) as i64;
                    let mut it = ql.iter_entry_at_idx(idx).unwrap();
                    it.insert_after_current(v).unwrap();
                }
                _ if ql.count() > 3 => {
                    let idx = r.below(ql.count()) as i64;
                    ql.del_range(idx, 1 + r.below(5) as i64);
                }
                _ => {}
            }
            assert_eq!(ql.alloc_bytes(), ql.recount_alloc_bytes());
            if slots {
                assert_eq!(
                    slot_delta(),
                    ql.alloc_bytes() as isize,
                    "counter vs allocator"
                );
            }
        }
        let copy = ql.dup();
        assert_eq!(copy.alloc_bytes(), copy.recount_alloc_bytes());
        drop(copy);
        drop(ql);
        if slots {
            assert_eq!(alloc_acct::slot_bytes(SLOT), base, "leak after drop");
        }
    }
    assert!(model_len > 0);
}

#[test]
fn repr_lists_nodes() {
    let _g = guard();
    let mut ql = Quicklist::new(4, 1);
    for i in 0..30 {
        ql.push_tail(&compressible(i, 120)).unwrap();
    }
    let short = ql.repr(false);
    assert!(short.contains("{len : "));
    assert!(short.contains("encoding: LZF"));
    let full = ql.repr(true);
    assert!(full.contains("listpack:"));
    ql.check_invariants();
}

#[test]
fn into_raw_and_from_raw_roundtrip() {
    let _g = guard();
    let mut ql = Quicklist::new(4, 0);
    ql.push_tail(b"a").unwrap();
    let p = ql.into_raw();
    // SAFETY: `p` came from `into_raw` just above.
    let ql = unsafe { Quicklist::from_raw(p) };
    assert_eq!(ql.count(), 1);
}

/// The exact limits `_quicklistNodeAllowInsert` and `_quicklistNodeAllowMerge` use, at the byte.
#[test]
fn insert_and_merge_limits_are_exact() {
    let _g = guard();
    let ql = Quicklist::create();
    let h = ql.hp();
    // SAFETY: the nodes are private, unlinked, have no entry, and are freed below.
    unsafe {
        let made = std::cell::RefCell::new(Vec::new());
        let mk = |sz: u32, count: u32, plain: bool| {
            let n = create_node(h);
            made.borrow_mut().push(n);
            (*n).sz = sz;
            n_set_count(n, count);
            if plain {
                n_set_container(n, CONTAINER_PLAIN);
            }
            n
        };
        // size limits: merged size = a.sz + b.sz - 7 must not exceed the limit
        for (fill, limit) in [
            (-1, 4096u32),
            (-2, 8192),
            (-3, 16384),
            (-4, 32768),
            (-5, 65536),
        ] {
            let a = mk(limit / 2 + 3, 5, false);
            let ok = mk(limit - (limit / 2 + 3) + 7, 5, false); // sum - 7 == limit
            let over = mk(limit - (limit / 2 + 3) + 8, 5, false); // sum - 7 == limit + 1
            assert!(node_allow_merge(a, ok, fill), "fill {fill} at the limit");
            assert!(!node_allow_merge(a, over, fill), "fill {fill} one over");
            // insert: node.sz + new + 8 must not exceed the limit
            let n = mk(limit - 100, 5, false);
            assert!(node_allow_insert(n, fill, 92), "fill {fill}");
            assert!(!node_allow_insert(n, fill, 93), "fill {fill}");
        }
        // count limits: the node size must also stay within 8 KiB
        let a = mk(4100, 2, false);
        let b = mk(4099, 2, false); // 8199 - 7 == 8192
        let c = mk(4100, 2, false); // 8200 - 7 == 8193
        let d = mk(100, 3, false);
        assert!(node_allow_merge(a, b, 4));
        assert!(!node_allow_merge(a, c, 4), "one byte over the safety limit");
        assert!(!node_allow_merge(a, d, 4), "5 entries > fill 4");
        assert!(node_allow_merge(mk(100, 2, false), mk(100, 2, false), 4));
        assert!(!node_allow_merge(mk(100, 2, false), mk(100, 3, false), 4));
        let n = mk(8192 - 8 - 50, 3, false);
        assert!(node_allow_insert(n, 4, 50));
        assert!(!node_allow_insert(n, 4, 51), "8 KiB safety limit");
        assert!(
            !node_allow_insert(mk(10, 4, false), 4, 5),
            "5th entry > fill 4"
        );
        assert!(node_allow_insert(mk(10, 3, false), 4, 5));
        assert!(
            !node_allow_insert(mk(10, 1, false), 0, 5),
            "fill 0 means one entry"
        );
        // plain and missing nodes never merge or take entries
        assert!(!node_allow_merge(mk(10, 1, true), mk(10, 1, false), 4));
        assert!(!node_allow_merge(mk(10, 1, false), mk(10, 1, true), 4));
        assert!(!node_allow_merge(ptr::null_mut(), mk(10, 1, false), 4));
        assert!(!node_allow_insert(mk(10, 1, true), 4, 5));
        assert!(!node_allow_insert(ptr::null_mut(), 4, 5));
        // a stale merge size wraps like C's unsigned int
        assert!(!node_allow_merge(mk(2, 1, false), mk(3, 1, false), -2));
        // the nodes were never linked, so the quicklist does not own them: free them here
        for n in made.borrow().iter() {
            free_node_struct(h, *n);
        }
        assert_eq!(ql.alloc_bytes(), usable(Layout::new::<Header>()));
    }
}

#[test]
fn large_element_rule_at_the_boundaries() {
    let _g = guard();
    assert!(!is_large_element(8192, 4));
    assert!(is_large_element(8193, 4));
    assert!(!is_large_element(8192, -2));
    assert!(is_large_element(8193, -2));
    assert!(!is_large_element(4096, -1));
    assert!(is_large_element(4097, -1));
    assert!(!is_large_element(65536, -5));
    assert!(is_large_element(65537, -5));
    assert!(set_packed_threshold(100));
    assert!(!is_large_element(99, -2));
    assert!(
        is_large_element(100, -2),
        "the threshold itself is large (>=)"
    );
    assert!(is_large_element(101, 4));
    assert!(!is_large_element(99, 4));
    set_packed_threshold(0);
}

#[test]
fn borrowed_handles_read_and_write_without_ever_freeing_the_list() {
    let _g = guard();
    let raw = Quicklist::new(4, 1).into_raw();
    {
        // SAFETY: `raw` is a live quicklist header; no other handle exists.
        let mut m = unsafe { Quicklist::borrow_raw_mut(raw) };
        for i in 0..40 {
            m.push_tail(&compressible(i, 100)).unwrap();
        }
    }
    {
        // SAFETY: as above; the handle only reads.
        let r = unsafe { Quicklist::borrow_raw(raw) };
        assert_eq!(r.count(), 40);
        assert_eq!(r.as_raw(), raw);
        let r2 = unsafe { Quicklist::borrow_raw(raw) };
        assert_eq!(contents(&r), contents(&r2));
    }
    // Dropping both borrowed handles freed nothing: the owner still sees every element.
    // SAFETY: `raw` came from `into_raw`; this is the single owner again.
    let owner = unsafe { Quicklist::from_raw(raw) };
    assert_eq!(owner.count(), 40);
    owner.check_invariants();
}

#[test]
fn into_single_listpack_takes_the_listpack_out_and_keeps_the_counters_exact() {
    let _g = guard();
    let mut ql = Quicklist::new(-2, 0);
    for i in 0..5 {
        ql.push_tail(format!("e{i}").as_bytes()).unwrap();
    }
    assert_eq!(ql.node_count(), 1);
    let zl = ql.into_single_listpack().ok().expect("one packed node");
    // SAFETY: `zl` is the live listpack that was the node's entry.
    unsafe {
        assert_eq!(lp::lp_length(zl), 5);
        lp::lp_free(zl);
    }
    // Several nodes or an empty list stay as they are.
    let mut many = Quicklist::new(2, 0);
    for i in 0..6 {
        many.push_tail(format!("e{i}").as_bytes()).unwrap();
    }
    let many = many.into_single_listpack().expect_err("three nodes");
    assert_eq!(many.count(), 6);
    many.check_invariants();
    let empty = Quicklist::create();
    assert!(empty.into_single_listpack().is_err());
}
