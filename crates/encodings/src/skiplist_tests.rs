//! Step-1 RED + model tests for the zsl port (ADR-0012 App. A).
//!
//! Conventions: every test builds a seeded [`Zsl`], mints a [`ZslMut`] (`mint` is the
//! test/oracle seam), and frees with `free_all` (Miri's leak check enforces it).

use super::test_seams::*;
use super::*;
use crate::fpconv::LexBound;
use std::collections::HashMap;

fn mk(seed: u64) -> Zsl {
    Zsl::create_seeded(seed)
}

fn mint(z: &mut Zsl) -> ZslMut<'_> {
    // SAFETY: test-only single-threaded use; no Db interleaves.
    unsafe { ZslMut::mint(z) }
}

fn m(s: &str) -> Vec<u8> {
    s.as_bytes().to_vec()
}

/// Expected per-node byte delta for a request: the request itself under the
/// system allocator, its size class under jemalloc. Under mimalloc the class is
/// not a function of the request (`mi_usable_size` ≠ `mi_good_size`: 108 → 128,
/// an 80-request lands in a 96-block), so this returns the request there and
/// callers assert a lower bound instead of equality.
fn node_usable(req: usize) -> u64 {
    #[cfg(feature = "jemalloc")]
    let req = alloc_acct::usable_size(std::alloc::Layout::from_size_align(req, 8).unwrap());
    req as u64
}

/// Full structural model check (spans, rank, backward links, tail, length, height,
/// nodes_bytes, view): the `span_rank_model` RED.
fn check_model(z: &Zsl, expect: &[(f64, Vec<u8>)]) {
    assert_eq!(z.len(), expect.len() as u64, "length");
    assert_eq!(z.view(), 0, "view stays 0 in step 1");
    // Level-0 walk: order, termination, backward links.
    let mut chain: Vec<NodePtr> = Vec::new();
    let mut x = z.first();
    let mut guard = 0;
    while let Some(c) = x {
        chain.push(c);
        guard += 1;
        assert!(guard <= expect.len() + 2, "level-0 walk does not terminate");
        x = z.node_ref(c).next;
    }
    assert_eq!(chain.len(), expect.len(), "level-0 chain length");
    for (i, c) in chain.iter().enumerate() {
        let r = z.node_ref(*c);
        assert_eq!(r.score, expect[i].0, "score at {i}");
        assert_eq!(r.member, expect[i].1.as_slice(), "member at {i}");
        assert_eq!(r.next, chain.get(i + 1).copied(), "next at {i}");
        assert_eq!(
            r.prev,
            if i == 0 { None } else { Some(chain[i - 1]) },
            "prev at {i}"
        );
        let h = node_height(*c);
        assert!((1..=32).contains(&h), "node height in range");
    }
    assert_eq!(z.last(), chain.last().copied(), "tail");
    // Height is the max node height (1 when empty).
    let max_h = chain.iter().map(|c| node_height(*c)).max().unwrap_or(1);
    assert_eq!(z.height(), max_h.max(1), "height");
    // Spans: pos(header) = 0, pos(node) = 1-based rank; span(x,l) = pos(fwd) - pos(x).
    let mut pos: HashMap<*mut u8, u64> = HashMap::new();
    pos.insert(z.hdr, 0);
    for (i, c) in chain.iter().enumerate() {
        pos.insert(c.0, i as u64 + 1);
    }
    let pos_of = |p: *mut u8| -> u64 {
        if p.is_null() {
            // A null forward means the end: span(x, l) counts the level-0 nodes in
            // (x, end], i.e. len - pos(x) (verified against C's delete/insert math).
            expect.len() as u64
        } else {
            pos[&p]
        }
    };
    // SAFETY: test-only reads of live structures.
    unsafe {
        for lvl in 1..z.height() as usize {
            let mut y = z.hdr;
            loop {
                let f = read_ptr(y, fwd_off(lvl));
                let s = read_u64(y, span_off(lvl));
                assert_eq!(s, pos_of(f).wrapping_sub(pos_of(y)), "span at lvl {lvl}");
                if f.is_null() {
                    break;
                }
                y = f;
            }
        }
        for c in &chain {
            let h = node_height(*c) as usize;
            for lvl in 1..h {
                let f = read_ptr(c.0, fwd_off(lvl));
                let s = read_u64(c.0, span_off(lvl));
                assert_eq!(
                    s,
                    pos_of(f).wrapping_sub(pos_of(c.0)),
                    "node span lvl {lvl}"
                );
            }
        }
    }
    // nodes_bytes == Σ usable (system allocator: usable == request; under
    // jemalloc each request maps to its size class; under mimalloc classes only
    // cover the requests, see node_usable).
    let mut bytes = 0u64;
    for c in &chain {
        let r = z.node_ref(*c);
        bytes += node_usable(node_req_size(node_height(*c), r.member.len()));
    }
    #[cfg(not(feature = "mimalloc"))]
    assert_eq!(z.nodes_bytes(), bytes, "nodes_bytes");
    #[cfg(feature = "mimalloc")]
    assert!(
        z.nodes_bytes() >= bytes,
        "nodes_bytes covers requests (mimalloc classes are not predictable)"
    );
    // rank()/by_rank() agree with the model.
    for (i, c) in chain.iter().enumerate() {
        assert_eq!(z.rank(*c), i as u64 + 1, "rank");
        assert_eq!(z.by_rank(i as u64 + 1), Some(*c), "by_rank");
    }
    assert_eq!(z.by_rank(0), None, "by_rank(0)");
    assert_eq!(z.by_rank(expect.len() as u64 + 1), None, "by_rank(len+1)");
}

fn insert_many(z: &mut Zsl, items: &[(f64, &str)]) {
    let mut w = mint(z);
    for (s, e) in items {
        w.insert(*s, e.as_bytes());
    }
}

#[test]
fn span_rank_model() {
    // RED structure: spans, ranks, backward links, tail, length after every op.
    // Fails before the fix: any span/height/rank/link error trips check_model.
    let mut z = mk(7);
    let mut model: Vec<(f64, Vec<u8>)> = Vec::new();
    let ops: Vec<(f64, &str)> = vec![
        (3.0, "c"),
        (1.0, "a"),
        (2.0, "b"),
        (2.0, "aa"),
        (2.0, "b"),
        (-0.0, "z"),
        (1e300, "big"),
        (-1e300, "small"),
    ];
    for (s, e) in &ops {
        let found = {
            let mut c = z.first();
            let mut found = None;
            while let Some(n) = c {
                let r = z.node_ref(n);
                if r.member == e.as_bytes() {
                    found = Some(n);
                    break;
                }
                c = r.next;
            }
            found
        };
        {
            let mut w = mint(&mut z);
            // Members are unique in a zset: re-inserting updates (the dict does this).
            if let Some(n) = found {
                w.update_score(n, *s);
                for mrow in model.iter_mut() {
                    if mrow.1 == e.as_bytes() {
                        mrow.0 = *s;
                    }
                }
            } else {
                w.insert(*s, e.as_bytes());
                model.push((*s, e.as_bytes().to_vec()));
            }
        }
        model.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap().then(a.1.cmp(&b.1)));
        check_model(&z, &model);
    }
    z.free_all();
}

#[test]
fn update_score_reuses_node() {
    // RED: the reinsert must reuse the same node (no alloc/free pair).
    let mut z = mk(11);
    insert_many(&mut z, &[(1.0, "a"), (2.0, "b"), (3.0, "c")]);
    let xb = {
        let mut c = z.first();
        loop {
            let n = c.unwrap();
            if z.node_ref(n).member == b"b" {
                break n;
            }
            c = z.node_ref(n).next;
        }
    };
    let before = z.nodes_bytes();
    // Small move: stays in place, returns None.
    let r = mint(&mut z).update_score(xb, 2.5);
    assert_eq!(r, None, "in-place update returns None");
    assert_eq!(z.nodes_bytes(), before, "in-place update allocates nothing");
    check_model(&z, &[(1.0, m("a")), (2.5, m("b")), (3.0, m("c"))]);
    // Big move: reinsert on the SAME node, returns Some(xb).
    let r = mint(&mut z).update_score(xb, 10.0);
    assert_eq!(r, Some(xb), "reinsert reuses the node");
    assert_eq!(z.nodes_bytes(), before, "reinsert allocates nothing");
    check_model(&z, &[(1.0, m("a")), (3.0, m("c")), (10.0, m("b"))]);
    // Equal-score neighbor forces reinsert (strict inequality in C).
    let r = mint(&mut z).update_score(xb, 3.0);
    assert_eq!(r, Some(xb));
    check_model(&z, &[(1.0, m("a")), (3.0, m("b")), (3.0, m("c"))]);
    z.free_all();
}

#[test]
fn delete_range_score_spans_and_order() {
    let mut z = mk(13);
    insert_many(
        &mut z,
        &[(1.0, "a"), (2.0, "b"), (3.0, "c"), (4.0, "d"), (5.0, "e")],
    );
    let mut removed: Vec<Vec<u8>> = Vec::new();
    let n = mint(&mut z).delete_range_by_score(
        &ScoreRange {
            min: 2.0,
            max: 4.0,
            minex: true,
            maxex: false,
        },
        &mut |e| removed.push(e.to_vec()),
    );
    assert_eq!(n, 2);
    assert_eq!(removed, vec![m("c"), m("d")], "C order: ascending");
    check_model(&z, &[(1.0, m("a")), (2.0, m("b")), (5.0, m("e"))]);
    z.free_all();
}

#[test]
fn delete_range_lex_spans_and_order() {
    let mut z = mk(17);
    insert_many(
        &mut z,
        &[(0.0, "a"), (0.0, "b"), (0.0, "c"), (0.0, "d"), (0.0, "e")],
    );
    let mut removed: Vec<Vec<u8>> = Vec::new();
    let n = mint(&mut z).delete_range_by_lex(
        &LexRange {
            min: LexBound::Member(b"b"),
            max: LexBound::Member(b"d"),
            minex: false,
            maxex: true,
        },
        &mut |e| removed.push(e.to_vec()),
    );
    assert_eq!(n, 2);
    assert_eq!(removed, vec![m("b"), m("c")]);
    check_model(&z, &[(0.0, m("a")), (0.0, m("d")), (0.0, m("e"))]);
    // Sentinel bounds.
    let mut removed2: Vec<Vec<u8>> = Vec::new();
    let n2 = mint(&mut z).delete_range_by_lex(
        &LexRange {
            min: LexBound::NegInf,
            max: LexBound::PosInf,
            minex: true,
            maxex: true,
        },
        &mut |e| removed2.push(e.to_vec()),
    );
    assert_eq!(n2, 3);
    check_model(&z, &[]);
    z.free_all();
}

#[test]
fn delete_range_rank_spans_and_order() {
    let mut z = mk(19);
    insert_many(
        &mut z,
        &[(1.0, "a"), (2.0, "b"), (3.0, "c"), (4.0, "d"), (5.0, "e")],
    );
    let mut removed: Vec<Vec<u8>> = Vec::new();
    let n = mint(&mut z).delete_range_by_rank(2, 4, &mut |e| removed.push(e.to_vec()));
    assert_eq!(n, 3);
    assert_eq!(removed, vec![m("b"), m("c"), m("d")]);
    check_model(&z, &[(1.0, m("a")), (5.0, m("e"))]);
    // start > end removes nothing.
    let n = mint(&mut z).delete_range_by_rank(4, 2, &mut |_| panic!("no removals"));
    assert_eq!(n, 0);
    z.free_all();
}

#[test]
fn range_delete_calls_remove_between_unlink_and_free() {
    // RED: per-node C order is delete_node, then remove(member), then free_node.
    // The cfg(test) phase log records Unlinked/Remove/Freed per member; the test
    // asserts the exact interleave plus ascending removal order.
    let mut z = mk(23);
    insert_many(&mut z, &[(1.0, "a"), (2.0, "b"), (3.0, "c")]);
    let _ = take_phases();
    let mut removed: Vec<Vec<u8>> = Vec::new();
    let n = mint(&mut z).delete_range_by_score(
        &ScoreRange {
            min: 0.0,
            max: 10.0,
            minex: false,
            maxex: false,
        },
        &mut |e| removed.push(e.to_vec()),
    );
    assert_eq!(n, 3);
    assert_eq!(removed, vec![m("a"), m("b"), m("c")], "C order: ascending");
    let mut expect = Vec::new();
    for e in &[m("a"), m("b"), m("c")] {
        expect.push(Phase::Unlinked(e.clone()));
        expect.push(Phase::Remove(e.clone()));
        expect.push(Phase::Freed(e.clone()));
    }
    assert_eq!(
        take_phases(),
        expect,
        "unlink, then remove, then free, per node"
    );
    assert_eq!(z.nodes_bytes(), 0);
    check_model(&z, &[]);
    // Same order for the lex and rank variants.
    insert_many(&mut z, &[(1.0, "a"), (2.0, "b"), (3.0, "c")]);
    let _ = take_phases();
    let n = mint(&mut z).delete_range_by_lex(
        &LexRange {
            min: LexBound::NegInf,
            max: LexBound::PosInf,
            minex: false,
            maxex: false,
        },
        &mut |_| {},
    );
    assert_eq!(n, 3);
    let mut expect = Vec::new();
    for e in &[m("a"), m("b"), m("c")] {
        expect.push(Phase::Unlinked(e.clone()));
        expect.push(Phase::Remove(e.clone()));
        expect.push(Phase::Freed(e.clone()));
    }
    assert_eq!(take_phases(), expect, "lex: unlink, remove, free");
    insert_many(&mut z, &[(1.0, "a"), (2.0, "b"), (3.0, "c")]);
    let _ = take_phases();
    let n = mint(&mut z).delete_range_by_rank(1, 3, &mut |_| {});
    assert_eq!(n, 3);
    assert_eq!(take_phases(), expect, "rank: unlink, remove, free");
    z.free_all();
}

#[test]
fn rank_range_u32_truncation() {
    // RED: C takes `unsigned int` ranks; huge values truncate at the caller's cast.
    // u32::MAX as a rank is past the end: nothing removed, no panic.
    let mut z = mk(29);
    insert_many(&mut z, &[(1.0, "a"), (2.0, "b")]);
    let n = mint(&mut z).delete_range_by_rank(u32::MAX, u32::MAX, &mut |_| panic!("none"));
    assert_eq!(n, 0);
    check_model(&z, &[(1.0, m("a")), (2.0, m("b"))]);
    // start = 0 behaves like 1 (C: `traversed + span < 0` never advances).
    let n = mint(&mut z).delete_range_by_rank(0, 1, &mut |_| {});
    assert_eq!(n, 1);
    check_model(&z, &[(2.0, m("b"))]);
    z.free_all();
}

#[test]
fn nth_in_range_neg_maxsearch_wrapping() {
    // RED: negative n near -MAXSEARCH and extreme i64 values must not panic and must
    // take the right path (node walk for n+1 > -10, rank jump otherwise).
    let mut z = mk(31);
    let mut items = Vec::new();
    for i in 0..30 {
        items.push((i as f64, format!("m{i:02}")));
    }
    {
        let mut w = mint(&mut z);
        for (s, e) in &items {
            w.insert(*s, e.as_bytes());
        }
    }
    let full = ScoreRange {
        min: f64::NEG_INFINITY,
        max: f64::INFINITY,
        minex: false,
        maxex: false,
    };
    // Brute-force oracle in the test.
    let expect = |n: i64| -> Option<(Vec<u8>, i64)> {
        let len = items.len() as i64;
        let idx = if n >= 0 { n } else { len + n };
        if idx < 0 || idx >= len {
            return None;
        }
        Some((items[idx as usize].1.as_bytes().to_vec(), idx))
    };
    for n in [
        0,
        1,
        9,
        10,
        11,
        29,
        30,
        -1,
        -2,
        -9,
        -10,
        -11,
        -29,
        -30,
        -31,
        i64::MIN,
        i64::MIN + 1,
        i64::MAX,
        i64::MAX - 1,
    ] {
        let got = z.nth_in_range(&full, n).map(|(p, r)| {
            let rf = z.node_ref(p);
            (rf.member.to_vec(), r)
        });
        assert_eq!(got, expect(n), "nth_in_range({n})");
    }
    // Empty range and out-of-range bounds.
    let empty = ScoreRange {
        min: 5.0,
        max: 5.0,
        minex: true,
        maxex: false,
    };
    assert!(!z.is_in_range(&empty));
    assert_eq!(z.nth_in_range(&empty, 0), None);
    z.free_all();
}

#[test]
fn lex_range_empty_null_safe() {
    // RED: empty zsl must report out-of-range without touching a null element.
    let z = mk(37);
    let all = LexRange {
        min: LexBound::NegInf,
        max: LexBound::PosInf,
        minex: false,
        maxex: false,
    };
    assert!(!z.is_in_lex_range(&all));
    assert_eq!(z.nth_in_lex_range(&all, 0), None);
    assert_eq!(z.nth_in_lex_range(&all, -1), None);
    let full = ScoreRange {
        min: f64::NEG_INFINITY,
        max: f64::INFINITY,
        minex: false,
        maxex: false,
    };
    assert!(!z.is_in_range(&full));
    assert_eq!(z.nth_in_range(&full, 0), None);
    z.free_all();
}

#[test]
fn sdscmp_prefix_order() {
    use std::cmp::Ordering::*;
    assert_eq!(sdscmp(b"a", b"ab"), Less, "shorter first on tie");
    assert_eq!(sdscmp(b"ab", b"a"), Greater);
    assert_eq!(sdscmp(b"a", b"a"), Equal);
    assert_eq!(sdscmp(b"", b"a"), Less);
    assert_eq!(sdscmp(b"b", b"a"), Greater);
    assert_eq!(sdscmp(&[0xff], &[0x00]), Greater, "unsigned memcmp");
    assert_eq!(sdscmp(b"a\x00b", b"a\x00c"), Less, "embedded NUL compares");
}

#[test]
fn random_level_law() {
    // RED: rand == 0 -> 32, clz == 63 -> 32, else clz/2 + 1; χ² over the law.
    assert_eq!(level_for_rand(0), 32);
    assert_eq!(level_for_rand(1), 32, "clz(1) == 63");
    assert_eq!(level_for_rand(1 << 63), 1, "clz == 0");
    assert_eq!(level_for_rand(1 << 62), 1, "clz == 1");
    assert_eq!(level_for_rand(1 << 61), 2, "clz == 2");
    // P(level == k) = 3 * 4^-k for k < 32.
    let n = 200_000u64;
    let mut buckets = [0u64; 8];
    let mut rng = Mt19937::init_genrand64(0x1234_5678);
    for _ in 0..n {
        let l = level_for_rand(rng.genrand64_int64());
        assert!((1..=32).contains(&l));
        buckets[(l.min(8) - 1) as usize] += 1;
    }
    let mut chi2 = 0.0;
    for k in 1..=7 {
        let p = 3.0 * 4f64.powi(-(k as i32));
        let e = n as f64 * p;
        let d = buckets[k - 1] as f64 - e;
        chi2 += d * d / e;
    }
    // Bucket 8+: levels 8..=32, P = 4^-7.
    let p8 = 4f64.powi(-7);
    let e8 = n as f64 * p8;
    let d8 = buckets[7] as f64 - e8;
    chi2 += d8 * d8 / e8;
    assert!(chi2 < 30.0, "level law chi2 = {chi2}");
}

#[test]
fn seeded_heights_are_per_zsl() {
    // RED (N5): identically-seeded zsls draw identical height sequences even when
    // interleaved with a third zsl; a shared reseedable stream would perturb them.
    let a = mk(0x5EED01);
    let noise = mk(0xABCDEF);
    let b = mk(0x5EED01);
    for _ in 0..64 {
        let _ = noise.random_level();
        assert_eq!(a.random_level(), b.random_level());
    }
    a.free_all();
    noise.free_all();
    b.free_all();
}

#[test]
fn create_node_rejects_zero_height() {
    // RED (H1): h = 0 underflows the level count and overflows the heap in
    // release (only a debug_assert guarded it). The always-on assert must fire
    // in every profile, so this also passes under --release. catch_unwind (not
    // should_panic) so Miri sees the header freed.
    let mut z = mk(101);
    let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        z.create_node(0, 1.0, b"a");
    }));
    assert!(r.is_err(), "create_node(0) must trap");
    z.free_all();
}

#[test]
fn create_node_rejects_over_max_height() {
    // RED (H1): h = 33 over-allocates past the 32-level layout; same guard.
    let mut z = mk(102);
    let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        z.create_node(33, 1.0, b"a");
    }));
    assert!(r.is_err(), "create_node(33) must trap");
    z.free_all();
}

#[test]
fn height_mask_ignores_epoch_bits() {
    // RED Q2(c): random mark bits before every op must not affect ordering, spans,
    // ranks or bytes.
    let mut z = mk(41);
    let mut rng = Mt19937::init_genrand64(99);
    let mut model: Vec<(f64, Vec<u8>)> = Vec::new();
    for step in 0..300 {
        // Randomize all marks (nodes only; the header word carries no epoch).
        {
            let w = mint(&mut z);
            let mut c = w.first();
            while let Some(n) = c {
                let nx = w.node_ref(n).next;
                set_mark_for_test(n, rng.genrand64_int64() >> 8);
                c = nx;
            }
        }
        {
            let mut w = mint(&mut z);
            match step % 3 {
                0 => {
                    let e = format!("e{step:03}");
                    w.insert(step as f64 / 7.0, e.as_bytes());
                    model.push((step as f64 / 7.0, e.into_bytes()));
                }
                1 => {
                    if !model.is_empty() {
                        let i = (rng.genrand64_int64() as usize) % model.len();
                        let target = model[i].1.clone();
                        let mut f = w.first();
                        while let Some(n) = f {
                            if w.node_ref(n).member == target.as_slice() {
                                w.delete(n);
                                break;
                            }
                            f = w.node_ref(n).next;
                        }
                        model.remove(i);
                    }
                }
                _ => {
                    if !model.is_empty() {
                        let i = (rng.genrand64_int64() as usize) % model.len();
                        let target = model[i].1.clone();
                        let ns = (rng.genrand64_int64() as f64 / u64::MAX as f64) * 100.0;
                        let mut f = w.first();
                        while let Some(n) = f {
                            if w.node_ref(n).member == target.as_slice() {
                                w.update_score(n, ns);
                                break;
                            }
                            f = w.node_ref(n).next;
                        }
                        model[i].0 = ns;
                    }
                }
            }
        }
        // Marks survive the op (except reborn nodes): ordering must be unaffected.
        model.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap().then(a.1.cmp(&b.1)));
        check_model(&z, &model);
    }
    z.free_all();
}

#[test]
fn nodes_bytes_create_free_split() {
    // RED: counted once at create, once at free (the ZUNION split path relies on it).
    let mut z = mk(43);
    let x1: NodePtr;
    let x2: NodePtr;
    {
        let before = z.nodes_bytes();
        x1 = z.create_node(1, 1.0, b"abcdefgh");
        let after1 = z.nodes_bytes();
        // h=1, 8 B member: 32 + 0 + 1 + sds_req_size(8, type5=8+1+1=10) = 43.
        // Exact except under mimalloc, where only the lower bound holds.
        #[cfg(not(feature = "mimalloc"))]
        assert_eq!(
            after1 - before,
            node_usable(43),
            "create counts the request"
        );
        #[cfg(feature = "mimalloc")]
        assert!(
            after1 - before >= node_usable(43),
            "create counts at least the request"
        );
        x2 = z.create_node(3, 2.0, b"");
        let after2 = z.nodes_bytes();
        // h=3, empty member (type 5: 1+0+1=2): 32+32 + 1 + 2 = 67.
        #[cfg(not(feature = "mimalloc"))]
        assert_eq!(
            after2 - after1,
            node_usable(67),
            "empty member is sds type 5"
        );
        #[cfg(feature = "mimalloc")]
        assert!(
            after2 - after1 >= node_usable(67),
            "empty member counts at least the request"
        );
        assert!(after2 > before);
    }
    {
        let mut w = mint(&mut z);
        let mid = w.nodes_bytes();
        w.free_node(x1);
        assert!(w.nodes_bytes() < mid, "free releases the bytes");
        w.free_node(x2);
        assert_eq!(w.nodes_bytes(), 0, "split count returns to zero");
    }
    z.free_all();
}

#[test]
fn empty_member_type5() {
    // RED: an empty member is sds type 5: a 35 B request (48 B class).
    let mut z = mk(47);
    insert_many(&mut z, &[(1.0, "")]);
    let f = z.first().unwrap();
    assert_eq!(z.node_ref(f).member, b"");
    assert_eq!(node_req_size(1, 0), 35);
    // SAFETY: test-only; node is live.
    unsafe {
        let h = node_height(f);
        assert_eq!(h, 1);
        let hdr = ptr::read(f.0.add(node_alloc_size(1)));
        assert_eq!(hdr, 1, "sds header size 1 = type 5");
    }
    z.free_all();
}

#[test]
fn header_zeroed() {
    // RED: create() zeroes the header; only the height word is 1.
    let z = mk(53);
    // The whole 552 B is zero except level[0].span (the height).
    let words: Vec<u64> = (0..69)
        // SAFETY: test-only; header is live.
        .map(|i| unsafe { read_u64(z.hdr, i * 8) })
        .collect();
    assert_eq!(words[3], 1, "level[0].span = height 1");
    for (i, w) in words.iter().enumerate() {
        if i == 3 {
            continue;
        }
        assert_eq!(*w, 0, "header word {i} is zero");
    }
    assert_eq!(z.len(), 0);
    assert_eq!(z.nodes_bytes(), 0);
    assert_eq!(z.view(), 0);
    assert!(z.last().is_none() && z.first().is_none());
    z.free_all();
}

#[test]
fn header_fields_in_request() {
    // RED: every field lies inside the 552 B request (compile-time const asserts
    // cover this too; the test pins the offsets).
    assert_eq!(HDR_DICT_OFF, 528);
    assert_eq!(HDR_DICT_OFF + 8 + 8 + 8, 552);
    // L6: no per-Zsl RNG state in production — heights draw from the process-global
    // stream, so a production Zsl is exactly one header pointer (pinned by the
    // compile-time assert in skiplist.rs). Test builds carry a per-Zsl stream
    // instead (N5: create_seeded), boxed (H2) so a test Zsl is exactly two pointers.
    assert_eq!(
        std::mem::size_of::<Zsl>(),
        2 * std::mem::size_of::<*mut u8>()
    );
    let l = HDR_LAYOUT;
    assert_eq!((l.size(), l.align()), (552, 8));
}

#[test]
fn header_class_640() {
    // RED: usable_size(HDR_LAYOUT) == 640 per allocator (jemalloc and mimalloc); under
    // the system allocator (tests) the code uses whatever usable_size returns.
    #[cfg(any(feature = "jemalloc", feature = "mimalloc"))]
    assert_eq!(alloc_acct::usable_size(HDR_LAYOUT), 640);
    #[cfg(not(any(feature = "jemalloc", feature = "mimalloc")))]
    assert_eq!(alloc_acct::usable_size(HDR_LAYOUT), 552);
}

#[test]
fn zsl_node_dealloc_reads_only_node() {
    // RED H1: the dealloc reads only its own node (height + sds header) and frees it.
    // It never touches the header or nodes_bytes: the header words are unchanged
    // afterwards. The test plays the reclaim role for accounting (the pin owner in
    // §5.3 subtracts the queued bytes itself) so free_all stays balanced.
    let mut z = mk(59);
    let x = z.create_node(2, 3.5, b"guard");
    let before = z.nodes_bytes();
    assert!(before > 0);
    // SAFETY: test-only; `x` is unlinked and owned by this test.
    unsafe { zsl_node_dealloc(x.0) };
    assert_eq!(z.nodes_bytes(), before, "dealloc never touches nodes_bytes");
    assert_eq!(z.len(), 0, "dealloc never touches length");
    assert_eq!(z.last(), None, "dealloc never touches tail");
    assert_eq!(z.height(), 1, "dealloc never touches height");
    assert_eq!(z.view(), 0, "dealloc never touches view");
    assert_eq!(z.dict(), std::ptr::null_mut(), "dealloc never touches dict");
    z.sub_nodes_bytes(before);
    z.free_all();
}

#[test]
#[cfg(debug_assertions)]
#[cfg(not(miri))]
#[should_panic(expected = "attached")]
fn free_all_asserts_unattached() {
    // RED M2: free of an attached zsl traps. Step 1 never attaches, so the test
    // plants a nonzero view through the header (test-only) to show the assert fires.
    let mut z = mk(61);
    insert_many(&mut z, &[(1.0, "a")]);
    // SAFETY: test-only header poke.
    unsafe { write_u64(z.hdr, HDR_VIEW_OFF, 7) };
    z.free_all();
}

#[test]
#[cfg(debug_assertions)]
#[cfg(not(miri))]
#[should_panic]
fn aggregate_score_unlinked_asserts() {
    // RED M2: aggregate on a LINKED node traps (builder-only path).
    let mut z = mk(67);
    insert_many(&mut z, &[(1.0, "a")]);
    let x = z.first().unwrap();
    mint(&mut z).aggregate_score_unlinked(x, 5.0);
}

#[test]
fn aggregate_score_unlinked_ok_on_builder_node() {
    // Positive path: unlinked node + view == 0 writes the score.
    let mut z = mk(71);
    let x = z.create_node(1, 1.0, b"u");
    mint(&mut z).aggregate_score_unlinked(x, 9.25);
    assert_eq!(z.node_ref(x).score, 9.25);
    mint(&mut z).free_node(x);
    z.free_all();
}

#[test]
fn mark_write_while_member_borrowed() {
    // RED M3 (Miri, Tree Borrows): hold a member slice across span0 mark writes on
    // the same node. The member bytes are never written, so this must pass.
    let mut z = mk(73);
    let x = {
        let mut w = mint(&mut z);
        w.insert(1.0, b"hello")
    };
    // SAFETY: test-only; the member outlives this scope and is never mutated.
    let m: &[u8] = unsafe { Zsl::member_of(x) };
    assert_eq!(m, b"hello");
    for mark in [1u64, 0xABCDEF, (1 << 56) - 1, 0] {
        set_mark_for_test(x, mark);
        assert_eq!(m, b"hello", "member stable across mark write");
        assert_eq!(node_mark(x), mark, "mark round-trips");
    }
    assert_eq!(node_height(x), 1, "height untouched by marks");
    // NLL ends the member borrow here; now mutation is allowed again.
    let _ = m.len();
    {
        let mut w = mint(&mut z);
        w.delete(x);
    }
    check_model(&z, &[]);
    z.free_all();
}

// ---------------------------------------------------------------------------------------
// 2k-op model proptest (random mark bits before every op: Q2(c))
// ---------------------------------------------------------------------------------------

#[cfg(test)]
mod model {
    use super::super::*;
    use super::{check_model, mint, mk};
    use crate::fpconv::{LexBound, ScoreRange};
    use proptest::prelude::*;

    fn member_pool() -> Vec<Vec<u8>> {
        let mut pool = vec![
            vec![],
            b"a".to_vec(),
            b"b".to_vec(),
            b"ab".to_vec(),
            b"aa".to_vec(),
            b"\x00".to_vec(),
            b"a\x00b".to_vec(),
            b"\xff".to_vec(),
            b"\x00\xff".to_vec(),
            b"m".to_vec(),
        ];
        for i in 0..14 {
            pool.push(format!("key{i:02}").into_bytes());
        }
        pool.push(vec![b'z'; 64]);
        pool.push(vec![b'q'; 65]);
        pool
    }

    fn score_strategy() -> impl Strategy<Value = f64> {
        prop_oneof![
            Just(0.0),
            Just(-0.0),
            Just(1.0),
            Just(-1.0),
            Just(0.5),
            Just(f64::INFINITY),
            Just(f64::NEG_INFINITY),
            Just(5e-324),
            Just(f64::MIN_POSITIVE),
            Just(1.7976931348623157e308),
            Just(-1.7976931348623157e308),
            Just(9_007_199_254_740_992.0),
            Just(9_007_199_254_740_994.0),
            (-1000i32..1000).prop_map(|i| i as f64 / 7.0),
            any::<u64>().prop_map(|b| {
                let f = f64::from_bits(b);
                if f.is_nan() { 1.5 } else { f }
            }),
        ]
    }

    #[derive(Clone, Debug)]
    enum Op {
        Insert {
            mi: usize,
            score: f64,
        },
        Delete {
            mi: usize,
        },
        Update {
            mi: usize,
            score: f64,
        },
        DelScore {
            lo: f64,
            hi: f64,
            ex_lo: bool,
            ex_hi: bool,
        },
        DelRank {
            s: u32,
            e: u32,
        },
        DelLex {
            lo: usize,
            hi: usize,
            ex_lo: bool,
            ex_hi: bool,
        },
    }

    fn op_strategy(pool_len: usize) -> impl Strategy<Value = Op> {
        let mi = 0..pool_len;
        prop_oneof![
            (mi.clone(), score_strategy()).prop_map(|(mi, score)| Op::Insert { mi, score }),
            mi.clone().prop_map(|mi| Op::Delete { mi }),
            (mi.clone(), score_strategy()).prop_map(|(mi, score)| Op::Update { mi, score }),
            (
                score_strategy(),
                score_strategy(),
                any::<bool>(),
                any::<bool>()
            )
                .prop_map(|(a, b, ex_lo, ex_hi)| {
                    let (lo, hi) = if a <= b { (a, b) } else { (b, a) };
                    Op::DelScore {
                        lo,
                        hi,
                        ex_lo,
                        ex_hi,
                    }
                }),
            (0u32..40, 0u32..40).prop_map(|(s, e)| Op::DelRank { s, e }),
            (mi.clone(), mi.clone(), any::<bool>(), any::<bool>()).prop_map(
                |(a, b, ex_lo, ex_hi)| {
                    let (lo, hi) = if a <= b { (a, b) } else { (b, a) };
                    Op::DelLex {
                        lo,
                        hi,
                        ex_lo,
                        ex_hi,
                    }
                }
            ),
        ]
    }

    fn model_config() -> ProptestConfig {
        let cases = std::env::var("ZSL_PROPTEST_CASES")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(if cfg!(miri) { 1 } else { 8 });
        ProptestConfig {
            cases,
            ..ProptestConfig::default()
        }
    }

    fn find_node(z: &Zsl, member: &[u8]) -> Option<NodePtr> {
        let mut c = z.first();
        while let Some(n) = c {
            let r = z.node_ref(n);
            if r.member == member {
                return Some(n);
            }
            c = r.next;
        }
        None
    }

    proptest! {
        #![proptest_config(model_config())]
        #[test]
        fn model_ops(ops in prop::collection::vec(op_strategy(25), 1..=2000), seed in 0..u64::MAX) {
            let pool = member_pool();
            let mut z = mk(seed);
            let mut rng = Mt19937::init_genrand64(seed ^ 0x9E37_79B9_7F4A_7C15);
            let mut model: std::collections::BTreeMap<Vec<u8>, f64> = std::collections::BTreeMap::new();
            for op in &ops {
                // Q2(c): random mark bits before every op.
                let mut c = z.first();
                while let Some(n) = c {
                    let nx = z.node_ref(n).next;
                    crate::skiplist::test_seams::set_mark_for_test(
                        n,
                        rng.genrand64_int64() >> 8,
                    );
                    c = nx;
                }
                {
                    let mut w = mint(&mut z);
                    match op {
                        Op::Insert { mi, score } => {
                            let e = &pool[*mi];
                            if model.contains_key(e) {
                                if let Some(n) = find_node(&w, e) {
                                    w.update_score(n, *score);
                                }
                                model.insert(e.clone(), *score);
                            } else {
                                w.insert(*score, e);
                                model.insert(e.clone(), *score);
                            }
                        }
                        Op::Delete { mi } => {
                            let e = &pool[*mi];
                            if let Some(n) = find_node(&w, e) {
                                w.delete(n);
                            }
                            model.remove(e);
                        }
                        Op::Update { mi, score } => {
                            let e = &pool[*mi];
                            if let Some(n) = find_node(&w, e) {
                                w.update_score(n, *score);
                                model.insert(e.clone(), *score);
                            }
                        }
                        Op::DelScore { lo, hi, ex_lo, ex_hi } => {
                            // Independent expectation: every in-range model member,
                            // so under-deletion fails (not just over-deletion).
                            let mut expect: Vec<Vec<u8>> = model
                                .iter()
                                .filter(|(_, s)| {
                                    (if *ex_lo { **s > *lo } else { **s >= *lo })
                                        && (if *ex_hi {
                                            **s < *hi
                                        } else {
                                            **s <= *hi
                                        })
                                })
                                .map(|(k, _)| k.clone())
                                .collect();
                            expect.sort();
                            let mut gone = Vec::new();
                            let n = w.delete_range_by_score(
                                &ScoreRange { min: *lo, max: *hi, minex: *ex_lo, maxex: *ex_hi },
                                &mut |e| gone.push(e.to_vec()),
                            );
                            assert_eq!(n as usize, gone.len());
                            gone.sort();
                            prop_assert!(gone == expect, "score delete exact set");
                            for g in &gone {
                                model.remove(g).expect("removed member in model");
                            }
                        }
                        Op::DelRank { s, e } => {
                            // Independent expectation from the (score, member) order,
                            // so both over- and under-deletion fail.
                            let mut ordered: Vec<(f64, Vec<u8>)> = model
                                .iter()
                                .map(|(k, v)| (*v, k.clone()))
                                .collect();
                            ordered.sort_by(|a, b| {
                                a.0.partial_cmp(&b.0).unwrap().then(a.1.cmp(&b.1))
                            });
                            // Ranks are 1-based inclusive; 0 and inverted ranges
                            // delete nothing (C `traversed <= end` with u32).
                            let (mut los, his) = (*s as usize, *e as usize);
                            if los < 1 {
                                los = 1;
                            }
                            let mut expect: Vec<Vec<u8>> = Vec::new();
                            if his >= los {
                                for (i, (_, m)) in ordered.iter().enumerate() {
                                    let rank = i + 1;
                                    if rank >= los && rank <= his {
                                        expect.push(m.clone());
                                    }
                                }
                            }
                            expect.sort();
                            let mut gone = Vec::new();
                            let n = w.delete_range_by_rank(*s, *e, &mut |m| gone.push(m.to_vec()));
                            assert_eq!(n as usize, gone.len());
                            gone.sort();
                            prop_assert!(gone == expect, "rank delete exact set");
                            for g in gone {
                                model.remove(&g).expect("removed member in model");
                            }
                        }
                        Op::DelLex { lo, hi, ex_lo, ex_hi } => {
                            let (a, b) = (&pool[*lo], &pool[*hi]);
                            // Exact-set expectation only when every member shares one
                            // score: then member order == skiplist order and the walk
                            // is level-independent. With mixed scores the C walk
                            // (member compares along the score-ordered chain) is
                            // level-dependent by design — the port matches C exactly
                            // (oracle skiplist_parity), so here only assert that
                            // every removed member was live.
                            let all_equal = {
                                let mut it = model.values();
                                match it.next() {
                                    None => true,
                                    Some(first) => it.all(|s| s == first),
                                }
                            };
                            let mut gone = Vec::new();
                            let n = w.delete_range_by_lex(
                                &LexRange {
                                    min: LexBound::Member(a),
                                    max: LexBound::Member(b),
                                    minex: *ex_lo,
                                    maxex: *ex_hi,
                                },
                                &mut |m| gone.push(m.to_vec()),
                            );
                            assert_eq!(n as usize, gone.len());
                            if all_equal {
                                // Independent expectation over the member order.
                                let mut expect: Vec<Vec<u8>> = model
                                    .keys()
                                    .filter(|k| {
                                        let c_lo = k.as_slice().cmp(a.as_slice());
                                        let c_hi = k.as_slice().cmp(b.as_slice());
                                        (if *ex_lo {
                                            c_lo == std::cmp::Ordering::Greater
                                        } else {
                                            c_lo != std::cmp::Ordering::Less
                                        }) && (if *ex_hi {
                                            c_hi == std::cmp::Ordering::Less
                                        } else {
                                            c_hi != std::cmp::Ordering::Greater
                                        })
                                    })
                                    .cloned()
                                    .collect();
                                expect.sort();
                                gone.sort();
                                prop_assert!(gone == expect, "lex delete exact set");
                            }
                            for g in gone {
                                model.remove(&g).expect("removed member in model");
                            }
                        }
                    }
                }
                let mut expect: Vec<(f64, Vec<u8>)> =
                    model.iter().map(|(k, v)| (*v, k.clone())).collect();
                expect.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap().then(a.1.cmp(&b.1)));
                check_model(&z, &expect);
            }
            z.free_all();
        }
    }
}
