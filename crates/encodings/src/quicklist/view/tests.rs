//! Unit tests of the spine-view protocol (ADR-0008): unshare, rebase, release and the view
//! pre-image, all single-threaded (they also run under Miri). The C-oracle differential with
//! random views is in crates/encodings-oracle/tests/quicklist_oracle.rs.
use super::*;
use std::collections::VecDeque;

thread_local! {
    static PANIC_IN_PUSH: Cell<bool> = const { Cell::new(false) };
}

/// Called by `push_orphan` (test builds) while it holds the orphan: panics when a test asked.
pub(super) fn inject_push_panic() {
    if PANIC_IN_PUSH.with(Cell::get) {
        panic!("injected panic in push_orphan");
    }
}

type Snap = (Container, NodeEncoding, usize, usize, Vec<u8>);

fn snap_live(ql: &Quicklist) -> Vec<Snap> {
    ql.nodes()
        .map(|n| {
            (
                n.container(),
                n.encoding(),
                n.count(),
                n.sz(),
                n.stored().to_vec(),
            )
        })
        .collect()
}

fn snap_spine(v: &ViewSlot) -> Vec<Snap> {
    // SAFETY: every test finishes the slot only after it has read the spine.
    unsafe { v.nodes() }
        .map(|n| {
            (
                n.container(),
                n.encoding(),
                n.count(),
                n.sz(),
                n.stored().to_vec(),
            )
        })
        .collect()
}

fn vb(v: lp::Value<'_>) -> Vec<u8> {
    match v {
        lp::Value::Int(i) => i.to_string().into_bytes(),
        lp::Value::Str(s) => s.to_vec(),
    }
}

fn contents(ql: &Quicklist) -> Vec<Vec<u8>> {
    let mut scratch = Scratch::new();
    let mut it = ql.frozen_iter(Direction::StartHead, &mut scratch);
    let mut out = vec![];
    while let Some(v) = it.next() {
        out.push(vb(v));
    }
    out
}

fn compressible(seed: usize, len: usize) -> Vec<u8> {
    let mut v = format!("value-{seed:06}-").into_bytes();
    while v.len() < len {
        v.extend_from_slice(b"abcabcabcabc");
    }
    v.truncate(len);
    v
}

/// An attached view: the spine, its tag and the pre-image.
struct Attached {
    slot: ViewSlot,
    pre: Vec<Snap>,
}

fn attach(ql: &mut Quicklist) -> Attached {
    let slot = ViewSlot::open(ql.view_spine());
    ql.set_view_tag(slot.tag());
    assert!(ql.ensure_marked());
    let pre = snap_live(ql);
    assert_eq!(snap_spine(&slot), pre);
    Attached { slot, pre }
}

/// The I1/I3 address rule: every entry of the view is a live node's entry or an orphan the slot
/// holds, and every orphan is an entry of the view. It reads no entry bytes, so it is safe to run
/// when a bug has freed one: an assertion, not a crash.
fn check_addrs(a: &Attached, live: Option<&Quicklist>) {
    let orphans = a.slot.orphan_addrs();
    let live_addrs = live.map(|l| l.entry_addrs()).unwrap_or_default();
    let spine_addrs = a.slot.spine().entry_addrs();
    for e in &spine_addrs {
        assert!(
            live_addrs.contains(e) || orphans.contains(e),
            "a view entry is neither live nor an orphan (freed or copied)"
        );
    }
    for o in &orphans {
        assert!(
            spine_addrs.contains(o),
            "an orphan the view does not reference"
        );
    }
    let mut sorted = orphans.clone();
    sorted.sort_unstable();
    sorted.dedup();
    assert_eq!(sorted.len(), orphans.len(), "an orphan pushed twice");
}

/// Checks the address rule, then the view against its pre-image, then finishes the slot and
/// frees its orphans. `live` is the live list if it still exists.
fn finish(a: Attached, live: Option<&Quicklist>) -> usize {
    check_addrs(&a, live);
    assert!(
        snap_spine(&a.slot) == a.pre,
        "the view is not the pre-image"
    );
    let orphans = a.slot.orphan_addrs();
    let done = a.slot.finish();
    assert_eq!(done.len(), orphans.len());
    let n = done.len();
    drop(done);
    n
}

fn build(fill: i32, depth: i32, n: usize, len: usize) -> Quicklist {
    let mut ql = Quicklist::new(fill, depth);
    for i in 0..n {
        ql.push_tail(&compressible(i, len)).unwrap();
    }
    ql
}

#[test]
fn the_tag_packs_an_epoch_a_generation_and_a_slot() {
    assert_eq!(view_tag(1, 0, 0), 1 << 32);
    let t = view_tag(7, 3, 41);
    assert_eq!(
        (tag_epoch(t), tag_generation(t), tag_slot(t)),
        (7, 3, Some(41))
    );
    assert_eq!((tag_epoch(0), tag_slot(0)), (0, None));
    let (a, b) = (new_epoch(), new_epoch());
    assert!(a != 0 && b > a);
}

#[test]
fn a_spine_is_the_list_as_copied_and_ensure_marked_walks_once_per_epoch() {
    let mut ql = build(-2, 0, 100, 300);
    assert!(ql.node_count() > 3);
    let spine = ql.view_spine();
    assert_eq!(spine.node_count(), ql.node_count());
    assert_eq!(spine.count(), ql.count());
    let slot = ViewSlot::open(spine);
    let tag = slot.tag();
    ql.set_view_tag(tag);
    assert_eq!(ql.view_tag(), tag);
    assert_eq!(ql.shared_node_count(), 0);
    assert!(ql.ensure_marked());
    assert_eq!(ql.shared_node_count(), ql.node_count());
    assert!(!ql.ensure_marked(), "marked again for the same epoch");
    let a = Attached {
        pre: snap_live(&ql),
        slot,
    };
    finish(a, Some(&ql));
    // a done slot is not live: a stale tag marks nothing
    ql.ensure_marked();
    assert!(!ql.ensure_marked());
    ql.check_invariants();
}

#[test]
fn a_write_to_a_shared_leaf_copies_it_once_and_orphans_the_original() {
    let mut ql = build(-2, 0, 100, 300);
    let nodes = ql.node_count();
    let a = attach(&mut ql);
    let before = ql.entry_addrs();
    ql.push_tail(b"tail").unwrap();
    let after = ql.entry_addrs();
    assert_eq!(a.slot.orphan_addrs(), vec![before[nodes - 1]]);
    assert_ne!(after[nodes - 1], before[nodes - 1]);
    assert_eq!(&after[..nodes - 1], &before[..nodes - 1]);
    assert_eq!(ql.shared_node_count(), nodes - 1);
    ql.push_tail(b"tail2").unwrap();
    assert_eq!(
        a.slot.orphan_addrs().len(),
        1,
        "a private leaf is written in place"
    );
    ql.push_head(b"head").unwrap();
    assert_eq!(a.slot.orphan_addrs().len(), 2);
    ql.check_invariants();
    let stats = orphan_stats();
    assert_eq!(finish(a, Some(&ql)), 2);
    assert_eq!(orphan_stats().1, stats.1 + 2);
    assert_eq!(ql.alloc_bytes(), ql.recount_alloc_bytes());
}

#[test]
fn pops_and_iterator_edits_rebase_their_interior_pointers() {
    for depth in [0, 1] {
        let mut ql = build(-2, depth, 60, 200);
        let mut model: VecDeque<Vec<u8>> = contents(&ql).into();
        let a = attach(&mut ql);
        // pop_with: the value is read from the shared leaf, then deleted from the copy
        let got = ql.pop_with(End::Head, vb).unwrap();
        assert_eq!(Some(got), model.pop_front());
        let got = ql.pop_with(End::Tail, vb).unwrap();
        assert_eq!(Some(got), model.pop_back());
        // rotate
        ql.rotate();
        let t = model.pop_back().unwrap();
        model.push_front(t);
        // iterator delete, insert and replace in shared interior leaves
        let mut it = ql.iter(Direction::StartHead);
        let mut i = 0usize;
        let mut out = VecDeque::new();
        while let Some(v) = it.next() {
            let bytes = vb(v);
            if i % 5 == 2 {
                it.del_current();
            } else {
                out.push_back(bytes);
            }
            i += 1;
        }
        drop(it);
        model = out;
        assert_eq!(contents(&ql), Vec::from(model.clone()));
        for (idx, op) in [(3i64, 0), (10, 1), (-4, 2), (0, 0)] {
            let mut it = ql.iter_entry_at_idx(idx).unwrap();
            let k = if idx < 0 {
                (model.len() as i64 + idx) as usize
            } else {
                idx as usize
            };
            match op {
                0 => {
                    it.insert_after_current(b"after").unwrap();
                    model.insert(k + 1, b"after".to_vec());
                }
                1 => {
                    it.insert_before_current(b"before").unwrap();
                    model.insert(k, b"before".to_vec());
                }
                _ => {
                    it.replace_current(&compressible(9, 900)).unwrap();
                    model[k] = compressible(9, 900);
                }
            }
        }
        assert_eq!(contents(&ql), Vec::from(model));
        ql.check_invariants();
        finish(a, Some(&ql));
    }
}

#[test]
fn insert_and_replace_into_a_still_shared_leaf_rebase_their_pointer() {
    // Each operation runs on a fresh view of a list whose leaves are ALL still shared, so the
    // interior pointer of the iterator is rebased by the very first write (the delete loop of
    // the test above unshares every leaf before it gets to insert and replace).
    for depth in [0, 1] {
        for op in 0..3 {
            for idx in [0i64, 1, 11, 29, 58, 59] {
                let mut ql = build(-2, depth, 60, 200);
                let mut model: VecDeque<Vec<u8>> = contents(&ql).into();
                let a = attach(&mut ql);
                let mut it = ql.iter_entry_at_idx(idx).unwrap();
                let k = idx as usize;
                match op {
                    0 => {
                        it.insert_after_current(b"after").unwrap();
                        model.insert(k + 1, b"after".to_vec());
                    }
                    1 => {
                        it.insert_before_current(b"before").unwrap();
                        model.insert(k, b"before".to_vec());
                    }
                    _ => {
                        it.replace_current(b"replaced").unwrap();
                        model[k] = b"replaced".to_vec();
                    }
                }
                drop(it);
                assert_eq!(contents(&ql), Vec::from(model), "op {op} idx {idx}");
                assert!(a.slot.orphan_count() >= 1, "op {op} idx {idx}: no copy");
                ql.check_invariants();
                finish(a, Some(&ql));
            }
        }
    }
}

#[test]
fn plain_and_lzf_entries_are_released_never_copied() {
    let mut ql = Quicklist::new(-2, 1);
    for i in 0..30 {
        ql.push_tail(&compressible(i, 1500)).unwrap();
        if i % 7 == 3 {
            ql.push_tail(&compressible(i, 9000)).unwrap(); // above 8 KiB: a plain node
        }
    }
    let plain = ql
        .nodes()
        .filter(|n| n.container() == Container::Plain)
        .count();
    let lzf = ql
        .nodes()
        .filter(|n| n.encoding() == NodeEncoding::Lzf)
        .count();
    assert!(plain >= 3 && lzf >= 3, "plain {plain}, lzf {lzf}");
    let a = attach(&mut ql);
    check_addrs(&a, Some(&ql));
    // decompress every interior node and recompress it (an Iter walk)
    let mut it = ql.iter(Direction::StartHead);
    while it.next().is_some() {}
    drop(it);
    // replace and delete plain elements
    let idx = (0..ql.count() as i64)
        .find(|&i| {
            let mut s = Scratch::new();
            ql.frozen_get(i, &mut s)
                .is_some_and(|v| vb(v).len() == 9000)
        })
        .unwrap();
    ql.replace_at_index(idx, &compressible(1, 9500)).unwrap();
    ql.del_range(idx, 1);
    assert!(a.slot.orphan_addrs().len() >= plain.min(2) + lzf.min(2));
    ql.check_invariants();
    finish(a, Some(&ql));
    assert_eq!(ql.alloc_bytes(), ql.recount_alloc_bytes());
}

#[test]
fn dropping_a_list_with_a_view_orphans_its_entries_even_if_unmarked() {
    let ql = build(-2, 1, 50, 400);
    let slot = ViewSlot::open(ql.view_spine());
    let pre = snap_live(&ql);
    ql.set_view_tag(slot.tag()); // not marked: the Drop backstop marks
    let nodes = ql.node_count();
    let s0 = orphan_stats();
    drop(ql);
    assert_eq!(slot.orphan_addrs().len(), nodes);
    finish(Attached { slot, pre }, None);
    let s1 = orphan_stats();
    assert_eq!((s1.0 - s0.0, s1.1 - s0.1), (nodes, nodes));
}

#[test]
fn a_stale_tag_is_ignored_and_writes_happen_in_place() {
    let mut ql = build(-2, 0, 20, 300);
    let a = attach(&mut ql);
    finish(a, Some(&ql));
    let s0 = orphan_stats();
    ql.push_tail(b"x").unwrap();
    ql.push_head(b"y").unwrap();
    while ql.pop(End::Head).is_some() {}
    assert_eq!(orphan_stats(), s0, "no orphans for a done slot");
    assert_eq!(ql.alloc_bytes(), ql.recount_alloc_bytes());
}

/// Stores `tag` in the list without any of the checks of `set_view_tag` (a forged or foreign
/// tag, which the checked API refuses).
fn force_tag(ql: &Quicklist, tag: u64) {
    // SAFETY: the header is live; the tag is atomic.
    unsafe { (*ql.hp()).view.store(tag, Ordering::Release) }
}

#[test]
fn two_owners_whose_slot_indices_collide_never_cross_deliver() {
    let mut collided = false;
    // Other tests run in this process and may take the freed index; retry until it is reused.
    for _ in 0..500 {
        // owner A: attaches to `la`, finishes (its index goes back to the registry)
        let mut la = build(-2, 0, 30, 300);
        let a = attach(&mut la);
        let (ta, ia) = (a.slot.tag(), tag_slot(a.slot.tag()).unwrap());
        finish(a, Some(&la));
        // owner B: a different snapshot owner with its own list; may reuse A's index
        let mut lb = build(-2, 0, 30, 300);
        let b = attach(&mut lb);
        if tag_slot(b.slot.tag()) != Some(ia) {
            finish(b, Some(&lb));
            continue;
        }
        collided = true;
        let tb = b.slot.tag();
        assert_ne!(tag_epoch(ta), tag_epoch(tb), "epochs are unique");
        assert!(
            !tag_is_live(ta),
            "A's tag is stale even though its index is B's"
        );
        assert!(tag_is_live(tb));
        // A's stale list: its writes happen in place and deliver nothing to B's slot
        let s0 = orphan_stats();
        assert!(!la.ensure_marked());
        la.push_tail(b"x").unwrap();
        la.push_head(b"y").unwrap();
        while la.pop(End::Head).is_some() {}
        assert_eq!(orphan_stats(), s0, "an orphan was created for a stale tag");
        assert_eq!(
            b.slot.orphan_count(),
            0,
            "A's orphans crossed into B's slot"
        );
        // a forged tag: A's epoch with B's index and generation
        let lf = build(-2, 0, 30, 300);
        force_tag(&lf, view_tag(tag_epoch(ta), tag_generation(tb), ia));
        let mut lf = lf;
        assert!(!lf.ensure_marked());
        lf.push_tail(b"x").unwrap();
        assert_eq!(b.slot.orphan_count(), 0, "a forged tag delivered to B");
        // B's own list still gets its orphans
        lb.push_tail(b"z").unwrap();
        assert_eq!(b.slot.orphan_count(), 1);
        finish(b, Some(&lb));
        break;
    }
    assert!(collided, "the registry never reused an index in 500 tries");
}

/// Attaches a view WITHOUT calling `ensure_marked`: the mutators must mark the list themselves.
fn attach_unmarked(ql: &Quicklist) -> Attached {
    let slot = ViewSlot::open(ql.view_spine());
    ql.set_view_tag(slot.tag());
    assert_eq!(ql.shared_node_count(), 0);
    let pre = snap_live(ql);
    Attached { slot, pre }
}

#[test]
fn every_mutator_marks_an_unmarked_list_before_its_first_write() {
    type Mutate = fn(&mut Quicklist);
    let cases: [(&str, Mutate); 8] = [
        ("push_tail", |q| {
            q.push_tail(b"t").unwrap();
        }),
        ("push_head", |q| {
            q.push_head(b"h").unwrap();
        }),
        ("pop_with", |q| {
            q.pop_with(End::Tail, |_| ());
        }),
        ("rotate", |q| q.rotate()),
        ("del_range", |q| {
            q.del_range(3, 40);
        }),
        ("replace_at_index", |q| {
            q.replace_at_index(7, b"replaced").unwrap();
        }),
        ("iter_edit", |q| {
            let mut it = q.iter_entry_at_idx(5).unwrap();
            it.insert_after_current(b"ins").unwrap();
        }),
        ("append_plain_node", |q| {
            q.append_plain_node(vec![7u8; 9000].into_boxed_slice())
                .unwrap();
        }),
    ];
    for (name, mutate) in cases {
        let mut ql = build(-2, 0, 100, 300);
        let a = attach_unmarked(&ql);
        mutate(&mut ql);
        check_addrs(&a, Some(&ql));
        assert!(
            snap_spine(&a.slot) == a.pre,
            "{name}: the view changed (written before it was marked)"
        );
        assert!(
            a.slot.orphan_count() > 0 || name.starts_with("append"),
            "{name}: nothing was orphaned"
        );
        ql.check_invariants();
        finish(a, Some(&ql));
    }
}

#[test]
fn into_single_listpack_marks_an_unmarked_list_and_hands_out_a_private_copy() {
    let ql = build(-2, 0, 5, 100);
    assert_eq!(ql.node_count(), 1);
    let a = attach_unmarked(&ql);
    let live = ql.entry_addrs();
    let zl = match ql.into_single_listpack() {
        Ok(zl) => zl,
        Err(_) => panic!("one packed node"),
    };
    assert_ne!(zl.addr(), live[0], "the caller got the shared leaf");
    assert!(snap_spine(&a.slot) == a.pre, "the view changed");
    // SAFETY: `zl` is a listpack that we own; writing it must not touch the view.
    unsafe {
        let mut zl = zl;
        zl = lp::lp_append(zl, b"more");
        lp::lp_free(zl);
    }
    assert!(snap_spine(&a.slot) == a.pre, "the view changed");
    assert_eq!(a.slot.orphan_addrs(), live);
    finish(a, None);
}

#[test]
fn a_tag_stored_before_its_slot_exists_does_not_record_the_epoch_as_done() {
    let mut ql = build(-2, 0, 20, 300);
    // The tag of a slot that is not open yet: an epoch nobody has opened.
    let future = view_tag(new_epoch(), 0, 3);
    force_tag(&ql, future);
    assert!(!ql.ensure_marked());
    // SAFETY: the header is live.
    assert_eq!(
        unsafe { (*ql.hp()).marked_epoch },
        0,
        "the epoch was recorded for a view that was not registered"
    );
    assert_eq!(ql.view_tag(), 0, "a tag that is not live is cleared");
    // a real attach afterwards marks the list
    let a = attach(&mut ql);
    assert_eq!(ql.shared_node_count(), ql.node_count());
    ql.push_tail(b"x").unwrap();
    check_addrs(&a, Some(&ql));
    assert!(snap_spine(&a.slot) == a.pre);
    finish(a, Some(&ql));
}

#[test]
#[should_panic(expected = "already has a live view")]
fn set_view_tag_refuses_to_overwrite_a_live_tag() {
    let ql = build(-2, 0, 20, 300);
    let a = ViewSlot::open(ql.view_spine());
    let b = ViewSlot::open(ql.view_spine());
    ql.set_view_tag(a.tag());
    ql.set_view_tag(a.tag()); // the same tag again is fine
    ql.set_view_tag(b.tag()); // a second live view: refused
}

#[test]
#[should_panic(expected = "slot of the tag is not open")]
fn set_view_tag_refuses_a_tag_whose_slot_is_not_open() {
    let ql = build(-2, 0, 20, 300);
    ql.set_view_tag(view_tag(new_epoch(), 0, 5));
}

#[test]
fn set_view_tag_replaces_a_tag_that_is_no_longer_live() {
    let mut ql = build(-2, 0, 20, 300);
    let a = attach(&mut ql);
    let old = a.slot.tag();
    finish(a, Some(&ql));
    let b = attach(&mut ql);
    assert_ne!(ql.view_tag(), old);
    finish(b, Some(&ql));
}

#[test]
fn the_first_write_after_a_view_ends_clears_the_stale_tag() {
    let mut ql = build(-2, 0, 40, 300);
    let a = attach(&mut ql);
    let tag = a.slot.tag();
    finish(a, Some(&ql));
    assert_eq!(
        ql.view_tag(),
        tag,
        "the tag stays until a write sees it is stale"
    );
    ql.push_tail(b"x").unwrap();
    assert_eq!(
        ql.view_tag(),
        0,
        "a stale tag is dropped at the first write"
    );
    // later writes and deletes of leaves that still carry B_SHARED take no registry lock and
    // create no orphans
    let s0 = orphan_stats();
    while ql.pop(End::Head).is_some() {}
    assert_eq!(orphan_stats(), s0);
}

#[test]
fn deleting_the_last_entry_of_a_shared_leaf_orphans_it_without_copying_it() {
    let mut ql = Quicklist::new(1, 0); // one entry per node
    for i in 0..6 {
        ql.push_tail(&compressible(i, 200)).unwrap();
    }
    assert_eq!(ql.node_count(), 6);
    let a = attach(&mut ql);
    let copies = entry::unshare_copies();
    let freed = orphan_stats().1;
    assert!(ql.pop_with(End::Head, vb).is_some());
    assert!(ql.pop_with(End::Tail, vb).is_some());
    assert_eq!(
        entry::unshare_copies(),
        copies,
        "a leaf that is going away was copied"
    );
    assert_eq!(
        orphan_stats().1,
        freed,
        "something was freed under the view"
    );
    assert_eq!(a.slot.orphan_count(), 2);
    ql.check_invariants();
    finish(a, Some(&ql));
}

#[test]
fn merging_two_shared_leaves_copies_only_the_one_it_keeps() {
    let mut ql = build(-2, 0, 150, 200);
    assert!(ql.node_count() >= 3);
    let a = attach(&mut ql);
    let count = ql.count();
    let nodes = ql.node_count();
    let copies = entry::unshare_copies();
    // SAFETY: the list is live and owned by this test; the first two nodes are adjacent,
    // raw and packed.
    let keep = unsafe {
        let h = ql.hp();
        let first = (*h).head;
        listpack_merge(h, first, (*first).next)
    };
    assert!(!keep.is_null());
    assert_eq!(
        entry::unshare_copies() - copies,
        1,
        "the smaller leaf was copied too"
    );
    assert_eq!(ql.node_count(), nodes - 1);
    assert_eq!(ql.count(), count);
    assert_eq!(
        a.slot.orphan_count(),
        2,
        "both original leaves go to the view"
    );
    ql.check_invariants();
    assert_eq!(ql.alloc_bytes(), ql.recount_alloc_bytes());
    finish(a, Some(&ql));
}

#[test]
#[should_panic(expected = "duplicate location in the rebase list")]
fn a_duplicate_rebase_location_is_refused() {
    let mut ql = build(-2, 0, 20, 300);
    let _a = attach(&mut ql);
    // SAFETY: a live, marked list; the locations are valid, and the duplicate must be refused
    // before any rebase happens.
    unsafe {
        let h = ql.hp();
        let n = (*h).head;
        let mut p = (*n).entry.lp_seek(0);
        let loc: *mut *mut u8 = &mut p;
        unshare(h, n, &mut [loc, loc]);
    }
}

#[cfg(not(miri))] // the panic leaks one orphan on purpose, which Miri reports
#[test]
fn a_panicking_push_never_frees_an_orphan_under_a_view() {
    let mut ql = build(-2, 0, 20, 300);
    let a = attach(&mut ql);
    let freed = orphan_stats().1;
    PANIC_IN_PUSH.with(|f| f.set(true));
    let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        ql.push_tail(b"x").unwrap();
    }));
    PANIC_IN_PUSH.with(|f| f.set(false));
    assert!(r.is_err(), "the injected panic did not happen");
    assert_eq!(
        orphan_stats().1,
        freed,
        "the unwind freed an orphan under the view"
    );
    // The orphan is leaked, not freed: the view still reads its pre-image (the registry lock
    // was poisoned by the panic and is recovered).
    assert!(snap_spine(&a.slot) == a.pre, "the view changed");
    drop(a.slot.finish());
    drop(ql);
}

#[test]
fn dup_does_not_copy_the_shared_bit_and_into_single_listpack_copies_a_shared_leaf() {
    let mut ql = build(-2, 0, 5, 100);
    assert_eq!(ql.node_count(), 1);
    let a = attach(&mut ql);
    assert_eq!(ql.dup().shared_node_count(), 0);
    let live = ql.entry_addrs();
    let zl = match ql.into_single_listpack() {
        Ok(zl) => zl,
        Err(_) => panic!("one packed node"),
    };
    assert_ne!(zl.addr(), live[0], "the caller must get a private copy");
    // SAFETY: `zl` is a listpack that we own.
    unsafe {
        assert_eq!(lp::lp_length(zl), 5);
        lp::lp_free(zl);
    }
    assert_eq!(a.slot.orphan_addrs(), live);
    finish(a, None);
}

// ----------------------------------------------------------------------- random model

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

fn value(r: &mut Rng) -> Vec<u8> {
    match r.below(10) {
        0 => (r.next() as i64 >> (r.below(60))).to_string().into_bytes(),
        1 | 2 => compressible(r.below(100), 1 + r.below(40)),
        3..=7 => compressible(r.below(1000), 100 + r.below(1400)),
        8 => compressible(r.below(1000), 3000 + r.below(2000)),
        _ => compressible(r.below(1000), 8300 + r.below(1000)), // plain at fill -2
    }
}

fn idx(r: &mut Rng, n: usize) -> i64 {
    r.below(n) as i64
}

/// One random run: operations against a `VecDeque` model, with up to two views attached at
/// random steps and finished at random later steps (possibly after the live list is gone).
fn run_seed(seed: u64, steps: usize) {
    let mut r = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let fill = [-2, -5, 3, -1][r.below(4)];
    let depth = r.below(2) as i32;
    let mut ql = Quicklist::new(fill, depth);
    let mut model: VecDeque<Vec<u8>> = VecDeque::new();
    let s0 = orphan_stats();
    let mut views: Vec<(usize, Attached)> = vec![]; // (finish step, view)
    let attach_at = [r.below(steps), r.below(steps)];
    for step in 0..steps {
        // One view at a time per list (a snapshot at a time): a second attach only after the
        // first is finished, as the keyspace does.
        if attach_at.contains(&step) && views.is_empty() {
            let finish_at = step + r.below(steps - step + 1);
            views.push((finish_at, attach(&mut ql)));
        }
        let n = model.len();
        match r.below(14) {
            0..=3 => {
                let v = value(&mut r);
                ql.push_tail(&v).unwrap();
                model.push_back(v);
            }
            4 | 5 => {
                let v = value(&mut r);
                ql.push_head(&v).unwrap();
                model.push_front(v);
            }
            6 => {
                let end = if r.below(2) == 0 {
                    End::Head
                } else {
                    End::Tail
                };
                let got = ql.pop_with(end, vb);
                let want = if end == End::Head {
                    model.pop_front()
                } else {
                    model.pop_back()
                };
                assert_eq!(got, want);
            }
            7 if n > 0 => {
                let i = idx(&mut r, n);
                let v = value(&mut r);
                let mut it = ql.iter_entry_at_idx(i).unwrap();
                if r.below(2) == 0 {
                    it.insert_after_current(&v).unwrap();
                    model.insert(i as usize + 1, v);
                } else {
                    it.insert_before_current(&v).unwrap();
                    model.insert(i as usize, v);
                }
            }
            8 if n > 0 => {
                let i = idx(&mut r, n);
                let v = value(&mut r);
                assert!(ql.replace_at_index(i, &v).unwrap());
                model[i as usize] = v;
            }
            9 if n > 0 => {
                let i = idx(&mut r, n);
                let mut it = ql.iter_entry_at_idx(i).unwrap();
                it.del_current();
                model.remove(i as usize);
            }
            10 if n > 0 => {
                let i = idx(&mut r, n);
                let c = 1 + r.below(6);
                ql.del_range(i, c as i64);
                for _ in 0..c.min(n - i as usize) {
                    model.remove(i as usize);
                }
            }
            11 if n > 1 => {
                ql.rotate();
                let t = model.pop_back().unwrap();
                model.push_front(t);
            }
            12 => {
                // delete every k-th entry through an iterator, from either end
                let k = 2 + r.below(4);
                let head = r.below(2) == 0;
                let mut it = ql.iter(if head {
                    Direction::StartHead
                } else {
                    Direction::StartTail
                });
                let (mut i, mut kept) = (0usize, vec![]);
                while let Some(v) = it.next() {
                    if i % k == 0 {
                        it.del_current();
                    } else {
                        kept.push(vb(v));
                    }
                    i += 1;
                }
                drop(it);
                if head {
                    model = kept.into();
                } else {
                    kept.reverse();
                    model = kept.into();
                }
            }
            _ => {
                let v = value(&mut r);
                ql.push_tail(&v).unwrap();
                model.push_back(v);
            }
        }
        ql.check_invariants();
        assert_eq!(
            contents(&ql),
            Vec::from(model.clone()),
            "seed {seed} step {step}"
        );
        for (_, v) in &views {
            check_addrs(v, Some(&ql));
        }
        // finish due views (the live list may be dropped first at the last step)
        let mut i = 0;
        while i < views.len() {
            if views[i].0 <= step {
                let (_, v) = views.remove(i);
                finish(v, Some(&ql));
            } else {
                i += 1;
            }
        }
        if step + 1 == steps && !views.is_empty() && r.below(2) == 0 {
            // drop the live list, then finish the views from their pre-image
            let mut pending = std::mem::take(&mut views);
            // the Drop of a marked list orphans every shared entry
            ql.ensure_marked();
            drop(std::mem::take(&mut ql));
            for (_, v) in pending.drain(..) {
                finish(v, None);
            }
            let s1 = orphan_stats();
            assert_eq!(
                s1.0 - s0.0,
                s1.1 - s0.1,
                "orphans created != freed (seed {seed})"
            );
            return;
        }
    }
    for (_, v) in views {
        finish(v, Some(&ql));
    }
    drop(ql);
    let s1 = orphan_stats();
    assert_eq!(
        s1.0 - s0.0,
        s1.1 - s0.1,
        "orphans created != freed (seed {seed})"
    );
}

#[test]
fn views_attached_at_random_points_keep_their_pre_image_over_64_seeds() {
    let steps = if cfg!(miri) { 40 } else { 160 };
    for seed in 0..64 {
        run_seed(seed, steps);
    }
}
