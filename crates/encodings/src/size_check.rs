//! Test-only global allocator that checks Layout sizes. It wraps `AccountedAllocator`, records
//! the Layout size every live pointer was allocated (or last reallocated) with, and aborts
//! the process when a `dealloc`/`realloc` passes a different size. A fixed-size table behind a
//! spin lock is used because the allocator must not allocate.
use alloc_acct::AccountedAllocator;
use std::alloc::{GlobalAlloc, Layout};
use std::cell::UnsafeCell;
use std::io::Write;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

const CAP: usize = 1 << 20; // live pointers; open addressing, linear probing
const EMPTY: usize = 0;

struct Table {
    lock: AtomicBool,
    slots: UnsafeCell<[(usize, usize); CAP]>,
}
// SAFETY: every access to `slots` happens with `lock` held.
unsafe impl Sync for Table {}
static TABLE: Table = Table {
    lock: AtomicBool::new(false),
    slots: UnsafeCell::new([(EMPTY, 0); CAP]),
};

pub static CHECKS: AtomicUsize = AtomicUsize::new(0);
pub static MISMATCHES: AtomicUsize = AtomicUsize::new(0);

fn home(ptr: usize) -> usize {
    (ptr >> 3).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 20 & (CAP - 1)
}

fn with_table<R>(f: impl FnOnce(&mut [(usize, usize); CAP]) -> R) -> R {
    while TABLE
        .lock
        .compare_exchange_weak(false, true, Ordering::Acquire, Ordering::Relaxed)
        .is_err()
    {
        std::hint::spin_loop();
    }
    // SAFETY: the lock is held.
    let r = f(unsafe { &mut *TABLE.slots.get() });
    TABLE.lock.store(false, Ordering::Release);
    r
}

fn record(ptr: *mut u8, size: usize) {
    with_table(|t| {
        let mut i = home(ptr as usize);
        loop {
            if t[i].0 == EMPTY || t[i].0 == ptr as usize {
                t[i] = (ptr as usize, size);
                return;
            }
            i = (i + 1) & (CAP - 1);
        }
    });
}

/// Removes `ptr` and returns its recorded size (backward-shift deletion keeps probing valid).
fn take(ptr: *mut u8) -> Option<usize> {
    with_table(|t| {
        let mut i = home(ptr as usize);
        loop {
            if t[i].0 == EMPTY {
                return None;
            }
            if t[i].0 == ptr as usize {
                break;
            }
            i = (i + 1) & (CAP - 1);
        }
        let size = t[i].1;
        let mut j = i;
        loop {
            j = (j + 1) & (CAP - 1);
            if t[j].0 == EMPTY {
                break;
            }
            let h = home(t[j].0);
            // Move t[j] into the hole at i unless its home lies cyclically in (i, j].
            let stays = if i <= j {
                i < h && h <= j
            } else {
                i < h || h <= j
            };
            if !stays {
                t[i] = t[j];
                i = j;
            }
        }
        t[i] = (EMPTY, 0);
        Some(size)
    })
}

fn check(ptr: *mut u8, passed: usize, what: &str) {
    CHECKS.fetch_add(1, Ordering::Relaxed);
    match take(ptr) {
        Some(rec) if rec == passed => {}
        other => {
            MISMATCHES.fetch_add(1, Ordering::Relaxed);
            let _ = writeln!(
                std::io::stderr(),
                "size-check: {what} of {ptr:p} passed size {passed}, allocated with {other:?}"
            );
            std::process::abort();
        }
    }
}

pub struct CheckingAllocator;

// SAFETY: forwards to AccountedAllocator with unchanged arguments; bookkeeping is lock-protected
// and does not allocate.
unsafe impl GlobalAlloc for CheckingAllocator {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        // SAFETY: forwarded unchanged.
        let p = unsafe { AccountedAllocator.alloc(l) };
        if !p.is_null() {
            record(p, l.size());
        }
        p
    }
    unsafe fn alloc_zeroed(&self, l: Layout) -> *mut u8 {
        // SAFETY: forwarded unchanged.
        let p = unsafe { AccountedAllocator.alloc_zeroed(l) };
        if !p.is_null() {
            record(p, l.size());
        }
        p
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        check(p, l.size(), "dealloc");
        // SAFETY: forwarded unchanged.
        unsafe { AccountedAllocator.dealloc(p, l) }
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, new_size: usize) -> *mut u8 {
        check(p, l.size(), "realloc");
        // SAFETY: forwarded unchanged.
        let q = unsafe { AccountedAllocator.realloc(p, l, new_size) };
        if q.is_null() {
            record(p, l.size()); // the old block is still live
        } else {
            record(q, new_size);
        }
        q
    }
}

#[global_allocator]
static CHECKED: CheckingAllocator = CheckingAllocator;

/// Grows a listpack past 4 MiB and back down (and frees it) under the checking allocator,
/// repeatedly; every Layout is verified by the allocator, and the accounting slot must net out.
#[test]
fn large_listpack_grow_shrink_free_keeps_layouts_and_accounting_exact() {
    use crate::listpack::*;
    const SLOT: usize = 11;
    alloc_acct::set_thread_slot(SLOT);
    let checks0 = CHECKS.load(Ordering::Relaxed);
    let before = alloc_acct::slot_bytes(SLOT);
    for _ in 0..3 {
        let entry = vec![b'x'; 20_000];
        // SAFETY: lp is a live listpack owned by this test; every call gets the latest pointer.
        unsafe {
            let mut lp = lp_new(0);
            for _ in 0..230 {
                lp = lp_append(lp, &entry); // ~4.6 MB
            }
            assert!(lp_bytes(lp) > 4 << 20);
            let mut small = lp_new(0);
            for i in 0..50_000i64 {
                small = lp_append_integer(small, i);
            }
            lp_free(small);
            while lp_length(lp) > 10 {
                lp = lp_delete_range(lp, 0, 7); // shrink in steps through every size class
            }
            lp = lp_shrink_to_fit(lp);
            for _ in 0..100 {
                lp = lp_append(lp, &entry);
            }
            lp_free(lp);
        }
    }
    assert!(CHECKS.load(Ordering::Relaxed) > checks0 + 100);
    assert_eq!(MISMATCHES.load(Ordering::Relaxed), 0);
    assert_eq!(alloc_acct::slot_bytes(SLOT), before, "accounting drift");
}

/// A quicklist with plain nodes from 100 KiB to 3 MiB (jemalloc and mimalloc size classes
/// differ a lot up there), interior LZF nodes, replaces, deletes and a dup, under the
/// Layout-size-checking allocator: every dealloc/realloc is verified, and the list's own O(1)
/// byte counter has to track the allocator's accounting slot exactly.
#[test]
fn big_quicklist_nodes_keep_layouts_and_accounting_exact() {
    use crate::quicklist::*;
    const SLOT: usize = 12;
    alloc_acct::set_thread_slot(SLOT);
    let checks0 = CHECKS.load(Ordering::Relaxed);
    let mk = |len: usize, salt: u8| -> Vec<u8> {
        (0..len)
            .map(|i| b'a' + ((i / 7 + salt as usize) % 5) as u8)
            .collect()
    };
    let big: Vec<Vec<u8>> = [
        100_000usize,
        600_000,
        1_000_000,
        1_500_000,
        3_000_000,
        700_000,
    ]
    .iter()
    .enumerate()
    .map(|(i, n)| mk(*n, i as u8))
    .collect();
    let before = alloc_acct::slot_bytes(SLOT); // with the test's own buffers alive
    for depth in [0, 1, 2] {
        let base = alloc_acct::slot_bytes(SLOT);
        let mut ql = Quicklist::new(-2, depth);
        for round in 0..3 {
            for (i, v) in big.iter().enumerate() {
                ql.push_tail(v).unwrap();
                ql.push_tail(b"small element").unwrap();
                if i % 2 == 0 {
                    ql.push_head(v).unwrap();
                }
                assert_eq!(
                    alloc_acct::slot_bytes(SLOT) - base,
                    ql.alloc_bytes() as isize
                );
            }
            for i in 0..ql.count() as i64 / 3 {
                let v = &big[(i as usize + round) % big.len()];
                ql.replace_at_index(i * 2, v).unwrap();
                assert_eq!(
                    alloc_acct::slot_bytes(SLOT) - base,
                    ql.alloc_bytes() as isize
                );
            }
            let copy = ql.dup();
            assert_eq!(copy.count(), ql.count());
            assert_eq!(
                alloc_acct::slot_bytes(SLOT) - base,
                (ql.alloc_bytes() + copy.alloc_bytes()) as isize
            );
            drop(copy);
            ql.rotate();
            ql.del_range(1, 7);
            assert_eq!(
                alloc_acct::slot_bytes(SLOT) - base,
                ql.alloc_bytes() as isize
            );
            while ql.count() > 5 {
                ql.pop(End::Head);
                ql.pop(End::Tail);
            }
            assert_eq!(
                alloc_acct::slot_bytes(SLOT) - base,
                ql.alloc_bytes() as isize
            );
        }
        ql.check_invariants();
        drop(ql);
        assert_eq!(alloc_acct::slot_bytes(SLOT), base);
    }
    assert!(CHECKS.load(Ordering::Relaxed) > checks0 + 100);
    assert_eq!(MISMATCHES.load(Ordering::Relaxed), 0);
    assert_eq!(alloc_acct::slot_bytes(SLOT), before, "accounting drift");
}
