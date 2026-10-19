//! Differential tests: the Rust listpack port against Valkey 9.1.2's own listpack.c, compiled
//! from `oracle/` by build.rs (this crate is test-only and nothing depends on it).
//!
//! After EVERY operation the two blobs must be byte-identical, and seek / find / first / last /
//! iteration / validation results must agree. The allocation request sizes (malloc and exact
//! realloc growth) are compared too.
#![cfg(all(not(windows), not(miri)))]
#![allow(clippy::missing_safety_doc, clippy::too_many_arguments)]

use encodings::listpack as rs;
use encodings::listpack::{ListpackEntry, Where};
use proptest::prelude::*;
use std::ffi::{c_int, c_long, c_longlong, c_uint, c_ulong, c_void};
use std::ptr::{null, null_mut};
use std::sync::Mutex;

#[repr(C)]
#[derive(Clone, Copy)]
struct CEntry {
    sval: *mut u8,
    slen: c_uint,
    lval: c_longlong,
}

unsafe extern "C" {
    fn lpNew(cap: usize) -> *mut u8;
    fn lpFree(lp: *mut u8);
    fn lpShrinkToFit(lp: *mut u8) -> *mut u8;
    fn lpInsert(
        lp: *mut u8,
        s: *const u8,
        i: *const u8,
        size: u32,
        p: *mut u8,
        w: c_int,
        newp: *mut *mut u8,
    ) -> *mut u8;
    fn lpInsertString(
        lp: *mut u8,
        s: *const u8,
        slen: u32,
        p: *mut u8,
        w: c_int,
        newp: *mut *mut u8,
    ) -> *mut u8;
    fn lpInsertInteger(
        lp: *mut u8,
        v: c_longlong,
        p: *mut u8,
        w: c_int,
        newp: *mut *mut u8,
    ) -> *mut u8;
    fn lpPrepend(lp: *mut u8, s: *const u8, slen: u32) -> *mut u8;
    fn lpPrependInteger(lp: *mut u8, v: c_longlong) -> *mut u8;
    fn lpAppend(lp: *mut u8, s: *const u8, slen: u32) -> *mut u8;
    fn lpAppendInteger(lp: *mut u8, v: c_longlong) -> *mut u8;
    fn lpReplace(lp: *mut u8, p: *mut *mut u8, s: *const u8, slen: u32) -> *mut u8;
    fn lpReplaceInteger(lp: *mut u8, p: *mut *mut u8, v: c_longlong) -> *mut u8;
    fn lpDelete(lp: *mut u8, p: *mut u8, newp: *mut *mut u8) -> *mut u8;
    fn lpDeleteRangeWithEntry(lp: *mut u8, p: *mut *mut u8, num: c_ulong) -> *mut u8;
    fn lpDeleteRange(lp: *mut u8, index: c_long, num: c_ulong) -> *mut u8;
    fn lpBatchDelete(lp: *mut u8, ps: *mut *mut u8, count: c_ulong) -> *mut u8;
    fn lpMerge(first: *mut *mut u8, second: *mut *mut u8) -> *mut u8;
    fn lpDup(lp: *mut u8) -> *mut u8;
    fn lpLength(lp: *mut u8) -> c_ulong;
    fn lpGet(p: *mut u8, count: *mut i64, intbuf: *mut u8) -> *mut u8;
    fn lpFind(lp: *mut u8, p: *mut u8, s: *const u8, slen: u32, skip: c_uint) -> *mut u8;
    fn lpFirst(lp: *mut u8) -> *mut u8;
    fn lpLast(lp: *mut u8) -> *mut u8;
    fn lpNext(lp: *mut u8, p: *mut u8) -> *mut u8;
    fn lpPrev(lp: *mut u8, p: *mut u8) -> *mut u8;
    fn lpBytes(lp: *mut u8) -> usize;
    fn lpEstimateBytesRepeatedInteger(v: c_longlong, rep: c_ulong) -> usize;
    fn lpSeek(lp: *mut u8, index: c_long) -> *mut u8;
    fn lpValidateIntegrity(
        lp: *mut u8,
        size: usize,
        cb: Option<unsafe extern "C" fn(*mut u8, c_uint, *mut c_void) -> c_int>,
        ud: *mut c_void,
    ) -> c_int;
    fn lpCompare(p: *mut u8, s: *const u8, slen: u32) -> c_uint;
    fn lpSafeToAdd(lp: *mut u8, add: usize) -> c_int;
    fn lpRandomPair(lp: *mut u8, total: c_ulong, k: *mut CEntry, v: *mut CEntry);
    fn lpRandomEntries(lp: *mut u8, count: c_uint, e: *mut CEntry);
    fn lpRandomPairs(lp: *mut u8, count: c_uint, k: *mut CEntry, v: *mut CEntry);
    fn lpRandomPairsUnique(lp: *mut u8, count: c_uint, k: *mut CEntry, v: *mut CEntry) -> c_uint;
    fn oracle_trace_reset();
    fn oracle_trace_len() -> usize;
    fn oracle_trace_get(i: usize) -> usize;
    fn ll2string(dst: *mut u8, dstlen: usize, v: c_longlong) -> c_int;
    fn srand(seed: c_uint);
    fn rand() -> c_int;
}

fn c_trace() -> Vec<usize> {
    // SAFETY: plain reads of the C shim's thread-local trace.
    unsafe {
        (0..oracle_trace_len())
            .map(|i| oracle_trace_get(i))
            .collect()
    }
}

unsafe extern "C" fn count_cb(_p: *mut u8, head: c_uint, ud: *mut c_void) -> c_int {
    // SAFETY: `ud` is the `(u32, u32)` the test passes.
    let st = unsafe { &mut *(ud as *mut (u32, u32)) };
    st.0 += 1;
    st.1 = head;
    1
}

// ------------------------------------------------------------------ pair under test

/// Request-size traces are comparable only with the system allocator: a size-class allocator
/// skips the realloc when a block grows inside its class (as Valkey's jemalloc build does),
/// while the C oracle here always uses plain malloc/realloc. Blobs are still compared.
const TRACE: bool = cfg!(not(any(feature = "jemalloc", feature = "mimalloc")));

struct Pair {
    r: *mut u8,
    c: *mut u8,
    /// Compare allocation request traces (off once a capacity pre-allocation was used).
    trace: bool,
}
impl Drop for Pair {
    fn drop(&mut self) {
        // SAFETY: both are live listpacks owned by the pair.
        unsafe {
            rs::lp_free(self.r);
            lpFree(self.c);
        }
    }
}

fn off(lp: *mut u8, p: *mut u8) -> i64 {
    if p.is_null() {
        -1
    } else {
        p as i64 - lp as i64
    }
}

#[derive(Clone, Debug)]
enum Val {
    Int(i64),
    Str(Vec<u8>),
}
impl Val {
    fn bytes(&self) -> Vec<u8> {
        match self {
            Val::Int(i) => i.to_string().into_bytes(),
            Val::Str(s) => s.clone(),
        }
    }
}

#[derive(Clone, Debug)]
struct Op {
    kind: u8,
    a: u64,
    b: u64,
    val: Val,
}

thread_local! {
    static BASE: std::cell::RefCell<Option<(*mut u8, *mut u8)>> = const { std::cell::RefCell::new(None) };
}
const NEAR_LIMIT: usize = 65_530;

impl Pair {
    fn new(start: u8, cap: usize) -> Pair {
        // SAFETY: allocations through each side's own allocator; the cached base lists are
        // thread-local, immutable after construction, and only duplicated.
        unsafe {
            match start {
                1 => {
                    let (rb, cb) = BASE.with(|b| {
                        *b.borrow_mut().get_or_insert_with(|| {
                            let (mut r, mut c) = (rs::lp_new(0), lpNew(0));
                            for i in 0..NEAR_LIMIT as i64 {
                                r = rs::lp_append_integer(r, i % 300);
                                c = lpAppendInteger(c, i % 300);
                            }
                            (r, c)
                        })
                    });
                    reset_traces();
                    Pair {
                        r: rs::lp_dup(rb),
                        c: lpDup(cb),
                        trace: TRACE,
                    }
                }
                2 => {
                    reset_traces();
                    Pair {
                        r: rs::lp_new(cap),
                        c: lpNew(cap),
                        trace: false,
                    }
                }
                _ => {
                    reset_traces();
                    Pair {
                        r: rs::lp_new(0),
                        c: lpNew(0),
                        trace: TRACE,
                    }
                }
            }
        }
    }

    unsafe fn rseek(&self, i: i64) -> *mut u8 {
        // SAFETY: live listpack.
        unsafe { rs::lp_seek(self.r, i) }
    }
    unsafe fn cseek(&self, i: i64) -> *mut u8 {
        // SAFETY: live listpack.
        unsafe { lpSeek(self.c, i as c_long) }
    }
    /// Both-side pointer for an index; None when out of range (the two must agree).
    unsafe fn seek(&self, i: i64) -> Option<(*mut u8, *mut u8)> {
        // SAFETY: live listpacks.
        unsafe {
            let (a, b) = (self.rseek(i), self.cseek(i));
            assert_eq!(off(self.r, a), off(self.c, b), "lpSeek({i}) differs");
            if a.is_null() { None } else { Some((a, b)) }
        }
    }

    fn len(&self) -> usize {
        // SAFETY: live listpack.
        unsafe { rs::lp_length(self.r) }
    }

    unsafe fn adopt(&mut self, r: *mut u8, c: *mut u8, what: &str) {
        assert_eq!(r.is_null(), c.is_null(), "{what}: null-ness differs");
        assert!(!r.is_null(), "{what}: unexpected failure");
        self.r = r;
        self.c = c;
    }

    unsafe fn apply(&mut self, op: &Op) {
        // SAFETY: every pointer used comes from the matching side's live listpack.
        unsafe {
            let n = self.len() as i64;
            let idx = ((op.a % (2 * n as u64 + 3)) as i64) - (n + 1);
            let vb = op.val.bytes();
            let (vp, vl) = (vb.as_ptr(), vb.len() as u32);
            let int = match op.val {
                Val::Int(i) => i,
                Val::Str(_) => op.b as i64,
            };
            match op.kind % 22 {
                0 => {
                    let (r, c) = (rs::lp_append(self.r, &vb), lpAppend(self.c, vp, vl));
                    self.adopt(r, c, "append");
                }
                1 => {
                    let (r, c) = (rs::lp_prepend(self.r, &vb), lpPrepend(self.c, vp, vl));
                    self.adopt(r, c, "prepend");
                }
                2 => {
                    let (r, c) = (
                        rs::lp_append_integer(self.r, int),
                        lpAppendInteger(self.c, int),
                    );
                    self.adopt(r, c, "append int");
                }
                3 => {
                    let (r, c) = (
                        rs::lp_prepend_integer(self.r, int),
                        lpPrependInteger(self.c, int),
                    );
                    self.adopt(r, c, "prepend int");
                }
                4..=6 => {
                    let w =
                        [Where::Before, Where::After, Where::Before][(op.kind % 22 - 4) as usize];
                    let cw = if w == Where::Before { 0 } else { 1 };
                    if let Some((pr, pc)) = self.seek(idx) {
                        let (mut nr, mut nc) = (null_mut(), null_mut());
                        let r = rs::lp_insert_string(self.r, &vb, pr, w, &mut nr);
                        let c = lpInsertString(self.c, vp, vl, pc, cw, &mut nc);
                        self.adopt(r, c, "insert");
                        assert_eq!(off(self.r, nr), off(self.c, nc), "insert newp");
                    }
                }
                7 | 8 => {
                    let w = if op.kind % 22 == 7 {
                        Where::Before
                    } else {
                        Where::After
                    };
                    let cw = if w == Where::Before { 0 } else { 1 };
                    if let Some((pr, pc)) = self.seek(idx) {
                        let (mut nr, mut nc) = (null_mut(), null_mut());
                        let r = rs::lp_insert_integer(self.r, int, pr, w, &mut nr);
                        let c = lpInsertInteger(self.c, int, pc, cw, &mut nc);
                        self.adopt(r, c, "insert int");
                        assert_eq!(off(self.r, nr), off(self.c, nc), "insert int newp");
                    }
                }
                9 | 10 => {
                    if let Some((mut pr, mut pc)) = self.seek(idx) {
                        let (r, c) = if op.kind % 22 == 9 {
                            (
                                rs::lp_replace(self.r, &mut pr, &vb),
                                lpReplace(self.c, &mut pc, vp, vl),
                            )
                        } else {
                            (
                                rs::lp_replace_integer(self.r, &mut pr, int),
                                lpReplaceInteger(self.c, &mut pc, int),
                            )
                        };
                        self.adopt(r, c, "replace");
                        assert_eq!(off(r, pr), off(c, pc), "replace newp");
                    }
                }
                11 | 12 => {
                    if let Some((pr, pc)) = self.seek(idx) {
                        let (mut nr, mut nc) = (null_mut(), null_mut());
                        let (r, c) = if op.kind % 22 == 11 {
                            (
                                rs::lp_delete(self.r, pr, &mut nr),
                                lpDelete(self.c, pc, &mut nc),
                            )
                        } else {
                            (
                                rs::lp_delete(self.r, pr, null_mut()),
                                lpDelete(self.c, pc, null_mut()),
                            )
                        };
                        self.adopt(r, c, "delete");
                        assert_eq!(off(self.r, nr), off(self.c, nc), "delete newp");
                    }
                }
                13..=15 => {
                    let num = match op.b % 8 {
                        0 => 0,
                        1 => 1,
                        2 => u64::MAX,
                        3 => (n as u64 + 3).wrapping_mul(1),
                        _ => op.b / 8 % (n as u64 + 3),
                    };
                    let index = if op.kind % 22 == 15 && op.b.is_multiple_of(5) {
                        op.a as i64
                    } else {
                        idx
                    };
                    let (r, c) = (
                        rs::lp_delete_range(self.r, index, num),
                        lpDeleteRange(self.c, index as c_long, num as c_ulong),
                    );
                    self.adopt(r, c, "deleteRange");
                }
                16 => {
                    if let Some((mut pr, mut pc)) = self.seek(idx) {
                        let num = op.b % (n as u64 + 3);
                        let (r, c) = (
                            rs::lp_delete_range_with_entry(self.r, &mut pr, num),
                            lpDeleteRangeWithEntry(self.c, &mut pc, num as c_ulong),
                        );
                        self.adopt(r, c, "deleteRangeWithEntry");
                        assert_eq!(off(r, pr), off(c, pc), "deleteRangeWithEntry p");
                    }
                }
                17 => {
                    // Batch delete: a subset of entries chosen by the bits of `b`.
                    let mut ps_r = Vec::new();
                    let mut ps_c = Vec::new();
                    let (mut pr, mut pc) = (rs::lp_first(self.r), lpFirst(self.c));
                    let mut i = 0u32;
                    while !pr.is_null() {
                        if (op.b.rotate_left(i % 64) ^ op.a) & 3 == 0 {
                            ps_r.push(pr);
                            ps_c.push(pc);
                        }
                        pr = rs::lp_next(self.r, pr);
                        pc = lpNext(self.c, pc);
                        i += 1;
                    }
                    let (r, c) = (
                        rs::lp_batch_delete(self.r, &ps_r),
                        lpBatchDelete(self.c, ps_c.as_mut_ptr(), ps_c.len() as c_ulong),
                    );
                    self.adopt(r, c, "batchDelete");
                }
                18 => {
                    // Merge with a small list built identically on both sides.
                    let (mut r2, mut c2) = (rs::lp_new(0), lpNew(0));
                    for k in 0..(op.b % 6) {
                        let s = format!("{}-{}", k, op.a % 1000);
                        if k % 2 == 0 {
                            r2 = rs::lp_append(r2, s.as_bytes());
                            c2 = lpAppend(c2, s.as_ptr(), s.len() as u32);
                        } else {
                            r2 = rs::lp_append_integer(r2, op.a as i64 >> (k * 9));
                            c2 = lpAppendInteger(c2, op.a as i64 >> (k * 9));
                        }
                    }
                    let (mut ar, mut ac) = (self.r, self.c);
                    let (mut br, mut bc) = (r2, c2);
                    let (rm, cm) = if op.a & 1 == 0 {
                        (rs::lp_merge(&mut ar, &mut br), lpMerge(&mut ac, &mut bc))
                    } else {
                        // swap roles: the new list first
                        (rs::lp_merge(&mut br, &mut ar), lpMerge(&mut bc, &mut ac))
                    };
                    assert_eq!(rm.is_null(), cm.is_null());
                    assert_eq!(ar.is_null(), ac.is_null());
                    assert_eq!(br.is_null(), bc.is_null());
                    self.adopt(rm, cm, "merge");
                }
                19 => {
                    let (dr, dc) = (rs::lp_dup(self.r), lpDup(self.c));
                    assert_eq!(
                        rs::lp_as_slice(dr),
                        std::slice::from_raw_parts(dc, lpBytes(dc))
                    );
                    rs::lp_free(dr);
                    lpFree(dc);
                }
                20 => {
                    let (r, c) = (rs::lp_shrink_to_fit(self.r), lpShrinkToFit(self.c));
                    self.adopt(r, c, "shrink");
                }
                _ => {
                    // lpInsert with a pre-encoded integer / delete via the raw API at EOF-1.
                    if let Some((pr, pc)) = self.seek(idx) {
                        let mut enc = [0u8; 9];
                        let vb2 = int.to_string().into_bytes();
                        let _ = &mut enc;
                        let (r, c) = (
                            rs::lp_insert(
                                self.r,
                                vb2.as_ptr(),
                                null(),
                                vb2.len() as u32,
                                pr,
                                Where::Replace,
                                null_mut(),
                            ),
                            lpInsert(
                                self.c,
                                vb2.as_ptr(),
                                null(),
                                vb2.len() as u32,
                                pc,
                                2,
                                null_mut(),
                            ),
                        );
                        self.adopt(r, c, "insert replace");
                    }
                }
            }
        }
    }

    /// Compare the blobs byte-for-byte (cheap) and, when `deep`, every read API.
    unsafe fn verify(&self, probe: &Val, deep: bool) {
        // SAFETY: live listpacks.
        unsafe {
            let rb = rs::lp_as_slice(self.r);
            let cb = std::slice::from_raw_parts(self.c, lpBytes(self.c));
            assert_eq!(rb.len(), cb.len(), "total bytes differ");
            assert!(rb == cb, "blobs differ:\n rust {rb:?}\n   c  {cb:?}");
            if !deep {
                return;
            }
            let n = self.len();
            assert_eq!(n as c_ulong, lpLength(self.c));
            assert_eq!(
                rb,
                std::slice::from_raw_parts(self.c, lpBytes(self.c)),
                "lpLength must not change the bytes differently"
            );
            // first / last / seek
            assert_eq!(
                off(self.r, rs::lp_first(self.r)),
                off(self.c, lpFirst(self.c))
            );
            assert_eq!(
                off(self.r, rs::lp_last(self.r)),
                off(self.c, lpLast(self.c))
            );
            let ni = n as i64;
            for i in [
                -ni - 2,
                -ni - 1,
                -ni,
                -ni / 2,
                -2,
                -1,
                0,
                1,
                ni / 2,
                ni - 1,
                ni,
                ni + 1,
            ] {
                let _ = self.seek(i);
            }
            // forward + backward iteration with lpGet (string form and int form)
            let (mut pr, mut pc) = (rs::lp_first(self.r), lpFirst(self.c));
            let mut count = 0usize;
            while !pr.is_null() {
                assert!(!pc.is_null());
                let (mut ir, mut ic) = (0i64, 0i64);
                let sr = rs::lp_get(pr, &mut ir, null_mut());
                let sc = lpGet(pc, &mut ic, null_mut());
                assert_eq!(sr.is_null(), sc.is_null());
                assert_eq!(ir, ic);
                if !sr.is_null() {
                    assert_eq!(
                        std::slice::from_raw_parts(sr, ir as usize),
                        std::slice::from_raw_parts(sc, ic as usize)
                    );
                }
                let (mut b1, mut b2) = ([0u8; 21], [0u8; 21]);
                let (s1, s2) = (
                    rs::lp_get(pr, &mut ir, b1.as_mut_ptr()),
                    lpGet(pc, &mut ic, b2.as_mut_ptr()),
                );
                assert_eq!(ir, ic);
                assert_eq!(
                    std::slice::from_raw_parts(s1, ir as usize),
                    std::slice::from_raw_parts(s2, ic as usize)
                );
                let vb = probe.bytes();
                assert_eq!(
                    rs::lp_compare(pr, &vb),
                    lpCompare(pc, vb.as_ptr(), vb.len() as u32) != 0
                );
                pr = rs::lp_next(self.r, pr);
                pc = lpNext(self.c, pc);
                assert_eq!(pr.is_null(), pc.is_null());
                count += 1;
            }
            assert_eq!(count, n);
            let (mut pr, mut pc) = (rs::lp_last(self.r), lpLast(self.c));
            while !pr.is_null() {
                pr = rs::lp_prev(self.r, pr);
                pc = lpPrev(self.c, pc);
                assert_eq!(off(self.r, pr), off(self.c, pc));
            }
            // find with skip 0..2, string and integer probes
            let vb = probe.bytes();
            if n > 0 {
                for skip in 0..3u32 {
                    let a = rs::lp_find(self.r, rs::lp_first(self.r), &vb, skip);
                    let b = lpFind(self.c, lpFirst(self.c), vb.as_ptr(), vb.len() as u32, skip);
                    assert_eq!(off(self.r, a), off(self.c, b), "lpFind skip={skip} {vb:?}");
                }
                // find starting from the middle
                if let Some((pr, pc)) = self.seek(ni / 2) {
                    let a = rs::lp_find(self.r, pr, &vb, 1);
                    let b = lpFind(self.c, pc, vb.as_ptr(), vb.len() as u32, 1);
                    assert_eq!(off(self.r, a), off(self.c, b), "lpFind mid");
                }
            }
            // validation, shallow and deep
            let (rbytes, cbytes) = (rb.len(), cb.len());
            assert!(rs::lp_validate_integrity(self.r, rbytes, None));
            assert!(lpValidateIntegrity(self.c, cbytes, None, null_mut()) != 0);
            let mut cnt = 0u32;
            let mut cb_r = |_p: *mut u8, _h: u32| {
                cnt += 1;
                true
            };
            assert!(rs::lp_validate_integrity(self.r, rbytes, Some(&mut cb_r)));
            let mut st = (0u32, 0u32);
            assert!(
                lpValidateIntegrity(
                    self.c,
                    cbytes,
                    Some(count_cb),
                    &mut st as *mut _ as *mut c_void
                ) != 0
            );
            assert_eq!(cnt, st.0);
            assert_eq!(
                rs::lp_safe_to_add(self.r, 12345),
                lpSafeToAdd(self.c, 12345) != 0
            );
        }
    }
}

fn reset_traces() {
    encodings_oracle::trace::reset();
    // SAFETY: resets the C shim's thread-local trace.
    unsafe { oracle_trace_reset() };
}

fn check_trace(p: &Pair, what: &str) {
    if p.trace {
        assert_eq!(
            encodings_oracle::trace::take(),
            c_trace(),
            "allocation request sizes differ after {what}"
        );
    }
}

fn run_ops(start: u8, cap: usize, ops: &[Op]) {
    let mut pair = Pair::new(start, cap);
    let mut last = Val::Int(0);
    // SAFETY: `pair` owns two live listpacks.
    unsafe {
        pair.verify(&last, true);
        check_trace(&pair, "setup");
        for (i, op) in ops.iter().enumerate() {
            reset_traces();
            pair.apply(op);
            // Probe with the op's value, and every 3rd time with the previous one.
            let probe = if i % 3 == 2 {
                last.clone()
            } else {
                op.val.clone()
            };
            pair.verify(&probe, true);
            check_trace(&pair, &format!("op {i} {op:?}"));
            last = op.val.clone();
        }
    }
}

// ------------------------------------------------------------------ strategies

const LENS: [usize; 41] = [
    0, 1, 2, 5, 61, 62, 63, 64, 65, 66, 120, 123, 124, 125, 126, 127, 128, 129, 130, 4088, 4089,
    4090, 4091, 4092, 4093, 4094, 4095, 4096, 4097, 4098, 16372, 16373, 16374, 16376, 16377, 16378,
    16379, 16380, 16381, 16384, 20000,
];
const INTS: [i64; 31] = [
    0,
    1,
    -1,
    126,
    127,
    128,
    129,
    -127,
    -128,
    -4095,
    -4096,
    -4097,
    4094,
    4095,
    4096,
    32766,
    32767,
    32768,
    -32767,
    -32768,
    -32769,
    8388606,
    8388607,
    8388608,
    -8388608,
    -8388609,
    2147483646,
    2147483647,
    2147483648,
    -2147483648,
    -2147483649,
];

fn val_strategy() -> impl Strategy<Value = Val> {
    prop_oneof![
        4 => (0usize..INTS.len()).prop_map(|i| Val::Int(INTS[i])),
        3 => any::<i64>().prop_map(Val::Int),
        2 => (-300i64..300).prop_map(Val::Int),
        1 => prop_oneof![Just(i64::MAX), Just(i64::MIN), Just(i64::MIN + 1)].prop_map(Val::Int),
        4 => (0usize..LENS.len(), any::<u8>()).prop_map(|(i, c)| Val::Str(vec![b'a' + c % 26; LENS[i]])),
        2 => (1usize..24, 0u8..10).prop_map(|(n, d)| Val::Str(vec![b'0' + d; n])),
        2 => prop_oneof![
            Just(b"007".to_vec()), Just(b"-0".to_vec()), Just(b"+5".to_vec()), Just(b" 1".to_vec()),
            Just(b"1.5".to_vec()), Just(b"".to_vec()), Just(b"9223372036854775808".to_vec()),
            Just(b"-9223372036854775809".to_vec()), Just(b"0".to_vec()), Just(b"-".to_vec()),
        ].prop_map(Val::Str),
        2 => proptest::collection::vec(any::<u8>(), 0..70).prop_map(Val::Str),
        1 => (65usize..9000).prop_map(|n| Val::Str(vec![b'q'; n])),
    ]
}

fn op_strategy() -> impl Strategy<Value = Op> {
    (0u8..22, any::<u64>(), any::<u64>(), val_strategy()).prop_map(|(kind, a, b, val)| Op {
        kind,
        a,
        b,
        val,
    })
}

fn cases() -> u32 {
    std::env::var("LP_PROPTEST_CASES")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(100_000)
}

proptest! {
    #![proptest_config(ProptestConfig { cases: cases(), failure_persistence: None, .. ProptestConfig::default() })]

    /// >= 100k random op sequences from an empty listpack; byte-identical after every op.
    #[test]
    fn sequences_from_empty_are_byte_identical(ops in proptest::collection::vec(op_strategy(), 1..40)) {
        run_ops(0, 0, &ops);
    }
}

proptest! {
    #![proptest_config(ProptestConfig { cases: (cases() / 100).max(50), failure_persistence: None, .. ProptestConfig::default() })]

    /// Starting at 65530 elements, crossing the 65535 "count unknown" header sentinel both ways.
    #[test]
    fn sequences_across_the_count_sentinel(ops in proptest::collection::vec(op_strategy(), 1..30)) {
        run_ops(1, 0, &ops);
    }

    /// lpNew(capacity) pre-allocation (blobs must still match; traces are not compared).
    #[test]
    fn sequences_with_preallocated_capacity(cap in 0usize..5000, ops in proptest::collection::vec(op_strategy(), 1..30)) {
        run_ops(2, cap, &ops);
    }
}

// ------------------------------------------------------------------ corruption

fn validate_both(bytes: &[u8]) {
    let mut a = bytes.to_vec();
    let mut b = bytes.to_vec();
    let mut cnt = 0u32;
    let mut cb_r = |_p: *mut u8, _h: u32| {
        cnt += 1;
        true
    };
    let mut st = (0u32, 0u32);
    // SAFETY: both buffers are readable for `len` bytes.
    unsafe {
        let r = rs::lp_validate_integrity(a.as_mut_ptr(), a.len(), None);
        let c = lpValidateIntegrity(b.as_mut_ptr(), b.len(), None, null_mut()) != 0;
        assert_eq!(r, c, "shallow validation differs on {bytes:?}");
        let r = rs::lp_validate_integrity(a.as_mut_ptr(), a.len(), Some(&mut cb_r));
        let c = lpValidateIntegrity(
            b.as_mut_ptr(),
            b.len(),
            Some(count_cb),
            &mut st as *mut _ as *mut c_void,
        ) != 0;
        assert_eq!(r, c, "deep validation differs on {bytes:?}");
        assert_eq!(cnt, st.0, "callback counts differ on {bytes:?}");
    }
}

proptest! {
    #![proptest_config(ProptestConfig { cases: (cases() / 4).max(200), failure_persistence: None, .. ProptestConfig::default() })]

    /// Mutated valid listpacks: Rust and C agree on accept/reject, and neither crashes.
    #[test]
    fn corrupted_listpacks_validate_identically(
        ops in proptest::collection::vec(op_strategy(), 1..8),
        muts in proptest::collection::vec((any::<u16>(), any::<u8>(), 0u8..5), 1..4),
        fix_hdr in any::<bool>(),
    ) {
        let mut pair = Pair::new(0, 0);
        // SAFETY: live listpacks.
        let mut bytes = unsafe {
            for op in &ops { pair.apply(op); }
            rs::lp_as_slice(pair.r).to_vec()
        };
        for (pos, v, how) in muts {
            if bytes.len() < 8 { break; }
            let i = pos as usize % bytes.len();
            match how {
                0 => bytes[i] = v,
                1 => bytes[i] ^= 1 << (v % 8),
                2 => { let k = (i.max(7)).min(bytes.len()); bytes.truncate(k); }
                3 => { bytes.insert(i, v); }
                _ => { let j = 6 + (pos as usize % (bytes.len() - 6)); bytes[j] = [0xF0, 0xF4, 0xE0, 0xF5, 0xFF, 0x80][v as usize % 6]; }
            }
        }
        if fix_hdr && bytes.len() >= 7 {
            let n = bytes.len() as u32;
            bytes[..4].copy_from_slice(&n.to_le_bytes());
            let l = bytes.len();
            bytes[l - 1] = 0xFF;
        }
        validate_both(&bytes);
    }

    /// Pure garbage with a self-consistent header, so entry parsing is reached.
    #[test]
    fn garbage_with_valid_header(body in proptest::collection::vec(any::<u8>(), 0..80)) {
        let mut bytes = vec![0u8; 6];
        bytes.extend_from_slice(&body);
        bytes.push(0xFF);
        let n = bytes.len() as u32;
        bytes[..4].copy_from_slice(&n.to_le_bytes());
        validate_both(&bytes);
    }
}

// ------------------------------------------------------------------ fuzz

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
}

fn fuzz_val(r: &mut Rng) -> Val {
    match r.next() % 8 {
        0 | 1 => Val::Int(INTS[(r.next() % INTS.len() as u64) as usize]),
        2 => Val::Int(r.next() as i64 >> (r.next() % 64)),
        3 => Val::Int((r.next() % 600) as i64 - 300),
        4 | 5 => Val::Str(vec![
            b'a' + (r.next() % 26) as u8;
            LENS[(r.next() % 40) as usize]
        ]),
        6 => Val::Str(vec![b'7'; (r.next() % 24) as usize]),
        _ => Val::Str((0..r.next() % 50).map(|_| r.next() as u8).collect()),
    }
}

/// 1M random operations, byte-compared after every one; the full read-API comparison runs on
/// small lists every time and on larger lists every 16th op.
#[test]
fn fuzz_one_million_ops() {
    let total: u64 = std::env::var("LP_FUZZ_OPS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(if cfg!(debug_assertions) {
            20_000
        } else {
            1_000_000
        });
    let mut r = Rng(0x1234_5678_9ABC_DEF1);
    let mut pair = Pair::new(0, 0);
    let mut target = 200usize;
    let mut last = Val::Int(1);
    // SAFETY: `pair` owns two live listpacks.
    unsafe {
        for i in 0..total {
            // Grow towards `target`, then drain towards 0, forever.
            let n = pair.len();
            if i % 5000 == 0 {
                target = if target > 100 {
                    0
                } else {
                    100 + (r.next() % 3000) as usize
                };
            }
            let grow = n < target || (n == 0);
            let kind = if grow {
                [0u8, 1, 2, 3, 4, 5, 7, 8, 9, 10, 18, 20, 0, 0][(r.next() % 14) as usize]
            } else {
                [11u8, 12, 13, 14, 15, 16, 17, 9, 10, 19, 20][(r.next() % 11) as usize]
            };
            let op = Op {
                kind,
                a: r.next(),
                b: r.next(),
                val: fuzz_val(&mut r),
            };
            reset_traces();
            pair.apply(&op);
            let deep = pair.len() < 64 || i % 16 == 0;
            let probe = if i % 3 == 0 {
                last.clone()
            } else {
                op.val.clone()
            };
            pair.verify(&probe, deep);
            check_trace(&pair, &format!("fuzz op {i} {op:?}"));
            last = op.val;
        }
    }
}

// ------------------------------------------------------------------ boundaries

/// Entry sizes around every backlen width threshold that fits in memory (127/128, 16383/16384,
/// 2097151/2097152 bytes of encoded entry), with the list built and torn down on both sides.
#[test]
fn large_entries_at_backlen_thresholds() {
    let mut pair = Pair::new(0, 0);
    let probe = Val::Int(0);
    // entry = 5 (32-bit string header) + len, so len = threshold - 5.
    let lens = [
        16378usize, 16379, 2_097_145, 2_097_146, 2_097_147, 2_097_148, 70_000,
    ];
    // SAFETY: owned live listpacks.
    unsafe {
        for &n in &lens {
            let s = vec![b'x'; n];
            let (r, c) = (
                rs::lp_append(pair.r, &s),
                lpAppend(pair.c, s.as_ptr(), n as u32),
            );
            pair.adopt(r, c, "append big");
            pair.verify(&probe, true);
            let (r, c) = (
                rs::lp_prepend(pair.r, &s),
                lpPrepend(pair.c, s.as_ptr(), n as u32),
            );
            pair.adopt(r, c, "prepend big");
            pair.verify(&probe, false);
        }
        while pair.len() > 0 {
            let (pr, pc) = pair.seek((pair.len() / 2) as i64).unwrap();
            let (r, c) = (
                rs::lp_delete(pair.r, pr, null_mut()),
                lpDelete(pair.c, pc, null_mut()),
            );
            pair.adopt(r, c, "delete big");
            pair.verify(&probe, true);
        }
    }
}

/// The 5-byte backlen threshold (encoded entry length 268435455 -> 268435456) needs a ~256 MiB
/// string on each side plus both listpacks, so it is opt-in: `cargo test --release -- --ignored`.
#[test]
#[ignore = "needs ~1.5 GiB of RAM"]
fn huge_entry_at_five_byte_backlen_threshold() {
    let mut pair = Pair::new(0, 0);
    let probe = Val::Int(0);
    // SAFETY: owned live listpacks.
    unsafe {
        for n in [268_435_450usize, 268_435_451] {
            let s = vec![b'h'; n];
            let (r, c) = (
                rs::lp_append(pair.r, &s),
                lpAppend(pair.c, s.as_ptr(), n as u32),
            );
            pair.adopt(r, c, "append huge");
            pair.verify(&probe, true);
            let (pr, pc) = pair.seek(-1).unwrap();
            let (r, c) = (
                rs::lp_delete(pair.r, pr, null_mut()),
                lpDelete(pair.c, pc, null_mut()),
            );
            pair.adopt(r, c, "delete huge");
            pair.verify(&probe, true);
        }
    }
}

/// lpInsert refuses to grow past 2^32-1 bytes (returns NULL, listpack untouched): checked on
/// the size arithmetic through lpSafeToAdd, which both sides share.
#[test]
fn safe_to_add_matches() {
    let pair = Pair::new(0, 0);
    // SAFETY: owned live listpacks.
    unsafe {
        for add in [
            0usize,
            1,
            1 << 29,
            (1 << 30) - 7,
            (1 << 30) - 6,
            1 << 30,
            usize::MAX >> 4,
        ] {
            assert_eq!(
                rs::lp_safe_to_add(pair.r, add),
                lpSafeToAdd(pair.c, add) != 0,
                "{add}"
            );
        }
        assert_eq!(
            rs::lp_safe_to_add(null_mut(), 1 << 30),
            lpSafeToAdd(null_mut(), 1 << 30) != 0
        );
        assert_eq!(
            rs::lp_estimate_bytes_repeated_integer(-300, 77),
            lpEstimateBytesRepeatedInteger(-300, 77)
        );
    }
}

// ------------------------------------------------------------------ random picks

static RAND_LOCK: Mutex<()> = Mutex::new(());

fn entry_eq(r: &ListpackEntry, c: &CEntry) {
    assert_eq!(r.sval.is_null(), c.sval.is_null());
    if r.sval.is_null() {
        assert_eq!(r.lval, c.lval);
    } else {
        assert_eq!(r.slen, c.slen);
        // SAFETY: both point at `slen` bytes inside their live listpacks.
        unsafe {
            assert_eq!(
                std::slice::from_raw_parts(r.sval, r.slen as usize),
                std::slice::from_raw_parts(c.sval, c.slen as usize)
            );
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 400, failure_persistence: None, .. ProptestConfig::default() })]

    /// lpRandomPair / Entries / Pairs / PairsUnique / NextRandom consume libc rand() in the same
    /// order as Valkey, so with the same seed they pick identical entries.
    #[test]
    fn random_selection_matches_with_same_seed(
        pairs in proptest::collection::vec((val_strategy(), val_strategy()), 1..12),
        seed in any::<u32>(),
        count in 0u32..20,
    ) {
        let _g = RAND_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let mut pair = Pair::new(0, 0);
        // SAFETY: owned live listpacks; entry pointers stay valid (no mutation below).
        unsafe {
            for (k, v) in &pairs {
                for x in [k, v] {
                    let (r, c) = match x {
                        Val::Int(i) => (rs::lp_append_integer(pair.r, *i), lpAppendInteger(pair.c, *i)),
                        Val::Str(s) => (rs::lp_append(pair.r, s), lpAppend(pair.c, s.as_ptr(), s.len() as u32)),
                    };
                    pair.adopt(r, c, "build");
                }
            }
            let total = pairs.len() as u64;
            let mut rng = || rand() as u32;

            srand(seed);
            let (mut rk, mut rv) = (ListpackEntry::default(), ListpackEntry::default());
            rs::lp_random_pair(pair.r, total, &mut rk, Some(&mut rv), &mut rng);
            srand(seed);
            let (mut ck, mut cv) = (CEntry { sval: null_mut(), slen: 0, lval: 0 }, CEntry { sval: null_mut(), slen: 0, lval: 0 });
            lpRandomPair(pair.c, total as c_ulong, &mut ck, &mut cv);
            entry_eq(&rk, &ck);
            entry_eq(&rv, &cv);

            let empty = CEntry { sval: null_mut(), slen: 0, lval: 0 };
            let n = pair.len() as u32;
            if count > 0 {
                let mut re = vec![ListpackEntry::default(); count as usize];
                let mut ce = vec![empty; count as usize];
                srand(seed);
                rs::lp_random_entries(pair.r, count, &mut re, &mut rng);
                srand(seed);
                lpRandomEntries(pair.c, count, ce.as_mut_ptr());
                for (a, b) in re.iter().zip(&ce) { entry_eq(a, b); }

                let mut rks = vec![ListpackEntry::default(); count as usize];
                let mut rvs = vec![ListpackEntry::default(); count as usize];
                let mut cks = vec![empty; count as usize];
                let mut cvs = vec![empty; count as usize];
                srand(seed);
                rs::lp_random_pairs(pair.r, count, &mut rks, Some(&mut rvs), &mut rng);
                srand(seed);
                lpRandomPairs(pair.c, count, cks.as_mut_ptr(), cvs.as_mut_ptr());
                for i in 0..count as usize { entry_eq(&rks[i], &cks[i]); entry_eq(&rvs[i], &cvs[i]); }

                let mut rks = vec![ListpackEntry::default(); count as usize];
                let mut rvs = vec![ListpackEntry::default(); count as usize];
                let mut cks = vec![empty; count as usize];
                let mut cvs = vec![empty; count as usize];
                srand(seed);
                let a = rs::lp_random_pairs_unique(pair.r, count, &mut rks, Some(&mut rvs), &mut rng);
                srand(seed);
                let b = lpRandomPairsUnique(pair.c, count, cks.as_mut_ptr(), cvs.as_mut_ptr());
                assert_eq!(a, b);
                for i in 0..a as usize { entry_eq(&rks[i], &cks[i]); entry_eq(&rvs[i], &cvs[i]); }
            }
            let _ = n;
        }
    }
}

// ------------------------------------------------------------------ coverage gaps

/// Entry `i` of the lists below: a mix of integers of every width and short strings.
fn merge_val(i: usize, salt: usize) -> Val {
    match (i + salt) % 7 {
        0 => Val::Str(format!("s{}-{}", salt, i % 977).into_bytes()),
        1 => Val::Int((i as i64) * 4_000_003 - 1_000_000_000_000),
        2 => Val::Int((i % 100_000) as i64 - 50_000),
        _ => Val::Int((i % 300) as i64),
    }
}

/// Builds the same listpack with the Rust port and with the C code.
unsafe fn build_pair(n: usize, salt: usize) -> (*mut u8, *mut u8) {
    // SAFETY: each side only uses its own allocator and the pointers returned by it.
    unsafe {
        let (mut r, mut c) = (rs::lp_new(0), lpNew(0));
        for i in 0..n {
            match merge_val(i, salt) {
                Val::Int(v) => {
                    r = rs::lp_append_integer(r, v);
                    c = lpAppendInteger(c, v);
                }
                Val::Str(b) => {
                    r = rs::lp_append(r, &b);
                    c = lpAppend(c, b.as_ptr(), b.len() as u32);
                }
            }
        }
        (r, c)
    }
}

/// Merges where the second list is large, and where the combined count reaches or passes the
/// 65535 "count unknown" sentinel (so the merged header holds the sentinel and `lpLength`
/// recounts). Both merge directions (the larger list is the target), byte-compared with C.
#[test]
fn merges_with_large_second_list_and_at_the_count_sentinel() {
    let cases: &[(usize, usize)] = &[
        (3, 70_000),
        (70_000, 3),
        (0, 70_000),
        (1, 65_534),
        (65_534, 1),
        (65_535, 1),
        (65_534, 2),
        (65_535, 0),
        (40_000, 30_000),
        (65_535, 65_535),
    ];
    for &(n1, n2) in cases {
        // SAFETY: lists built just above; merge consumes both and returns the survivor.
        unsafe {
            let (mut r1, mut c1) = build_pair(n1, 1);
            let (mut r2, mut c2) = build_pair(n2, 2);
            let rm = rs::lp_merge(&mut r1, &mut r2);
            let cm = lpMerge(&mut c1, &mut c2);
            assert!(!rm.is_null() && !cm.is_null(), "merge {n1}+{n2}");
            assert_eq!(r1.is_null(), c1.is_null(), "first consumed, {n1}+{n2}");
            assert_eq!(r2.is_null(), c2.is_null(), "second consumed, {n1}+{n2}");
            assert_eq!(
                rs::lp_as_slice(rm),
                std::slice::from_raw_parts(cm, lpBytes(cm)),
                "merged blob {n1}+{n2}"
            );
            assert_eq!(rs::lp_length(rm), n1 + n2, "merged length {n1}+{n2}");
            assert_eq!(lpLength(cm) as usize, n1 + n2);
            // The stored count saturates at the sentinel.
            let stored = u16::from_le_bytes([*rm.add(4), *rm.add(5)]) as usize;
            assert_eq!(stored, (n1 + n2).min(65_535), "stored count {n1}+{n2}");
            assert!(rs::lp_validate_integrity(rm, rs::lp_bytes(rm), None));
            rs::lp_free(rm);
            lpFree(cm);
        }
    }
}

/// State of [`reject_cb`]: entries seen so far, the entry index to reject, last header count.
struct RejectState {
    seen: u32,
    reject_at: u32,
}
unsafe extern "C" fn reject_cb(_p: *mut u8, _head: c_uint, ud: *mut c_void) -> c_int {
    // SAFETY: `ud` is the `RejectState` the test passes.
    let st = unsafe { &mut *(ud as *mut RejectState) };
    let reject = st.seen == st.reject_at;
    st.seen += 1;
    (!reject) as c_int
}

/// A deep-validation callback that rejects entry `k`: both implementations must fail the
/// validation, after calling the callback exactly `k + 1` times.
#[test]
fn rejecting_validation_callback_matches_c() {
    for n in [0usize, 1, 2, 7, 40] {
        // SAFETY: lists built just above and freed at the end of the iteration.
        unsafe {
            let (r, c) = build_pair(n, 3);
            let size = rs::lp_bytes(r);
            assert_eq!(size, lpBytes(c));
            for k in 0..=(n as u32 + 1) {
                let mut seen = 0u32;
                let mut cb = |_p: *mut u8, _h: u32| {
                    let reject = seen == k;
                    seen += 1;
                    !reject
                };
                let rv = rs::lp_validate_integrity(r, size, Some(&mut cb));
                let mut st = RejectState {
                    seen: 0,
                    reject_at: k,
                };
                let cv =
                    lpValidateIntegrity(c, size, Some(reject_cb), &mut st as *mut _ as *mut c_void)
                        != 0;
                assert_eq!(rv, cv, "n={n} reject_at={k}");
                assert_eq!(
                    rv,
                    k as usize >= n,
                    "n={n} reject_at={k}: pass iff nobody rejects"
                );
                assert_eq!(seen, st.seen, "callback counts, n={n} reject_at={k}");
            }
            rs::lp_free(r);
            lpFree(c);
        }
    }
}

/// `ll2string` (util.c) against the Rust port: return value and every byte of a 0xAA-filled
/// buffer (so the NUL position is compared too) for all buffer lengths around the text length.
#[test]
fn ll2string_matches_util_c_for_every_buffer_length() {
    let values = [
        0i64,
        1,
        -1,
        9,
        -9,
        10,
        -10,
        99,
        100,
        -100,
        12345,
        -12345,
        999_999_999,
        i64::MAX,
        i64::MIN,
        i64::MIN + 1,
        1 << 40,
        -(1 << 40),
    ];
    for v in values {
        for len in 0..=24usize {
            let mut a = [0xAAu8; 32];
            let mut b = [0xAAu8; 32];
            let r = rs::ll2string(&mut a[..len], v);
            // SAFETY: `b[..len]` is writable for `len` bytes.
            let c = unsafe { ll2string(b.as_mut_ptr(), len, v) };
            assert_eq!(r as i32, c, "return, v={v} len={len}");
            assert_eq!(a, b, "buffer bytes, v={v} len={len}");
        }
    }
}

// Size-class allocators (jemalloc/mimalloc features): the listpack queries the block's size
// class, so AccountedAllocator must be this binary's global allocator.
#[cfg(all(any(feature = "jemalloc", feature = "mimalloc"), not(miri)))]
#[global_allocator]
static TEST_ALLOC: alloc_acct::AccountedAllocator = alloc_acct::AccountedAllocator;
