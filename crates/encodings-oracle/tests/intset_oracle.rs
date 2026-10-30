//! Differential tests: the Rust intset port against Valkey 9.1.2's own intset.c,
//! vendored in `oracle/` and compiled by build.rs (this crate is test-only and
//! nothing depends on it).
//!
//! After EVERY operation the two blobs must be byte-identical, and find / get /
//! length / validation results must agree. The allocation request sizes are
//! compared too. `intsetRandom` draws come from different PRNGs (libc `rand`
//! vs SplitMix64), so only membership of each draw is asserted, never the
//! stream.
#![cfg(all(not(windows), not(miri)))]
#![allow(clippy::missing_safety_doc)]

use encodings::intset as rs;
use proptest::prelude::*;
use std::ffi::{c_int, c_uchar};
use std::sync::Mutex;

extern crate encodings_oracle;

// Size-class allocators (jemalloc/mimalloc features): the intset queries the block's size
// class, so AccountedAllocator must be this binary's global allocator.
#[cfg(all(any(feature = "jemalloc", feature = "mimalloc"), not(miri)))]
alloc_acct::install_global_allocator!();

static LOCK: Mutex<()> = Mutex::new(());

thread_local! {
    static RUST_TRACE: std::cell::RefCell<Vec<usize>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

fn rust_trace_push(n: usize) {
    RUST_TRACE.with(|t| t.borrow_mut().push(n));
}

fn rust_trace_reset() {
    RUST_TRACE.with(|t| t.borrow_mut().clear());
    rs::set_alloc_trace_hook(Some(rust_trace_push));
}

fn rust_trace_take() -> Vec<usize> {
    rs::set_alloc_trace_hook(None);
    RUST_TRACE.with(|t| std::mem::take(&mut *t.borrow_mut()))
}

unsafe extern "C" {
    fn intsetNew() -> *mut u8;
    fn intsetAdd(is: *mut u8, value: i64, success: *mut c_uchar) -> *mut u8;
    fn intsetRemove(is: *mut u8, value: i64, success: *mut c_int) -> *mut u8;
    fn intsetFind(is: *mut u8, value: i64) -> c_uchar;
    fn intsetGet(is: *mut u8, pos: u32, value: *mut i64) -> c_uchar;
    fn intsetRandom(is: *mut u8) -> i64;
    fn intsetMax(is: *mut u8) -> i64;
    fn intsetMin(is: *mut u8) -> i64;
    fn intsetLen(is: *const u8) -> u32;
    fn intsetBlobLen(is: *mut u8) -> usize;
    fn intsetValidateIntegrity(p: *const u8, size: usize, deep: c_int) -> c_int;
    fn intsetDup(is: *mut u8) -> *mut u8;
    fn intsetFree(is: *mut u8);
    fn oracle_trace_reset();
    fn oracle_trace_len() -> usize;
    fn oracle_trace_get(i: usize) -> usize;
}

fn c_trace() -> Vec<usize> {
    // SAFETY: plain reads of the C shim's thread-local trace.
    unsafe {
        (0..oracle_trace_len())
            .map(|i| oracle_trace_get(i))
            .collect()
    }
}

fn c_blob(is: *mut u8) -> Vec<u8> {
    // SAFETY: `is` is a live C intset; the blob is header + elements.
    unsafe {
        let len = intsetBlobLen(is);
        std::slice::from_raw_parts(is as *const u8, len).to_vec()
    }
}

fn rs_blob(is: *mut u8) -> Vec<u8> {
    // SAFETY: `is` is a live Rust intset.
    unsafe { rs::is_as_slice(is).to_vec() }
}

#[derive(Clone, Copy, Debug)]
enum Op {
    Add(i64),
    Remove(i64),
}

fn op_strategy() -> impl Strategy<Value = Op> {
    let interesting = prop_oneof![
        -5..5i64,
        // i16 boundaries (upgrade triggers).
        prop_oneof![
            Just(i16::MIN as i64 - 1),
            Just(i16::MIN as i64),
            Just(i16::MAX as i64),
            Just(i16::MAX as i64 + 1)
        ],
        // i32 boundaries.
        prop_oneof![
            Just(i32::MIN as i64 - 1),
            Just(i32::MIN as i64),
            Just(i32::MAX as i64),
            Just(i32::MAX as i64 + 1)
        ],
        // i64 extremes and negation edges.
        prop_oneof![
            Just(i64::MIN),
            Just(i64::MIN + 1),
            Just(i64::MAX),
            Just(-1),
            Just(0),
            Just(1)
        ],
        (-100_000..100_000i64),
        any::<i64>(),
    ];
    prop_oneof![
        interesting.clone().prop_map(Op::Add),
        interesting.prop_map(Op::Remove),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]
    #[test]
    fn intset_matches_c_op_by_op(ops in prop::collection::vec(op_strategy(), 0..200)) {
        let _guard = LOCK.lock().unwrap();
        // SAFETY: all blocks below are live and owned by the test; every C call
        // upholds its contract (valid pointers, in-range positions).
        unsafe {
            let mut r = rs::is_new();
            let mut c = intsetNew();
            assert!(!r.is_null() && !c.is_null());
            for op in ops {
                rust_trace_reset();
                oracle_trace_reset();
                match op {
                    Op::Add(v) => {
                        let mut rs_ok = 0u8;
                        r = rs::is_add(r, v, &mut rs_ok);
                        assert!(!r.is_null());
                        let mut c_ok = 0u8;
                        c = intsetAdd(c, v, &mut c_ok);
                        assert!(!c.is_null());
                        assert_eq!(rs_ok, c_ok, "add success differs for {v}");
                    }
                    Op::Remove(v) => {
                        let mut rs_ok = 0i32;
                        r = rs::is_remove(r, v, &mut rs_ok);
                        assert!(!r.is_null());
                        let mut c_ok = 0i32;
                        c = intsetRemove(c, v, &mut c_ok);
                        assert!(!c.is_null());
                        assert_eq!(rs_ok, c_ok, "remove success differs for {v}");
                    }
                }
                assert_eq!(rs_blob(r), c_blob(c), "blob differs after {op:?}");
                assert_eq!(rust_trace_take(), c_trace(), "alloc trace differs after {op:?}");
                assert_eq!(rs::is_len(r), intsetLen(c), "length differs after {op:?}");
                // Spot-check find agreement on the touched value and a probe.
                let v = match op {
                    Op::Add(v) | Op::Remove(v) => v,
                };
                assert_eq!(rs::is_find(r, v), intsetFind(c, v) != 0);
                assert_eq!(
                    rs::is_find(r, v.wrapping_add(1)),
                    intsetFind(c, v.wrapping_add(1)) != 0
                );
            }
            // Full walk agreement.
            let n = rs::is_len(r);
            for i in 0..n {
                let mut rv = 0i64;
                let mut cv = 0i64;
                assert_eq!(rs::is_get(r, i, &mut rv), intsetGet(c, i, &mut cv));
                assert_eq!(rv, cv, "element {i} differs");
            }
            assert_eq!(rs::is_get(r, n, &mut 0), 0);
            assert_eq!(intsetGet(c, n, &mut 0), 0);
            // Validation agreement (shallow and deep) on the final blob.
            let rb = rs_blob(r);
            let cb = c_blob(c);
            assert_eq!(rb, cb);
            for deep in [0, 1] {
                let r_valid = rs::is_validate_integrity(rb.as_ptr(), rb.len(), deep);
                let c_valid = intsetValidateIntegrity(cb.as_ptr(), cb.len(), deep) != 0;
                assert_eq!(r_valid, c_valid, "validate({deep}) differs");
            }
            // Random draws are members on both sides (streams differ by design).
            if n > 0 {
                for _ in 0..10 {
                    let rv = rs::is_random(r);
                    assert!(rs::is_find(r, rv), "rust random draw not a member");
                    let cv = intsetRandom(c);
                    assert!(intsetFind(c, cv) != 0, "C random draw not a member");
                }
                assert_eq!(rs::is_min(r), intsetMin(c));
                assert_eq!(rs::is_max(r), intsetMax(c));
            }
            // Dup preserves bytes on both sides.
            let rd = rs::is_dup(r);
            let cd = intsetDup(c);
            assert_eq!(rs_blob(rd), c_blob(cd));
            rs::is_free(rd);
            intsetFree(cd);
            rs::is_free(r);
            intsetFree(c);
        }
    }

    #[test]
    fn intset_value_encoding_matches_c(_x in 0..1u32) {
        let _guard = LOCK.lock().unwrap();
        // Boundary sweep: the encoding width must match C's static widths.
        assert_eq!(rs::test_only_value_encoding(0), 2);
        assert_eq!(rs::test_only_value_encoding(i16::MAX as i64), 2);
        assert_eq!(rs::test_only_value_encoding(i16::MAX as i64 + 1), 4);
        assert_eq!(rs::test_only_value_encoding(i32::MAX as i64 + 1), 8);
    }
}
