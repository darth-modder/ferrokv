//! Differential tests: the Rust entry port against Valkey 9.1.2's own entry.c,
//! compiled from `oracle/` by build.rs (test-only crate, never linked into the server).
//!
//! Random field/value/expiry triples across all 4 layouts (embedded TYPE_5/8, ptr sds,
//! stringRef) must agree on: layout kind, field/value bytes, expiry, `entryMemUsage` and
//! pointer stability of in-place updates. `entryMemUsage` is only comparable with an
//! exact-size allocator (the C shim always uses one); under jemalloc/mimalloc the Rust
//! port reports size classes, so that assertion is gated off there.
#![cfg(all(not(windows), not(miri)))]
#![allow(clippy::missing_safety_doc, clippy::too_many_arguments)]
// FUNNEL (ADR-0010 (c) step 1a H1): the oracle drives detached entries with
// no keyspace write handle, so it mints through the `__mint_unchecked` seam
// (workspace clippy.toml ban); scoped to this test-only crate (publish =
// false, never linked into production).
#![allow(clippy::disallowed_methods)]

extern crate encodings_oracle;

// Size-class allocators (jemalloc/mimalloc features): entries query the block's size
// class, so AccountedAllocator must be this binary's global allocator.
#[cfg(all(any(feature = "jemalloc", feature = "mimalloc"), not(miri)))]
alloc_acct::install_global_allocator!();

use encodings::entry as re;
use encodings::hashtable as rh;
use std::ffi::c_void;
use std::sync::{Mutex, MutexGuard};

unsafe extern "C" {
    fn ht_entry_create(
        f: *const u8,
        fl: usize,
        v: *const u8,
        vl: usize,
        expiry: i64,
        has_expiry: std::ffi::c_int,
    ) -> *mut c_void;
    fn ht_entry_free(e: *mut c_void);
    fn ht_entry_update(
        e: *mut c_void,
        v: *const u8,
        vl: usize,
        has_value: std::ffi::c_int,
        expiry: i64,
        has_expiry: std::ffi::c_int,
    ) -> *mut c_void;
    fn ht_entry_update_ref(
        e: *mut c_void,
        v: *const u8,
        vl: usize,
        expiry: i64,
        has_expiry: std::ffi::c_int,
    ) -> *mut c_void;
    fn ht_entry_set_expiry(e: *mut c_void, expiry: i64, has_expiry: std::ffi::c_int)
    -> *mut c_void;
    fn ht_entry_layout(e: *mut c_void) -> std::ffi::c_int;
    fn ht_entry_field(e: *mut c_void, len: *mut usize) -> *const u8;
    fn ht_entry_value(e: *mut c_void, len: *mut usize) -> *const u8;
    fn ht_entry_expiry(e: *mut c_void) -> i64;
    #[cfg(not(any(feature = "jemalloc", feature = "mimalloc")))]
    fn ht_entry_mem(e: *mut c_void) -> usize;
    fn ht_entry_is_expired(e: *mut c_void) -> std::ffi::c_int;
    fn ht_test_set_time(now: i64);
}

static GLOBAL: Mutex<()> = Mutex::new(());
fn guard() -> MutexGuard<'static, ()> {
    GLOBAL.lock().unwrap_or_else(|e| e.into_inner())
}

fn r_layout(e: *const re::Entry) -> i32 {
    // SAFETY: tables/entries are live under the oracle lock (see module docs).
    if unsafe { re::entry_has_string_ref(e) } {
        return 3;
    }
    // SAFETY: tables/entries are live under the oracle lock (see module docs).
    if !unsafe { re::entry_has_embedded_value(e) } {
        return 2;
    }
    // SAFETY: tables/entries are live under the oracle lock (see module docs).
    if unsafe { re::entry_field_sds_type(e) } == re::SDS_TYPE_5 {
        0
    } else {
        1
    }
}

fn c_bytes(
    f: unsafe extern "C" fn(*mut c_void, *mut usize) -> *const u8,
    e: *mut c_void,
) -> Vec<u8> {
    let mut len = 0usize;
    let p = unsafe { f(e, &mut len) };
    if p.is_null() {
        return Vec::new();
    }
    // SAFETY: inspector returns live entry bytes (harness contract).
    unsafe { std::slice::from_raw_parts(p, len).to_vec() }
}

fn check_pair(c: *mut c_void, r: *const re::Entry, ctx: &str) {
    assert_eq!(unsafe { ht_entry_layout(c) }, r_layout(r), "layout {ctx}");
    assert_eq!(
        c_bytes(ht_entry_field, c),
        unsafe { re::entry_get_field_bytes(r).to_vec() },
        "field {ctx}"
    );
    assert_eq!(
        c_bytes(ht_entry_value, c),
        unsafe { re::entry_get_value_bytes(r).to_vec() },
        "value {ctx}"
    );
    assert_eq!(
        unsafe { ht_entry_expiry(c) },
        // SAFETY: tables/entries are live under the oracle lock (see module docs).
        unsafe { re::entry_get_expiry(r) },
        "expiry {ctx}"
    );
    #[cfg(not(any(feature = "jemalloc", feature = "mimalloc")))]
    assert_eq!(
        unsafe { ht_entry_mem(c) },
        // SAFETY: tables/entries are live under the oracle lock (see module docs).
        unsafe { re::entry_mem_usage(r) },
        "mem {ctx}"
    );
}

fn bytes_of(len: usize, seed: u8) -> Vec<u8> {
    (0..len)
        .map(|i| seed.wrapping_add((i * 31) as u8))
        .collect()
}

/// Mint a detached-entry handle for the oracle (test-only seam; production
/// code mints through `TableMut` probes).
///
/// # Safety
/// `e` is a live entry under the oracle lock (see module docs).
unsafe fn mh(e: *const re::Entry) -> rh::EntryMut<'static> {
    // SAFETY: by the contract.
    unsafe { rh::EntryMut::__mint_unchecked(e as *mut c_void) }
}

#[test]
fn entry_layouts_and_updates_match_c() {
    let _g = guard();
    unsafe { ht_test_set_time(5000) };
    let fields: Vec<Vec<u8>> = [0, 1, 5, 31, 32, 33, 100]
        .iter()
        .map(|&n| bytes_of(n, 0xA0))
        .collect();
    let values: Vec<Vec<u8>> = [0, 1, 10, 60, 100, 118, 119, 120, 200, 500]
        .iter()
        .map(|&n| bytes_of(n, 0x3C))
        .collect();
    let expiries: Vec<Option<i64>> = vec![None, Some(0), Some(4999), Some(5000), Some(123456789)];
    for f in fields.iter() {
        for v in values.iter() {
            for exp in expiries.iter().copied() {
                let (expiry, has) = match exp {
                    Some(e) => (e, 1),
                    None => (0, 0),
                };
                let ctx = format!("f={} v={} exp={:?}", f.len(), v.len(), exp);
                // Create.
                let mut c = unsafe {
                    ht_entry_create(f.as_ptr(), f.len(), v.as_ptr(), v.len(), expiry, has)
                };
                let mut r = re::entry_create(f, v, exp.unwrap_or(re::EXPIRY_NONE));
                check_pair(c, r.as_ptr(), &format!("create {ctx}"));
                // Expiry query at the frozen clock.
                assert_eq!(
                    unsafe { ht_entry_is_expired(c) != 0 },
                    // SAFETY: tables/entries are live under the oracle lock (see module docs).
                    unsafe { re::entry_is_expired(r.as_ptr(), 5000) },
                    "is_expired {ctx}"
                );
                // Update to a different value, keeping expiry.
                let v2 = bytes_of((v.len() + 7) % 300, 0x51);
                let cur = unsafe { ht_entry_expiry(c) };
                let c2 = unsafe { ht_entry_update(c, v2.as_ptr(), v2.len(), 1, cur, 1) };
                // SAFETY: tables/entries are live under the oracle lock (see module docs).
                let r2 = unsafe { re::entry_update(mh(r.as_ptr()), Some(&v2), cur) };
                // Pointer stability of the [3/4, current] in-place rule depends on
                // size classes: the C shim reports exact request sizes while the Rust
                // port (like C in production) sees the allocator's size class.
                #[cfg(not(any(feature = "jemalloc", feature = "mimalloc")))]
                assert_eq!((c2 == c), (r2.as_ptr() == r.as_ptr()), "in-place {ctx}");
                (c, r) = (c2, r2);
                check_pair(c, r.as_ptr(), &format!("update {ctx}"));
                // Expiry-only change (value handed over, not duplicated).
                let new_exp = if has == 1 { re::EXPIRY_NONE } else { 424242 };
                let c3 = unsafe {
                    ht_entry_update(
                        c,
                        std::ptr::null(),
                        0,
                        0,
                        new_exp,
                        if has == 1 { 0 } else { 1 },
                    )
                };
                // SAFETY: tables/entries are live under the oracle lock (see module docs).
                let r3 = unsafe { re::entry_update(mh(r.as_ptr()), None, new_exp) };
                // Both keep the value sds alive across the rebuild (no use-after-free):
                check_pair(c3, r3.as_ptr(), &format!("expiry-only {ctx}"));
                // Back to an embedded-friendly small value with no expiry.
                let c4 = unsafe { ht_entry_update(c3, v.as_ptr(), v.len(), 1, 0, 0) };
                // SAFETY: tables/entries are live under the oracle lock (see module docs).
                let r4 = unsafe { re::entry_update(mh(r3.as_ptr()), Some(v), re::EXPIRY_NONE) };
                check_pair(c4, r4.as_ptr(), &format!("shrink {ctx}"));
                unsafe { ht_entry_free(c4) };
                // SAFETY: tables/entries are live under the oracle lock (see module docs).
                unsafe { re::entry_free(r4.into_raw()) };
            }
        }
    }
}

#[test]
fn entry_expiry_boundary_matches_c() {
    let _g = guard();
    // C timestampIsExpired is `now > when`: expiry == now is NOT expired.
    // Any negative expiry (not just EXPIRY_NONE) means no expiration.
    for (expiry, now, expect) in [
        (4999i64, 5000i64, true),
        (5000, 5000, false),
        (5001, 5000, false),
        (0, 0, false),
        (0, 1, true),
        (-1, 5000, false),
        (-2, 5000, false),
        (-100, 0, false),
        (i64::MIN, i64::MAX, false),
    ] {
        let ctx = format!("expiry={expiry} now={now}");
        unsafe { ht_test_set_time(now) };
        let c = unsafe { ht_entry_create(b"f".as_ptr(), 1, b"v".as_ptr(), 1, expiry, 1) };
        let r = re::entry_create(b"f", b"v", expiry);
        let rc = unsafe { ht_entry_is_expired(c) != 0 };
        // SAFETY: tables/entries are live under the oracle lock (see module docs).
        let rr = unsafe { re::entry_is_expired(r.as_ptr(), now) };
        assert_eq!((rc, rr), (expect, expect), "boundary {ctx}");
        unsafe { ht_entry_free(c) };
        // SAFETY: tables/entries are live under the oracle lock (see module docs).
        unsafe { re::entry_free(r.into_raw()) };
    }
    unsafe { ht_test_set_time(5000) };
}

#[test]
fn entry_string_ref_matches_c() {
    let _g = guard();
    // External buffers backing the stringRefs (never freed while entries live).
    let ext_c = bytes_of(40, 0xE0);
    let ext_r: &'static [u8] = Box::leak(bytes_of(40, 0xE0).into_boxed_slice());
    assert_eq!(ext_c, ext_r);
    for (flen, has_exp) in [(3usize, 0), (40, 1), (100, 0)] {
        let f = bytes_of(flen, 0xF0);
        let ctx = format!("f={flen} exp={has_exp}");
        let mut c = unsafe { ht_entry_create(f.as_ptr(), f.len(), b"seed".as_ptr(), 4, 0, 0) };
        let mut r = re::entry_create(&f, b"seed", re::EXPIRY_NONE);
        c = unsafe { ht_entry_update_ref(c, ext_c.as_ptr(), ext_c.len(), 777, has_exp) };
        // SAFETY: tables/entries are live under the oracle lock (see module docs).
        r = unsafe {
            re::entry_update_as_string_ref(
                mh(r.as_ptr()),
                ext_r.as_ptr(),
                ext_r.len(),
                if has_exp == 1 { 777 } else { re::EXPIRY_NONE },
            )
        };
        check_pair(c, r.as_ptr(), &format!("ref {ctx}"));
        // Update the value through the ref path (in place, same pointer).
        let c2 = unsafe { ht_entry_update_ref(c, ext_c.as_ptr(), ext_c.len(), 778, has_exp) };
        // SAFETY: tables/entries are live under the oracle lock (see module docs).
        let r2 = unsafe {
            re::entry_update_as_string_ref(
                mh(r.as_ptr()),
                ext_r.as_ptr(),
                ext_r.len(),
                if has_exp == 1 { 778 } else { re::EXPIRY_NONE },
            )
        };
        assert_eq!((c2 == c), (r2.as_ptr() == r.as_ptr()), "ref in-place {ctx}");
        check_pair(c2, r2.as_ptr(), &format!("ref update {ctx}"));
        // SetExpiry on a ref entry.
        let c3 = unsafe { ht_entry_set_expiry(c2, 999, 1) };
        // SAFETY: tables/entries are live under the oracle lock (see module docs).
        let r3 = unsafe { re::entry_set_expiry(mh(r2.as_ptr()), 999) };
        check_pair(c3, r3.as_ptr(), &format!("ref expiry {ctx}"));
        unsafe { ht_entry_free(c3) };
        // SAFETY: tables/entries are live under the oracle lock (see module docs).
        unsafe { re::entry_free(r3.into_raw()) };
    }
}
