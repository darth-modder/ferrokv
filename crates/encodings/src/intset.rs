//! Exact port of valkey-9.1.2 `intset.c` (+ `intset.h`).
//!
//! A sorted set of integers in one flat block: `[u32 encoding][u32 length][elements...]`.
//! The header fields and the elements are stored little-endian, which is exactly what the
//! C code produces on little-endian machines (`memrev*ifbe` are no-ops there); the RDB
//! blob of an intset is this block verbatim, so blobs save and cross-load byte-identical
//! with Valkey. Deviations from C (behavior-preserving):
//! * `is_random` draws from a SplitMix64 stream (seedable for tests) instead of libc
//!   `rand()`: exact random streams are not comparable with C; membership and uniformity
//!   properties are tested instead (same deviation as the hashtable port).
//! * Allocation mirrors `listpack.rs` (`realloc` growth, size-class requests under
//!   jemalloc/mimalloc): the block layout and every request size match C's
//!   `sizeof(intset) + len * encoding`.
//!
//! Like the rest of this crate the block is a bare `*mut u8` (no Box/Vec wrapper) that
//! grows by exact `realloc`, exactly as Valkey does. Every `unsafe` block carries a
//! `// SAFETY:` comment.

// port of valkey-9.1.2 intset.c
use std::alloc::{self, Layout};
use std::cell::Cell;
use std::ptr::NonNull;

use crate::hashtable::hashtable_random_u32;

// Note that these encodings are ordered, so:
// INTSET_ENC_INT16 < INTSET_ENC_INT32 < INTSET_ENC_INT64.
// port of valkey-9.1.2 intset.c
pub const INTSET_ENC_INT16: u8 = 2;
pub const INTSET_ENC_INT32: u8 = 4;
pub const INTSET_ENC_INT64: u8 = 8;

/// Header size (`sizeof(intset)` in C on 64-bit: two u32s, `contents[]` is zero-sized).
pub const INTSET_HDR_SIZE: usize = 8;

// ---------------------------------------------------------------------------------------
// Allocation (mirrors listpack.rs: exact-request trace, size-class requests)
// ---------------------------------------------------------------------------------------

thread_local! {
    static ALLOC_TRACE: Cell<Option<fn(usize)>> = const { Cell::new(None) };
}

/// Test-only hook recording every allocation *request* size (as for the listpack oracle).
pub fn set_alloc_trace_hook(hook: Option<fn(usize)>) {
    ALLOC_TRACE.with(|c| c.set(hook));
}

#[inline]
fn trace_request(n: usize) {
    if let Some(hook) = ALLOC_TRACE.with(Cell::get) {
        hook(n);
    }
}

fn layout(n: usize) -> Layout {
    match Layout::from_size_align(n.max(1), 1) {
        Ok(l) => l,
        Err(_) => alloc::handle_alloc_error(Layout::new::<u8>()),
    }
}

fn request_size(sz: usize) -> usize {
    alloc_acct::usable_size(layout(sz))
}

// SAFETY: `p` is a live, non-null block of this module's allocator with layout size `n`.
unsafe fn adopt_real_size(mut p: *mut u8, mut n: usize) -> *mut u8 {
    for _ in 0..4 {
        // SAFETY: `p` is live (function contract / previous iteration).
        let real = unsafe { alloc_acct::block_usable_size(p, n) };
        debug_assert!(real >= n);
        if real == n {
            return p;
        }
        // SAFETY: `p` has layout size `n`; `real` is the block's capacity.
        let q = unsafe { alloc::realloc(p, layout(n), real) };
        if q.is_null() {
            alloc::handle_alloc_error(layout(real));
        }
        p = q;
        n = real;
    }
    p
}

/// `zmalloc`-equivalent for this module. Null on OOM.
unsafe fn is_malloc(sz: usize) -> *mut u8 {
    alloc_acct::require_accounted_global_allocator();
    trace_request(sz);
    let n = request_size(sz);
    // SAFETY: the layout has non-zero size.
    let p = unsafe { alloc::alloc(layout(n)) };
    if p.is_null() {
        return p;
    }
    // SAFETY: a non-null result is a live block with layout size `n`.
    unsafe { adopt_real_size(p, n) }
}

/// `zrealloc`-equivalent for this module. Null on OOM (the old block is then still live).
///
/// # Safety
/// `p` is a live block of this module with usable size `old_size`.
unsafe fn is_realloc(p: *mut u8, old_size: usize, sz: usize) -> *mut u8 {
    trace_request(sz);
    let n = request_size(sz);
    // SAFETY: `p` is live with a layout of exactly `old_size` bytes; `n` is non-zero.
    let q = unsafe { alloc::realloc(p, layout(old_size), n) };
    if q.is_null() {
        return q;
    }
    // SAFETY: a non-null result is a live block whose layout size is `n`.
    unsafe { adopt_real_size(q, n) }
}

/// Usable size of a live block.
///
/// # Safety
/// `p` is a live block of this module; `hint` is its current logical size.
unsafe fn is_malloc_size(p: *mut u8, hint: usize) -> usize {
    // SAFETY: live block of this module (caller contract).
    unsafe { alloc_acct::block_usable_size(p, hint) }
}

// ---------------------------------------------------------------------------------------
// Header access
// ---------------------------------------------------------------------------------------

#[inline]
unsafe fn get_encoding(p: *const u8) -> u8 {
    // SAFETY: the 8-byte header is inside every block.
    unsafe {
        let v = u32::from_le_bytes([*p, *p.add(1), *p.add(2), *p.add(3)]);
        debug_assert!(v == 2 || v == 4 || v == 8);
        v as u8
    }
}

#[inline]
unsafe fn set_encoding(p: *mut u8, enc: u8) {
    // SAFETY: the 8-byte header is inside every block.
    unsafe {
        let v = (enc as u32).to_le_bytes();
        *p = v[0];
        *p.add(1) = v[1];
        *p.add(2) = v[2];
        *p.add(3) = v[3];
    }
}

#[inline]
unsafe fn get_length(p: *const u8) -> u32 {
    // SAFETY: the 8-byte header is inside every block.
    unsafe { u32::from_le_bytes([*p.add(4), *p.add(5), *p.add(6), *p.add(7)]) }
}

#[inline]
unsafe fn set_length(p: *mut u8, len: u32) {
    // SAFETY: the 8-byte header is inside every block.
    unsafe {
        let v = len.to_le_bytes();
        *p.add(4) = v[0];
        *p.add(5) = v[1];
        *p.add(6) = v[2];
        *p.add(7) = v[3];
    }
}

// port of valkey-9.1.2 intset.c:_intsetValueEncoding
fn value_encoding(v: i64) -> u8 {
    if v < i32::MIN as i64 || v > i32::MAX as i64 {
        INTSET_ENC_INT64
    } else if v < i16::MIN as i64 || v > i16::MAX as i64 {
        INTSET_ENC_INT32
    } else {
        INTSET_ENC_INT16
    }
}

// port of valkey-9.1.2 intset.c:_intsetGetEncoded
//
// SAFETY: `pos < length` elements of `enc` width follow the header.
unsafe fn get_encoded(is: *const u8, pos: usize, enc: u8) -> i64 {
    // SAFETY: by the contract; elements are stored little-endian.
    unsafe {
        let base = is.add(INTSET_HDR_SIZE);
        match enc {
            INTSET_ENC_INT64 => {
                let mut b = [0u8; 8];
                std::ptr::copy_nonoverlapping(base.add(pos * 8), b.as_mut_ptr(), 8);
                i64::from_le_bytes(b)
            }
            INTSET_ENC_INT32 => {
                let mut b = [0u8; 4];
                std::ptr::copy_nonoverlapping(base.add(pos * 4), b.as_mut_ptr(), 4);
                i32::from_le_bytes(b) as i64
            }
            _ => {
                debug_assert_eq!(enc, INTSET_ENC_INT16);
                let mut b = [0u8; 2];
                std::ptr::copy_nonoverlapping(base.add(pos * 2), b.as_mut_ptr(), 2);
                i16::from_le_bytes(b) as i64
            }
        }
    }
}

// port of valkey-9.1.2 intset.c:_intsetGet
//
// SAFETY: `pos` is in range of the live block `is`.
unsafe fn get_at(is: *const u8, pos: usize) -> i64 {
    // SAFETY: by the contract; the header is readable.
    unsafe { get_encoded(is, pos, get_encoding(is)) }
}

// port of valkey-9.1.2 intset.c:_intsetSet
//
// SAFETY: `pos` is in range of the live block `is` with room for `value`'s width.
unsafe fn set_at(is: *mut u8, pos: usize, value: i64) {
    // SAFETY: by the contract; elements are stored little-endian like C-on-LE.
    unsafe {
        let enc = get_encoding(is);
        let base = is.add(INTSET_HDR_SIZE);
        match enc {
            INTSET_ENC_INT64 => {
                let b = value.to_le_bytes();
                std::ptr::copy_nonoverlapping(b.as_ptr(), base.add(pos * 8), 8);
            }
            INTSET_ENC_INT32 => {
                let b = (value as i32).to_le_bytes();
                std::ptr::copy_nonoverlapping(b.as_ptr(), base.add(pos * 4), 4);
            }
            _ => {
                debug_assert_eq!(enc, INTSET_ENC_INT16);
                let b = (value as i16).to_le_bytes();
                std::ptr::copy_nonoverlapping(b.as_ptr(), base.add(pos * 2), 2);
            }
        }
    }
}

// port of valkey-9.1.2 intset.c:intsetNew. Null on OOM.
pub fn is_new() -> *mut u8 {
    // SAFETY: fresh block; the header fits in the 8-byte request.
    unsafe {
        let is = is_malloc(INTSET_HDR_SIZE);
        if is.is_null() {
            return is;
        }
        set_encoding(is, INTSET_ENC_INT16);
        set_length(is, 0);
        is
    }
}

// port of valkey-9.1.2 intset.c:intsetResize. Null on OOM (old block still live).
//
// SAFETY: `is` is a live block of this module with usable size `old_usable`.
unsafe fn is_resize(is: *mut u8, old_usable: usize, len: u32) -> *mut u8 {
    // SAFETY: by the contract.
    unsafe {
        let enc = get_encoding(is);
        let sz = INTSET_HDR_SIZE + len as usize * enc as usize;
        debug_assert!(sz <= usize::MAX - INTSET_HDR_SIZE);
        is_realloc(is, old_usable, sz)
    }
}

// port of valkey-9.1.2 intset.c:intsetSearch
//
// SAFETY: `is` is a live block.
unsafe fn is_search(is: *const u8, value: i64, pos: Option<&mut u32>) -> bool {
    // SAFETY: by the contract.
    unsafe {
        let len = get_length(is);
        if len == 0 {
            if let Some(p) = pos {
                *p = 0;
            }
            return false;
        }
        if value > get_at(is, (len - 1) as usize) {
            if let Some(p) = pos {
                *p = len;
            }
            return false;
        } else if value < get_at(is, 0) {
            if let Some(p) = pos {
                *p = 0;
            }
            return false;
        }
        let mut min: i64 = 0;
        let mut max: i64 = len as i64 - 1;
        let mut mid: i64 = -1;
        let mut cur: i64 = -1;
        while max >= min {
            mid = ((min as u64).wrapping_add(max as u64) >> 1) as i64;
            cur = get_at(is, mid as usize);
            if value > cur {
                min = mid + 1;
            } else if value < cur {
                max = mid - 1;
            } else {
                break;
            }
        }
        if value == cur {
            if let Some(p) = pos {
                *p = mid as u32;
            }
            true
        } else {
            if let Some(p) = pos {
                *p = min as u32;
            }
            false
        }
    }
}

// port of valkey-9.1.2 intset.c:intsetUpgradeAndAdd
//
// SAFETY: `is` is a live block of this module with usable size `old_usable`;
// `value` needs a wider encoding than the block's. Null on OOM: the old block
// is not freed, but its header already carries the new (wider) encoding while
// its data is still narrow (C writes the encoding first too), so it is no
// longer a usable set — callers only propagate the failure, never reuse it.
unsafe fn is_upgrade_and_add(is: *mut u8, old_usable: usize, value: i64) -> *mut u8 {
    // SAFETY: by the contract.
    unsafe {
        let curenc = get_encoding(is);
        let newenc = value_encoding(value);
        let length = get_length(is) as usize;
        let prepend = if value < 0 { 1 } else { 0 };
        set_encoding(is, newenc);
        let is = is_resize(is, old_usable, length as u32 + 1);
        if is.is_null() {
            return is;
        }
        let mut i = length;
        while i > 0 {
            i -= 1;
            let v = get_encoded(is, i, curenc);
            set_at(is, i + prepend, v);
        }
        if prepend != 0 {
            set_at(is, 0, value);
        } else {
            set_at(is, length, value);
        }
        set_length(is, length as u32 + 1);
        is
    }
}

unsafe fn is_move_tail(is: *mut u8, from: u32, to: u32) {
    // SAFETY: `[from, length)` elements are live; `[to, ...)` has room (resize grew first).
    unsafe {
        let len = get_length(is);
        let bytes = (len - from) as usize;
        let enc = get_encoding(is);
        let base = is.add(INTSET_HDR_SIZE);
        match enc {
            INTSET_ENC_INT64 => {
                let src = base.add(from as usize * 8);
                let dst = base.add(to as usize * 8);
                std::ptr::copy(src, dst, bytes * 8);
            }
            INTSET_ENC_INT32 => {
                let src = base.add(from as usize * 4);
                let dst = base.add(to as usize * 4);
                std::ptr::copy(src, dst, bytes * 4);
            }
            _ => {
                let src = base.add(from as usize * 2);
                let dst = base.add(to as usize * 2);
                std::ptr::copy(src, dst, bytes * 2);
            }
        }
    }
}

// port of valkey-9.1.2 intset.c:intsetAdd. Returns the (possibly moved) block; null on
// OOM (old block still live). `*success` is 1 when the value was added.
///
/// # Safety
/// `is` is a live block of this module.
pub unsafe fn is_add(mut is: *mut u8, value: i64, success: &mut u8) -> *mut u8 {
    // SAFETY: by the contract.
    unsafe {
        *success = 1;
        let valenc = value_encoding(value);
        let old_usable = is_malloc_size(
            is,
            INTSET_HDR_SIZE + get_length(is) as usize * get_encoding(is) as usize,
        );
        if valenc > get_encoding(is) {
            return is_upgrade_and_add(is, old_usable, value);
        }
        let mut pos = 0u32;
        if is_search(is, value, Some(&mut pos)) {
            *success = 0;
            return is;
        }
        let len = get_length(is);
        is = is_resize(is, old_usable, len + 1);
        if is.is_null() {
            return is;
        }
        if pos < len {
            is_move_tail(is, pos, pos + 1);
        }
        set_at(is, pos as usize, value);
        set_length(is, len + 1);
        is
    }
}

// port of valkey-9.1.2 intset.c:intsetRemove. Returns the (possibly moved) block; null on
// OOM (old block still live, only when shrinking fails to allocate).
///
/// # Safety
/// `is` is a live block of this module.
pub unsafe fn is_remove(mut is: *mut u8, value: i64, success: &mut i32) -> *mut u8 {
    // SAFETY: by the contract.
    unsafe {
        *success = 0;
        let valenc = value_encoding(value);
        if valenc <= get_encoding(is) {
            let mut pos = 0u32;
            if is_search(is, value, Some(&mut pos)) {
                let len = get_length(is);
                *success = 1;
                if pos < len - 1 {
                    is_move_tail(is, pos + 1, pos);
                }
                let old_usable = is_malloc_size(
                    is,
                    INTSET_HDR_SIZE + len as usize * get_encoding(is) as usize,
                );
                is = is_resize(is, old_usable, len - 1);
                if !is.is_null() {
                    set_length(is, len - 1);
                }
                // On OOM `is` is null and the old block (still length `len`)
                // is live, but it is not a valid set anymore: when the removed
                // slot was not the last one the tail was already moved, so the
                // last slot duplicates its predecessor while the length still
                // covers it (removing the last slot moves nothing, but the
                // length is equally stale). C fails the same way (realloc
                // failure keeps the moved old block); callers only propagate
                // the failure, never reuse the block.
                return is;
            }
        }
        is
    }
}

// port of valkey-9.1.2 intset.c:intsetFind
///
/// # Safety
/// `is` is a live block.
pub unsafe fn is_find(is: *const u8, value: i64) -> bool {
    // SAFETY: by the contract.
    unsafe { value_encoding(value) <= get_encoding(is) && is_search(is, value, None) }
}

// port of valkey-9.1.2 intset.c:intsetRandom
///
/// # Safety
/// `is` is a live non-empty block.
pub unsafe fn is_random(is: *const u8) -> i64 {
    // SAFETY: by the contract; length > 0 (C asserts).
    unsafe {
        let len = get_length(is);
        debug_assert!(len > 0);
        // SplitMix-style draw via the shared hashtable RNG (C uses rand();
        // exact streams are not comparable, membership is what matters).
        let r = hashtable_random_u32() as u64 % len as u64;
        get_at(is, r as usize)
    }
}

// port of valkey-9.1.2 intset.c:intsetMax
///
/// # Safety
/// `is` is a live non-empty block.
pub unsafe fn is_max(is: *const u8) -> i64 {
    // SAFETY: by the contract.
    unsafe {
        let len = get_length(is);
        debug_assert!(len > 0);
        get_at(is, (len - 1) as usize)
    }
}

// port of valkey-9.1.2 intset.c:intsetMin
///
/// # Safety
/// `is` is a live non-empty block.
pub unsafe fn is_min(is: *const u8) -> i64 {
    // SAFETY: by the contract.
    unsafe { get_at(is, 0) }
}

// port of valkey-9.1.2 intset.c:intsetGet. 1 in range, 0 out of range.
///
/// # Safety
/// `is` is a live block; `value` is writable.
pub unsafe fn is_get(is: *const u8, pos: u32, value: *mut i64) -> u8 {
    // SAFETY: by the contract.
    unsafe {
        if pos < get_length(is) {
            *value = get_at(is, pos as usize);
            1
        } else {
            0
        }
    }
}

// port of valkey-9.1.2 intset.c:intsetLen
///
/// # Safety
/// `is` is a live block.
pub unsafe fn is_len(is: *const u8) -> u32 {
    // SAFETY: by the contract.
    unsafe { get_length(is) }
}

// port of valkey-9.1.2 intset.c:intsetBlobLen
///
/// # Safety
/// `is` is a live block.
pub unsafe fn is_blob_len(is: *const u8) -> usize {
    // SAFETY: by the contract.
    unsafe { INTSET_HDR_SIZE + get_length(is) as usize * get_encoding(is) as usize }
}

// port of valkey-9.1.2 intset.c:intsetValidateIntegrity (`deep` checks order + dups).
///
/// # Safety
/// `p..p+size` is readable.
pub unsafe fn is_validate_integrity(p: *const u8, size: usize, deep: i32) -> bool {
    // SAFETY: by the contract; header read first after the size gate.
    unsafe {
        if size < INTSET_HDR_SIZE {
            return false;
        }
        let enc = u32::from_le_bytes([*p, *p.add(1), *p.add(2), *p.add(3)]);
        let record_size = match enc {
            8 => 8usize,
            4 => 4usize,
            2 => 2usize,
            _ => return false,
        };
        let count = u32::from_le_bytes([*p.add(4), *p.add(5), *p.add(6), *p.add(7)]);
        if INTSET_HDR_SIZE + count as usize * record_size != size {
            return false;
        }
        if count == 0 {
            return false;
        }
        if deep == 0 {
            return true;
        }
        let mut prev = get_encoded(p, 0, enc as u8);
        let mut i = 1u32;
        while i < count {
            let cur = get_encoded(p, i as usize, enc as u8);
            if cur <= prev {
                return false;
            }
            prev = cur;
            i += 1;
        }
        true
    }
}

/// `intsetFree`. Null is ignored.
///
/// # Safety
/// `is` is null or a live block of this module owned by the caller.
pub unsafe fn is_free(is: *mut u8) {
    if is.is_null() {
        return;
    }
    // SAFETY: live block of this module; logical size from the header.
    unsafe {
        let hint = INTSET_HDR_SIZE + get_length(is) as usize * get_encoding(is) as usize;
        let size = is_malloc_size(is, hint);
        alloc::dealloc(is, layout(size));
    }
}

// port of valkey-9.1.2 intset.c:intsetDup. Null (OOM) when the input is null.
///
/// # Safety
/// `is` is null or a live block.
pub unsafe fn is_dup(is: *const u8) -> *mut u8 {
    if is.is_null() {
        return is_new();
    }
    // SAFETY: `is` is a live block.
    unsafe {
        let size = is_blob_len(is);
        let copy = is_malloc(size);
        if copy.is_null() {
            return copy;
        }
        std::ptr::copy_nonoverlapping(is, copy, size);
        copy
    }
}

/// O(1) bytes held by the allocation (usable size), for memory accounting.
///
/// # Safety
/// `is` is a live block.
pub unsafe fn is_alloc_bytes(is: *const u8) -> usize {
    // SAFETY: live block of this module.
    unsafe {
        let p = is as *mut u8;
        is_malloc_size(
            p,
            INTSET_HDR_SIZE + get_length(is) as usize * get_encoding(is) as usize,
        )
    }
}

/// The block as a byte slice (RDB save writes it verbatim).
///
/// # Safety
/// `is` is a live block unmutated for the borrow.
pub unsafe fn is_as_slice<'a>(is: *const u8) -> &'a [u8] {
    // SAFETY: by the contract.
    unsafe { std::slice::from_raw_parts(is, is_blob_len(is)) }
}

/// Builds an intset block from raw bytes (RDB load / DUMP), after validation.
///
/// Returns null when `bytes` is not a valid non-empty intset blob.
pub fn is_from_bytes(bytes: &[u8]) -> *mut u8 {
    // SAFETY: `bytes` is readable for the call.
    if unsafe { !is_validate_integrity(bytes.as_ptr(), bytes.len(), 1) } {
        return std::ptr::null_mut();
    }
    // SAFETY: validated above; fresh block copy.
    unsafe {
        let copy = is_malloc(bytes.len());
        if copy.is_null() {
            return copy;
        }
        std::ptr::copy_nonoverlapping(bytes.as_ptr(), copy, bytes.len());
        copy
    }
}

/// Test-only: the required encoding width of `v` (port of `testOnlyIntsetValueEncoding`).
pub fn test_only_value_encoding(v: i64) -> u8 {
    value_encoding(v)
}

/// The intset contents as a sorted vec (tests, SPOP/SRANDMEMBER helpers stay in keyspace).
///
/// # Safety
/// `is` is a live block.
pub unsafe fn is_to_sorted_vec(is: *const u8) -> Vec<i64> {
    // SAFETY: by the contract.
    unsafe {
        let len = get_length(is) as usize;
        let mut out = Vec::with_capacity(len);
        let mut i = 0;
        while i < len {
            out.push(get_at(is, i));
            i += 1;
        }
        out
    }
}

/// Pointer newtype helpers for the value registry.
pub fn is_boxed(is: *mut u8) -> Option<NonNull<u8>> {
    NonNull::new(is)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_intset_header() {
        let is = is_new();
        assert!(!is.is_null());
        // SAFETY: fresh live block.
        unsafe {
            assert_eq!(is_len(is), 0);
            assert_eq!(is_blob_len(is), INTSET_HDR_SIZE);
            // An empty blob is invalid (C rejects count == 0), like Valkey.
            assert!(!is_validate_integrity(is, INTSET_HDR_SIZE, 1));
            is_free(is);
        }
    }

    #[test]
    fn add_find_remove_sorted() {
        // SAFETY: all blocks below are live and owned by the test.
        unsafe {
            let mut is = is_new();
            let mut ok = 0u8;
            for v in [5i64, -3, 100_000, 5, -3, 1 << 40, -(1 << 40)] {
                is = is_add(is, v, &mut ok);
                assert!(!is.is_null());
            }
            // 5 unique values added (dup 5/-3 rejected).
            assert_eq!(is_len(is), 5);
            for v in [5i64, -3, 100_000, 1 << 40, -(1 << 40)] {
                assert!(is_find(is, v));
            }
            assert!(!is_find(is, 6));
            assert_eq!(
                is_to_sorted_vec(is),
                vec![-(1 << 40), -3, 5, 100_000, 1 << 40]
            );
            // Encoding upgraded to 64-bit.
            assert_eq!(get_encoding(is), INTSET_ENC_INT64);
            // Deep validation passes on the live blob.
            let blob = is_as_slice(is).to_vec();
            assert!(is_validate_integrity(blob.as_ptr(), blob.len(), 1));
            let mut gone = 0i32;
            is = is_remove(is, 5, &mut gone);
            assert_eq!(gone, 1);
            assert!(!is_find(is, 5));
            assert_eq!(is_len(is), 4);
            is = is_remove(is, 5, &mut gone);
            assert_eq!(gone, 0);
            is_free(is);
        }
    }

    #[test]
    fn encoding_upgrades_match_c() {
        // SAFETY: live owned blocks.
        unsafe {
            let mut is = is_new();
            let mut ok = 0u8;
            is = is_add(is, 100, &mut ok);
            assert_eq!(get_encoding(is), INTSET_ENC_INT16);
            is = is_add(is, 100_000, &mut ok);
            assert_eq!(get_encoding(is), INTSET_ENC_INT32);
            is = is_add(is, 1 << 40, &mut ok);
            assert_eq!(get_encoding(is), INTSET_ENC_INT64);
            // Prepend path (negative upgrade value).
            let mut is2 = is_new();
            is2 = is_add(is2, 10, &mut ok);
            is2 = is_add(is2, -(1 << 40), &mut ok);
            assert_eq!(is_to_sorted_vec(is2), vec![-(1 << 40), 10]);
            is_free(is);
            is_free(is2);
        }
    }

    #[test]
    fn hostile_blobs_rejected() {
        // SAFETY: static buffers are readable for the calls.
        unsafe {
            assert!(!is_validate_integrity(std::ptr::null(), 0, 1));
            // Bad encoding.
            let bad = [7u8, 0, 0, 0, 1, 0, 0, 0, 0, 0];
            assert!(!is_validate_integrity(bad.as_ptr(), bad.len(), 1));
            // Size mismatch.
            let short = [2u8, 0, 0, 0, 2, 0, 0, 0, 1, 0];
            assert!(!is_validate_integrity(short.as_ptr(), short.len(), 1));
            // Duplicates / unordered (deep).
            let dup = [2u8, 0, 0, 0, 2, 0, 0, 0, 5, 0, 5, 0];
            assert!(is_validate_integrity(dup.as_ptr(), dup.len(), 0));
            assert!(!is_validate_integrity(dup.as_ptr(), dup.len(), 1));
            assert!(is_from_bytes(&dup).is_null());
        }
    }
}
