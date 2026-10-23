//! Byte-identical port of valkey-9.1.2 `listpack.c`.
//!
//! A listpack is a single heap block `[total_bytes:u32le][num_elements:u16le][entries...][0xFF]`
//! addressed by a bare `*mut u8` (the value *is* the pointer; there is no wrapper, so a
//! one-element hash or list costs no extra header). The block grows and shrinks by **exact
//! realloc** as `lpInsert` does, never by capacity doubling.
//!
//! O(1) byte count: [`lp_bytes`] reads the header; [`lp_alloc_bytes`] is the allocator-reported
//! usable size of the block (what back-pressure and `allocation_bytes()` charge).
//!
//! # Contract shared by every function
//! * `lp` is null only where a function says so; otherwise it is a listpack block allocated by
//!   this module (`lp_new`, `lp_dup`, or returned by an insert/delete), still live, and
//!   whose header and entries are well formed (use [`lp_validate_integrity`] first on
//!   untrusted bytes). A function that returns a listpack invalidates the pointer passed in.
//! * An entry pointer `p` came from `lp_first/last/next/prev/seek/find` on the *current* `lp`.
//! * Functions assert (panic) where Valkey asserts, e.g. on a structurally corrupt listpack.
//! * `lp_alloc_bytes`/layout bookkeeping: the Rust allocator API needs the allocation size on
//!   realloc and dealloc, and a bare pointer stores none, so the size is
//!   `alloc_acct::block_usable_size(lp, total_bytes)` (the jemalloc/mimalloc size class, or the
//!   header's total bytes with the system allocator).
#![allow(clippy::missing_safety_doc)]

use std::alloc::{self, Layout};
use std::ptr;

pub const LP_HDR_SIZE: usize = 6;
pub const LP_HDR_NUMELE_UNKNOWN: u32 = u16::MAX as u32;
pub const LP_MAX_INT_ENCODING_LEN: usize = 9;
pub const LP_MAX_BACKLEN_SIZE: usize = 5;
pub const LP_INTBUF_SIZE: usize = 21;
const LP_ENCODING_INT: i32 = 0;
const LP_ENCODING_STRING: i32 = 1;
pub const LP_EOF: u8 = 0xFF;
/// Don't let listpacks grow over 1GB in any case.
const LISTPACK_MAX_SAFETY_SIZE: usize = 1 << 30;
/// `LONG_STR_SIZE` of util.h.
const LONG_STR_SIZE: usize = 21;
/// glibc `RAND_MAX`: the range of the injected `rand` source of the lpRandom* functions.
pub const RAND_MAX: u32 = 2_147_483_647;

/// `lpInsert()` where argument (listpack.h `LP_BEFORE`, `LP_AFTER`, `LP_REPLACE`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Where {
    Before,
    After,
    Replace,
}

/// listpack.h `listpackEntry`.
#[derive(Clone, Copy, Debug)]
pub struct ListpackEntry {
    pub sval: *mut u8,
    pub slen: u32,
    pub lval: i64,
}
impl Default for ListpackEntry {
    fn default() -> Self {
        Self {
            sval: ptr::null_mut(),
            slen: 0,
            lval: 0,
        }
    }
}

/// A decoded entry value (convenience over `lp_get`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Value<'a> {
    Int(i64),
    Str(&'a [u8]),
}

thread_local! {
    static ALLOC_TRACE: std::cell::Cell<Option<fn(usize)>> = const { std::cell::Cell::new(None) };
}

/// Test hook: call `hook(n)` with the size Valkey would request for every malloc and realloc of
/// a listpack made by the current thread (`None` turns it off, which is the default). Used by
/// the C-oracle tests (`crates/encodings-oracle`) to compare allocation request sizes; nothing
/// is recorded unless a hook is set.
pub fn set_alloc_trace_hook(hook: Option<fn(usize)>) {
    ALLOC_TRACE.with(|h| h.set(hook));
}

#[inline]
fn trace_request(n: usize) {
    if let Some(hook) = ALLOC_TRACE.with(std::cell::Cell::get) {
        hook(n);
    }
}

// ---------------------------------------------------------------------------------------
// Allocation (listpack_malloc.h: lp_malloc / lp_realloc / lp_free / lp_malloc_size)
// ---------------------------------------------------------------------------------------

fn layout(n: usize) -> Layout {
    // Align 1, size at least 1 (a listpack is never empty: header + EOF is 7 bytes).
    match Layout::from_size_align(n.max(1), 1) {
        Ok(l) => l,
        Err(_) => alloc::handle_alloc_error(Layout::new::<u8>()),
    }
}

/// The size actually requested from the allocator for an `sz`-byte listpack: the allocator's
/// full size class under jemalloc/mimalloc (what Valkey's `extend_to_usable` does), `sz`
/// itself with the system allocator. Requesting the whole class makes the Rust `Layout` of the
/// block equal to the real allocation, so growing inside the class without a realloc never
/// writes past the layout, and `dealloc`/`realloc` get the layout the block was made with.
/// `nallocx` and `mi_good_size` are idempotent, so the allocator's accounting is unchanged.
fn request_size(sz: usize) -> usize {
    alloc_acct::usable_size(layout(sz))
}

/// Makes the block's `Layout` equal its real usable size. A block requested with `n` bytes can
/// come back bigger than `n` (mimalloc hands out 64 KiB-aligned blocks for large sizes although
/// `mi_good_size` rounds to 4 KiB). Later `realloc`/`dealloc` calls pass the real usable size
/// (`block_usable_size`), so the block is first re-declared at that size with
/// `realloc(p, layout(n), real)`: the allocator keeps the block in place (the new size is
/// within its capacity), and `AccountedAllocator` swaps `usable_size(n)` for `usable_size(real)`
/// so the accounting matches the later free. A no-op (one size query) when `real == n`, which is
/// always the case under jemalloc and the system allocator.
///
/// # Safety
/// `p` is a live, non-null block of this module's allocator whose layout size is `n`.
unsafe fn adopt_real_size(mut p: *mut u8, mut n: usize) -> *mut u8 {
    // A move would be a fresh block with its own real size, so loop; in practice once at most.
    for _ in 0..4 {
        // SAFETY: `p` is live (function contract / previous iteration).
        let real = unsafe { alloc_acct::block_usable_size(p, n) };
        debug_assert!(real >= n);
        if real == n {
            return p;
        }
        // SAFETY: `p` has layout size `n`; `real` is non-zero and is the block's capacity.
        let q = unsafe { alloc::realloc(p, layout(n), real) };
        if q.is_null() {
            alloc::handle_alloc_error(layout(real));
        }
        p = q;
        n = real;
    }
    p
}

/// `lp_malloc`. Null on out of memory. The trace records `sz` (Valkey's request), not the
/// class.
pub(crate) unsafe fn lp_malloc(sz: usize) -> *mut u8 {
    alloc_acct::require_accounted_global_allocator();
    trace_request(sz);
    let n = request_size(sz);
    // SAFETY: the layout has non-zero size.
    let lp = unsafe { alloc::alloc(layout(n)) };
    if lp.is_null() {
        return lp;
    }
    // SAFETY: a non-null result is a live block with layout size `n`.
    unsafe { adopt_real_size(lp, n) }
}

/// Frees a block made by [`lp_malloc`] whose contents were never turned into a listpack (so
/// its header cannot be trusted). `requested` is the size passed to `lp_malloc`.
///
/// # Safety
/// `lp` is a live, non-null block from `lp_malloc(requested)` (not reallocated since).
pub(crate) unsafe fn lp_free_uninit(lp: *mut u8, requested: usize) {
    // SAFETY: live block of this module; the hint is the size it was requested with.
    unsafe {
        let size = lp_malloc_size_hint(lp, requested);
        alloc::dealloc(lp, layout(size));
    }
}

/// `lp_malloc_size`: usable size of the block; `hint_total` is the block's current total bytes.
unsafe fn lp_malloc_size_hint(lp: *mut u8, hint_total: usize) -> usize {
    // SAFETY: `lp` is a live block of this module (module contract).
    unsafe { alloc_acct::block_usable_size(lp, hint_total) }
}

/// `lp_realloc`: `old_size` is the block's current usable size (its layout size). Null on OOM
/// (the old block is then still live, as with C realloc). Requests the size class of `sz`
/// (see [`request_size`]); the trace records `sz`. The result's layout size is its real usable
/// size (see [`adopt_real_size`]).
unsafe fn lp_realloc(lp: *mut u8, old_size: usize, sz: usize) -> *mut u8 {
    trace_request(sz);
    let n = request_size(sz);
    // SAFETY: `lp` is live with a layout of exactly `old_size` bytes; `n` is non-zero.
    let nlp = unsafe { alloc::realloc(lp, layout(old_size), n) };
    if nlp.is_null() {
        return nlp;
    }
    // SAFETY: a non-null result is a live block whose layout size is `n`.
    let nlp = unsafe { adopt_real_size(nlp, n) };
    // SAFETY: `nlp` is live.
    let real = unsafe { alloc_acct::block_usable_size(nlp, n) };
    if n >= old_size || real < old_size {
        return nlp;
    }
    // A shrink that left the block as big as before: mimalloc keeps the old block when it
    // shrinks by less than half. Move the data into a fresh block when that really is smaller,
    // so the memory is released and the Layout, the accounting and the block agree. (When a
    // fresh block is no smaller, the realloc result stands.)
    // SAFETY: `nlp` is live with layout size `real` and holds `min(sz, old_size)` valid bytes;
    // `fresh`, when non-null, has at least `n >= sz` bytes and is a distinct block.
    unsafe {
        let fresh = alloc::alloc(layout(n));
        if fresh.is_null() {
            return nlp;
        }
        let fresh = adopt_real_size(fresh, n);
        let fresh_real = alloc_acct::block_usable_size(fresh, n);
        if fresh_real >= real {
            alloc::dealloc(fresh, layout(fresh_real));
            return nlp;
        }
        ptr::copy_nonoverlapping(nlp, fresh, sz.min(old_size));
        alloc::dealloc(nlp, layout(real));
        fresh
    }
}

/// `lp_free` (`lpFree`). Null is ignored. Port of valkey-9.1.2 listpack.c:lpFree.
pub unsafe fn lp_free(lp: *mut u8) {
    // port of valkey-9.1.2 listpack.c:lpFree
    if lp.is_null() {
        return;
    }
    // SAFETY: live block of this module; header readable.
    unsafe {
        let total = get_total_bytes(lp) as usize;
        let size = lp_malloc_size_hint(lp, total);
        alloc::dealloc(lp, layout(size));
    }
}

/// O(1) bytes held by the allocation (usable size), for memory accounting.
pub unsafe fn lp_alloc_bytes(lp: *mut u8) -> usize {
    // SAFETY: live block of this module.
    unsafe { lp_malloc_size_hint(lp, get_total_bytes(lp) as usize) }
}

// ---------------------------------------------------------------------------------------
// Header access (lpGetTotalBytes / lpSetTotalBytes / lpGetNumElements / lpSetNumElements)
// ---------------------------------------------------------------------------------------

#[inline(always)]
unsafe fn rd(p: *const u8, i: usize) -> u8 {
    // SAFETY: caller guarantees `p + i` is inside the listpack block.
    unsafe { *p.add(i) }
}

#[inline(always)]
unsafe fn get_total_bytes(p: *const u8) -> u32 {
    // SAFETY: header (6 bytes) is inside every block.
    unsafe {
        (rd(p, 0) as u32)
            | ((rd(p, 1) as u32) << 8)
            | ((rd(p, 2) as u32) << 16)
            | ((rd(p, 3) as u32) << 24)
    }
}
#[inline(always)]
unsafe fn get_num_elements(p: *const u8) -> u32 {
    // SAFETY: header is inside every block.
    unsafe { (rd(p, 4) as u32) | ((rd(p, 5) as u32) << 8) }
}
#[inline(always)]
unsafe fn set_total_bytes(p: *mut u8, v: u32) {
    // SAFETY: header is inside every block.
    unsafe {
        *p = v as u8;
        *p.add(1) = (v >> 8) as u8;
        *p.add(2) = (v >> 16) as u8;
        *p.add(3) = (v >> 24) as u8;
    }
}
#[inline(always)]
unsafe fn set_num_elements(p: *mut u8, v: u32) {
    // SAFETY: header is inside every block.
    unsafe {
        *p.add(4) = v as u8;
        *p.add(5) = (v >> 8) as u8;
    }
}

#[inline(always)]
fn addr(p: *const u8) -> usize {
    p as usize
}

/// Debug check for the aliasing rule of the insert functions: `[src, src + len)` must not
/// overlap the listpack block `lp`.
#[inline(always)]
unsafe fn debug_assert_no_alias(lp: *mut u8, src: *const u8, len: usize, what: &str) {
    if cfg!(debug_assertions) && !src.is_null() && len > 0 {
        // SAFETY: header readable.
        let total = unsafe { get_total_bytes(lp) } as usize;
        let (s, l) = (addr(src), addr(lp));
        assert!(
            s + len <= l || s >= l + total,
            "lp_insert: {what} aliases the listpack being modified (it would be moved or freed \
             by the realloc); copy the bytes out first"
        );
    }
}

/// ASSERT_INTEGRITY: `p` is inside `[lp + HDR, lp + total)`.
#[inline(always)]
unsafe fn assert_integrity(lp: *mut u8, p: *mut u8) {
    // SAFETY: header readable.
    let total = unsafe { get_total_bytes(lp) } as usize;
    assert!(addr(p) >= addr(lp) + LP_HDR_SIZE && addr(p) < addr(lp) + total);
}
/// ASSERT_INTEGRITY_LEN.
#[inline(always)]
unsafe fn assert_integrity_len(lp: *mut u8, p: *mut u8, len: usize) {
    // SAFETY: header readable.
    let total = unsafe { get_total_bytes(lp) } as usize;
    assert!(addr(p) >= addr(lp) + LP_HDR_SIZE && addr(p) + len < addr(lp) + total);
}

// ---------------------------------------------------------------------------------------
// util.c helpers used by listpack.c
// ---------------------------------------------------------------------------------------

/// Port of valkey-9.1.2 util.c:string2ll (the scalar path; the AVX-512 path is semantically
/// identical).
pub fn string2ll(s: &[u8]) -> Option<i64> {
    // port of valkey-9.1.2 util.c:string2ll
    let slen = s.len();
    let mut i = 0usize;
    let mut negative = false;
    if slen == 0 || slen >= LONG_STR_SIZE {
        return None;
    }
    if slen == 1 && s[0].is_ascii_digit() {
        return Some((s[0] - b'0') as i64);
    }
    if s[0] == b'-' {
        negative = true;
        i += 1;
        if i == slen {
            return None;
        }
    }
    let mut v: u64;
    if (b'1'..=b'9').contains(&s[i]) {
        v = (s[i] - b'0') as u64;
        i += 1;
    } else {
        return None;
    }
    while i < slen && s[i].is_ascii_digit() {
        if v > u64::MAX / 10 {
            return None;
        }
        v *= 10;
        if v > u64::MAX - (s[i] - b'0') as u64 {
            return None;
        }
        v += (s[i] - b'0') as u64;
        i += 1;
    }
    if i < slen {
        return None;
    }
    if negative {
        if v > (i64::MAX as u64) + 1 {
            return None;
        }
        Some((v as i64).wrapping_neg())
    } else {
        if v > i64::MAX as u64 {
            return None;
        }
        Some(v as i64)
    }
}

/// Port of valkey-9.1.2 util.c:ll2string. Writes the decimal text of `v` into `dst` and returns
/// its length, or 0 when `dst` is too small (a NUL is stored after the digits when it fits).
pub fn ll2string(dst: &mut [u8], v: i64) -> usize {
    // port of valkey-9.1.2 util.c:ll2string
    let mut tmp = [0u8; 20];
    let mut n = 0usize;
    let negative = v < 0;
    let mut value: u64 = if negative { v.unsigned_abs() } else { v as u64 };
    if value == 0 {
        tmp[0] = b'0';
        n = 1;
    }
    while value > 0 {
        tmp[n] = b'0' + (value % 10) as u8;
        value /= 10;
        n += 1;
    }
    // As util.c: a negative value needs room for '-' plus a digit (else NUL at dst[0]); the
    // digits are then written after the '-', and when they do not fit the NUL goes at the
    // first digit position (dst[1]), leaving the '-' in place.
    let mut o = 0;
    let mut room = dst.len();
    if negative {
        if room < 2 {
            if room > 0 {
                dst[0] = 0;
            }
            return 0;
        }
        dst[0] = b'-';
        o = 1;
        room -= 1;
    }
    if n >= room {
        if room > 0 {
            dst[o] = 0;
        }
        return 0;
    }
    for k in (0..n).rev() {
        dst[o] = tmp[k];
        o += 1;
    }
    dst[o] = 0;
    n + negative as usize
}

// ---------------------------------------------------------------------------------------
// Encoding helpers
// ---------------------------------------------------------------------------------------

#[inline]
fn is_7bit_uint(b: u8) -> bool {
    b & 0x80 == 0
}
#[inline]
fn is_6bit_str(b: u8) -> bool {
    b & 0xC0 == 0x80
}
#[inline]
fn is_13bit_int(b: u8) -> bool {
    b & 0xE0 == 0xC0
}
#[inline]
fn is_12bit_str(b: u8) -> bool {
    b & 0xF0 == 0xE0
}
const ENC_16: u8 = 0xF1;
const ENC_24: u8 = 0xF2;
const ENC_32: u8 = 0xF3;
const ENC_64: u8 = 0xF4;
const ENC_32STR: u8 = 0xF0;

/// Port of valkey-9.1.2 listpack.c:lpEncodeIntegerGetType.
fn lp_encode_integer_get_type(mut v: i64, intenc: &mut [u8; LP_MAX_INT_ENCODING_LEN]) -> u64 {
    // port of valkey-9.1.2 listpack.c:lpEncodeIntegerGetType
    if (0..=127).contains(&v) {
        intenc[0] = v as u8;
        1
    } else if (-4096..=4095).contains(&v) {
        if v < 0 {
            v += 1i64 << 13;
        }
        intenc[0] = ((v >> 8) as u8) | 0xC0;
        intenc[1] = (v & 0xff) as u8;
        2
    } else if (-32768..=32767).contains(&v) {
        if v < 0 {
            v += 1i64 << 16;
        }
        intenc[0] = ENC_16;
        intenc[1] = (v & 0xff) as u8;
        intenc[2] = (v >> 8) as u8;
        3
    } else if (-8388608..=8388607).contains(&v) {
        if v < 0 {
            v += 1i64 << 24;
        }
        intenc[0] = ENC_24;
        intenc[1] = (v & 0xff) as u8;
        intenc[2] = ((v >> 8) & 0xff) as u8;
        intenc[3] = (v >> 16) as u8;
        4
    } else if (-2147483648..=2147483647).contains(&v) {
        if v < 0 {
            v += 1i64 << 32;
        }
        intenc[0] = ENC_32;
        intenc[1] = (v & 0xff) as u8;
        intenc[2] = ((v >> 8) & 0xff) as u8;
        intenc[3] = ((v >> 16) & 0xff) as u8;
        intenc[4] = (v >> 24) as u8;
        5
    } else {
        let uv = v as u64;
        intenc[0] = ENC_64;
        for k in 0..8 {
            intenc[1 + k] = (uv >> (8 * k)) as u8;
        }
        9
    }
}

/// Port of valkey-9.1.2 listpack.c:lpEncodeGetType. Returns the encoding kind and encoded length.
fn lp_encode_get_type(ele: &[u8], intenc: &mut [u8; LP_MAX_INT_ENCODING_LEN]) -> (i32, u64) {
    // port of valkey-9.1.2 listpack.c:lpEncodeGetType
    if let Some(v) = string2ll(ele) {
        (LP_ENCODING_INT, lp_encode_integer_get_type(v, intenc))
    } else {
        let size = ele.len() as u64;
        let enclen = if size < 64 {
            1 + size
        } else if size < 4096 {
            2 + size
        } else {
            5 + size
        };
        (LP_ENCODING_STRING, enclen)
    }
}

/// Port of valkey-9.1.2 listpack.c:lpEncodeBacklen. `buf` may be null (size query only).
unsafe fn lp_encode_backlen(buf: *mut u8, l: u64) -> usize {
    // port of valkey-9.1.2 listpack.c:lpEncodeBacklen
    // SAFETY: when non-null, `buf` has room for the 1..=5 bytes written (LP_MAX_BACKLEN_SIZE).
    unsafe {
        if l <= 127 {
            if !buf.is_null() {
                *buf = l as u8;
            }
            1
        } else if l <= 16383 {
            if !buf.is_null() {
                *buf = (l >> 7) as u8;
                *buf.add(1) = ((l & 127) | 128) as u8;
            }
            2
        } else if l <= 2097151 {
            if !buf.is_null() {
                *buf = (l >> 14) as u8;
                *buf.add(1) = (((l >> 7) & 127) | 128) as u8;
                *buf.add(2) = ((l & 127) | 128) as u8;
            }
            3
        } else if l <= 268435455 {
            if !buf.is_null() {
                *buf = (l >> 21) as u8;
                *buf.add(1) = (((l >> 14) & 127) | 128) as u8;
                *buf.add(2) = (((l >> 7) & 127) | 128) as u8;
                *buf.add(3) = ((l & 127) | 128) as u8;
            }
            4
        } else {
            if !buf.is_null() {
                *buf = (l >> 28) as u8;
                *buf.add(1) = (((l >> 21) & 127) | 128) as u8;
                *buf.add(2) = (((l >> 14) & 127) | 128) as u8;
                *buf.add(3) = (((l >> 7) & 127) | 128) as u8;
                *buf.add(4) = ((l & 127) | 128) as u8;
            }
            5
        }
    }
}

/// Port of valkey-9.1.2 listpack.c:lpDecodeBacklen. Reads at most 5 bytes backwards from `p`;
/// `u64::MAX` when the encoding is invalid.
unsafe fn lp_decode_backlen(mut p: *const u8) -> u64 {
    // port of valkey-9.1.2 listpack.c:lpDecodeBacklen
    let mut val: u64 = 0;
    let mut shift: u64 = 0;
    loop {
        // SAFETY: the caller guarantees the (up to 5) bytes read backwards are inside the block.
        let b = unsafe { *p };
        val |= ((b & 127) as u64) << shift;
        if b & 128 == 0 {
            break;
        }
        shift += 7;
        p = p.wrapping_sub(1);
        if shift > 28 {
            return u64::MAX;
        }
    }
    val
}

/// Port of valkey-9.1.2 listpack.c:lpEncodeString. `buf` must have room for the encoded string.
unsafe fn lp_encode_string(buf: *mut u8, s: *const u8, len: u32) {
    // port of valkey-9.1.2 listpack.c:lpEncodeString
    // SAFETY: caller sized `buf` through lp_encode_get_type; `s` has `len` readable bytes and
    // does not overlap the destination (the source is caller memory, not the listpack).
    unsafe {
        if len < 64 {
            *buf = (len as u8) | 0x80;
            ptr::copy_nonoverlapping(s, buf.add(1), len as usize);
        } else if len < 4096 {
            *buf = ((len >> 8) as u8) | 0xE0;
            *buf.add(1) = (len & 0xff) as u8;
            ptr::copy_nonoverlapping(s, buf.add(2), len as usize);
        } else {
            *buf = ENC_32STR;
            *buf.add(1) = (len & 0xff) as u8;
            *buf.add(2) = ((len >> 8) & 0xff) as u8;
            *buf.add(3) = ((len >> 16) & 0xff) as u8;
            *buf.add(4) = ((len >> 24) & 0xff) as u8;
            ptr::copy_nonoverlapping(s, buf.add(5), len as usize);
        }
    }
}

#[inline(always)]
unsafe fn len_12bit(p: *const u8) -> u32 {
    // SAFETY: caller validated two readable bytes.
    unsafe { (((rd(p, 0) & 0xF) as u32) << 8) | rd(p, 1) as u32 }
}
#[inline(always)]
unsafe fn len_32bit(p: *const u8) -> u32 {
    // SAFETY: caller validated five readable bytes.
    unsafe {
        (rd(p, 1) as u32)
            | ((rd(p, 2) as u32) << 8)
            | ((rd(p, 3) as u32) << 16)
            | ((rd(p, 4) as u32) << 24)
    }
}

/// Port of valkey-9.1.2 listpack.c:lpCurrentEncodedSizeUnsafe. 0 for an unknown encoding.
unsafe fn lp_current_encoded_size_unsafe(p: *const u8) -> u32 {
    // port of valkey-9.1.2 listpack.c:lpCurrentEncodedSizeUnsafe
    // SAFETY: `p` was validated; the bytes of its length field are readable.
    unsafe {
        let b = rd(p, 0);
        if is_7bit_uint(b) {
            return 1;
        }
        if is_6bit_str(b) {
            return 1 + (b & 0x3F) as u32;
        }
        if is_13bit_int(b) {
            return 2;
        }
        if b == ENC_16 {
            return 3;
        }
        if b == ENC_24 {
            return 4;
        }
        if b == ENC_32 {
            return 5;
        }
        if b == ENC_64 {
            return 9;
        }
        if is_12bit_str(b) {
            return 2 + len_12bit(p);
        }
        if b == ENC_32STR {
            return 5u32.wrapping_add(len_32bit(p));
        }
        if b == LP_EOF {
            return 1;
        }
        0
    }
}

/// Port of valkey-9.1.2 listpack.c:lpCurrentEncodedSizeBytes. 0 for an unknown encoding.
unsafe fn lp_current_encoded_size_bytes(p: *const u8) -> u32 {
    // port of valkey-9.1.2 listpack.c:lpCurrentEncodedSizeBytes
    // SAFETY: `p` is readable.
    let b = unsafe { rd(p, 0) };
    if is_7bit_uint(b)
        || is_6bit_str(b)
        || is_13bit_int(b)
        || b == ENC_16
        || b == ENC_24
        || b == ENC_32
        || b == ENC_64
        || b == LP_EOF
    {
        return 1;
    }
    if is_12bit_str(b) {
        return 2;
    }
    if b == ENC_32STR {
        return 5;
    }
    0
}

// ---------------------------------------------------------------------------------------
// Creation, size
// ---------------------------------------------------------------------------------------

/// Port of valkey-9.1.2 listpack.c:lpSafeToAdd.
pub unsafe fn lp_safe_to_add(lp: *mut u8, add: usize) -> bool {
    // port of valkey-9.1.2 listpack.c:lpSafeToAdd
    // SAFETY: header readable when non-null.
    let len = if lp.is_null() {
        0
    } else {
        unsafe { get_total_bytes(lp) as usize }
    };
    len + add <= LISTPACK_MAX_SAFETY_SIZE
}

/// Port of valkey-9.1.2 listpack.c:lpNew. Null on OOM.
///
/// With jemalloc or mimalloc this pre-allocates at least `capacity` bytes, so later appends
/// grow inside the block's size class without a realloc, as in Valkey. With the system
/// allocator the slack is not remembered anywhere (a bare pointer stores no capacity and
/// `dealloc`/`realloc` need the exact size), so `capacity` is ignored and exactly the empty
/// listpack (7 bytes) is allocated.
pub fn lp_new(capacity: usize) -> *mut u8 {
    // port of valkey-9.1.2 listpack.c:lpNew
    let size_class = cfg!(any(feature = "jemalloc", feature = "mimalloc"));
    // SAFETY: `lp_malloc` returns a block of at least 7 bytes when non-null, so the header and
    // EOF byte are in bounds.
    unsafe {
        let lp = lp_malloc(if size_class && capacity > LP_HDR_SIZE + 1 {
            capacity
        } else {
            LP_HDR_SIZE + 1
        });
        if lp.is_null() {
            return lp;
        }
        set_total_bytes(lp, (LP_HDR_SIZE + 1) as u32);
        set_num_elements(lp, 0);
        *lp.add(LP_HDR_SIZE) = LP_EOF;
        lp
    }
}

/// Port of valkey-9.1.2 listpack.c:lpShrinkToFit. `old_total` is the block's total bytes as
/// last allocated (differs from the header when the caller already rewrote the header).
unsafe fn lp_shrink_to_fit_hint(lp: *mut u8, old_total: usize) -> *mut u8 {
    // port of valkey-9.1.2 listpack.c:lpShrinkToFit
    // SAFETY: live block of this module.
    unsafe {
        let size = get_total_bytes(lp) as usize;
        let usable = lp_malloc_size_hint(lp, old_total);
        if size < usable {
            lp_realloc(lp, usable, size)
        } else {
            lp
        }
    }
}

/// Port of valkey-9.1.2 listpack.c:lpShrinkToFit. May return null on OOM (old block still live).
pub unsafe fn lp_shrink_to_fit(lp: *mut u8) -> *mut u8 {
    // port of valkey-9.1.2 listpack.c:lpShrinkToFit
    // SAFETY: live block of this module.
    unsafe { lp_shrink_to_fit_hint(lp, get_total_bytes(lp) as usize) }
}

/// Port of valkey-9.1.2 listpack.c:lpBytes: total bytes, O(1).
pub unsafe fn lp_bytes(lp: *mut u8) -> usize {
    // port of valkey-9.1.2 listpack.c:lpBytes
    // SAFETY: header readable.
    unsafe { get_total_bytes(lp) as usize }
}

/// The listpack as a byte slice (header through EOF).
pub unsafe fn lp_as_slice<'a>(lp: *mut u8) -> &'a [u8] {
    // SAFETY: a live block holds `total_bytes` initialised bytes.
    unsafe { std::slice::from_raw_parts(lp, get_total_bytes(lp) as usize) }
}

// ---------------------------------------------------------------------------------------
// Navigation
// ---------------------------------------------------------------------------------------

/// Port of valkey-9.1.2 listpack.c:lpSkip: the pointer just past entry `p` (maybe the EOF).
pub unsafe fn lp_skip(p: *mut u8) -> *mut u8 {
    // port of valkey-9.1.2 listpack.c:lpSkip
    // SAFETY: `p` is a validated entry, so `p + entrylen + backlen` stays in the block.
    unsafe {
        let mut entrylen = lp_current_encoded_size_unsafe(p) as usize;
        entrylen += lp_encode_backlen(ptr::null_mut(), entrylen as u64);
        p.add(entrylen)
    }
}

/// Port of valkey-9.1.2 listpack.c:lpNext. Null when `p` was the last entry.
pub unsafe fn lp_next(lp: *mut u8, p: *mut u8) -> *mut u8 {
    // port of valkey-9.1.2 listpack.c:lpNext
    assert!(!p.is_null());
    // SAFETY: `p` is a valid entry of `lp`.
    unsafe {
        let p = lp_skip(p);
        if rd(p, 0) == LP_EOF {
            let bytes = lp_bytes(lp);
            assert!(addr(p) + 1 == addr(lp) + bytes);
            return ptr::null_mut();
        }
        p
    }
}

/// Port of valkey-9.1.2 listpack.c:lpPrev. Null when `p` was the first entry.
pub unsafe fn lp_prev(lp: *mut u8, p: *mut u8) -> *mut u8 {
    // port of valkey-9.1.2 listpack.c:lpPrev
    assert!(!p.is_null());
    if addr(p) - addr(lp) == LP_HDR_SIZE {
        return ptr::null_mut();
    }
    // SAFETY: `p` is an entry (or EOF) after the first, so the previous entry's backlen lies
    // inside the block.
    unsafe {
        let q = p.sub(1);
        let mut prevlen = lp_decode_backlen(q);
        prevlen += lp_encode_backlen(ptr::null_mut(), prevlen) as u64;
        q.sub((prevlen - 1) as usize)
    }
}

/// Port of valkey-9.1.2 listpack.c:lpFirst. Null for an empty listpack.
pub unsafe fn lp_first(lp: *mut u8) -> *mut u8 {
    // port of valkey-9.1.2 listpack.c:lpFirst
    // SAFETY: a listpack has at least header + EOF.
    unsafe {
        let p = lp.add(LP_HDR_SIZE);
        if rd(p, 0) == LP_EOF {
            let bytes = lp_bytes(lp);
            assert!(addr(p) + 1 == addr(lp) + bytes);
            return ptr::null_mut();
        }
        p
    }
}

/// Port of valkey-9.1.2 listpack.c:lpLast. Null for an empty listpack.
pub unsafe fn lp_last(lp: *mut u8) -> *mut u8 {
    // port of valkey-9.1.2 listpack.c:lpLast
    // SAFETY: the EOF byte is the last byte of the block.
    unsafe {
        let p = lp.add(get_total_bytes(lp) as usize - 1);
        lp_prev(lp, p)
    }
}

/// Port of valkey-9.1.2 listpack.c:lpLength (may rewrite the cached count).
pub unsafe fn lp_length(lp: *mut u8) -> usize {
    // port of valkey-9.1.2 listpack.c:lpLength
    // SAFETY: live block.
    unsafe {
        let numele = get_num_elements(lp);
        if numele != LP_HDR_NUMELE_UNKNOWN {
            return numele as usize;
        }
        let mut count: u32 = 0;
        let mut p = lp_first(lp);
        while !p.is_null() {
            count = count.wrapping_add(1);
            p = lp_next(lp, p);
        }
        if count < LP_HDR_NUMELE_UNKNOWN {
            set_num_elements(lp, count);
        }
        count as usize
    }
}

/// Port of valkey-9.1.2 listpack.c:lpGetWithSize.
///
/// Returns the string pointer (and sets `*count` to its length) for string entries, or null with
/// the integer in `*count`. With `intbuf` non-null (`LP_INTBUF_SIZE` bytes) integers are
/// rendered as text and the buffer is returned. `entry_size` (nullable) receives the whole entry
/// length including backlen.
pub unsafe fn lp_get_with_size(
    p: *mut u8,
    count: &mut i64,
    intbuf: *mut u8,
    entry_size: *mut u64,
) -> *mut u8 {
    // port of valkey-9.1.2 listpack.c:lpGetWithSize
    assert!(!p.is_null());
    let (mut uval, negstart, negmax): (u64, u64, u64);
    // SAFETY: `p` is a validated entry; the bytes its encoding names are inside the block.
    unsafe {
        let b0 = rd(p, 0);
        let set = |n: u64| {
            if !entry_size.is_null() {
                *entry_size = n;
            }
        };
        if is_7bit_uint(b0) {
            negstart = u64::MAX;
            negmax = 0;
            uval = (b0 & 0x7f) as u64;
            set(2);
        } else if is_6bit_str(b0) {
            *count = (b0 & 0x3F) as i64;
            set(1 + *count as u64 + lp_encode_backlen(ptr::null_mut(), (*count + 1) as u64) as u64);
            return p.add(1);
        } else if is_13bit_int(b0) {
            uval = (((b0 & 0x1f) as u64) << 8) | rd(p, 1) as u64;
            negstart = 1 << 12;
            negmax = 8191;
            set(3);
        } else if b0 == ENC_16 {
            uval = rd(p, 1) as u64 | (rd(p, 2) as u64) << 8;
            negstart = 1 << 15;
            negmax = u16::MAX as u64;
            set(4);
        } else if b0 == ENC_24 {
            uval = rd(p, 1) as u64 | (rd(p, 2) as u64) << 8 | (rd(p, 3) as u64) << 16;
            negstart = 1 << 23;
            negmax = (u32::MAX >> 8) as u64;
            set(5);
        } else if b0 == ENC_32 {
            uval = rd(p, 1) as u64
                | (rd(p, 2) as u64) << 8
                | (rd(p, 3) as u64) << 16
                | (rd(p, 4) as u64) << 24;
            negstart = 1 << 31;
            negmax = u32::MAX as u64;
            set(6);
        } else if b0 == ENC_64 {
            uval = 0;
            for k in 0..8 {
                uval |= (rd(p, 1 + k) as u64) << (8 * k);
            }
            negstart = 1 << 63;
            negmax = u64::MAX;
            set(10);
        } else if is_12bit_str(b0) {
            *count = len_12bit(p) as i64;
            set(2 + *count as u64 + lp_encode_backlen(ptr::null_mut(), (*count + 2) as u64) as u64);
            return p.add(2);
        } else if b0 == ENC_32STR {
            *count = len_32bit(p) as i64;
            set(5 + *count as u64 + lp_encode_backlen(ptr::null_mut(), (*count + 5) as u64) as u64);
            return p.add(5);
        } else {
            uval = 12345678900000000u64 + b0 as u64;
            negstart = u64::MAX;
            negmax = 0;
        }
    }
    let val: i64 = if uval >= negstart {
        uval = negmax.wrapping_sub(uval);
        (uval as i64).wrapping_neg().wrapping_sub(1)
    } else {
        uval as i64
    };
    if !intbuf.is_null() {
        // SAFETY: the caller provides LP_INTBUF_SIZE bytes.
        let buf = unsafe { std::slice::from_raw_parts_mut(intbuf, LP_INTBUF_SIZE) };
        *count = ll2string(buf, val) as i64;
        intbuf
    } else {
        *count = val;
        ptr::null_mut()
    }
}

/// Port of valkey-9.1.2 listpack.c:lpGet.
pub unsafe fn lp_get(p: *mut u8, count: &mut i64, intbuf: *mut u8) -> *mut u8 {
    // port of valkey-9.1.2 listpack.c:lpGet
    // SAFETY: forwarded contract.
    unsafe { lp_get_with_size(p, count, intbuf, ptr::null_mut()) }
}

/// Port of valkey-9.1.2 listpack.c:lpGetValue.
pub unsafe fn lp_get_value(p: *mut u8, slen: &mut u32, lval: &mut i64) -> *mut u8 {
    // port of valkey-9.1.2 listpack.c:lpGetValue
    let mut ele_len: i64 = 0;
    // SAFETY: forwarded contract.
    let vstr = unsafe { lp_get(p, &mut ele_len, ptr::null_mut()) };
    if !vstr.is_null() {
        *slen = ele_len as u32;
    } else {
        *lval = ele_len;
    }
    vstr
}

/// Decode entry `p` as a [`Value`] (convenience over `lp_get`; the string borrows the listpack).
pub unsafe fn lp_value<'a>(p: *mut u8) -> Value<'a> {
    let mut n: i64 = 0;
    // SAFETY: forwarded contract; a string result points at `n` bytes inside the block.
    unsafe {
        let s = lp_get(p, &mut n, ptr::null_mut());
        if s.is_null() {
            Value::Int(n)
        } else {
            Value::Str(std::slice::from_raw_parts(s, n as usize))
        }
    }
}

/// Port of valkey-9.1.2 listpack.c:lpFind. Null when not found.
pub unsafe fn lp_find(lp: *mut u8, mut p: *mut u8, s: &[u8], skip: u32) -> *mut u8 {
    // port of valkey-9.1.2 listpack.c:lpFind
    let slen = s.len() as u32;
    let mut skipcnt: u32 = 0;
    let mut vencoding: u8 = 0;
    let mut ll: i64 = 0;
    let mut vll: i64 = 0;
    let mut entry_size: u64 = 123456789;
    // SAFETY: `lp` is a live valid listpack and `p` one of its entries; every deref below is
    // checked against `lp_bytes` the same way listpack.c does.
    unsafe {
        let lp_bytes = lp_bytes(lp);
        assert!(!p.is_null());
        while !p.is_null() {
            if skipcnt == 0 {
                let value = lp_get_with_size(p, &mut ll, ptr::null_mut(), &mut entry_size);
                if !value.is_null() {
                    assert!(
                        addr(p) >= addr(lp) + LP_HDR_SIZE
                            && addr(p) + (entry_size as usize) < addr(lp) + lp_bytes
                    );
                    if slen as i64 == ll && std::slice::from_raw_parts(value, slen as usize) == s {
                        return p;
                    }
                } else {
                    if vencoding == 0 {
                        // string2ll rejects empty and over-long (>= 21 byte) input itself.
                        match string2ll(s) {
                            Some(v) => {
                                vll = v;
                                vencoding = 1;
                            }
                            None => vencoding = u8::MAX,
                        }
                    }
                    if vencoding != u8::MAX && ll == vll {
                        return p;
                    }
                }
                skipcnt = skip;
                p = p.add(entry_size as usize);
            } else {
                skipcnt -= 1;
                p = lp_skip(p);
            }
            assert!(addr(p) >= addr(lp) + LP_HDR_SIZE && addr(p) < addr(lp) + lp_bytes);
            if rd(p, 0) == LP_EOF {
                assert!(addr(p) + 1 == addr(lp) + lp_bytes);
                break;
            }
        }
    }
    ptr::null_mut()
}

// ---------------------------------------------------------------------------------------
// Insert / replace / delete
// ---------------------------------------------------------------------------------------

/// Port of valkey-9.1.2 listpack.c:lpInsert.
///
/// Inserts the string `elestr[..size]` or, when `elestr` is null and `eleint` is non-null, the
/// pre-encoded integer `eleint[..size]`, before/after/in place of the entry `p`; with both null
/// it deletes `p`. Returns the (possibly moved) listpack, or null on OOM or when the listpack
/// would exceed 2^32-1 bytes (the old block is then untouched and still live). `newp`
/// (nullable) receives the new entry pointer (the next entry, or null, for a deletion).
///
/// # Safety (aliasing)
/// The input bytes (`elestr`/`eleint`, or the slice `s` of the wrappers) must not point into
/// `lp` itself. The insert grows (reallocs) and shifts the block, so such an input would be
/// moved, overwritten or freed while it is still being read, and a `&[u8]` from
/// [`lp_value`]/[`lp_as_slice`] is also a `noalias` borrow that the realloc invalidates. Copy
/// the bytes out first. Debug builds panic on the overlap.
pub unsafe fn lp_insert(
    mut lp: *mut u8,
    elestr: *const u8,
    eleint: *const u8,
    size: u32,
    mut p: *mut u8,
    mut where_: Where,
    newp: *mut *mut u8,
) -> *mut u8 {
    // port of valkey-9.1.2 listpack.c:lpInsert
    let mut intenc = [0u8; LP_MAX_INT_ENCODING_LEN];
    let mut backlen = [0u8; LP_MAX_BACKLEN_SIZE];
    let enclen: u64;
    let del_ele = elestr.is_null() && eleint.is_null();
    let mut eleint = eleint;

    if del_ele {
        where_ = Where::Replace;
    }
    // SAFETY: `lp`/`p` satisfy the module contract; offsets below stay inside the block, and
    // the new bytes are only written after the block has been reallocated large enough.
    unsafe {
        if where_ == Where::After {
            p = lp_skip(p);
            where_ = Where::Before;
            assert_integrity(lp, p);
        }
        let poff = addr(p) - addr(lp);

        let enctype: i32;
        if !elestr.is_null() {
            let s = std::slice::from_raw_parts(elestr, size as usize);
            let (t, l) = lp_encode_get_type(s, &mut intenc);
            enctype = t;
            enclen = l;
            if enctype == LP_ENCODING_INT {
                eleint = intenc.as_ptr();
            }
        } else if !eleint.is_null() {
            enctype = LP_ENCODING_INT;
            enclen = size as u64;
        } else {
            enctype = -1;
            enclen = 0;
        }

        let backlen_size = if !del_ele {
            lp_encode_backlen(backlen.as_mut_ptr(), enclen) as u64
        } else {
            0
        };
        let old_listpack_bytes = get_total_bytes(lp) as u64;
        let mut replaced_len: u64 = 0;
        if where_ == Where::Replace {
            replaced_len = lp_current_encoded_size_unsafe(p) as u64;
            replaced_len += lp_encode_backlen(ptr::null_mut(), replaced_len) as u64;
            assert_integrity_len(lp, p, replaced_len as usize);
        }

        let new_listpack_bytes = old_listpack_bytes + enclen + backlen_size - replaced_len;
        if new_listpack_bytes > u32::MAX as u64 {
            return ptr::null_mut();
        }
        // Nothing has been modified yet; from here on the block is reallocated and shifted.
        debug_assert_no_alias(lp, elestr, size as usize, "elestr");
        debug_assert_no_alias(lp, eleint, size as usize, "eleint");

        let mut dst = lp.add(poff);

        // Realloc before: we need more room.
        if new_listpack_bytes > old_listpack_bytes {
            let usable = lp_malloc_size_hint(lp, old_listpack_bytes as usize);
            if new_listpack_bytes as usize > usable {
                let nlp = lp_realloc(lp, usable, new_listpack_bytes as usize);
                if nlp.is_null() {
                    return ptr::null_mut();
                }
                lp = nlp;
                dst = lp.add(poff);
            }
        }

        let tail_dst = dst.add((enclen + backlen_size) as usize);
        if where_ == Where::Before {
            ptr::copy(dst, tail_dst, (old_listpack_bytes as usize) - poff);
        } else {
            ptr::copy(
                dst.add(replaced_len as usize),
                tail_dst,
                (old_listpack_bytes - poff as u64 - replaced_len) as usize,
            );
        }

        // Realloc after: we need to free space.
        if new_listpack_bytes < old_listpack_bytes {
            let usable = lp_malloc_size_hint(lp, old_listpack_bytes as usize);
            let nlp = lp_realloc(lp, usable, new_listpack_bytes as usize);
            if nlp.is_null() {
                return ptr::null_mut();
            }
            lp = nlp;
            dst = lp.add(poff);
        }

        if !newp.is_null() {
            *newp = dst;
            if del_ele && rd(dst, 0) == LP_EOF {
                *newp = ptr::null_mut();
            }
        }
        if !del_ele {
            if enctype == LP_ENCODING_INT {
                ptr::copy_nonoverlapping(eleint, dst, enclen as usize);
            } else if !elestr.is_null() {
                lp_encode_string(dst, elestr, size);
            } else {
                unreachable!();
            }
            dst = dst.add(enclen as usize);
            ptr::copy_nonoverlapping(backlen.as_ptr(), dst, backlen_size as usize);
        }

        if where_ != Where::Replace || del_ele {
            let num_elements = get_num_elements(lp);
            if num_elements != LP_HDR_NUMELE_UNKNOWN {
                if !del_ele {
                    set_num_elements(lp, num_elements + 1);
                } else {
                    set_num_elements(lp, num_elements - 1);
                }
            }
        }
        set_total_bytes(lp, new_listpack_bytes as u32);
    }
    lp
}

/// Port of valkey-9.1.2 listpack.c:lpInsertString.
///
/// # Safety (aliasing)
/// The input bytes (`elestr`/`eleint`, or the slice `s` of the wrappers) must not point into
/// `lp` itself. The insert grows (reallocs) and shifts the block, so such an input would be
/// moved, overwritten or freed while it is still being read, and a `&[u8]` from
/// [`lp_value`]/[`lp_as_slice`] is also a `noalias` borrow that the realloc invalidates. Copy
/// the bytes out first. Debug builds panic on the overlap.
pub unsafe fn lp_insert_string(
    lp: *mut u8,
    s: &[u8],
    p: *mut u8,
    where_: Where,
    newp: *mut *mut u8,
) -> *mut u8 {
    // port of valkey-9.1.2 listpack.c:lpInsertString
    let Ok(n) = u32::try_from(s.len()) else {
        return ptr::null_mut();
    };
    // SAFETY: forwarded contract; `s` is readable for `n` bytes.
    unsafe { lp_insert(lp, s.as_ptr(), ptr::null(), n, p, where_, newp) }
}

/// Port of valkey-9.1.2 listpack.c:lpInsertInteger.
pub unsafe fn lp_insert_integer(
    lp: *mut u8,
    lval: i64,
    p: *mut u8,
    where_: Where,
    newp: *mut *mut u8,
) -> *mut u8 {
    // port of valkey-9.1.2 listpack.c:lpInsertInteger
    let mut intenc = [0u8; LP_MAX_INT_ENCODING_LEN];
    let enclen = lp_encode_integer_get_type(lval, &mut intenc);
    // SAFETY: forwarded contract; `intenc` holds `enclen` bytes.
    unsafe {
        lp_insert(
            lp,
            ptr::null(),
            intenc.as_ptr(),
            enclen as u32,
            p,
            where_,
            newp,
        )
    }
}

/// Port of valkey-9.1.2 listpack.c:lpPrepend.
///
/// # Safety (aliasing)
/// The input bytes (`elestr`/`eleint`, or the slice `s` of the wrappers) must not point into
/// `lp` itself. The insert grows (reallocs) and shifts the block, so such an input would be
/// moved, overwritten or freed while it is still being read, and a `&[u8]` from
/// [`lp_value`]/[`lp_as_slice`] is also a `noalias` borrow that the realloc invalidates. Copy
/// the bytes out first. Debug builds panic on the overlap.
pub unsafe fn lp_prepend(lp: *mut u8, s: &[u8]) -> *mut u8 {
    // port of valkey-9.1.2 listpack.c:lpPrepend
    // SAFETY: forwarded contract.
    unsafe {
        let p = lp_first(lp);
        if p.is_null() {
            return lp_append(lp, s);
        }
        lp_insert_string(lp, s, p, Where::Before, ptr::null_mut())
    }
}

/// Port of valkey-9.1.2 listpack.c:lpPrependInteger.
pub unsafe fn lp_prepend_integer(lp: *mut u8, lval: i64) -> *mut u8 {
    // port of valkey-9.1.2 listpack.c:lpPrependInteger
    // SAFETY: forwarded contract.
    unsafe {
        let p = lp_first(lp);
        if p.is_null() {
            return lp_append_integer(lp, lval);
        }
        lp_insert_integer(lp, lval, p, Where::Before, ptr::null_mut())
    }
}

/// Port of valkey-9.1.2 listpack.c:lpAppend.
///
/// # Safety (aliasing)
/// The input bytes (`elestr`/`eleint`, or the slice `s` of the wrappers) must not point into
/// `lp` itself. The insert grows (reallocs) and shifts the block, so such an input would be
/// moved, overwritten or freed while it is still being read, and a `&[u8]` from
/// [`lp_value`]/[`lp_as_slice`] is also a `noalias` borrow that the realloc invalidates. Copy
/// the bytes out first. Debug builds panic on the overlap.
pub unsafe fn lp_append(lp: *mut u8, s: &[u8]) -> *mut u8 {
    // port of valkey-9.1.2 listpack.c:lpAppend
    // SAFETY: the EOF byte is the last byte of the block.
    unsafe {
        let eofptr = lp.add(get_total_bytes(lp) as usize - 1);
        lp_insert_string(lp, s, eofptr, Where::Before, ptr::null_mut())
    }
}

/// Port of valkey-9.1.2 listpack.c:lpAppendInteger.
pub unsafe fn lp_append_integer(lp: *mut u8, lval: i64) -> *mut u8 {
    // port of valkey-9.1.2 listpack.c:lpAppendInteger
    // SAFETY: the EOF byte is the last byte of the block.
    unsafe {
        let eofptr = lp.add(get_total_bytes(lp) as usize - 1);
        lp_insert_integer(lp, lval, eofptr, Where::Before, ptr::null_mut())
    }
}

/// Port of valkey-9.1.2 listpack.c:lpReplace. `*p` is updated to the replaced entry.
///
/// # Safety (aliasing)
/// The input bytes (`elestr`/`eleint`, or the slice `s` of the wrappers) must not point into
/// `lp` itself. The insert grows (reallocs) and shifts the block, so such an input would be
/// moved, overwritten or freed while it is still being read, and a `&[u8]` from
/// [`lp_value`]/[`lp_as_slice`] is also a `noalias` borrow that the realloc invalidates. Copy
/// the bytes out first. Debug builds panic on the overlap.
pub unsafe fn lp_replace(lp: *mut u8, p: &mut *mut u8, s: &[u8]) -> *mut u8 {
    // port of valkey-9.1.2 listpack.c:lpReplace
    let cur = *p;
    // SAFETY: forwarded contract.
    unsafe { lp_insert_string(lp, s, cur, Where::Replace, p) }
}

/// Port of valkey-9.1.2 listpack.c:lpReplaceInteger.
pub unsafe fn lp_replace_integer(lp: *mut u8, p: &mut *mut u8, lval: i64) -> *mut u8 {
    // port of valkey-9.1.2 listpack.c:lpReplaceInteger
    let cur = *p;
    // SAFETY: forwarded contract.
    unsafe { lp_insert_integer(lp, lval, cur, Where::Replace, p) }
}

/// Port of valkey-9.1.2 listpack.c:lpDelete. `newp` (nullable) receives the next entry or null.
pub unsafe fn lp_delete(lp: *mut u8, p: *mut u8, newp: *mut *mut u8) -> *mut u8 {
    // port of valkey-9.1.2 listpack.c:lpDelete
    // SAFETY: forwarded contract.
    unsafe { lp_insert(lp, ptr::null(), ptr::null(), 0, p, Where::Replace, newp) }
}

/// Port of valkey-9.1.2 listpack.c:lpDeleteRangeWithEntry.
pub unsafe fn lp_delete_range_with_entry(lp: *mut u8, p: &mut *mut u8, mut num: u64) -> *mut u8 {
    // port of valkey-9.1.2 listpack.c:lpDeleteRangeWithEntry
    // SAFETY: `*p` is an entry of `lp`; every skip is bounded by the EOF check, and the memmove
    // stays inside the block.
    unsafe {
        let bytes = lp_bytes(lp);
        let mut deleted: u64 = 0;
        let eofptr = lp.add(bytes - 1);
        let first = *p;
        let mut tail = first;
        if num == 0 {
            return lp;
        }
        while num > 0 {
            num -= 1;
            deleted += 1;
            tail = lp_skip(tail);
            if rd(tail, 0) == LP_EOF {
                assert!(addr(tail) + 1 == addr(lp) + bytes);
                break;
            }
        }
        let poff = addr(first) - addr(lp);
        ptr::copy(tail, first, addr(eofptr) - addr(tail) + 1);
        set_total_bytes(lp, (bytes - (addr(tail) - addr(first))) as u32);
        let numele = get_num_elements(lp);
        if numele != LP_HDR_NUMELE_UNKNOWN {
            set_num_elements(lp, numele.wrapping_sub(deleted as u32));
        }
        let lp = lp_shrink_to_fit_hint(lp, bytes);
        if lp.is_null() {
            return lp;
        }
        *p = lp.add(poff);
        if rd(*p, 0) == LP_EOF {
            *p = ptr::null_mut();
        }
        lp
    }
}

/// Port of valkey-9.1.2 listpack.c:lpDeleteRange.
pub unsafe fn lp_delete_range(lp: *mut u8, mut index: i64, num: u64) -> *mut u8 {
    // port of valkey-9.1.2 listpack.c:lpDeleteRange
    // SAFETY: forwarded contract.
    unsafe {
        let numele = get_num_elements(lp);
        if num == 0 {
            return lp;
        }
        let mut p = lp_seek(lp, index);
        if p.is_null() {
            return lp;
        }
        if numele != LP_HDR_NUMELE_UNKNOWN && index < 0 {
            index += numele as i64;
        }
        if numele != LP_HDR_NUMELE_UNKNOWN && ((numele as u64).wrapping_sub(index as u64)) <= num {
            let old_total = get_total_bytes(lp) as usize;
            *p = LP_EOF;
            set_total_bytes(lp, (addr(p) - addr(lp) + 1) as u32);
            set_num_elements(lp, index as u32);
            lp_shrink_to_fit_hint(lp, old_total)
        } else {
            lp_delete_range_with_entry(lp, &mut p, num)
        }
    }
}

/// Port of valkey-9.1.2 listpack.c:lpBatchDelete. `ps` are entry pointers in listpack order.
pub unsafe fn lp_batch_delete(lp: *mut u8, ps: &[*mut u8]) -> *mut u8 {
    // port of valkey-9.1.2 listpack.c:lpBatchDelete
    let count = ps.len();
    if count == 0 {
        return lp;
    }
    // SAFETY: every `ps[i]` is a distinct entry of `lp` in ascending order, so each move below
    // copies a region inside the block to a lower address.
    unsafe {
        let mut dst = ps[0];
        let mut total_bytes = get_total_bytes(lp) as usize;
        let old_total = total_bytes;
        let lp_end = lp.add(total_bytes);
        assert!(*lp_end.sub(1) == LP_EOF);
        for i in 0..count {
            let skip = ps[i];
            assert!(!skip.is_null() && rd(skip, 0) != LP_EOF);
            let keep_start = lp_skip(skip);
            let keep_end = if i + 1 < count {
                let ke = ps[i + 1];
                if keep_start == ke {
                    continue;
                }
                ke
            } else {
                lp_end
            };
            assert!(addr(keep_end) > addr(keep_start));
            let bytes_to_keep = addr(keep_end) - addr(keep_start);
            ptr::copy(keep_start, dst, bytes_to_keep);
            dst = dst.add(bytes_to_keep);
        }
        let deleted_bytes = addr(lp_end) - addr(dst);
        total_bytes -= deleted_bytes;
        assert!(*lp.add(total_bytes - 1) == LP_EOF);
        set_total_bytes(lp, total_bytes as u32);
        let numele = get_num_elements(lp);
        if numele != LP_HDR_NUMELE_UNKNOWN {
            set_num_elements(lp, numele.wrapping_sub(count as u32));
        }
        lp_shrink_to_fit_hint(lp, old_total)
    }
}

/// Which listpack `lp_merge` keeps: the larger one (`first` on a tie).
pub unsafe fn lp_merge_keeps_first(first: *mut u8, second: *mut u8) -> bool {
    // SAFETY: both are live listpacks.
    unsafe { lp_bytes(first) >= lp_bytes(second) }
}

/// The merge of `lp_merge` without the free: appends `source` to `target` (when `source_is_first`
/// is false) or prepends it (when true), growing `target` by exact realloc, and returns the
/// merged listpack (null on failure, `target` then still valid). `source` is only read, so it
/// may be a shared leaf that the caller releases afterwards instead of freeing.
///
/// # Safety
/// `target` and `source` are distinct live listpacks, and `target` is the larger one.
pub unsafe fn lp_merge_into(target: *mut u8, source: *const u8, source_is_first: bool) -> *mut u8 {
    // SAFETY: by the contract.
    unsafe {
        let source = source as *mut u8;
        let target_bytes = lp_bytes(target);
        let target_len = lp_length(target);
        let source_bytes = lp_bytes(source);
        let source_len = lp_length(source);
        let lpbytes = target_bytes as u64 + source_bytes as u64 - LP_HDR_SIZE as u64 - 1;
        assert!(lpbytes < u32::MAX as u64);
        let lplength = (target_len + source_len).min(u16::MAX as usize);

        let usable = lp_malloc_size_hint(target, target_bytes);
        let target = lp_realloc(target, usable, lpbytes as usize);
        if target.is_null() {
            return target;
        }
        if !source_is_first {
            ptr::copy_nonoverlapping(
                source.add(LP_HDR_SIZE),
                target.add(target_bytes - 1),
                source_bytes - LP_HDR_SIZE,
            );
        } else {
            ptr::copy(
                target.add(LP_HDR_SIZE),
                target.add(source_bytes - 1),
                target_bytes - LP_HDR_SIZE,
            );
            ptr::copy_nonoverlapping(source, target, source_bytes - 1);
        }
        set_num_elements(target, lplength as u32);
        set_total_bytes(target, lpbytes as u32);
        target
    }
}

/// Port of valkey-9.1.2 listpack.c:lpMerge. Appends the smaller listpack into the larger one
/// (by exact realloc), frees the other, nulls its slot and returns the merged listpack.
pub unsafe fn lp_merge(first: *mut *mut u8, second: *mut *mut u8) -> *mut u8 {
    // port of valkey-9.1.2 listpack.c:lpMerge
    // SAFETY: both slots, when non-null, hold distinct live listpacks.
    unsafe {
        if first.is_null() || (*first).is_null() || second.is_null() || (*second).is_null() {
            return ptr::null_mut();
        }
        if *first == *second {
            return ptr::null_mut();
        }
        let append = lp_merge_keeps_first(*first, *second);
        let (target, source) = if append {
            (*first, *second)
        } else {
            (*second, *first)
        };
        let merged = lp_merge_into(target, source, !append);
        if merged.is_null() {
            return merged;
        }
        if append {
            lp_free(*second);
            *second = ptr::null_mut();
            *first = merged;
        } else {
            lp_free(*first);
            *first = ptr::null_mut();
            *second = merged;
        }
        merged
    }
}

/// Port of valkey-9.1.2 listpack.c:lpDup. Null on OOM.
pub unsafe fn lp_dup(lp: *mut u8) -> *mut u8 {
    // port of valkey-9.1.2 listpack.c:lpDup
    // SAFETY: live block; the new block has `lpbytes` bytes.
    unsafe {
        let lpbytes = lp_bytes(lp);
        let newlp = lp_malloc(lpbytes);
        if !newlp.is_null() {
            ptr::copy_nonoverlapping(lp, newlp, lpbytes);
        }
        newlp
    }
}

/// A listpack block holding a copy of `bytes` (the bytes of a listpack read from an RDB file
/// or a DUMP payload; the caller validates them with [`lp_validate_integrity`] first). The block
/// is sized like `zmalloc(len)` in `rdbGenericLoadStringObject`. Null on OOM.
pub fn lp_from_bytes(bytes: &[u8]) -> *mut u8 {
    // SAFETY: `lp_malloc` returns a block of at least `bytes.len()` bytes when non-null.
    unsafe {
        let lp = lp_malloc(bytes.len().max(LP_HDR_SIZE + 1));
        if !lp.is_null() {
            ptr::copy_nonoverlapping(bytes.as_ptr(), lp, bytes.len());
        }
        lp
    }
}

/// Port of valkey-9.1.2 listpack.c:lpEstimateBytesRepeatedInteger.
pub fn lp_estimate_bytes_repeated_integer(lval: i64, rep: u64) -> usize {
    // port of valkey-9.1.2 listpack.c:lpEstimateBytesRepeatedInteger
    let mut intenc = [0u8; LP_MAX_INT_ENCODING_LEN];
    let enclen = lp_encode_integer_get_type(lval, &mut intenc);
    // SAFETY: a null buffer only queries the size.
    let backlen = unsafe { lp_encode_backlen(ptr::null_mut(), enclen) } as u64;
    (LP_HDR_SIZE as u64 + (enclen + backlen).wrapping_mul(rep) + 1) as usize
}

/// Port of valkey-9.1.2 listpack.c:lpSeek. Negative indexes count from the tail; null when out
/// of range.
pub unsafe fn lp_seek(lp: *mut u8, mut index: i64) -> *mut u8 {
    // port of valkey-9.1.2 listpack.c:lpSeek
    let mut forward = true;
    // SAFETY: live listpack.
    unsafe {
        let numele = get_num_elements(lp);
        if numele != LP_HDR_NUMELE_UNKNOWN {
            if index < 0 {
                index += numele as i64;
            }
            if index < 0 {
                return ptr::null_mut();
            }
            if index >= numele as i64 {
                return ptr::null_mut();
            }
            if index > numele as i64 / 2 {
                forward = false;
                index -= numele as i64;
            }
        } else if index < 0 {
            forward = false;
        }
        if forward {
            let mut ele = lp_first(lp);
            while index > 0 && !ele.is_null() {
                ele = lp_next(lp, ele);
                index -= 1;
            }
            ele
        } else {
            let mut ele = lp_last(lp);
            while index < -1 && !ele.is_null() {
                ele = lp_prev(lp, ele);
                index += 1;
            }
            ele
        }
    }
}

// ---------------------------------------------------------------------------------------
// Validation (hardened: no panic, no out-of-bounds read, on arbitrary bytes)
// ---------------------------------------------------------------------------------------

/// Port of valkey-9.1.2 listpack.c:lpValidateFirst (no assert; for use before lp_validate_next).
pub unsafe fn lp_validate_first(lp: *mut u8) -> *mut u8 {
    // port of valkey-9.1.2 listpack.c:lpValidateFirst
    // SAFETY: header and EOF-or-first byte are inside the block (size >= 7 checked by callers).
    unsafe {
        let p = lp.add(LP_HDR_SIZE);
        if rd(p, 0) == LP_EOF {
            return ptr::null_mut();
        }
        p
    }
}

/// Port of valkey-9.1.2 listpack.c:lpValidateNext. Validates one entry and advances `*pp`;
/// `*pp` becomes null at the EOF. Returns false on any inconsistency. All bounds are checked as
/// address arithmetic before any read, so arbitrary bytes cannot cause an out-of-range access
/// as long as `lpbytes` bytes at `lp` are readable.
pub unsafe fn lp_validate_next(lp: *mut u8, pp: &mut *mut u8, lpbytes: usize) -> bool {
    // port of valkey-9.1.2 listpack.c:lpValidateNext
    let lo = addr(lp) + LP_HDR_SIZE;
    let hi = addr(lp).wrapping_add(lpbytes).wrapping_sub(1);
    // OUT_OF_RANGE(a)
    let out = |a: usize| a < lo || a > hi;
    let p = *pp;
    if p.is_null() {
        return false;
    }
    if out(addr(p)) {
        return false;
    }
    // SAFETY: `p` was just shown to lie in [lp + 6, lp + lpbytes - 1].
    unsafe {
        if rd(p, 0) == LP_EOF {
            if addr(p) + 1 != addr(lp) + lpbytes {
                return false;
            }
            *pp = ptr::null_mut();
            return true;
        }
        let lenbytes = lp_current_encoded_size_bytes(p) as usize;
        if lenbytes == 0 {
            return false;
        }
        // The length field bytes are readable: p + lenbytes <= lp + lpbytes - 1.
        if out(addr(p).wrapping_add(lenbytes)) {
            return false;
        }
        let mut entrylen = lp_current_encoded_size_unsafe(p) as u64;
        let encoded_backlen = lp_encode_backlen(ptr::null_mut(), entrylen) as u64;
        entrylen += encoded_backlen;
        if out(addr(p).wrapping_add(entrylen as usize))
            || (addr(p) as u64).wrapping_add(entrylen) < addr(p) as u64
        {
            return false;
        }
        let np = p.add(entrylen as usize);
        // Backlen bytes (at most 5) end at np - 1 and start at/after p + 1 (entrylen >= 2).
        let prevlen = lp_decode_backlen(np.sub(1));
        if prevlen.wrapping_add(encoded_backlen) != entrylen {
            return false;
        }
        *pp = np;
        true
    }
}

/// Per-entry callback of [`lp_validate_integrity`]: `(entry, head_count)`; false rejects.
pub type ValidateEntryCb<'a> = &'a mut dyn FnMut(*mut u8, u32) -> bool;

/// Port of valkey-9.1.2 listpack.c:lpValidateIntegrity. Validates the header and every entry of
/// the `size` bytes at `lp` (deep when `entry_cb` is given, otherwise structure only).
/// Never panics or reads out of range on arbitrary bytes.
///
/// # Safety
/// `lp` must be readable for `size` bytes.
pub unsafe fn lp_validate_integrity(
    lp: *mut u8,
    size: usize,
    entry_cb: Option<ValidateEntryCb<'_>>,
) -> bool {
    // port of valkey-9.1.2 listpack.c:lpValidateIntegrity
    let mut entry_cb = entry_cb;
    if size < LP_HDR_SIZE + 1 {
        return false;
    }
    // SAFETY: size >= 7 bytes are readable; further reads are bounded by lp_validate_next.
    unsafe {
        let bytes = get_total_bytes(lp) as usize;
        if bytes != size {
            return false;
        }
        if rd(lp, size - 1) != LP_EOF {
            return false;
        }
        let mut count: u32 = 0;
        let numele = get_num_elements(lp);
        let mut p = lp.add(LP_HDR_SIZE);
        while !p.is_null() && rd(p, 0) != LP_EOF {
            let prev = p;
            if !lp_validate_next(lp, &mut p, bytes) {
                return false;
            }
            if let Some(cb) = entry_cb.as_mut()
                && !cb(prev, numele)
            {
                return false;
            }
            count = count.wrapping_add(1);
        }
        if p != lp.add(size - 1) {
            return false;
        }
        if numele != LP_HDR_NUMELE_UNKNOWN && numele != count {
            return false;
        }
        true
    }
}

// ---------------------------------------------------------------------------------------
// Compare, random
// ---------------------------------------------------------------------------------------

/// Port of valkey-9.1.2 listpack.c:lpCompare: entry `p` equals string `s` (an integer entry
/// matches the integer text of `s`).
pub unsafe fn lp_compare(p: *mut u8, s: &[u8]) -> bool {
    // port of valkey-9.1.2 listpack.c:lpCompare
    // SAFETY: `p` is an entry or the EOF of a valid listpack.
    unsafe {
        if rd(p, 0) == LP_EOF {
            return false;
        }
        let mut sz: i64 = 0;
        let value = lp_get(p, &mut sz, ptr::null_mut());
        if !value.is_null() {
            (s.len() as i64 == sz) && std::slice::from_raw_parts(value, s.len()) == s
        } else {
            match string2ll(s) {
                Some(sval) => sz == sval,
                None => false,
            }
        }
    }
}

/// Source of `rand()` for the lpRandom* functions: returns a value in `0..=RAND_MAX`.
pub type RandFn<'a> = &'a mut dyn FnMut() -> u32;

unsafe fn lp_save_value(val: *mut u8, len: u32, lval: i64, dest: &mut ListpackEntry) {
    dest.sval = val;
    dest.slen = len;
    dest.lval = lval;
}

/// Port of valkey-9.1.2 listpack.c:lpRandomPair.
pub unsafe fn lp_random_pair(
    lp: *mut u8,
    total_count: u64,
    key: &mut ListpackEntry,
    val: Option<&mut ListpackEntry>,
    rand: RandFn<'_>,
) {
    // port of valkey-9.1.2 listpack.c:lpRandomPair
    assert!(total_count != 0);
    let r = ((rand() as u64 % total_count) * 2) as i64;
    // SAFETY: `lp` valid; seek/next results are asserted non-null.
    unsafe {
        let mut p = lp_seek(lp, r);
        assert!(!p.is_null());
        key.sval = lp_get_value(p, &mut key.slen, &mut key.lval);
        let Some(val) = val else { return };
        p = lp_next(lp, p);
        assert!(!p.is_null());
        val.sval = lp_get_value(p, &mut val.slen, &mut val.lval);
    }
}

/// Port of valkey-9.1.2 listpack.c:lpRandomEntries.
pub unsafe fn lp_random_entries(
    lp: *mut u8,
    count: u32,
    entries: &mut [ListpackEntry],
    rand: RandFn<'_>,
) {
    // port of valkey-9.1.2 listpack.c:lpRandomEntries
    // SAFETY: valid listpack; indexes are < total_size.
    unsafe {
        let total_size = lp_length(lp) as u32;
        assert!(total_size != 0);
        let mut picks: Vec<(u32, u32)> = (0..count).map(|i| (rand() % total_size, i)).collect();
        picks.sort_by_key(|k| k.0);
        let mut p = lp_first(lp);
        let mut j: u32 = 0;
        for &(index, order) in &picks {
            while j < index {
                p = lp_next(lp, p);
                j += 1;
            }
            let mut len = 0u32;
            let mut llval = 0i64;
            let s = lp_get_value(p, &mut len, &mut llval);
            lp_save_value(s, len, llval, &mut entries[order as usize]);
        }
    }
}

/// Port of valkey-9.1.2 listpack.c:lpRandomPairs.
pub unsafe fn lp_random_pairs(
    lp: *mut u8,
    count: u32,
    keys: &mut [ListpackEntry],
    mut vals: Option<&mut [ListpackEntry]>,
    rand: RandFn<'_>,
) {
    // port of valkey-9.1.2 listpack.c:lpRandomPairs
    // SAFETY: valid listpack with an even entry count (key/value pairs).
    unsafe {
        let total_size = (lp_length(lp) / 2) as u32;
        assert!(total_size != 0);
        if count == 0 {
            // Valkey reads picks[0] here (undefined); nothing to pick.
            return;
        }
        let mut picks: Vec<(u32, u32)> =
            (0..count).map(|i| ((rand() % total_size) * 2, i)).collect();
        picks.sort_by_key(|k| k.0);
        let mut lpindex = picks[0].0;
        let mut pickindex = 0usize;
        let mut p = lp_seek(lp, lpindex as i64);
        while !p.is_null() && pickindex < count as usize {
            let (mut klen, mut vlen) = (0u32, 0u32);
            let (mut klval, mut vlval) = (0i64, 0i64);
            let key = lp_get_value(p, &mut klen, &mut klval);
            p = lp_next(lp, p);
            assert!(!p.is_null());
            let value = lp_get_value(p, &mut vlen, &mut vlval);
            while pickindex < count as usize && lpindex == picks[pickindex].0 {
                let storeorder = picks[pickindex].1 as usize;
                lp_save_value(key, klen, klval, &mut keys[storeorder]);
                if let Some(v) = vals.as_deref_mut() {
                    lp_save_value(value, vlen, vlval, &mut v[storeorder]);
                }
                pickindex += 1;
            }
            lpindex += 2;
            p = lp_next(lp, p);
        }
    }
}

/// Port of valkey-9.1.2 listpack.c:lpRandomPairsUnique. Returns the number picked.
pub unsafe fn lp_random_pairs_unique(
    lp: *mut u8,
    mut count: u32,
    keys: &mut [ListpackEntry],
    mut vals: Option<&mut [ListpackEntry]>,
    rand: RandFn<'_>,
) -> u32 {
    // port of valkey-9.1.2 listpack.c:lpRandomPairsUnique
    // SAFETY: valid listpack with an even entry count.
    unsafe {
        let total_size = (lp_length(lp) / 2) as u32;
        let mut index: u32 = 0;
        if count > total_size {
            count = total_size;
        }
        let mut p = lp_first(lp);
        let (mut picked, mut remaining) = (0u32, count);
        while picked < count && !p.is_null() {
            p = lp_next_random(lp, p, &mut index, remaining, true, rand);
            assert!(!p.is_null());
            let (mut klen, mut klval) = (0u32, 0i64);
            let key = lp_get_value(p, &mut klen, &mut klval);
            lp_save_value(key, klen, klval, &mut keys[picked as usize]);
            p = lp_next(lp, p);
            assert!(!p.is_null());
            index += 1;
            if let Some(v) = vals.as_deref_mut() {
                let key = lp_get_value(p, &mut klen, &mut klval);
                lp_save_value(key, klen, klval, &mut v[picked as usize]);
            }
            p = lp_next(lp, p);
            remaining -= 1;
            picked += 1;
            index += 1;
        }
        picked
    }
}

/// Port of valkey-9.1.2 listpack.c:lpNextRandom.
pub unsafe fn lp_next_random(
    lp: *mut u8,
    mut p: *mut u8,
    index: &mut u32,
    remaining: u32,
    even_only: bool,
    rand: RandFn<'_>,
) -> *mut u8 {
    // port of valkey-9.1.2 listpack.c:lpNextRandom
    let mut i = *index;
    // SAFETY: valid listpack.
    unsafe {
        let total_size = lp_length(lp) as u32;
        while i < total_size && !p.is_null() {
            if even_only && !i.is_multiple_of(2) {
                p = lp_next(lp, p);
                i += 1;
                continue;
            }
            let mut available = total_size - i;
            if even_only {
                available /= 2;
            }
            let random_double = (rand() as f64) / (RAND_MAX as f64);
            let threshold = (remaining as f64) / (available as f64);
            if random_double <= threshold {
                *index = i;
                return p;
            }
            p = lp_next(lp, p);
            i += 1;
        }
    }
    ptr::null_mut()
}

/// Port of valkey-9.1.2 listpack.c:lpRepr, returning the text instead of printing it (the
/// `addr:` field is the offset, not a process address).
pub unsafe fn lp_repr(lp: *mut u8) -> String {
    // port of valkey-9.1.2 listpack.c:lpRepr
    use std::fmt::Write;
    let mut out = String::new();
    // SAFETY: valid listpack.
    unsafe {
        let _ = writeln!(
            out,
            "{{total bytes {}}} {{num entries {}}}",
            lp_bytes(lp),
            lp_length(lp)
        );
        let mut p = lp_first(lp);
        let mut index = 0;
        while !p.is_null() {
            let esb = lp_current_encoded_size_bytes(p);
            let es = lp_current_encoded_size_unsafe(p);
            let bl = lp_encode_backlen(ptr::null_mut(), es as u64);
            let _ = writeln!(
                out,
                "{{\n\toffset: {},\n\tindex: {:2},\n\thdr+entrylen+backlen: {:2},\n\thdrlen: {:3},\n\tbacklen: {:2},\n\tpayload: {}",
                addr(p) - addr(lp),
                index,
                es as usize + bl,
                esb,
                bl,
                es - esb
            );
            let _ = write!(out, "\tbytes: ");
            for k in 0..(es as usize + bl) {
                let _ = write!(out, "{:02x}|", rd(p, k));
            }
            let _ = writeln!(out);
            match lp_value(p) {
                Value::Int(v) => {
                    let _ = writeln!(out, "\t[str]{v}\n}}");
                }
                Value::Str(s) => {
                    let shown = &s[..s.len().min(40)];
                    let _ = write!(out, "\t[str]{}", String::from_utf8_lossy(shown));
                    if s.len() > 40 {
                        out.push_str("...");
                    }
                    let _ = writeln!(out, "\n}}");
                }
            }
            index += 1;
            p = lp_next(lp, p);
        }
        out.push_str("{end}\n\n");
    }
    out
}

#[cfg(test)]
mod tests;
