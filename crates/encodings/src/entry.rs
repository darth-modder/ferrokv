//! Byte-compatible port of valkey-9.1.2 `entry.c` (hash field/value entries).
//!
//! An entry is a field/value sds pair with an optional `mstime_t` expiry. The entry pointer
//! *is* the field sds pointer (a bare `*mut Entry`, like the listpack's bare `*mut u8`), so a
//! hashtable stores entries without any wrapper. There are 4 layouts (see `entry.c`):
//!
//! * Type 1: field sds is `SDS_TYPE_5`; field and value embedded, no expiry.
//! * Type 2: field sds is `SDS_TYPE_8` with aux bits; field and value embedded.
//! * Type 3: field embedded (`SDS_TYPE_8`+), value is a separately allocated sds by pointer.
//! * Type 4: like 3, but the value is a [`StringRef`] (buffer not owned by the entry).
//!
//! ```text
//! embedded:  [expire? i64][field hdr "foo" \0][value hdr8 "bar" \0 (padding)]
//! ptr-value: [expire? i64][value *mut u8][field hdr "foo" \0]
//! ```
//!
//! Memory accounting matches Valkey: embedded entries report exact request sizes
//! (`sdsReqSize`), non-embedded entries report the allocator's usable size of the entry block
//! plus the value allocation, exactly like `entryMemUsage` uses `zmalloc_usable_size`.
//!
//! Deviations from C (all byte-layout compatible):
//! * `entry_is_expired` takes the current time in ms explicitly. In C it reads the global
//!   `commandTimeSnapshot` via `timestampIsExpired`; this crate has no server globals.
//! * Allocation goes through `alloc_acct` (size-class aware) instead of `zmalloc`, following
//!   `listpack.rs` (`request_size`/`adopt_real_size`). With the system allocator the usable
//!   size equals the request, as in the C oracle shim.
//! * No `entryDefrag`/`entryDismissMemory` (fork/defrag hooks live outside `encodings`);
//!   they can be added when the hash type is wired up.
//!
//! # Contract shared by every function
//! * An `entry` pointer was returned by [`entry_create`]/[`entry_update`] (or a related
//!   constructor) and has not been freed. Field/value slices derived from it must not
//!   outlive the entry (or the external buffer, for stringRefs).
#![allow(clippy::missing_safety_doc)]

use crate::hashtable::EntryMut;
use std::alloc::{self, Layout};
use std::ffi::c_void;
use std::ptr;

// ---------------------------------------------------------------------------------------
// SDS primitives (port of valkey-9.1.2 sds.h/sds.c, only what entry.c needs)
// ---------------------------------------------------------------------------------------

/// `SDS_TYPE_5` of sds.h.
pub const SDS_TYPE_5: i32 = 0;
/// `SDS_TYPE_8` of sds.h.
pub const SDS_TYPE_8: i32 = 1;
/// `SDS_TYPE_16` of sds.h.
pub const SDS_TYPE_16: i32 = 2;
/// `SDS_TYPE_32` of sds.h.
pub const SDS_TYPE_32: i32 = 3;
/// `SDS_TYPE_64` of sds.h.
pub const SDS_TYPE_64: i32 = 4;
const SDS_TYPE_MASK: u8 = 7;
const SDS_TYPE_BITS: u32 = 3;

/// Milliseconds since the Unix epoch (`long long` in C).
pub type Mstime = i64;
/// `EXPIRY_NONE` of expire.h: no expiration set.
pub const EXPIRY_NONE: Mstime = -1;

/// `EMBED_VALUE_MAX_ALLOC_SIZE` of entry.h.
pub const EMBED_VALUE_MAX_ALLOC_SIZE: usize = 128;

// port of valkey-9.1.2 sds.c:sdsHdrSize
pub fn sds_hdr_size(typ: i32) -> usize {
    match typ {
        SDS_TYPE_5 => 1,
        SDS_TYPE_8 => 3,
        SDS_TYPE_16 => 5,
        SDS_TYPE_32 => 9,
        SDS_TYPE_64 => 17,
        _ => panic!("unknown sds type {typ}"),
    }
}

// port of valkey-9.1.2 sds.c:sdsReqType
pub fn sds_req_type(string_size: usize) -> i32 {
    if string_size < 1 << 5 {
        return SDS_TYPE_5;
    }
    if string_size < (1 << 8) - 3 {
        return SDS_TYPE_8;
    }
    if string_size < (1 << 16) - 5 {
        return SDS_TYPE_16;
    }
    if string_size < (1 << 32) - 9 {
        return SDS_TYPE_32;
    }
    SDS_TYPE_64
}

// port of valkey-9.1.2 sds.h:sdsTypeMaxSize (64-bit only, like the rest of this port)
fn sds_type_max_size(typ: i32) -> usize {
    match typ {
        SDS_TYPE_5 => (1 << 5) - 1,
        SDS_TYPE_8 => (1 << 8) - 1,
        SDS_TYPE_16 => (1 << 16) - 1,
        SDS_TYPE_32 => (1usize << 32) - 1,
        SDS_TYPE_64 => usize::MAX,
        _ => panic!("unknown sds type {typ}"),
    }
}

// port of valkey-9.1.2 sds.h:sdsReqSize
pub fn sds_req_size(len: usize, typ: i32) -> usize {
    len + sds_hdr_size(typ) + 1
}

// port of valkey-9.1.2 sds.h:sdsType
fn sds_type(s: *const u8) -> i32 {
    // SAFETY: caller guarantees `s` is a live sds with a flags byte before it.
    (unsafe { *s.offset(-1) } & SDS_TYPE_MASK) as i32
}

// port of valkey-9.1.2 sds.h:sdslen
pub unsafe fn sds_len(s: *const u8) -> usize {
    // SAFETY: caller guarantees `s` is a live, well-formed sds.
    unsafe {
        match sds_type(s) {
            SDS_TYPE_5 => (*s.offset(-1) >> SDS_TYPE_BITS) as usize,
            SDS_TYPE_8 => *s.offset(-3) as usize,
            SDS_TYPE_16 => u16::from_le_bytes([*s.offset(-5), *s.offset(-4)]) as usize,
            SDS_TYPE_32 => {
                u32::from_le_bytes([*s.offset(-9), *s.offset(-8), *s.offset(-7), *s.offset(-6)])
                    as usize
            }
            SDS_TYPE_64 => u64::from_le_bytes([
                *s.offset(-17),
                *s.offset(-16),
                *s.offset(-15),
                *s.offset(-14),
                *s.offset(-13),
                *s.offset(-12),
                *s.offset(-11),
                *s.offset(-10),
            ]) as usize,
            t => panic!("unknown sds type {t}"),
        }
    }
}

// port of valkey-9.1.2 sds.h:sdsalloc
pub unsafe fn sds_alloc(s: *const u8) -> usize {
    // SAFETY: caller guarantees `s` is a live, well-formed sds.
    unsafe {
        match sds_type(s) {
            SDS_TYPE_5 => (*s.offset(-1) >> SDS_TYPE_BITS) as usize,
            SDS_TYPE_8 => *s.offset(-2) as usize,
            SDS_TYPE_16 => u16::from_le_bytes([*s.offset(-3), *s.offset(-2)]) as usize,
            SDS_TYPE_32 => {
                u32::from_le_bytes([*s.offset(-5), *s.offset(-4), *s.offset(-3), *s.offset(-2)])
                    as usize
            }
            SDS_TYPE_64 => u64::from_le_bytes([
                *s.offset(-9),
                *s.offset(-8),
                *s.offset(-7),
                *s.offset(-6),
                *s.offset(-5),
                *s.offset(-4),
                *s.offset(-3),
                *s.offset(-2),
            ]) as usize,
            t => panic!("unknown sds type {t}"),
        }
    }
}

/// Read the `alloc` field of an SDS_TYPE_8 sds (entry values are always type 8).
fn sds8_alloc(s: *const u8) -> usize {
    debug_assert_eq!(sds_type(s), SDS_TYPE_8);
    // SAFETY: caller guarantees an SDS_TYPE_8 sds; single-byte read is always aligned.
    unsafe { *s.offset(-2) as usize }
}

// port of valkey-9.1.2 sds.h:sdsGetAuxBit
pub unsafe fn sds_get_aux_bit(s: *const u8, bit: u32) -> bool {
    // SAFETY: caller guarantees `s` is a live sds.
    unsafe {
        if sds_type(s) == SDS_TYPE_5 {
            return false;
        }
        (*s.offset(-1) >> (SDS_TYPE_BITS + bit)) & 1 == 1
    }
}

// port of valkey-9.1.2 sds.h:sdsSetAuxBit
/// Sets an aux bit on a bare sds. Crate-private in step 1a (ADR-0010 (c) §3.1(3)):
/// the sds mutators are no longer public; entry mutation goes through `EntryMut`.
pub(crate) unsafe fn sds_set_aux_bit(s: *mut u8, bit: u32, value: bool) {
    // SAFETY: caller guarantees `s` is a live sds with a flags byte before it.
    unsafe {
        if sds_type(s) == SDS_TYPE_5 {
            return;
        }
        let flags = s.offset(-1);
        if value {
            *flags |= 1 << (SDS_TYPE_BITS + bit);
        } else {
            *flags &= !(1 << (SDS_TYPE_BITS + bit));
        }
    }
}

// port of valkey-9.1.2 sds.c:sdsAllocPtr
pub unsafe fn sds_alloc_ptr(s: *const u8) -> *const u8 {
    // SAFETY: caller guarantees `s` is a live sds; the header is inside the allocation.
    unsafe { s.offset(-(sds_hdr_size(sds_type(s)) as isize)) }
}

// port of valkey-9.1.2 sds.c:sdswrite
//
// The usable size must not exceed the type's max (sds.c: `sdswrite` asserts
// `usable <= sdsTypeMaxSize(type)` in every non-5 arm, and its doc comment says the
// caller must size the type for it). `_sdsnewlen` guarantees it with
// `adjustTypeIfNeeded`, which bumps the type when the allocator's usable size crosses
// a boundary (only observable with size-class allocators); `entryConstruct` passes the
// exact `sdsReqSize`, and the update paths reuse a size-class buffer of the same type.
// A size-class buffer with a too-small type would silently write a truncated `alloc`.
fn sds_write(buf: *mut u8, bufsize: usize, typ: i32, init: *const u8, initlen: usize) -> *mut u8 {
    assert!(bufsize >= sds_req_size(initlen, typ));
    let hdrlen = sds_hdr_size(typ);
    let usable = bufsize - hdrlen - 1;
    // SAFETY: `buf` points to `bufsize` writable bytes (caller contract); header writes stay
    // inside the buffer and `init` holds `initlen` readable bytes.
    unsafe {
        let s = buf.add(hdrlen);
        let fp = s.offset(-1);
        match typ {
            SDS_TYPE_5 => {
                *fp = (typ as u8) | ((initlen as u8) << SDS_TYPE_BITS);
            }
            SDS_TYPE_8 => {
                *buf.add(0) = initlen as u8;
                assert!(usable <= sds_type_max_size(typ));
                *buf.add(1) = usable as u8;
                *fp = typ as u8;
            }
            SDS_TYPE_16 => {
                (buf as *mut u16).write_unaligned(initlen as u16);
                assert!(usable <= sds_type_max_size(typ));
                (buf.add(2) as *mut u16).write_unaligned(usable as u16);
                *fp = typ as u8;
            }
            SDS_TYPE_32 => {
                (buf as *mut u32).write_unaligned(initlen as u32);
                assert!(usable <= sds_type_max_size(typ));
                (buf.add(4) as *mut u32).write_unaligned(usable as u32);
                *fp = typ as u8;
            }
            SDS_TYPE_64 => {
                (buf as *mut u64).write_unaligned(initlen as u64);
                assert!(usable <= sds_type_max_size(typ));
                (buf.add(8) as *mut u64).write_unaligned(usable as u64);
                *fp = typ as u8;
            }
            _ => panic!("unknown sds type {typ}"),
        }
        if initlen > 0 {
            ptr::copy_nonoverlapping(init, s, initlen);
        }
        *s.add(initlen) = 0;
        s
    }
}

// (sdsAllocSize is folded into `entry_mem_usage`, which reads the header fields directly.)

// ---------------------------------------------------------------------------------------
// Allocation (mirrors listpack.rs lp_malloc/adopt_real_size, align 8 for mstime_t)
// ---------------------------------------------------------------------------------------

fn layout(n: usize) -> Layout {
    match Layout::from_size_align(n.max(1), 8) {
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

// port of valkey-9.1.2 zmalloc.c:zmalloc_usable (exact-request trace skipped; entries are small)
unsafe fn entry_malloc(sz: usize) -> *mut u8 {
    alloc_acct::require_accounted_global_allocator();
    let n = request_size(sz);
    // SAFETY: the layout has non-zero size.
    let p = unsafe { alloc::alloc(layout(n)) };
    if p.is_null() {
        return p;
    }
    // SAFETY: a non-null result is a live block with layout size `n`.
    unsafe { adopt_real_size(p, n) }
}

// SAFETY: `p` is a live block from `entry_malloc` whose usable size is `usable`.
// port of valkey-9.1.2 zmalloc.c:zfree (block release for this module)
unsafe fn entry_free_block(p: *mut u8, usable: usize) {
    // SAFETY: live block of this module with layout size `usable`.
    unsafe { alloc::dealloc(p, layout(usable)) };
}

// Usable size of a live entry/value block (`zmalloc_usable_size`).
// SAFETY: `p` is a live block of this module; `requested` is the size it was asked for.
// port of valkey-9.1.2 zmalloc.c:zmalloc_usable (query the block's usable size)
unsafe fn entry_usable_size(p: *mut u8, requested: usize) -> usize {
    // SAFETY: live block of this module (caller contract).
    unsafe { alloc_acct::block_usable_size(p, requested) }
}

// ---------------------------------------------------------------------------------------
// Entry
// ---------------------------------------------------------------------------------------

/// Opaque hash entry. The pointer value is the field sds, exactly like C's `entry *`.
#[repr(transparent)]
pub struct Entry {
    _opaque: [u8; 0],
}

/// `stringRef` of server.h: a non-owning reference to an external value buffer.
#[repr(C)]
pub struct StringRef {
    /// Pointer to the external buffer (not owned by the entry).
    pub buf: *const u8,
    /// Length of the buffer.
    pub len: usize,
}

const AUX_HAS_EXPIRY: u32 = 0;
const AUX_HAS_VALUE_PTR: u32 = 1;
const AUX_HAS_STRING_REF: u32 = 2;

/// Requested entry allocation size and its split, mirroring `entryReqSize`'s out-params.
#[derive(Clone, Copy, Debug)]
struct ReqSize {
    alloc_size: usize,
    embed_value: bool,
    field_type: i32,
    field_size: usize,
    expiry_size: usize,
}

// port of valkey-9.1.2 entry.c:entryReqSize
fn entry_req_size(field_len: usize, value_len: Option<usize>, expiry: Mstime) -> ReqSize {
    let expiry_alloc_size = if expiry == EXPIRY_NONE {
        0
    } else {
        size_of::<Mstime>()
    };
    let mut field_type = sds_req_type(field_len);
    if field_type == SDS_TYPE_5 && expiry_alloc_size > 0 {
        field_type = SDS_TYPE_8;
    }
    let mut field_alloc_size = sds_req_size(field_len, field_type);
    let embedded_value_alloc_size = match value_len {
        Some(v) => sds_req_size(v, SDS_TYPE_8),
        None => 0,
    };
    let mut alloc_size = field_alloc_size + expiry_alloc_size;
    let mut embed_value = false;
    if value_len.is_some() {
        if alloc_size + embedded_value_alloc_size <= EMBED_VALUE_MAX_ALLOC_SIZE {
            embed_value = true;
            alloc_size += embedded_value_alloc_size;
        } else {
            embed_value = false;
            alloc_size += size_of::<*mut u8>();
            if field_type == SDS_TYPE_5 {
                field_type = SDS_TYPE_8;
                alloc_size -= field_alloc_size;
                field_alloc_size = sds_req_size(field_len, field_type);
                alloc_size += field_alloc_size;
            }
        }
    }
    ReqSize {
        alloc_size,
        embed_value,
        field_type,
        field_size: field_alloc_size,
        expiry_size: expiry_alloc_size,
    }
}

// port of valkey-9.1.2 entry.c:entryGetField
//
// Read surface (ADR-0010 (c) §3.1(3)): the field is handed out read-only. Writing
// the field bytes or aux bits needs a minted handle (step 1a `EntryMut`).
pub unsafe fn entry_get_field(entry: *const Entry) -> *const u8 {
    entry as *const u8
}

/// SDS type of the entry's field (SDS_TYPE_5 = type-1 layout, else type-2+).
pub unsafe fn entry_field_sds_type(entry: *const Entry) -> i32 {
    // SAFETY: pointer arguments satisfy the shared contract in the module docs.
    unsafe { sds_type(entry_get_field(entry)) }
}

// port of valkey-9.1.2 entry.c:entryHasValuePtr (static in C; needed for layout tests)
fn entry_has_value_ptr(entry: *const Entry) -> bool {
    // SAFETY: reading our own aux bit from a live entry (caller contract).
    unsafe { sds_get_aux_bit(entry_get_field(entry), AUX_HAS_VALUE_PTR) }
}

// port of valkey-9.1.2 entry.c:entryHasEmbeddedValue
pub unsafe fn entry_has_embedded_value(entry: *const Entry) -> bool {
    !entry_has_value_ptr(entry)
}

// port of valkey-9.1.2 entry.c:entryHasStringRef
pub unsafe fn entry_has_string_ref(entry: *const Entry) -> bool {
    // SAFETY: pointer arguments satisfy the shared contract in the module docs.
    unsafe {
        entry_has_value_ptr(entry) && sds_get_aux_bit(entry_get_field(entry), AUX_HAS_STRING_REF)
    }
}

// port of valkey-9.1.2 entry.c:entryHasExpiry
pub unsafe fn entry_has_expiry(entry: *const Entry) -> bool {
    // SAFETY: pointer arguments satisfy the shared contract in the module docs.
    unsafe { sds_get_aux_bit(entry_get_field(entry), AUX_HAS_EXPIRY) }
}

// port of valkey-9.1.2 entry.c:entryGetValueRef (static in C)
fn entry_get_value_ref(entry: *const Entry) -> *mut *mut u8 {
    debug_assert!(entry_has_value_ptr(entry));
    // The value pointer slot sits right before the field allocation (layout contract);
    // it holds a live `*mut u8`. No unsafe ops needed: plain pointer arithmetic on a
    // SAFETY: the field sds derives from a live entry, and the subtraction stays inside
    // the entry block (layout contract).
    unsafe {
        let field = entry_get_field(entry);
        (sds_alloc_ptr(field) as *mut u8).offset(-(size_of::<*mut u8>() as isize)) as *mut *mut u8
    }
}

// port of valkey-9.1.2 entry.c:entryGetAllocPtr (static in C)
fn entry_get_alloc_ptr(entry: *const Entry) -> *mut u8 {
    // SAFETY: layout contract: [expiry?][value-ptr?][field hdr+data].
    unsafe {
        let mut buf = sds_alloc_ptr(entry_get_field(entry)) as *mut u8;
        if entry_has_value_ptr(entry) {
            buf = buf.offset(-(size_of::<*mut u8>() as isize));
        }
        if entry_has_expiry(entry) {
            buf = buf.offset(-(size_of::<Mstime>() as isize));
        }
        buf
    }
}

// port of valkey-9.1.2 entry.c:entryGetExpiryRef (static in C)
fn entry_get_expiry_ref(entry: *const Entry) -> *mut Mstime {
    // SAFETY: `entry` is live with an expiry slot (caller contract).
    debug_assert!(unsafe { entry_has_expiry(entry) });
    entry_get_alloc_ptr(entry) as *mut Mstime
}

// port of valkey-9.1.2 entry.c:entryGetValue
//
// Read surface (ADR-0010 (c) §3.1(3)): the value is handed out read-only.
pub unsafe fn entry_get_value(entry: *const Entry) -> (*const u8, usize) {
    // SAFETY: pointer arguments satisfy the shared contract in the module docs.
    unsafe {
        if entry_has_embedded_value(entry) {
            // SAFETY: layout contract: value sds8 follows field data + NUL; both live.
            let field = entry_get_field(entry);
            let offset = sds_len(field) + 1 + sds_hdr_size(SDS_TYPE_8);
            let value = (entry as *const u8).add(offset);
            let len = sds_len(value);
            (value, len)
        } else if entry_has_string_ref(entry) {
            // SAFETY: value slot holds a live `*mut StringRef` (layout contract).
            let r = *entry_get_value_ref(entry) as *mut StringRef;
            if r.is_null() {
                return (ptr::null(), 0);
            }
            ((*r).buf, (*r).len)
        } else {
            // SAFETY: value slot holds a live sds (layout contract).
            let v = *entry_get_value_ref(entry);
            (v as *const u8, sds_len(v))
        }
    }
}

/// Field bytes of the entry.
// SAFETY: the entry is live; the caller must not use the slice after the entry is freed.
pub unsafe fn entry_get_field_bytes<'a>(entry: *const Entry) -> &'a [u8] {
    // SAFETY: field sds is live; the returned borrow is tied to no lifetime by the caller.
    unsafe {
        let f = entry_get_field(entry);
        std::slice::from_raw_parts(f, sds_len(f))
    }
}

/// Value bytes of the entry.
// SAFETY: the entry (or the external buffer, for stringRefs) is live; the caller must not
// use the slice after the entry is freed.
pub unsafe fn entry_get_value_bytes<'a>(entry: *const Entry) -> &'a [u8] {
    // SAFETY: value bytes are live while the entry is live (or the external buf for refs).
    unsafe {
        let (p, len) = entry_get_value(entry);
        if p.is_null() {
            &[]
        } else {
            std::slice::from_raw_parts(p, len)
        }
    }
}

// port of valkey-9.1.2 entry.c:entryGetExpiry
pub unsafe fn entry_get_expiry(entry: *const Entry) -> Mstime {
    // SAFETY: pointer arguments satisfy the shared contract in the module docs.
    unsafe {
        if entry_has_expiry(entry) {
            // SAFETY: expiry slot is a live, aligned mstime_t (alloc is 8-aligned).
            ptr::read(entry_get_expiry_ref(entry))
        } else {
            EXPIRY_NONE
        }
    }
}

// port of valkey-9.1.2 entry.c:entryFreeValuePtr (static in C)
fn entry_free_value_ptr(entry: *mut Entry) {
    debug_assert!(entry_has_value_ptr(entry));
    // SAFETY: value slot holds a live owned value (layout contract).
    unsafe {
        let slot = entry_get_value_ref(entry);
        if entry_has_string_ref(entry) {
            let r = *slot as *mut StringRef;
            if !r.is_null() {
                let usable = entry_usable_size(r as *mut u8, size_of::<StringRef>());
                entry_free_block(r as *mut u8, usable);
            }
        } else {
            let v = *slot;
            if !v.is_null() {
                let req = sds_req_size(sds_len(v), sds_type(v));
                let base = sds_alloc_ptr(v) as *mut u8;
                let usable = entry_usable_size(base, request_size(req));
                entry_free_block(base, usable);
            }
        }
        *slot = ptr::null_mut();
    }
}

// port of valkey-9.1.2 entry.c:entrySetValueSds (static in C)
fn entry_set_value_sds(e: *mut Entry, value: *mut u8) {
    debug_assert!(entry_has_value_ptr(e));
    entry_free_value_ptr(e);
    // SAFETY: `e` is a live value-ptr entry (caller contract).
    unsafe {
        if entry_has_string_ref(e) {
            sds_set_aux_bit(entry_get_field(e) as *mut u8, AUX_HAS_STRING_REF, false);
        }
    }
    // SAFETY: slot is live (layout contract).
    unsafe {
        *entry_get_value_ref(e) = value;
    }
}

// port of valkey-9.1.2 sds.c:sdsnewlen
fn sds_newlen(init: &[u8]) -> *mut u8 {
    let mut typ = sds_req_type(init.len());
    if typ == SDS_TYPE_5 && init.is_empty() {
        typ = SDS_TYPE_8;
    }
    let req = sds_req_size(init.len(), typ);
    // SAFETY: fresh block from this module.
    unsafe {
        let buf = entry_malloc(req);
        if buf.is_null() {
            alloc::handle_alloc_error(layout(request_size(req)));
        }
        // Like C `_sdsnewlen` + `adjustTypeIfNeeded`: the sds `alloc` records
        // the allocator's usable size, bumping the type when the slack crosses
        // a size boundary (only observable with size-class allocators).
        let bufsize = entry_usable_size(buf, request_size(req));
        if typ != SDS_TYPE_5 && bufsize - sds_hdr_size(typ) - 1 > sds_type_max_size(typ) {
            typ = sds_req_type(bufsize - sds_hdr_size(typ) - 1);
        }
        sds_write(buf, bufsize, typ, init.as_ptr(), init.len())
    }
}

/// A transient bare sds copy of `init` for hashtable probes: the table type's
/// `hash_function`/`key_compare` see sds keys on both sides, exactly like C
/// (where callers pass an `sds` field). The caller frees it with [`sds_free`]
/// once the probe is done; it must never be stored in a table or an entry.
pub fn sds_newlen_tmp(init: &[u8]) -> *mut u8 {
    sds_newlen(init)
}

/// Frees a bare sds from [`sds_newlen_tmp`].
///
/// # Safety
/// `s` is a live bare sds from [`sds_newlen_tmp`], not stored anywhere.
pub unsafe fn sds_free_tmp(s: *mut u8) {
    // SAFETY: by the contract; the layout mirrors `sds_newlen`'s allocation.
    unsafe {
        if s.is_null() {
            return;
        }
        let base = sds_alloc_ptr(s);
        let req = sds_req_size(sds_len(s), sds_type(s));
        entry_free_block(
            base as *mut u8,
            entry_usable_size(base as *mut u8, request_size(req)),
        );
    }
}

// port of valkey-9.1.2 entry.c:entryConstruct (static in C)
//
// Takes ownership of `sds_value` (must be a live sds of this module, or null when the value
// is embedded/absent) and of `stringref_value` (likewise). `field` is borrowed.
#[allow(clippy::too_many_arguments)]
fn entry_construct(
    req: ReqSize,
    field: &[u8],
    sds_value: *mut u8,
    stringref_value: *mut StringRef,
    expiry: Mstime,
) -> *mut Entry {
    debug_assert!(
        (sds_value.is_null() && stringref_value.is_null() && req.embed_value)
            || (!sds_value.is_null() && stringref_value.is_null())
            || (sds_value.is_null() && !stringref_value.is_null() && !req.embed_value)
    );
    // SAFETY: fresh block from this module, sized for the layout below.
    unsafe {
        let buf = entry_malloc(req.alloc_size);
        if buf.is_null() {
            alloc::handle_alloc_error(layout(request_size(req.alloc_size)));
        }
        // Like C's `zmalloc_usable`, absorb allocator slack into the buffer so the
        // embedded value's `alloc` spans the real block (entry.c:315,331-333).
        let mut bufsize = entry_usable_size(buf, request_size(req.alloc_size));
        debug_assert!(bufsize >= req.alloc_size);
        let base = buf;
        let mut buf = buf;
        if req.expiry_size > 0 {
            ptr::write(base as *mut Mstime, expiry);
            buf = buf.add(req.expiry_size);
            bufsize -= req.expiry_size;
        }
        if !req.embed_value {
            let vp = if !sds_value.is_null() {
                sds_value as *mut StringRef
            } else {
                stringref_value
            };
            ptr::write(buf as *mut *mut StringRef, vp);
            buf = buf.add(size_of::<*mut u8>());
        } else if !sds_value.is_null() {
            let vlen = sds_len(sds_value);
            sds_write(
                buf.add(req.field_size),
                bufsize - req.field_size,
                SDS_TYPE_8,
                sds_value,
                vlen,
            );
            let vreq = sds_req_size(vlen, sds_type(sds_value));
            let vbase = sds_alloc_ptr(sds_value) as *mut u8;
            let vusable = entry_usable_size(vbase, request_size(vreq));
            entry_free_block(vbase, vusable);
        }
        let new_entry = sds_write(
            buf,
            req.field_size,
            req.field_type,
            field.as_ptr(),
            field.len(),
        ) as *mut Entry;
        sds_set_aux_bit(
            entry_get_field(new_entry) as *mut u8,
            AUX_HAS_VALUE_PTR,
            !req.embed_value,
        );
        sds_set_aux_bit(
            entry_get_field(new_entry) as *mut u8,
            AUX_HAS_EXPIRY,
            req.expiry_size > 0,
        );
        debug_assert_eq!(
            sds_get_aux_bit(entry_get_field(new_entry), AUX_HAS_VALUE_PTR),
            !req.embed_value
        );
        debug_assert_eq!(
            sds_get_aux_bit(entry_get_field(new_entry), AUX_HAS_EXPIRY),
            req.expiry_size > 0
        );
        let _ = base;
        new_entry
    }
}

// port of valkey-9.1.2 entry.c:entryCreate
// The value is mandatory, exactly like C (`entryCreate(field, value, expiry)`:
// there is no valueless entry layout; sizing a block without the pointer slot
// and then writing it is a heap out-of-bounds write). `value` is borrowed and
// copied into the entry.
//
// Funnelled (ADR-0010 (c) §3.2): returns an [`OwnedEntry`], which the caller
// installs with `hashtable_insert_at_position` (via `into_raw`) or frees with
// [`entry_free`].
pub fn entry_create(field: &[u8], value: &[u8], expiry: Mstime) -> OwnedEntry {
    let sds_value: *mut u8 = sds_newlen(value);
    let req = entry_req_size(field.len(), Some(value.len()), expiry);
    OwnedEntry::from_raw(entry_construct(
        req,
        field,
        sds_value,
        ptr::null_mut(),
        expiry,
    ))
}

/// A detached entry: freshly created ([`entry_create`]) or freshly rebuilt
/// ([`entry_update`], [`entry_update_as_string_ref`], [`entry_set_expiry`]), and
/// not yet installed in any table — or, on the mutators' in-place path, the same
/// table-resident pointer handed back for the caller to recognise.
///
/// The wrapper is documentation, not enforcement: like a raw pointer, dropping it
/// without installing or freeing leaks a detached entry (nothing is tracked, and
/// there is no `Drop`). Install with `hashtable_insert_at_position` /
/// `hashtable_replace_reallocated_entry` (via [`OwnedEntry::into_raw`]), free a
/// detached entry with [`entry_free`], and drop the wrapper untouched when the
/// pointer never left its table slot.
#[must_use = "an OwnedEntry must be installed in a table, freed with entry_free, or recognised as still table-resident"]
pub struct OwnedEntry {
    ptr: *mut Entry,
}

impl OwnedEntry {
    fn from_raw(ptr: *mut Entry) -> OwnedEntry {
        debug_assert!(!ptr.is_null());
        OwnedEntry { ptr }
    }

    /// Wrap a live entry pointer. Test-oracle seam only (the oracle drives raw
    /// test entries without a table): production code obtains `OwnedEntry` from
    /// `entry_create` / `entry_update*`. Available only under `cfg(test)` or
    /// the `oracle-seams` cargo feature.
    ///
    /// # Safety
    /// `ptr` is a live entry owned by the caller, detached or table-resident
    /// exactly as the call site documents.
    #[doc(hidden)]
    #[cfg(any(test, feature = "oracle-seams"))]
    pub unsafe fn __from_raw(ptr: *mut Entry) -> OwnedEntry {
        OwnedEntry { ptr }
    }

    /// The entry, read-only.
    #[inline]
    pub fn as_ptr(&self) -> *const Entry {
        self.ptr as *const Entry
    }

    /// Consumes the wrapper back into the raw entry pointer, transferring the
    /// install-or-free obligation to the caller.
    #[inline]
    pub fn into_raw(self) -> *mut Entry {
        self.ptr
    }
}

// port of valkey-9.1.2 entry.c:entryUpdateAsStringRef
//
// Funnelled (ADR-0010 (c) §3.2): takes the minted [`EntryMut`] by value. The old
// entry is freed on the rebuild path, so the handle must not survive the call.
pub unsafe fn entry_update_as_string_ref(
    em: EntryMut<'_>,
    buf: *const u8,
    len: usize,
    expiry: Mstime,
) -> OwnedEntry {
    let e: *mut Entry = em.into_raw() as *mut Entry;
    // SAFETY: pointer arguments satisfy the shared contract in the module docs.
    unsafe {
        let entry_expiry = entry_get_expiry(e);
        let expiry_add_remove =
            expiry != entry_expiry && (entry_expiry == EXPIRY_NONE || expiry == EXPIRY_NONE);
        // SAFETY: entry `e` is live (caller contract) for all reads below.
        if entry_has_value_ptr(e) && !expiry_add_remove {
            if entry_has_string_ref(e) {
                let r = *entry_get_value_ref(e) as *mut StringRef;
                (*r).buf = buf;
                (*r).len = len;
            } else {
                let r = entry_malloc(size_of::<StringRef>()) as *mut StringRef;
                if r.is_null() {
                    alloc::handle_alloc_error(layout(request_size(size_of::<StringRef>())));
                }
                ptr::write(r, StringRef { buf, len });
                let slot = entry_get_value_ref(e);
                let old = *slot;
                if !old.is_null() {
                    let req = sds_req_size(sds_len(old), sds_type(old));
                    let base = sds_alloc_ptr(old) as *mut u8;
                    let usable = entry_usable_size(base, request_size(req));
                    entry_free_block(base, usable);
                }
                *slot = r as *mut u8;
                sds_set_aux_bit(entry_get_field(e) as *mut u8, AUX_HAS_STRING_REF, true);
            }
            if expiry != EXPIRY_NONE {
                ptr::write(entry_get_expiry_ref(e), expiry);
            }
            return OwnedEntry::from_raw(e);
        }
        let r = entry_malloc(size_of::<StringRef>()) as *mut StringRef;
        if r.is_null() {
            alloc::handle_alloc_error(layout(request_size(size_of::<StringRef>())));
        }
        ptr::write(r, StringRef { buf, len });
        // SAFETY: entry `e` is live (caller contract); copied out immediately.
        let field = entry_get_field_bytes(e).to_vec();
        let field_size = sds_req_size(field.len(), SDS_TYPE_8);
        let mut alloc_size = field_size + size_of::<*mut u8>();
        if expiry != EXPIRY_NONE {
            alloc_size += size_of::<Mstime>();
        }
        let expiry_size = if expiry != EXPIRY_NONE {
            size_of::<Mstime>()
        } else {
            0
        };
        let req = ReqSize {
            alloc_size,
            embed_value: false,
            field_type: SDS_TYPE_8,
            field_size,
            expiry_size,
        };
        let new_entry = entry_construct(req, &field, ptr::null_mut(), r, expiry);
        entry_free(e);
        sds_set_aux_bit(
            entry_get_field(new_entry) as *mut u8,
            AUX_HAS_STRING_REF,
            true,
        );
        OwnedEntry::from_raw(new_entry)
    }
}

// port of valkey-9.1.2 entry.c:entryUpdate
//
// Funnelled (ADR-0010 (c) §3.2): takes the minted [`EntryMut`] by value. The old
// entry is freed on the rebuild path, so the handle must not survive the call.
// The result is an [`OwnedEntry`]: on the in-place path it wraps the same
// table-resident pointer (recognise it and drop the wrapper); otherwise install
// it with `hashtable_replace_reallocated_entry`.
pub unsafe fn entry_update(em: EntryMut<'_>, value: Option<&[u8]>, expiry: Mstime) -> OwnedEntry {
    // The hit record rides through the re-mint below (step 1b's `touch` slot).
    let (table, root) = em.chain_slot();
    let e: *mut Entry = em.into_raw() as *mut Entry;
    // SAFETY: pointer arguments satisfy the shared contract in the module docs.
    unsafe {
        // SAFETY: entry `e` is live (caller contract).
        if entry_has_string_ref(e) && value.is_none() {
            let r = *entry_get_value_ref(e) as *mut StringRef;
            // Re-mint for the stringRef path: the handle was consumed above,
            // and this entry is still table-resident here.
            return entry_update_as_string_ref(
                EntryMut::mint_at(e as *mut c_void, table, root),
                (*r).buf,
                (*r).len,
                expiry,
            );
        }
        let update_value = value.is_some();
        let curr_expiry = entry_get_expiry(e);
        let update_expiry = expiry != curr_expiry;
        if !update_value && !update_expiry {
            return OwnedEntry::from_raw(e);
        }
        // Borrow, don't copy: the field/value bytes stay live in `e` for the
        // whole decision below (nothing is freed until the rebuild path's
        // `entry_free`). Copies happen only when rebuilding.
        // SAFETY: entry `e` is live (caller contract); raw parts, no borrow kept.
        let field_len = sds_len(entry_get_field(e));
        let (value_ptr, value_len): (*const u8, usize) = match value {
            Some(v) => (v.as_ptr(), v.len()),
            None => entry_get_value(e),
        };
        let req = entry_req_size(field_len, Some(value_len), expiry);
        let current_embedded_usage = if entry_has_embedded_value(e) {
            entry_mem_usage(e)
        } else {
            0
        };
        let expiry_add_remove =
            update_expiry && (curr_expiry == EXPIRY_NONE || expiry == EXPIRY_NONE);
        let value_change_encoding =
            update_value && (req.embed_value != entry_has_embedded_value(e));
        // port of valkey-9.1.2 entry.c:entryUpdate — the [3/4, current] in-place rule.
        let create_new_entry = expiry_add_remove
            || value_change_encoding
            || (update_value
                && entry_has_embedded_value(e)
                && !(req.alloc_size <= EMBED_VALUE_MAX_ALLOC_SIZE
                    && req.alloc_size <= current_embedded_usage
                    && req.alloc_size >= current_embedded_usage * 3 / 4));

        if !create_new_entry {
            if update_expiry {
                assert!(entry_has_expiry(e));
                // SAFETY: expiry slot is live and aligned (layout contract).
                ptr::write(entry_get_expiry_ref(e), expiry);
            }
            if update_value {
                if entry_has_embedded_value(e) {
                    let (old_value, _) = entry_get_value(e);
                    // The old value's header reserves the old allocation span (`sdsalloc`),
                    // so rewriting a smaller-or-equal value in place stays in bounds.
                    let value_size = sds_hdr_size(SDS_TYPE_8) + sds8_alloc(old_value) + 1;
                    sds_write(
                        sds_alloc_ptr(old_value) as *mut u8,
                        value_size,
                        SDS_TYPE_8,
                        value_ptr,
                        value_len,
                    );
                } else {
                    entry_set_value_sds(e, sds_newlen_from_ptr(value_ptr, value_len));
                }
            }
            return OwnedEntry::from_raw(e);
        }

        // Rebuild path only: copy the field out now (it must survive the
        // `entry_free(e)` below; `entry_construct` copies it synchronously).
        // SAFETY: entry `e` is live (caller contract); copied out immediately.
        let field = entry_get_field_bytes(e).to_vec();
        // New entry: hand the value sds over when only the expiry changes (no dup).
        let sds_value: *mut u8 = if !update_value {
            if entry_has_embedded_value(e) {
                sds_dup_from_ptr(value_ptr, value_len)
            } else {
                // SAFETY: steal the pointer out of the old entry so `entry_free` below
                // does not free it (C hands the sds over the same way).
                let slot = entry_get_value_ref(e);
                let v = *slot;
                *slot = ptr::null_mut();
                if entry_has_string_ref(e) {
                    // A stringRef value cannot be embedded; dup its bytes as an sds.
                    let r = v as *mut StringRef;
                    let bytes = std::slice::from_raw_parts((*r).buf, (*r).len);
                    let dup = sds_newlen(bytes);
                    let usable = entry_usable_size(v, size_of::<StringRef>());
                    entry_free_block(v, usable);
                    sds_set_aux_bit(entry_get_field(e) as *mut u8, AUX_HAS_STRING_REF, false);
                    dup
                } else {
                    v
                }
            }
        } else {
            sds_newlen_from_ptr(value_ptr, value_len)
        };
        let new_entry = entry_construct(req, &field, sds_value, ptr::null_mut(), expiry);
        entry_free(e);
        debug_assert_eq!(
            sds_get_aux_bit(entry_get_field(new_entry), AUX_HAS_VALUE_PTR),
            !req.embed_value
        );
        debug_assert_eq!(
            sds_get_aux_bit(entry_get_field(new_entry), AUX_HAS_EXPIRY),
            req.expiry_size > 0
        );
        assert!(!new_entry.is_null());
        OwnedEntry::from_raw(new_entry)
    }
}

// port of valkey-9.1.2 sds.c:sdsnewlen (borrowed-slice variant for updates)
fn sds_newlen_from_ptr(p: *const u8, len: usize) -> *mut u8 {
    // SAFETY: `p` holds `len` readable bytes (caller contract).
    unsafe {
        sds_newlen(if len == 0 {
            &[]
        } else {
            std::slice::from_raw_parts(p, len)
        })
    }
}

// port of valkey-9.1.2 sds.c:sdsdup (duplicate live sds bytes into a fresh sds)
fn sds_dup_from_ptr(p: *const u8, len: usize) -> *mut u8 {
    sds_newlen_from_ptr(p, len)
}

// port of valkey-9.1.2 entry.c:entrySetExpiry
//
// Funnelled (ADR-0010 (c) §3.2): takes the minted [`EntryMut`] by value.
pub unsafe fn entry_set_expiry(em: EntryMut<'_>, expiry: Mstime) -> OwnedEntry {
    // The hit record rides through the re-mints below (step 1b's `touch` slot).
    let (table, root) = em.chain_slot();
    let e: *mut Entry = em.into_raw() as *mut Entry;
    // SAFETY: pointer arguments satisfy the shared contract in the module docs.
    unsafe {
        if expiry != EXPIRY_NONE && entry_has_expiry(e) {
            // SAFETY: expiry slot is live and aligned (layout contract).
            ptr::write(entry_get_expiry_ref(e), expiry);
            return OwnedEntry::from_raw(e);
        }
        // SAFETY: entry `e` is live (caller contract).
        if entry_has_string_ref(e) {
            let r = *entry_get_value_ref(e) as *mut StringRef;
            // Re-mint for the stringRef path (see `entry_update`).
            return entry_update_as_string_ref(
                EntryMut::mint_at(e as *mut c_void, table, root),
                (*r).buf,
                (*r).len,
                expiry,
            );
        }
        entry_update(
            EntryMut::mint_at(e as *mut c_void, table, root),
            None,
            expiry,
        )
    }
}

// port of valkey-9.1.2 entry.c:entryIsExpired
pub unsafe fn entry_is_expired(entry: *const Entry, now_ms: Mstime) -> bool {
    // SAFETY: pointer arguments satisfy the shared contract in the module docs.
    unsafe {
        let expiry = entry_get_expiry(entry);
        // Matches C exactly: entry.c checks `== EXPIRY_NONE` first, then
        // expire.c:timestampIsExpired returns false for any negative `when`
        // (`if (when < 0) return false; /* no expire */`), and `now > when`
        // otherwise (expiry == now is not expired).
        if expiry < 0 {
            return false;
        }
        now_ms > expiry
    }
}

// port of valkey-9.1.2 entry.c:entryFree
pub unsafe fn entry_free(entry: *mut Entry) {
    // SAFETY: pointer arguments satisfy the shared contract in the module docs.
    unsafe {
        if entry.is_null() {
            return;
        }
        if entry_has_value_ptr(entry) {
            entry_free_value_ptr(entry);
        }
        let alloc = entry_get_alloc_ptr(entry);
        // The free hint must name the block's real layout size. Embedded blocks are never
        // resized, and in-place value rewrites preserve the value's `alloc` span, so the
        // original request is recoverable from the content (the hint is authoritative only
        // with the system allocator; elsewhere `block_usable_size` reports the real size).
        let req = if entry_has_embedded_value(entry) {
            let field = entry as *const u8;
            let (v, _) = entry_get_value(entry);
            let mut h = sds_req_size(sds_len(field), sds_type(field))
                + sds_hdr_size(SDS_TYPE_8)
                + sds8_alloc(v)
                + 1;
            if entry_has_expiry(entry) {
                h += size_of::<Mstime>();
            }
            // SAFETY: `alloc` is a live block of this module.
            entry_usable_size(alloc, request_size(h))
        } else {
            // SAFETY: `alloc` is a live block of this module.
            let field = entry as *const u8;
            let approx = sds_req_size(sds_len(field), sds_type(field))
                + size_of::<*mut u8>()
                + if entry_has_expiry(entry) {
                    size_of::<Mstime>()
                } else {
                    0
                };
            entry_usable_size(alloc, request_size(approx))
        };
        // SAFETY: `alloc` is a live block of this module with layout size `req`.
        entry_free_block(alloc, req);
    }
}

// port of valkey-9.1.2 entry.c:entryMemUsage
pub unsafe fn entry_mem_usage(entry: *const Entry) -> usize {
    // SAFETY: pointer arguments satisfy the shared contract in the module docs.
    unsafe {
        if entry_has_embedded_value(entry) {
            let mut mem = sds_req_size(sds_len(entry as *const u8), sds_type(entry as *const u8));
            if entry_has_expiry(entry) {
                mem += size_of::<Mstime>();
            }
            let (v, _) = entry_get_value(entry);
            mem += sds_hdr_size(SDS_TYPE_8) + sds8_alloc(v) + 1;
            mem
        } else {
            let alloc = entry_get_alloc_ptr(entry);
            let field = entry as *const u8;
            let approx = sds_req_size(sds_len(field), sds_type(field))
                + size_of::<*mut u8>()
                + if entry_has_expiry(entry) {
                    size_of::<Mstime>()
                } else {
                    0
                };
            // SAFETY: `alloc` is a live block of this module.
            let mut mem = entry_usable_size(alloc, request_size(approx));
            if entry_has_string_ref(entry) {
                // SAFETY: stringRef allocation is live (layout contract).
                let r = *entry_get_value_ref(entry) as *mut StringRef;
                if !r.is_null() {
                    mem += entry_usable_size(r as *mut u8, size_of::<StringRef>());
                }
            } else {
                let (v, _) = entry_get_value(entry);
                // SAFETY: value sds is live (layout contract); size is queried on the base.
                let req = sds_req_size(sds_len(v), sds_type(v));
                mem += entry_usable_size(sds_alloc_ptr(v) as *mut u8, request_size(req));
            }
            mem
        }
    }
}

/// Requested allocation size for an entry (`entryReqSize`'s return, for tests).
pub fn entry_req_size_pub(field_len: usize, value_len: Option<usize>, expiry: Mstime) -> usize {
    entry_req_size(field_len, value_len, expiry).alloc_size
}

#[cfg(test)]
mod tests {
    use super::*;

    fn field(e: *const Entry) -> Vec<u8> {
        // SAFETY: test entries are live for the whole test.
        unsafe { entry_get_field_bytes(e).to_vec() }
    }
    fn value(e: *const Entry) -> Vec<u8> {
        // SAFETY: test entries are live for the whole test.
        unsafe { entry_get_value_bytes(e).to_vec() }
    }

    // Funnelled-mutator shims for the unit tests: the tests drive detached
    // entries without a table, so they mint with the detached sentinel
    // (`usize::MAX`: no table; step 1b skips it). Production code mints
    // through `TableMut` probes with the hit chain's `(table, root)`.
    // SAFETY (all three): the test entry is a live detached allocation.
    unsafe fn wrap(e: *mut Entry) -> EntryMut<'static> {
        unsafe { EntryMut::mint_at(e as *mut c_void, usize::MAX, usize::MAX) }
    }
    unsafe fn upd(e: *mut Entry, value: Option<&[u8]>, expiry: Mstime) -> *mut Entry {
        unsafe { entry_update(wrap(e), value, expiry).into_raw() }
    }
    unsafe fn upd_ref(e: *mut Entry, buf: *const u8, len: usize, expiry: Mstime) -> *mut Entry {
        unsafe { entry_update_as_string_ref(wrap(e), buf, len, expiry).into_raw() }
    }
    unsafe fn set_exp(e: *mut Entry, expiry: Mstime) -> *mut Entry {
        unsafe { entry_set_expiry(wrap(e), expiry).into_raw() }
    }

    #[cfg(all(any(feature = "jemalloc", feature = "mimalloc"), not(miri)))]
    #[test]
    fn value_sds_alloc_records_usable_size() {
        // SAFETY: test-only; blocks come from this module's allocator.
        // Like C `_sdsnewlen` + `adjustTypeIfNeeded`: the value sds `alloc`
        // must span the allocator's usable size (including the type bump when
        // the slack crosses a size boundary), not just the request. Fails
        // before the fix wherever the size class adds slack.
        unsafe {
            // TYPE_5 stores no alloc field (length lives in the flags byte, as
            // in C), so only non-5 types can absorb slack.
            for len in [40usize, 100, 250, 251, 252, 300] {
                let v = vec![b'x'; len];
                let s = sds_newlen(&v);
                let typ = sds_type(s);
                assert_ne!(typ, SDS_TYPE_5, "len={len}");
                let base = sds_alloc_ptr(s) as *mut u8;
                let usable = entry_usable_size(base, request_size(sds_req_size(len, typ)));
                assert_eq!(
                    sds_alloc(s) + sds_hdr_size(typ) + 1,
                    usable,
                    "alloc spans usable (len={len} type={typ})"
                );
                entry_free_block(base, usable);
            }
        }
    }

    #[test]
    fn create_with_empty_value_is_in_bounds() {
        // SAFETY: test-only; every pointer derives from a live test allocation.
        // The old `entry_create(field, None, …)` path sized the block without
        // the value pointer slot and then wrote it (heap OOB, caught by Miri).
        // The value is now mandatory like C `entryCreate`; the closest shape —
        // an empty value — must stay in bounds. Runs under Miri.
        unsafe {
            let e = entry_create(b"field", b"", EXPIRY_NONE).into_raw();
            assert!(!e.is_null());
            assert_eq!(field(e), b"field");
            assert_eq!(value(e), b"");
            entry_free(e);
            let e = entry_create(b"", b"v", 777).into_raw();
            assert_eq!(field(e), b"");
            assert_eq!(value(e), b"v");
            assert_eq!(entry_get_expiry(e), 777);
            entry_free(e);
        }
    }

    // LOW-5: the `sds_write` asserts (`usable <= sdsTypeMaxSize(type)` in
    // every non-5 arm). Sizes around the SDS type boundaries must roundtrip
    // without tripping them, in debug (asserts on) and release alike.
    #[test]
    fn sds_boundary_sizes_roundtrip() {
        // SAFETY: test-only; every pointer derives from a live test allocation.
        unsafe {
            for &n in &[0usize, 1, 31, 32, 33, 252, 253, 254, 255, 256, 300, 65535] {
                let bytes = vec![b'x'; n];
                for expiry in [EXPIRY_NONE, 777] {
                    let e = entry_create(&bytes, &bytes, expiry).into_raw();
                    assert!(!e.is_null());
                    assert_eq!(field(e), bytes);
                    assert_eq!(value(e), bytes);
                    assert_eq!(entry_get_expiry(e), expiry);
                    // The recorded usable size fits the value's SDS type.
                    let (v, _) = entry_get_value(e);
                    assert!(entry_mem_usage(e) > 0);
                    let _ = v;
                    entry_free(e);
                }
            }
        }
    }

    #[test]
    fn embedded_type5_layout_matches_valkey() {
        // SAFETY: test-only; every pointer derives from a live test allocation.
        unsafe {
            let e = entry_create(b"foo", b"bar", EXPIRY_NONE).into_raw();
            assert!(!e.is_null());
            assert!(entry_has_embedded_value(e));
            assert!(!entry_has_expiry(e));
            assert!(!entry_has_string_ref(e));
            assert_eq!(sds_type(entry_get_field(e)), SDS_TYPE_5);
            assert_eq!(field(e), b"foo");
            assert_eq!(value(e), b"bar");
            assert_eq!(entry_get_expiry(e), EXPIRY_NONE);
            // entryMemUsage: field req + value usable (hdr8 + alloc + 1).
            let (v, _) = entry_get_value(e);
            let expect = sds_req_size(3, SDS_TYPE_5) + sds_hdr_size(SDS_TYPE_8) + sds8_alloc(v) + 1;
            assert_eq!(entry_mem_usage(e), expect);
            entry_free(e);
        }
    }

    #[test]
    fn embedded_with_expiry_uses_type8() {
        // SAFETY: test-only; every pointer derives from a live test allocation.
        unsafe {
            let e = entry_create(b"foo", b"bar", 12345).into_raw();
            assert!(entry_has_embedded_value(e));
            assert!(entry_has_expiry(e));
            assert_eq!(entry_get_expiry(e), 12345);
            assert_eq!(field(e), b"foo");
            assert_eq!(value(e), b"bar");
            assert!(entry_is_expired(e, 12346));
            // Equality is not expired (C timestampIsExpired: now > when).
            assert!(!entry_is_expired(e, 12345));
            assert!(!entry_is_expired(e, 12344));
            entry_free(e);
        }
    }

    #[test]
    fn large_value_uses_ptr_layout() {
        // SAFETY: test-only; every pointer derives from a live test allocation.
        unsafe {
            let big = vec![b'x'; 200];
            let e = entry_create(b"f", &big, EXPIRY_NONE).into_raw();
            assert!(!entry_has_embedded_value(e));
            assert!(!entry_has_string_ref(e));
            assert_eq!(value(e), big.as_slice());
            assert!(entry_mem_usage(e) > EMBED_VALUE_MAX_ALLOC_SIZE);
            entry_free(e);
        }
    }

    #[test]
    fn string_ref_layout() {
        // SAFETY: test-only; every pointer derives from a live test allocation.
        unsafe {
            let ext = b"external-value".to_vec();
            let mut e = entry_create(b"k", b"v", EXPIRY_NONE).into_raw();
            e = upd_ref(e, ext.as_ptr(), ext.len(), EXPIRY_NONE);
            assert!(entry_has_string_ref(e));
            assert_eq!(value(e), b"external-value");
            assert_eq!(field(e), b"k");
            entry_free(e);
        }
    }

    #[test]
    fn update_in_place_rule_and_expiry_toggle() {
        // SAFETY: test-only; every pointer derives from a live test allocation.
        unsafe {
            let mut e = entry_create(b"field", b"value-1", EXPIRY_NONE).into_raw();
            #[cfg(not(any(feature = "jemalloc", feature = "mimalloc")))]
            let before = e;
            e = upd(e, Some(b"value-2"), EXPIRY_NONE);
            // Same size class: rewritten in place, same pointer. Size-class
            // allocators absorb slack into the value span, so the [3/4, current]
            // rule reallocates (exactly like C under jemalloc/mimalloc).
            #[cfg(not(any(feature = "jemalloc", feature = "mimalloc")))]
            assert_eq!(e, before);
            assert_eq!(value(e), b"value-2");
            // Adding an expiry reallocates.
            e = upd(e, None, 999);
            assert_eq!(entry_get_expiry(e), 999);
            assert_eq!(value(e), b"value-2");
            // Expiry-only change hands the value sds over (still valid).
            e = set_exp(e, 1000);
            assert_eq!(entry_get_expiry(e), 1000);
            assert_eq!(value(e), b"value-2");
            entry_free(e);
        }
    }

    #[test]
    fn no_change_returns_same_entry() {
        // SAFETY: test-only; every pointer derives from a live test allocation.
        unsafe {
            let mut e = entry_create(b"a", b"b", EXPIRY_NONE).into_raw();
            let p = e;
            e = upd(e, None, EXPIRY_NONE);
            assert_eq!(e, p);
            entry_free(e);
        }
    }
}
