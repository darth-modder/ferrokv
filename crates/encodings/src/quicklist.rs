//! Port of valkey-9.1.2 `quicklist.c`: a doubly linked list of listpacks, with LZF-compressed
//! interior nodes ("compress depth") and PLAIN nodes for large elements.
//!
//! # Layout and memory (ADR-0007 section 1)
//! * [`Quicklist`] is one pointer to a heap `Header` (64 bytes, one allocation, no wrapper; ADR-0008 added the view tag and `marked_epoch`).
//! * Nodes are **32 bytes** (`prev`, `next`, `entry`, `sz: u32`, a 32-bit field for count,
//!   encoding, container and flags). Valkey 9.1.2's node is 40 bytes because `sz` is a
//!   `size_t`; here `sz` is 32 bits, so an element must stay below 4 GiB - 1 MiB, the ceiling
//!   `quicklistSetPackedThreshold` already enforces ([`MAX_ELEMENT_SIZE`]); larger elements are
//!   refused with [`ElementTooLarge`].
//! * The header keeps an **O(1) byte counter** ([`Quicklist::alloc_bytes`]): the allocator-
//!   reported usable size of the header, every node, and every node's entry (listpack, LZF
//!   blob or plain buffer). Every allocation goes through `std::alloc` (so `AccountedAllocator`
//!   sees it); listpack blocks use the listpack module's size-class-exact allocation.
//! * Bookmarks (`quicklistBookmark*`) are not ported: only `defrag.c` uses them, and `t_list.c`
//!   never does.
//!
//! # Reads and the snapshot rule (ADR-0007 section 3)
//! Valkey's `quicklistNext` decompresses a node **in place** and recompresses it afterwards.
//! Here that is [`Iter`], used by mutating commands. Every read path uses the **frozen API**
//! instead ([`Quicklist::frozen_iter`], [`Quicklist::frozen_iter_at_idx`],
//! [`Quicklist::frozen_get`], [`Quicklist::nodes`]): it takes `&self`, decompresses a compressed
//! node into a caller-owned [`Scratch`] buffer and never writes to a node. A debug flag
//! ([`Quicklist::set_frozen`]) marks a list whose internals must not change (an unvisited value
//! during a snapshot): while it is set, every mutating call, and creating an [`Iter`], panics.
//!
//! # Differences from the C code
//! * `__quicklistCreateNode` stores the element size as `node->sz` of a new *packed* node and
//!   leaves it stale (`quicklistReplaceEntry` is the only caller, and only when `lpReplace`
//!   fails, that is on out of memory or a 4 GiB listpack). That is kept, but
//!   `__quicklistCompressNode`, `_quicklistSplitNode` and `quicklistDup` here use the
//!   listpack's real size, so a stale `sz` can never truncate data.
//! * `quicklistRotatePlain` can expose a compressed node as the new tail (C then asserts on
//!   the next push or pop); here that node is decompressed.
//! * An iterator is fully reset after `insert`, `replace` and `delete` of the current entry
//!   in the cases where the C code resets it, and its `zi` is cleared in the others, so it can
//!   never use a dangling entry pointer.
//! * A node whose LZF data cannot be decompressed (impossible for nodes made by this module)
//!   panics instead of continuing with garbage.
#![allow(clippy::missing_safety_doc)]

use crate::listpack::{self as lp, Value};
use crate::lzf;
use std::alloc::{self, Layout};
use std::marker::PhantomData;
use std::ptr::{self, NonNull};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

// ---------------------------------------------------------------------------------------
// Constants (quicklist.h / quicklist.c)
// ---------------------------------------------------------------------------------------

/// `optimization_level`: node size limits for fill -1 .. -5.
const OPTIMIZATION_LEVEL: [usize; 5] = [4096, 8192, 16384, 32768, 65536];
/// `SIZE_SAFETY_LIMIT`.
const SIZE_SAFETY_LIMIT: usize = 8192;
/// `SIZE_ESTIMATE_OVERHEAD`.
const SIZE_ESTIMATE_OVERHEAD: usize = 8;
/// `MIN_COMPRESS_BYTES`.
const MIN_COMPRESS_BYTES: usize = 48;
/// `MIN_COMPRESS_IMPROVE`.
const MIN_COMPRESS_IMPROVE: usize = 8;
/// `COMPRESS_MAX` for 64-bit (`QL_COMP_BITS` = 16).
pub const COMPRESS_MAX: i32 = (1 << 16) - 1;
/// `FILL_MAX` for 64-bit (`QL_FILL_BITS` = 16).
pub const FILL_MAX: i32 = (1 << 15) - 1;
/// The largest element a quicklist accepts (the ceiling of `quicklistSetPackedThreshold`).
pub const MAX_ELEMENT_SIZE: usize = (1usize << 32) - (1 << 20);

const ENC_RAW: u32 = 1;
const ENC_LZF: u32 = 2;
const CONTAINER_PLAIN: u32 = 1;
const CONTAINER_PACKED: u32 = 2;

/// `QUICKLIST_HEAD` / `QUICKLIST_TAIL` for push and pop.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum End {
    Head,
    Tail,
}

/// `AL_START_HEAD` / `AL_START_TAIL`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Direction {
    StartHead,
    StartTail,
}

/// A node's container format (`QUICKLIST_NODE_CONTAINER_*`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Container {
    Plain,
    Packed,
}

/// A node's encoding (`QUICKLIST_NODE_ENCODING_*`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NodeEncoding {
    Raw,
    Lzf,
}

/// Returned by the mutating calls that take an element of [`MAX_ELEMENT_SIZE`] bytes or more.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ElementTooLarge;

// ---------------------------------------------------------------------------------------
// Structures
// ---------------------------------------------------------------------------------------

/// `quicklistNode`, 32 bytes. `bits`: count (16) | encoding (2) | container (2) | recompress
/// | attempted_compress | dont_compress | 9 spare bits.
#[repr(C)]
struct Node {
    prev: *mut Node,
    next: *mut Node,
    entry: *mut u8,
    /// Entry size in bytes: the listpack's total bytes, or the plain element's size; for a
    /// compressed node the size once decompressed.
    sz: u32,
    bits: u32,
}
const _: () = assert!(std::mem::size_of::<Node>() == 32);

const B_COUNT_MASK: u32 = 0xFFFF;
const B_ENC_SHIFT: u32 = 16;
const B_CONT_SHIFT: u32 = 18;
const B_RECOMPRESS: u32 = 1 << 20;
const B_ATTEMPTED: u32 = 1 << 21;
const B_DONT_COMPRESS: u32 = 1 << 22;
/// The node's entry is also referenced by a spine view (ADR-0008): nothing may write, realloc
/// or free it in place. Set by [`Quicklist::ensure_marked`] with plain stores (the executor is
/// the only writer of a live node); cleared when the entry is copied or released.
const B_SHARED: u32 = 1 << 23;

/// `quicklist`: head, tail, total entry count, node count, byte counter, fill, compress depth,
/// and the spine-view tag (ADR-0008), 64 bytes.
#[repr(C)]
struct Header {
    head: *mut Node,
    tail: *mut Node,
    /// Total number of entries in all nodes.
    count: usize,
    /// Number of nodes.
    len: usize,
    /// O(1) byte counter (see the module docs).
    alloc: usize,
    /// The spine-view tag (`epoch << 32 | slot + 1`; 0 means none), stored by whoever attaches
    /// a view (Release) and read by the executor (Acquire). See [`view_tag`].
    view: AtomicU64,
    fill: i16,
    compress: u16,
    /// The epoch for which [`Quicklist::ensure_marked`] last marked this list. Written by the
    /// executor only (under `&mut Quicklist`).
    marked_epoch: u32,
    /// Debug flag: no mutation allowed.
    frozen: AtomicBool,
}
const _: () = assert!(std::mem::size_of::<Header>() == 64);

// Node field helpers. They take raw pointers and never create references.
#[inline(always)]
unsafe fn n_count(n: *mut Node) -> u32 {
    // SAFETY: `n` is a live node.
    unsafe { (*n).bits & B_COUNT_MASK }
}
#[inline(always)]
unsafe fn n_set_count(n: *mut Node, v: u32) {
    // SAFETY: `n` is a live node.
    unsafe { (*n).bits = ((*n).bits & !B_COUNT_MASK) | (v & B_COUNT_MASK) }
}
#[inline(always)]
unsafe fn n_enc(n: *mut Node) -> u32 {
    // SAFETY: `n` is a live node.
    unsafe { ((*n).bits >> B_ENC_SHIFT) & 3 }
}
#[inline(always)]
unsafe fn n_set_enc(n: *mut Node, v: u32) {
    // SAFETY: `n` is a live node.
    unsafe { (*n).bits = ((*n).bits & !(3 << B_ENC_SHIFT)) | (v << B_ENC_SHIFT) }
}
#[inline(always)]
unsafe fn n_container(n: *mut Node) -> u32 {
    // SAFETY: `n` is a live node.
    unsafe { ((*n).bits >> B_CONT_SHIFT) & 3 }
}
#[inline(always)]
unsafe fn n_set_container(n: *mut Node, v: u32) {
    // SAFETY: `n` is a live node.
    unsafe { (*n).bits = ((*n).bits & !(3 << B_CONT_SHIFT)) | (v << B_CONT_SHIFT) }
}
#[inline(always)]
unsafe fn n_flag(n: *mut Node, f: u32) -> bool {
    // SAFETY: `n` is a live node.
    unsafe { (*n).bits & f != 0 }
}
#[inline(always)]
unsafe fn n_set_flag(n: *mut Node, f: u32, on: bool) {
    // SAFETY: `n` is a live node.
    unsafe { if on { (*n).bits |= f } else { (*n).bits &= !f } }
}
#[inline(always)]
unsafe fn is_plain(n: *mut Node) -> bool {
    // SAFETY: `n` is a live node.
    unsafe { n_container(n) == CONTAINER_PLAIN }
}
#[inline(always)]
unsafe fn is_lzf(n: *mut Node) -> bool {
    // SAFETY: `n` is a live node.
    unsafe { n_enc(n) == ENC_LZF }
}

// ---------------------------------------------------------------------------------------
// Allocation and the byte counter
// ---------------------------------------------------------------------------------------

fn byte_layout(n: usize) -> Layout {
    match Layout::from_size_align(n.max(1), 1) {
        Ok(l) => l,
        Err(_) => alloc::handle_alloc_error(Layout::new::<u8>()),
    }
}
/// Layout of a compressed node's entry: `quicklistLZF { size_t sz; char compressed[] }`.
fn lzf_layout(total: usize) -> Layout {
    match Layout::from_size_align(total, 8) {
        Ok(l) => l,
        Err(_) => alloc::handle_alloc_error(Layout::new::<u8>()),
    }
}
const LZF_HDR: usize = std::mem::size_of::<usize>();

fn usable(l: Layout) -> usize {
    alloc_acct::usable_size(l)
}

unsafe fn alloc_bytes_raw(l: Layout) -> *mut u8 {
    // SAFETY: the layout has non-zero size.
    let p = unsafe { alloc::alloc(l) };
    if p.is_null() {
        alloc::handle_alloc_error(l);
    }
    p
}

/// Aborts on a null listpack (out of memory or a listpack past 4 GiB, neither of which a
/// quicklist can reach: elements and nodes are size-limited long before).
fn lpnn(p: *mut u8) -> *mut u8 {
    if p.is_null() {
        alloc::handle_alloc_error(Layout::new::<u8>());
    }
    p
}

#[inline(always)]
unsafe fn acct_add(h: *mut Header, bytes: usize) {
    // SAFETY: `h` is a live header.
    unsafe { (*h).alloc += bytes }
}
#[inline(always)]
unsafe fn acct_sub(h: *mut Header, bytes: usize) {
    // SAFETY: `h` is a live header.
    unsafe { (*h).alloc -= bytes }
}

#[inline(always)]
unsafe fn lzf_len(entry: *const u8) -> usize {
    // SAFETY: a compressed entry starts with an 8-byte aligned `usize` length.
    unsafe { (entry as *const usize).read() }
}

/// Bytes charged for `n`'s entry (0 when it has none).
unsafe fn entry_bytes(n: *mut Node) -> usize {
    // SAFETY: `n` is a live node whose `entry`, when non-null, matches its encoding/container.
    unsafe {
        if (*n).entry.is_null() {
            0
        } else if is_lzf(n) {
            usable(lzf_layout(LZF_HDR + lzf_len((*n).entry)))
        } else if is_plain(n) {
            usable(byte_layout((*n).sz as usize))
        } else {
            lp::lp_alloc_bytes((*n).entry)
        }
    }
}

/// Frees an entry of the given form (the one place a node entry is deallocated).
///
/// # Safety
/// `e` is a live entry of exactly this form and nothing else references it.
unsafe fn free_entry_raw(e: *mut u8, kind: OrphanKind) {
    // SAFETY: by the contract.
    unsafe {
        match kind {
            OrphanKind::Lzf => alloc::dealloc(e, lzf_layout(LZF_HDR + lzf_len(e))),
            OrphanKind::Plain(sz) => alloc::dealloc(e, byte_layout(sz)),
            OrphanKind::Packed => lp::lp_free(e),
        }
    }
}

/// The form of `n`'s entry.
#[inline(always)]
unsafe fn entry_kind(n: *mut Node) -> OrphanKind {
    // SAFETY: `n` is a live node.
    unsafe {
        if is_lzf(n) {
            OrphanKind::Lzf
        } else if is_plain(n) {
            OrphanKind::Plain((*n).sz as usize)
        } else {
            OrphanKind::Packed
        }
    }
}

/// The single store site of a node's `entry` (the CI grep, scripts/check_quicklist_sites.sh,
/// rejects any other). Installs a new entry; the previous one must already be released.
#[inline(always)]
unsafe fn set_entry(n: *mut Node, e: *mut u8) {
    // SAFETY: `n` is a live node.
    unsafe { (*n).entry = e }
}

/// The only `*mut` accessor of a node's entry that a write may go through: the entry must be
/// private (`B_SHARED` clear), see [`unshare`].
#[inline(always)]
unsafe fn entry_mut(n: *mut Node) -> *mut u8 {
    // SAFETY: `n` is a live node.
    unsafe {
        debug_assert!(!n_flag(n, B_SHARED), "write through a shared entry");
        (*n).entry
    }
}

/// Releases `n`'s entry, whatever its form (port of the frees in quicklist.c, ADR-0008):
/// subtracts it from the counter, clears `B_SHARED` and nulls the entry.
/// * Not shared (the common case): the entry is freed.
/// * `B_SHARED` and the list's view tag is live: the entry becomes an [`Orphan`] handed to the
///   tag's [`ViewSlot`], which keeps it alive for the view; if the slot refuses it (the
///   view is done) it is freed.
/// * `B_SHARED` with no or a stale tag: freed.
unsafe fn release_entry(h: *mut Header, n: *mut Node) {
    // SAFETY: `n` is a live node of `h`.
    unsafe {
        let e = (*n).entry;
        if e.is_null() {
            return;
        }
        let bytes = entry_bytes(n);
        let kind = entry_kind(n);
        acct_sub(h, bytes);
        set_entry(n, ptr::null_mut());
        if !n_flag(n, B_SHARED) {
            free_entry_raw(e, kind);
            return;
        }
        n_set_flag(n, B_SHARED, false);
        orphan_or_free(h, Orphan::new(e, kind, bytes));
    }
}

/// Hands `o` to the sink of `h`'s tag, or drops (frees) it.
unsafe fn orphan_or_free(h: *mut Header, o: Orphan) {
    // SAFETY: `h` is a live header.
    unsafe {
        let tag = (*h).view.load(Ordering::Acquire);
        if tag != 0 {
            // An Err hands the orphan back: the slot is done or stale, so it is freed here.
            if let Some(o) = push_orphan(tag, o).err() {
                view::clear_stale_tag(h, tag);
                drop(o);
            }
        }
        // else: `o` drops here and frees the entry.
    }
}

/// Makes `n`'s raw packed entry private before a write (ADR-0008 `unshare`). When `B_SHARED`
/// is clear this is one bit test. When it is set and the tag is live, the leaf is copied byte
/// for byte (`lp_dup`), the node is repointed, the old leaf becomes an [`Orphan`], the counter
/// is adjusted and every location in `rebase` that points into the old leaf is rewritten
/// (`p = new + (p - old)`, valid because the copy is byte-identical; I6). With no or a stale
/// tag the bit is just cleared. Returns whether the leaf was copied.
///
/// Only raw packed nodes are unshared. PLAIN and LZF entries are never written in place; their
/// owners allocate a new entry and call [`release_entry`], which orphans the old one.
///
/// # Safety
/// `n` is a live raw packed node of `h`; every `*r` in `rebase` is a valid, writable location
/// holding null or a pointer into `n`'s current entry, and no reference to that location is
/// live across the call (callers pass raw pointers and read the location afterwards).
#[inline(always)]
unsafe fn unshare(h: *mut Header, n: *mut Node, rebase: &mut [*mut *mut u8]) -> bool {
    // SAFETY: forwarded contract.
    unsafe {
        if !n_flag(n, B_SHARED) {
            return false;
        }
        unshare_slow(h, n, rebase)
    }
}

#[cold]
#[inline(never)]
unsafe fn unshare_slow(h: *mut Header, n: *mut Node, rebase: &mut [*mut *mut u8]) -> bool {
    // SAFETY: forwarded contract of `unshare`.
    unsafe {
        debug_assert!(!is_plain(n) && !is_lzf(n), "unshare of a plain or LZF node");
        let tag = (*h).view.load(Ordering::Acquire);
        let live = tag_is_live(tag);
        if !live {
            if tag != 0 {
                view::clear_stale_tag(h, tag);
            }
            n_set_flag(n, B_SHARED, false);
            return false;
        }
        let old = (*n).entry;
        let old_bytes = lp::lp_alloc_bytes(old);
        let copy = lpnn(lp::lp_dup(old));
        let len = lp::lp_bytes(old);
        set_entry(n, copy);
        acct_add(h, lp::lp_alloc_bytes(copy));
        acct_sub(h, old_bytes);
        for &loc in rebase.iter() {
            let p = *loc;
            if !p.is_null() {
                debug_assert!(p.addr() >= old.addr() && p.addr() < old.addr() + len);
                *loc = copy.add(p.offset_from(old) as usize);
            }
        }
        n_set_flag(n, B_SHARED, false);
        orphan_or_free(h, Orphan::new(old, OrphanKind::Packed, old_bytes));
        true
    }
}

/// Installs a freshly allocated, previously unaccounted listpack as `n`'s entry.
unsafe fn set_new_entry(h: *mut Header, n: *mut Node, entry: *mut u8) {
    // SAFETY: `entry` is a live listpack owned by nobody else; `n` has no entry.
    unsafe {
        debug_assert!((*n).entry.is_null());
        set_entry(n, entry);
        acct_add(h, lp::lp_alloc_bytes(entry));
    }
}

/// Runs a listpack operation on `n`'s (raw, packed) entry and keeps the counter exact. This is
/// one of the four primitives that unshare (ADR-0008): a shared leaf is copied first, and the
/// pointers in `rebase` (locations holding entry pointers, such as an iterator's `zi`) are
/// rebased onto the copy before `f` runs. `f` must read those locations through raw pointers
/// *after* this call has rebased them (I6), never capture a reference to them.
/// `f` returns the new listpack pointer; null (OOM / too big) leaves the old one in place and
/// is returned as `false`. Only `replace_impl` uses this soft form (as C does, it falls back
/// to a node split); every other caller uses [`lp_update`].
unsafe fn lp_update_soft(
    h: *mut Header,
    n: *mut Node,
    rebase: &mut [*mut *mut u8],
    f: impl FnOnce(*mut u8) -> *mut u8,
) -> bool {
    // SAFETY: `n` holds a live listpack.
    unsafe {
        unshare(h, n, rebase);
        let old = entry_mut(n);
        let before = lp::lp_alloc_bytes(old);
        let new = f(old);
        if new.is_null() {
            return false;
        }
        set_entry(n, new);
        (*h).alloc = (*h).alloc - before + lp::lp_alloc_bytes(new);
        true
    }
}

/// Like [`lp_update_soft`] but aborts through `handle_alloc_error` when the listpack operation
/// fails. Valkey aborts on OOM in `zmalloc`, so a failed update must never be skipped: the
/// element would be dropped while the node and list counts still went up (a count that
/// disagrees with the contents is unsound for every later index walk). Aborting keeps the
/// behaviour of C and needs no error path through the whole mutator API.
unsafe fn lp_update(
    h: *mut Header,
    n: *mut Node,
    rebase: &mut [*mut *mut u8],
    f: impl FnOnce(*mut u8) -> *mut u8,
) -> bool {
    // SAFETY: as `lp_update_soft`.
    let ok = unsafe { lp_update_soft(h, n, rebase, f) };
    if !ok {
        alloc::handle_alloc_error(Layout::new::<u8>());
    }
    ok
}

#[inline(always)]
unsafe fn update_sz(n: *mut Node) {
    // SAFETY: `n` holds a live listpack. (quicklistNodeUpdateSz)
    unsafe { (*n).sz = lp::lp_bytes((*n).entry) as u32 }
}

// ---------------------------------------------------------------------------------------
// Fill, limits and the packed threshold
// ---------------------------------------------------------------------------------------

static PACKED_THRESHOLD: AtomicUsize = AtomicUsize::new(0);

/// Port of valkey-9.1.2 quicklist.c:quicklistSetPackedThreshold. For the test suite only: 0
/// disables it. Returns false (and changes nothing) when `sz` is above 4 GiB - 1 MiB.
/// The threshold is process-global, as in Valkey.
pub fn set_packed_threshold(sz: usize) -> bool {
    // port of valkey-9.1.2 quicklist.c:quicklistSetPackedThreshold
    if sz as u64 > (1u64 << 32) - (1 << 20) {
        return false;
    }
    PACKED_THRESHOLD.store(sz, Ordering::Relaxed);
    true
}

/// The current packed threshold (0 = off).
pub fn packed_threshold() -> usize {
    PACKED_THRESHOLD.load(Ordering::Relaxed)
}

#[inline]
fn size_meets_safety_limit(sz: usize) -> bool {
    sz <= SIZE_SAFETY_LIMIT
}

/// Port of valkey-9.1.2 quicklist.c:quicklistNodeNegFillLimit.
pub fn node_neg_fill_limit(fill: i32) -> usize {
    // port of valkey-9.1.2 quicklist.c:quicklistNodeNegFillLimit
    assert!(fill < 0);
    let mut offset = (-(fill as i64) - 1) as usize;
    let max_level = OPTIMIZATION_LEVEL.len();
    if offset >= max_level {
        offset = max_level - 1;
    }
    OPTIMIZATION_LEVEL[offset]
}

/// Port of valkey-9.1.2 quicklist.c:quicklistNodeLimit: `(size limit, count limit)`, with
/// `usize::MAX` / `u32::MAX` meaning "no limit of that kind".
pub fn node_limit(fill: i32) -> (usize, u32) {
    // port of valkey-9.1.2 quicklist.c:quicklistNodeLimit
    let mut size = usize::MAX;
    let mut count = u32::MAX;
    if fill >= 0 {
        // Ensure that one node has at least one entry.
        count = if fill == 0 { 1 } else { fill as u32 };
    } else {
        size = node_neg_fill_limit(fill);
    }
    (size, count)
}

/// Port of valkey-9.1.2 quicklist.c:quicklistNodeExceedsLimit.
pub fn node_exceeds_limit(fill: i32, new_sz: usize, new_count: u32) -> bool {
    // port of valkey-9.1.2 quicklist.c:quicklistNodeExceedsLimit
    let (sz_limit, count_limit) = node_limit(fill);
    if sz_limit != usize::MAX {
        new_sz > sz_limit
    } else if count_limit != u32::MAX {
        // The limit is a count limit; the size must still be safe.
        if !size_meets_safety_limit(new_sz) {
            return true;
        }
        new_count > count_limit
    } else {
        unreachable!()
    }
}

/// Port of valkey-9.1.2 quicklist.c:isLargeElement.
fn is_large_element(sz: usize, fill: i32) -> bool {
    // port of valkey-9.1.2 quicklist.c:isLargeElement
    let th = PACKED_THRESHOLD.load(Ordering::Relaxed);
    if th != 0 {
        return sz >= th;
    }
    if fill >= 0 {
        !size_meets_safety_limit(sz)
    } else {
        sz > node_neg_fill_limit(fill)
    }
}

/// Port of valkey-9.1.2 quicklist.c:_quicklistNodeAllowInsert.
unsafe fn node_allow_insert(node: *mut Node, fill: i32, sz: usize) -> bool {
    // port of valkey-9.1.2 quicklist.c:_quicklistNodeAllowInsert
    // SAFETY: `node`, when non-null, is a live node.
    unsafe {
        if node.is_null() {
            return false;
        }
        if is_plain(node) || is_large_element(sz, fill) {
            return false;
        }
        let new_sz = (*node).sz as usize + sz + SIZE_ESTIMATE_OVERHEAD;
        !node_exceeds_limit(fill, new_sz, n_count(node) + 1)
    }
}

/// Port of valkey-9.1.2 quicklist.c:_quicklistNodeAllowMerge.
unsafe fn node_allow_merge(a: *mut Node, b: *mut Node, fill: i32) -> bool {
    // port of valkey-9.1.2 quicklist.c:_quicklistNodeAllowMerge
    // SAFETY: `a` and `b`, when non-null, are live nodes.
    unsafe {
        if a.is_null() || b.is_null() {
            return false;
        }
        if is_plain(a) || is_plain(b) {
            return false;
        }
        // approximate merged listpack size (- 7 to remove one listpack header/trailer);
        // unsigned int arithmetic in C
        let merge_sz = ((*a).sz).wrapping_add((*b).sz).wrapping_sub(7);
        !node_exceeds_limit(fill, merge_sz as usize, n_count(a) + n_count(b))
    }
}

// ---------------------------------------------------------------------------------------
// Node creation and compression
// ---------------------------------------------------------------------------------------

/// Port of valkey-9.1.2 quicklist.c:quicklistCreateNode.
unsafe fn create_node(h: *mut Header) -> *mut Node {
    // port of valkey-9.1.2 quicklist.c:quicklistCreateNode
    // SAFETY: fresh allocation of a `Node`, fully initialised before use.
    unsafe {
        let l = Layout::new::<Node>();
        let n = alloc_bytes_raw(l) as *mut Node;
        n.write(Node {
            prev: ptr::null_mut(),
            next: ptr::null_mut(),
            entry: ptr::null_mut(),
            sz: 0,
            bits: 0,
        });
        n_set_enc(n, ENC_RAW);
        n_set_container(n, CONTAINER_PACKED);
        acct_add(h, usable(l));
        n
    }
}

/// Frees a node struct (its entry must already be gone).
unsafe fn free_node_struct(h: *mut Header, n: *mut Node) {
    // SAFETY: `n` is a live node allocated by `create_node`, unlinked, without an entry.
    unsafe {
        debug_assert!((*n).entry.is_null());
        let l = Layout::new::<Node>();
        acct_sub(h, usable(l));
        alloc::dealloc(n as *mut u8, l);
    }
}

/// Port of valkey-9.1.2 quicklist.c:__quicklistCompressNode.
/// Returns true if the node was compressed.
unsafe fn compress_node_inner(h: *mut Header, node: *mut Node) -> bool {
    // port of valkey-9.1.2 quicklist.c:__quicklistCompressNode
    // SAFETY: `node` is a live, raw node of `h`.
    unsafe {
        n_set_flag(node, B_ATTEMPTED, true);
        if n_flag(node, B_DONT_COMPRESS) {
            return false;
        }

        // validate that the node is neither tail nor head (it has prev and next)
        assert!(!(*node).prev.is_null() && !(*node).next.is_null());

        n_set_flag(node, B_RECOMPRESS, false);
        // Don't bother compressing small values.
        if ((*node).sz as usize) < MIN_COMPRESS_BYTES {
            return false;
        }

        // A packed node's size field can be stale (see the module docs): use the real one.
        let sz = if is_plain(node) {
            (*node).sz as usize
        } else {
            lp::lp_bytes((*node).entry)
        };
        if sz < MIN_COMPRESS_BYTES {
            return false;
        }

        let total = LZF_HDR + sz;
        let lzf_ptr = alloc_bytes_raw(lzf_layout(total));
        let input = std::slice::from_raw_parts((*node).entry, sz);
        let out = std::slice::from_raw_parts_mut(lzf_ptr.add(LZF_HDR), sz);
        let csz = lzf::compress(input, out);

        // Cancel if compression fails or doesn't compress small enough.
        if csz == 0 || csz + MIN_COMPRESS_IMPROVE >= sz {
            alloc::dealloc(lzf_ptr, lzf_layout(total));
            return false;
        }
        (lzf_ptr as *mut usize).write(csz);
        let new_total = LZF_HDR + csz;
        let lzf_ptr = alloc::realloc(lzf_ptr, lzf_layout(total), new_total);
        if lzf_ptr.is_null() {
            alloc::handle_alloc_error(lzf_layout(new_total));
        }
        release_entry(h, node);
        (*node).sz = sz as u32;
        set_entry(node, lzf_ptr);
        n_set_enc(node, ENC_LZF);
        acct_add(h, usable(lzf_layout(new_total)));
        true
    }
}

/// Port of valkey-9.1.2 quicklist.c:__quicklistDecompressNode.
/// Returns true on success.
unsafe fn decompress_node_inner(h: *mut Header, node: *mut Node) -> bool {
    // port of valkey-9.1.2 quicklist.c:__quicklistDecompressNode
    // SAFETY: `node` is a live LZF node of `h`.
    unsafe {
        n_set_flag(node, B_ATTEMPTED, false);
        n_set_flag(node, B_RECOMPRESS, false);

        let sz = (*node).sz as usize;
        let plain = is_plain(node);
        let decompressed = if plain {
            alloc_bytes_raw(byte_layout(sz))
        } else {
            lpnn(lp::lp_malloc(sz))
        };
        let lzf_ptr = (*node).entry;
        let csz = lzf_len(lzf_ptr);
        let input = std::slice::from_raw_parts(lzf_ptr.add(LZF_HDR), csz);
        let out = std::slice::from_raw_parts_mut(decompressed, sz);
        match lzf::decompress(input, out) {
            Ok(n) if n == sz => {}
            _ => {
                // Someone requested decompress, but we can't decompress. Not good.
                if plain {
                    alloc::dealloc(decompressed, byte_layout(sz));
                } else {
                    lp::lp_free_uninit(decompressed, sz);
                }
                return false;
            }
        }
        release_entry(h, node);
        set_entry(node, decompressed);
        n_set_enc(node, ENC_RAW);
        acct_add(
            h,
            if plain {
                usable(byte_layout(sz))
            } else {
                lp::lp_alloc_bytes(decompressed)
            },
        );
        true
    }
}

/// `quicklistCompressNode` (compress only uncompressed nodes).
unsafe fn compress_node(h: *mut Header, n: *mut Node) {
    // SAFETY: `n`, when non-null, is a live node of `h`.
    unsafe {
        if !n.is_null() && n_enc(n) == ENC_RAW {
            compress_node_inner(h, n);
        }
    }
}

/// `quicklistDecompressNode` (decompress only compressed nodes).
unsafe fn decompress_node(h: *mut Header, n: *mut Node) {
    // SAFETY: `n`, when non-null, is a live node of `h`.
    unsafe {
        if !n.is_null() && is_lzf(n) && !decompress_node_inner(h, n) {
            panic!("quicklist: corrupt LZF node");
        }
    }
}

/// `quicklistDecompressNodeForUse` (force the node to not be immediately re-compressible).
unsafe fn decompress_node_for_use(h: *mut Header, n: *mut Node) {
    // SAFETY: `n`, when non-null, is a live node of `h`.
    unsafe {
        if !n.is_null() && is_lzf(n) {
            if !decompress_node_inner(h, n) {
                panic!("quicklist: corrupt LZF node");
            }
            n_set_flag(n, B_RECOMPRESS, true);
        }
    }
}

/// Port of valkey-9.1.2 quicklist.c:__quicklistCompress.
unsafe fn compress_to_depth(h: *mut Header, node: *mut Node) {
    // port of valkey-9.1.2 quicklist.c:__quicklistCompress
    // SAFETY: `h` is live; head/tail exist when `len > 0`.
    unsafe {
        if (*h).len == 0 {
            return;
        }
        // The head and tail should never be compressed (we should not attempt to recompress them).
        assert!(!n_flag((*h).head, B_RECOMPRESS) && !n_flag((*h).tail, B_RECOMPRESS));

        // If length is less than our compress depth (from both sides), we can't compress anything.
        let compress = (*h).compress as usize;
        if compress == 0 || (*h).len < ((compress * 2) as u32) as usize {
            return;
        }

        // Iterate until we reach compress depth for both sides of the list.
        let mut forward = (*h).head;
        let mut reverse = (*h).tail;
        let mut depth = 0usize;
        let mut in_depth = false;
        while depth < compress {
            depth += 1;
            decompress_node(h, forward);
            decompress_node(h, reverse);

            if forward == node || reverse == node {
                in_depth = true;
            }

            // We passed into compress depth of opposite side of the quicklist so there's no
            // need to compress anything and we can exit.
            if forward == reverse || (*forward).next == reverse {
                return;
            }

            forward = (*forward).next;
            reverse = (*reverse).prev;
        }

        if !in_depth {
            compress_node(h, node);
        }

        // At this point, forward and reverse are one node beyond depth.
        compress_node(h, forward);
        compress_node(h, reverse);
    }
}

/// Panics (also in release) when an end node is compressed. Every listpack operation on an end
/// node would otherwise treat an LZF blob as a listpack (undefined behaviour).
#[inline(always)]
unsafe fn assert_ends_raw(h: *mut Header) {
    // SAFETY: `h` is live; a non-null head/tail is a live node.
    unsafe {
        assert!(
            (*h).head.is_null() || !is_lzf((*h).head),
            "quicklist: compressed head node"
        );
        assert!(
            (*h).tail.is_null() || !is_lzf((*h).tail),
            "quicklist: compressed tail node"
        );
    }
}

/// `quicklistCompress`: compress `n` directly when it was decompressed for use, else bring the
/// list back to its compress depth.
unsafe fn quicklist_compress(h: *mut Header, n: *mut Node) {
    // SAFETY: `n` is a live node of `h`.
    unsafe {
        if n_flag(n, B_RECOMPRESS) {
            compress_node(h, n);
        } else {
            compress_to_depth(h, n);
        }
    }
}

/// `quicklistRecompressOnly`.
unsafe fn recompress_only(h: *mut Header, n: *mut Node) {
    // SAFETY: `n` is a live node of `h`.
    unsafe {
        if n_flag(n, B_RECOMPRESS) {
            compress_node(h, n);
        }
    }
}

// ---------------------------------------------------------------------------------------
// Node list manipulation
// ---------------------------------------------------------------------------------------

/// Port of valkey-9.1.2 quicklist.c:__quicklistInsertNode. Inserts `new_node` after
/// (`after`) or before `old_node`.
unsafe fn insert_node(h: *mut Header, old_node: *mut Node, new_node: *mut Node, after: bool) {
    // port of valkey-9.1.2 quicklist.c:__quicklistInsertNode
    // SAFETY: `old_node` (nullable) is a node of `h`; `new_node` is a fresh unlinked node.
    unsafe {
        if after {
            (*new_node).prev = old_node;
            if !old_node.is_null() {
                (*new_node).next = (*old_node).next;
                if !(*old_node).next.is_null() {
                    (*(*old_node).next).prev = new_node;
                }
                (*old_node).next = new_node;
            }
            if (*h).tail == old_node {
                (*h).tail = new_node;
            }
        } else {
            (*new_node).next = old_node;
            if !old_node.is_null() {
                (*new_node).prev = (*old_node).prev;
                if !(*old_node).prev.is_null() {
                    (*(*old_node).prev).next = new_node;
                }
                (*old_node).prev = new_node;
            }
            if (*h).head == old_node {
                (*h).head = new_node;
            }
        }
        // If this insert creates the only element so far, initialize head/tail.
        if (*h).len == 0 {
            (*h).head = new_node;
            (*h).tail = new_node;
        }

        // Update len first, so in __quicklistCompress we know exactly len.
        (*h).len += 1;

        if !old_node.is_null() {
            quicklist_compress(h, old_node);
        }
        quicklist_compress(h, new_node);
    }
}

/// Port of valkey-9.1.2 quicklist.c:__quicklistDelNode (without bookmarks).
unsafe fn del_node(h: *mut Header, node: *mut Node) {
    // port of valkey-9.1.2 quicklist.c:__quicklistDelNode
    // SAFETY: `node` is a live node of `h`.
    unsafe {
        if !(*node).next.is_null() {
            (*(*node).next).prev = (*node).prev;
        }
        if !(*node).prev.is_null() {
            (*(*node).prev).next = (*node).next;
        }
        if node == (*h).tail {
            (*h).tail = (*node).prev;
        }
        if node == (*h).head {
            (*h).head = (*node).next;
        }

        // Update len first, so in __quicklistCompress we know exactly len.
        (*h).len -= 1;
        (*h).count -= n_count(node) as usize;

        // If we deleted a node within our compress depth, we now have compressed nodes
        // needing to be decompressed.
        compress_to_depth(h, ptr::null_mut());

        release_entry(h, node);
        free_node_struct(h, node);
    }
}

/// Port of valkey-9.1.2 quicklist.c:__quicklistCreateNode.
unsafe fn create_node_with_value(h: *mut Header, container: u32, value: &[u8]) -> *mut Node {
    // port of valkey-9.1.2 quicklist.c:__quicklistCreateNode
    // SAFETY: fresh node; the entry is allocated and filled here.
    unsafe {
        let n = create_node(h);
        n_set_container(n, container);
        if container == CONTAINER_PLAIN {
            let e = alloc_bytes_raw(byte_layout(value.len()));
            ptr::copy_nonoverlapping(value.as_ptr(), e, value.len());
            set_entry(n, e);
            (*n).sz = value.len() as u32;
            acct_add(h, usable(byte_layout(value.len())));
        } else {
            let e = lpnn(lp::lp_prepend(lpnn(lp::lp_new(0)), value));
            set_new_entry(h, n, e);
            // Valkey stores the element size here, not the listpack size (kept; see module docs).
            (*n).sz = value.len() as u32;
        }
        n_set_count(n, n_count(n) + 1);
        n
    }
}

/// Port of valkey-9.1.2 quicklist.c:__quicklistInsertPlainNode.
unsafe fn insert_plain_node(h: *mut Header, old_node: *mut Node, value: &[u8], after: bool) {
    // port of valkey-9.1.2 quicklist.c:__quicklistInsertPlainNode
    // SAFETY: `old_node` is null or a node of `h`.
    unsafe {
        let new_node = create_node_with_value(h, CONTAINER_PLAIN, value);
        insert_node(h, old_node, new_node, after);
        (*h).count += 1;
    }
}

/// Port of valkey-9.1.2 quicklist.c:quicklistDelIndex. Returns true if the node was deleted.
/// `p` (nullable only for plain nodes) is updated to the entry after the deleted one.
unsafe fn del_index(h: *mut Header, node: *mut Node, p: *mut *mut u8) -> bool {
    // port of valkey-9.1.2 quicklist.c:quicklistDelIndex
    // SAFETY: `node` is a live raw node of `h`; `*p` is one of its entries.
    unsafe {
        if is_plain(node) {
            del_node(h, node);
            return true;
        }
        // `*p` is an interior pointer of the entry: `lp_update` rebases it, and `target` (a
        // copy of it), if the leaf is unshared (I6). The closure reads `target` through a raw
        // pointer, after the rebase.
        let mut target = *p;
        let tp: *mut *mut u8 = ptr::addr_of_mut!(target);
        lp_update(h, node, &mut [p, tp], move |e| lp::lp_delete(e, *tp, p));
        n_set_count(node, n_count(node) - 1);
        let gone = n_count(node) == 0;
        if gone {
            del_node(h, node);
        } else {
            update_sz(node);
        }
        (*h).count -= 1;
        // If we deleted the node, the original node is no longer valid.
        gone
    }
}

/// Port of valkey-9.1.2 quicklist.c:_quicklistSplitNode. `node` must be raw and packed.
unsafe fn split_node(h: *mut Header, node: *mut Node, mut offset: i64, after: bool) -> *mut Node {
    // port of valkey-9.1.2 quicklist.c:_quicklistSplitNode
    // SAFETY: `node` is a live raw packed node of `h`.
    unsafe {
        // ADR-0008: the input is unshared first (a shared leaf is copied once here; the dup and
        // the trims below then read and write private bytes). The new node is born private.
        unshare(h, node, &mut []);
        let new_node = create_node(h);
        // Copy original listpack so we can split it (its real size, see the module docs).
        let copy = lpnn(lp::lp_dup((*node).entry));
        set_new_entry(h, new_node, copy);

        // Need positive offset for calculating extent below.
        if offset < 0 {
            offset += n_count(node) as i64;
        }

        // Ranges to be trimmed: -1 here means "continue deleting until the list ends".
        let orig_start = if after { offset + 1 } else { 0 };
        let orig_extent: i64 = if after { -1 } else { offset };
        let new_start = if after { 0 } else { offset };
        let new_extent: i64 = if after { offset + 1 } else { -1 };

        lp_update(h, node, &mut [], |e| {
            lp::lp_delete_range(e, orig_start, orig_extent as u64)
        });
        n_set_count(node, lp::lp_length((*node).entry) as u32);
        update_sz(node);

        lp_update(h, new_node, &mut [], |e| {
            lp::lp_delete_range(e, new_start, new_extent as u64)
        });
        n_set_count(new_node, lp::lp_length((*new_node).entry) as u32);
        update_sz(new_node);

        new_node
    }
}

/// Port of valkey-9.1.2 quicklist.c:_quicklistListpackMerge. Merges the listpacks of `a`
/// (left) and `b`; returns the node kept, or null if the merge was not possible.
unsafe fn listpack_merge(h: *mut Header, a: *mut Node, b: *mut Node) -> *mut Node {
    // port of valkey-9.1.2 quicklist.c:_quicklistListpackMerge
    // SAFETY: `a` and `b` are adjacent live packed nodes of `h`.
    unsafe {
        decompress_node(h, a);
        decompress_node(h, b);
        // ADR-0008: lp_merge reallocs one listpack and frees the other, so both must be
        // private first.
        unshare(h, a, &mut []);
        unshare(h, b, &mut []);
        let before = lp::lp_alloc_bytes((*a).entry) + lp::lp_alloc_bytes((*b).entry);
        let mut ea = entry_mut(a);
        let mut eb = entry_mut(b);
        if !lp::lp_merge(&mut ea, &mut eb).is_null() {
            set_entry(a, ea);
            set_entry(b, eb);
            // We merged listpacks! Now remove the unused quicklistNode.
            let (keep, nokeep) = if (*a).entry.is_null() { (b, a) } else { (a, b) };
            (*h).alloc = (*h).alloc - before + lp::lp_alloc_bytes((*keep).entry);
            n_set_count(keep, lp::lp_length((*keep).entry) as u32);
            update_sz(keep);
            // Prevent 'keep' from being recompressed if it becomes head or tail after merging.
            n_set_flag(keep, B_RECOMPRESS, false);

            n_set_count(nokeep, 0);
            del_node(h, nokeep);
            quicklist_compress(h, keep);
            keep
        } else {
            // else, the merge returned NULL and nothing changed.
            ptr::null_mut()
        }
    }
}

/// Port of valkey-9.1.2 quicklist.c:_quicklistMergeNodes. Returns the new 'center'.
unsafe fn merge_nodes(h: *mut Header, mut center: *mut Node) -> *mut Node {
    // port of valkey-9.1.2 quicklist.c:_quicklistMergeNodes
    // SAFETY: `center` is a live node of `h`.
    unsafe {
        let fill = (*h).fill as i32;
        let mut prev: *mut Node = ptr::null_mut();
        let mut prev_prev: *mut Node = ptr::null_mut();
        let mut next: *mut Node = ptr::null_mut();
        let mut next_next: *mut Node = ptr::null_mut();

        if !(*center).prev.is_null() {
            prev = (*center).prev;
            if !(*prev).prev.is_null() {
                prev_prev = (*prev).prev;
            }
        }
        if !(*center).next.is_null() {
            next = (*center).next;
            if !(*next).next.is_null() {
                next_next = (*next).next;
            }
        }

        // Try to merge prev_prev and prev.
        if node_allow_merge(prev, prev_prev, fill) {
            listpack_merge(h, prev_prev, prev);
            // they could have moved, invalidate them.
            prev = ptr::null_mut();
            let _ = prev;
        }

        // Try to merge next and next_next.
        if node_allow_merge(next, next_next, fill) {
            listpack_merge(h, next, next_next);
        }

        // Try to merge center node and previous node.
        let mut target: *mut Node;
        if node_allow_merge(center, (*center).prev, fill) {
            target = listpack_merge(h, (*center).prev, center);
            center = ptr::null_mut(); // center could have been deleted, invalidate it.
            let _ = center;
        } else {
            // else, we didn't merge here, but target needs to be valid below.
            target = center;
        }

        // Use result of center merge (or original) to merge with next node.
        if node_allow_merge(target, (*target).next, fill) {
            target = listpack_merge(h, target, (*target).next);
        }
        target
    }
}

// ---------------------------------------------------------------------------------------
// The public quicklist
// ---------------------------------------------------------------------------------------

/// A quicklist: a bare pointer to the header (see the module docs). Dropping it frees every
/// node (`quicklistRelease`).
#[repr(transparent)]
pub struct Quicklist {
    h: NonNull<Header>,
}

/// A shared, non-owning handle on a quicklist that lives behind a raw pointer (a keyspace
/// entry's value pointer). Dereferences to `&Quicklist`, and dropping it frees nothing: unlike
/// [`Quicklist::from_raw`], whose `Drop` releases the whole list, this is what the snapshot
/// thread and the read commands use (ADR-0007 section 3, P1-1c-2 requirement 2).
pub struct QuicklistRef<'a> {
    ql: std::mem::ManuallyDrop<Quicklist>,
    _m: PhantomData<&'a Quicklist>,
}
impl std::ops::Deref for QuicklistRef<'_> {
    type Target = Quicklist;
    #[inline(always)]
    fn deref(&self) -> &Quicklist {
        &self.ql
    }
}

/// An exclusive, non-owning handle on a quicklist behind a raw pointer: mutating calls are
/// allowed, dropping it frees nothing (the entry keeps owning the list).
pub struct QuicklistMut<'a> {
    ql: std::mem::ManuallyDrop<Quicklist>,
    _m: PhantomData<&'a mut Quicklist>,
}
impl std::ops::Deref for QuicklistMut<'_> {
    type Target = Quicklist;
    #[inline(always)]
    fn deref(&self) -> &Quicklist {
        &self.ql
    }
}
impl std::ops::DerefMut for QuicklistMut<'_> {
    #[inline(always)]
    fn deref_mut(&mut self) -> &mut Quicklist {
        &mut self.ql
    }
}

// SAFETY: a Quicklist owns its nodes exclusively and has no shared state, so moving it to
// another thread is sound.
unsafe impl Send for Quicklist {}
// SAFETY: sharing `&Quicklist` is sound only because of this invariant: EVERY `&self` method
// is read-only on the nodes, links and counters (the frozen API decompresses into
// caller-owned scratch, never into a node). The only interior-mutable field is the debug
// `frozen` `AtomicBool`, whose accesses are atomic. Each `&self` method carries an
// `// INVARIANT:` note; a new `&self` method must not write through the header or a node,
// or this impl becomes unsound.
unsafe impl Sync for Quicklist {}

impl Drop for Quicklist {
    fn drop(&mut self) {
        // port of valkey-9.1.2 quicklist.c:quicklistRelease
        // SAFETY: the header and every node are owned by this list and freed exactly once.
        unsafe {
            let h = self.h.as_ptr();
            // ADR-0008: a leaf that a live view still references is orphaned, never freed.
            // The keyspace marks before dropping (ensure_marked); this is the backstop.
            view::mark_if_needed(h);
            let mut current = (*h).head;
            while !current.is_null() {
                let next = (*current).next;
                release_entry(h, current);
                free_node_struct(h, current);
                current = next;
            }
            alloc::dealloc(h as *mut u8, Layout::new::<Header>());
        }
    }
}

impl Default for Quicklist {
    fn default() -> Self {
        Self::create()
    }
}

impl Quicklist {
    /// Port of valkey-9.1.2 quicklist.c:quicklistCreate (fill -2, compression off).
    pub fn create() -> Self {
        // port of valkey-9.1.2 quicklist.c:quicklistCreate
        // SAFETY: fresh allocation, fully initialised.
        unsafe {
            let l = Layout::new::<Header>();
            let h = alloc_bytes_raw(l) as *mut Header;
            h.write(Header {
                head: ptr::null_mut(),
                tail: ptr::null_mut(),
                count: 0,
                len: 0,
                alloc: usable(l),
                view: AtomicU64::new(0),
                fill: -2,
                compress: 0,
                marked_epoch: 0,
                frozen: AtomicBool::new(false),
            });
            Quicklist {
                h: NonNull::new_unchecked(h),
            }
        }
    }

    /// Port of valkey-9.1.2 quicklist.c:quicklistNew.
    pub fn new(fill: i32, compress: i32) -> Self {
        // port of valkey-9.1.2 quicklist.c:quicklistNew
        let mut ql = Self::create();
        ql.set_options(fill, compress);
        ql
    }

    /// The raw header pointer (for a keyspace entry that stores the list as a bare pointer).
    pub fn into_raw(self) -> *mut u8 {
        let p = self.h.as_ptr() as *mut u8;
        std::mem::forget(self);
        p
    }

    /// # Safety
    /// `p` came from [`Quicklist::into_raw`] and has not been turned back since.
    pub unsafe fn from_raw(p: *mut u8) -> Self {
        // SAFETY: by the contract.
        Quicklist {
            h: unsafe { NonNull::new_unchecked(p as *mut Header) },
        }
    }

    /// A shared, non-owning handle on the list behind `p`.
    ///
    /// # Safety
    /// `p` came from [`Quicklist::into_raw`], the list stays alive for `'a`, and nothing
    /// mutates it for `'a` (the handle only allows `&self` calls, which never write).
    pub unsafe fn borrow_raw<'a>(p: *mut u8) -> QuicklistRef<'a> {
        QuicklistRef {
            // SAFETY: by the contract; the ManuallyDrop never runs `Drop`.
            ql: std::mem::ManuallyDrop::new(unsafe { Quicklist::from_raw(p) }),
            _m: PhantomData,
        }
    }

    /// An exclusive, non-owning handle on the list behind `p`.
    ///
    /// # Safety
    /// As [`Quicklist::borrow_raw`], and nothing else reads or writes the list for `'a`.
    pub unsafe fn borrow_raw_mut<'a>(p: *mut u8) -> QuicklistMut<'a> {
        QuicklistMut {
            // SAFETY: by the contract; the ManuallyDrop never runs `Drop`.
            ql: std::mem::ManuallyDrop::new(unsafe { Quicklist::from_raw(p) }),
            _m: PhantomData,
        }
    }

    /// The raw header pointer, without giving up ownership.
    pub fn as_raw(&self) -> *mut u8 {
        // INVARIANT: &self method; read-only.
        self.h.as_ptr() as *mut u8
    }

    /// The listpack of a list that holds exactly one packed, uncompressed node, taken out of
    /// the node (the list is released). `Err(self)` for any other list. This is the
    /// extraction of `listTypeTryConvertQuicklist` (`objectSetVal(o, ql->head->entry);
    /// ql->head->entry = NULL; quicklistRelease(ql)`).
    pub fn into_single_listpack(self) -> Result<*mut u8, Quicklist> {
        // SAFETY: `h` is live and owned by `self`; the node's entry is detached from the
        // byte counter and the node before `self` is dropped, so the drop frees only the
        // node struct and the header.
        unsafe {
            let h = self.hp();
            // A list with a live view tag is marked first, so that the unshare below sees it.
            view::mark_if_needed(h);
            let n = (*h).head;
            if (*h).len != 1 || n.is_null() || is_plain(n) || is_lzf(n) || (*n).entry.is_null() {
                return Err(self);
            }
            // The caller owns (and will write) the listpack: it must be private.
            unshare(h, n, &mut []);
            let zl = entry_mut(n);
            acct_sub(h, lp::lp_alloc_bytes(zl));
            set_entry(n, ptr::null_mut());
            Ok(zl)
        }
    }

    #[inline(always)]
    fn hp(&self) -> *mut Header {
        // INVARIANT: &self method; read-only (no write to any node, link or counter).
        self.h.as_ptr()
    }

    /// Every mutating call starts with this. Panics when the debug "frozen" flag is set, then
    /// marks the list if it has a live view tag that it was not yet marked for (ADR-0008: one
    /// Acquire load when there is no tag, in release builds too), so no caller can write a
    /// list under a view before it is marked.
    #[inline(always)]
    fn assert_mutable(&mut self) {
        // SAFETY: the header is live while `self` is.
        let frozen = unsafe { (*self.hp()).frozen.load(Ordering::Relaxed) };
        assert!(
            !frozen,
            "quicklist: mutation of a frozen quicklist (ADR-0007 section 3)"
        );
        // SAFETY: `&mut self` is the executor's exclusive access to the list's nodes.
        unsafe {
            view::mark_if_needed(self.hp());
        }
    }

    /// Debug flag (ADR-0007 section 3): while set, every mutating call, and creating an
    /// [`Iter`], panics. Reads through the frozen API are always allowed.
    pub fn set_frozen(&self, frozen: bool) {
        // INVARIANT: &self method; the only write is an atomic store to the `frozen` flag.
        // SAFETY: the header is live; the flag is atomic.
        unsafe { (*self.hp()).frozen.store(frozen, Ordering::Relaxed) }
    }

    pub fn is_frozen(&self) -> bool {
        // INVARIANT: &self method; read-only (no write to any node, link or counter).
        // SAFETY: the header is live.
        unsafe { (*self.hp()).frozen.load(Ordering::Relaxed) }
    }

    /// Port of valkey-9.1.2 quicklist.c:quicklistSetCompressDepth.
    ///
    /// Deviation from C, which lets nodes compressed under the old depth stay compressed (so a
    /// lowered depth can leave a compressed head or tail, which C then trips over and Rust
    /// would treat as UB). On a list that already has nodes this decompresses every node and
    /// recompresses the interior for the new depth: O(nodes), but only when the depth really
    /// changes. (Asserting an empty list was the alternative; it would make CONFIG SET
    /// unusable on live lists for no soundness gain.)
    pub fn set_compress_depth(&mut self, compress: i32) {
        // port of valkey-9.1.2 quicklist.c:quicklistSetCompressDepth
        self.assert_mutable();
        let compress = compress.clamp(0, COMPRESS_MAX);
        // SAFETY: live header; every node walked is a node of it.
        unsafe {
            let h = self.hp();
            if (*h).compress as i32 == compress {
                return;
            }
            // Bring every node to the raw form first, then compress what the new depth allows.
            let mut n = (*h).head;
            while !n.is_null() {
                decompress_node(h, n);
                n = (*n).next;
            }
            (*h).compress = compress as u16;
            let depth = compress as usize;
            if depth > 0 && (*h).len >= depth * 2 {
                let mut n = (*h).head;
                let mut idx = 0usize;
                while !n.is_null() {
                    if idx >= depth && idx < (*h).len - depth {
                        compress_node(h, n);
                    }
                    idx += 1;
                    n = (*n).next;
                }
            }
            assert_ends_raw(h);
        }
    }

    /// Port of valkey-9.1.2 quicklist.c:quicklistSetFill. Safe on a non-empty list: the fill
    /// only decides where later inserts go, it never changes how an existing node is stored.
    pub fn set_fill(&mut self, fill: i32) {
        // port of valkey-9.1.2 quicklist.c:quicklistSetFill
        self.assert_mutable();
        let fill = fill.clamp(-5, FILL_MAX);
        // SAFETY: live header.
        unsafe { (*self.hp()).fill = fill as i16 }
    }

    /// Port of valkey-9.1.2 quicklist.c:quicklistSetOptions.
    pub fn set_options(&mut self, fill: i32, compress: i32) {
        // port of valkey-9.1.2 quicklist.c:quicklistSetOptions
        self.set_fill(fill);
        self.set_compress_depth(compress);
    }

    pub fn fill(&self) -> i32 {
        // INVARIANT: &self method; read-only (no write to any node, link or counter).
        // SAFETY: live header.
        unsafe { (*self.hp()).fill as i32 }
    }

    pub fn compress_depth(&self) -> i32 {
        // INVARIANT: &self method; read-only (no write to any node, link or counter).
        // SAFETY: live header.
        unsafe { (*self.hp()).compress as i32 }
    }

    /// Port of valkey-9.1.2 quicklist.c:quicklistCount: the total number of entries.
    pub fn count(&self) -> usize {
        // INVARIANT: &self method; read-only (no write to any node, link or counter).
        // port of valkey-9.1.2 quicklist.c:quicklistCount
        // SAFETY: live header.
        unsafe { (*self.hp()).count }
    }

    /// The number of nodes (`quicklist->len`).
    pub fn node_count(&self) -> usize {
        // INVARIANT: &self method; read-only (no write to any node, link or counter).
        // SAFETY: live header.
        unsafe { (*self.hp()).len }
    }

    /// O(1) bytes held by the list: header, nodes and entries, at the allocator's usable size.
    pub fn alloc_bytes(&self) -> usize {
        // INVARIANT: &self method; read-only (no write to any node, link or counter).
        // SAFETY: live header.
        unsafe { (*self.hp()).alloc }
    }

    /// O(nodes) recomputation of [`Quicklist::alloc_bytes`] from the structure (an audit for
    /// tests and DEBUG commands).
    pub fn recount_alloc_bytes(&self) -> usize {
        // INVARIANT: &self method; read-only (no write to any node, link or counter).
        // SAFETY: live list; read-only walk.
        unsafe {
            let mut total = usable(Layout::new::<Header>());
            let mut n = (*self.hp()).head;
            while !n.is_null() {
                total += usable(Layout::new::<Node>()) + entry_bytes(n);
                n = (*n).next;
            }
            total
        }
    }

    /// Checks the structural invariants (links, counts, head/tail uncompressed, the byte
    /// counter); panics with a message on a violation. For tests and DEBUG.
    pub fn check_invariants(&self) {
        // INVARIANT: &self method; read-only (no write to any node, link or counter).
        // SAFETY: live list; read-only walk.
        unsafe {
            let h = self.hp();
            let mut n = (*h).head;
            let mut prev: *mut Node = ptr::null_mut();
            let (mut len, mut count) = (0usize, 0usize);
            while !n.is_null() {
                assert_eq!((*n).prev, prev, "broken prev link");
                len += 1;
                count += n_count(n) as usize;
                assert!(n_count(n) > 0, "empty node");
                if is_plain(n) {
                    assert_eq!(n_count(n), 1);
                }
                prev = n;
                n = (*n).next;
            }
            assert_eq!(prev, (*h).tail, "tail");
            assert_eq!(len, (*h).len, "len");
            assert_eq!(count, (*h).count, "count");
            if len > 0 {
                assert!(
                    !is_lzf((*h).head) && !is_lzf((*h).tail),
                    "compressed end node"
                );
            }
            assert_eq!(self.recount_alloc_bytes(), (*h).alloc, "byte counter");
        }
    }

    fn check_size(value: &[u8]) -> Result<(), ElementTooLarge> {
        if value.len() >= MAX_ELEMENT_SIZE {
            Err(ElementTooLarge)
        } else {
            Ok(())
        }
    }

    /// Port of valkey-9.1.2 quicklist.c:quicklistPushHead. Returns whether a new head node
    /// was created.
    pub fn push_head(&mut self, value: &[u8]) -> Result<bool, ElementTooLarge> {
        // port of valkey-9.1.2 quicklist.c:quicklistPushHead
        self.assert_mutable();
        Self::check_size(value)?;
        let sz = value.len();
        // SAFETY: `h` is live; every node touched is a node of `h`.
        unsafe {
            let h = self.hp();
            assert_ends_raw(h);
            let orig_head = (*h).head;
            let fill = (*h).fill as i32;

            if is_large_element(sz, fill) {
                insert_plain_node(h, (*h).head, value, false);
                return Ok(true);
            }

            if node_allow_insert((*h).head, fill, sz) {
                let head = (*h).head;
                lp_update(h, head, &mut [], |e| lp::lp_prepend(e, value));
                update_sz(head);
            } else {
                let node = create_node(h);
                let e = lpnn(lp::lp_prepend(lpnn(lp::lp_new(0)), value));
                set_new_entry(h, node, e);
                update_sz(node);
                insert_node(h, (*h).head, node, false);
            }
            (*h).count += 1;
            let head = (*h).head;
            n_set_count(head, n_count(head) + 1);
            Ok(orig_head != (*h).head)
        }
    }

    /// Port of valkey-9.1.2 quicklist.c:quicklistPushTail. Returns whether a new tail node
    /// was created.
    pub fn push_tail(&mut self, value: &[u8]) -> Result<bool, ElementTooLarge> {
        // port of valkey-9.1.2 quicklist.c:quicklistPushTail
        self.assert_mutable();
        Self::check_size(value)?;
        let sz = value.len();
        // SAFETY: `h` is live; every node touched is a node of `h`.
        unsafe {
            let h = self.hp();
            assert_ends_raw(h);
            let orig_tail = (*h).tail;
            let fill = (*h).fill as i32;
            if is_large_element(sz, fill) {
                insert_plain_node(h, (*h).tail, value, true);
                return Ok(true);
            }

            if node_allow_insert((*h).tail, fill, sz) {
                let tail = (*h).tail;
                lp_update(h, tail, &mut [], |e| lp::lp_append(e, value));
                update_sz(tail);
            } else {
                let node = create_node(h);
                let e = lpnn(lp::lp_append(lpnn(lp::lp_new(0)), value));
                set_new_entry(h, node, e);
                update_sz(node);
                insert_node(h, (*h).tail, node, true);
            }
            (*h).count += 1;
            let tail = (*h).tail;
            n_set_count(tail, n_count(tail) + 1);
            Ok(orig_tail != (*h).tail)
        }
    }

    /// Port of valkey-9.1.2 quicklist.c:quicklistPush.
    pub fn push(&mut self, value: &[u8], end: End) -> Result<(), ElementTooLarge> {
        // port of valkey-9.1.2 quicklist.c:quicklistPush
        // SAFETY: live list; the head and tail are never compressed.
        unsafe {
            let h = self.hp();
            if !(*h).head.is_null() {
                assert!(!is_lzf((*h).head));
            }
            if !(*h).tail.is_null() {
                assert!(!is_lzf((*h).tail));
            }
        }
        match end {
            End::Head => self.push_head(value).map(|_| ()),
            End::Tail => self.push_tail(value).map(|_| ()),
        }
    }

    /// Port of valkey-9.1.2 quicklist.c:quicklistAppendListpack. Takes ownership of `zl`.
    ///
    /// # Safety
    /// `zl` is a live, valid, non-empty listpack made by the `listpack` module, not used
    /// elsewhere afterwards, and holds at most 65535 entries (the node's count is 16 bits;
    /// a longer listpack would silently lose its count, so this function panics instead of
    /// truncating it. Callers that read untrusted data, such as RESTORE or RDB loading, must
    /// check `lp_length` themselves first and report a corrupt payload.)
    pub unsafe fn append_listpack(&mut self, zl: *mut u8) {
        // port of valkey-9.1.2 quicklist.c:quicklistAppendListpack
        self.assert_mutable();
        // SAFETY: by the contract; `h` is live.
        unsafe {
            let len = lp::lp_length(zl);
            assert!(
                len <= B_COUNT_MASK as usize,
                "quicklist: listpack with more than 65535 entries"
            );
            let h = self.hp();
            let node = create_node(h);
            set_new_entry(h, node, zl);
            n_set_count(node, len as u32);
            (*node).sz = lp::lp_bytes(zl) as u32;
            insert_node(h, (*h).tail, node, true);
            (*h).count += n_count(node) as usize;
        }
    }

    /// Port of valkey-9.1.2 quicklist.c:quicklistAppendPlainNode. Takes ownership of `data`
    /// (non-empty, below [`MAX_ELEMENT_SIZE`]).
    pub fn append_plain_node(&mut self, data: Box<[u8]>) -> Result<(), ElementTooLarge> {
        // port of valkey-9.1.2 quicklist.c:quicklistAppendPlainNode
        self.assert_mutable();
        Self::check_size(&data)?;
        assert!(!data.is_empty(), "empty plain node");
        // SAFETY: `h` is live; the boxed slice was allocated with an align-1 layout of
        // `len` bytes, which is exactly `byte_layout(len)`.
        unsafe {
            let h = self.hp();
            let sz = data.len();
            let node = create_node(h);
            set_entry(node, Box::into_raw(data) as *mut u8);
            acct_add(h, usable(byte_layout(sz)));
            n_set_count(node, 1);
            (*node).sz = sz as u32;
            n_set_container(node, CONTAINER_PLAIN);
            insert_node(h, (*h).tail, node, true);
            (*h).count += 1;
        }
        Ok(())
    }

    /// Port of valkey-9.1.2 quicklist.c:quicklistDelRange: deletes up to `count` entries
    /// starting at index `start` (negative counts from the tail). Returns true if any entry
    /// was deleted.
    pub fn del_range(&mut self, start: i64, count: i64) -> bool {
        // port of valkey-9.1.2 quicklist.c:quicklistDelRange
        self.assert_mutable();
        if count <= 0 {
            return false;
        }
        let mut extent = count as u64;
        // SAFETY: `h` is live; nodes visited are nodes of `h`.
        unsafe {
            let h = self.hp();
            assert_ends_raw(h);
            let total = (*h).count as u64;
            if start >= 0 && extent > total.wrapping_sub(start as u64) {
                // if requesting delete more elements than exist, limit to list size.
                extent = total.wrapping_sub(start as u64);
            } else if start < 0 && extent > start.unsigned_abs() {
                // else, if at negative offset, limit max size to rest of list.
                extent = start.unsigned_abs();
            }

            let Some(iter) = Iter::at_idx_raw(h, Direction::StartTail, start) else {
                return false;
            };
            let mut node = iter.current;
            let mut offset = iter.offset;
            drop(iter);

            // iterate over next nodes until everything is deleted.
            while extent > 0 {
                let next = (*node).next;

                let ncount = n_count(node) as u64;
                let del: u64;
                let mut delete_entire_node = false;
                if offset == 0 && extent >= ncount {
                    // If we are deleting more than the count of this node, we can just delete
                    // the entire node without listpack math.
                    delete_entire_node = true;
                    del = ncount;
                } else if offset >= 0 && extent + offset as u64 >= ncount {
                    // If deleting more nodes after this one, calculate delete based on size of
                    // current node.
                    del = ncount - offset as u64;
                } else if offset < 0 {
                    // If offset is negative, we are in the first run of this loop and we are
                    // deleting the entire range from this start offset to end of list.
                    let d = offset.unsigned_abs();
                    // If the positive offset is greater than the remaining extent, we only
                    // delete the remaining extent, not the entire offset.
                    del = d.min(extent);
                } else {
                    // else, we are deleting less than the extent of this node, so use extent
                    // directly.
                    del = extent;
                }

                if delete_entire_node || is_plain(node) {
                    del_node(h, node);
                } else {
                    decompress_node_for_use(h, node);
                    lp_update(h, node, &mut [], |e| lp::lp_delete_range(e, offset, del));
                    update_sz(node);
                    n_set_count(node, n_count(node) - del as u32);
                    (*h).count -= del as usize;
                    let mut n = node;
                    if n_count(n) == 0 {
                        del_node(h, n);
                        n = ptr::null_mut();
                    }
                    if !n.is_null() {
                        recompress_only(h, n);
                    }
                }

                extent -= del;
                node = next;
                offset = 0;
            }
        }
        true
    }

    /// Port of valkey-9.1.2 quicklist.c:quicklistReplaceAtIndex. Returns false (no change) if
    /// `index` is out of range.
    pub fn replace_at_index(&mut self, index: i64, data: &[u8]) -> Result<bool, ElementTooLarge> {
        // port of valkey-9.1.2 quicklist.c:quicklistReplaceAtIndex
        self.assert_mutable();
        Self::check_size(data)?;
        match self.iter_entry_at_idx(index) {
            Some(mut it) => {
                it.replace_current(data)?;
                Ok(true)
            }
            None => Ok(false),
        }
    }

    /// Port of valkey-9.1.2 quicklist.c:quicklistRotate: moves the tail entry to the head.
    pub fn rotate(&mut self) {
        // port of valkey-9.1.2 quicklist.c:quicklistRotate
        self.assert_mutable();
        // SAFETY: `h` is live; the tail exists because count > 1.
        unsafe {
            let h = self.hp();
            assert_ends_raw(h);
            if (*h).count <= 1 {
                return;
            }
            if is_plain((*h).tail) {
                rotate_plain(h);
                return;
            }

            // First, get the tail entry.
            let mut p = lp::lp_seek((*(*h).tail).entry, -1);
            let mut intbuf = [0u8; 32];
            let copy: Vec<u8>;
            let value: &[u8] = match lp::lp_value(p) {
                // If the value is an integer, write it as a string so we can re-add it.
                Value::Int(v) => {
                    let n = lp::ll2string(&mut intbuf, v);
                    &intbuf[..n]
                }
                // Copy the buffer when there is a single node: pushing to the head can
                // reallocate that listpack, which holds the value.
                Value::Str(s) if (*h).len == 1 => {
                    copy = s.to_vec();
                    &copy
                }
                Value::Str(s) => s,
            };

            // Add tail entry to head (must happen before tail is deleted).
            let _ = self.push_head_unchecked(value);

            // If quicklist has only one node, the head listpack is also the tail listpack and
            // PushHead() could have reallocated our single listpack, which would make our
            // pre-existing 'p' unusable.
            if (*h).len == 1 {
                p = lp::lp_seek((*(*h).tail).entry, -1);
            }

            // Remove tail entry.
            del_index(h, (*h).tail, &mut p);
        }
    }

    fn push_head_unchecked(&mut self, value: &[u8]) -> bool {
        // The value was already stored in this list, so it is below the size ceiling.
        self.push_head(value).unwrap_or(false)
    }

    /// Port of valkey-9.1.2 quicklist.c:quicklistPopCustom. Removes the head or tail entry
    /// and returns `f(value)`, called before the entry is deleted. `None` if the list is empty.
    pub fn pop_with<R>(&mut self, end: End, f: impl FnOnce(Value<'_>) -> R) -> Option<R> {
        // port of valkey-9.1.2 quicklist.c:quicklistPopCustom
        self.assert_mutable();
        // SAFETY: `h` is live; the node and entry are valid until `del_index`.
        unsafe {
            let h = self.hp();
            if (*h).count == 0 {
                return None;
            }
            let node = match end {
                End::Head => (*h).head,
                End::Tail => (*h).tail,
            };
            if node.is_null() {
                return None;
            }
            // The head and tail should never be compressed.
            assert!(!is_lzf(node));

            if is_plain(node) {
                let v = std::slice::from_raw_parts((*node).entry, (*node).sz as usize);
                let r = f(Value::Str(v));
                del_index(h, node, ptr::null_mut());
                return Some(r);
            }

            let pos = if end == End::Head { 0 } else { -1 };
            let mut p = lp::lp_seek((*node).entry, pos);
            let r = f(lp::lp_value(p));
            del_index(h, node, &mut p);
            Some(r)
        }
    }

    /// Port of valkey-9.1.2 quicklist.c:quicklistPop: removes and returns an owned copy.
    pub fn pop(&mut self, end: End) -> Option<OwnedValue> {
        // port of valkey-9.1.2 quicklist.c:quicklistPop
        self.pop_with(end, |v| match v {
            Value::Int(i) => OwnedValue::Int(i),
            Value::Str(s) => OwnedValue::Str(s.to_vec()),
        })
    }

    /// Port of valkey-9.1.2 quicklist.c:quicklistDup. The original is not modified (a compressed
    /// node is copied as compressed data), so this is allowed on a frozen list.
    pub fn dup(&self) -> Quicklist {
        // INVARIANT: &self method; read-only (no write to any node, link or counter).
        // port of valkey-9.1.2 quicklist.c:quicklistDup
        // SAFETY: read-only walk of `self`; every node of `copy` is built here.
        unsafe {
            let o = self.hp();
            let copy = Quicklist::new((*o).fill as i32, (*o).compress as i32);
            let c = copy.hp();
            let mut current = (*o).head;
            while !current.is_null() {
                let node = create_node(c);
                if is_lzf(current) {
                    let total = LZF_HDR + lzf_len((*current).entry);
                    let e = alloc_bytes_raw(lzf_layout(total));
                    ptr::copy_nonoverlapping((*current).entry, e, total);
                    set_entry(node, e);
                    acct_add(c, usable(lzf_layout(total)));
                } else if is_plain(current) {
                    let sz = (*current).sz as usize;
                    let e = alloc_bytes_raw(byte_layout(sz));
                    ptr::copy_nonoverlapping((*current).entry, e, sz);
                    set_entry(node, e);
                    acct_add(c, usable(byte_layout(sz)));
                } else {
                    // The real listpack size, not the possibly stale `sz` (module docs).
                    set_new_entry(c, node, lpnn(lp::lp_dup((*current).entry)));
                }

                n_set_count(node, n_count(current));
                (*c).count += n_count(node) as usize;
                (*node).sz = (*current).sz;
                n_set_enc(node, n_enc(current));
                n_set_container(node, n_container(current));

                insert_node(c, (*c).tail, node, true);
                current = (*current).next;
            }
            // copy->count must equal orig->count here
            copy
        }
    }

    /// Port of valkey-9.1.2 quicklist.c:quicklistRepr, returning the text instead of printing.
    pub fn repr(&mut self, full: bool) -> String {
        // port of valkey-9.1.2 quicklist.c:quicklistRepr
        use std::fmt::Write;
        // `full` decompresses nodes in place and recompresses them, so it mutates.
        if full {
            self.assert_mutable();
        }
        let mut out = String::new();
        // SAFETY: live list; nodes are decompressed and recompressed in place when `full`.
        unsafe {
            let h = self.hp();
            let _ = writeln!(out, "{{count : {}}}", (*h).count);
            let _ = writeln!(out, "{{len : {}}}", (*h).len);
            let _ = writeln!(out, "{{fill : {}}}", (*h).fill);
            let _ = writeln!(out, "{{compress : {}}}", (*h).compress);
            let _ = writeln!(out, "{{bookmark_count : 0}}");
            let mut node = (*h).head;
            let mut i = 0;
            while !node.is_null() {
                let _ = writeln!(out, "{{quicklist node({i})");
                i += 1;
                let _ = writeln!(
                    out,
                    "{{container : {}, encoding: {}, size: {}, count: {}, recompress: {}, attempted_compress: {}}}",
                    if is_plain(node) { "PLAIN" } else { "PACKED" },
                    if n_enc(node) == ENC_RAW { "RAW" } else { "LZF" },
                    (*node).sz,
                    n_count(node),
                    n_flag(node, B_RECOMPRESS) as u32,
                    n_flag(node, B_ATTEMPTED) as u32
                );
                if full {
                    decompress_node(h, node);
                    if !is_plain(node) {
                        let _ = writeln!(out, "{{ listpack:");
                        out.push_str(&lp::lp_repr((*node).entry));
                        let _ = writeln!(out, "}}");
                    } else {
                        let s = std::slice::from_raw_parts((*node).entry, (*node).sz as usize);
                        let _ = writeln!(out, "{{ entry : {} }}", String::from_utf8_lossy(s));
                    }
                    let _ = writeln!(out, "}}");
                    recompress_only(h, node);
                }
                node = (*node).next;
            }
        }
        out
    }

    // ----------------------------------------------------------------- mutating iterators

    /// Port of valkey-9.1.2 quicklist.c:quicklistGetIterator. The iterator decompresses nodes
    /// in place, so it needs `&mut self` (and panics on a frozen list).
    pub fn iter(&mut self, direction: Direction) -> Iter<'_> {
        // port of valkey-9.1.2 quicklist.c:quicklistGetIterator
        self.assert_mutable();
        // SAFETY: `h` is live and exclusively borrowed for the iterator's lifetime.
        unsafe { Iter::new_raw(self.hp(), direction) }
    }

    /// Port of valkey-9.1.2 quicklist.c:quicklistGetIteratorAtIdx. `None` if out of range.
    pub fn iter_at_idx(&mut self, direction: Direction, idx: i64) -> Option<Iter<'_>> {
        // port of valkey-9.1.2 quicklist.c:quicklistGetIteratorAtIdx
        self.assert_mutable();
        // SAFETY: as in `iter`.
        unsafe { Iter::at_idx_raw(self.hp(), direction, idx) }
    }

    /// Port of valkey-9.1.2 quicklist.c:quicklistGetIteratorEntryAtIdx: an iterator
    /// (direction tail) already positioned on the entry at `idx`, which is its current entry.
    pub fn iter_entry_at_idx(&mut self, idx: i64) -> Option<Iter<'_>> {
        // port of valkey-9.1.2 quicklist.c:quicklistGetIteratorEntryAtIdx
        let mut it = self.iter_at_idx(Direction::StartTail, idx)?;
        let ok = it.next().is_some();
        assert!(ok);
        Some(it)
    }

    // --------------------------------------------------------------------- frozen read API

    /// A read-only iterator over all entries (ADR-0007 section 3). It never writes to a node:
    /// a compressed node is decompressed into `scratch`.
    pub fn frozen_iter<'a>(
        &'a self,
        direction: Direction,
        scratch: &'a mut Scratch,
    ) -> FrozenIter<'a> {
        // INVARIANT: &self method; read-only (decompresses only into `scratch`).
        // SAFETY: `h` is live; the iterator only reads.
        unsafe {
            let h = self.hp();
            let (current, offset) = match direction {
                Direction::StartHead => ((*h).head, 0),
                Direction::StartTail => ((*h).tail, -1),
            };
            FrozenIter::new(h, current, offset, direction, scratch)
        }
    }

    /// Like [`Quicklist::frozen_iter`], starting at index `idx` (negative counts from the tail),
    /// moving in `direction`. `None` if out of range.
    pub fn frozen_iter_at_idx<'a>(
        &'a self,
        direction: Direction,
        idx: i64,
        scratch: &'a mut Scratch,
    ) -> Option<FrozenIter<'a>> {
        // INVARIANT: &self method; read-only (decompresses only into `scratch`).
        // SAFETY: as in `frozen_iter`.
        unsafe {
            let h = self.hp();
            let (node, offset) = seek_idx(h, idx)?;
            Some(FrozenIter::new(h, node, offset, direction, scratch))
        }
    }

    /// The element at `idx` (negative counts from the tail), read without mutation.
    pub fn frozen_get<'a>(&'a self, idx: i64, scratch: &'a mut Scratch) -> Option<Value<'a>> {
        // INVARIANT: &self method; read-only (no write to any node, link or counter).
        let mut it = self.frozen_iter_at_idx(Direction::StartTail, idx, scratch)?;
        // SAFETY: the value borrows the scratch buffer or a node, both of which outlive 'a;
        // `FrozenIter` is consumed here so no later `next` can invalidate it.
        let v = it.next()?;
        Some(unsafe { std::mem::transmute::<Value<'_>, Value<'a>>(v) })
    }

    /// Iterates over the nodes (head to tail) without decompressing anything.
    pub fn nodes(&self) -> NodeViews<'_> {
        // INVARIANT: &self method; read-only (no write to any node, link or counter).
        // SAFETY: live header.
        NodeViews::linked(unsafe { (*self.hp()).head })
    }
}

/// An owned list element (the result of [`Quicklist::pop`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OwnedValue {
    Int(i64),
    Str(Vec<u8>),
}

/// Port of valkey-9.1.2 quicklist.c:quicklistRotatePlain.
unsafe fn rotate_plain(h: *mut Header) {
    // port of valkey-9.1.2 quicklist.c:quicklistRotatePlain
    // SAFETY: the list has at least two entries and a plain tail.
    unsafe {
        let new_head = (*h).tail;
        let new_tail = (*(*h).tail).prev;
        (*(*h).head).prev = new_head;
        (*new_tail).next = ptr::null_mut();
        (*new_head).next = (*h).head;
        (*new_head).prev = ptr::null_mut();
        (*h).head = new_head;
        (*h).tail = new_tail;
        // Deviation from C: with compression on, the node that becomes the tail can be
        // compressed, and quicklistPush / quicklistPopCustom assert that the ends never are
        // (Valkey 9.1.2 crashes on the next push or pop). Decompress it, as every other path
        // that exposes a new end does (__quicklistDelNode -> __quicklistCompress).
        decompress_node(h, new_tail);
    }
}

/// The node and in-node offset of the entry at `idx`, as `quicklistGetIteratorAtIdx` finds it.
unsafe fn seek_idx(h: *mut Header, idx: i64) -> Option<(*mut Node, i64)> {
    // port of valkey-9.1.2 quicklist.c:quicklistGetIteratorAtIdx
    // SAFETY: `h` is live; nodes visited are nodes of `h`.
    unsafe {
        let forward = idx >= 0; // < 0 -> reverse, 0+ -> forward
        let index: u64 = if forward {
            idx as u64
        } else {
            // (-idx) - 1
            (-(idx + 1)) as u64
        };
        let total = (*h).count as u64;
        if index >= total {
            return None;
        }

        // Seek in the other direction if that way is shorter.
        let mut seek_forward = forward;
        let mut seek_index = index;
        if index > (total - 1) / 2 {
            seek_forward = !forward;
            seek_index = total - 1 - index;
        }

        let mut n = if seek_forward { (*h).head } else { (*h).tail };
        let mut accum: u64 = 0;
        while !n.is_null() {
            if accum + n_count(n) as u64 > seek_index {
                break;
            }
            accum += n_count(n) as u64;
            n = if seek_forward { (*n).next } else { (*n).prev };
        }
        if n.is_null() {
            return None;
        }

        // Fix accum so it looks like we seeked in the other direction.
        if seek_forward != forward {
            accum = total - n_count(n) as u64 - accum;
        }

        let offset = if forward {
            // forward = normal head-to-tail offset.
            (index - accum) as i64
        } else {
            // reverse = need negative offset for tail-to-head, so undo the result of the
            // original index = (-idx) - 1 above.
            (index as i64).wrapping_neg() - 1 + accum as i64
        };
        Some((n, offset))
    }
}

// ---------------------------------------------------------------------------------------
// Mutating iterator (quicklistIter + quicklistEntry)
// ---------------------------------------------------------------------------------------

/// Port of `quicklistIter` and `quicklistEntry`. After [`Iter::next`] returns a value, that
/// entry is the iterator's *current entry*, which `del_current`, `replace_current`,
/// `insert_before_current`, `insert_after_current` and `compare_current` act on. Insert,
/// replace and delete invalidate the current entry. Dropping the iterator re-compresses the
/// node it is on (`quicklistReleaseIterator`).
pub struct Iter<'a> {
    h: *mut Header,
    current: *mut Node,
    zi: *mut u8,
    offset: i64,
    direction: Direction,
    /// True while `current`/`zi`/`offset` describe an entry returned by `next`.
    have: bool,
    _m: PhantomData<&'a mut Quicklist>,
}

impl<'a> Iter<'a> {
    unsafe fn new_raw(h: *mut Header, direction: Direction) -> Iter<'a> {
        // SAFETY: `h` is live.
        unsafe {
            let (current, offset) = match direction {
                Direction::StartHead => ((*h).head, 0),
                Direction::StartTail => ((*h).tail, -1),
            };
            Iter {
                h,
                current,
                zi: ptr::null_mut(),
                offset,
                direction,
                have: false,
                _m: PhantomData,
            }
        }
    }

    unsafe fn at_idx_raw(h: *mut Header, direction: Direction, idx: i64) -> Option<Iter<'a>> {
        // SAFETY: `h` is live.
        unsafe {
            let (node, offset) = seek_idx(h, idx)?;
            let mut it = Iter::new_raw(h, direction);
            it.current = node;
            it.offset = offset;
            Some(it)
        }
    }

    /// Port of valkey-9.1.2 quicklist.c:quicklistSetDirection.
    pub fn set_direction(&mut self, direction: Direction) {
        // port of valkey-9.1.2 quicklist.c:quicklistSetDirection
        self.direction = direction;
    }

    /// Port of valkey-9.1.2 quicklist.c:quicklistNext. Returns the next entry's value, or
    /// `None` when iteration is complete. The value borrows the node (which may be
    /// decompressed in place); it is valid until the next call on this iterator.
    #[allow(clippy::should_implement_trait)] // a lending iterator: the value borrows the iterator
    pub fn next(&mut self) -> Option<Value<'_>> {
        // port of valkey-9.1.2 quicklist.c:quicklistNext
        // SAFETY: `h` is live and exclusively borrowed through `'a`; `current` and `zi` are a
        // node of `h` and an entry of its (decompressed) listpack, or null.
        unsafe {
            self.have = false;
            loop {
                let cur = self.current;
                if cur.is_null() {
                    return None;
                }

                let plain = is_plain(cur);
                if self.zi.is_null() {
                    // If !zi, use current index.
                    decompress_node_for_use(self.h, cur);
                    self.zi = if plain {
                        (*cur).entry
                    } else {
                        lp::lp_seek((*cur).entry, self.offset)
                    };
                } else if plain {
                    self.zi = ptr::null_mut();
                } else {
                    // else, use existing iterator offset and get prev/next as necessary.
                    match self.direction {
                        Direction::StartHead => {
                            self.zi = lp::lp_next((*cur).entry, self.zi);
                            self.offset += 1;
                        }
                        Direction::StartTail => {
                            self.zi = lp::lp_prev((*cur).entry, self.zi);
                            self.offset -= 1;
                        }
                    }
                }

                if !self.zi.is_null() {
                    self.have = true;
                    if plain {
                        let s = std::slice::from_raw_parts((*cur).entry, (*cur).sz as usize);
                        return Some(Value::Str(s));
                    }
                    // Populate value from existing listpack position.
                    return Some(lp::lp_value(self.zi));
                }

                // We ran out of listpack entries. Pick next node, update offset, then re-run
                // retrieval.
                quicklist_compress(self.h, cur);
                match self.direction {
                    Direction::StartHead => {
                        self.current = (*cur).next;
                        self.offset = 0;
                    }
                    Direction::StartTail => {
                        self.current = (*cur).prev;
                        self.offset = -1;
                    }
                }
                self.zi = ptr::null_mut();
            }
        }
    }

    /// The offset of the current entry inside its node (negative counts from the node's end).
    pub fn current_offset(&self) -> i64 {
        // INVARIANT: &self method; read-only (no write to any node, link or counter).
        self.offset
    }

    fn assert_current(&self) {
        // INVARIANT: &self method; read-only (no write to any node, link or counter).
        assert!(self.have, "quicklist iterator has no current entry");
    }

    /// Port of valkey-9.1.2 quicklist.c:quicklistCompare: compares the current entry with `s`.
    pub fn compare_current(&self, s: &[u8]) -> bool {
        // INVARIANT: &self method; read-only (no write to any node, link or counter).
        // port of valkey-9.1.2 quicklist.c:quicklistCompare
        self.assert_current();
        // SAFETY: the current entry is valid (`have`).
        unsafe {
            if is_plain(self.current) {
                let v =
                    std::slice::from_raw_parts((*self.current).entry, (*self.current).sz as usize);
                return v == s;
            }
            lp::lp_compare(self.zi, s)
        }
    }

    /// Port of valkey-9.1.2 quicklist.c:quicklistDelEntry: deletes the current entry. The
    /// iterator then continues with the entry that follows it.
    pub fn del_current(&mut self) {
        // port of valkey-9.1.2 quicklist.c:quicklistDelEntry
        self.assert_current();
        // SAFETY: the current entry is valid (`have`); `h` is live and exclusively borrowed.
        unsafe {
            assert!(
                !(*self.h).frozen.load(Ordering::Relaxed),
                "frozen quicklist"
            );
            let node = self.current;
            let prev = (*node).prev;
            let next = (*node).next;
            let mut zi = self.zi;
            let deleted_node = del_index(self.h, node, &mut zi);

            // after delete, the zi is now invalid for any future usage.
            self.zi = ptr::null_mut();
            self.have = false;

            // If current node is deleted, we must update iterator node and offset.
            if deleted_node {
                match self.direction {
                    Direction::StartHead => {
                        self.current = next;
                        self.offset = 0;
                    }
                    Direction::StartTail => {
                        self.current = prev;
                        self.offset = -1;
                    }
                }
            }
            // else (!deleted_node), no changes needed: the offset does not move again because
            // the entry that followed the deleted one now sits at the same offset.
        }
    }

    /// Port of valkey-9.1.2 quicklist.c:quicklistInsertBefore.
    pub fn insert_before_current(&mut self, value: &[u8]) -> Result<(), ElementTooLarge> {
        // port of valkey-9.1.2 quicklist.c:quicklistInsertBefore
        self.insert_current(value, false)
    }

    /// Port of valkey-9.1.2 quicklist.c:quicklistInsertAfter.
    pub fn insert_after_current(&mut self, value: &[u8]) -> Result<(), ElementTooLarge> {
        // port of valkey-9.1.2 quicklist.c:quicklistInsertAfter
        self.insert_current(value, true)
    }

    fn insert_current(&mut self, value: &[u8], after: bool) -> Result<(), ElementTooLarge> {
        self.assert_current();
        Quicklist::check_size(value)?;
        // SAFETY: the current entry is valid (`have`).
        unsafe {
            assert!(
                !(*self.h).frozen.load(Ordering::Relaxed),
                "frozen quicklist"
            );
            let mut e = EntryRef {
                node: self.current,
                zi: self.zi,
                offset: self.offset,
            };
            insert_impl(self, &mut e, value, after);
        }
        self.have = false;
        Ok(())
    }

    /// Port of valkey-9.1.2 quicklist.c:quicklistReplaceEntry: replaces the current entry.
    pub fn replace_current(&mut self, data: &[u8]) -> Result<(), ElementTooLarge> {
        // port of valkey-9.1.2 quicklist.c:quicklistReplaceEntry
        self.assert_current();
        Quicklist::check_size(data)?;
        // SAFETY: the current entry is valid (`have`).
        unsafe {
            assert!(
                !(*self.h).frozen.load(Ordering::Relaxed),
                "frozen quicklist"
            );
            let mut e = EntryRef {
                node: self.current,
                zi: self.zi,
                offset: self.offset,
            };
            replace_impl(self, &mut e, data);
        }
        self.have = false;
        Ok(())
    }
}

impl Drop for Iter<'_> {
    fn drop(&mut self) {
        // port of valkey-9.1.2 quicklist.c:quicklistReleaseIterator
        // If we still have a valid current node, then re-encode current node.
        if !self.current.is_null() {
            // SAFETY: `current` is a live node of `h` (every path that frees it resets or
            // updates `current`).
            unsafe { quicklist_compress(self.h, self.current) }
        }
    }
}

/// `quicklistEntry`'s position fields.
struct EntryRef {
    node: *mut Node,
    zi: *mut u8,
    offset: i64,
}

/// `resetIterator`.
fn reset_iterator(it: &mut Iter<'_>) {
    it.current = ptr::null_mut();
    it.zi = ptr::null_mut();
}

/// Port of valkey-9.1.2 quicklist.c:_quicklistInsert.
unsafe fn insert_impl(it: &mut Iter<'_>, entry: &mut EntryRef, value: &[u8], after: bool) {
    // port of valkey-9.1.2 quicklist.c:_quicklistInsert
    // SAFETY: `entry` describes a valid entry of a node of `it.h`.
    unsafe {
        let h = it.h;
        let sz = value.len();
        let mut full = false;
        let mut at_tail = false;
        let mut at_head = false;
        let mut avail_next = false;
        let mut avail_prev = false;
        let fill = (*h).fill as i32;
        let node = entry.node;
        let new_node: *mut Node;

        if node.is_null() {
            // we have no reference node, so let's create only node in the list
            if is_large_element(sz, fill) {
                insert_plain_node(h, (*h).tail, value, after);
                it.zi = ptr::null_mut();
                return;
            }
            new_node = create_node(h);
            let e = lpnn(lp::lp_prepend(lpnn(lp::lp_new(0)), value));
            set_new_entry(h, new_node, e);
            insert_node(h, ptr::null_mut(), new_node, after);
            n_set_count(new_node, n_count(new_node) + 1);
            (*h).count += 1;
            it.zi = ptr::null_mut();
            return;
        }

        // Populate accounting flags for easier boolean checks later.
        if !node_allow_insert(node, fill, sz) {
            full = true;
        }

        let ncount = n_count(node) as i64;
        if after && (entry.offset == ncount - 1 || entry.offset == -1) {
            at_tail = true;
            if node_allow_insert((*node).next, fill, sz) {
                avail_next = true;
            }
        }

        if !after && (entry.offset == 0 || entry.offset == -ncount) {
            at_head = true;
            if node_allow_insert((*node).prev, fill, sz) {
                avail_prev = true;
            }
        }

        if is_large_element(sz, fill) {
            if is_plain(node) || (at_tail && after) || (at_head && !after) {
                insert_plain_node(h, node, value, after);
            } else {
                decompress_node_for_use(h, node);
                new_node = split_node(h, node, entry.offset, after);
                let entry_node = create_node_with_value(h, CONTAINER_PLAIN, value);
                insert_node(h, node, entry_node, after);
                insert_node(h, entry_node, new_node, after);
                (*h).count += 1;
            }
            // The entry pointer may dangle after the split; the iterator keeps its node.
            it.zi = ptr::null_mut();
            return;
        }

        // Now determine where and how to insert the new element.
        if !full && after {
            decompress_node_for_use(h, node);
            // `zi` is rebased if the leaf is unshared; the closure reads it afterwards.
            let mut zi = entry.zi;
            let zp: *mut *mut u8 = ptr::addr_of_mut!(zi);
            lp_update(h, node, &mut [zp], move |e| {
                lp::lp_insert_string(e, value, *zp, lp::Where::After, ptr::null_mut())
            });
            n_set_count(node, n_count(node) + 1);
            update_sz(node);
            recompress_only(h, node);
        } else if !full && !after {
            decompress_node_for_use(h, node);
            let mut zi = entry.zi;
            let zp: *mut *mut u8 = ptr::addr_of_mut!(zi);
            lp_update(h, node, &mut [zp], move |e| {
                lp::lp_insert_string(e, value, *zp, lp::Where::Before, ptr::null_mut())
            });
            n_set_count(node, n_count(node) + 1);
            update_sz(node);
            recompress_only(h, node);
        } else if full && at_tail && avail_next && after {
            // If we are: at tail, next has free space, and inserting after:
            //   - insert entry at head of next node.
            new_node = (*node).next;
            decompress_node_for_use(h, new_node);
            lp_update(h, new_node, &mut [], |e| lp::lp_prepend(e, value));
            n_set_count(new_node, n_count(new_node) + 1);
            update_sz(new_node);
            recompress_only(h, new_node);
            recompress_only(h, node);
        } else if full && at_head && avail_prev && !after {
            // If we are: at head, previous has free space, and inserting before:
            //   - insert entry at tail of previous node.
            new_node = (*node).prev;
            decompress_node_for_use(h, new_node);
            lp_update(h, new_node, &mut [], |e| lp::lp_append(e, value));
            n_set_count(new_node, n_count(new_node) + 1);
            update_sz(new_node);
            recompress_only(h, new_node);
            recompress_only(h, node);
        } else if full && ((at_tail && !avail_next && after) || (at_head && !avail_prev && !after))
        {
            // If we are: full, and our prev/next has no available space, then:
            //   - create new node and attach to quicklist.
            new_node = create_node(h);
            let e = lpnn(lp::lp_prepend(lpnn(lp::lp_new(0)), value));
            set_new_entry(h, new_node, e);
            n_set_count(new_node, n_count(new_node) + 1);
            update_sz(new_node);
            insert_node(h, node, new_node, after);
        } else if full {
            // else, node is full we need to split it. covers both after and !after cases
            decompress_node_for_use(h, node);
            new_node = split_node(h, node, entry.offset, after);
            if after {
                lp_update(h, new_node, &mut [], |e| lp::lp_prepend(e, value));
            } else {
                lp_update(h, new_node, &mut [], |e| lp::lp_append(e, value));
            }
            n_set_count(new_node, n_count(new_node) + 1);
            update_sz(new_node);
            insert_node(h, node, new_node, after);
            merge_nodes(h, node);
        }

        (*h).count += 1;

        // In any case, we reset iterator to forbid use of iterator after insert.
        reset_iterator(it);
    }
}

/// Port of valkey-9.1.2 quicklist.c:quicklistReplaceEntry.
unsafe fn replace_impl(it: &mut Iter<'_>, entry: &mut EntryRef, data: &[u8]) {
    // port of valkey-9.1.2 quicklist.c:quicklistReplaceEntry
    // SAFETY: `entry` describes a valid entry of a node of `it.h`.
    unsafe {
        let h = it.h;
        let sz = data.len();
        let node = entry.node;
        let fill = (*h).fill as i32;
        let large = is_large_element(sz, fill);

        let mut replaced = false;
        if !is_plain(node) && !large {
            let mut zi = entry.zi;
            let zp: *mut *mut u8 = ptr::addr_of_mut!(zi);
            let ok = lp_update_soft(h, node, &mut [zp], move |e| {
                lp::lp_replace(e, &mut *zp, data)
            });
            entry.zi = zi;
            if ok {
                replaced = true;
                update_sz(node);
                // quicklistNext() and quicklistGetIteratorEntryAtIdx() provide an
                // uncompressed node.
                quicklist_compress(h, node);
            }
        }
        if replaced {
            // done
        } else if is_plain(node) {
            if large {
                release_entry(h, node);
                let e = alloc_bytes_raw(byte_layout(sz));
                set_entry(node, e);
                (*node).sz = sz as u32;
                ptr::copy_nonoverlapping(data.as_ptr(), e, sz);
                acct_add(h, usable(byte_layout(sz)));
                quicklist_compress(h, node);
            } else {
                insert_impl(it, entry, data, true);
                del_node(h, entry.node);
            }
        } else {
            // The node is full or data is a large element.
            let mut split: *mut Node = ptr::null_mut();
            // Prevent compression in __quicklistInsertNode().
            n_set_flag(node, B_DONT_COMPRESS, true);

            // If the entry is not at the tail, split the node at the entry's offset.
            if entry.offset != n_count(node) as i64 - 1 && entry.offset != -1 {
                split = split_node(h, node, entry.offset, true);
            }

            // Create a new node and insert it after the original node. If the original node
            // was split, insert the split node after the new node.
            let mut new_node = create_node_with_value(
                h,
                if large {
                    CONTAINER_PLAIN
                } else {
                    CONTAINER_PACKED
                },
                data,
            );
            insert_node(h, node, new_node, true);
            if !split.is_null() {
                insert_node(h, new_node, split, true);
            }
            (*h).count += 1;

            // Delete the replaced element.
            if n_count(entry.node) == 1 {
                del_node(h, entry.node);
            } else {
                let mut p = lp::lp_seek((*entry.node).entry, -1);
                del_index(h, entry.node, &mut p);
                n_set_flag(entry.node, B_DONT_COMPRESS, false); // Re-enable compression.
                new_node = merge_nodes(h, new_node);
                // We can't know if the current node and its sibling nodes are correctly
                // compressed, and we don't know if they are within the range of compress
                // depth, so we need to use quicklistCompress() for compression, which checks
                // if node is within compress depth before compressing.
                quicklist_compress(h, new_node);
                quicklist_compress(h, (*new_node).prev);
                if !(*new_node).next.is_null() {
                    quicklist_compress(h, (*new_node).next);
                }
            }
        }

        // In any case, we reset iterator to forbid use of iterator after insert.
        // Notice: iter->current has been compressed above.
        reset_iterator(it);
    }
}

// ---------------------------------------------------------------------------------------
// Frozen read API
// ---------------------------------------------------------------------------------------

/// A caller-owned buffer that [`FrozenIter`] and [`NodeView::contents`] decompress into.
#[derive(Default)]
pub struct Scratch {
    buf: Vec<u8>,
}

impl Scratch {
    pub fn new() -> Self {
        Self::default()
    }
}

/// A read-only iterator (ADR-0007 section 3): same traversal as [`Iter`], but it takes
/// `&Quicklist`, never writes to a node, and decompresses a compressed node into the
/// caller's [`Scratch`] once per node visited.
pub struct FrozenIter<'a> {
    h: *const Header,
    current: *mut Node,
    /// Start of the current node's listpack (or plain bytes): in the node, or in `scratch`.
    base: *mut u8,
    zi: *mut u8,
    offset: i64,
    direction: Direction,
    scratch: &'a mut Scratch,
    _m: PhantomData<&'a Quicklist>,
}

impl<'a> FrozenIter<'a> {
    unsafe fn new(
        h: *const Header,
        current: *mut Node,
        offset: i64,
        direction: Direction,
        scratch: &'a mut Scratch,
    ) -> Self {
        FrozenIter {
            h,
            current,
            base: ptr::null_mut(),
            zi: ptr::null_mut(),
            offset,
            direction,
            scratch,
            _m: PhantomData,
        }
    }

    /// The next entry's value, or `None` at the end. Valid until the next call.
    #[allow(clippy::should_implement_trait)] // a lending iterator: the value borrows the iterator
    pub fn next(&mut self) -> Option<Value<'_>> {
        let _ = self.h;
        // SAFETY: the list is borrowed shared for 'a, so no node changes; `base`/`zi` point
        // into a node's entry or into `scratch`, which only this iterator writes.
        unsafe {
            loop {
                let cur = self.current;
                if cur.is_null() {
                    return None;
                }
                let plain = is_plain(cur);
                if self.zi.is_null() {
                    // Enter the node: raw nodes are read where they are, compressed ones are
                    // expanded into the scratch buffer.
                    self.base = if is_lzf(cur) {
                        let sz = (*cur).sz as usize;
                        if self.scratch.buf.len() < sz {
                            self.scratch.buf.resize(sz, 0);
                        }
                        let lzf_ptr = (*cur).entry;
                        let input =
                            std::slice::from_raw_parts(lzf_ptr.add(LZF_HDR), lzf_len(lzf_ptr));
                        match lzf::decompress(input, &mut self.scratch.buf[..sz]) {
                            Ok(n) if n == sz => {}
                            _ => panic!("quicklist: corrupt LZF node"),
                        }
                        self.scratch.buf.as_mut_ptr()
                    } else {
                        (*cur).entry
                    };
                    self.zi = if plain {
                        self.base
                    } else {
                        lp::lp_seek(self.base, self.offset)
                    };
                } else if plain {
                    self.zi = ptr::null_mut();
                } else {
                    match self.direction {
                        Direction::StartHead => {
                            self.zi = lp::lp_next(self.base, self.zi);
                            self.offset += 1;
                        }
                        Direction::StartTail => {
                            self.zi = lp::lp_prev(self.base, self.zi);
                            self.offset -= 1;
                        }
                    }
                }

                if !self.zi.is_null() {
                    if plain {
                        let s = std::slice::from_raw_parts(self.base, (*cur).sz as usize);
                        return Some(Value::Str(s));
                    }
                    return Some(lp::lp_value(self.zi));
                }

                match self.direction {
                    Direction::StartHead => {
                        self.current = (*cur).next;
                        self.offset = 0;
                    }
                    Direction::StartTail => {
                        self.current = (*cur).prev;
                        self.offset = -1;
                    }
                }
                self.zi = ptr::null_mut();
            }
        }
    }
}

/// A read-only view of one node (no decompression).
pub struct NodeView<'a> {
    node: *mut Node,
    _m: PhantomData<&'a Quicklist>,
}

impl NodeView<'_> {
    pub fn container(&self) -> Container {
        // INVARIANT: &self method; read-only (no write to any node, link or counter).
        // SAFETY: the node is live for the view's lifetime.
        if unsafe { is_plain(self.node) } {
            Container::Plain
        } else {
            Container::Packed
        }
    }
    pub fn encoding(&self) -> NodeEncoding {
        // INVARIANT: &self method; read-only (no write to any node, link or counter).
        // SAFETY: as above.
        if unsafe { is_lzf(self.node) } {
            NodeEncoding::Lzf
        } else {
            NodeEncoding::Raw
        }
    }
    /// Number of entries in the node.
    pub fn count(&self) -> usize {
        // INVARIANT: &self method; read-only (no write to any node, link or counter).
        // SAFETY: as above.
        unsafe { n_count(self.node) as usize }
    }
    /// The node's `sz`: uncompressed size in bytes (a freshly replaced packed node can carry
    /// the size of its element until it is next modified; see the module docs).
    pub fn sz(&self) -> usize {
        // INVARIANT: &self method; read-only (no write to any node, link or counter).
        // SAFETY: as above.
        unsafe { (*self.node).sz as usize }
    }
    /// `recompress` / `attempted_compress` / `dont_compress` flags (for tests and DEBUG).
    pub fn flags(&self) -> (bool, bool, bool) {
        // INVARIANT: &self method; read-only (no write to any node, link or counter).
        // SAFETY: as above.
        unsafe {
            (
                n_flag(self.node, B_RECOMPRESS),
                n_flag(self.node, B_ATTEMPTED),
                n_flag(self.node, B_DONT_COMPRESS),
            )
        }
    }
    /// The stored bytes: the listpack (header to EOF) or the plain element for a raw node, the
    /// LZF data (`quicklistGetLzf`) for a compressed one.
    pub fn stored(&self) -> &[u8] {
        // INVARIANT: &self method; read-only (no write to any node, link or counter).
        // SAFETY: a raw packed entry holds `lp_bytes` bytes, a raw plain entry `sz`, a
        // compressed entry `8 + lzf_len`; all live while the list is borrowed.
        unsafe {
            let e = (*self.node).entry;
            if is_lzf(self.node) {
                std::slice::from_raw_parts(e.add(LZF_HDR), lzf_len(e))
            } else if is_plain(self.node) {
                std::slice::from_raw_parts(e, (*self.node).sz as usize)
            } else {
                lp::lp_as_slice(e)
            }
        }
    }
    /// How the node is written to an RDB file (`rdbSaveObject`'s per-node step), shared by the
    /// live list and a [`ViewSpine`] so both produce identical bytes: the node's container and
    /// either its in-memory LZF blob (written as is) or its stored raw bytes (never `sz()`,
    /// which can be stale after a failed in-place replace).
    pub fn save_form(&self) -> (Container, SaveForm<'_>) {
        let form = match self.encoding() {
            NodeEncoding::Lzf => SaveForm::Lzf {
                blob: self.stored(),
                sz: self.sz(),
            },
            NodeEncoding::Raw => SaveForm::Raw(self.stored()),
        };
        (self.container(), form)
    }

    /// The node's uncompressed bytes (listpack or plain element): borrowed from the node when
    /// raw, decompressed into `scratch` when LZF. Never modifies the node.
    pub fn contents<'s>(&'s self, scratch: &'s mut Scratch) -> &'s [u8] {
        if self.encoding() == NodeEncoding::Raw {
            return self.stored();
        }
        let sz = self.sz();
        if scratch.buf.len() < sz {
            scratch.buf.resize(sz, 0);
        }
        match lzf::decompress(self.stored(), &mut scratch.buf[..sz]) {
            Ok(n) if n == sz => {}
            _ => panic!("quicklist: corrupt LZF node"),
        }
        &scratch.buf[..sz]
    }
}

/// Iterator over [`NodeView`]s from head to tail: of a live list (following `next`) or of a
/// [`ViewSpine`] (walking its flat slice; its links are nulled).
pub struct NodeViews<'a> {
    cursor: Cursor,
    _m: PhantomData<&'a Quicklist>,
}

enum Cursor {
    /// A live list: the next node to yield, null at the end.
    Linked(*mut Node),
    /// A spine slice: the next node to yield and the end pointer.
    Slice(*const Node, *const Node),
}

impl<'a> NodeViews<'a> {
    fn linked(first: *mut Node) -> NodeViews<'a> {
        NodeViews {
            cursor: Cursor::Linked(first),
            _m: PhantomData,
        }
    }
    fn slice(nodes: &'a [Node]) -> NodeViews<'a> {
        let r = nodes.as_ptr_range();
        NodeViews {
            cursor: Cursor::Slice(r.start, r.end),
            _m: PhantomData,
        }
    }
}

impl<'a> Iterator for NodeViews<'a> {
    type Item = NodeView<'a>;
    fn next(&mut self) -> Option<NodeView<'a>> {
        let node = match &mut self.cursor {
            Cursor::Linked(n) => {
                let node = *n;
                if node.is_null() {
                    return None;
                }
                // SAFETY: the node is live while the list is borrowed.
                *n = unsafe { (*node).next };
                node
            }
            Cursor::Slice(cur, end) => {
                if *cur == *end {
                    return None;
                }
                let node = *cur as *mut Node;
                // SAFETY: `cur < end` within the slice's allocation.
                *cur = unsafe { cur.add(1) };
                node
            }
        };
        // NodeView only ever reads through `node` (see its methods).
        Some(NodeView {
            node,
            _m: PhantomData,
        })
    }
}

mod view;
pub use view::{
    Orphan, SaveForm, ViewSlot, ViewSpine, new_epoch, orphan_stats, tag_epoch, tag_generation,
    tag_slot, view_tag,
};
use view::{OrphanKind, push_orphan, tag_is_live};

#[cfg(test)]
mod tests;
