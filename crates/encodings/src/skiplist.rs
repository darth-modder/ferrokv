//! Exact port of Valkey 9.1.2's skiplist (`valkey-9.1.2 src/t_zset.c:zsl*`, `valkey-9.1.2 src/server.h:zskiplistNode`)
//! plus `valkey-9.1.2 src/mt19937-64.c:genrand64_int64`, for ADR-0012 (zset).
//!
//! Layout (ADR-0012 §1.3), all in one raw allocation each:
//! ```text
//! Zsl header: ONE zeroed allocation, HDR_LAYOUT = Layout(552, 8)
//!   [0..8)    length: u64 (Valkey `header.length`)
//!   [8..16)   tail: *mut u8 (Valkey `header.tail`)
//!   [16..528) level[32]{forward: *mut u8, span: u64} (Valkey header levels)
//!   [528..536) dict: *mut () (opaque to skiplist.rs; set by keyspace in step 3)
//!   [536..544) nodes_bytes: u64 (Σ usable_size of live nodes; header and dict excluded)
//!   [544..552) view: u64 (0 = unattached, else snapshot epoch E; §5, step 4b)
//! Zsl node: ONE allocation, Layout(32 + 16(h-1) + 1 + sds_req_size(m), 8)
//!   score: f64 | backward: *mut u8 | level[h]{forward, span} | hdr_size: u8 | sds(member, NUL)
//!   level[0].span = height (bits 0..7) | mark (bits 8..63, Fable Q2(a))
//! ```
//!
//! Deviations from C (all byte-layout compatible):
//! * Bits 8..63 of a node's `level[0].span` carry the snapshot capture epoch instead of
//!   always holding the height's high bits (zero in C). Only [`node_height`] and
//!   [`node_mark`] may read a node's word; [`Zsl::height`] / `zsl_set_height` own the
//!   header word. Enforced by `scripts/check_zsl_span0.sh` (Q2(b)).
//! * The mark bits have no effect on ordering: every span-0 read masks them, and the
//!   level-0 skip in set/incr/decr is kept (Q2(c)-(f)).
//! * `delete_range_by_{score,lex,rank}` take a `remove: &mut dyn FnMut(&[u8])` closure
//!   instead of a `hashtable *`: step 1 has no dict type (Opus H3). Per-node order is
//!   C's: `delete_node`, then `remove(member)`, then `free_node`.
//! * `zslIsInLexRange` checks for null before reading the element (C computes an element
//!   pointer from a possibly-null node, which is UB; same observable behavior).
//! * `zslNthInRange` uses `wrapping_*` for the rank arithmetic (C is built with `-fwrapv`).
//! * Allocation goes through `alloc-acct` (size-class aware) instead of `zmalloc`,
//!   following `entry.rs` (`request_size`/`adopt_real_size`).
//! * Overflow ranks are `u32`: the C `zslDeleteRangeByRank` takes `unsigned int`, so the
//!   truncation happens at the caller's cast, exactly as in C.
//!
//! # Contract shared by every function
//! * A [`Zsl`] was returned by [`Zsl::create`] and has not been freed. A [`NodePtr`] was
//!   returned for this `Zsl` and its node is still linked, unless the function says it
//!   may be unlinked (`free_node`, `zsl_node_dealloc`, `aggregate_score_unlinked` take
//!   unlinked nodes).
//! * Member slices from [`Zsl::node_ref`] / [`Zsl::member_of`] must not outlive the node,
//!   and member bytes are never written.
//! * `update[i]` arrays come from the matching search on the same `Zsl` with no mutation
//!   in between.
//!
//! # Aliasing contract (M3)
//! * No `&ZslNode` or `&mut ZslNode` is ever created. All node access is raw `ptr::read`
//!   / `addr_of!` / `addr_of_mut!`.
//! * The only reference into a node is the `&[u8]` member slice, whose bytes are never
//!   written. Mark writes (touch, step, reclaim) are raw `addr_of_mut!` stores to
//!   `level[0].span`, a byte range disjoint from the member.
#![allow(clippy::missing_safety_doc)]

use super::entry::{sds_hdr_size, sds_len, sds_req_size, sds_req_type};
use super::fpconv::{LexBound, ScoreRange};
use std::alloc::{self, Layout};
use std::ptr;
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::{SystemTime, UNIX_EPOCH};

// ---------------------------------------------------------------------------------------
// Constants (ports of server.h + t_zset.c)
// ---------------------------------------------------------------------------------------

/// Port of `valkey-9.1.2 src/server.h:ZSKIPLIST_MAXLEVEL`.
pub const ZSKIPLIST_MAXLEVEL: u32 = 32;
/// Port of `valkey-9.1.2 src/server.h:ZSKIPLIST_MAX_SEARCH` (t_zset.c).
pub const ZSKIPLIST_MAX_SEARCH: i64 = 10;

/// `HDR_LAYOUT` of ADR-0012 §1.3: `Layout(552, 8)` — 528 B of Valkey header plus
/// `dict`, `nodes_bytes` and `view`.
pub const HDR_LAYOUT: Layout = match Layout::from_size_align(552, 8) {
    Ok(l) => l,
    Err(_) => panic!("HDR_LAYOUT"),
};

const HDR_LEN_OFF: usize = 0;
const HDR_TAIL_OFF: usize = 8;
const HDR_LEVEL_OFF: usize = 16;
/// Offset of the opaque `dict` field (ADR-0012 §1.3).
pub const HDR_DICT_OFF: usize = 528;
const HDR_NODES_OFF: usize = 536;
const HDR_VIEW_OFF: usize = 544;
/// Level entry stride: `{forward: *mut u8, span: u64}` (port of `valkey-9.1.2 src/server.h:zskiplistLevel`).
const LEVEL_STRIDE: usize = 16;

const NODE_SCORE_OFF: usize = 0;
const NODE_BACKWARD_OFF: usize = 8;
const NODE_LEVEL_OFF: usize = 16;

/// Compile-time layout check: every header field lies inside the request
/// (ADR-0012 §1.3, `header_fields_in_request` RED).
const _: () = {
    assert!(HDR_LEN_OFF + 8 <= 552);
    assert!(HDR_TAIL_OFF + 8 <= 552);
    assert!(HDR_LEVEL_OFF + 32 * LEVEL_STRIDE == 528);
    assert!(HDR_DICT_OFF + 8 <= 552);
    assert!(HDR_NODES_OFF + 8 <= 552);
    assert!(HDR_VIEW_OFF + 8 <= 552);
};

// ---------------------------------------------------------------------------------------
// MT19937-64 (port of valkey-9.1.2 src/mt19937-64.c:genrand64_int64 plus its init)
// ---------------------------------------------------------------------------------------

/// Port of valkey-9.1.2 src/mt19937-64.c:init_genrand64 state (`mt[NN]`, `mti`).
#[derive(Clone)]
struct Mt19937 {
    mt: [u64; 312],
    mti: usize,
}

impl Mt19937 {
    // port of valkey-9.1.2 src/mt19937-64.c:init_genrand64
    fn init_genrand64(seed: u64) -> Mt19937 {
        let mut mt = [0u64; 312];
        mt[0] = seed;
        for mti in 1..312 {
            mt[mti] = 6364136223846793005u64
                .wrapping_mul(mt[mti - 1] ^ (mt[mti - 1] >> 62))
                .wrapping_add(mti as u64);
        }
        Mt19937 { mt, mti: 312 }
    }

    // port of valkey-9.1.2 src/mt19937-64.c:genrand64_int64
    fn genrand64_int64(&mut self) -> u64 {
        const MATRIX_A: u64 = 0xB5026F5AA96619E9;
        const UM: u64 = 0xFFFF_FFFF_8000_0000;
        const LM: u64 = 0x7FFF_FFFF;
        const MAG01: [u64; 2] = [0, MATRIX_A];

        if self.mti >= 312 {
            // `mti == NN+1` (uninitialized): default seed 5489.
            if self.mti == 313 {
                *self = Mt19937::init_genrand64(5489);
            }
            for i in 0..312 - 156 {
                let x = (self.mt[i] & UM) | (self.mt[i + 1] & LM);
                self.mt[i] = self.mt[i + 156] ^ (x >> 1) ^ MAG01[(x & 1) as usize];
            }
            for i in 312 - 156..312 - 1 {
                let x = (self.mt[i] & UM) | (self.mt[i + 1] & LM);
                self.mt[i] = self.mt[i - 156] ^ (x >> 1) ^ MAG01[(x & 1) as usize];
            }
            let x = (self.mt[311] & UM) | (self.mt[0] & LM);
            self.mt[311] = self.mt[155] ^ (x >> 1) ^ MAG01[(x & 1) as usize];
            self.mti = 0;
        }

        let mut x = self.mt[self.mti];
        self.mti += 1;

        x ^= (x >> 29) & 0x5555_5555_5555_5555;
        x ^= (x << 17) & 0x71D6_7FFF_EDA6_0000;
        x ^= (x << 37) & 0xFFF7_EEE0_0000_0000;
        x ^= x >> 43;
        x
    }
}

// port of valkey-9.1.2 src/t_zset.c:zslRandomLevel (`rand == 0 ? 32 : clzll(rand)/2 + 1`)
fn level_for_rand(rand: u64) -> u32 {
    if rand == 0 {
        return ZSKIPLIST_MAXLEVEL;
    }
    rand.leading_zeros() / 2 + 1
}

/// Oracle seam: draw `n` MT19937-64 outputs from `seed` (C-parity harness).
#[cfg(any(test, feature = "oracle-seams"))]
pub fn mt_stream(seed: u64, n: usize) -> Vec<u64> {
    let mut r = Mt19937::init_genrand64(seed);
    (0..n).map(|_| r.genrand64_int64()).collect()
}

/// Oracle seam: set a node's mark (Q2(c) random-mark differential).
#[cfg(any(test, feature = "oracle-seams"))]
pub fn test_set_mark(x: NodePtr, m: u64) {
    set_mark(x, m);
}

// Seeding like server.c (`init_genrand64(((long long)tv.tv_sec * 1000000 +
// tv.tv_usec) ^ getpid())`): wall-clock microseconds xored with the pid, plus a
// process-wide counter so two headers created in the same microsecond differ.
// This seeds the process-global MT stream once (see GLOBAL_MT); per-process, not
// per-Zsl, exactly like Valkey's single `genrand64_int64` stream.
static SEED_SEQ: AtomicU64 = AtomicU64::new(0x243F_6A88_85A3_08D3);

fn fresh_seed() -> u64 {
    let ctr = SEED_SEQ.fetch_add(0x9E37_79B9_7F4A_7C15, Ordering::Relaxed);
    #[cfg(miri)]
    {
        // Miri has no clock/pid: the counter alone seeds deterministically.
        let _ = SystemTime::now;
        let _ = UNIX_EPOCH;
        0x853C_49E6_748F_EA9B ^ ctr
    }
    #[cfg(not(miri))]
    {
        let micros = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_micros() as u64)
            .unwrap_or(0x853C_49E6_748F_EA9B);
        micros ^ (std::process::id() as u64).wrapping_mul(0xBF58_476D_1CE4_E5B9) ^ ctr
    }
}

/// The process-global MT19937-64 stream (port of Valkey's design:
/// valkey-9.1.2 src/server.c calls valkey-9.1.2 src/mt19937-64.c:init_genrand64
/// once and every `zslRandomLevel` draws from it, so interleaved zsls share a
/// single height sequence). A `Mutex` suffices: level draws are rare (one per
/// insert) and never nested inside another draw.
static GLOBAL_MT: OnceLock<Mutex<Mt19937>> = OnceLock::new();

fn global_mt() -> &'static Mutex<Mt19937> {
    GLOBAL_MT.get_or_init(|| Mutex::new(Mt19937::init_genrand64(fresh_seed())))
}

/// Oracle seam: reseed the process-global stream (mirrors `zsl_oracle_seed` on the
/// C side, which reseeds Valkey's global generator). Direct global reseeds only:
/// [`Zsl::create_seeded`] installs a per-`Zsl` stream instead, so parallel tests
/// never perturb each other through this global.
#[cfg(any(test, feature = "oracle-seams"))]
pub fn zsl_seed_global(seed: u64) {
    *global_mt().lock().unwrap() = Mt19937::init_genrand64(seed);
}

// ---------------------------------------------------------------------------------------
// Allocation (mirrors entry.rs lp_malloc/adopt_real_size, align 8)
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

// SAFETY: fresh request of `sz` bytes; returns a live block or diverges.
unsafe fn zsl_malloc(sz: usize) -> *mut u8 {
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

// Usable size of a live block (`zmalloc_usable_size`).
// SAFETY: `p` is a live block of this module; `requested` is the size it was asked for.
// port of valkey-9.1.2 src/zmalloc.c:zmalloc_usable (query the block's usable size)
unsafe fn zsl_usable_size(p: *mut u8, requested: usize) -> usize {
    // SAFETY: live block of this module (caller contract).
    unsafe { alloc_acct::block_usable_size(p, requested) }
}

// SAFETY: `p` is a live block from `zsl_malloc` whose usable size is `usable`.
unsafe fn zsl_free_block(p: *mut u8, usable: usize) {
    // SAFETY: live block of this module with layout size `usable`.
    unsafe { alloc::dealloc(p, layout(usable)) };
}

// ---------------------------------------------------------------------------------------
// Raw field access (no &ZslNode / &mut ZslNode is ever created: M3)
// ---------------------------------------------------------------------------------------

// Offset of level[l].span from a node or header base (both put levels at 16).
fn span_off(lvl: usize) -> usize {
    NODE_LEVEL_OFF + lvl * LEVEL_STRIDE + 8
}

// Offset of level[l].forward.
fn fwd_off(lvl: usize) -> usize {
    NODE_LEVEL_OFF + lvl * LEVEL_STRIDE
}

// The only span0 touch points (Q2(b)): raw word access, used solely by the six
// accessors below. `scripts/check_zsl_span0.sh` enforces this.
// SAFETY: `base` is a live header or node; offset 24 is an aligned u64 in both.
unsafe fn read_span0(base: *const u8) -> u64 {
    // SAFETY: caller guarantees a live header/node; the word is aligned.
    unsafe { ptr::read(base.add(span_off(0)) as *const u64) }
}

// SAFETY: `base` is a live header or node; offset 24 is an aligned u64 in both.
unsafe fn write_span0(base: *mut u8, v: u64) {
    // SAFETY: caller guarantees a live header/node; the word is aligned.
    unsafe { ptr::write(base.add(span_off(0)) as *mut u64, v) };
}

/// Port of `valkey-9.1.2 src/t_zset.c:zslGetNodeHeight` + the epoch deviation (Q2): the height is bits
/// 0..7 of the node's `level[0].span`.
pub fn node_height(x: NodePtr) -> u32 {
    // SAFETY: `x` is a live node (function contract).
    let h = unsafe { read_span0(x.0) } & 0xFF;
    debug_assert!((1..=32).contains(&h));
    h as u32
}

/// Port of valkey-9.1.2 src/t_zset.c:zslGetNodeHeight with the Q2(a) mark deviation:
/// the capture epoch is bits 8..63 of `level[0].span` (zero in C).
pub fn node_mark(x: NodePtr) -> u64 {
    // SAFETY: `x` is a live node (function contract).
    unsafe { read_span0(x.0) >> 8 }
}

// Port of valkey-9.1.2 src/t_zset.c:zslSetNodeHeight. Called only in `create_node` (checked by
// `scripts/check_zsl_span0.sh`).
fn set_height(x: NodePtr, h: u32) {
    debug_assert!((1..=32).contains(&h));
    // SAFETY: `x` is a fresh node owned by `create_node`.
    unsafe { write_span0(x.0, h as u64) };
}

// Mark writer (Q2(a)). Called only by `create_node` (birth mark), `touch`,
// `clone_step` and (step 4b) reclaim — checked by `scripts/check_zsl_span0.sh`.
fn set_mark(x: NodePtr, m: u64) {
    // SAFETY: `x` is a live node; span0 is disjoint from the member bytes (M3).
    unsafe { write_span0(x.0, (m << 8) | (node_height(x) as u64)) };
}

// Header height accessors (allowlisted separately: the header word carries no epoch).
// SAFETY: `hdr` is a live header; offset 24 is an aligned u64.
unsafe fn zsl_set_height(hdr: *mut u8, h: u32) {
    debug_assert!((1..=32).contains(&h));
    // SAFETY: caller guarantees a live header.
    unsafe { write_span0(hdr, h as u64) };
}

// SAFETY: `p` is a live header or node; the read stays inside its allocation.
unsafe fn read_u64(p: *const u8, off: usize) -> u64 {
    // SAFETY: caller guarantees the word is live and aligned.
    unsafe { ptr::read(p.add(off) as *const u64) }
}

// SAFETY: `p` is a live header or node; the write stays inside its allocation.
unsafe fn write_u64(p: *mut u8, off: usize, v: u64) {
    // SAFETY: caller guarantees the word is live and aligned.
    unsafe { ptr::write(p.add(off) as *mut u64, v) };
}

// SAFETY: `p` is a live header or node holding a pointer at `off`.
unsafe fn read_ptr(p: *const u8, off: usize) -> *mut u8 {
    // SAFETY: caller guarantees the word is live and aligned.
    unsafe { ptr::read(p.add(off) as *const *mut u8) }
}

// SAFETY: `p` is a live header or node holding a pointer at `off`.
unsafe fn write_ptr(p: *mut u8, off: usize, v: *mut u8) {
    // SAFETY: caller guarantees the word is live and aligned.
    unsafe { ptr::write(p.add(off) as *mut *mut u8, v) };
}

// SAFETY: `p` is a live header or node holding an f64 at `off`.
unsafe fn read_f64(p: *const u8, off: usize) -> f64 {
    // SAFETY: caller guarantees the word is live and aligned.
    unsafe { ptr::read(p.add(off) as *const f64) }
}

// SAFETY: `p` is a live header or node holding an f64 at `off`.
unsafe fn write_f64(p: *mut u8, off: usize, v: f64) {
    // SAFETY: caller guarantees the word is live and aligned.
    unsafe { ptr::write(p.add(off) as *mut f64, v) };
}

// Port of valkey-9.1.2 src/t_zset.c:zslGetNodeSpanAtLevel (level 0 holds the height, so the span is
// `forward ? 1 : 0`; mark bits are masked via node_height discipline — callers use
// this, never the raw word).
fn span_at(base: *const u8, lvl: usize) -> u64 {
    if lvl == 0 {
        // SAFETY: `base` is a live header/node (caller contract).
        return if unsafe { read_ptr(base, fwd_off(0)) }.is_null() {
            0
        } else {
            1
        };
    }
    // SAFETY: `base` is a live header/node (caller contract).
    unsafe { read_u64(base, span_off(lvl)) }
}

// Port of valkey-9.1.2 src/t_zset.c:zslSetNodeSpanAtLevel (skips level 0, which holds the height).
fn set_span(base: *mut u8, lvl: usize, v: u64) {
    if lvl == 0 {
        return;
    }
    // SAFETY: `base` is a live header/node (caller contract).
    unsafe { write_u64(base, span_off(lvl), v) };
}

// Port of valkey-9.1.2 src/t_zset.c:zslIncrNodeSpanAtLevel (skips level 0).
fn incr_span(base: *mut u8, lvl: usize, v: u64) {
    if lvl == 0 {
        return;
    }
    // SAFETY: `base` is a live header/node (caller contract).
    unsafe {
        write_u64(
            base,
            span_off(lvl),
            read_u64(base, span_off(lvl)).wrapping_add(v),
        );
    }
}

// Port of valkey-9.1.2 src/t_zset.c:zslDecrNodeSpanAtLevel (skips level 0).
fn decr_span(base: *mut u8, lvl: usize, v: u64) {
    if lvl == 0 {
        return;
    }
    // SAFETY: `base` is a live header/node (caller contract).
    unsafe {
        write_u64(
            base,
            span_off(lvl),
            read_u64(base, span_off(lvl)).wrapping_sub(v),
        );
    }
}

// Port of valkey-9.1.2 src/t_zset.c:zslGetNodeAllocSize (node bytes excluding the element).
fn node_alloc_size(h: u32) -> usize {
    32 + 16 * (h as usize - 1)
}

// Port of sdsReqType/sdsReqSize use in valkey-9.1.2 src/t_zset.c:zslCreateNode (empty member → type 5).
fn node_req_size(h: u32, mlen: usize) -> usize {
    node_alloc_size(h) + 1 + sds_req_size(mlen, sds_req_type(mlen))
}

// Map the stored sds header-size byte back to the sds type.
fn sds_type_of_hdr(hdr: u8) -> i32 {
    match hdr as usize {
        1 => super::entry::SDS_TYPE_5,
        3 => super::entry::SDS_TYPE_8,
        5 => super::entry::SDS_TYPE_16,
        9 => super::entry::SDS_TYPE_32,
        17 => super::entry::SDS_TYPE_64,
        _ => panic!("bad zsl sds hdr size {hdr}"),
    }
}

// Write a fresh sds header + bytes + NUL at `buf` (port of valkey-9.1.2 src/sds.c:sdswrite, alignment-safe).
// SAFETY: `buf` points to `sds_req_size(bytes.len(), typ)` writable bytes.
unsafe fn sds_write_at(buf: *mut u8, typ: i32, bytes: &[u8]) {
    let hdrlen = sds_hdr_size(typ);
    // SAFETY: header writes stay inside the buffer (caller contract).
    unsafe {
        match typ {
            super::entry::SDS_TYPE_5 => {
                *buf.add(0) = (typ as u8) | ((bytes.len() as u8) << 3);
            }
            super::entry::SDS_TYPE_8 => {
                *buf.add(0) = bytes.len() as u8;
                *buf.add(1) = bytes.len() as u8;
                *buf.add(2) = typ as u8;
            }
            super::entry::SDS_TYPE_16 => {
                (buf as *mut u16).write_unaligned(bytes.len() as u16);
                (buf.add(2) as *mut u16).write_unaligned(bytes.len() as u16);
                *buf.add(4) = typ as u8;
            }
            super::entry::SDS_TYPE_32 => {
                (buf as *mut u32).write_unaligned(bytes.len() as u32);
                (buf.add(4) as *mut u32).write_unaligned(bytes.len() as u32);
                *buf.add(8) = typ as u8;
            }
            super::entry::SDS_TYPE_64 => {
                (buf as *mut u64).write_unaligned(bytes.len() as u64);
                (buf.add(8) as *mut u64).write_unaligned(bytes.len() as u64);
                *buf.add(16) = typ as u8;
            }
            _ => panic!("bad zsl sds type {typ}"),
        }
        if !bytes.is_empty() {
            ptr::copy_nonoverlapping(bytes.as_ptr(), buf.add(hdrlen), bytes.len());
        }
        *buf.add(hdrlen + bytes.len()) = 0;
    }
}

// ---------------------------------------------------------------------------------------
// Public handles
// ---------------------------------------------------------------------------------------

/// Pointer to a live skiplist node. `Copy` but `!Send` (ADR-0012 §1.3).
#[derive(Clone, Copy)]
pub struct NodePtr(*mut u8, std::marker::PhantomData<Rc<()>>);

impl NodePtr {
    fn new(p: *mut u8) -> NodePtr {
        NodePtr(p, std::marker::PhantomData)
    }
}

impl PartialEq for NodePtr {
    fn eq(&self, other: &NodePtr) -> bool {
        self.0 == other.0
    }
}
impl Eq for NodePtr {}
impl std::hash::Hash for NodePtr {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.0.hash(state);
    }
}
impl std::fmt::Debug for NodePtr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "NodePtr({:p})", self.0)
    }
}

/// A read view of a live node (port of valkey-9.1.2 src/t_zset.c:zslGetNodeElement
/// plus the link reads).
pub struct NodeRef<'a> {
    pub score: f64,
    pub member: &'a [u8],
    pub next: Option<NodePtr>,
    pub prev: Option<NodePtr>,
}

/// Lexicographic range over members (port of `valkey-9.1.2 src/t_zset.c:zlexrangespec`, with the
/// `shared.minstring`/`shared.maxstring` sentinels as [`LexBound::NegInf`]/[`LexBound::PosInf`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LexRange<'a> {
    pub min: LexBound<'a>,
    pub max: LexBound<'a>,
    pub minex: bool,
    pub maxex: bool,
}

/// The skiplist value: one zeroed header allocation (ADR-0012 §1.3).
/// Heights draw from the process-global MT stream, matching Valkey's single
/// global generator. Test/oracle-seam builds add a per-`Zsl` stream instead
/// (see [`Zsl::create_seeded`]): parallel `cargo test` threads must not share
/// one reseedable stream.
pub struct Zsl {
    hdr: *mut u8,
    /// Test/oracle-seam only: per-`Zsl` MT19937-64 stream set by
    /// [`Zsl::create_seeded`]. `None` (including every production `Zsl`) draws
    /// from the process-global stream, exactly like Valkey. Boxed (H2): the
    /// state is 2.5 KB and `Zsl` must stay one pointer wide.
    #[cfg(any(test, feature = "oracle-seams"))]
    local_mt: Option<Box<Mutex<Mt19937>>>,
}

/// Production pin: without the test/oracle-seam stream field, `Zsl`
/// is exactly one header pointer (Valkey keeps no RNG state in zskiplist).
#[cfg(not(any(test, feature = "oracle-seams")))]
const _: () = {
    assert!(std::mem::size_of::<Zsl>() == std::mem::size_of::<*mut u8>());
};

/// Write access to a [`Zsl`]. All node/header writers take `&mut ZslMut` (the §5.3
/// funnel; `scripts/check_zsl_span0.py` enforces it).
pub struct ZslMut<'a> {
    zsl: &'a mut Zsl,
}

impl<'a> std::ops::Deref for ZslMut<'a> {
    type Target = Zsl;
    fn deref(&self) -> &Zsl {
        self.zsl
    }
}

// Test-only phase log for the `range_delete_calls_remove_between_unlink_and_free`
// RED: the three delete_range methods log Unlinked/Remove/Freed per member so the
// test can assert C's per-node order (delete_node, then remove, then free_node).
// Production code is untouched (all items are cfg(test)).
#[cfg(test)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Phase {
    Unlinked(Vec<u8>),
    Remove(Vec<u8>),
    Freed(Vec<u8>),
}

#[cfg(test)]
thread_local! {
    static PHASE_LOG: std::cell::RefCell<Vec<Phase>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

#[cfg(test)]
pub(crate) fn take_phases() -> Vec<Phase> {
    PHASE_LOG.with(|l| std::mem::take(&mut *l.borrow_mut()))
}

#[cfg(test)]
fn log_phase(p: Phase) {
    PHASE_LOG.with(|l| l.borrow_mut().push(p));
}

impl<'a> ZslMut<'a> {
    /// Mint write access. `unsafe`: the caller upholds the funnel rule (no `Db` call
    /// may interleave while a `ZslMut` is live; step 4b). Test/oracle-seam only in step 1.
    #[cfg(any(test, feature = "oracle-seams"))]
    pub unsafe fn mint(zsl: &'a mut Zsl) -> ZslMut<'a> {
        ZslMut { zsl }
    }
}

// port of valkey-9.1.2 src/sds.c:sdscmp (memcmp over the shorter length; shorter first)
pub fn sdscmp(a: &[u8], b: &[u8]) -> std::cmp::Ordering {
    let min = a.len().min(b.len());
    match a[..min].cmp(&b[..min]) {
        std::cmp::Ordering::Equal => a.len().cmp(&b.len()),
        o => o,
    }
}

fn lex_bound_cmp(a: LexBound<'_>, b: LexBound<'_>) -> std::cmp::Ordering {
    use std::cmp::Ordering::*;
    // port of valkey-9.1.2 src/t_zset.c:sdscmplex (sentinels order below/above every member)
    match (a, b) {
        (LexBound::NegInf, LexBound::NegInf) | (LexBound::PosInf, LexBound::PosInf) => Equal,
        (LexBound::NegInf, _) | (_, LexBound::PosInf) => Less,
        (LexBound::PosInf, _) | (_, LexBound::NegInf) => Greater,
        (LexBound::Member(x), LexBound::Member(y)) => sdscmp(x, y),
    }
}

// port of valkey-9.1.2 src/t_zset.c:zslLexValueGteMin
fn lex_gte_min(value: &[u8], range: &LexRange<'_>) -> bool {
    let c = lex_bound_cmp(LexBound::Member(value), range.min);
    if range.minex {
        c == std::cmp::Ordering::Greater
    } else {
        c != std::cmp::Ordering::Less
    }
}

// port of valkey-9.1.2 src/t_zset.c:zslLexValueLteMax
fn lex_lte_max(value: &[u8], range: &LexRange<'_>) -> bool {
    let c = lex_bound_cmp(LexBound::Member(value), range.max);
    if range.maxex {
        c == std::cmp::Ordering::Less
    } else {
        c != std::cmp::Ordering::Greater
    }
}

// port of valkey-9.1.2 src/t_zset.c:zslValueGteMin
fn value_gte_min(value: f64, range: &ScoreRange) -> bool {
    if range.minex {
        value > range.min
    } else {
        value >= range.min
    }
}

// port of valkey-9.1.2 src/t_zset.c:zslValueLteMax
fn value_lte_max(value: f64, range: &ScoreRange) -> bool {
    if range.maxex {
        value < range.max
    } else {
        value <= range.max
    }
}

// Compare a node against (score, member) (port of valkey-9.1.2 src/t_zset.c:zslCompareNodes, pointer
// fast-path excluded: members are unique so (score, member) identifies the node).
// SAFETY: `node` is a live node of this zsl.
unsafe fn cmp_node(node: *mut u8, score: f64, member: &[u8]) -> std::cmp::Ordering {
    // SAFETY: live node (caller contract); raw reads only (M3).
    unsafe {
        let ns = read_f64(node, NODE_SCORE_OFF);
        if ns > score {
            return std::cmp::Ordering::Greater;
        }
        if ns < score {
            return std::cmp::Ordering::Less;
        }
        let h = node_height(NodePtr::new(node));
        debug_assert!((1..=32).contains(&h));
        let base = node.add(node_alloc_size(h));
        let hdr = ptr::read(base);
        let typ = sds_type_of_hdr(hdr);
        let s = base.add(1 + sds_hdr_size(typ));
        let len = sds_len(s);
        let nm = std::slice::from_raw_parts(s, len);
        sdscmp(nm, member)
    }
}

// The element pointer of a node (port of valkey-9.1.2 src/t_zset.c:zslGetNodeElement):
// `node + zslGetNodeAllocSize(h) + 1 + hdr`.
// SAFETY: `node` is a live node of this zsl.
unsafe fn entry_get_key(node: *mut u8) -> *const u8 {
    // SAFETY: live node (caller contract).
    unsafe {
        let h = node_height(NodePtr::new(node));
        debug_assert!((1..=32).contains(&h));
        let base = node.add(node_alloc_size(h));
        let hdr = ptr::read(base);
        let typ = sds_type_of_hdr(hdr);
        base.add(1 + sds_hdr_size(typ))
    }
}

// SAFETY: `node` is a live node of this zsl.
unsafe fn node_member_len(node: *mut u8) -> usize {
    // SAFETY: live node (caller contract); `sds_len` reads bytes only (M3).
    unsafe { sds_len(entry_get_key(node)) }
}

// Rebuild a node's allocation request size from the node itself (for dealloc).
// SAFETY: `node` is a live node created by `create_node`.
unsafe fn node_req_size_of(node: *mut u8) -> usize {
    // SAFETY: live node (caller contract).
    unsafe {
        let h = node_height(NodePtr::new(node));
        debug_assert!((1..=32).contains(&h));
        let mlen = node_member_len(node);
        node_req_size(h, mlen)
    }
}

impl Zsl {
    /// Port of `valkey-9.1.2 src/t_zset.c:zslCreate`: the zeroed header, height 1.
    /// The global MT stream is initialized on first use (server.c seeding rule).
    pub fn create() -> Zsl {
        let _ = global_mt();
        Self::alloc_header()
    }

    /// Same as [`Zsl::create`] with an explicit RNG seed (deterministic tests + the
    /// oracle parity harness, which seeds both sides identically). Test/oracle-seam
    /// only: the seed installs a per-`Zsl` stream, so parallel tests never perturb
    /// each other through the process-global stream (production keeps the single
    /// global stream; [`zsl_seed_global`] remains for direct global reseeds).
    #[cfg(any(test, feature = "oracle-seams"))]
    pub fn create_seeded(seed: u64) -> Zsl {
        let mut z = Self::alloc_header();
        z.local_mt = Some(Box::new(Mutex::new(Mt19937::init_genrand64(seed))));
        z
    }

    fn alloc_header() -> Zsl {
        // SAFETY: fresh request; checked for null below.
        let hdr = unsafe { zsl_malloc(552) };
        if hdr.is_null() {
            alloc::handle_alloc_error(layout(request_size(552)));
        }
        // SAFETY: fresh block of 552 bytes, 8-aligned.
        unsafe {
            ptr::write_bytes(hdr, 0, 552);
            zsl_set_height(hdr, 1);
        }
        Zsl {
            hdr,
            #[cfg(any(test, feature = "oracle-seams"))]
            local_mt: None,
        }
    }

    /// Port of `valkey-9.1.2 src/t_zset.c:zslGetLength`.
    pub fn len(&self) -> u64 {
        // SAFETY: live header (contract).
        unsafe { read_u64(self.hdr, HDR_LEN_OFF) }
    }

    /// Oracle seam: span of `x` at `lvl` (follows the level-0 rule for lvl 0).
    #[cfg(any(test, feature = "oracle-seams"))]
    pub fn debug_span_at(&self, x: NodePtr, lvl: usize) -> u64 {
        span_at(x.0, lvl)
    }

    /// Whether the zsl holds no element.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Port of `valkey-9.1.2 src/t_zset.c:zslGetHeight` (header word: no epoch mask).
    pub fn height(&self) -> u32 {
        // SAFETY: live header (contract).
        let h = unsafe { read_span0(self.hdr) as u32 };
        debug_assert!((1..=32).contains(&h));
        h
    }

    /// `nodes_bytes` of ADR-0012 §1.3 (Σ usable_size of live nodes).
    pub fn nodes_bytes(&self) -> u64 {
        // SAFETY: live header (contract).
        unsafe { read_u64(self.hdr, HDR_NODES_OFF) }
    }

    /// The `view` epoch of ADR-0012 §1.3 (0 = unattached).
    pub fn view(&self) -> u64 {
        // SAFETY: live header (contract).
        unsafe { read_u64(self.hdr, HDR_VIEW_OFF) }
    }

    /// The opaque `dict` header field (step 3 keyspace state; never touched here).
    pub fn dict(&self) -> *mut () {
        // SAFETY: live header (contract).
        unsafe { read_ptr(self.hdr, HDR_DICT_OFF) as *mut () }
    }

    #[cfg(any(test, feature = "oracle-seams"))]
    fn set_dict(&mut self, d: *mut ()) {
        // Step-3 keyspace seam (only reachable via the cfg-gated `ZslMut::set_dict`).
        // SAFETY: live header (contract).
        unsafe { write_ptr(self.hdr, HDR_DICT_OFF, d as *mut u8) };
    }

    fn add_nodes_bytes(&mut self, n: u64) {
        // SAFETY: live header (contract).
        unsafe {
            write_u64(
                self.hdr,
                HDR_NODES_OFF,
                read_u64(self.hdr, HDR_NODES_OFF).wrapping_add(n),
            );
        }
    }

    fn sub_nodes_bytes(&mut self, n: u64) {
        // SAFETY: live header (contract).
        unsafe {
            write_u64(
                self.hdr,
                HDR_NODES_OFF,
                read_u64(self.hdr, HDR_NODES_OFF).wrapping_sub(n),
            );
        }
    }

    /// Port of `valkey-9.1.2 src/t_zset.c:zslRandomLevel`, drawn from the process-global
    /// MT19937-64 stream (one generator per process, as in Valkey). Test/oracle-seam
    /// `Zsl`s built by [`Zsl::create_seeded`] draw from their own stream instead.
    pub fn random_level(&self) -> u32 {
        #[cfg(any(test, feature = "oracle-seams"))]
        if let Some(mt) = self.local_mt.as_ref() {
            return level_for_rand(mt.lock().unwrap().genrand64_int64());
        }
        level_for_rand(global_mt().lock().unwrap().genrand64_int64())
    }

    /// Port of `valkey-9.1.2 src/t_zset.c:zslCreateNode`: allocates, sets height, birth mark `view`.
    /// Crate-only (H1): `h` outside 1..=32 would underflow the level count and
    /// overflow the heap in release, so the range is an always-on assert.
    pub(crate) fn create_node(&mut self, h: u32, score: f64, member: &[u8]) -> NodePtr {
        assert!((1..=32).contains(&h), "zsl node height {h} out of range");
        let req = node_req_size(h, member.len());
        // SAFETY: fresh request; checked for null below.
        let node = unsafe { zsl_malloc(req) };
        if node.is_null() {
            alloc::handle_alloc_error(layout(request_size(req)));
        }
        let typ = sds_req_type(member.len());
        // SAFETY: fresh block of `req` bytes: score, backward, levels, sds.
        unsafe {
            write_f64(node, NODE_SCORE_OFF, score);
            write_ptr(node, NODE_BACKWARD_OFF, ptr::null_mut());
            ptr::write_bytes(
                node.add(NODE_LEVEL_OFF),
                0,
                node_alloc_size(h) - NODE_LEVEL_OFF,
            );
            let sds_off = node_alloc_size(h) + 1;
            *node.add(node_alloc_size(h)) = sds_hdr_size(typ) as u8;
            sds_write_at(node.add(sds_off), typ, member);
        }
        let x = NodePtr::new(node);
        set_height(x, h);
        set_mark(x, self.view());
        // SAFETY: fresh block from `zsl_malloc`.
        let usable = unsafe { zsl_usable_size(node, req) };
        self.add_nodes_bytes(usable as u64);
        x
    }

    /// Read view of a live node.
    pub fn node_ref(&self, x: NodePtr) -> NodeRef<'_> {
        // SAFETY: `x` is a live node (contract); raw reads + a member slice (M3).
        unsafe {
            let score = read_f64(x.0, NODE_SCORE_OFF);
            let key = entry_get_key(x.0);
            let len = sds_len(key);
            let member = std::slice::from_raw_parts(key, len);
            let fwd = read_ptr(x.0, fwd_off(0));
            let bwd = read_ptr(x.0, NODE_BACKWARD_OFF);
            NodeRef {
                score,
                member,
                next: if fwd.is_null() {
                    None
                } else {
                    Some(NodePtr::new(fwd))
                },
                prev: if bwd.is_null() {
                    None
                } else {
                    Some(NodePtr::new(bwd))
                },
            }
        }
    }

    /// Member bytes of a live node, unbound from `&self` (for the M3/Miri case:
    /// the bytes are never written, so a raw-sourced shared borrow is sound while
    /// span0 marks change underneath).
    ///
    /// # Safety
    /// `x` is a live node of this zsl; the slice must not outlive the node, and the
    /// member bytes must never be mutated through any pointer.
    pub unsafe fn member_of<'b>(x: NodePtr) -> &'b [u8] {
        // SAFETY: live node (caller contract); byte reads only (M3).
        unsafe {
            let key = entry_get_key(x.0);
            std::slice::from_raw_parts(key, sds_len(key))
        }
    }

    /// Port of `valkey-9.1.2 src/t_zset.c:zslGetTail` (as a pointer).
    pub fn last(&self) -> Option<NodePtr> {
        // SAFETY: live header (contract).
        let t = unsafe { read_ptr(self.hdr, HDR_TAIL_OFF) };
        if t.is_null() {
            None
        } else {
            Some(NodePtr::new(t))
        }
    }

    /// First element (header's level-0 forward).
    pub fn first(&self) -> Option<NodePtr> {
        // SAFETY: live header (contract).
        let f = unsafe { read_ptr(self.hdr, fwd_off(0)) };
        if f.is_null() {
            None
        } else {
            Some(NodePtr::new(f))
        }
    }

    /// Port of `valkey-9.1.2 src/t_zset.c:zslGetElementByRank` (1-based; `None` when out of range).
    pub fn by_rank(&self, rank: u64) -> Option<NodePtr> {
        self.by_rank_from_node(self.hdr, self.height() as usize - 1, rank)
    }

    fn by_rank_from_node(&self, start: *mut u8, start_level: usize, rank: u64) -> Option<NodePtr> {
        // port of valkey-9.1.2 src/t_zset.c:zslGetElementByRankFromNode
        let mut x = start;
        let mut traversed: u64 = 0;
        for i in (0..=start_level).rev() {
            // SAFETY: `x` tracks live nodes (contract + loop invariant).
            unsafe {
                while !read_ptr(x, fwd_off(i)).is_null()
                    && traversed.wrapping_add(span_at(x, i)) <= rank
                {
                    traversed = traversed.wrapping_add(span_at(x, i));
                    x = read_ptr(x, fwd_off(i));
                }
                if traversed == rank {
                    return if x == self.hdr {
                        None
                    } else {
                        Some(NodePtr::new(x))
                    };
                }
            }
        }
        None
    }

    /// Port of `valkey-9.1.2 src/t_zset.c:zslGetRank` (1-based). `x` must be a live member.
    pub fn rank(&self, x: NodePtr) -> u64 {
        // SAFETY: `x` is a live member (contract); chain reads only.
        unsafe {
            let mut count_after: u64 = 0;
            let mut node = x.0;
            while !node.is_null() {
                let h = node_height(NodePtr::new(node)) as usize;
                debug_assert!((1..=32).contains(&h));
                let top = h - 1;
                count_after = count_after.wrapping_add(span_at(node, top));
                node = read_ptr(node, fwd_off(top));
            }
            self.len().wrapping_sub(count_after)
        }
    }

    /// Port of `valkey-9.1.2 src/t_zset.c:zslIsInRange`.
    pub fn is_in_range(&self, range: &ScoreRange) -> bool {
        if range.min > range.max || (range.min == range.max && (range.minex || range.maxex)) {
            return false;
        }
        // SAFETY: live header (contract).
        unsafe {
            let t = read_ptr(self.hdr, HDR_TAIL_OFF);
            if t.is_null() || !value_gte_min(read_f64(t, NODE_SCORE_OFF), range) {
                return false;
            }
            let f = read_ptr(self.hdr, fwd_off(0));
            if f.is_null() || !value_lte_max(read_f64(f, NODE_SCORE_OFF), range) {
                return false;
            }
        }
        true
    }

    /// Port of `valkey-9.1.2 src/t_zset.c:zslIsInLexRange`, with the null check before reading the
    /// element (C computes the element pointer from a possibly-null node: same
    /// behavior, without the UB).
    pub fn is_in_lex_range(&self, range: &LexRange<'_>) -> bool {
        let cmp = lex_bound_cmp(range.min, range.max);
        if cmp == std::cmp::Ordering::Greater
            || (cmp == std::cmp::Ordering::Equal && (range.minex || range.maxex))
        {
            return false;
        }
        // SAFETY: live header/nodes (contract); null-checked first.
        unsafe {
            let t = read_ptr(self.hdr, HDR_TAIL_OFF);
            if t.is_null() {
                return false;
            }
            let tm = std::slice::from_raw_parts(entry_get_key(t), node_member_len(t));
            if !lex_gte_min(tm, range) {
                return false;
            }
            let f = read_ptr(self.hdr, fwd_off(0));
            if f.is_null() {
                return false;
            }
            let fm = std::slice::from_raw_parts(entry_get_key(f), node_member_len(f));
            if !lex_lte_max(fm, range) {
                return false;
            }
        }
        true
    }

    /// Port of `valkey-9.1.2 src/t_zset.c:zslNthInRange`: the Nth node in range (0-based; negative N
    /// counts from the end). Returns the node and its overall rank.
    pub fn nth_in_range(&self, range: &ScoreRange, n: i64) -> Option<(NodePtr, i64)> {
        // If everything is out of range, return early.
        if !self.is_in_range(range) {
            return None;
        }
        // SAFETY: all pointer walks below track live nodes (contract + invariants).
        unsafe {
            // Go forward while *OUT* of range at the highest level.
            let mut x = self.hdr;
            let top = self.height() as usize - 1;
            let mut last_highest_level_rank: i64 = 0;
            while !read_ptr(x, fwd_off(top)).is_null()
                && !value_gte_min(read_f64(read_ptr(x, fwd_off(top)), NODE_SCORE_OFF), range)
            {
                last_highest_level_rank =
                    last_highest_level_rank.wrapping_add(span_at(x, top) as i64);
                x = read_ptr(x, fwd_off(top));
            }
            // Remember the last node which has height-1 levels.
            let last_highest_level_node = x;

            if n >= 0 {
                let mut start_rank = last_highest_level_rank;
                let height = self.height() as usize;
                for j in (0..height - 1).rev() {
                    // Go forward while *OUT* of range.
                    while !read_ptr(x, fwd_off(j)).is_null()
                        && !value_gte_min(read_f64(read_ptr(x, fwd_off(j)), NODE_SCORE_OFF), range)
                    {
                        start_rank = start_rank.wrapping_add(span_at(x, j) as i64);
                        x = read_ptr(x, fwd_off(j));
                    }
                }
                // Check if zsl is long enough.
                if start_rank.wrapping_add(n) as u64 >= self.len() {
                    return None;
                }
                if n < ZSKIPLIST_MAX_SEARCH {
                    // If offset is small, just jump node by node.
                    for _ in 0..n + 1 {
                        x = read_ptr(x, fwd_off(0));
                        if x.is_null() {
                            return None;
                        }
                    }
                } else {
                    // If offset is big, jump from the last height-1 node.
                    let rank_diff = start_rank
                        .wrapping_add(1)
                        .wrapping_add(n)
                        .wrapping_sub(last_highest_level_rank)
                        as u64;
                    x = self
                        .by_rank_from_node(
                            last_highest_level_node,
                            self.height() as usize - 1,
                            rank_diff,
                        )?
                        .0;
                }
                // Check if score <= max.
                if !value_lte_max(read_f64(x, NODE_SCORE_OFF), range) {
                    return None;
                }
                Some((NodePtr::new(x), start_rank.wrapping_add(n)))
            } else {
                let mut end_rank = last_highest_level_rank;
                for j in (0..=(self.height() as usize - 1)).rev() {
                    // Go forward while *IN* range.
                    while !read_ptr(x, fwd_off(j)).is_null()
                        && value_lte_max(read_f64(read_ptr(x, fwd_off(j)), NODE_SCORE_OFF), range)
                    {
                        end_rank = end_rank.wrapping_add(span_at(x, j) as i64);
                        x = read_ptr(x, fwd_off(j));
                    }
                }
                // Check if the range is big enough.
                if end_rank < n.wrapping_neg() {
                    return None;
                }
                if n.wrapping_add(1) > -ZSKIPLIST_MAX_SEARCH {
                    // rank is the -1th element in range: -n-1 steps back.
                    for _ in 0..n.wrapping_neg().wrapping_sub(1) {
                        x = read_ptr(x, NODE_BACKWARD_OFF);
                        if x.is_null() {
                            return None;
                        }
                    }
                } else {
                    // rank is the last element in range; n is -1-based.
                    let rank_diff = end_rank
                        .wrapping_add(1)
                        .wrapping_add(n)
                        .wrapping_sub(last_highest_level_rank)
                        as u64;
                    x = self
                        .by_rank_from_node(
                            last_highest_level_node,
                            self.height() as usize - 1,
                            rank_diff,
                        )?
                        .0;
                }
                // Check if score >= min.
                if !value_gte_min(read_f64(x, NODE_SCORE_OFF), range) {
                    return None;
                }
                Some((NodePtr::new(x), end_rank.wrapping_add(n)))
            }
        }
    }

    /// Port of `valkey-9.1.2 src/t_zset.c:zslNthInLexRange`.
    pub fn nth_in_lex_range(&self, range: &LexRange<'_>, n: i64) -> Option<NodePtr> {
        if !self.is_in_lex_range(range) {
            return None;
        }
        // SAFETY: all pointer walks below track live nodes (contract + invariants).
        unsafe {
            // Go forward while *OUT* of range at highest level.
            let mut x = self.hdr;
            let i0 = self.height() as usize - 1;
            let mut edge_rank: i64 = 0;
            while !read_ptr(x, fwd_off(i0)).is_null()
                && !lex_gte_min(
                    std::slice::from_raw_parts(
                        entry_get_key(read_ptr(x, fwd_off(i0))),
                        node_member_len(read_ptr(x, fwd_off(i0))),
                    ),
                    range,
                )
            {
                edge_rank = edge_rank.wrapping_add(span_at(x, i0) as i64);
                x = read_ptr(x, fwd_off(i0));
            }
            let last_highest_level_node = x;
            let last_highest_level_rank = edge_rank;

            if n >= 0 {
                let height = self.height() as usize;
                for j in (0..height - 1).rev() {
                    while !read_ptr(x, fwd_off(j)).is_null()
                        && !lex_gte_min(
                            std::slice::from_raw_parts(
                                entry_get_key(read_ptr(x, fwd_off(j))),
                                node_member_len(read_ptr(x, fwd_off(j))),
                            ),
                            range,
                        )
                    {
                        edge_rank = edge_rank.wrapping_add(span_at(x, j) as i64);
                        x = read_ptr(x, fwd_off(j));
                    }
                }
                if edge_rank.wrapping_add(n) as u64 >= self.len() {
                    return None;
                }
                if n < ZSKIPLIST_MAX_SEARCH {
                    for _ in 0..n + 1 {
                        x = read_ptr(x, fwd_off(0));
                        if x.is_null() {
                            return None;
                        }
                    }
                } else {
                    let rank_diff = edge_rank
                        .wrapping_add(1)
                        .wrapping_add(n)
                        .wrapping_sub(last_highest_level_rank)
                        as u64;
                    x = self
                        .by_rank_from_node(
                            last_highest_level_node,
                            self.height() as usize - 1,
                            rank_diff,
                        )?
                        .0;
                }
                if !lex_lte_max(
                    std::slice::from_raw_parts(entry_get_key(x), node_member_len(x)),
                    range,
                ) {
                    return None;
                }
            } else {
                for j in (0..=i0).rev() {
                    while !read_ptr(x, fwd_off(j)).is_null()
                        && lex_lte_max(
                            std::slice::from_raw_parts(
                                entry_get_key(read_ptr(x, fwd_off(j))),
                                node_member_len(read_ptr(x, fwd_off(j))),
                            ),
                            range,
                        )
                    {
                        edge_rank = edge_rank.wrapping_add(span_at(x, j) as i64);
                        x = read_ptr(x, fwd_off(j));
                    }
                }
                if edge_rank < n.wrapping_neg() {
                    return None;
                }
                if n.wrapping_add(1) > -ZSKIPLIST_MAX_SEARCH {
                    for _ in 0..n.wrapping_neg().wrapping_sub(1) {
                        x = read_ptr(x, NODE_BACKWARD_OFF);
                        if x.is_null() {
                            return None;
                        }
                    }
                } else {
                    let rank_diff = edge_rank
                        .wrapping_add(1)
                        .wrapping_add(n)
                        .wrapping_sub(last_highest_level_rank)
                        as u64;
                    x = self
                        .by_rank_from_node(
                            last_highest_level_node,
                            self.height() as usize - 1,
                            rank_diff,
                        )?
                        .0;
                }
                if !lex_gte_min(
                    std::slice::from_raw_parts(entry_get_key(x), node_member_len(x)),
                    range,
                ) {
                    return None;
                }
            }
            Some(NodePtr::new(x))
        }
    }

    // Search update[] by (score, member) (the re-search in zslDelete/zslUpdateScore/
    // zslDeleteRangeBy*; members are unique so this identifies the node).
    fn search(&self, score: f64, member: &[u8]) -> [Option<NodePtr>; 32] {
        let mut update = [None; 32];
        // SAFETY: `x` tracks live nodes; header for missing levels.
        unsafe {
            let mut x = self.hdr;
            for i in (0..self.height() as usize).rev() {
                // port of valkey-9.1.2 src/t_zset.c:zslInsertNode search loop
                // (`while (zslCompareNodes(x->level[i].forward, node) < 0)`).
                while !read_ptr(x, fwd_off(i)).is_null()
                    && cmp_node(read_ptr(x, fwd_off(i)), score, member) == std::cmp::Ordering::Less
                {
                    x = read_ptr(x, fwd_off(i));
                }
                update[i] = Some(NodePtr::new(x));
            }
            for slot in update.iter_mut().skip(self.height() as usize) {
                *slot = Some(NodePtr::new(self.hdr));
            }
        }
        update
    }

    fn search_for_node(&self, x: NodePtr) -> [Option<NodePtr>; 32] {
        // SAFETY: `x` is a live node (contract).
        unsafe {
            self.search(
                read_f64(x.0, NODE_SCORE_OFF),
                std::slice::from_raw_parts(entry_get_key(x.0), sds_len(entry_get_key(x.0))),
            )
        }
    }

    /// Port of `valkey-9.1.2 src/t_zset.c:zslFree`: level-0 walk, then the header. Asserts `view == 0`.
    /// Always-on: in C this path is guarded by the caller's epoch discipline and a
    /// release misuse would corrupt the allocator; trap instead of corrupting.
    pub fn free_all(mut self) {
        assert!(self.view() == 0, "free_all on attached zsl (view != 0)");
        // SAFETY: level-0 walk over live nodes; each freed once.
        unsafe {
            let mut node = read_ptr(self.hdr, fwd_off(0));
            while !node.is_null() {
                let next = read_ptr(node, fwd_off(0));
                let req = node_req_size_of(node);
                let usable = zsl_usable_size(node, req);
                self.sub_nodes_bytes(usable as u64);
                zsl_free_block(node, usable);
                node = next;
            }
            debug_assert_eq!(self.nodes_bytes(), 0);
            let hdr_usable = zsl_usable_size(self.hdr, 552);
            zsl_free_block(self.hdr, hdr_usable);
        }
        self.hdr = ptr::null_mut();
    }

    // Snapshot stubs (§5, step 4b): present so the funnel call sites exist; the clone
    // step proper lands in step 4b.
    fn touch(&mut self, _x: NodePtr) {
        debug_assert_eq!(self.view(), 0);
    }

    fn clone_step(&mut self) {
        debug_assert_eq!(self.view(), 0);
    }
}

impl<'a> ZslMut<'a> {
    fn hdr(&self) -> *mut u8 {
        self.zsl.hdr
    }
    /// Port of `valkey-9.1.2 src/t_zset.c:zslInsertNode`: the only link primitive. Runs one clone step
    /// first when attached (§5.3 insert rule; a stub asserting `view == 0` in step 1).
    pub fn insert_node(&mut self, node: NodePtr) -> NodePtr {
        assert!(!node.0.is_null());
        // SAFETY: `node` is a fresh unlinked node (caller contract); all other
        // pointers track live nodes of this zsl.
        unsafe {
            let score = read_f64(node.0, NODE_SCORE_OFF);
            let level = node_height(node) as usize;
            // Always-on: C's `serverAssert(!isnan(score))` aborts in release; a
            // NaN score would silently corrupt the ordering.
            assert!(!score.is_nan());
            self.zsl.clone_step();
            let hdr = self.hdr();
            let height = self.zsl.height() as usize;
            let mut update = [None; 32];
            let mut rank = [0u64; 32];
            let mut x = hdr;
            for i in (0..height).rev() {
                // store rank that is crossed to reach the insert position
                rank[i] = if i == height - 1 { 0 } else { rank[i + 1] };
                while !read_ptr(x, fwd_off(i)).is_null()
                    && cmp_node(read_ptr(x, fwd_off(i)), score, node_member(node))
                        == std::cmp::Ordering::Less
                {
                    rank[i] = rank[i].wrapping_add(span_at(x, i));
                    x = read_ptr(x, fwd_off(i));
                }
                update[i] = Some(NodePtr::new(x));
            }
            let len = self.zsl.len();
            if level > height {
                for (i, (r, slot)) in rank
                    .iter_mut()
                    .zip(update.iter_mut())
                    .enumerate()
                    .take(level)
                    .skip(height)
                {
                    *r = 0;
                    *slot = Some(NodePtr::new(hdr));
                    set_span(hdr, i, len);
                }
                zsl_set_height(hdr, level as u32);
            }
            for i in 0..level {
                let u = update[i].expect("insert fills update").0;
                write_ptr(node.0, fwd_off(i), read_ptr(u, fwd_off(i)));
                update[i] = Some(NodePtr::new(u));
                write_ptr(u, fwd_off(i), node.0);

                // update span covered by update[i] as node is inserted here
                set_span(
                    node.0,
                    i,
                    span_at(u, i).wrapping_sub(rank[0].wrapping_sub(rank[i])),
                );
                set_span(u, i, rank[0].wrapping_sub(rank[i]).wrapping_add(1));
            }

            // increment span for untouched levels
            for (i, slot) in update
                .iter()
                .enumerate()
                .take(self.zsl.height() as usize)
                .skip(level)
            {
                let u = slot.expect("insert fills update").0;
                incr_span(u, i, 1);
            }

            let u0 = update[0].expect("insert fills update").0;
            write_ptr(
                node.0,
                NODE_BACKWARD_OFF,
                if u0 == hdr { ptr::null_mut() } else { u0 },
            );
            let n_fwd = read_ptr(node.0, fwd_off(0));
            if n_fwd.is_null() {
                write_ptr(hdr, HDR_TAIL_OFF, node.0);
            } else {
                write_ptr(n_fwd, NODE_BACKWARD_OFF, node.0);
            }
            write_u64(hdr, HDR_LEN_OFF, len.wrapping_add(1));
        }
        node
    }

    /// Port of `valkey-9.1.2 src/t_zset.c:zslInsert`: `random_level`, `create_node`, `insert_node`.
    /// Always-on NaN check (C `serverAssert`; release corruption otherwise).
    pub fn insert(&mut self, score: f64, member: &[u8]) -> NodePtr {
        assert!(!score.is_nan());
        let h = self.zsl.random_level();
        let node = self.zsl.create_node(h, score, member);
        self.insert_node(node)
    }

    /// Port of `valkey-9.1.2 src/t_zset.c:zslDeleteNode` + the C-order delete: touch, the cursor fix
    /// (step 4b; no cursor in step 1), then the unlink. `update` must be fresh.
    /// Crate-only (L2): unlinking is only meaningful through the funnel methods.
    pub(crate) fn delete_node(&mut self, x: NodePtr, update: &[Option<NodePtr>; 32]) {
        self.zsl.touch(x);
        // SAFETY: `x` is linked and `update` is fresh (caller contract).
        unsafe {
            let hdr = self.hdr();
            let height = self.zsl.height() as usize;
            for (i, slot) in update.iter().enumerate().take(height) {
                let u = slot.expect("fresh update").0;
                if read_ptr(u, fwd_off(i)) == x.0 {
                    incr_span(u, i, span_at(x.0, i).wrapping_sub(1));
                    write_ptr(u, fwd_off(i), read_ptr(x.0, fwd_off(i)));
                } else {
                    decr_span(u, i, 1);
                }
            }
            let x_fwd = read_ptr(x.0, fwd_off(0));
            if x_fwd.is_null() {
                write_ptr(hdr, HDR_TAIL_OFF, read_ptr(x.0, NODE_BACKWARD_OFF));
            } else {
                write_ptr(x_fwd, NODE_BACKWARD_OFF, read_ptr(x.0, NODE_BACKWARD_OFF));
            }
            while self.zsl.height() > 1
                && read_ptr(hdr, fwd_off(self.zsl.height() as usize - 1)).is_null()
            {
                zsl_set_height(hdr, self.zsl.height() - 1);
            }
            write_u64(hdr, HDR_LEN_OFF, self.zsl.len().wrapping_sub(1));
        }
    }

    /// Port of `valkey-9.1.2 src/t_zset.c:zslDelete`: search, then `delete_node` and `free_node`.
    pub fn delete(&mut self, x: NodePtr) {
        let update = self.zsl.search_for_node(x);
        // The C `serverAssert(x->level[0].forward == node)`: the search lands just
        // before x. Always-on (L3): unlinking the wrong node corrupts the list.
        // SAFETY: update[0] is a live node or the header (search contract).
        unsafe {
            assert_eq!(
                read_ptr(update[0].expect("search fills update").0, fwd_off(0)),
                x.0
            );
        }
        self.delete_node(x, &update);
        self.free_node(x);
    }

    /// Port of `valkey-9.1.2 src/t_zset.c:zslUpdateScore`: touch, then in place, or `delete_node` +
    /// `insert_node` **on the same node** (so no dict FindRef is ever needed).
    /// Returns `None` when updated in place, `Some(x)` on reinsert.
    pub fn update_score(&mut self, x: NodePtr, newscore: f64) -> Option<NodePtr> {
        // Always-on: C's `serverAssert(!isnan(...))`; a release NaN would corrupt order.
        assert!(!newscore.is_nan());
        self.zsl.touch(x);
        // C order (`valkey-9.1.2 src/t_zset.c:zslUpdateScore`): probe the neighbors first and only
        // search when a reinsert is actually needed, so the common in-place
        // update (ZINCRBY / small ZADD moves) skips the O(height) `sdscmp` walk.
        // SAFETY: `x` is a live node (caller contract).
        let in_place = unsafe {
            let bwd = read_ptr(x.0, NODE_BACKWARD_OFF);
            let fwd = read_ptr(x.0, fwd_off(0));
            (bwd.is_null() || read_f64(bwd, NODE_SCORE_OFF) < newscore)
                && (fwd.is_null() || read_f64(fwd, NODE_SCORE_OFF) > newscore)
        };
        if in_place {
            // SAFETY: `x` is live (caller contract).
            unsafe { write_f64(x.0, NODE_SCORE_OFF, newscore) };
            return None;
        }
        let update = self.zsl.search_for_node(x);
        // The C `serverAssert(x->level[0].forward == node)` (reinsert arm only).
        // Always-on (L3): same corruption class as above.
        // SAFETY: update[0] is a live node or the header (search contract).
        unsafe {
            assert_eq!(
                read_ptr(update[0].expect("search fills update").0, fwd_off(0)),
                x.0
            );
        }
        // SAFETY: `x` is linked and `update` is fresh (contracts).
        unsafe {
            self.delete_node(x, &update);
            write_f64(x.0, NODE_SCORE_OFF, newscore);
            self.insert_node(x);
            Some(x)
        }
    }

    /// Delete while in score range. Per-node C order: `delete_node`, then
    /// `remove(member)`, then `free_node`. Returns the removed count.
    ///
    /// Port of `valkey-9.1.2 src/t_zset.c:zslDeleteRangeByScore`: `update[]` is computed once by
    /// the skip loop and reused for every unlinked node (unlinking preserves
    /// each entry as the predecessor of, or a skip over, the next node).
    pub fn delete_range_by_score(
        &mut self,
        range: &ScoreRange,
        remove: &mut dyn FnMut(&[u8]),
    ) -> u64 {
        // SAFETY: skip-loop + walk over live nodes (contract).
        unsafe {
            // First node with score satisfying GteMin (the `!GteMin` skip loop).
            let mut x = self.hdr();
            let mut update = [None; 32];
            for i in (0..self.zsl.height() as usize).rev() {
                while !read_ptr(x, fwd_off(i)).is_null()
                    && !value_gte_min(read_f64(read_ptr(x, fwd_off(i)), NODE_SCORE_OFF), range)
                {
                    x = read_ptr(x, fwd_off(i));
                }
                update[i] = Some(NodePtr::new(x));
            }
            // Current node is the last with score < or <= min.
            let mut x = read_ptr(x, fwd_off(0));
            let mut removed = 0u64;
            while !x.is_null() && value_lte_max(read_f64(x, NODE_SCORE_OFF), range) {
                let next = read_ptr(x, fwd_off(0));
                let xn = NodePtr::new(x);
                self.delete_node(xn, &update);
                let key = entry_get_key(x);
                let bytes = std::slice::from_raw_parts(key, sds_len(key));
                #[cfg(test)]
                let owned = bytes.to_vec();
                #[cfg(test)]
                log_phase(Phase::Unlinked(owned.clone()));
                remove(bytes);
                #[cfg(test)]
                log_phase(Phase::Remove(owned.clone()));
                self.free_node(xn);
                #[cfg(test)]
                log_phase(Phase::Freed(owned));
                removed += 1;
                x = next;
            }
            removed
        }
    }

    /// Delete while in lex range (same per-node order). Returns the removed count.
    ///
    /// Port of `valkey-9.1.2 src/t_zset.c:zslDeleteRangeByLex`: `update[]` computed once, reused.
    pub fn delete_range_by_lex(
        &mut self,
        range: &LexRange<'_>,
        remove: &mut dyn FnMut(&[u8]),
    ) -> u64 {
        // SAFETY: skip-loop + walk over live nodes (contract).
        unsafe {
            let mut x = self.hdr();
            let mut update = [None; 32];
            for i in (0..self.zsl.height() as usize).rev() {
                while !read_ptr(x, fwd_off(i)).is_null()
                    && !lex_gte_min(
                        std::slice::from_raw_parts(
                            entry_get_key(read_ptr(x, fwd_off(i))),
                            node_member_len(read_ptr(x, fwd_off(i))),
                        ),
                        range,
                    )
                {
                    x = read_ptr(x, fwd_off(i));
                }
                update[i] = Some(NodePtr::new(x));
            }
            // Current node is the last with member < or <= min.
            let mut x = read_ptr(x, fwd_off(0));
            let mut removed = 0u64;
            while !x.is_null()
                && lex_lte_max(
                    std::slice::from_raw_parts(entry_get_key(x), node_member_len(x)),
                    range,
                )
            {
                let next = read_ptr(x, fwd_off(0));
                let xn = NodePtr::new(x);
                self.delete_node(xn, &update);
                let key = entry_get_key(x);
                let bytes = std::slice::from_raw_parts(key, sds_len(key));
                #[cfg(test)]
                let owned = bytes.to_vec();
                #[cfg(test)]
                log_phase(Phase::Unlinked(owned.clone()));
                remove(bytes);
                #[cfg(test)]
                log_phase(Phase::Remove(owned.clone()));
                self.free_node(xn);
                #[cfg(test)]
                log_phase(Phase::Freed(owned));
                removed += 1;
                x = next;
            }
            removed
        }
    }

    /// Port of `valkey-9.1.2 src/t_zset.c:zslDeleteRangeByRank` (1-based, inclusive; ranks are `u32`,
    /// truncating like C's `unsigned int`). Same per-node order. `update[]` computed
    /// once by the skip loop and reused, as in C. Returns the count.
    pub fn delete_range_by_rank(
        &mut self,
        start: u32,
        end: u32,
        remove: &mut dyn FnMut(&[u8]),
    ) -> u64 {
        // SAFETY: skip-loop + walk over live nodes (contract).
        unsafe {
            let mut x = self.hdr();
            let mut update = [None; 32];
            let mut traversed: u64 = 0;
            for i in (0..self.zsl.height() as usize).rev() {
                while !read_ptr(x, fwd_off(i)).is_null()
                    && traversed.wrapping_add(span_at(x, i)) < start as u64
                {
                    traversed = traversed.wrapping_add(span_at(x, i));
                    x = read_ptr(x, fwd_off(i));
                }
                update[i] = Some(NodePtr::new(x));
            }
            traversed += 1;
            let mut x = read_ptr(x, fwd_off(0));
            let mut removed = 0u64;
            while !x.is_null() && traversed <= end as u64 {
                let next = read_ptr(x, fwd_off(0));
                let xn = NodePtr::new(x);
                self.delete_node(xn, &update);
                let key = entry_get_key(x);
                let bytes = std::slice::from_raw_parts(key, sds_len(key));
                #[cfg(test)]
                let owned = bytes.to_vec();
                #[cfg(test)]
                log_phase(Phase::Unlinked(owned.clone()));
                remove(bytes);
                #[cfg(test)]
                log_phase(Phase::Remove(owned.clone()));
                self.free_node(xn);
                #[cfg(test)]
                log_phase(Phase::Freed(owned));
                removed += 1;
                traversed += 1;
                x = next;
            }
            removed
        }
    }

    /// `x` is unlinked; marked or unattached. `nodes_bytes` shrinks.
    pub fn free_node(&mut self, x: NodePtr) {
        debug_assert!(self.zsl.view() == 0 || node_mark(x) == self.zsl.view());
        // SAFETY: `x` is unlinked (caller contract).
        unsafe {
            let req = node_req_size_of(x.0);
            let usable = zsl_usable_size(x.0, req);
            self.zsl.sub_nodes_bytes(usable as u64);
            zsl_free_block(x.0, usable);
        }
    }

    /// For the ZUNION builder only (M2): asserts `x` is unlinked and `view == 0`,
    /// then writes the score. Always-on: a release misuse is a UAF/corruption.
    pub fn aggregate_score_unlinked(&mut self, x: NodePtr, s: f64) {
        assert!(
            self.zsl.view() == 0,
            "aggregate on attached zsl (view != 0)"
        );
        // Unlinked check: no live level-0 chain reaches x.
        assert!({
            let mut cur = self.zsl.first();
            let mut found = false;
            while let Some(c) = cur {
                if c == x {
                    found = true;
                    break;
                }
                cur = self.zsl.node_ref(c).next;
            }
            !found
        });
        // SAFETY: `x` is an unlinked node owned by the builder (caller contract).
        unsafe { write_f64(x.0, NODE_SCORE_OFF, s) };
    }

    /// Test/oracle seam: expose the opaque dict field.
    #[cfg(any(test, feature = "oracle-seams"))]
    pub fn set_dict(&mut self, d: *mut ()) {
        self.zsl.set_dict(d);
    }
}

// Member bytes of a node as a borrow with caller-chosen lifetime (for use inside
// unsafe blocks where the borrow must not be tied to `&self`).
// SAFETY: `node` is a live node whose member outlives the borrow.
unsafe fn node_member<'a>(node: NodePtr) -> &'a [u8] {
    // SAFETY: live node (caller contract); byte reads only (M3).
    unsafe {
        let key = entry_get_key(node.0);
        std::slice::from_raw_parts(key, sds_len(key))
    }
}

/// Port of the free half of `valkey-9.1.2 src/t_zset.c:zslFreeNode` for reclaim/bio (H1): an `unsafe fn`
/// that reads **only its own node** (height + sds header) to rebuild its Layout, then
/// deallocs. It never touches the header or `nodes_bytes`.
///
/// # Safety
/// `ptr` is an unlinked, live node from `create_node` that no one else will free.
pub unsafe fn zsl_node_dealloc(ptr: *mut u8) {
    // SAFETY: live unlinked node (caller contract); reads stay inside the node.
    unsafe {
        let req = node_req_size_of(ptr);
        let usable = zsl_usable_size(ptr, req);
        zsl_free_block(ptr, usable);
    }
}

// Header height check for the grep script: `zsl_set_height` is the only header-word
// writer; `Zsl::height` the only header-word reader (both via read/write_span0).
#[cfg(test)]
pub(crate) mod test_seams {
    use super::*;

    pub fn set_mark_for_test(x: NodePtr, m: u64) {
        set_mark(x, m);
    }
}

#[cfg(test)]
#[path = "skiplist_tests.rs"]
mod tests;
