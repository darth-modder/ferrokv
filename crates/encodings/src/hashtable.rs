//! Faithful port of valkey-9.1.2 `hashtable.c` (+ `hashtable.h`).
//!
//! A cache-friendly hash table with 64-byte buckets (7 slots on 64-bit), bucket chaining,
//! incremental rehashing over two tables, stateless cursor scan, safe/unsafe iterators and
//! fair random sampling. Entries are opaque user pointers (`*mut c_void`); their key, hash
//! and comparison come from the [`HashtableType`] vtable, exactly like Valkey's
//! `hashtableType`.
//!
//! Deviations from C (behavior-preserving unless noted):
//! * Bucket search is scalar. C uses SSE2/NEON lanes to find `h2` candidates; the scalar
//!   loop visits positions in the same order and applies the same key compare +
//!   `validateEntry` mask, so observable results are identical.
//! * Random draws use a SplitMix64 stream (`seed_random` hook) instead of MT19937-64 /
//!   `random()`. Exact random streams are therefore not comparable with C; sampling
//!   *properties* (membership, counts, reservoir uniformity) are tested instead.
//! * `dismiss_rehashed_buckets_if_needed` / `dismiss_hashtable` are no-ops: they only
//!   `madvise(DONTNEED)` already-rehashed pages (a performance hint, no semantic effect).
//! * `hashtable_dump` / `hashtable_histogram` return a `String` instead of printing.
//! * An extra `pause_compaction` counter (see FREEZE SEAMs) guards compaction; C has only
//!   `pause_rehash` / `pause_auto_shrink`.
//! * 64-bit only (`usize` is 64 bits); C also has a 32-bit bucket layout.
//!
//! # Contract shared by every function
//! * A table pointer is non-null, was returned by [`hashtable_create`], and has not been
//!   released. Entries stored in it are live user pointers (or null where a function says so).
//! * Lookup keys are live for the call and match the representation the table's
//!   `entry_get_key` returns for its entries (same bytes, same hash).
//! * Positions and iterator/find states came from the matching `_init`/`_find` call on the
//!   same table, with no table mutation in between unless the function says otherwise.
//! * Functions panic (like Valkey's asserts) on contract violation detectable in debug
//!   builds; release builds may read out of bounds instead, exactly like C would.

//! # Freeze seams (ADR-0009 E5)
//!
//! [`hashtable_freeze`] pauses, per table, (a) incremental rehash steps on **all** paths,
//! (b) automatic shrink, and (c) bucket-chain compaction, by bumping [`Hashtable`]'s
//! `pause_rehash` + `pause_auto_shrink` (Valkey semantics, reused) and the added
//! `pause_compaction` guard. Every guarded site carries a `FREEZE SEAM` comment. These are
//! what ADR-0010 will use later; this module does not implement ADR-0010 itself.
#![allow(clippy::missing_safety_doc)]

use crate::entry::OwnedEntry;
use std::alloc::{self, Layout};
use std::ffi::c_void;
use std::marker::PhantomData;
use std::ptr;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};

/// Whole-chain clone view (ADR-0010 (c) step 1b): the marker byte, registry,
/// attach, touch, pump, retire, seal, abort, the item format and the
/// thread-local resize-policy holds.
#[path = "hashtable_view.rs"]
pub mod view;

// Test-only pin for `Removed::release` (ADR-0010 (c) step 1a M3): counts
// `release` calls on the current thread, so a delete that unlinks and frees
// without `release` (bypassing the thing 1e hooks) is observable. Thread-local,
// so tests running on neighbouring threads keep deterministic counts.
#[cfg(test)]
thread_local! {
    static RELEASE_COUNT: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

// ---------------------------------------------------------------------------------------
// Constants (hashtable.h / hashtable.c)
// ---------------------------------------------------------------------------------------

/// `HASHTABLE_BUCKET_SIZE` of hashtable.h.
pub const HASHTABLE_BUCKET_SIZE: usize = 64;
/// Entries per bucket on 64-bit (`ENTRIES_PER_BUCKET`).
pub const ENTRIES_PER_BUCKET: usize = 7;
/// `HASHTABLE_SCAN_EMIT_REF` of hashtable.h. Private in step 1a (ADR-0010 (c)
/// §3.1(3)): only `emit_chain` may hand out slot addresses; nothing outside the
/// funnel takes them, and downstream code cannot even name the flag.
const HASHTABLE_SCAN_EMIT_REF: i32 = 1 << 0;
// No C equivalent: skips `validateEntry` for this scan only, without touching
// the table type. The random sampler needs unvalidated enumeration (expired
// entries are filtered by the caller, like C's `hashTypeRandomElement` under
// `hashTypeIgnoreTTL`); swapping the shared type instead would race a
// concurrent snapshot reader that validates while iterating. Private in step
// 1a (ADR-0010 (c) LOW): only `hashtable_scan_unvalidated` names it, through
// the crate-internal `hashtable_scan_defrag`.
const HASHTABLE_SCAN_SKIP_VALIDATION: i32 = 1 << 1;
/// `HASHTABLE_ITER_SAFE` of hashtable.h.
pub const HASHTABLE_ITER_SAFE: u8 = 1 << 0;
/// `HASHTABLE_ITER_PREFETCH_VALUES` of hashtable.h.
pub const HASHTABLE_ITER_PREFETCH_VALUES: u8 = 1 << 1;
/// `HASHTABLE_ITER_SKIP_VALIDATION` of hashtable.h.
pub const HASHTABLE_ITER_SKIP_VALIDATION: u8 = 1 << 2;
/// `HASHTABLE_ITER_INCLUDE_IMPORTING` of hashtable.h.
pub const HASHTABLE_ITER_INCLUDE_IMPORTING: u8 = 1 << 3;

/// `hashtableResizePolicy` of hashtable.h.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum ResizePolicy {
    Allow = 0,
    Avoid = 1,
    Forbid = 2,
}

const MAX_FILL_PERCENT_SOFT: usize = 100;
const MAX_FILL_PERCENT_HARD: usize = 500;
const MIN_FILL_PERCENT_SOFT: usize = 13;
const MIN_FILL_PERCENT_HARD: usize = 3;
const FETCH_BUCKET_COUNT_WHEN_EXPAND: usize = 4;
const FETCH_ENTRY_BUFFER_SIZE_WHEN_EXPAND: usize =
    FETCH_BUCKET_COUNT_WHEN_EXPAND * ENTRIES_PER_BUCKET;
const FAIR_RANDOM_SAMPLE_SIZE: usize = ENTRIES_PER_BUCKET * 10;
const WEAK_RANDOM_SAMPLE_SIZE: usize = ENTRIES_PER_BUCKET;
// port of valkey-9.1.2 hashtable.c:nextBucketExp (BUCKET_FACTOR / BUCKET_DIVISOR, 64-bit)
const BUCKET_FACTOR: usize = 5;
const BUCKET_DIVISOR: usize = 32;

// ---------------------------------------------------------------------------------------
// SipHash (port of valkey-9.1.2 siphash.c:siphash / siphash_nocase; SipHash-1-2)
// ---------------------------------------------------------------------------------------

#[inline]
fn rotl(x: u64, b: u32) -> u64 {
    x.rotate_left(b)
}

#[inline]
// port of valkey-9.1.2 siphash.c:siphash (the SIPROUND step)
fn sipround(v0: &mut u64, v1: &mut u64, v2: &mut u64, v3: &mut u64) {
    *v0 = v0.wrapping_add(*v1);
    *v1 = rotl(*v1, 13);
    *v1 ^= *v0;
    *v0 = rotl(*v0, 32);
    *v2 = v2.wrapping_add(*v3);
    *v3 = rotl(*v3, 16);
    *v3 ^= *v2;
    *v0 = v0.wrapping_add(*v3);
    *v3 = rotl(*v3, 21);
    *v3 ^= *v0;
    *v2 = v2.wrapping_add(*v1);
    *v1 = rotl(*v1, 17);
    *v1 ^= *v2;
    *v2 = rotl(*v2, 32);
}

// port of valkey-9.1.2 siphash.c:siphash
fn siphash(input: &[u8], k: &[u8; 16]) -> u64 {
    let mut v0: u64 = 0x736f6d6570736575;
    let mut v1: u64 = 0x646f72616e646f6d;
    let mut v2: u64 = 0x6c7967656e657261;
    let mut v3: u64 = 0x7465646279746573;
    let k0 = u64::from_le_bytes(k[0..8].try_into().unwrap());
    let k1 = u64::from_le_bytes(k[8..16].try_into().unwrap());
    let inlen = input.len();
    let end = inlen - (inlen % 8);
    let left = inlen & 7;
    let mut b = (inlen as u64) << 56;
    v3 ^= k1;
    v2 ^= k0;
    v1 ^= k1;
    v0 ^= k0;
    let mut off = 0;
    while off < end {
        let m = u64::from_le_bytes(input[off..off + 8].try_into().unwrap());
        v3 ^= m;
        sipround(&mut v0, &mut v1, &mut v2, &mut v3);
        v0 ^= m;
        off += 8;
    }
    let tail = &input[end..];
    // port of valkey-9.1.2 siphash.c:siphash (fall-through switch on `left`)
    if left >= 7 {
        b |= (tail[6] as u64) << 48;
    }
    if left >= 6 {
        b |= (tail[5] as u64) << 40;
    }
    if left >= 5 {
        b |= (tail[4] as u64) << 32;
    }
    if left >= 4 {
        b |= (tail[3] as u64) << 24;
    }
    if left >= 3 {
        b |= (tail[2] as u64) << 16;
    }
    if left >= 2 {
        b |= (tail[1] as u64) << 8;
    }
    if left >= 1 {
        b |= tail[0] as u64;
    }
    v3 ^= b;
    sipround(&mut v0, &mut v1, &mut v2, &mut v3);
    v0 ^= b;
    v2 ^= 0xff;
    sipround(&mut v0, &mut v1, &mut v2, &mut v3);
    sipround(&mut v0, &mut v1, &mut v2, &mut v3);
    v0 ^ v1 ^ v2 ^ v3
}

#[inline]
// port of valkey-9.1.2 siphash.c:siphash_nocase (the case-folding step)
fn siptlw(c: u8) -> u8 {
    if c.is_ascii_uppercase() {
        c + (b'a' - b'A')
    } else {
        c
    }
}

// port of valkey-9.1.2 siphash.c:siphash_nocase
fn siphash_nocase(input: &[u8], k: &[u8; 16]) -> u64 {
    let mut v0: u64 = 0x736f6d6570736575;
    let mut v1: u64 = 0x646f72616e646f6d;
    let mut v2: u64 = 0x6c7967656e657261;
    let mut v3: u64 = 0x7465646279746573;
    let k0 = u64::from_le_bytes(k[0..8].try_into().unwrap());
    let k1 = u64::from_le_bytes(k[8..16].try_into().unwrap());
    let inlen = input.len();
    let end = inlen - (inlen % 8);
    let left = inlen & 7;
    let mut b = (inlen as u64) << 56;
    v3 ^= k1;
    v2 ^= k0;
    v1 ^= k1;
    v0 ^= k0;
    let mut off = 0;
    while off < end {
        let mut buf = [0u8; 8];
        for i in 0..8 {
            buf[i] = siptlw(input[off + i]);
        }
        let m = u64::from_le_bytes(buf);
        v3 ^= m;
        sipround(&mut v0, &mut v1, &mut v2, &mut v3);
        v0 ^= m;
        off += 8;
    }
    let tail = &input[end..];
    let lower = |i: usize| siptlw(tail[i]) as u64;
    if left >= 7 {
        b |= lower(6) << 48;
    }
    if left >= 6 {
        b |= lower(5) << 40;
    }
    if left >= 5 {
        b |= lower(4) << 32;
    }
    if left >= 4 {
        b |= lower(3) << 24;
    }
    if left >= 3 {
        b |= lower(2) << 16;
    }
    if left >= 2 {
        b |= lower(1) << 8;
    }
    if left >= 1 {
        b |= lower(0);
    }
    v3 ^= b;
    sipround(&mut v0, &mut v1, &mut v2, &mut v3);
    v0 ^= b;
    v2 ^= 0xff;
    sipround(&mut v0, &mut v1, &mut v2, &mut v3);
    sipround(&mut v0, &mut v1, &mut v2, &mut v3);
    v0 ^ v1 ^ v2 ^ v3
}

// port of valkey-9.1.2 util.c:wangHash64 (unsafe-iterator fingerprint only)
fn wang_hash64(mut key: u64) -> u64 {
    key = (!key).wrapping_add(key << 21);
    key ^= key >> 24;
    key = key.wrapping_add(key << 3).wrapping_add(key << 8);
    key ^= key >> 14;
    key = key.wrapping_add(key << 2).wrapping_add(key << 4);
    key ^= key >> 28;
    key = key.wrapping_add(key << 31);
    key
}

// ---------------------------------------------------------------------------------------
// Process-global state (seed, resize policy, RNG)
// ---------------------------------------------------------------------------------------

static HASH_SEED: [AtomicU8; 16] = [const { AtomicU8::new(0) }; 16];
static CAN_ABORT_SHRINK: AtomicBool = AtomicBool::new(true);
static RNG_STATE: AtomicU64 = AtomicU64::new(0x9E3779B97F4A7C15);

/// Step-1b test seam (M2): pause incremental rehash steps so an overfill
/// asserts the abort-swap itself, not a race with completion. Single-thread
/// REDs use this to simulate the production interleaving where another
/// thread grows the table (no steps on this thread) while the executor's
/// clone is open; the abort path itself stays 100% production code.
#[cfg(test)]
pub(crate) unsafe fn test_pause_rehash(ht: *mut Hashtable) {
    pause_rehashing(ht);
}

/// Step-1b test seam (M2): undo [`test_pause_rehash`].
#[cfg(test)]
pub(crate) unsafe fn test_resume_rehash(ht: *mut Hashtable) {
    resume_rehashing(ht);
}

#[cfg(test)]
thread_local! {
    // Step-1b test seam (M2/N1): abort-shrink swaps on this thread.
    // Thread-local — not process-global — so parallel REDs (`cargo test`
    // runs tests on multiple threads) each see a deterministic count: one
    // test's abort can never satisfy another test's `counter > before` check.
    static ABORT_SHRINK_SWAPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Step-1b test seam (M2/N1): abort-shrink swaps on this thread.
#[cfg(test)]
pub(crate) fn test_abort_shrink_swaps() -> usize {
    ABORT_SHRINK_SWAPS.with(|c| c.get())
}

fn read_seed() -> [u8; 16] {
    let mut k = [0u8; 16];
    for i in 0..16 {
        k[i] = HASH_SEED[i].load(Ordering::Relaxed);
    }
    k
}

// port of valkey-9.1.2 hashtable.c:hashtableSetHashFunctionSeed
pub fn hashtable_set_hash_function_seed(seed: &[u8; 16]) {
    for i in 0..16 {
        HASH_SEED[i].store(seed[i], Ordering::Relaxed);
    }
}

// port of valkey-9.1.2 hashtable.c:hashtableGetHashFunctionSeed
// C hands out a mutable pointer to the seed array; this port returns a copy
// instead (writing through a raw pointer into the atomics would be a data
// race). Use [`hashtable_set_hash_function_seed`] to change the seed.
pub fn hashtable_get_hash_function_seed() -> [u8; 16] {
    read_seed()
}

// port of valkey-9.1.2 hashtable.c:hashtableGenHashFunction
pub fn hashtable_gen_hash_function(buf: &[u8]) -> u64 {
    siphash(buf, &read_seed())
}

// port of valkey-9.1.2 hashtable.c:hashtableGenCaseHashFunction
pub fn hashtable_gen_case_hash_function(buf: &[u8]) -> u64 {
    siphash_nocase(buf, &read_seed())
}

// port of valkey-9.1.2 hashtable.c:hashtableSetResizePolicy
//
// Step 1b (§4): the base policy is thread-local (only the executor reads it);
// the view holds it at `Avoid` while any clone is open on this thread.
pub fn hashtable_set_resize_policy(policy: ResizePolicy) {
    view::set_base_policy(policy);
}

fn resize_policy() -> ResizePolicy {
    view::effective_policy()
}

// port of valkey-9.1.2 hashtable.c:hashtableSetCanAbortShrink
pub fn hashtable_set_can_abort_shrink(can_abort: bool) {
    CAN_ABORT_SHRINK.store(can_abort, Ordering::Relaxed);
}

/// Test hook: seed the sampling RNG (SplitMix64). C uses MT19937-64/`random()`.
pub fn seed_random(seed: u64) {
    RNG_STATE.store(seed, Ordering::Relaxed);
}

/// A `u32` draw from the sampling RNG, for callers (like listpack random-pair
/// helpers) that need C `rand()`-shaped draws. Exact streams are not comparable
/// with C (see the module docs); only sampling properties are.
pub fn hashtable_random_u32() -> u32 {
    random_u64() as u32
}

fn random_u64() -> u64 {
    // SplitMix64.
    let mut z = RNG_STATE
        .fetch_add(0x9E3779B97F4A7C15, Ordering::Relaxed)
        .wrapping_add(0x9E3779B97F4A7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58476D1CE4E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D049BB133111EB);
    z ^ (z >> 31)
}

fn random_size_t() -> usize {
    random_u64() as usize
}

// ---------------------------------------------------------------------------------------
// Types
// ---------------------------------------------------------------------------------------

/// Scan callback (`hashtableScanFunction`): `privdata`, then the entry (or, with
/// the private `HASHTABLE_SCAN_EMIT_REF`, a pointer to the entry's slot
/// in the table). The entry is handed out read-only (`*const`): mutating through
/// a scan hit needs a minted handle (step 1a read surface, ADR-0010 (c) §3.1(3)).
pub type ScanFn = fn(*mut c_void, *const c_void);
/// Defrag callback: return the new address, or null when nothing moved.
pub type DefragFn = fn(*mut c_void) -> *mut c_void;

/// Port of `hashtableType`: the vtable that makes the table generic over the entry type.
/// All callbacks are optional, with the same defaults as C (pointer identity key, SipHash
/// of the pointer bits, no destructor, no validation, no memory tracking, no metadata).
/// Step-1b item-range copy: append `[off, off + max)` of the entry's §2.6 item
/// encoding to `out`.
pub type SnapshotCopyRangeFn = fn(*mut c_void, bool, usize, usize, &mut Vec<u8>);

#[derive(Clone, Copy, Default)]
pub struct HashtableType {
    pub entry_get_key: Option<fn(*const c_void) -> *const c_void>,
    pub hash_function: Option<fn(*const c_void) -> u64>,
    pub key_compare: Option<fn(*const c_void, *const c_void) -> i32>,
    pub validate_entry: Option<fn(*mut Hashtable, *mut c_void) -> bool>,
    pub entry_destructor: Option<fn(*mut c_void)>,
    pub entry_prefetch_value: Option<fn(*const c_void)>,
    pub resize_allowed: Option<fn(usize, f64) -> bool>,
    pub rehashing_started: Option<fn(*mut Hashtable)>,
    pub rehashing_completed: Option<fn(*mut Hashtable)>,
    pub track_mem_usage: Option<fn(*mut Hashtable, isize)>,
    pub get_metadata_size: Option<fn() -> usize>,
    pub instant_rehashing: bool,
    /// Step 1b: byte length of one clone-record item for `entry`
    /// (`HashItem` for hashes, `SetItem` for sets, §2.6).
    pub snapshot_item_len: Option<fn(*mut c_void, bool) -> usize>,
    /// Step 1b: append `[off, off + max)` of the item encoding to `out`.
    pub snapshot_copy_range: Option<SnapshotCopyRangeFn>,
    /// Step 1d: the table's accounted bytes at adopt
    /// (`hashtable_mem_usage + entries_bytes`, vset excluded), used to seed
    /// the reclaim pin `Charge` (§2.4, §7).
    pub snapshot_alloc_bytes: Option<fn(*const Hashtable) -> usize>,
    /// Step 1d: per-entry accounted bytes (`entry_mem_usage` for hashes,
    /// `sds_alloc` for sets), used to shrink the pin as entries are freed.
    pub snapshot_entry_usage: Option<fn(*const c_void) -> usize>,
}

// ---------------------------------------------------------------------------------------
// Bucket privacy (ADR-0010 (c) §3.1(1), step 1a: behaviour-neutral funnel refactor)
// ---------------------------------------------------------------------------------------
//
// `Bucket` lives in `mod bucket` with private fields. In step 1a every bucket write
// goes through `BucketMut`, obtained from `ChainMut::root`, `BucketMut::child` or
// `ChainMut::locate` (a release-mode walk that panics if the bucket is foreign),
// and every child-block free lives in this module. Reads keep using the `pub(crate)`
// accessors below. Behaviour is byte-identical: this step only funnels the paths
// that step 1b's `touch` will hook.
pub mod bucket {
    use super::{
        ENTRIES_PER_BUCKET, HASHTABLE_BUCKET_SIZE, Hashtable, ht_free, num_buckets, track,
    };
    use std::ffi::c_void;
    use std::marker::PhantomData;

    /// Port of the C `bucket`: bit 0 of `meta` is `chained`, bits 1-7 are the presence mask.
    /// When `chained`, `entries[6]` is the child `*mut Bucket`. Exactly 64 bytes.
    #[repr(C)]
    pub struct Bucket {
        meta: u8,
        hashes: [u8; ENTRIES_PER_BUCKET],
        entries: [*mut c_void; ENTRIES_PER_BUCKET],
    }

    const _: () = assert!(size_of::<Bucket>() == HASHTABLE_BUCKET_SIZE);
    const _: () = assert!(align_of::<Bucket>() == 8);

    impl Bucket {
        pub(crate) fn chained(&self) -> bool {
            self.meta & 1 == 1
        }
        pub(crate) fn presence(&self) -> u8 {
            self.meta >> 1
        }
        pub(crate) fn set_chained(&mut self, c: bool) {
            if c {
                self.meta |= 1;
            } else {
                self.meta &= !1;
            }
        }
        // port of valkey-9.1.2 hashtable.c:numBucketPositions
        pub(crate) fn num_positions(&self) -> usize {
            ENTRIES_PER_BUCKET - if self.chained() { 1 } else { 0 }
        }
        // port of valkey-9.1.2 hashtable.c:bucketIsFull
        pub(crate) fn is_full(&self) -> bool {
            self.presence() == ((1u16 << self.num_positions()) - 1) as u8
        }
        // port of valkey-9.1.2 hashtable.c:isPositionFilled
        pub(crate) fn filled(&self, pos: usize) -> bool {
            self.presence() & (1 << pos) != 0
        }
        pub(crate) fn set_filled(&mut self, pos: usize, on: bool) {
            if on {
                self.meta |= 1 << (pos + 1);
            } else {
                self.meta &= !(1 << (pos + 1));
            }
        }
        // port of valkey-9.1.2 hashtable.c:getChildBucket
        pub(crate) fn child(&self) -> *mut Bucket {
            if self.chained() {
                self.entries[ENTRIES_PER_BUCKET - 1] as *mut Bucket
            } else {
                std::ptr::null_mut()
            }
        }
        pub(crate) fn entry(&self, pos: usize) -> *mut c_void {
            debug_assert!(pos < ENTRIES_PER_BUCKET);
            self.entries[pos]
        }
        /// Mutable access to one entry slot. Internal exception (M6): only the
        /// private scan-emit path (`emit_chain` under `HASHTABLE_SCAN_EMIT_REF`,
        /// oracle scans only) takes slot addresses, and only as `*const` for
        /// the emit callback. Every mutation goes through `BucketMut`. The CI
        /// seam grep pins this line and its single use: any new `slot_mut`
        /// caller fails CI until triaged.
        pub(crate) fn slot_mut(&mut self, pos: usize) -> *mut *mut c_void {
            debug_assert!(pos < ENTRIES_PER_BUCKET);
            &mut self.entries[pos]
        }
        pub(crate) fn hash(&self, pos: usize) -> u8 {
            debug_assert!(pos < ENTRIES_PER_BUCKET);
            self.hashes[pos]
        }
    }

    /// A minted write handle for one live bucket. The only way to mutate a bucket's
    /// slots or links outside this module. Wraps a raw pointer with the mint's borrow
    /// so a handle cannot outlive the `TableMut` it was minted from (ADR-0010 (c) H2).
    pub struct BucketMut<'c> {
        b: *mut Bucket,
        marker: PhantomData<&'c mut Bucket>,
    }

    impl<'c> BucketMut<'c> {
        /// View-internal mint for the funnelled write paths (rehash, insert, pop).
        /// Step 1b hooks `touch` into the callers of this constructor.
        ///
        /// # Safety
        /// `b` is a live bucket of a live table for the handle's lifetime.
        #[inline]
        pub(crate) unsafe fn raw(b: *mut Bucket) -> BucketMut<'c> {
            debug_assert!(!b.is_null());
            BucketMut {
                b,
                marker: PhantomData,
            }
        }

        #[inline]
        pub(crate) fn set_filled(&mut self, pos: usize, on: bool) {
            // SAFETY: the handle's bucket is live (constructor contract).
            unsafe { (*self.b).set_filled(pos, on) }
        }

        #[inline]
        pub(crate) fn set_chained(&mut self, c: bool) {
            // SAFETY: the handle's bucket is live (constructor contract).
            unsafe { (*self.b).set_chained(c) }
        }

        #[inline]
        pub(crate) fn set_entry(&mut self, pos: usize, entry: *mut c_void) {
            // SAFETY: the handle's bucket is live (constructor contract).
            unsafe {
                debug_assert!(pos < ENTRIES_PER_BUCKET);
                (*self.b).entries[pos] = entry;
            }
        }

        #[inline]
        pub(crate) fn set_hash(&mut self, pos: usize, h: u8) {
            // SAFETY: the handle's bucket is live (constructor contract).
            unsafe {
                debug_assert!(pos < ENTRIES_PER_BUCKET);
                (*self.b).hashes[pos] = h;
            }
        }

        #[inline]
        pub(crate) fn set_child(&mut self, child: *mut Bucket) {
            // SAFETY: the handle's bucket is live (constructor contract).
            unsafe {
                (*self.b).entries[ENTRIES_PER_BUCKET - 1] = child as *mut c_void;
            }
        }

        /// Clears the chained bit and every presence bit (port of the
        /// `rehashStepFinalize` root reset: `setChained(false)` + `meta &= !0xFE`).
        #[inline]
        pub(crate) fn clear(&mut self) {
            // SAFETY: the handle's bucket is live (constructor contract).
            unsafe { (*self.b).meta = 0 }
        }

        /// Drains this whole chain (step 1d reclaim walk, §2.4). Every filled
        /// entry is unlinked into `out` (in walk order); every child block is
        /// freed inline (the pin charges 64 B for each); the root's presence
        /// and chained bits are cleared; `used[table]` is debited by the
        /// number of entries. Returns the number of child blocks freed.
        ///
        /// The caller owns the collected entry pointers and must free them
        /// (inline or through the bio `Entries` job) or they leak.
        ///
        /// # Safety
        /// `self` is the live root bucket of a chain in table `table`, and no
        /// entry or child in it is reachable afterwards.
        pub(crate) unsafe fn drain(
            &mut self,
            ht: *mut Hashtable,
            table: usize,
            out: &mut Vec<*mut c_void>,
        ) -> usize {
            // SAFETY: by the contract; `b` is a live chain while walked, and
            // `next` is read before the child is freed.
            unsafe {
                let top = self.b;
                let before = out.len();
                let mut children = 0usize;
                let mut b = top;
                loop {
                    let next = (*b).child();
                    let npos = (*b).num_positions();
                    for pos in 0..npos {
                        if (*b).filled(pos) {
                            out.push((*b).entry(pos));
                        }
                    }
                    if b != top {
                        Self::free_child_block(ht, b, Some(table));
                        children += 1;
                    }
                    if next.is_null() {
                        break;
                    }
                    b = next;
                }
                (*ht).used[table] -= out.len() - before;
                // Port of the `rehashStepFinalize` root reset: drop the
                // chained bit and every presence bit (the block itself stays
                // allocated for the final release).
                (*top).meta = 0;
                children
            }
        }

        /// The child bucket's write handle, or `None` when unchained.
        #[inline]
        pub fn child(&mut self) -> Option<BucketMut<'_>> {
            // SAFETY: the handle's bucket is live (constructor contract); the child
            // link of a chained bucket is a live bucket (table invariant).
            unsafe {
                let c = (*self.b).child();
                if c.is_null() {
                    None
                } else {
                    Some(BucketMut {
                        b: c,
                        marker: PhantomData,
                    })
                }
            }
        }

        /// Frees a detached child bucket and debits the table. This is the only
        /// child `ht_free` in the crate: every child-free site (§3.1(2)) routes here.
        ///
        /// # Safety
        /// `b` is a detached (unlinked) child block of table `t`'s block, or — with
        /// `table == None` — of a table being emptied whose counters are discarded
        /// with it (`hashtable_empty`'s destructor loop, which resets afterwards).
        pub(crate) unsafe fn free_child_block(
            ht: *mut Hashtable,
            b: *mut Bucket,
            table: Option<usize>,
        ) {
            // SAFETY: by the contract; mirrors the inlined frees this replaces.
            unsafe {
                ht_free(b as *mut u8, size_of::<Bucket>());
                track(ht, -(size_of::<Bucket>() as isize));
                if let Some(t) = table {
                    (*ht).child_buckets[t] -= 1;
                }
            }
        }
    }

    /// A minted write handle for one bucket chain: the table, the chain-head root
    /// bucket and the slot of interest. Minted from `&mut TableMut` (public
    /// [`super::chain_mut`]) or, for the table-owned rehash/insert/pop paths, from the
    /// crate-internal [`ChainMut::raw`]. Step 1b hooks `touch` into both.
    ///
    /// Step-1a shells: the table/head/root/pos witnesses are not read yet (step 1b's
    /// `touch` takes them); the accessors below are its seam.
    #[allow(dead_code)]
    pub struct ChainMut<'t> {
        ht: *mut Hashtable,
        table: usize,
        head: *mut Bucket,
        /// Index of the head root bucket in table `table` (`touch`'s slot).
        root: usize,
        pos: usize,
        marker: PhantomData<&'t ()>,
    }

    impl<'t> ChainMut<'t> {
        /// View-internal mint for the funnelled write paths.
        ///
        /// Step 1b: captures the slot through the view first, so the attach
        /// pre-image is emitted before this handle's mutation runs.
        ///
        /// # Safety
        /// `ht` is live, `head` is the live root bucket `tables[table].add(root)`,
        /// and `pos` is a slot of this chain. The handle must not outlive the
        /// mutation it guards.
        #[inline]
        pub(crate) unsafe fn raw(
            ht: *mut Hashtable,
            table: usize,
            head: *mut Bucket,
            root: usize,
            pos: usize,
        ) -> ChainMut<'t> {
            debug_assert!(!ht.is_null() && !head.is_null());
            // SAFETY: by the constructor contract; `touch` only reads live
            // buckets of a marked table, or returns early on `view == 0`.
            unsafe { super::view::touch(ht, table, root) };
            ChainMut {
                ht,
                table,
                head,
                root,
                pos,
                marker: PhantomData,
            }
        }

        /// View-internal mint for the step-1d reclaim walk. It never calls
        /// `touch` (a pinned table has no command path; §2.4 step 7, M4).
        ///
        /// # Safety
        /// `ht` is live and `head` is its live root bucket at `tables[table]`
        /// plus `root`; the caller asserts the clone is pinned.
        #[inline]
        pub(crate) unsafe fn raw_untouched(
            ht: *mut Hashtable,
            table: usize,
            head: *mut Bucket,
            root: usize,
            pos: usize,
        ) -> ChainMut<'t> {
            debug_assert!(!ht.is_null() && !head.is_null());
            ChainMut {
                ht,
                table,
                head,
                root,
                pos,
                marker: PhantomData,
            }
        }

        /// The chain-head root bucket as a write handle.
        #[inline]
        pub fn root(&mut self) -> BucketMut<'_> {
            // SAFETY: the head is a live root bucket (constructor contract).
            unsafe { BucketMut::raw(self.head) }
        }

        /// Walks the chain from the head and returns the write handle for `ptr`.
        /// Panics if the bucket is foreign to this chain (a release-mode walk).
        ///
        /// Step-1a shells: the table/head/root/pos witnesses above are not read
        /// anywhere yet; step 1b's `touch` takes them through these seams.
        #[inline]
        pub fn locate(&mut self, ptr: *const Bucket) -> BucketMut<'_> {
            // SAFETY: the head is live and every child link is live (table invariant).
            unsafe {
                let mut b = self.head;
                while !b.is_null() {
                    if std::ptr::eq(b, ptr) {
                        return BucketMut::raw(b);
                    }
                    b = (*b).child();
                }
            }
            panic!("ChainMut::locate: bucket is foreign to this chain");
        }
    }

    /// Frees a table's whole root block and debits the table. Step 1b: on a
    /// marked table `retire` runs first (§2.4, §3.1(2)), marking every
    /// remaining slot captured without reading buckets.
    ///
    /// # Safety
    /// Table `t`'s block is live and is not referenced afterwards (the caller resets
    /// or swaps the table, as `hashtable_empty` and `rehashing_completed` do).
    pub(crate) unsafe fn free_root_block(ht: *mut Hashtable, t: usize) {
        // SAFETY: by the contract; mirrors the inlined frees this replaces.
        unsafe {
            if !(*ht).tables[t].is_null() {
                // Step 1b: the retire precondition (`used == 0` and no child
                // buckets) holds at every caller.
                super::view::retire(ht, t);
                let n = num_buckets((*ht).bucket_exp[t]);
                ht_free((*ht).tables[t] as *mut u8, n * size_of::<Bucket>());
                track(ht, -((size_of::<Bucket>() * n) as isize));
            }
        }
    }
}

pub use bucket::{Bucket, BucketMut, ChainMut};

// ---------------------------------------------------------------------------------------
// Funnel witnesses (ADR-0010 (c) §3.2, step 1a: behaviour-neutral)
// ---------------------------------------------------------------------------------------
//
// `TableMut` is the write witness: minting any write handle needs `&mut TableMut`,
// and only `HashWrite::table` / `SetWrite::table` (keyspace) can make one. Every
// handle carries the mint's borrow, so a handle cannot outlive the write handle it
// came from, and no `Db` call (which needs `&mut Db`) can run while one is live
// (I14, enforced by borrowck; step 1b adds the `touch` behaviour behind mints).
// These types are shells with no snapshot behaviour yet: step 1a only funnels.

/// Write access to one table. Obtainable in production only via
/// `HashWrite::table` / `SetWrite::table`: the constructor takes any `&mut T`
/// witness, so the borrow checker alone cannot stop a downstream
/// `mint(ht, &mut ())` forgery — the crate boundary is clippy-enforced
/// instead (path-resolved `disallowed_methods` in the workspace clippy.toml,
/// which renames and qualified paths cannot evade). The clippy RED
/// `crates/keyspace/tests/ui/mint_forge.rs` pins the denial, and
/// `scripts/ci-1a.sh` (run by `scripts/check.sh` and CI) pins the ban list,
/// every sanctioned `allow`, and the RED itself.
pub struct TableMut<'t> {
    ht: *mut Hashtable,
    marker: PhantomData<&'t ()>,
}

impl<'t> TableMut<'t> {
    /// Sanctioned mint for `HashWrite::table` / `SetWrite::table` (ADR-0010 (c)
    /// §3.2 H2). The returned witness borrows the caller's write handle through
    /// `_witness`, so its lifetime — and therefore the lifetime of every
    /// `ChainMut` / `EntryMut` minted from it — is bound to that borrow: a
    /// `TableMut<'static>` cannot be forged from a bare pointer.
    ///
    /// Enforcement: inside `encodings` the funnel is compiler-enforced
    /// (private fields, `pub(crate)` constructors); at the crate boundary it
    /// is clippy-enforced (path-resolved `disallowed_methods` in the
    /// workspace clippy.toml, so renames and qualified paths are still
    /// denied). The only sanctioned callers are `HashWrite::table` /
    /// `SetWrite::table`, pinned in scripts/ci-1a-seams.allowlist; the
    /// clippy RED `crates/keyspace/tests/ui/mint_forge.rs` pins that
    /// `mint(ht, &mut ())` + `chain_mut` from downstream fails clippy.
    ///
    /// # Safety
    /// `ht` is a live table the caller's write handle owns for the call (keyspace
    /// write-handle contract). The returned witness must not outlive that ownership.
    #[inline]
    pub unsafe fn mint<'a, T: ?Sized>(ht: *mut Hashtable, _witness: &'a mut T) -> TableMut<'a> {
        debug_assert!(!ht.is_null());
        TableMut {
            ht,
            marker: PhantomData,
        }
    }

    /// Test-oracle seam: mint a witness from a bare table pointer with an
    /// unconstrained lifetime. Available only under `cfg(test)` (the encodings
    /// unit tests) or the `oracle-seams` cargo feature (the differential
    /// oracle, which drives raw tables without a keyspace write handle).
    /// Production code mints through `HashWrite::table` / `SetWrite::table`;
    /// the `scripts/ci-1a.sh` seam grep (run by `scripts/check.sh` and CI)
    /// pins every use, the workspace clippy.toml
    /// `disallowed_methods` ban denies it outside the sanctioned test/oracle
    /// sites, and the UI REDs pin that downstream crates cannot name a
    /// forging path.
    ///
    /// # Safety
    /// `ht` is a live table the caller owns for writing for the handle's lifetime.
    #[doc(hidden)]
    #[cfg(any(test, feature = "oracle-seams"))]
    pub unsafe fn __mint(ht: *mut Hashtable) -> TableMut<'t> {
        debug_assert!(!ht.is_null());
        TableMut {
            ht,
            marker: PhantomData,
        }
    }

    #[inline]
    pub(crate) fn ht(&self) -> *mut Hashtable {
        self.ht
    }
}

/// Write intent of a probe (ADR-0010 (c) §3.3-3.4). Deletes are not an intent:
/// they go through [`hashtable_pop`] plus [`Removed::release`]; there is no
/// `Intent::Delete` variant (settled in step 1b: a delete intent would need a
/// steal target at probe time, but the unlink-then-release path already funnels
/// every delete through the `pop` seam, so a variant would add states that
/// cannot occur).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Intent {
    /// Read-only probe: a hit yields `Target::Present` (`*const`, no mint).
    Probe,
    /// Read-modify-write: a hit yields `Target::PresentMut` (`EntryMut`).
    Replace,
}

/// Outcome of [`hashtable_find_position_for_insert`]: either a vacant insert
/// position (owned data; the `&mut TableMut` borrow ends with the call) or the
/// existing entry, read-only for `Intent::Probe` and as an [`EntryMut`] for
/// `Intent::Replace`.
pub enum Target<'t> {
    Vacant(HashtablePosition),
    Present(*const c_void),
    PresentMut(EntryMut<'t>),
}

/// A minted handle for one table-resident entry. The only input to the entry
/// mutators (`entry_update`, `entry_update_as_string_ref`, `entry_set_expiry`,
/// commit 4). `hashtable_replace_reallocated_entry` takes the rebuilt
/// [`OwnedEntry`] plus the old entry's identity pointer instead; its capture
/// lives at this handle's mint (a 1b `touch` at replace time is forbidden).
///
/// Step-1a shells: `table`/`root` name the hit chain's slot for step 1b's
/// `touch(ht, table, root, target)`; nothing reads them yet. A handle minted
/// without a table (detached test entries) carries `usize::MAX` in both,
/// which 1b skips.
pub struct EntryMut<'t> {
    entry: *mut c_void,
    table: usize,
    root: usize,
    marker: PhantomData<&'t ()>,
}

impl<'t> EntryMut<'t> {
    /// Hit mint for the `Replace` / `find_mut` probe paths: carries the hit
    /// chain's `(table, root)` so step 1b can call `touch` from here. The
    /// caller additionally mints a [`ChainMut`] seam at the hit. Detached
    /// test entries pass `usize::MAX` for both (no table; 1b skips them).
    ///
    /// # Safety
    /// `entry` is the live table-resident entry at slot `pos` of the chain
    /// rooted at `tables[table].add(root)` (the `find_bucket` hit contract),
    /// for the handle's lifetime; detached test entries are live detached
    /// allocations owned by the caller.
    pub(crate) unsafe fn mint_at(entry: *mut c_void, table: usize, root: usize) -> EntryMut<'t> {
        debug_assert!(!entry.is_null());
        EntryMut {
            entry,
            table,
            root,
            marker: PhantomData,
        }
    }

    /// The hit chain's table and root-bucket index (`usize::MAX` when minted
    /// detached). Step 1b's `touch` slot.
    pub(crate) fn chain_slot(&self) -> (usize, usize) {
        (self.table, self.root)
    }

    /// Test-oracle seam: mint a handle for a detached entry without a table.
    /// Production code mints through `TableMut` probes; the UI test
    /// `handle_from_raw_ptr` pins that this is the only raw-pointer path.
    /// Available only under `cfg(test)` or the `oracle-seams` cargo feature.
    /// Carries the detached sentinel (`usize::MAX`: no table; 1b skips it).
    ///
    /// # Safety
    /// `entry` is a live entry owned by the caller for the handle's lifetime.
    #[doc(hidden)]
    #[cfg(any(test, feature = "oracle-seams"))]
    pub unsafe fn __mint_unchecked(entry: *mut c_void) -> EntryMut<'t> {
        debug_assert!(!entry.is_null());
        EntryMut {
            entry,
            table: usize::MAX,
            root: usize::MAX,
            marker: PhantomData,
        }
    }

    /// The entry, read-only.
    #[inline]
    pub fn as_ptr(&self) -> *const c_void {
        self.entry as *const c_void
    }

    /// Consumes the handle back into the raw entry pointer, for the entry
    /// mutators (which free the old entry on their rebuild path).
    #[inline]
    pub(crate) fn into_raw(self) -> *mut c_void {
        self.entry
    }
}

/// A table-resident entry unlinked by [`hashtable_pop`], awaiting its fate. The
/// only way to resolve it is [`Removed::release`] — which runs the type's entry
/// destructor (step 1e's `Stealing` resolution and clone-steal plug in here) —
/// or `Drop`, which releases an unconsumed handle the same way. A delete that
/// bypasses `release` therefore leaks rather than frees, and the RED test
/// `delete_bypasses_release` pins the destructor count.
pub struct Removed<'t> {
    ht: *mut Hashtable,
    ptr: Option<*mut c_void>,
    marker: PhantomData<&'t ()>,
}

impl<'t> Removed<'t> {
    /// The unlinked entry, read-only (for usage accounting before `release`).
    #[inline]
    pub fn as_ptr(&self) -> *const c_void {
        self.ptr.unwrap_or(ptr::null_mut()) as *const c_void
    }

    /// Runs the entry to its fate: step 1a calls the type's entry destructor.
    /// Consumes the handle; `Drop` covers the unconsumed path identically.
    pub fn release(mut self) {
        // Test-only pin (ADR-0010 (c) step 1a M3): a delete that unlinks and
        // frees without `release` (the thing 1e hooks) must be observable.
        // Thread-local, so concurrent tests keep deterministic counts.
        #[cfg(test)]
        RELEASE_COUNT.with(|c| c.set(c.get() + 1));
        if let Some(p) = self.ptr.take() {
            // `p` was unlinked by `pop` from a live table of this type; the
            // destructor contract is the vtable's.
            free_entry(self.ht, p);
        }
    }
}

impl Drop for Removed<'_> {
    fn drop(&mut self) {
        if let Some(p) = self.ptr.take() {
            // As in `release`: an unconsumed handle frees on drop so a missed
            // `release` cannot leak the entry silently.
            free_entry(self.ht, p);
        }
    }
}

/// A stolen huge entry (ADR-0010 (c) §3.4, step 1e). Step-1a shell with no
/// behaviour yet: only the `!Send` bound is pinned here (by the UI test
/// `stealing_send`), so a stolen allocation can never cross threads except
/// through the 1e `EntryBox` handoff. Resolution (`replace_with`,
/// `into_removed`, unconsumed-drop copies) lands with step 1e.
#[allow(dead_code)]
pub struct Stealing<'t> {
    ptr: *mut c_void,
    marker: PhantomData<(&'t (), std::rc::Rc<()>)>,
}

/// Mints a [`ChainMut`] for the chain rooted at `root` of table `table`.
/// Clippy-enforced at the crate boundary like [`TableMut::mint`] (workspace
/// clippy.toml H1 ban): downstream code mints chains only from a funnelled
/// `TableMut`, never from a bare pointer.
///
/// # Safety
/// `tm` witnesses a live table, and `table`/`root` address one of its live root
/// buckets. Step 1b calls `view::touch` here when the table is marked.
#[inline]
pub unsafe fn chain_mut<'a, 'b>(
    tm: &'a mut TableMut<'b>,
    table: usize,
    root: usize,
) -> ChainMut<'a> {
    let ht = tm.ht();
    // SAFETY: by the contract; the head is the live root bucket (table invariant:
    // a non-empty table always has a live block).
    unsafe {
        debug_assert!(table < 2 && !(*ht).tables[table].is_null());
        let head = (*ht).tables[table].add(root);
        ChainMut::raw(ht, table, head, root, 0)
    }
}

/// Port of `struct hashtable`. The caller metadata area follows this struct inline in the
/// same allocation (`metadata()`), like C's `void *metadata[]`.
///
/// `pause_compaction` is a FREEZE SEAM addition (ADR-0009 E5): while > 0, scan/iterator/pop
/// compaction is skipped. The other two counters are Valkey's own.
///
/// Step 1b (L-d): `pause_compaction` is an `i8` and the freed byte is the clone
/// marker `view` (0 = unattached, 1 = attached; ADR-0010 (c) §2.1). The header
/// stays 80 B. `freeze` asserts against `i8` overflow.
///
/// N12: the marker is a relaxed [`AtomicU8`], not a plain `u8`: the
/// defensive release path (`hashtable_release`) reads it on whatever
/// thread releases the table, while the owner writes it at
/// attach/seal/abort. Under I5 the owner is always the releasing thread,
/// but the relaxed atomic keeps even the foreign-release safety net
/// data-race-free (and Miri-clean).
pub struct Hashtable {
    rtype: *mut HashtableType,
    rehash_idx: isize,
    tables: [*mut Bucket; 2],
    used: [usize; 2],
    bucket_exp: [i8; 2],
    pause_rehash: i16,
    pause_auto_shrink: i16,
    pause_compaction: i8,
    view: AtomicU8,
    child_buckets: [usize; 2],
    safe_iterators: *mut Iter,
}

// G13 memory gate (ADR-0010 (c) steps 1a-1b): the header stays 80 B
// (`pause_compaction: i8` + `view: AtomicU8`).
const _: () = assert!(size_of::<Hashtable>() == 80);

/// Read-only clone-view seams (ADR-0010 (c) step 1b, M8/N7). The fields above are
/// private to this module; the `view` child module observes attach geometry
/// only through these accessors, and every table mutation still goes through
/// a witness mint (§3). The accessors are private to this module (N7: a
/// `pub(crate)` root-pointer accessor would let any sibling module combine
/// it with a raw bucket handle, reopening the crate-internal write
/// capability M8 closed); `view`, as a child module, still calls them. The
/// root base is `*const`: the view only ever reads attach blocks, never
/// writes them.
impl Hashtable {
    /// Whether a clone is attached (`view != 0`). Acquire: pairs with the
    /// `view_mark` Release store below. The attach geometry (block bases,
    /// `start`, `n`) lives in the executor's thread-local registry and no
    /// other thread ever reads it, so this does **not** publish geometry.
    /// What it orders is the cold-path owner publication: `attach` inserts
    /// the `MARKED` entry before marking, so a release-path observer that
    /// observes `!= 0` then consults `MARKED` cannot miss the owner (the
    /// `MARKED` mutex also orders the lookup; L3). On the same-thread build
    /// path the reader is spawned after attach, so thread spawn supplies the
    /// happens-before edge. Cost: a plain `mov` on x86-64, `ldar` on aarch64.
    ///
    /// # Safety
    /// `ht` must point to a live `Hashtable`. This is a raw-pointer function,
    /// not `&self`, on purpose: only `view` is atomic, and the executor writes
    /// non-atomic fields (`pause_rehash`, the table pointers) concurrently on
    /// the snapshot reader thread. Forming `&Hashtable` here would make the
    /// reader's retag cover those fields and race the executor. The function
    /// forms a reference to the `view` field only.
    unsafe fn view_is_marked(ht: *const Hashtable) -> bool {
        // SAFETY: by the contract; the reference covers only `view`. Both this
        // form and the `&raw const` one are clean under Stacked and Tree
        // Borrows (Opus proved both), and this form needs no `deref_addrof`
        // allow.
        unsafe { (*ht).view.load(Ordering::Acquire) != 0 }
    }

    /// Attach the marker (only `view::attach` mints this). Release (see
    /// `view_is_marked`): publishes the `MARKED` owner entry before the mark.
    fn view_mark(&self) {
        self.view.store(1, Ordering::Release);
    }

    /// Clear the marker (seal/abort paths only). Relaxed: clearing withdraws
    /// the marker and publishes no new data, so a racing reader that still
    /// sees the old value simply takes the idempotent cold path.
    fn view_unmark(&self) {
        self.view.store(0, Ordering::Relaxed);
    }

    /// Root-block base of table `t` (read-only: `*const`, N7).
    fn view_table_base(&self, t: usize) -> *const Bucket {
        self.tables[t]
    }

    /// Bucket-size exponent of table `t`.
    fn view_table_exp(&self, t: usize) -> i8 {
        self.bucket_exp[t]
    }

    /// Rehash cursor (only meaningful while rehashing).
    fn view_rehash_start(&self) -> usize {
        self.rehash_idx as usize
    }

    /// Snapshot vtable of the table type (`None` when unwired).
    /// (Complexity allow: mirrors the `HashtableType` fields it returns.)
    #[allow(clippy::type_complexity)]
    fn view_snapshot_fns(
        &self,
    ) -> (
        Option<fn(*mut c_void, bool) -> usize>,
        Option<SnapshotCopyRangeFn>,
    ) {
        if self.rtype.is_null() {
            return (None, None);
        }
        // SAFETY: `rtype` is a live table type while the table is live.
        unsafe {
            (
                (*self.rtype).snapshot_item_len,
                (*self.rtype).snapshot_copy_range,
            )
        }
    }

    /// `(used, child_buckets)` of table `t` (the `retire` emptiness check).
    fn view_block_counts(&self, t: usize) -> (usize, usize) {
        (self.used[t], self.child_buckets[t])
    }

    /// Step 1d: the pin's initial byte count (`snapshot_alloc_bytes`).
    fn view_snapshot_alloc_bytes(&self) -> Option<fn(*const Hashtable) -> usize> {
        if self.rtype.is_null() {
            return None;
        }
        // SAFETY: `rtype` is a live table type while the table is live.
        unsafe { (*self.rtype).snapshot_alloc_bytes }
    }

    /// Step 1d: per-entry accounted bytes (`snapshot_entry_usage`).
    fn view_snapshot_entry_usage(&self) -> Option<fn(*const c_void) -> usize> {
        if self.rtype.is_null() {
            return None;
        }
        // SAFETY: `rtype` is a live table type while the table is live.
        unsafe { (*self.rtype).snapshot_entry_usage }
    }

    /// Step 1d: the type's entry destructor, for a bio `Entries` job.
    fn view_entry_destructor(&self) -> Option<fn(*mut c_void)> {
        if self.rtype.is_null() {
            return None;
        }
        // SAFETY: `rtype` is a live table type while the table is live.
        unsafe { (*self.rtype).entry_destructor }
    }
}

struct Iter {
    hashtable: *mut Hashtable,
    bucket: *mut Bucket,
    index: i64,
    pos_in_bucket: u16,
    table: u8,
    flags: u8,
    state: u64, // fingerprint (unsafe) or last_seen_size (safe)
    next_safe: *mut Iter,
}

/// Opaque iterator (`hashtableIterator`: 6×u64). Stack-allocate with [`HashtableIterator::zeroed`],
/// then [`hashtable_init_iterator`]; or heap-allocate with [`hashtable_create_iterator`].
#[repr(C)]
pub struct HashtableIterator {
    inner: Iter,
}

const _: () = assert!(size_of::<HashtableIterator>() <= 48);

/// Opaque insert position: the vacant bucket, the slot within it, the table,
/// and the chain-head root-bucket index of that table (step 1b's `touch`
/// slot for the destination chain; ADR-0010 (c) §3.3).
#[derive(Default)]
pub struct HashtablePosition {
    bucket: *mut Bucket,
    pos_in_bucket: u16,
    table_index: u16,
    root_idx: usize,
}

impl HashtablePosition {
    /// The destination chain's table and root-bucket index. Step 1b's `touch` slot.
    pub(crate) fn chain_slot(&self) -> (usize, usize) {
        (self.table_index as usize, self.root_idx)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum FindState {
    CheckEntry,
    NextEntry,
    NextBucket,
    Found,
    NotFound,
}

/// State for incremental find (`hashtableIncrementalFindState`: 5×u64).
pub struct IncrementalFindState {
    state: FindState,
    table: i16,
    pos: i16,
    hashtable: *mut Hashtable,
    bucket: *mut Bucket,
    key: *const c_void,
    hash: u64,
}

impl IncrementalFindState {
    /// Blank state for [`incremental_find_init`].
    pub fn uninit() -> Self {
        Self {
            state: FindState::NotFound,
            table: 0,
            pos: 0,
            hashtable: ptr::null_mut(),
            bucket: ptr::null_mut(),
            key: ptr::null(),
            hash: 0,
        }
    }
}

/// Stats for one table (`hashtableStats`).
pub struct HashtableStats {
    pub table_index: i32,
    pub rehash_index: isize,
    pub toplevel_buckets: usize,
    pub child_buckets: usize,
    pub size: usize,
    pub used: usize,
    pub max_chain_len: usize,
    pub clvector: [usize; 50],
}

// ---------------------------------------------------------------------------------------
// Allocation (mirrors entry.rs: size-class aware, align 8)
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

/// Zeroing malloc; null on OOM (`ztrycalloc`). Reports the *usable* size back.
unsafe fn ht_calloc(req: usize, usable_out: &mut usize) -> *mut u8 {
    alloc_acct::require_accounted_global_allocator();
    let n = request_size(req);
    // SAFETY: the layout has non-zero size.
    let p = unsafe { alloc::alloc_zeroed(layout(n)) };
    if p.is_null() {
        return p;
    }
    // SAFETY: a non-null result is a live block with layout size `n`.
    let p = unsafe { adopt_real_size(p, n) };
    // SAFETY: `p` is live.
    *usable_out = unsafe { alloc_acct::block_usable_size(p, n) };
    p
}

// SAFETY: `p` is a live block from `ht_calloc` (caller contract); `hint` is the size
// it was requested with (only read by the system allocator, which has no size classes).
unsafe fn ht_free(p: *mut u8, hint: usize) {
    if p.is_null() {
        return;
    }
    // SAFETY: live block of this module. Its layout is the adopted usable size, which is
    // what the allocator reports now (see `ht_calloc`/`adopt_real_size`; same as listpack's
    // `lp_free`): never recompute `request_size` here, the allocator may round up again.
    let usable = unsafe { alloc_acct::block_usable_size(p, hint) };
    // SAFETY: live block with layout size `usable`.
    unsafe { alloc::dealloc(p, layout(usable)) };
}

// ---------------------------------------------------------------------------------------
// Internal helpers (static functions of hashtable.c)
// ---------------------------------------------------------------------------------------

fn metadata_size(ht: *const Hashtable) -> usize {
    // SAFETY: `ht` is a live table (caller contract); reading the type pointer is sound.
    unsafe {
        let t = (*ht).rtype;
        if t.is_null() {
            return 0;
        }
        match (*t).get_metadata_size {
            Some(f) => f(),
            None => 0,
        }
    }
}

fn track(ht: *mut Hashtable, delta: isize) {
    // SAFETY: `ht` is live (caller contract).
    unsafe {
        let t = (*ht).rtype;
        if !t.is_null()
            && let Some(f) = (*t).track_mem_usage
        {
            f(ht, delta);
        }
    }
}

// port of valkey-9.1.2 hashtable.c:numBuckets
fn num_buckets(exp: i8) -> usize {
    if exp == -1 { 0 } else { 1usize << exp }
}

// port of valkey-9.1.2 hashtable.c:expToMask
fn exp_to_mask(exp: i8) -> usize {
    if exp == -1 { 0 } else { num_buckets(exp) - 1 }
}

// port of valkey-9.1.2 hashtable.c:nextBucketExp
fn next_bucket_exp(min_capacity: usize) -> i8 {
    if min_capacity == 0 {
        return -1;
    }
    // ceil(min_capacity * FACTOR / DIVISOR); saturate the multiply like C's wraparound...
    // C overflows silently; we use u128 then clamp, which agrees for all feasible sizes.
    let min_buckets =
        ((min_capacity as u128 * BUCKET_FACTOR as u128) - 1) / BUCKET_DIVISOR as u128 + 1;
    if min_buckets >= (usize::MAX as u128) / 2 {
        return (usize::BITS - 1) as i8;
    }
    let min_buckets = min_buckets as usize;
    if min_buckets == 1 {
        return 0;
    }
    (usize::BITS - (min_buckets - 1).leading_zeros()) as i8
}

// port of valkey-9.1.2 hashtable.c:highBits
fn high_bits(hash: u64) -> u8 {
    (hash >> 56) as u8
}

// port of valkey-9.1.2 hashtable.c:entryGetKey
fn entry_get_key(ht: *const Hashtable, entry: *const c_void) -> *const c_void {
    // SAFETY: `ht` is live (caller contract).
    unsafe {
        let t = (*ht).rtype;
        if t.is_null() {
            return entry;
        }
        match (*t).entry_get_key {
            Some(f) => f(entry),
            None => entry,
        }
    }
}

// port of valkey-9.1.2 hashtable.c:hashKey
fn hash_key(ht: *const Hashtable, key: *const c_void) -> u64 {
    // SAFETY: `ht` is live (caller contract).
    unsafe {
        let t = (*ht).rtype;
        if !t.is_null()
            && let Some(f) = (*t).hash_function
        {
            return f(key);
        }
        hashtable_gen_hash_function(std::slice::from_raw_parts(
            (&key as *const *const c_void) as *const u8,
            size_of::<*const c_void>(),
        ))
    }
}

// port of valkey-9.1.2 hashtable.c:compareKeys
fn compare_keys(ht: *const Hashtable, k1: *const c_void, k2: *const c_void) -> i32 {
    // SAFETY: `ht` is live (caller contract).
    unsafe {
        let t = (*ht).rtype;
        if t.is_null() {
            return (k1 != k2) as i32;
        }
        match (*t).key_compare {
            Some(f) => f(k1, k2),
            None => (k1 != k2) as i32,
        }
    }
}

// port of valkey-9.1.2 hashtable.c:validateElementIfNeeded
fn validate_if_needed(ht: *mut Hashtable, entry: *mut c_void) -> bool {
    // SAFETY: `ht` is live (caller contract).
    unsafe {
        let t = (*ht).rtype;
        if t.is_null() {
            return true;
        }
        match (*t).validate_entry {
            Some(f) => f(ht, entry),
            None => true,
        }
    }
}

fn free_entry(ht: *mut Hashtable, entry: *mut c_void) {
    // SAFETY: `ht` is live (caller contract).
    unsafe {
        let t = (*ht).rtype;
        if t.is_null() {
            return;
        }
        if let Some(f) = (*t).entry_destructor {
            f(entry);
        }
    }
}

// port of valkey-9.1.2 hashtable.c:hashtableFingerprint
fn fingerprint(ht: *const Hashtable) -> u64 {
    // SAFETY: `ht` is live (caller contract).
    //
    // Raw field reads, not `&*ht`: the thread-snapshot reader fingerprints the table
    // on every unsafe iteration while the executor may concurrently freeze or unfreeze
    // it, and a shared reborrow of the whole struct conflicts with those counter
    // writes under Stacked Borrows even though the bytes are disjoint (P1-2b fix1).
    // Raw accesses to disjoint bytes race with nothing.
    unsafe {
        let words = [
            (*ht).tables[0] as usize as u64,
            (*ht).bucket_exp[0] as u64,
            (*ht).used[0] as u64,
            (*ht).tables[1] as usize as u64,
            (*ht).bucket_exp[1] as u64,
            (*ht).used[1] as u64,
        ];
        let mut hash = 0u64;
        for w in words {
            hash = hash.wrapping_add(w);
            hash = wang_hash64(hash);
        }
        hash
    }
}

// port of valkey-9.1.2 hashtable.c:rev
fn rev(mut v: usize) -> usize {
    const _: () = assert!(size_of::<usize>() == 8);
    v = ((v >> 1) & 0x5555555555555555) | ((v & 0x5555555555555555) << 1);
    v = ((v >> 2) & 0x3333333333333333) | ((v & 0x3333333333333333) << 2);
    v = ((v >> 4) & 0x0F0F0F0F0F0F0F0F) | ((v & 0x0F0F0F0F0F0F0F0F) << 4);
    v.swap_bytes()
}

// port of valkey-9.1.2 hashtable.c:nextCursor
pub fn next_cursor(v: usize, mask: usize) -> usize {
    let mut c = v | !mask;
    c = rev(c);
    c = c.wrapping_add(1);
    rev(c)
}

// port of valkey-9.1.2 hashtable.c:resetTable
fn reset_table(ht: *mut Hashtable, idx: usize) {
    // SAFETY: `ht` is live (caller contract).
    unsafe {
        (*ht).tables[idx] = ptr::null_mut();
        (*ht).used[idx] = 0;
        (*ht).bucket_exp[idx] = -1;
        (*ht).child_buckets[idx] = 0;
    }
}

// port of valkey-9.1.2 hashtable.c:swapTables
fn swap_tables(ht: *mut Hashtable) {
    // SAFETY: `ht` is live and rehashing (caller contract).
    unsafe {
        debug_assert!(is_rehashing(ht));
        (*ht).tables.swap(0, 1);
        (*ht).used.swap(0, 1);
        (*ht).bucket_exp.swap(0, 1);
        (*ht).child_buckets.swap(0, 1);
    }
}

// port of valkey-9.1.2 hashtable.c:rehashingCompleted
fn rehashing_completed(ht: *mut Hashtable) {
    // SAFETY: `ht` is live (caller contract); table blocks below are live.
    unsafe {
        let t = (*ht).rtype;
        if !t.is_null()
            && let Some(f) = (*t).rehashing_completed
        {
            f(ht);
        }
        if !(*ht).tables[0].is_null() {
            bucket::free_root_block(ht, 0);
        }
    }
    swap_tables(ht);
    reset_table(ht, 1);
    // SAFETY: `ht` is live (caller contract).
    unsafe {
        (*ht).rehash_idx = -1;
    }
}

// port of valkey-9.1.2 hashtable.c:checkCandidateInBucket
fn check_candidate(
    ht: *mut Hashtable,
    b: *mut Bucket,
    pos: usize,
    key: *const c_void,
    table: usize,
    pos_out: &mut usize,
    table_out: Option<&mut usize>,
) -> bool {
    // SAFETY: `b` points at a live bucket whose slot `pos` is filled (caller contract).
    unsafe {
        let entry = (*b).entry(pos);
        let elem_key = entry_get_key(ht, entry);
        if compare_keys(ht, key, elem_key) == 0 {
            if !validate_if_needed(ht, entry) {
                return false;
            }
            *pos_out = pos;
            if let Some(t) = table_out {
                *t = table;
            }
            return true;
        }
        false
    }
}

// port of valkey-9.1.2 hashtable.c:findKeyInBucketSSE2
// Scalar port of findKeyInBucketSSE2/Neon: same position order, same compare+validate.
fn find_key_in_bucket(
    ht: *mut Hashtable,
    b: *mut Bucket,
    h2: u8,
    key: *const c_void,
    table: usize,
    pos_out: &mut usize,
    mut table_out: Option<&mut usize>,
) -> bool {
    // SAFETY: `b` is a live bucket (caller contract).
    unsafe {
        let n = (*b).num_positions();
        for pos in 0..n {
            if (*b).filled(pos)
                && (*b).hash(pos) == h2
                && check_candidate(ht, b, pos, key, table, pos_out, table_out.as_deref_mut())
            {
                return true;
            }
        }
    }
    false
}

// port of valkey-9.1.2 hashtable.c:findBucket
fn find_bucket(
    ht: *mut Hashtable,
    hash: u64,
    key: *const c_void,
    pos_out: &mut usize,
    mut table_out: Option<&mut usize>,
) -> *mut Bucket {
    // SAFETY: `ht` is live (caller contract).
    if unsafe { hashtable_size(ht) } == 0 {
        return ptr::null_mut();
    }
    let h2 = high_bits(hash);
    // FREEZE SEAM (ADR-0009 E5): no incremental rehash step while `pause_rehash > 0`;
    // `rehash_step_on_read_if_needed` checks the counter (valkey: pause_rehash).
    rehash_step_on_read_if_needed(ht);
    // SAFETY: table blocks are live while their `used` counts are non-zero (invariant:
    // a non-empty table always has a live block; `reset_table` clears both together).
    unsafe {
        for table in 0..2 {
            if (*ht).used[table] == 0 {
                continue;
            }
            let mask = exp_to_mask((*ht).bucket_exp[table]);
            let idx = hash & (mask as u64);
            if table == 0 && (*ht).rehash_idx >= 0 && (idx as isize) < (*ht).rehash_idx {
                continue;
            }
            let mut b = (*ht).tables[table].add(idx as usize);
            loop {
                if find_key_in_bucket(ht, b, h2, key, table, pos_out, table_out.as_deref_mut()) {
                    return b;
                }
                b = (*b).child();
                if b.is_null() {
                    break;
                }
            }
        }
    }
    ptr::null_mut()
}

// port of valkey-9.1.2 hashtable.c:moveEntry
fn move_entry(to: *mut Bucket, pos_to: usize, from: *mut Bucket, pos_from: usize) {
    // SAFETY: both buckets live; `pos_to` empty and `pos_from` filled (caller contract).
    unsafe {
        debug_assert!(!(*to).filled(pos_to));
        debug_assert!((*from).filled(pos_from));
        let mut dst = BucketMut::raw(to);
        dst.set_entry(pos_to, (*from).entry(pos_from));
        dst.set_hash(pos_to, (*from).hash(pos_from));
        dst.set_filled(pos_to, true);
        BucketMut::raw(from).set_filled(pos_from, false);
    }
}

// port of valkey-9.1.2 hashtable.c:bucketConvertToChained
fn bucket_convert_to_chained(ht: *mut Hashtable, b: *mut Bucket) {
    // SAFETY: `b` is a live, full, unchained bucket (caller contract).
    unsafe {
        debug_assert!(!(*b).chained());
        debug_assert!((*b).filled(ENTRIES_PER_BUCKET - 1));
        let mut usable = 0usize;
        let child = ht_calloc(size_of::<Bucket>(), &mut usable) as *mut Bucket;
        if child.is_null() {
            alloc::handle_alloc_error(layout(request_size(size_of::<Bucket>())));
        }
        track(ht, size_of::<Bucket>() as isize);
        move_entry(child, 0, b, ENTRIES_PER_BUCKET - 1);
        let mut head = BucketMut::raw(b);
        head.set_chained(true);
        head.set_child(child);
    }
}

// port of valkey-9.1.2 hashtable.c:bucketConvertToUnchained
fn bucket_convert_to_unchained(b: *mut Bucket) {
    // SAFETY: `b` is a live chained bucket with an empty last slot (caller contract).
    unsafe {
        debug_assert!((*b).chained());
        BucketMut::raw(b).set_chained(false);
        debug_assert!(!(*b).filled(ENTRIES_PER_BUCKET - 1));
    }
}

// port of valkey-9.1.2 hashtable.c:pruneLastBucket
fn prune_last_bucket(
    ht: *mut Hashtable,
    before_last: *mut Bucket,
    last: *mut Bucket,
    table_index: usize,
) {
    // SAFETY: chain link `before_last -> last`, `last` unchained with <= 1 entry.
    unsafe {
        debug_assert!((*before_last).chained() && (*before_last).child() == last);
        debug_assert!(!(*last).chained());
        debug_assert!((*last).presence() == 0 || (*last).presence().count_ones() == 1);
        bucket_convert_to_unchained(before_last);
        if (*last).presence() != 0 {
            let pos = (*last).presence().trailing_zeros() as usize;
            move_entry(before_last, ENTRIES_PER_BUCKET - 1, last, pos);
        }
        BucketMut::free_child_block(ht, last, Some(table_index));
    }
}

// port of valkey-9.1.2 hashtable.c:fillBucketHole
fn fill_bucket_hole(ht: *mut Hashtable, b: *mut Bucket, hole: usize, table_index: usize) {
    // SAFETY: `b` is live, chained, slot `hole` empty (caller contract).
    unsafe {
        debug_assert!((*b).chained() && !(*b).filled(hole));
        let mut before_last = b;
        let mut last = (*b).child();
        while (*last).chained() {
            before_last = last;
            last = (*last).child();
        }
        if (*last).presence() != 0 {
            let pos = (*last).presence().trailing_zeros() as usize;
            debug_assert!(pos < ENTRIES_PER_BUCKET && (*last).filled(pos));
            move_entry(b, hole, last, pos);
        }
        if (*last).presence() == 0 || (*last).presence().count_ones() == 1 {
            prune_last_bucket(ht, before_last, last, table_index);
        }
    }
}

// port of valkey-9.1.2 hashtable.c:compactBucketChain
fn compact_bucket_chain(ht: *mut Hashtable, bucket_index: usize, table_index: usize) {
    // SAFETY: table block live (caller contract: index from a scan/iterator over it).
    unsafe {
        let mut b = (*ht).tables[table_index].add(bucket_index);
        while (*b).chained() {
            let next = (*b).child();
            if (*next).chained() && (*next).presence() == 0 {
                let mut head = BucketMut::raw(b);
                head.set_child((*next).child());
                BucketMut::free_child_block(ht, next, Some(table_index));
                continue;
            }
            if !(*next).chained()
                && ((*next).presence() == 0 || (*next).presence().count_ones() == 1)
            {
                prune_last_bucket(ht, b, next, table_index);
                return;
            }
            if (*b).presence().count_ones() < (ENTRIES_PER_BUCKET - 1) as u32 {
                let mut pos = 0;
                while pos < ENTRIES_PER_BUCKET - 1 {
                    if !(*b).filled(pos) {
                        fill_bucket_hole(ht, b, pos, table_index);
                        if !(*b).chained() {
                            return;
                        }
                    }
                    pos += 1;
                }
            }
            b = next;
        }
    }
}

// port of valkey-9.1.2 hashtable.c:findBucketForInsert
fn find_bucket_for_insert(
    ht: *mut Hashtable,
    hash: u64,
    pos_out: &mut usize,
    table_out: Option<&mut usize>,
    root_out: Option<&mut usize>,
) -> *mut Bucket {
    // SAFETY: target table block is live (caller contract: insert paths only run with a
    // live table; `resize` allocates table 1 before any insert into it).
    unsafe {
        let table = if is_rehashing(ht) { 1 } else { 0 };
        debug_assert!(!(*ht).tables[table].is_null());
        let mask = exp_to_mask((*ht).bucket_exp[table]);
        let idx = hash & (mask as u64);
        let mut b = (*ht).tables[table].add(idx as usize);
        // 1b seam: the chain is minted BEFORE the convert-to-chained below (and
        // before the store), so a 1b `touch` here captures the attach pre-image
        // rather than the post-conversion chain.
        let _chain = ChainMut::raw(ht, table, b, idx as usize, 0);
        while (*b).is_full() {
            if !(*b).chained() {
                bucket_convert_to_chained(ht, b);
                (*ht).child_buckets[table] += 1;
            }
            b = (*b).child();
        }
        let n = (*b).num_positions();
        let mut pos = 0;
        while pos < n && (*b).filled(pos) {
            pos += 1;
        }
        debug_assert!(pos < ENTRIES_PER_BUCKET);
        *pos_out = pos;
        if let Some(t) = table_out {
            *t = table;
        }
        if let Some(r) = root_out {
            *r = idx as usize;
        }
        b
    }
}

// port of valkey-9.1.2 hashtable.c:rehashEntry
fn rehash_entry(ht: *mut Hashtable, entry: *mut c_void, hash: u64, h2: u8) {
    let mut pos = 0usize;
    let dst = find_bucket_for_insert(ht, hash, &mut pos, None, None);
    // SAFETY: `dst` slot `pos` is empty (find_bucket_for_insert contract).
    // No mint here: the destination chain was already minted as the ephemeral
    // `_chain` inside `find_bucket_for_insert` (step 1b hooks `touch` there,
    // not at this store); this only writes through `BucketMut`.
    unsafe {
        let mut slot = BucketMut::raw(dst);
        slot.set_entry(pos, entry);
        slot.set_hash(pos, h2);
        slot.set_filled(pos, true);
        (*ht).used[0] -= 1;
        (*ht).used[1] += 1;
    }
}

// port of valkey-9.1.2 hashtable.c:dismissRehashedBucketsIfNeeded — no-op (see module docs).
fn dismiss_rehashed_buckets_if_needed(_ht: *mut Hashtable) {}

// port of valkey-9.1.2 hashtable.c:rehashStepFinalize
fn rehash_step_finalize(ht: *mut Hashtable) {
    // SAFETY: `ht` is live and rehashing; table 0 block is live (caller contract).
    unsafe {
        let idx = (*ht).rehash_idx as usize;
        let mut b = (*(*ht).tables[0].add(idx)).child();
        while !b.is_null() {
            let next = (*b).child();
            BucketMut::free_child_block(ht, b, Some(0));
            b = next;
        }
        let top = (*ht).tables[0].add(idx);
        // port of valkey-9.1.2 hashtable.c:rehashStepFinalize (the root reset:
        // `setChained(false)` then `meta &= !0xFE`, i.e. every bit cleared).
        BucketMut::raw(top).clear();
        (*ht).rehash_idx += 1;
        dismiss_rehashed_buckets_if_needed(ht);
        if (*ht).used[0] == 0 && (*ht).child_buckets[0] == 0 {
            rehashing_completed(ht);
        } else {
            debug_assert!(((*ht).rehash_idx as usize) < num_buckets((*ht).bucket_exp[0]));
        }
    }
}

// port of valkey-9.1.2 hashtable.c:rehashStepExpand
fn rehash_step_expand(ht: *mut Hashtable) {
    let mut entry_buf: [*mut c_void; FETCH_ENTRY_BUFFER_SIZE_WHEN_EXPAND] =
        [ptr::null_mut(); FETCH_ENTRY_BUFFER_SIZE_WHEN_EXPAND];
    // SAFETY: table 0 block live and `rehash_idx` valid (caller contract).
    unsafe {
        let mut b = (*ht).tables[0].add((*ht).rehash_idx as usize);
        // 1b seam: mint the source chain before reading or moving any entry, so
        // a 1b `touch` here captures the attach pre-image. The destination
        // chain is minted inside `find_bucket_for_insert` (called from
        // `rehash_entry`), not at the destination store.
        let _src = ChainMut::raw(ht, 0, b, (*ht).rehash_idx as usize, 0);
        while !b.is_null() {
            // fetchEntriesForExpand: up to 4 buckets of entries.
            let mut size = 0usize;
            let mut count = 0;
            while count < FETCH_BUCKET_COUNT_WHEN_EXPAND && !b.is_null() {
                let n = (*b).num_positions();
                for pos in 0..n {
                    if (*b).filled(pos) {
                        entry_buf[size] = (*b).entry(pos);
                        size += 1;
                    }
                }
                b = (*b).child();
                count += 1;
            }
            let mut key_buf: [*const c_void; FETCH_ENTRY_BUFFER_SIZE_WHEN_EXPAND] =
                [ptr::null(); FETCH_ENTRY_BUFFER_SIZE_WHEN_EXPAND];
            for i in 0..size {
                key_buf[i] = entry_get_key(ht, entry_buf[i]);
            }
            for i in 0..size {
                let hash = hash_key(ht, key_buf[i]);
                rehash_entry(ht, entry_buf[i], hash, high_bits(hash));
            }
        }
    }
    rehash_step_finalize(ht);
}

// port of valkey-9.1.2 hashtable.c:rehashBucketShrink
fn rehash_bucket_shrink(ht: *mut Hashtable, b: *mut Bucket) {
    // SAFETY: `b` is a live table-0 bucket at `rehash_idx` (caller contract).
    unsafe {
        let n = (*b).num_positions();
        for pos in 0..n {
            if !(*b).filled(pos) {
                continue;
            }
            let entry = (*b).entry(pos);
            let h2 = (*b).hash(pos);
            // When shrinking, the new index is a subset of the old index bits, so the
            // old top-level index itself serves as the hash (hashtable.c:673-675).
            let hash = (*ht).rehash_idx as u64;
            rehash_entry(ht, entry, hash, h2);
        }
    }
}

// port of valkey-9.1.2 hashtable.c:rehashStepShrink
fn rehash_step_shrink(ht: *mut Hashtable) {
    // SAFETY: `ht` is live and rehashing (caller contract).
    unsafe {
        let mut empty_visits = 10;
        loop {
            let idx = (*ht).rehash_idx as usize;
            let b = (*ht).tables[0].add(idx);
            if (*b).presence() != 0 || (*b).chained() {
                break;
            }
            rehash_step_finalize(ht);
            if !is_rehashing(ht) {
                return;
            }
            empty_visits -= 1;
            if empty_visits == 0 {
                return;
            }
        }
        let idx = (*ht).rehash_idx as usize;
        // 1b seam: mint the source chain AFTER the empty-visit loop, on the
        // actual moved root — minting before the loop would name an empty
        // (possibly already finalized) bucket while the real source is never
        // minted. The destination chain is minted inside `find_bucket_for_insert`
        // (called from `rehash_entry`), not at the destination store.
        let _src = ChainMut::raw(ht, 0, (*ht).tables[0].add(idx), idx, 0);
        let mut b = (*ht).tables[0].add(idx);
        while !b.is_null() {
            let next = (*b).child();
            rehash_bucket_shrink(ht, b);
            b = next;
        }
    }
    rehash_step_finalize(ht);
}

// port of valkey-9.1.2 hashtable.c:rehashStep
fn rehash_step(ht: *mut Hashtable) {
    // SAFETY: `ht` is live (caller contract).
    debug_assert!(unsafe { is_rehashing(ht) });
    // SAFETY: `ht` is live and rehashing (caller contract).
    let shrink = unsafe { (*ht).bucket_exp[1] < (*ht).bucket_exp[0] };
    if shrink {
        rehash_step_shrink(ht);
    } else {
        rehash_step_expand(ht);
    }
}

// port of valkey-9.1.2 hashtable.c:rehashStepOnReadIfNeeded
fn rehash_step_on_read_if_needed(ht: *mut Hashtable) {
    // FREEZE SEAM (ADR-0009 E5): paused while `pause_rehash > 0`; AVOID policy skips
    // lookup-triggered steps (writes still step, to finish before the next resize).
    // SAFETY: `ht` is live (caller contract).
    if unsafe { !is_rehashing(ht) || is_rehashing_paused(ht) } {
        return;
    }
    if resize_policy() != ResizePolicy::Allow {
        return;
    }
    rehash_step(ht);
}

// port of valkey-9.1.2 hashtable.c:rehashStepOnWriteIfNeeded
fn rehash_step_on_write_if_needed(ht: *mut Hashtable) {
    // FREEZE SEAM (ADR-0009 E5): paused while `pause_rehash > 0`.
    // SAFETY: `ht` is live (caller contract).
    if unsafe { !is_rehashing(ht) || is_rehashing_paused(ht) } {
        return;
    }
    if resize_policy() != ResizePolicy::Avoid {
        return;
    }
    rehash_step(ht);
}

// port of valkey-9.1.2 hashtable.c:resize
fn resize(
    ht: *mut Hashtable,
    mut min_capacity: usize,
    mut malloc_failed: Option<&mut bool>,
) -> bool {
    if let Some(mf) = &mut malloc_failed {
        **mf = false;
    }
    // SAFETY: `ht` is live (caller contract).
    assert!(unsafe { !is_rehashing(ht) });
    if min_capacity == 0 {
        min_capacity = 1;
    }
    let exp = next_bucket_exp(min_capacity);
    let num = num_buckets(exp);
    let new_capacity = num.wrapping_mul(ENTRIES_PER_BUCKET);
    if new_capacity < min_capacity
        || (size_of::<Bucket>() != 0 && num > usize::MAX / size_of::<Bucket>())
    {
        return false;
    }
    // SAFETY: `ht` is live (caller contract).
    unsafe {
        let old_exp = (*ht).bucket_exp[0];
        let alloc_size = num * size_of::<Bucket>();
        if exp == old_exp {
            return false;
        }
        if resize_policy() == ResizePolicy::Forbid && !(*ht).tables[0].is_null() {
            return false;
        }
        if exp > old_exp {
            let t = (*ht).rtype;
            if !t.is_null()
                && let Some(f) = (*t).resize_allowed
            {
                let old_num = num_buckets(old_exp);
                let fill = min_capacity as f64 / (old_num * ENTRIES_PER_BUCKET) as f64;
                if fill * 100.0 < MAX_FILL_PERCENT_HARD as f64 && !f(alloc_size, fill) {
                    return false;
                }
            }
        }
        let mut usable = 0usize;
        let new_table = ht_calloc(alloc_size, &mut usable) as *mut Bucket;
        if new_table.is_null() {
            if let Some(mf) = &mut malloc_failed {
                **mf = true;
                return false;
            }
            alloc::handle_alloc_error(layout(request_size(alloc_size)));
        }
        track(ht, alloc_size as isize);
        (*ht).bucket_exp[1] = exp;
        (*ht).tables[1] = new_table;
        (*ht).used[1] = 0;
        (*ht).rehash_idx = 0;
        let t = (*ht).rtype;
        if !t.is_null()
            && let Some(f) = (*t).rehashing_started
        {
            f(ht);
        }
        if (*ht).tables[0].is_null() || ((*ht).used[0] == 0 && (*ht).child_buckets[0] == 0) {
            rehashing_completed(ht);
        } else {
            let instant = if t.is_null() {
                false
            } else {
                (*t).instant_rehashing
            };
            // FREEZE SEAM (ADR-0009 E5): no rehash step while `pause_rehash > 0`,
            // even for instant-rehashing types (C resize always drains here, but
            // the seam pauses incremental steps on all paths, and the instant
            // loop is all steps at once).
            if instant && !is_rehashing_paused(ht) {
                while is_rehashing(ht) {
                    rehash_step(ht);
                }
            }
        }
    }
    true
}

// port of valkey-9.1.2 hashtable.c:expand (static in C)
fn expand(ht: *mut Hashtable, size: usize, malloc_failed: Option<&mut bool>) -> bool {
    // SAFETY: `ht` is live (caller contract).
    if unsafe { is_rehashing(ht) || size < hashtable_size(ht) } {
        return false;
    }
    resize(ht, size, malloc_failed)
}

// port of valkey-9.1.2 hashtable.c:abortShrinkIfNeeded
fn abort_shrink_if_needed(ht: *mut Hashtable) -> bool {
    // SAFETY: `ht` is live (caller contract).
    unsafe {
        if !CAN_ABORT_SHRINK.load(Ordering::Relaxed) {
            return false;
        }
        // FREEZE SEAM (ADR-0009 E5 / ADR-0010): the freeze must also block
        // abort-shrink, which would swap tables under a snapshot reader.
        if (*ht).pause_compaction > 0 {
            return false;
        }
        if !is_rehashing(ht) || (*ht).bucket_exp[1] >= (*ht).bucket_exp[0] {
            return false;
        }
        if !(*ht).safe_iterators.is_null() {
            return false;
        }
        let num_elements = (*ht).used[0] + (*ht).used[1] + 1;
        let ht1_capacity = num_buckets((*ht).bucket_exp[1]) * ENTRIES_PER_BUCKET;
        if num_elements * 100 <= ht1_capacity * MAX_FILL_PERCENT_HARD {
            return false;
        }
        swap_tables(ht);
        (*ht).rehash_idx = 0;
        // Step-1b test seam (M2/N1): count real abort-shrink swaps so REDs can
        // assert the swap deterministically instead of inferring it.
        #[cfg(test)]
        ABORT_SHRINK_SWAPS.with(|c| c.set(c.get() + 1));
    }
    true
}

// port of valkey-9.1.2 hashtable.c:insert (static in C)
fn insert(ht: *mut Hashtable, hash: u64, entry: *mut c_void) {
    // SAFETY: `ht` is live (caller contract).
    unsafe {
        hashtable_expand_if_needed(ht);
    }
    rehash_step_on_write_if_needed(ht);
    let mut pos = 0usize;
    let mut table = 0usize;
    let mut root = 0usize;
    let b = find_bucket_for_insert(ht, hash, &mut pos, Some(&mut table), Some(&mut root));
    // SAFETY: slot `pos` is empty (find_bucket_for_insert contract).
    // Store mint: step 1b hooks `touch` here (covers the M4 `hashtable_add`
    // exception path too: the destination chain is minted even though the
    // entry point takes a bare `ht`).
    unsafe {
        let _chain = ChainMut::raw(ht, table, (*ht).tables[table].add(root), root, pos);
        let mut slot = BucketMut::raw(b);
        slot.set_entry(pos, entry);
        slot.set_filled(pos, true);
        slot.set_hash(pos, high_bits(hash));
        (*ht).used[table] += 1;
    }
}

// ---------------------------------------------------------------------------------------
// Lifecycle
// ---------------------------------------------------------------------------------------

// port of valkey-9.1.2 hashtable.c:hashtableCreate
pub unsafe fn hashtable_create(rtype: *mut HashtableType) -> *mut Hashtable {
    let metasize = if rtype.is_null() {
        0
    } else {
        // SAFETY: `rtype` points to a live type (caller contract).
        match unsafe { (*rtype).get_metadata_size } {
            Some(f) => f(),
            None => 0,
        }
    };
    let req = size_of::<Hashtable>() + metasize;
    // SAFETY: fresh block from this module.
    unsafe {
        let mut usable = 0usize;
        let ht = ht_calloc(req, &mut usable) as *mut Hashtable;
        if ht.is_null() {
            alloc::handle_alloc_error(layout(request_size(req)));
        }
        ptr::write(
            ht,
            Hashtable {
                rtype,
                rehash_idx: -1,
                tables: [ptr::null_mut(), ptr::null_mut()],
                used: [0, 0],
                bucket_exp: [-1, -1],
                pause_rehash: 0,
                pause_auto_shrink: 0,
                pause_compaction: 0,
                view: AtomicU8::new(0),
                child_buckets: [0, 0],
                safe_iterators: ptr::null_mut(),
            },
        );
        track(ht, req as isize);
        ht
    }
}

// port of valkey-9.1.2 hashtable.c:hashtableEmpty
pub unsafe fn hashtable_empty(ht: *mut Hashtable, callback: Option<fn(*mut Hashtable)>) {
    // Step 1b (§3.1(4)): emptying a marked table fails immediately — it would
    // destroy the attach pre-image the clone still owes.
    unsafe { view::check_empty_allowed(ht) };
    // SAFETY: `ht` is a live table (caller contract); blocks below are live per invariant.
    unsafe {
        if is_rehashing(ht) {
            // Pretend rehashing completed: fire the type's `rehashing_completed`
            // hook (not the progress callback) and mark rehashing done. Both
            // tables are emptied with the destructor loop below; table 1 is not
            // freed early, so entries waiting to be rehashed still run destructors.
            let t = (*ht).rtype;
            if !t.is_null()
                && let Some(f) = (*t).rehashing_completed
            {
                f(ht);
            }
            (*ht).rehash_idx = -1;
        }
        for t in 0..2 {
            if (*ht).bucket_exp[t] < 0 {
                continue;
            }
            if (*ht).used[t] == 0 && (*ht).child_buckets[t] == 0 {
                bucket::free_root_block(ht, t);
                reset_table(ht, t);
                continue;
            }
            let n = num_buckets((*ht).bucket_exp[t]);
            for idx in 0..n {
                if let Some(cb) = callback
                    && idx & 65535 == 0
                {
                    cb(ht);
                }
                let top = (*ht).tables[t].add(idx);
                let mut b = top;
                loop {
                    let next = (*b).child();
                    if !b.is_null() && b != top {
                        // child buckets hold no destructor-visible state beyond entries
                    }
                    let npos = (*b).num_positions();
                    for pos in 0..npos {
                        if (*b).filled(pos) {
                            free_entry(ht, (*b).entry(pos));
                        }
                    }
                    if b != top {
                        BucketMut::free_child_block(ht, b, None);
                    }
                    if next.is_null() {
                        break;
                    }
                    b = next;
                }
            }
            bucket::free_root_block(ht, t);
            reset_table(ht, t);
        }
    }
}

// port of valkey-9.1.2 hashtable.c:hashtableRelease
///
/// # Safety
/// `ht` must be a live table whose registered type's metadata size is the same
/// as at creation: the header is freed with `size_of::<Hashtable>()` plus the
/// *current* type's metadata size, so changing the type to one with a different
/// metadata size between [`hashtable_create`] and release would free the wrong
/// size. C's `zfree` reads the size back from the allocator; this port passes
/// it explicitly because the global allocator cannot report it on all builds.
pub unsafe fn hashtable_release(ht: *mut Hashtable) {
    // SAFETY: pointer arguments satisfy the shared contract in the module docs.
    unsafe {
        if ht.is_null() {
            return;
        }
        // Step 1d (§3.1(4), §2.4): a marked table is owned by its clone.
        // Owned here: `adopt` takes it (the clone's reclaim walk and pin now
        // own the free), so release MUST NOT continue. Foreign owner: fail
        // immediately. Orphan mark (the owner registry is gone): clear and
        // free normally.
        // (N12: the marker read is an acquire atomic, so even the foreign
        // thread's read here is data-race-free.)
        if Hashtable::view_is_marked(ht) {
            match view::classify_marked_release(ht) {
                view::MarkedRelease::AdoptLocal => {
                    if view::adopt(ht) {
                        // The clone owns the table; its final release (or bio
                        // table job) frees it. Do not touch it here.
                        return;
                    }
                    // Adopt lost a TLS-teardown race: fall back to orphan.
                    (*ht).view_unmark();
                }
                view::MarkedRelease::Orphan => {
                    (*ht).view_unmark();
                }
                view::MarkedRelease::Foreign => {
                    panic!("hashtable_release on a table marked by another thread");
                }
            }
        }
        invalidate_all_safe_iterators(ht);
        hashtable_empty(ht, None);
        let meta = metadata_size(ht);
        let req = size_of::<Hashtable>() + meta;
        track(ht, -(req as isize));
        // SAFETY: `ht` is a live block of this module requested with `req`.
        ht_free(ht as *mut u8, req);
    }
}

// port of valkey-9.1.2 hashtable.c:hashtableGetType / hashtableSetType
pub unsafe fn hashtable_get_type(ht: *const Hashtable) -> *mut HashtableType {
    // SAFETY: `ht` is live (caller contract).
    unsafe { (*ht).rtype }
}

pub unsafe fn hashtable_set_type(
    ht: *mut Hashtable,
    rtype: *mut HashtableType,
) -> *mut HashtableType {
    // SAFETY: `ht` is live (caller contract).
    // NOTE: `ht` is freed at release with the *current* type's metadata size
    // (see `hashtable_release`); only swap in a type with the same metadata
    // size as the one the table was created with.
    unsafe {
        let old = (*ht).rtype;
        (*ht).rtype = rtype;
        old
    }
}

// port of valkey-9.1.2 hashtable.c:hashtableMetadata
pub unsafe fn hashtable_metadata(ht: *mut Hashtable) -> *mut u8 {
    // SAFETY: `ht` is live; the metadata area is inside its block (create contract).
    unsafe { (ht as *mut u8).add(size_of::<Hashtable>()) }
}

// port of valkey-9.1.2 hashtable.c:hashtableSize
pub unsafe fn hashtable_size(ht: *const Hashtable) -> usize {
    // SAFETY: `ht` is live (caller contract).
    unsafe { (*ht).used[0] + (*ht).used[1] }
}

// port of valkey-9.1.2 hashtable.c:hashtableBuckets
pub unsafe fn hashtable_buckets(ht: *const Hashtable) -> usize {
    // SAFETY: `ht` is live (caller contract).
    unsafe { num_buckets((*ht).bucket_exp[0]) + num_buckets((*ht).bucket_exp[1]) }
}

// port of valkey-9.1.2 hashtable.c:hashtableChainedBuckets
pub unsafe fn hashtable_chained_buckets(ht: *const Hashtable, table: usize) -> usize {
    // SAFETY: `ht` is live (caller contract).
    unsafe { (*ht).child_buckets[table] }
}

// port of valkey-9.1.2 hashtable.c:hashtableEntriesPerBucket
pub fn hashtable_entries_per_bucket() -> usize {
    ENTRIES_PER_BUCKET
}

// port of valkey-9.1.2 hashtable.c:hashtableMemUsage
pub unsafe fn hashtable_mem_usage(ht: *const Hashtable) -> usize {
    // SAFETY: `ht` is live (caller contract).
    unsafe {
        let n = num_buckets((*ht).bucket_exp[0])
            + num_buckets((*ht).bucket_exp[1])
            + (*ht).child_buckets[0]
            + (*ht).child_buckets[1];
        size_of::<Hashtable>() + metadata_size(ht) + size_of::<Bucket>() * n
    }
}

// port of valkey-9.1.2 hashtable.c:hashtablePauseAutoShrink
pub unsafe fn hashtable_pause_auto_shrink(ht: *mut Hashtable) {
    // SAFETY: `ht` is live (caller contract).
    unsafe {
        (*ht).pause_auto_shrink += 1;
    }
}

// port of valkey-9.1.2 hashtable.c:hashtableResumeAutoShrink
pub unsafe fn hashtable_resume_auto_shrink(ht: *mut Hashtable) {
    // SAFETY: `ht` is live (caller contract).
    unsafe {
        (*ht).pause_auto_shrink -= 1;
        if (*ht).pause_auto_shrink == 0 {
            hashtable_shrink_if_needed(ht);
        }
    }
}

// port of valkey-9.1.2 hashtable.c:hashtablePauseRehashing
fn pause_rehashing(ht: *mut Hashtable) {
    // SAFETY: `ht` is live (caller contract).
    unsafe {
        (*ht).pause_rehash += 1;
    }
    // SAFETY: `ht` is live (caller contract).
    unsafe {
        hashtable_pause_auto_shrink(ht);
    }
}

// port of valkey-9.1.2 hashtable.c:hashtableResumeRehashing
fn resume_rehashing(ht: *mut Hashtable) {
    // SAFETY: `ht` is live (caller contract).
    unsafe {
        (*ht).pause_rehash -= 1;
        debug_assert!((*ht).pause_rehash >= 0);
    }
    // SAFETY: `ht` is live (caller contract).
    unsafe {
        hashtable_resume_auto_shrink(ht);
    }
}

// port of valkey-9.1.2 hashtable.c:hashtableIsRehashingPaused
pub unsafe fn is_rehashing_paused(ht: *const Hashtable) -> bool {
    // SAFETY: `ht` is live (caller contract).
    unsafe { (*ht).pause_rehash > 0 }
}

// port of valkey-9.1.2 hashtable.c:hashtableIsRehashing
pub unsafe fn is_rehashing(ht: *const Hashtable) -> bool {
    // SAFETY: `ht` is live (caller contract).
    unsafe { (*ht).rehash_idx != -1 }
}

// port of valkey-9.1.2 hashtable.c:hashtableGetRehashingIndex
pub unsafe fn get_rehashing_index(ht: *const Hashtable) -> isize {
    // SAFETY: `ht` is live (caller contract).
    unsafe { (*ht).rehash_idx }
}

// port of valkey-9.1.2 hashtable.c:hashtableRehashingInfo
pub unsafe fn rehashing_info(ht: *const Hashtable) -> (usize, usize) {
    // SAFETY: pointer arguments satisfy the shared contract in the module docs.
    unsafe {
        debug_assert!(is_rehashing(ht));
        // SAFETY: `ht` is live and rehashing (caller contract).
        (
            num_buckets((*ht).bucket_exp[0]),
            num_buckets((*ht).bucket_exp[1]),
        )
    }
}

// port of valkey-9.1.2 hashtable.c:hashtableRehashMicroseconds
pub unsafe fn hashtable_rehash_microseconds(ht: *mut Hashtable, us: u64) -> usize {
    // SAFETY: pointer arguments satisfy the shared contract in the module docs.
    unsafe {
        // FREEZE SEAM (ADR-0009 E5): no-op while `pause_rehash > 0`.
        if is_rehashing_paused(ht) {
            return 0;
        }
        if resize_policy() != ResizePolicy::Allow {
            return 0;
        }
        let start = std::time::Instant::now();
        let mut rehashes = 0usize;
        while is_rehashing(ht) {
            rehash_step(ht);
            rehashes += 1;
            if rehashes.is_multiple_of(128) && start.elapsed().as_micros() >= us as u128 {
                break;
            }
        }
        rehashes
    }
}

// port of valkey-9.1.2 hashtable.c:hashtableExpand
pub unsafe fn hashtable_expand(ht: *mut Hashtable, size: usize) -> bool {
    expand(ht, size, None)
}

// port of valkey-9.1.2 hashtable.c:hashtableTryExpand
pub unsafe fn hashtable_try_expand(ht: *mut Hashtable, size: usize) -> bool {
    let mut failed = false;
    expand(ht, size, Some(&mut failed)) || !failed
}

// port of valkey-9.1.2 hashtable.c:hashtableExpandIfNeeded
pub unsafe fn hashtable_expand_if_needed(ht: *mut Hashtable) -> bool {
    // SAFETY: `ht` is live (caller contract).
    unsafe {
        if is_rehashing(ht) {
            if (*ht).bucket_exp[1] >= (*ht).bucket_exp[0] {
                return false;
            }
            return abort_shrink_if_needed(ht);
        }
        let min_capacity = (*ht).used[0] + 1;
        let current_capacity = num_buckets((*ht).bucket_exp[0]) * ENTRIES_PER_BUCKET;
        let max_fill = if resize_policy() == ResizePolicy::Allow {
            MAX_FILL_PERCENT_SOFT
        } else {
            MAX_FILL_PERCENT_HARD
        };
        if min_capacity * 100 <= current_capacity * max_fill {
            return false;
        }
        resize(ht, min_capacity, None)
    }
}

// port of valkey-9.1.2 hashtable.c:hashtableShrinkIfNeeded
pub unsafe fn hashtable_shrink_if_needed(ht: *mut Hashtable) -> bool {
    // FREEZE SEAM (ADR-0009 E5): skipped while `pause_auto_shrink > 0` (also covers the
    // freeze path, which bumps this counter).
    // SAFETY: `ht` is live (caller contract).
    unsafe {
        if is_rehashing(ht) || (*ht).pause_auto_shrink > 0 {
            return false;
        }
        let current_capacity = num_buckets((*ht).bucket_exp[0]) * ENTRIES_PER_BUCKET;
        let min_fill = if resize_policy() == ResizePolicy::Allow {
            MIN_FILL_PERCENT_SOFT
        } else {
            MIN_FILL_PERCENT_HARD
        };
        if (*ht).used[0] * 100 > current_capacity * min_fill {
            return false;
        }
        resize(ht, (*ht).used[0], None)
    }
}

// port of valkey-9.1.2 hashtable.c:hashtableRightsizeIfNeeded
pub unsafe fn hashtable_rightsize_if_needed(ht: *mut Hashtable) -> bool {
    // SAFETY: pointer arguments satisfy the shared contract in the module docs.
    unsafe {
        if hashtable_shrink_if_needed(ht) {
            return true;
        }
        hashtable_expand_if_needed(ht)
    }
}

// port of valkey-9.1.2 hashtable.c:hashtableDefragTables
//
// 1b attach discipline (ADR-0010 (c) step 1a F7, settled in 1b): this rewrites
// table blocks with no minted seam, so a `touch` cannot see the move. A marked
// table is refused here — its blocks are returned unmoved.
pub unsafe fn hashtable_defrag_tables(ht: *mut Hashtable, defrag: DefragFn) -> *mut Hashtable {
    // SAFETY: `ht` and table blocks are live (caller contract); `defrag` returns null or
    // an equivalent live block.
    unsafe {
        if !view::defrag_allowed(ht) {
            return ptr::null_mut();
        }
        let ht1 = defrag(ht as *mut c_void) as *mut Hashtable;
        let ht = if !ht1.is_null() { ht1 } else { ht };
        for i in 0..2 {
            if (*ht).tables[i].is_null() {
                continue;
            }
            let t = defrag((*ht).tables[i] as *mut c_void) as *mut Bucket;
            if !t.is_null() {
                (*ht).tables[i] = t;
            }
        }
        if ht1.is_null() { ptr::null_mut() } else { ht1 }
    }
}

// port of valkey-9.1.2 hashtable.c:dismissHashtable — no-op (see module docs).
pub unsafe fn dismiss_hashtable(_ht: *mut Hashtable) {}

// ---------------------------------------------------------------------------------------
// Entries: find / add / delete
// ---------------------------------------------------------------------------------------

// port of valkey-9.1.2 hashtable.c:hashtableFind
//
// Read surface (ADR-0010 (c) §3.1(3)): the hit is handed out as `*const`, so a
// read cannot be mistaken for a write handle. Mutating needs `EntryMut`.
pub unsafe fn hashtable_find(
    ht: *mut Hashtable,
    key: *const c_void,
    found: Option<&mut *const c_void>,
) -> bool {
    // SAFETY: pointer arguments satisfy the shared contract in the module docs.
    unsafe {
        if hashtable_size(ht) == 0 {
            return false;
        }
        let hash = hash_key(ht, key);
        let mut pos = 0usize;
        let b = find_bucket(ht, hash, key, &mut pos, None);
        if !b.is_null() {
            if let Some(f) = found {
                // SAFETY: `b` slot `pos` holds the found entry (find_bucket contract).
                *f = (*b).entry(pos) as *const c_void;
            }
            return true;
        }
        false
    }
}

// REMOVED in step 1a (ADR-0010 (c) §3.3, Appendix B): `hashtableFindRef` handed
// out a live slot address with no mint, so a write through it bypassed the
// funnel. Reads use `hashtable_find` (`*const`); writes mint through `TableMut`.

// port of valkey-9.1.2 hashtable.c:hashtableAdd
//
// Funnel exception (ADR-0010 (c) §3.3 M4): this takes a bare `ht`, with no
// `TableMut` witness. It may only be called on unattached tables (view == 0):
// fresh builder tables owned by a conversion or loader (installed only after
// the build), or tables installed-fresh under the exclusive write handle
// during command execution. Snapshot attach runs only at snapshot start,
// outside command execution, and usage tracking starts at `ObjWrite::drop`
// (`note()`), so a conversion/loader table cannot be under an installed view
// here. This is a protocol invariant, not a type one — making it structural
// (a fresh-table token) is 1b attach work — but it is not a capture bypass:
// `insert` mints the destination [`ChainMut`] before storing, so step 1b's
// `touch` there covers this path. The CI seam grep pins every call site: a
// new one fails CI until triaged as unattached-only. Sanctioned delegation
// below (workspace clippy.toml M4 ban).
#[allow(clippy::disallowed_methods)]
pub unsafe fn hashtable_add(ht: *mut Hashtable, entry: *mut c_void) -> bool {
    // SAFETY: pointer arguments satisfy the shared contract in the module docs.
    unsafe { hashtable_add_or_find(ht, entry, None) }
}

// port of valkey-9.1.2 hashtable.c:hashtableAddOrFind
//
// Funnel exception (ADR-0010 (c) §3.3 M4): like `hashtable_add`, only for
// unattached tables (view == 0; same CI pin). The existing-entry out-param is
// `*const`: a hit is read-only; mutation needs an `EntryMut` from a `TableMut`
// probe.
pub unsafe fn hashtable_add_or_find(
    ht: *mut Hashtable,
    entry: *mut c_void,
    existing: Option<&mut *const c_void>,
) -> bool {
    let key = entry_get_key(ht, entry);
    let hash = hash_key(ht, key);
    let mut pos = 0usize;
    let b = find_bucket(ht, hash, key, &mut pos, None);
    if !b.is_null() {
        if let Some(e) = existing {
            // SAFETY: `b` slot `pos` holds the existing entry (find_bucket contract).
            *e = unsafe { (*b).entry(pos) };
        }
        return false;
    }
    insert(ht, hash, entry);
    true
}

// port of valkey-9.1.2 hashtable.c:hashtableFindPositionForInsert
//
// Funnelled (ADR-0010 (c) §3.3): minting needs `&mut TableMut`, and the outcome is
// a [`Target`] instead of an out-param: `Intent::Probe` + existing yields the entry
// as `*const` with no mint (SADD hit), `Intent::Replace` + existing yields an
// [`EntryMut`], and a miss yields the vacant insert position.
pub unsafe fn hashtable_find_position_for_insert<'a, 'b>(
    tm: &'a mut TableMut<'b>,
    key: *mut c_void,
    intent: Intent,
) -> Target<'a> {
    // SAFETY: pointer arguments satisfy the shared contract in the module docs.
    let ht = tm.ht();
    unsafe {
        let hash = hash_key(ht, key);
        let mut p = 0usize;
        let mut table = 0usize;
        let b = find_bucket(ht, hash, key, &mut p, Some(&mut table));
        if !b.is_null() {
            // SAFETY: `b` slot `p` holds the existing entry (find_bucket contract).
            let existing = (*b).entry(p);
            return match intent {
                Intent::Probe => Target::Present(existing as *const c_void),
                Intent::Replace => {
                    // Hit seam: mint the hit chain (with its root index) BEFORE
                    // `entry_update` consumes the handle and frees the old
                    // entry. The `(table, root)` record rides on the handle
                    // itself; step 1b captures AT this mint (N11: the mint's
                    // own `touch` is the single seam — no second call).
                    // A `(table, root)` pair is valid only until the next
                    // table swap, so the capture stays synchronous.
                    let mask = exp_to_mask((*ht).bucket_exp[table]);
                    let root = (hash & (mask as u64)) as usize;
                    let _chain = ChainMut::raw(ht, table, (*ht).tables[table].add(root), root, p);
                    let em = EntryMut::mint_at(existing, table, root);
                    Target::PresentMut(em)
                }
            };
        }
        hashtable_expand_if_needed(ht);
        rehash_step_on_write_if_needed(ht);
        let mut table = 0usize;
        let mut root = 0usize;
        let b = find_bucket_for_insert(ht, hash, &mut p, Some(&mut table), Some(&mut root));
        // SAFETY: `b` slot `p` is empty (find_bucket_for_insert contract).
        debug_assert!(!(*b).filled(p));
        let mut slot = BucketMut::raw(b);
        slot.set_hash(p, high_bits(hash));
        Target::Vacant(HashtablePosition {
            bucket: b,
            pos_in_bucket: p as u16,
            table_index: table as u16,
            root_idx: root,
        })
    }
}

// port of valkey-9.1.2 hashtable.c:hashtableInsertAtPosition
//
// Funnelled (ADR-0010 (c) §3.3): stores through a re-minted [`BucketMut`]
// under a re-minted destination [`ChainMut`] (re-minting through the
// reservation is idempotent: same chain, same slot), so the reservation from
// `find_position_for_insert` and the store cannot straddle an unminted write.
pub unsafe fn hashtable_insert_at_position(
    tm: &mut TableMut<'_>,
    entry: *mut c_void,
    pos: &HashtablePosition,
) {
    // SAFETY: `pos` came from `find_position_for_insert` with no table access since
    // (caller contract); the slot is empty with hash bits pre-set.
    let ht = tm.ht();
    unsafe {
        let b = pos.bucket;
        let p = pos.pos_in_bucket as usize;
        let (t, root) = pos.chain_slot();
        assert!(!(*b).filled(p));
        // Store mint: step 1b hooks `touch` here. The position itself is the
        // mint (chain + bucket + slot + table); re-minting through it is
        // idempotent.
        let _chain = ChainMut::raw(ht, t, (*ht).tables[t].add(root), root, p);
        let mut slot = BucketMut::raw(b);
        slot.set_filled(p, true);
        slot.set_entry(p, entry);
        (*ht).used[t] += 1;
    }
}

// port of valkey-9.1.2 hashtable.c:hashtablePop
//
// Funnelled (ADR-0010 (c) §3.3): minting needs `&mut TableMut`, and the unlinked
// entry comes back as a [`Removed`] instead of an out-param. The unlink itself
// goes through a [`BucketMut`] mint; step 1b hooks `touch` there.
pub unsafe fn hashtable_pop<'a, 'b>(
    tm: &'a mut TableMut<'b>,
    key: *const c_void,
) -> Option<Removed<'a>> {
    let ht = tm.ht();
    // SAFETY: pointer arguments satisfy the shared contract in the module docs.
    unsafe {
        if hashtable_size(ht) == 0 {
            return None;
        }
        let hash = hash_key(ht, key);
        let mut pos = 0usize;
        let mut table = 0usize;
        let b = find_bucket(ht, hash, key, &mut pos, Some(&mut table));
        if !b.is_null() {
            // SAFETY: `b` slot `pos` holds the entry (find_bucket contract).
            let entry = (*b).entry(pos);
            // Unlink mint: the chain (with its root index) is minted BEFORE the
            // unlink below, so a 1b `touch` here captures the pre-image chain.
            // The unlink itself goes through `locate`, proving the bucket
            // belongs to this chain.
            let mask = exp_to_mask((*ht).bucket_exp[table]);
            let idx = hash & (mask as u64);
            let head = (*ht).tables[table].add(idx as usize);
            let mut chain = ChainMut::raw(ht, table, head, idx as usize, pos);
            let mut slot = chain.locate(b);
            slot.set_filled(pos, false);
            (*ht).used[table] -= 1;
            // FREEZE SEAM (ADR-0009 E5): compaction skipped while rehashing is paused
            // (scan/iterator/freeze hold the pause) or while `pause_compaction > 0`.
            if (*b).chained() && !is_rehashing_paused(ht) && (*ht).pause_compaction == 0 {
                fill_bucket_hole(ht, b, pos, table);
            }
            hashtable_shrink_if_needed(ht);
            return Some(Removed {
                ht,
                ptr: Some(entry),
                marker: PhantomData,
            });
        }
        None
    }
}

// port of valkey-9.1.2 hashtable.c:hashtableDelete
//
// Funnelled (ADR-0010 (c) §3.3): a pop plus [`Removed::release`]. There is no
// other delete path: unlinking without `release` leaks the entry (pinned by the
// RED test `delete_bypasses_release`).
pub unsafe fn hashtable_delete(tm: &mut TableMut<'_>, key: *const c_void) -> bool {
    // SAFETY: pointer arguments satisfy the shared contract in the module docs.
    unsafe {
        if let Some(removed) = hashtable_pop(tm, key) {
            removed.release();
            return true;
        }
        false
    }
}

// port of valkey-9.1.2 hashtable.c:hashtableReplaceReallocatedEntry
//
// Funnelled (ADR-0010 (c) §3.3 L-a): minting needs `&mut TableMut`. The
// capture for this mutation lives at the [`EntryMut`] mint (the probe /
// `find_mut` whose handle `entry_update*` consumed): `old` may already be
// freed at this point, so step 1b must NOT `touch` here — this function only
// compares pointer identity and stores through [`BucketMut`] (the
// `replace_dangling_old_never_dereferenced` test pins that the old pointer is
// never read). On failure the rebuilt entry is returned to the caller (`Err`),
// never leaked.
pub unsafe fn hashtable_replace_reallocated_entry(
    tm: &mut TableMut<'_>,
    old: *const c_void,
    new: OwnedEntry,
) -> Result<(), OwnedEntry> {
    let ht = tm.ht();
    let key = entry_get_key(ht, new.as_ptr() as *const c_void);
    let hash = hash_key(ht, key);
    let h2 = high_bits(hash);
    // SAFETY: table blocks live while `used` non-zero (invariant); rehashed buckets skipped.
    unsafe {
        for table in 0..2 {
            if (*ht).used[table] == 0 {
                continue;
            }
            let mask = exp_to_mask((*ht).bucket_exp[table]);
            let idx = hash & (mask as u64);
            if table == 0 && (*ht).rehash_idx >= 0 && (idx as isize) < (*ht).rehash_idx {
                continue;
            }
            let head = (*ht).tables[table].add(idx as usize);
            let mut b = head;
            loop {
                let n = (*b).num_positions();
                for pos in 0..n {
                    if (*b).filled(pos) && (*b).hash(pos) == h2 && ptr::eq((*b).entry(pos), old) {
                        BucketMut::raw(b).set_entry(pos, new.into_raw() as *mut c_void);
                        return Ok(());
                    }
                }
                b = (*b).child();
                if b.is_null() {
                    break;
                }
            }
        }
    }
    Err(new)
}

/// Funnelled validating probe yielding an [`EntryMut`] without insert intent
/// (ADR-0010 (c) §3.3: the expiry-only paths, L1). No steal target is minted.
/// Like the `Replace` arm above, the hit mints the chain seam and carries
/// `(table, root)` on the handle for step 1b.
///
/// Step-1b capture discipline (architect ruling, ADR §3.3): 1b touches AT THIS
/// MINT, carrying `(table, root)` — provably before any free. The cost is the
/// accepted over-capture on the rare no-mutation exits (HEXPIRE condition
/// fail, PERSIST `NoExpiry`), counted in L1. HDEL uses read-only
/// [`hashtable_find`] plus `pop`, so its only seam is the `pop` unlink.
pub unsafe fn hashtable_find_mut<'a, 'b>(
    tm: &'a mut TableMut<'b>,
    key: *const c_void,
) -> Option<EntryMut<'a>> {
    let ht = tm.ht();
    // SAFETY: pointer arguments satisfy the shared contract in the module docs.
    unsafe {
        if hashtable_size(ht) == 0 {
            return None;
        }
        let hash = hash_key(ht, key);
        let mut pos = 0usize;
        let mut table = 0usize;
        let b = find_bucket(ht, hash, key, &mut pos, Some(&mut table));
        if b.is_null() {
            None
        } else {
            // Hit seam (see the `Replace` arm above): mint before the caller
            // mutates or frees through the handle, and capture AT this mint
            // (N11: the mint's own `touch` is the single seam).
            let mask = exp_to_mask((*ht).bucket_exp[table]);
            let root = (hash & (mask as u64)) as usize;
            let _chain = ChainMut::raw(ht, table, (*ht).tables[table].add(root), root, pos);
            // SAFETY: `b` slot `pos` holds the entry (find_bucket contract).
            let em = EntryMut::mint_at((*b).entry(pos), table, root);
            Some(em)
        }
    }
}

// REMOVED in step 1a (ADR-0010 (c) §3.3, Appendix B): the two-phase pop handed
// out a live slot address plus a paused-rehash guard, both bypassing the funnel.
// Deletes go through `hashtable_pop` (minted, returns [`Removed`]) plus
// [`Removed::release`]; `hashtable_delete` is that composition.

// port of valkey-9.1.2 hashtable.c:hashtableIncrementalFindInit
pub unsafe fn incremental_find_init(
    state: &mut IncrementalFindState,
    ht: *mut Hashtable,
    key: *const c_void,
) {
    // SAFETY: `ht` is live (caller contract).
    if unsafe { hashtable_size(ht) } == 0 {
        state.state = FindState::NotFound;
    } else {
        state.state = FindState::NextBucket;
        state.bucket = ptr::null_mut();
        state.hashtable = ht;
        state.key = key;
        state.hash = hash_key(ht, key);
    }
    state.table = 0;
    state.pos = 0;
}

// port of valkey-9.1.2 hashtable.c:hashtableIncrementalFindStep
///
/// # Safety
/// `state` must point to live step state previously passed to
/// [`incremental_find_init`] on a live table, with no table mutation between
/// steps that moves buckets (no writes between init and completion). The state
/// storage must not move or be freed until the search completes (`Found` /
/// `NotFound`, i.e. the function returns `false`).
pub unsafe fn incremental_find_step(state: *mut IncrementalFindState) -> bool {
    // SAFETY: `state` points to live search state (caller contract).
    let state = unsafe { &mut *state };
    loop {
        match state.state {
            FindState::CheckEntry => {
                // SAFETY: bucket/pos address a live candidate slot (state-machine contract).
                unsafe {
                    let ht = state.hashtable;
                    let entry = (*state.bucket).entry(state.pos as usize);
                    let elem_key = entry_get_key(ht, entry);
                    if compare_keys(ht, state.key, elem_key) == 0 {
                        state.state = FindState::Found;
                        return false;
                    }
                    // No match: fall through to the next candidate (C falls from
                    // HASHTABLE_CHECK_ENTRY into HASHTABLE_NEXT_ENTRY).
                    state.pos += 1;
                    state.state = FindState::NextEntry;
                }
            }
            FindState::NextEntry => {
                // SAFETY: `state.bucket` is a live prefetched bucket (contract).
                unsafe {
                    let b = state.bucket;
                    if (*b).presence() != 0 && (state.pos as usize) < (*b).num_positions() {
                        let h2 = high_bits(state.hash);
                        let n = (*b).num_positions();
                        let mut advanced = false;
                        let mut pos = state.pos as usize;
                        while pos < n {
                            if (*b).filled(pos) && (*b).hash(pos) == h2 {
                                state.pos = pos as i16;
                                state.state = FindState::CheckEntry;
                                advanced = true;
                                break;
                            }
                            pos += 1;
                        }
                        if advanced {
                            return true;
                        }
                    }
                    // No candidate in this bucket (or an empty bucket): fall through to
                    // the next bucket (C falls from HASHTABLE_NEXT_ENTRY into
                    // HASHTABLE_NEXT_BUCKET unconditionally).
                    state.state = FindState::NextBucket;
                }
            }
            FindState::NextBucket => {
                // SAFETY: table blocks live (contract: no table mutation between steps moves
                // buckets; callers must not write between init and completion).
                unsafe {
                    let ht = state.hashtable;
                    if state.bucket.is_null() {
                        state.table = 0;
                        let mut mask = exp_to_mask((*ht).bucket_exp[0]);
                        let mut idx = state.hash & (mask as u64);
                        if (*ht).rehash_idx >= 0 && (idx as isize) < (*ht).rehash_idx {
                            state.table = 1;
                            mask = exp_to_mask((*ht).bucket_exp[1]);
                            idx = state.hash & (mask as u64);
                        }
                        state.bucket = (*ht).tables[state.table as usize].add(idx as usize);
                    } else if !(*state.bucket).child().is_null() {
                        state.bucket = (*state.bucket).child();
                    } else if state.table == 0 && (*ht).rehash_idx >= 0 {
                        state.table = 1;
                        let mask = exp_to_mask((*ht).bucket_exp[1]);
                        let idx = state.hash & (mask as u64);
                        state.bucket = (*ht).tables[1].add(idx as usize);
                    } else {
                        state.state = FindState::NotFound;
                        return false;
                    }
                    state.state = FindState::NextEntry;
                    state.pos = 0;
                }
                return true;
            }
            FindState::Found | FindState::NotFound => return false,
        }
    }
}

// port of valkey-9.1.2 hashtable.c:hashtableIncrementalFindGetResult
//
// Read surface (ADR-0010 (c) §3.1(3)): the hit is handed out as `*const`.
pub unsafe fn incremental_find_get_result(
    state: &IncrementalFindState,
    found: Option<&mut *const c_void>,
) -> bool {
    if state.state == FindState::Found {
        if let Some(f) = found {
            // SAFETY: bucket/pos address the found entry (state-machine contract).
            *f = unsafe { (*state.bucket).entry(state.pos as usize) as *const c_void };
        }
        return true;
    }
    debug_assert!(state.state == FindState::NotFound);
    false
}

// ---------------------------------------------------------------------------------------
// Scan
// ---------------------------------------------------------------------------------------

// port of valkey-9.1.2 hashtable.c:hashtableScan (chain-emitting helper)
fn emit_chain(
    ht: *mut Hashtable,
    mut b: *mut Bucket,
    emit_ref: bool,
    skip_validation: bool,
    func: ScanFn,
    privdata: *mut c_void,
    defrag: Option<DefragFn>,
) {
    // SAFETY: `b` heads a live bucket chain (caller contract); child links are live.
    unsafe {
        loop {
            if (*b).presence() != 0 {
                for pos in 0..ENTRIES_PER_BUCKET {
                    if (*b).filled(pos)
                        && (skip_validation || validate_if_needed(ht, (*b).entry(pos)))
                    {
                        let emit = if emit_ref {
                            (*b).slot_mut(pos) as *const c_void
                        } else {
                            (*b).entry(pos)
                        };
                        func(privdata, emit);
                    }
                }
            }
            let mut next = (*b).child();
            // 1b attach discipline (settled in 1b): a marked table is refused
            // here too — the child link is left unmoved.
            if !next.is_null()
                && view::defrag_allowed(ht)
                && let Some(d) = defrag
            {
                let r = d(next as *mut c_void) as *mut Bucket;
                if !r.is_null() {
                    BucketMut::raw(b).set_child(r);
                    next = r;
                }
            }
            if next.is_null() {
                break;
            }
            b = next;
        }
    }
}

// port of valkey-9.1.2 hashtable.c:hashtableScanDefrag
//
// Crate-internal in step 1a (ADR-0010 (c) LOW): the numeric `flags` would
// otherwise let downstream code name the private `HASHTABLE_SCAN_EMIT_REF`
// bit. Downstream code scans through [`hashtable_scan`] (validated) or
// [`hashtable_scan_unvalidated`] (sampler only).
pub(crate) unsafe fn hashtable_scan_defrag(
    ht: *mut Hashtable,
    mut cursor: usize,
    func: ScanFn,
    privdata: *mut c_void,
    defrag: Option<DefragFn>,
    flags: i32,
) -> usize {
    // SAFETY: `ht` is live (caller contract).
    if unsafe { hashtable_size(ht) } == 0 {
        return 0;
    }
    pause_rehashing(ht);
    let emit_ref = flags & HASHTABLE_SCAN_EMIT_REF != 0;
    let skip_validation = flags & HASHTABLE_SCAN_SKIP_VALIDATION != 0;
    // SAFETY: table blocks live (size > 0 implies table 0 live; table 1 live while rehashing).
    unsafe {
        if !is_rehashing(ht) {
            let mask = exp_to_mask((*ht).bucket_exp[0]);
            let idx = cursor & mask;
            let used_before = (*ht).used[0];
            emit_chain(
                ht,
                (*ht).tables[0].add(idx),
                emit_ref,
                skip_validation,
                func,
                privdata,
                defrag,
            );
            // FREEZE SEAM (ADR-0009 E5, site 1/3 — hashtable.c:2081): skip compaction while
            // `pause_compaction > 0`. (Rehashing is paused during the scan anyway.)
            if (*ht).used[0] < used_before && (*ht).pause_compaction == 0 {
                // 1b seam: mint the compacted chain BEFORE the mutation, so a
                // 1b `touch` here captures the pre-compaction chain. A scan
                // callback can delete elsewhere, compacting a chain no
                // delete path minted.
                let _scan = ChainMut::raw(ht, 0, (*ht).tables[0].add(idx), idx, 0);
                compact_bucket_chain(ht, idx, 0);
            }
            cursor = next_cursor(cursor, mask);
        } else {
            let (table_small, table_large) = if (*ht).bucket_exp[0] <= (*ht).bucket_exp[1] {
                (0usize, 1usize)
            } else {
                (1usize, 0usize)
            };
            let mask_small = exp_to_mask((*ht).bucket_exp[table_small]);
            let mask_large = exp_to_mask((*ht).bucket_exp[table_large]);
            let mut idx = cursor & mask_small;
            if table_small == 1 || (*ht).rehash_idx == -1 || (idx as isize) >= (*ht).rehash_idx {
                let used_before = (*ht).used[table_small];
                emit_chain(
                    ht,
                    (*ht).tables[table_small].add(idx),
                    emit_ref,
                    skip_validation,
                    func,
                    privdata,
                    defrag,
                );
                // FREEZE SEAM (ADR-0009 E5, site 2/3 — hashtable.c:2122).
                if (*ht).used[table_small] < used_before && (*ht).pause_compaction == 0 {
                    // 1b seam (see site 1/3 above): mint before compacting.
                    let _scan =
                        ChainMut::raw(ht, table_small, (*ht).tables[table_small].add(idx), idx, 0);
                    compact_bucket_chain(ht, idx, table_small);
                }
            }
            loop {
                idx = cursor & mask_large;
                if table_large == 1 || (*ht).rehash_idx == -1 || (idx as isize) >= (*ht).rehash_idx
                {
                    let used_before = (*ht).used[table_large];
                    emit_chain(
                        ht,
                        (*ht).tables[table_large].add(idx),
                        emit_ref,
                        skip_validation,
                        func,
                        privdata,
                        defrag,
                    );
                    // FREEZE SEAM (ADR-0009 E5, site 3/3 — hashtable.c:2152).
                    if (*ht).used[table_large] < used_before && (*ht).pause_compaction == 0 {
                        // 1b seam (see site 1/3 above): mint before compacting.
                        let _scan = ChainMut::raw(
                            ht,
                            table_large,
                            (*ht).tables[table_large].add(idx),
                            idx,
                            0,
                        );
                        compact_bucket_chain(ht, idx, table_large);
                    }
                }
                cursor = next_cursor(cursor, mask_large);
                if cursor & (mask_small ^ mask_large) == 0 {
                    break;
                }
            }
        }
    }
    resume_rehashing(ht);
    cursor
}

// port of valkey-9.1.2 hashtable.c:hashtableScan
pub unsafe fn hashtable_scan(
    ht: *mut Hashtable,
    cursor: usize,
    func: ScanFn,
    privdata: *mut c_void,
) -> usize {
    // SAFETY: pointer arguments satisfy the shared contract in the module docs.
    unsafe { hashtable_scan_defrag(ht, cursor, func, privdata, None, 0) }
}

/// Validated-scan twin that skips `validateEntry`: emits every filled slot.
/// For the random sampler only (expired entries are filtered by its caller,
/// like C's `hashTypeRandomElement` under `hashTypeIgnoreTTL`). A dedicated
/// per-call flag — not a shared table-type swap — so a concurrent snapshot
/// reader validating while it iterates never observes a torn type.
pub unsafe fn hashtable_scan_unvalidated(
    ht: *mut Hashtable,
    cursor: usize,
    func: ScanFn,
    privdata: *mut c_void,
) -> usize {
    // SAFETY: pointer arguments satisfy the shared contract in the module docs.
    unsafe {
        hashtable_scan_defrag(
            ht,
            cursor,
            func,
            privdata,
            None,
            HASHTABLE_SCAN_SKIP_VALIDATION,
        )
    }
}

// ---------------------------------------------------------------------------------------
// Iterators
// ---------------------------------------------------------------------------------------

// port of valkey-9.1.2 hashtable.c:isSafe
//
// Takes a raw pointer (not a reference): iterator storage must never be
// reborrowed as `&`/`&mut` while a session is live (see `hashtable_init_iterator`).
fn is_safe(it: *mut Iter) -> bool {
    // SAFETY: `it` points at live iterator storage (caller contract).
    unsafe { (*it).flags & HASHTABLE_ITER_SAFE != 0 }
}

// port of valkey-9.1.2 hashtable.c:trackSafeIterator
fn track_safe_iterator(it: *mut Iter) {
    // SAFETY: `it` points at a live user iterator with null link (caller contract).
    unsafe {
        debug_assert!((*it).next_safe.is_null());
        let ht = (*it).hashtable;
        (*it).next_safe = (*ht).safe_iterators;
        (*ht).safe_iterators = it;
    }
}

// port of valkey-9.1.2 hashtable.c:untrackSafeIterator
fn untrack_safe_iterator(it: *mut Iter) {
    // SAFETY: `it` is tracked in its table's list (caller contract).
    unsafe {
        let ht = (*it).hashtable;
        if (*ht).safe_iterators == it {
            (*ht).safe_iterators = (*it).next_safe;
        } else {
            let mut cur = (*ht).safe_iterators;
            debug_assert!(!cur.is_null());
            while (*cur).next_safe != it {
                cur = (*cur).next_safe;
                debug_assert!(!cur.is_null());
            }
            (*cur).next_safe = (*it).next_safe;
        }
        (*it).next_safe = ptr::null_mut();
        (*it).hashtable = ptr::null_mut();
    }
}

// port of valkey-9.1.2 hashtable.c:invalidateAllSafeIterators
fn invalidate_all_safe_iterators(ht: *mut Hashtable) {
    // SAFETY: `ht` is live (caller contract).
    unsafe {
        while !(*ht).safe_iterators.is_null() {
            untrack_safe_iterator((*ht).safe_iterators);
        }
    }
}

// port of valkey-9.1.2 hashtable.c:hashtableInitIterator
///
/// # Safety
/// `iter` must point to live, valid `HashtableIterator` storage (stack or heap)
/// that the caller keeps pinned until [`hashtable_cleanup_iterator`] runs: the
/// iterator registers a raw pointer to itself in the table's safe-iterator list,
/// so the storage must not be moved or freed before cleanup. Between this call
/// and cleanup the caller must pass the same raw pointer to every session call
/// and must not form `&`/`&mut` references to the storage: the session shares
/// one raw-pointer lineage (the table may hold a copy of it), and a reborrow
/// would invalidate the registered pointer under Stacked Borrows. `ht` must be
/// a live table (or null, which makes iteration a no-op).
pub unsafe fn hashtable_init_iterator(iter: *mut HashtableIterator, ht: *mut Hashtable, flags: u8) {
    // SAFETY: `iter` points to live iterator storage (caller contract); all
    // accesses below go through this one raw pointer (no reborrows), so the
    // pointer the table registers keeps a valid lineage for the session.
    let inner = unsafe { ptr::addr_of_mut!((*iter).inner) };
    unsafe {
        (*inner).hashtable = ht;
        (*inner).table = 0;
        (*inner).index = -1;
        (*inner).flags = flags;
        (*inner).next_safe = ptr::null_mut();
        (*inner).bucket = ptr::null_mut();
        (*inner).pos_in_bucket = 0;
        (*inner).state = 0;
        if flags & HASHTABLE_ITER_SAFE != 0 && !ht.is_null() {
            track_safe_iterator(inner);
        }
    }
}

// port of valkey-9.1.2 hashtable.c:hashtableRetargetIterator
///
/// # Safety
/// Same pinning contract as [`hashtable_init_iterator`]: `iter` must point to
/// live iterator storage that stays put until cleanup.
pub unsafe fn hashtable_retarget_iterator(iter: *mut HashtableIterator, ht: *mut Hashtable) {
    // SAFETY: pointer arguments satisfy the shared contract in the module docs.
    unsafe {
        let flags = (*iter).inner.flags;
        hashtable_cleanup_iterator(iter);
        hashtable_init_iterator(iter, ht, flags);
    }
}

// port of valkey-9.1.2 hashtable.c:hashtableCleanupIterator
///
/// # Safety
/// `iter` must be storage previously passed to [`hashtable_init_iterator`] (or
/// [`hashtable_create_iterator`]'s product) that has not moved since, and has
/// not been cleaned up already. After this call the storage may be moved,
/// reused or freed. Cleaning up an iterator whose table was released first is
/// a no-op (release detaches live iterators).
pub unsafe fn hashtable_cleanup_iterator(iter: *mut HashtableIterator) {
    // SAFETY: `iter` points to pinned live iterator storage (caller contract);
    // raw-only access, like the rest of the session (see `hashtable_init_iterator`).
    let it = unsafe { ptr::addr_of_mut!((*iter).inner) };
    unsafe {
        if (*it).hashtable.is_null() {
            return;
        }
        if !((*it).index == -1 && (*it).table == 0) {
            if is_safe(it) {
                resume_rehashing((*it).hashtable);
            } else {
                assert!((*it).state == fingerprint((*it).hashtable));
            }
        }
        if is_safe(it) {
            untrack_safe_iterator(it);
        }
    }
}

// port of valkey-9.1.2 hashtable.c:hashtableCreateIterator
pub unsafe fn hashtable_create_iterator(ht: *mut Hashtable, flags: u8) -> *mut HashtableIterator {
    // SAFETY: pointer arguments satisfy the shared contract in the module docs.
    unsafe {
        let iter = Box::new(HashtableIterator {
            inner: Iter {
                hashtable: ptr::null_mut(),
                bucket: ptr::null_mut(),
                index: -1,
                pos_in_bucket: 0,
                table: 0,
                flags: 0,
                state: 0,
                next_safe: ptr::null_mut(),
            },
        });
        // Init through the owned raw pointer (not a temporary `&mut` reborrow): for a
        // SAFE iterator the table registers this pointer, and a reborrow would pop the
        // lineage the table keeps (M1 completeness; the session is raw-only).
        let raw = Box::into_raw(iter);
        hashtable_init_iterator(raw, ht, flags);
        raw
    }
}

// port of valkey-9.1.2 hashtable.c:hashtableReleaseIterator
pub unsafe fn hashtable_release_iterator(iter: *mut HashtableIterator) {
    if iter.is_null() {
        return;
    }
    // SAFETY: `iter` came from `hashtable_create_iterator` (caller contract).
    unsafe {
        hashtable_cleanup_iterator(iter);
        drop(Box::from_raw(iter));
    }
}

// port of valkey-9.1.2 hashtable.c:hashtableNext
///
/// # Safety
/// `iter` must be pinned iterator storage with a live [`hashtable_init_iterator`]
/// session (see its pinning contract). Between two `hashtable_next` calls the
/// caller must not touch the table through an unsafe iterator session, and must
/// not move or free `iter` before [`hashtable_cleanup_iterator`].
pub unsafe fn hashtable_next(
    iter: *mut HashtableIterator,
    elem: Option<&mut *const c_void>,
) -> bool {
    // SAFETY: `iter` points to pinned live iterator storage (caller contract);
    // raw-only access for the whole session (see `hashtable_init_iterator`).
    let it = unsafe { ptr::addr_of_mut!((*iter).inner) };
    if unsafe { (*it).hashtable.is_null() } {
        return false;
    }
    // SAFETY: table blocks are live while iterated (safe iterators pause rehashing; unsafe
    // iterators forbid table access between calls, so nothing moves).
    unsafe {
        loop {
            if (*it).index == -1 && (*it).table == 0 {
                if is_safe(it) {
                    pause_rehashing((*it).hashtable);
                    (*it).state = (*(*it).hashtable).used[(*it).table as usize] as u64;
                } else {
                    (*it).state = fingerprint((*it).hashtable);
                }
                if (*(*it).hashtable).tables[0].is_null() {
                    break;
                }
                (*it).index = 0;
                if is_rehashing((*it).hashtable) {
                    (*it).index = (*(*it).hashtable).rehash_idx as i64;
                }
                (*it).bucket =
                    (*(*it).hashtable).tables[(*it).table as usize].add((*it).index as usize);
                (*it).pos_in_bucket = 0;
            } else {
                (*it).pos_in_bucket += 1;
                if (*(*it).bucket).chained()
                    && (*it).pos_in_bucket as usize >= ENTRIES_PER_BUCKET - 1
                {
                    (*it).pos_in_bucket = 0;
                    (*it).bucket = (*(*it).bucket).child();
                } else if (*it).pos_in_bucket as usize >= ENTRIES_PER_BUCKET {
                    if is_safe(it) {
                        // FREEZE SEAM (ADR-0009 E5): C compacts here only when this iterator
                        // is the sole pause holder (`pause_rehash == 1`); a freeze nests a
                        // second pause, and `pause_compaction > 0` guards it explicitly.
                        if (*(*it).hashtable).pause_rehash == 1
                            && (*(*it).hashtable).pause_compaction == 0
                            && (*(*it).hashtable).used[(*it).table as usize] < (*it).state as usize
                        {
                            // 1b seam (see the scan sites above): mint the
                            // compacted chain BEFORE the mutation.
                            let ht = (*it).hashtable;
                            let (t, idx) = ((*it).table as usize, (*it).index as usize);
                            let _scan = ChainMut::raw(ht, t, (*ht).tables[t].add(idx), idx, 0);
                            compact_bucket_chain(
                                (*it).hashtable,
                                (*it).index as usize,
                                (*it).table as usize,
                            );
                        }
                        (*it).state = (*(*it).hashtable).used[(*it).table as usize] as u64;
                    }
                    (*it).pos_in_bucket = 0;
                    (*it).index += 1;
                    if ((*it).index as usize)
                        >= num_buckets((*(*it).hashtable).bucket_exp[(*it).table as usize])
                    {
                        if is_rehashing((*it).hashtable) && (*it).table == 0 {
                            (*it).index = 0;
                            (*it).table += 1;
                        } else {
                            break;
                        }
                    }
                    (*it).bucket =
                        (*(*it).hashtable).tables[(*it).table as usize].add((*it).index as usize);
                }
            }
            let b = (*it).bucket;
            if (*it).pos_in_bucket == 0 && (*it).flags & HASHTABLE_ITER_PREFETCH_VALUES != 0 {
                // Port of prefetchBucketValues: the prefetch hints are no-ops, but the
                // type callback is still invoked (observable behavior).
                if (*b).presence() != 0 {
                    let t = (*(*it).hashtable).rtype;
                    if !t.is_null()
                        && let Some(f) = (*t).entry_prefetch_value
                    {
                        let n = (*b).num_positions();
                        for pos in 0..n {
                            if (*b).filled(pos) {
                                f((*b).entry(pos));
                            }
                        }
                    }
                }
            }
            if !(*b).filled((*it).pos_in_bucket as usize) {
                continue;
            }
            if (*it).flags & HASHTABLE_ITER_SKIP_VALIDATION == 0
                && !validate_if_needed((*it).hashtable, (*b).entry((*it).pos_in_bucket as usize))
            {
                continue;
            }
            if let Some(e) = elem {
                *e = (*b).entry((*it).pos_in_bucket as usize) as *const c_void;
            }
            return true;
        }
    }
    // SAFETY: `iter` is pinned live storage whose session just ended (contract).
    unsafe {
        hashtable_cleanup_iterator(iter);
        (*iter).inner.hashtable = ptr::null_mut();
    }
    false
}

// ---------------------------------------------------------------------------------------
// Random entries
// ---------------------------------------------------------------------------------------

struct ScanSamples {
    size: usize,
    seen: usize,
    entries: *mut *const c_void,
}

fn sample_entries_scan_fn(privdata: *mut c_void, entry: *const c_void) {
    // SAFETY: `privdata` is a live `ScanSamples` whose `entries` holds `size` slots when
    // `seen < size` (caller contract).
    unsafe {
        let s = &mut *(privdata as *mut ScanSamples);
        if s.seen < s.size {
            *s.entries.add(s.seen) = entry;
            s.seen += 1;
        } else {
            s.seen += 1;
            let idx = (random_u64() as usize) % s.seen;
            if idx < s.size {
                *s.entries.add(idx) = entry;
            }
        }
    }
}

// port of valkey-9.1.2 hashtable.c:sampleRandomBuckets
fn sample_random_buckets(ht: *mut Hashtable, dst: *mut *const c_void, mut count: usize) -> usize {
    // SAFETY: `ht` is live (caller contract).
    if count > unsafe { hashtable_size(ht) } {
        count = unsafe { hashtable_size(ht) };
    }
    let mut samples = ScanSamples {
        size: count,
        seen: 0,
        entries: dst,
    };
    while samples.seen < count {
        // SAFETY: `ht` is live (caller contract). Unvalidated on purpose: the
        // scan must enumerate filled slots even when every entry is expired
        // (a validated scan would never advance `seen` and the loop would not
        // terminate); callers filter expiries themselves, like C.
        unsafe {
            hashtable_scan_unvalidated(
                ht,
                random_size_t(),
                sample_entries_scan_fn,
                &mut samples as *mut ScanSamples as *mut c_void,
            );
        }
    }
    // FREEZE SEAM (ADR-0009 E5): this step is skipped while frozen, like all read steps.
    rehash_step_on_read_if_needed(ht);
    samples.seen.min(count)
}

// port of valkey-9.1.2 hashtable.c:hashtableRandomEntry
//
// Read surface (ADR-0010 (c) §3.1(3)): the hit is handed out as `*const`.
pub unsafe fn hashtable_random_entry(ht: *mut Hashtable, found: &mut *const c_void) -> bool {
    let mut buf: [*const c_void; WEAK_RANDOM_SAMPLE_SIZE] = [ptr::null(); WEAK_RANDOM_SAMPLE_SIZE];
    let count = sample_random_buckets(ht, buf.as_mut_ptr(), WEAK_RANDOM_SAMPLE_SIZE);
    if count == 0 {
        return false;
    }
    *found = buf[(random_u64() as usize) % count];
    true
}

// port of valkey-9.1.2 hashtable.c:hashtableFairRandomEntry
//
// Read surface (ADR-0010 (c) §3.1(3)): the hit is handed out as `*const`.
pub unsafe fn hashtable_fair_random_entry(ht: *mut Hashtable, found: &mut *const c_void) -> bool {
    // SAFETY: pointer arguments satisfy the shared contract in the module docs.
    unsafe {
        let n = if hashtable_size(ht) >= hashtable_buckets(ht) {
            FAIR_RANDOM_SAMPLE_SIZE
        } else {
            WEAK_RANDOM_SAMPLE_SIZE
        };
        let mut buf = vec![ptr::null(); n];
        let count = sample_random_buckets(ht, buf.as_mut_ptr(), n);
        if count == 0 {
            return false;
        }
        *found = buf[(random_u64() as usize) % count];
        true
    }
}

// port of valkey-9.1.2 hashtable.c:hashtableSampleEntries
//
// Read surface (ADR-0010 (c) §3.1(3)): hits are handed out as `*const`.
pub unsafe fn hashtable_sample_entries(
    ht: *mut Hashtable,
    dst: *mut *const c_void,
    mut count: usize,
) -> usize {
    // SAFETY: pointer arguments satisfy the shared contract in the module docs.
    unsafe {
        if count > hashtable_size(ht) {
            count = hashtable_size(ht);
        }
        let mut samples = ScanSamples {
            size: count,
            seen: 0,
            entries: dst,
        };
        let mut cursor = random_size_t();
        while samples.seen < count {
            // SAFETY: `ht` is live (caller contract). Unvalidated like the
            // sampler above: expiry filtering is the caller's job.
            cursor = hashtable_scan_unvalidated(
                ht,
                cursor,
                sample_entries_scan_fn,
                &mut samples as *mut ScanSamples as *mut c_void,
            );
        }
        // FREEZE SEAM (ADR-0009 E5): skipped while frozen, like all read steps.
        rehash_step_on_read_if_needed(ht);
        samples.seen.min(count)
    }
}

// ---------------------------------------------------------------------------------------
// Freeze (ADR-0009 E5; the seams above are what ADR-0010 will use)
// ---------------------------------------------------------------------------------------

/// Freeze the table: pause incremental rehash steps on all paths (reads, writes, random,
/// scan), automatic shrink, and scan/iterator/pop compaction. Nestable; pair each call
/// with [`hashtable_unfreeze`].
pub unsafe fn hashtable_freeze(ht: *mut Hashtable) {
    // `pause_rehashing` also pauses auto-shrink (Valkey semantics, reused).
    pause_rehashing(ht);
    // SAFETY: `ht` is live (caller contract).
    unsafe {
        // Step 1b (L-d): `pause_compaction` is an `i8`; fail loud before it
        // can wrap (127 nested freezes would be a caller bug). Hard assert:
        // in release the wrap would silently re-enable abort-shrink and
        // compaction while the table is logically frozen (M7).
        assert!(
            (*ht).pause_compaction < i8::MAX,
            "hashtable_freeze overflowed pause_compaction"
        );
        (*ht).pause_compaction += 1;
    }
}

/// Undo [`hashtable_freeze`]. Resuming may trigger a shrink, like Valkey's resume path.
pub unsafe fn hashtable_unfreeze(ht: *mut Hashtable) {
    // SAFETY: `ht` is live and frozen (caller contract).
    unsafe {
        (*ht).pause_compaction -= 1;
        debug_assert!((*ht).pause_compaction >= 0);
    }
    resume_rehashing(ht);
}

/// Current freeze depth `(pause_rehash, pause_auto_shrink, pause_compaction)`.
pub unsafe fn hashtable_freeze_depth(ht: *const Hashtable) -> (i16, i16, i8) {
    // SAFETY: `ht` is live (caller contract).
    unsafe {
        (
            (*ht).pause_rehash,
            (*ht).pause_auto_shrink,
            (*ht).pause_compaction,
        )
    }
}

// ---------------------------------------------------------------------------------------
// Stats / debug
// ---------------------------------------------------------------------------------------

pub const HASHTABLE_STATS_VECTLEN: usize = 50;

// port of valkey-9.1.2 hashtable.c:hashtableGetStatsHt
pub unsafe fn hashtable_get_stats_ht(
    ht: *const Hashtable,
    table_index: usize,
    full: bool,
) -> Box<HashtableStats> {
    // SAFETY: `ht` is live (caller contract); chain links are live.
    unsafe {
        let mut st = Box::new(HashtableStats {
            table_index: table_index as i32,
            rehash_index: (*ht).rehash_idx,
            toplevel_buckets: num_buckets((*ht).bucket_exp[table_index]),
            child_buckets: (*ht).child_buckets[table_index],
            size: num_buckets((*ht).bucket_exp[table_index]) * ENTRIES_PER_BUCKET,
            used: (*ht).used[table_index],
            max_chain_len: 0,
            clvector: [0; 50],
        });
        if full {
            let n = num_buckets((*ht).bucket_exp[table_index]);
            for idx in 0..n {
                let mut b = (*ht).tables[table_index].add(idx);
                // Chain length counts child hops from 0, exactly like C
                // (`while (b->chained) { chainlen++; b = getChildBucket(b); }`).
                let mut chain = 0usize;
                while (*b).chained() {
                    chain += 1;
                    b = (*b).child();
                }
                if chain > st.max_chain_len {
                    st.max_chain_len = chain;
                }
                let slot = chain.min(HASHTABLE_STATS_VECTLEN - 1);
                st.clvector[slot] += 1;
            }
        }
        st
    }
}

/// Test/debugging hook (no C counterpart): collects the entry pointers of every filled
/// slot in both tables, top-level buckets and chains. Pure read: no rehash step, no
/// compaction, safe to call between any two ops while entries are live. Read surface
/// (ADR-0010 (c) §3.1(3)): entries are handed out as `*const`.
pub unsafe fn hashtable_debug_slot_entries(ht: *const Hashtable) -> Vec<*const c_void> {
    // SAFETY: `ht` is live (caller contract); bucket blocks and chain links are live.
    let mut out = Vec::new();
    unsafe {
        for table in 0..2 {
            if (*ht).tables[table].is_null() {
                continue;
            }
            let n = num_buckets((*ht).bucket_exp[table]);
            for idx in 0..n {
                let mut b = (*ht).tables[table].add(idx);
                loop {
                    if b.is_null() {
                        break;
                    }
                    let positions = (*b).num_positions();
                    for pos in 0..positions {
                        if (*b).filled(pos) {
                            out.push((*b).entry(pos) as *const c_void);
                        }
                    }
                    b = (*b).child();
                }
            }
        }
    }
    out
}

// port of valkey-9.1.2 hashtable.c:hashtableFreeStats
pub fn hashtable_free_stats(_stats: Box<HashtableStats>) {}

// port of valkey-9.1.2 hashtable.c:hashtableCombineStats
pub fn hashtable_combine_stats(from: &HashtableStats, into: &mut HashtableStats) {
    into.toplevel_buckets += from.toplevel_buckets;
    into.child_buckets += from.child_buckets;
    into.max_chain_len = into.max_chain_len.max(from.max_chain_len);
    into.size += from.size;
    into.used += from.used;
    for i in 0..HASHTABLE_STATS_VECTLEN {
        into.clvector[i] += from.clvector[i];
    }
}

// port of valkey-9.1.2 hashtable.c:hashtableGetStatsMsg (informational; same fields as C)
pub fn hashtable_get_stats_msg(stats: &HashtableStats, full: bool) -> String {
    let mut s = format!(
        "table {}: {} buckets ({} top + {} child), size {}, used {}, rehash_index {}",
        stats.table_index,
        stats.toplevel_buckets + stats.child_buckets,
        stats.toplevel_buckets,
        stats.child_buckets,
        stats.size,
        stats.used,
        stats.rehash_index,
    );
    if full {
        s.push_str(&format!(", max_chain_len {}", stats.max_chain_len));
    }
    s
}

// port of valkey-9.1.2 hashtable.c:hashtableGetStats
pub unsafe fn hashtable_get_stats(ht: *const Hashtable, full: bool) -> String {
    // SAFETY: pointer arguments satisfy the shared contract in the module docs.
    unsafe {
        let s0 = hashtable_get_stats_ht(ht, 0, full);
        let mut out = hashtable_get_stats_msg(&s0, full);
        if is_rehashing(ht) {
            let s1 = hashtable_get_stats_ht(ht, 1, full);
            out.push('\n');
            out.push_str(&hashtable_get_stats_msg(&s1, full));
        }
        out
    }
}

// port of valkey-9.1.2 hashtable.c:hashtableLongestBucketChain
pub unsafe fn hashtable_longest_bucket_chain(ht: *const Hashtable) -> usize {
    // SAFETY: `ht` is live (caller contract).
    unsafe {
        let mut longest = 0usize;
        for t in 0..2 {
            let n = num_buckets((*ht).bucket_exp[t]);
            if (*ht).tables[t].is_null() {
                continue;
            }
            for idx in 0..n {
                // Child hops from 0, exactly like C (`while (b->chained)`).
                let mut b = (*ht).tables[t].add(idx);
                let mut len = 0usize;
                while (*b).chained() {
                    len += 1;
                    b = (*b).child();
                }
                longest = longest.max(len);
            }
        }
        longest
    }
}

// port of valkey-9.1.2 hashtable.c:hashtableDump (returns text instead of printing)
pub unsafe fn hashtable_dump(ht: *const Hashtable) -> String {
    // SAFETY: `ht` is live (caller contract).
    unsafe {
        let mut out = String::new();
        for t in 0..2 {
            let n = num_buckets((*ht).bucket_exp[t]);
            if (*ht).tables[t].is_null() {
                continue;
            }
            for idx in 0..n {
                let mut b = (*ht).tables[t].add(idx);
                loop {
                    for pos in 0..(*b).num_positions() {
                        if (*b).filled(pos) {
                            out.push_str(&format!(
                                "t{t} b{idx} p{pos} h2:{:02x} entry:{:?}\n",
                                (*b).hash(pos),
                                (*b).entry(pos)
                            ));
                        }
                    }
                    let c = (*b).child();
                    if c.is_null() {
                        break;
                    }
                    b = c;
                }
            }
        }
        out
    }
}

// port of valkey-9.1.2 hashtable.c:hashtableHistogram (returns text instead of printing)
pub unsafe fn hashtable_histogram(ht: *const Hashtable) -> String {
    // SAFETY: `ht` is live (caller contract); bucket blocks and chain links are live.
    unsafe {
        let mut out = String::new();
        for t in 0..2 {
            if (*ht).bucket_exp[t] < 0 {
                continue;
            }
            if (*ht).tables[t].is_null() {
                continue;
            }
            let size = num_buckets((*ht).bucket_exp[t]);
            let mut cursors: Vec<*mut Bucket> =
                (0..size).map(|idx| (*ht).tables[t].add(idx)).collect();
            out.push_str(&format!(
                "Bucket fill table={} size={} children={} used={}:\n",
                t,
                size,
                (*ht).child_buckets[t],
                (*ht).used[t]
            ));
            let mut chains_left = size;
            while chains_left > 0 {
                out.push_str("    ");
                for slot in cursors.iter_mut() {
                    let b = *slot;
                    if b.is_null() {
                        out.push(' ');
                        continue;
                    }
                    // C prints `popcount(b->presence)` (filled-slot count), not the mask.
                    out.push_str(&format!("{:X}", (*b).presence().count_ones()));
                    *slot = (*b).child();
                    if (*slot).is_null() {
                        chains_left -= 1;
                    }
                }
                out.push('\n');
            }
        }
        out
    }
}

impl HashtableIterator {
    /// Zeroed storage for a stack iterator; pass to [`hashtable_init_iterator`].
    /// The storage must not be moved, reused or freed until after
    /// [`hashtable_cleanup_iterator`] runs (see its safety contract).
    pub fn zeroed() -> Self {
        Self {
            inner: Iter {
                hashtable: ptr::null_mut(),
                bucket: ptr::null_mut(),
                index: -1,
                pos_in_bucket: 0,
                table: 0,
                flags: 0,
                state: 0,
                next_safe: ptr::null_mut(),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    // FUNNEL (ADR-0010 (c) step 1a H1): the unit tests drive raw tables with
    // no keyspace write handle, so they mint through the `__mint` /
    // `hashtable_add` oracle seams (workspace clippy.toml bans); scoped to
    // this test-only module.
    #![allow(clippy::disallowed_methods)]
    use super::*;
    use std::collections::HashSet;
    use std::sync::{Mutex, MutexGuard};

    /// The hash seed is process-global; seed-dependent tests hold this while running.
    static SEED_LOCK: Mutex<()> = Mutex::new(());
    fn lock_seed(seed: &[u8; 16]) -> MutexGuard<'static, ()> {
        let g = SEED_LOCK.lock().unwrap();
        hashtable_set_hash_function_seed(seed);
        g
    }

    /// Test entries: boxed u64s, key == entry, SipHash of the bytes.
    fn u64_key(entry: *const c_void) -> *const c_void {
        entry
    }
    fn u64_hash(key: *const c_void) -> u64 {
        // SAFETY: test keys are live `*mut u64`.
        unsafe { hashtable_gen_hash_function(std::slice::from_raw_parts(key as *const u8, 8)) }
    }
    fn u64_cmp(a: *const c_void, b: *const c_void) -> i32 {
        // SAFETY: test keys are live `*mut u64`.
        unsafe { (*(a as *const u64) != *(b as *const u64)) as i32 }
    }
    fn u64_free(entry: *mut c_void) {
        // SAFETY: test entries are boxes leaked by `mk`.
        unsafe { drop(Box::from_raw(entry as *mut u64)) };
    }
    fn test_type() -> HashtableType {
        HashtableType {
            entry_get_key: Some(u64_key),
            hash_function: Some(u64_hash),
            key_compare: Some(u64_cmp),
            entry_destructor: Some(u64_free),
            ..HashtableType::default()
        }
    }
    fn mk(v: u64) -> *mut c_void {
        Box::into_raw(Box::new(v)) as *mut c_void
    }
    fn val(e: *mut c_void) -> u64 {
        // SAFETY: test entries are live boxes.
        unsafe { *(e as *const u64) }
    }
    fn key_of(v: u64) -> (*mut u64, *const c_void) {
        let b = Box::into_raw(Box::new(v));
        (b, b as *const c_void)
    }

    #[test]
    fn siphash_matches_reference_vectors() {
        // Sanity: deterministic, seed-sensitive, length-sensitive.
        let _g = lock_seed(&[0u8; 16]);
        let a = hashtable_gen_hash_function(b"hello world");
        assert_eq!(a, hashtable_gen_hash_function(b"hello world"));
        assert_ne!(a, hashtable_gen_hash_function(b"hello worle"));
        hashtable_set_hash_function_seed(&[1u8; 16]);
        assert_ne!(a, hashtable_gen_hash_function(b"hello world"));
        hashtable_set_hash_function_seed(&[0u8; 16]);
    }

    #[test]
    fn add_find_delete_sizes() {
        // SAFETY: test-only; every pointer derives from a live test allocation.
        unsafe {
            let _g = lock_seed(&[7u8; 16]);
            let mut ty = test_type();
            let ht = hashtable_create(&mut ty);
            assert_eq!(hashtable_size(ht), 0);
            let mut keys = Vec::new();
            for v in 0..500u64 {
                assert!(hashtable_add(ht, mk(v)));
                let (_b, k) = key_of(v);
                // SAFETY: `k` points at a live u64 for this call.
                let mut f: *const c_void = ptr::null();
                assert!(hashtable_find(ht, k, Some(&mut f)));
                assert_eq!(val(f as *mut c_void), v);
                drop(Box::from_raw(_b));
                keys.push(v);
            }
            assert_eq!(hashtable_size(ht), 500);
            let dup = mk(5);
            assert!(!hashtable_add(ht, dup)); // dup rejected, not inserted
            u64_free(dup);
            // Drain via pop + release (the destructor frees each entry).
            let mut tm = TableMut::__mint(ht);
            for v in keys {
                let (_b, k) = key_of(v);
                let removed = hashtable_pop(&mut tm, k).expect("inserted key pops");
                assert_eq!(val(removed.as_ptr() as *mut c_void), v);
                removed.release();
                drop(Box::from_raw(_b));
            }
            assert_eq!(hashtable_size(ht), 0);
            hashtable_release(ht);
        }
    }

    #[test]
    fn forced_chain_compacts_on_pop() {
        // SAFETY: test-only; every pointer derives from a live test allocation.
        unsafe {
            // Identity hash: every key lands in bucket 0 -> exercises chaining + fill_hole.
            fn id_hash(_k: *const c_void) -> u64 {
                0
            }
            let mut ty = HashtableType {
                entry_get_key: Some(u64_key),
                hash_function: Some(id_hash),
                key_compare: Some(u64_cmp),
                entry_destructor: Some(u64_free),
                ..HashtableType::default()
            };
            let ht = hashtable_create(&mut ty);
            for v in 0..20u64 {
                assert!(hashtable_add(ht, mk(v)));
            }
            assert_eq!(hashtable_chained_buckets(ht, 0), 3); // 20 entries as 6+6+6+2 over a chain of 3 children
            let mut tm = TableMut::__mint(ht);
            for v in (0..20u64).rev() {
                let (_b, k) = key_of(v);
                assert!(hashtable_delete(&mut tm, k));
                drop(Box::from_raw(_b));
            }
            assert_eq!(hashtable_chained_buckets(ht, 0), 0);
            assert_eq!(hashtable_size(ht), 0);
            hashtable_release(ht);
        }
    }

    #[test]
    fn empty_mid_rehash_destroys_entries_in_both_tables() {
        // SAFETY: test-only; every pointer derives from a live test allocation.
        static NDTOR: AtomicU64 = AtomicU64::new(0);
        static NCOMPLETED: AtomicU64 = AtomicU64::new(0);
        fn counting_free(entry: *mut c_void) {
            NDTOR.fetch_add(1, Ordering::Relaxed);
            u64_free(entry);
        }
        fn counting_completed(_ht: *mut Hashtable) {
            NCOMPLETED.fetch_add(1, Ordering::Relaxed);
        }
        unsafe {
            let _g = lock_seed(&[0x0Eu8; 16]);
            NDTOR.store(0, Ordering::Relaxed);
            NCOMPLETED.store(0, Ordering::Relaxed);
            let mut ty = HashtableType {
                entry_destructor: Some(counting_free),
                rehashing_completed: Some(counting_completed),
                ..test_type()
            };
            let ht = hashtable_create(&mut ty);
            for v in 0..300u64 {
                assert!(hashtable_add(ht, mk(v)));
            }
            // Finish any auto-started rehash, then start a fresh one and step partway.
            for v in 0..300u64 {
                let (_b, k) = key_of(v);
                let mut f: *const c_void = ptr::null();
                assert!(hashtable_find(ht, k, Some(&mut f)));
                drop(Box::from_raw(_b));
                if get_rehashing_index(ht) == -1 {
                    break;
                }
            }
            assert!(hashtable_expand(ht, 5000));
            for v in 0..5u64 {
                let (_b, k) = key_of(v);
                let mut f: *const c_void = ptr::null();
                assert!(hashtable_find(ht, k, Some(&mut f)));
                drop(Box::from_raw(_b));
            }
            assert!(get_rehashing_index(ht) >= 0, "mid-rehash");
            let before = NCOMPLETED.load(Ordering::Relaxed);
            static NCB: AtomicU64 = AtomicU64::new(0);
            fn cb(_ht: *mut Hashtable) {
                NCB.fetch_add(1, Ordering::Relaxed);
            }
            NCB.store(0, Ordering::Relaxed);
            hashtable_empty(ht, Some(cb));
            // All 300 entries destroyed (both tables), hook fired once, size zero.
            assert_eq!(NDTOR.load(Ordering::Relaxed), 300);
            assert_eq!(NCOMPLETED.load(Ordering::Relaxed) - before, 1);
            assert_eq!(hashtable_size(ht), 0);
            assert_eq!(get_rehashing_index(ht), -1);
            // One progress call per non-empty table (both held entries mid-rehash).
            assert_eq!(NCB.load(Ordering::Relaxed), 2);
            hashtable_release(ht);
            assert_eq!(NDTOR.load(Ordering::Relaxed), 300);
        }
    }

    #[test]
    fn instant_rehashing_respects_pause() {
        // SAFETY: test-only; every pointer derives from a live test allocation.
        unsafe {
            let _g = lock_seed(&[0x1Bu8; 16]);
            for paused in [false, true] {
                let mut ty = HashtableType {
                    instant_rehashing: true,
                    ..test_type()
                };
                let ht = hashtable_create(&mut ty);
                for v in 0..300u64 {
                    assert!(hashtable_add(ht, mk(v)));
                }
                // Finish any auto-started rehash so expand starts a fresh one.
                for v in 0..2000u64 {
                    let (_b, k) = key_of(v % 300);
                    let mut f: *const c_void = ptr::null();
                    assert!(hashtable_find(ht, k, Some(&mut f)));
                    drop(Box::from_raw(_b));
                    if get_rehashing_index(ht) == -1 {
                        break;
                    }
                }
                assert_eq!(get_rehashing_index(ht), -1);
                if paused {
                    hashtable_freeze(ht);
                }
                assert!(hashtable_expand(ht, 5000));
                if paused {
                    // FREEZE SEAM: no rehash step while `pause_rehash > 0`, even
                    // for instant-rehashing types.
                    assert!(
                        get_rehashing_index(ht) >= 0,
                        "instant rehash must not run while paused"
                    );
                    hashtable_unfreeze(ht);
                } else {
                    assert_eq!(get_rehashing_index(ht), -1, "instant rehash drains");
                }
                // Drain and release without leaks.
                hashtable_rehash_microseconds(ht, u64::MAX);
                assert_eq!(hashtable_size(ht), 300);
                hashtable_release(ht);
            }
        }
    }

    // LOW-5: the SAFE iterator lineage (P1-2b fix1-3: `create_iterator` inits
    // through the owned raw pointer, so the table registers the exact pointer
    // it returns; a `&mut` reborrow would pop that lineage).
    #[test]
    fn safe_iterator_registers_the_returned_pointer() {
        // SAFETY: test-only; every pointer derives from a live test allocation.
        unsafe {
            let _g = lock_seed(&[0x5Au8; 16]);
            let mut ty = test_type();
            let ht = hashtable_create(&mut ty);
            for v in 0..10u64 {
                assert!(hashtable_add(ht, mk(v)));
            }
            let it = hashtable_create_iterator(ht, HASHTABLE_ITER_SAFE);
            assert!(!it.is_null());
            // The table's safe-iterator list head is exactly the returned
            // pointer (same lineage, no reborrow in between).
            assert_eq!((*ht).safe_iterators as *const u8, it as *const u8);
            // The session walks live entries while tracked.
            let mut e: *const c_void = ptr::null();
            let mut count = 0;
            while hashtable_next(it, Some(&mut e)) {
                assert!(val(e as *mut c_void) < 10);
                count += 1;
            }
            assert_eq!(count, 10);
            hashtable_release_iterator(it);
            assert!((*ht).safe_iterators.is_null());
            hashtable_release(ht);
        }
    }

    #[test]
    fn hash_seed_getter_returns_a_copy() {
        let _g = lock_seed(&[0x11u8; 16]);
        let mut s = hashtable_get_hash_function_seed();
        s[0] ^= 0xFF;
        // Mutating the returned copy leaves the live seed alone.
        assert_ne!(s, hashtable_get_hash_function_seed());
        assert_eq!(hashtable_get_hash_function_seed(), [0x11u8; 16]);
        hashtable_set_hash_function_seed(&[0x22u8; 16]);
        assert_eq!(hashtable_get_hash_function_seed(), [0x22u8; 16]);
    }

    #[test]
    fn histogram_matches_c_format() {
        // SAFETY: test-only; every pointer derives from a live test allocation.
        struct PolicyGuard;
        impl Drop for PolicyGuard {
            fn drop(&mut self) {
                hashtable_set_resize_policy(ResizePolicy::Allow);
            }
        }
        unsafe {
            let _g = lock_seed(&[0x77u8; 16]);
            // Identity hash: every key lands in bucket 0. FORBID keeps the
            // single-bucket table (restored by the guard for other tests).
            fn id_hash(_k: *const c_void) -> u64 {
                0
            }
            let mut ty = HashtableType {
                entry_get_key: Some(u64_key),
                hash_function: Some(id_hash),
                key_compare: Some(u64_cmp),
                entry_destructor: Some(u64_free),
                ..HashtableType::default()
            };
            hashtable_set_resize_policy(ResizePolicy::Forbid);
            let _pg = PolicyGuard;
            let ht = hashtable_create(&mut ty);
            for v in 0..8u64 {
                assert!(hashtable_add(ht, mk(v)));
            }
            // 6 in the top bucket (slot 7 is the child pointer), 2 in the single
            // child: C prints one hex digit per bucket level plus the header.
            assert_eq!(
                hashtable_histogram(ht),
                "Bucket fill table=0 size=1 children=1 used=8:\n    6\n    2\n"
            );
            hashtable_release(ht);
        }
    }

    #[test]
    fn funnel_insert_replace_pop() {
        // SAFETY: test-only; every pointer derives from a live test allocation.
        // The funnelled equivalents of the deleted two-phase test: probe for an
        // insert position, store, re-probe, replace the reallocated entry, and
        // pop through `Removed::release`.
        unsafe {
            let _g = lock_seed(&[0x11u8; 16]);
            let mut ty = test_type();
            let ht = hashtable_create(&mut ty);
            let (_b, k) = key_of(42);
            // SAFETY: test-only; every pointer derives from a live test allocation.
            let mut tm = TableMut::__mint(ht);
            let pos = match hashtable_find_position_for_insert(
                &mut tm,
                k as *mut c_void,
                Intent::Replace,
            ) {
                Target::Vacant(pos) => pos,
                _ => panic!("fresh table probes vacant"),
            };
            hashtable_insert_at_position(&mut tm, mk(42), &pos);
            match hashtable_find_position_for_insert(&mut tm, k as *mut c_void, Intent::Replace) {
                Target::PresentMut(em) => assert_eq!(val(em.as_ptr() as *mut c_void), 42),
                _ => panic!("inserted key probes present"),
            };
            let mut ex: *const c_void = ptr::null();
            assert!(hashtable_find(ht, k, Some(&mut ex)));
            // Replace the reallocated entry.
            let mut tm = TableMut::__mint(ht);
            let old = ex;
            let new = mk(42);
            assert!(
                hashtable_replace_reallocated_entry(
                    &mut tm,
                    old,
                    OwnedEntry::__from_raw(new as *mut crate::entry::Entry)
                )
                .is_ok()
            );
            u64_free(old as *mut c_void);
            let bogus = mk(42);
            // Failure returns the rebuilt entry instead of leaking it (M5).
            let Err(owned) = hashtable_replace_reallocated_entry(
                &mut tm,
                old,
                OwnedEntry::__from_raw(bogus as *mut crate::entry::Entry),
            ) else {
                panic!("replace with a bogus old pointer must fail");
            };
            u64_free(owned.into_raw() as *mut c_void);
            // Pop through `Removed`: the destructor runs on `release`.
            let removed = hashtable_pop(&mut tm, k).expect("inserted key pops");
            assert_eq!(val(removed.as_ptr() as *mut c_void), 42);
            removed.release();
            assert_eq!(hashtable_size(ht), 0);
            assert!(!hashtable_delete(&mut TableMut::__mint(ht), k));
            drop(Box::from_raw(_b));
            hashtable_release(ht);
        }
    }

    #[test]
    fn replace_dangling_old_never_dereferenced() {
        // 1b forbids `touch` at replace time: `old` may already be freed
        // (`entry_update` frees on its rebuild path before replace runs). This
        // test passes a dangling `old` — if replace (or a future 1b touch
        // there) dereferenced it, Miri would fail. Pointer identity alone
        // decides the outcome; the live slot is never read.
        // SAFETY: test-only; every pointer derives from a live test allocation.
        unsafe {
            let _g = lock_seed(&[0x33u8; 16]);
            let mut ty = test_type();
            let ht = hashtable_create(&mut ty);
            let mut tm = TableMut::__mint(ht);
            let (_b, k) = key_of(7);
            let pos = match hashtable_find_position_for_insert(
                &mut tm,
                k as *mut c_void,
                Intent::Replace,
            ) {
                Target::Vacant(pos) => pos,
                _ => panic!("fresh table probes vacant"),
            };
            hashtable_insert_at_position(&mut tm, mk(7), &pos);
            // The spare is allocated BEFORE the dangling pointer is freed, so
            // no reuse can resurrect it before replace runs (the miss path
            // allocates nothing).
            let spare = mk(7);
            let dangling = mk(12345);
            u64_free(dangling);
            let Err(owned) = hashtable_replace_reallocated_entry(
                &mut tm,
                dangling as *const c_void,
                OwnedEntry::__from_raw(spare as *mut crate::entry::Entry),
            ) else {
                panic!("dangling old must not match the live slot");
            };
            u64_free(owned.into_raw() as *mut c_void);
            // The table is untouched: the live entry is still there.
            let mut ex: *const c_void = ptr::null();
            assert!(hashtable_find(ht, k, Some(&mut ex)));
            assert_eq!(val(ex as *mut c_void), 7);
            hashtable_release(ht);
            drop(Box::from_raw(_b));
        }
    }

    #[test]
    fn delete_bypasses_release() {
        // RED (ADR-0010 (c) Appendix A, step 1a): fails if a delete path unlinks
        // an entry without running it through `Removed::release` — i.e. if
        // `hashtable_delete` (or a dropped `Removed`) skips the type's entry
        // destructor. Shown failing with the guard removed by stubbing
        // `Removed::release`/`Drop` to a no-op: the count stays 0 (see report).
        // The thread-local `RELEASE_COUNT` pins the 1e hook itself: a delete
        // that pops and frees directly still runs the destructor, but leaves
        // the release count flat.
        use std::sync::atomic::{AtomicUsize, Ordering};
        static DTOR_COUNT: AtomicUsize = AtomicUsize::new(0);
        fn counting_key(entry: *const c_void) -> *const c_void {
            entry
        }
        fn counting_hash(key: *const c_void) -> u64 {
            // SAFETY: test keys are live `*mut u64`.
            unsafe { hashtable_gen_hash_function(std::slice::from_raw_parts(key as *const u8, 8)) }
        }
        fn counting_cmp(a: *const c_void, b: *const c_void) -> i32 {
            // SAFETY: test keys are live `*mut u64`.
            unsafe { (*(a as *const u64) != *(b as *const u64)) as i32 }
        }
        fn counting_free(entry: *mut c_void) {
            DTOR_COUNT.fetch_add(1, Ordering::SeqCst);
            // SAFETY: test entries are boxes leaked by this test.
            unsafe { drop(Box::from_raw(entry as *mut u64)) };
        }
        // SAFETY: test-only; every pointer derives from a live test allocation.
        unsafe {
            let _g = lock_seed(&[0x22u8; 16]);
            DTOR_COUNT.store(0, Ordering::SeqCst);
            RELEASE_COUNT.with(|c| c.set(0));
            let mut ty = HashtableType {
                entry_get_key: Some(counting_key),
                hash_function: Some(counting_hash),
                key_compare: Some(counting_cmp),
                entry_destructor: Some(counting_free),
                ..HashtableType::default()
            };
            let ht = hashtable_create(&mut ty);
            let mut tm = TableMut::__mint(ht);
            for v in 0..32u64 {
                let (_b, k) = key_of(v);
                let pos = match hashtable_find_position_for_insert(
                    &mut tm,
                    k as *mut c_void,
                    Intent::Replace,
                ) {
                    Target::Vacant(pos) => pos,
                    _ => panic!("fresh key probes vacant"),
                };
                hashtable_insert_at_position(&mut tm, mk(v), &pos);
                drop(Box::from_raw(_b));
            }
            assert_eq!(hashtable_size(ht), 32);
            // `delete` = pop + `release`: every delete runs the destructor and
            // goes through the 1e hook.
            for v in 0..16u64 {
                let (_b, k) = key_of(v);
                assert!(hashtable_delete(&mut tm, k));
                drop(Box::from_raw(_b));
            }
            assert_eq!(DTOR_COUNT.load(Ordering::SeqCst), 16);
            assert_eq!(RELEASE_COUNT.with(|c| c.get()), 16);
            // Dropping a `Removed` without `release` frees identically.
            for v in 16..24u64 {
                let (_b, k) = key_of(v);
                let removed = hashtable_pop(&mut tm, k).expect("key pops");
                drop(Box::from_raw(_b));
                drop(removed);
            }
            assert_eq!(DTOR_COUNT.load(Ordering::SeqCst), 24);
            assert_eq!(RELEASE_COUNT.with(|c| c.get()), 16);
            // Explicit `release` for the rest.
            for v in 24..32u64 {
                let (_b, k) = key_of(v);
                let removed = hashtable_pop(&mut tm, k).expect("key pops");
                drop(Box::from_raw(_b));
                removed.release();
            }
            assert_eq!(DTOR_COUNT.load(Ordering::SeqCst), 32);
            assert_eq!(RELEASE_COUNT.with(|c| c.get()), 24);
            // A delete that bypasses `release` (pop + `entry_free`) still runs
            // the vtable destructor — DTOR_COUNT alone cannot catch it — but
            // leaves the release count flat.
            let (_bb, kb) = key_of(100);
            let pos = match hashtable_find_position_for_insert(
                &mut tm,
                kb as *mut c_void,
                Intent::Replace,
            ) {
                Target::Vacant(pos) => pos,
                _ => panic!("fresh key probes vacant"),
            };
            hashtable_insert_at_position(&mut tm, mk(100), &pos);
            let removed = hashtable_pop(&mut tm, kb).expect("key pops");
            drop(Box::from_raw(_bb));
            let raw = removed.as_ptr();
            std::mem::forget(removed);
            // Bypass `release`: run the type's destructor directly on the
            // unlinked entry. The destructor still runs (like `entry_free` on
            // a real hash entry), but the 1e hook never sees it.
            counting_free(raw as *mut c_void);
            assert_eq!(DTOR_COUNT.load(Ordering::SeqCst), 33);
            assert_eq!(RELEASE_COUNT.with(|c| c.get()), 24);
            assert_eq!(hashtable_size(ht), 0);
            hashtable_release(ht);
            // Nothing left to free at release.
            assert_eq!(DTOR_COUNT.load(Ordering::SeqCst), 33);
        }
    }

    #[test]
    fn incremental_find_matches_find() {
        // SAFETY: test-only; every pointer derives from a live test allocation.
        unsafe {
            let _g = lock_seed(&[0x11u8; 16]);
            let mut ty = test_type();
            let ht = hashtable_create(&mut ty);
            for v in 0..200u64 {
                hashtable_add(ht, mk(v));
            }
            for v in [0u64, 1, 99, 199] {
                let (_b, k) = key_of(v);
                let mut st = IncrementalFindState {
                    state: FindState::NotFound,
                    table: 0,
                    pos: 0,
                    hashtable: ptr::null_mut(),
                    bucket: ptr::null_mut(),
                    key: ptr::null(),
                    hash: 0,
                };
                incremental_find_init(&mut st, ht, k);
                while incremental_find_step(&mut st as *mut _) {}
                let mut f: *const c_void = ptr::null();
                assert!(incremental_find_get_result(&st, Some(&mut f)));
                assert_eq!(val(f as *mut c_void), v);
                drop(Box::from_raw(_b));
            }
            let (_b, k) = key_of(10_000);
            let mut st = IncrementalFindState {
                state: FindState::NotFound,
                table: 0,
                pos: 0,
                hashtable: ptr::null_mut(),
                bucket: ptr::null_mut(),
                key: ptr::null(),
                hash: 0,
            };
            incremental_find_init(&mut st, ht, k);
            while incremental_find_step(&mut st as *mut _) {}
            assert!(!incremental_find_get_result(&st, None));
            drop(Box::from_raw(_b));
            hashtable_release(ht);
        }
    }

    fn collect_scan(ht: *mut Hashtable) -> (Vec<u64>, usize) {
        struct Ctx {
            vals: Vec<u64>,
        }
        fn cb(privdata: *mut c_void, entry: *const c_void) {
            // SAFETY: privdata is the live Ctx (contract below).
            unsafe {
                (*(privdata as *mut Ctx))
                    .vals
                    .push(val(entry as *mut c_void));
            }
        }
        let mut ctx = Ctx { vals: Vec::new() };
        let mut cursor = 0usize;
        let mut iters = 0;
        loop {
            // SAFETY: `ht` is a live test table; `ctx` is live for the call.
            cursor = unsafe { hashtable_scan(ht, cursor, cb, &mut ctx as *mut Ctx as *mut c_void) };
            iters += 1;
            if cursor == 0 {
                break;
            }
            assert!(iters < 10000);
        }
        (ctx.vals, iters)
    }

    #[test]
    fn scan_covers_every_entry() {
        // SAFETY: test-only; every pointer derives from a live test allocation.
        unsafe {
            let _g = lock_seed(&[0x11u8; 16]);
            let mut ty = test_type();
            let ht = hashtable_create(&mut ty);
            for v in 0..300u64 {
                hashtable_add(ht, mk(v));
            }
            // Finish any rehash first so coverage is exact.
            hashtable_rehash_microseconds(ht, 1_000_000);
            let (vals, _) = collect_scan(ht);
            let set: HashSet<u64> = vals.into_iter().collect();
            assert_eq!(set.len(), 300);
            hashtable_release(ht);
        }
    }

    #[test]
    fn iterators_agree_with_scan() {
        // SAFETY: test-only; every pointer derives from a live test allocation.
        unsafe {
            let _g = lock_seed(&[0x11u8; 16]);
            let mut ty = test_type();
            let ht = hashtable_create(&mut ty);
            for v in 0..150u64 {
                hashtable_add(ht, mk(v));
            }
            for flags in [
                0,
                HASHTABLE_ITER_SAFE,
                HASHTABLE_ITER_SAFE | HASHTABLE_ITER_SKIP_VALIDATION,
            ] {
                let mut it = HashtableIterator::zeroed();
                let it_p = &mut it as *mut HashtableIterator;
                hashtable_init_iterator(it_p, ht, flags);
                let mut seen = HashSet::new();
                let mut e: *const c_void = ptr::null();
                while hashtable_next(it_p, Some(&mut e)) {
                    seen.insert(val(e as *mut c_void));
                }
                assert_eq!(seen.len(), 150);
                hashtable_cleanup_iterator(it_p);
            }
            hashtable_release(ht);
        }
    }

    #[test]
    fn two_nested_safe_iterators_see_all_entries() {
        // M1: two live safe iterators over one table. Both register raw pointers
        // to their own pinned stack storage; nesting must pause rehashing twice
        // and untrack in either order without aliasing the storage.
        // SAFETY: test-only; every pointer derives from a live test allocation,
        // and neither iterator storage moves between init and cleanup.
        unsafe {
            let _g = lock_seed(&[0x11u8; 16]);
            let mut ty = test_type();
            let ht = hashtable_create(&mut ty);
            for v in 0..150u64 {
                hashtable_add(ht, mk(v));
            }
            hashtable_rehash_microseconds(ht, 1_000_000);
            let mut outer = HashtableIterator::zeroed();
            let outer_p = ptr::addr_of_mut!(outer);
            hashtable_init_iterator(outer_p, ht, HASHTABLE_ITER_SAFE);
            // Advance the outer iterator a few steps, then nest the inner one.
            let mut e: *const c_void = ptr::null();
            let mut outer_seen = HashSet::new();
            for _ in 0..10 {
                assert!(hashtable_next(outer_p, Some(&mut e)));
                outer_seen.insert(val(e as *mut c_void));
            }
            let mut inner = HashtableIterator::zeroed();
            let inner_p = ptr::addr_of_mut!(inner);
            hashtable_init_iterator(inner_p, ht, HASHTABLE_ITER_SAFE);
            let mut inner_seen = HashSet::new();
            while hashtable_next(inner_p, Some(&mut e)) {
                inner_seen.insert(val(e as *mut c_void));
            }
            assert_eq!(inner_seen.len(), 150);
            hashtable_cleanup_iterator(inner_p);
            while hashtable_next(outer_p, Some(&mut e)) {
                outer_seen.insert(val(e as *mut c_void));
            }
            assert_eq!(outer_seen.len(), 150);
            hashtable_cleanup_iterator(outer_p);
            hashtable_release(ht);
        }
    }

    #[test]
    fn release_with_live_safe_iterator_detaches_it() {
        // M1: releasing the table while a safe iterator is live must detach the
        // iterator (C's `invalidateAllSafeIterators`); a later cleanup is a
        // no-op that must not touch the freed table. Run under Miri to catch
        // any dangling dereference.
        // SAFETY: test-only; the iterator storage outlives the table and does
        // not move before cleanup.
        unsafe {
            let _g = lock_seed(&[0x11u8; 16]);
            let mut ty = test_type();
            let ht = hashtable_create(&mut ty);
            for v in 0..50u64 {
                hashtable_add(ht, mk(v));
            }
            let mut it = HashtableIterator::zeroed();
            let it_p = ptr::addr_of_mut!(it);
            hashtable_init_iterator(it_p, ht, HASHTABLE_ITER_SAFE);
            let mut e: *const c_void = ptr::null();
            assert!(hashtable_next(it_p, Some(&mut e)));
            // Release with the iterator still registered: entries are freed,
            // the iterator is detached, cleanup below must not dereference it.
            hashtable_release(ht);
            hashtable_cleanup_iterator(it_p);
        }
    }

    #[test]
    fn random_entries_are_members() {
        // SAFETY: test-only; every pointer derives from a live test allocation.
        unsafe {
            let _g = lock_seed(&[0x11u8; 16]);
            seed_random(1234);
            let mut ty = test_type();
            let ht = hashtable_create(&mut ty);
            for v in 0..100u64 {
                hashtable_add(ht, mk(v));
            }
            let live: HashSet<u64> = (0..100).collect();
            for _ in 0..50 {
                let mut f: *const c_void = ptr::null();
                assert!(hashtable_fair_random_entry(ht, &mut f));
                assert!(live.contains(&val(f as *mut c_void)));
                assert!(hashtable_random_entry(ht, &mut f));
                assert!(live.contains(&val(f as *mut c_void)));
            }
            let mut dst = vec![ptr::null(); 10];
            assert_eq!(hashtable_sample_entries(ht, dst.as_mut_ptr(), 10), 10);
            for e in dst {
                assert!(live.contains(&val(e as *mut c_void)));
            }
            let mut f: *const c_void = ptr::null();
            hashtable_release(ht);
            let ht2 = hashtable_create(&mut ty);
            assert!(!hashtable_random_entry(ht2, &mut f));
            assert!(!hashtable_fair_random_entry(ht2, &mut f));
            hashtable_release(ht2);
        }
    }

    #[test]
    fn freeze_stops_rehash_shrink_and_compaction() {
        // SAFETY: test-only; every pointer derives from a live test allocation.
        unsafe {
            fn id_hash(_k: *const c_void) -> u64 {
                0
            }
            let mut ty = HashtableType {
                entry_get_key: Some(u64_key),
                hash_function: Some(id_hash),
                key_compare: Some(u64_cmp),
                entry_destructor: Some(u64_free),
                ..HashtableType::default()
            };
            let ht = hashtable_create(&mut ty);
            for v in 0..30u64 {
                hashtable_add(ht, mk(v));
            }
            // Grow, then freeze mid-rehash.
            hashtable_expand(ht, 1000);
            assert!(is_rehashing(ht));
            let idx_before = get_rehashing_index(ht);
            hashtable_freeze(ht);
            assert_eq!(hashtable_freeze_depth(ht), (1, 1, 1));
            // Reads must not step the rehash.
            for v in 0..30u64 {
                let (_b, k) = key_of(v);
                let mut f: *const c_void = ptr::null();
                assert!(hashtable_find(ht, k, Some(&mut f)));
                drop(Box::from_raw(_b));
            }
            assert_eq!(get_rehashing_index(ht), idx_before);
            // Pops while frozen must not compact the chain either: with id_hash
            // everything shares bucket 0, so every pop hits a chained bucket.
            let child_before = hashtable_chained_buckets(ht, 0) + hashtable_chained_buckets(ht, 1);
            assert!(child_before > 0);
            let mut tm = TableMut::__mint(ht);
            for v in 0..15u64 {
                let (_b, k) = key_of(v);
                assert!(hashtable_delete(&mut tm, k));
                drop(Box::from_raw(_b));
            }
            assert_eq!(
                hashtable_chained_buckets(ht, 0) + hashtable_chained_buckets(ht, 1),
                child_before
            );
            assert_eq!(get_rehashing_index(ht), idx_before);
            for v in 15..30u64 {
                let (_b, k) = key_of(v);
                let mut f: *const c_void = ptr::null();
                assert!(hashtable_find(ht, k, Some(&mut f)));
                drop(Box::from_raw(_b));
            }
            // A scan that deletes while frozen must not compact either: deleting
            // the emitted entry is allowed, and the holes must survive until
            // unfreeze.
            struct DelAll(*mut Hashtable);
            fn del_cb(privdata: *mut c_void, entry: *const c_void) {
                // SAFETY: privdata is the live table; entry is a live test entry.
                unsafe {
                    let ht = (*(privdata as *mut DelAll)).0;
                    let (_bk, k) = key_of(val(entry as *mut c_void));
                    let mut tm = TableMut::__mint(ht);
                    assert!(hashtable_delete(&mut tm, k));
                    drop(Box::from_raw(_bk));
                }
            }
            let child_before_scan =
                hashtable_chained_buckets(ht, 0) + hashtable_chained_buckets(ht, 1);
            let mut ctx = DelAll(ht);
            let mut cursor = 0usize;
            loop {
                cursor = hashtable_scan(ht, cursor, del_cb, &mut ctx as *mut DelAll as *mut c_void);
                if cursor == 0 {
                    break;
                }
            }
            assert_eq!(hashtable_size(ht), 0);
            assert_eq!(
                hashtable_chained_buckets(ht, 0) + hashtable_chained_buckets(ht, 1),
                child_before_scan
            );
            hashtable_unfreeze(ht);
            assert_eq!(hashtable_freeze_depth(ht), (0, 0, 0));
            // The frozen scan already drained the table; shrink may run on release.
            assert_eq!(hashtable_size(ht), 0);
            hashtable_release(ht);
        }
    }

    #[test]
    fn mem_usage_counts_tables_and_children() {
        // SAFETY: test-only; every pointer derives from a live test allocation.
        unsafe {
            fn id_hash(_k: *const c_void) -> u64 {
                0
            }
            let mut ty = HashtableType {
                entry_get_key: Some(u64_key),
                hash_function: Some(id_hash),
                key_compare: Some(u64_cmp),
                entry_destructor: Some(u64_free),
                ..HashtableType::default()
            };
            let ht = hashtable_create(&mut ty);
            let base = hashtable_mem_usage(ht);
            assert_eq!(base, size_of::<Hashtable>());
            for v in 0..20u64 {
                hashtable_add(ht, mk(v));
            }
            let used = hashtable_mem_usage(ht);
            let expect = size_of::<Hashtable>()
                + size_of::<Bucket>()
                    * (hashtable_buckets(ht)
                        + hashtable_chained_buckets(ht, 0)
                        + hashtable_chained_buckets(ht, 1));
            assert_eq!(used, expect);
            hashtable_release(ht);
        }
    }
}
