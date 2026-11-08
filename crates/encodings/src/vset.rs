//! Port of valkey-9.1.2 `vset.c`/`vset.h`: the volatile set that tracks
//! hash fields with an expiry.
//!
//! Tiers (same thresholds as C): `NONE` (empty) → `SINGLE` (one entry, the
//! entry pointer itself) → `VECTOR` (sorted, at most 127) → `RAX` (ordered
//! time buckets). Hashtable storage exists only inside RAX buckets whose
//! entries cannot be split into smaller windows, exactly like C.
//!
//! Storage (exactly like C, whose `vset` is just `void *`): the hash table's
//! metadata slot holds a tagged pointer. Null means no volatile fields.
//! Bit 0 set means SINGLE: the entry pointer itself (entry blocks are
//! 8-aligned, so bit 0 is free and no allocation exists at this tier).
//! Tag `0x2` means VECTOR: a boxed sorted `Vec` of entry pointers.
//! Tag `0x6` means RAX: a boxed `BTreeMap` of time-window buckets (C uses a
//! `rax` tree; the observable behaviour is the same — buckets keyed by the
//! window end (`get_max_bucket_ts`), ordered numerically like C's big-endian
//! keys, with the same seek-first-greater rule — but there is no rax
//! dependency in this crate). Per-field memory stays at or under Valkey
//! because buckets are few (expiries coalesce into 16 ms–8192 ms windows).
//!
//! Tags travel on the pointer with `map_addr` (provenance-preserving, so this
//! stays sound under Miri's strict provenance); the tag bits are read with
//! `addr`. Boxed payloads round-trip through `into_raw`/`from_raw` exactly
//! once per install/remove, like C's `zmalloc`/`zfree`.
//!
//! The set stores raw entry pointers only; entries are owned by the hash
//! table. Every `unsafe` block carries a `// SAFETY:` comment.

use std::collections::{BTreeMap, HashSet};
use std::ffi::c_void;

pub type Mstime = i64;
pub const EXPIRY_NONE: Mstime = -1;

/// `VOLATILESET_VECTOR_BUCKET_MAX_SIZE` of vset.c.
pub const VECTOR_MAX: usize = 127;
/// `VOLATILESET_BUCKET_INTERVAL_MIN` of vset.c (16 ms).
pub const BUCKET_MIN: i64 = 1 << 4;
/// `VOLATILESET_BUCKET_INTERVAL_MAX` of vset.c (8192 ms).
pub const BUCKET_MAX: i64 = 1 << 13;

/// `vsetGetExpiryFunc` of vset.h.
pub type GetExpiry = fn(*const c_void) -> Mstime;

// port of valkey-9.1.2 vset.c:get_bucket_ts
pub fn bucket_ts(expiry: Mstime) -> Mstime {
    let aligned = expiry & !(BUCKET_MIN - 1);
    if aligned > i64::MAX - BUCKET_MIN {
        return i64::MAX;
    }
    aligned + BUCKET_MIN
}

// port of valkey-9.1.2 vset.c:get_max_bucket_ts
pub fn max_bucket_ts(expiry: Mstime) -> Mstime {
    let aligned = expiry & !(BUCKET_MAX - 1);
    if aligned > i64::MAX - BUCKET_MAX {
        return i64::MAX;
    }
    aligned + BUCKET_MAX
}

fn expiry_of(get: GetExpiry, entry: *const c_void) -> Mstime {
    get(entry)
}

/// One RAX time bucket: a sorted vector, or a pointer set when the entries
/// cannot be split into smaller windows (C's HT tier).
enum Bucket {
    Vec(Vec<*mut c_void>),
    Set(HashSet<*mut c_void>),
}

impl Bucket {
    fn len(&self) -> usize {
        match self {
            Bucket::Vec(v) => v.len(),
            Bucket::Set(s) => s.len(),
        }
    }

    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Memory held by the bucket itself (not the entries, which the hash owns).
    fn mem_usage(&self) -> usize {
        match self {
            // C: pv->alloc; here capacity * 8 (pointer) — same order.
            Bucket::Vec(v) => {
                size_of::<Vec<*mut c_void>>() + v.capacity() * size_of::<*mut c_void>()
            }
            // C: hashtableMemUsage; approximate with entries * (8 + overhead).
            Bucket::Set(s) => {
                size_of::<HashSet<*mut c_void>>() + s.capacity() * (size_of::<*mut c_void>() + 8)
            }
        }
    }
}

// Tags on the metadata slot pointer (C's `VSET_BUCKET_*`; entries and boxes
// are 8-aligned, so the low three bits are free).
const TAG_SINGLE: usize = 0x1;
const TAG_VECTOR: usize = 0x2;
const TAG_RAX: usize = 0x6;
const TAG_MASK: usize = 0x7;

/// The tier stored in `slot` (`NONE` when null).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Tier {
    None,
    Single,
    Vector,
    Rax,
}

fn tier_of(slot: *const c_void) -> Tier {
    if slot.is_null() {
        return Tier::None;
    }
    // Port of C's `vsetBucketType`: bit 0 set means SINGLE (entry pointers
    // are field-sds data addresses, always odd); otherwise the tag is the
    // low three bits (boxes are 8-aligned).
    let bits = slot.addr() & TAG_MASK;
    if bits & TAG_SINGLE != 0 {
        return Tier::Single;
    }
    match bits {
        TAG_VECTOR => Tier::Vector,
        TAG_RAX => Tier::Rax,
        // Even untagged pointers are never stored; treat defensively as empty.
        _ => Tier::None,
    }
}

/// The entry pointer of a SINGLE slot.
///
/// # Safety
/// `slot` holds a SINGLE entry pointer.
unsafe fn single_entry(slot: *const c_void) -> *mut c_void {
    debug_assert_eq!(tier_of(slot), Tier::Single);
    // SAFETY: caller contract. No unmasking: entry pointers are field-sds
    // data addresses, whose header sizes (1/3/5/9/17) plus the even expiry
    // offset keep bit 0 set (like C's "assuming sds"), so the stored pointer
    // IS the entry (`map_addr` with `| 1` below is a no-op for them).
    slot as *mut c_void
}

/// The boxed payload of a VECTOR slot.
///
/// # Safety
/// `slot` holds a VECTOR-tagged box; the returned borrow is the only live
/// access to that box.
unsafe fn vec_box<'a>(slot: *mut c_void) -> &'a mut Vec<*mut c_void> {
    debug_assert_eq!(tier_of(slot as *const c_void), Tier::Vector);
    // SAFETY: caller contract; the box came from `Box::into_raw` and is
    // reconstituted only by `take_vec` (ownership transfer) or borrowed
    // here without freeing.
    unsafe { &mut *(slot.map_addr(|a| a & !TAG_MASK) as *mut Vec<*mut c_void>) }
}

/// The boxed payload of a RAX slot.
///
/// # Safety
/// As in [`vec_box`], for the map box.
unsafe fn rax_box<'a>(slot: *mut c_void) -> &'a mut BTreeMap<Mstime, Bucket> {
    debug_assert_eq!(tier_of(slot as *const c_void), Tier::Rax);
    // SAFETY: caller contract; as in `vec_box`.
    unsafe { &mut *(slot.map_addr(|a| a & !TAG_MASK) as *mut BTreeMap<Mstime, Bucket>) }
}

/// Install `entry` as the SINGLE tier (stored as-is: entry pointers are
/// field-sds data addresses, always odd, so bit 0 already marks SINGLE).
///
/// # Safety
/// `entry` is a live hash-table entry (an odd field-sds address).
unsafe fn install_single(entry: *mut c_void) -> *mut c_void {
    // Release-mode assert (not debug-only): an even pointer here would
    // mistier as None/Vector/Rax and corrupt the set, so violation must
    // panic in every build. Entry addresses stay odd because the sds header
    // sizes (1/3/5/9/17) plus the even expiry offset keep bit 0 set.
    assert_eq!(
        (entry as *const c_void).addr() & TAG_SINGLE,
        TAG_SINGLE,
        "SINGLE-tier entry pointer must be odd"
    );
    // SAFETY: asserted above; `map_addr` preserves provenance (`| 1` is a no-op).
    (entry as *const c_void).map_addr(|a| a | TAG_SINGLE) as *mut c_void
}

/// Install a boxed VECTOR payload, transferring ownership to the slot.
fn install_vec(v: Vec<*mut c_void>) -> *mut c_void {
    let raw = Box::into_raw(Box::new(v));
    // SAFETY: `Box` is 8-aligned, so the tag bits are free; `map_addr`
    // preserves the box provenance for the later `from_raw`.
    (raw as *const c_void).map_addr(|a| a | TAG_VECTOR) as *mut c_void
}

/// Install a boxed RAX payload, transferring ownership to the slot.
fn install_rax(rax: BTreeMap<Mstime, Bucket>) -> *mut c_void {
    let raw = Box::into_raw(Box::new(rax));
    // SAFETY: as in `install_vec`.
    (raw as *const c_void).map_addr(|a| a | TAG_RAX) as *mut c_void
}
/// Take ownership of a VECTOR payload (the slot must be rewritten by the
/// caller). Moves the `Vec` out, freeing the box shell.
///
/// # Safety
/// `slot` holds a VECTOR-tagged box with no other live access; the caller
/// takes ownership and must not use the old box again.
unsafe fn take_vec(slot: *mut c_void) -> Vec<*mut c_void> {
    debug_assert_eq!(tier_of(slot as *const c_void), Tier::Vector);
    // SAFETY: caller contract; pairs with `install_vec`'s `into_raw`. Moving
    // the Vec out frees the 24-byte shell; the buffer moves with it.
    unsafe { *Box::from_raw(slot.map_addr(|a| a & !TAG_MASK) as *mut Vec<*mut c_void>) }
}

/// Take ownership of a RAX payload (the slot must be rewritten by the caller).
/// Moves the map out, freeing the box shell.
///
/// # Safety
/// As in [`take_vec`], for the map box.
unsafe fn take_rax(slot: *mut c_void) -> BTreeMap<Mstime, Bucket> {
    debug_assert_eq!(tier_of(slot as *const c_void), Tier::Rax);
    // SAFETY: caller contract; pairs with `install_rax`'s `into_raw`.
    unsafe { *Box::from_raw(slot.map_addr(|a| a & !TAG_MASK) as *mut BTreeMap<Mstime, Bucket>) }
}
/// Whether `slot` tracks nothing (null, or a payload that emptied).
pub fn slot_is_empty(slot: *const c_void) -> bool {
    match tier_of(slot) {
        Tier::None => true,
        Tier::Single => false,
        Tier::Vector => {
            // SAFETY: slot holds a live box, borrowed read-only.
            unsafe { (*vec_box(slot as *mut c_void)).is_empty() }
        }
        Tier::Rax => {
            // SAFETY: slot holds a live box, borrowed read-only.
            unsafe { (*rax_box(slot as *mut c_void)).is_empty() }
        }
    }
}

// port of valkey-9.1.2 vset.c:vsetAddEntry
/// Adds `entry` (whose expiry `get` reports, never `EXPIRY_NONE`). Returns
/// false when the entry was already tracked (pointer present).
///
/// # Safety
/// `slot` points to the hash table's live metadata slot; `entry` is a live
/// 8-aligned hash entry owned by that table.
pub unsafe fn vset_add(slot: *mut *mut c_void, get: GetExpiry, entry: *mut c_void) -> bool {
    // SAFETY: `slot` is the table's live metadata word (caller contract).
    let expiry = expiry_of(get, entry as *const c_void);
    debug_assert!(expiry != EXPIRY_NONE);
    unsafe {
        let cur = *slot;
        match tier_of(cur as *const c_void) {
            Tier::None => {
                *slot = install_single(entry);
                true
            }
            Tier::Single => {
                let single = single_entry(cur as *const c_void);
                if single == entry {
                    return false;
                }
                // SINGLE -> VECTOR(2, sorted).
                let e0 = expiry_of(get, single as *const c_void);
                let mut v = Vec::with_capacity(2);
                if e0 <= expiry {
                    v.push(single);
                    v.push(entry);
                } else {
                    v.push(entry);
                    v.push(single);
                }
                *slot = install_vec(v);
                true
            }
            Tier::Vector => {
                let v = vec_box(cur);
                if v.len() < VECTOR_MAX {
                    if v.contains(&entry) {
                        return false;
                    }
                    let pos = v.partition_point(|&e| expiry_of(get, e as *const c_void) < expiry);
                    v.insert(pos, entry);
                    return true;
                }
                // Full: migrate to RAX like C's VECTOR->RAX path, then insert
                // into the fresh map. Ownership of the old box transfers here,
                // so no borrow is live when the slot is rewritten.
                let old: Vec<*mut c_void> = take_vec(cur);
                let min_e = expiry_of(get, old[0] as *const c_void);
                let max_e = expiry_of(get, old[old.len() - 1] as *const c_void);
                let mut rax: BTreeMap<Mstime, Bucket> = BTreeMap::new();
                if max_bucket_ts(min_e) == max_bucket_ts(max_e) {
                    rax.insert(max_bucket_ts(max_e), Bucket::Vec(old));
                } else {
                    for e in old {
                        insert_rax(&mut rax, get, e);
                    }
                }
                *slot = install_rax(rax);
                insert_rax(rax_box(*slot), get, entry)
            }
            Tier::Rax => insert_rax(rax_box(cur), get, entry),
        }
    }
}

// port of valkey-9.1.2 vset.c:insertToBucket_RAX
fn insert_rax(rax: &mut BTreeMap<Mstime, Bucket>, get: GetExpiry, entry: *mut c_void) -> bool {
    let expiry = expiry_of(get, entry as *const c_void);
    // port of valkey-9.1.2 vset.c:findBucket: first bucket key greater than
    // the expiry (exact match only for LLONG_MAX); not a candidate when it
    // spans too far in the future.
    let key = if expiry == i64::MAX {
        expiry
    } else {
        expiry.wrapping_add(1)
    };
    let bucket_ts = rax
        .range(key..)
        .next()
        .map(|(&k, _)| k)
        .filter(|&b| max_bucket_ts(expiry) >= b);
    if let Some(bts) = bucket_ts {
        // Check-then-act without overlapping borrows (borrow ends before get_mut).
        let present = rax.get(&bts).is_some_and(|b| bucket_contains(b, entry));
        if present {
            return false;
        }
        // A full vector bucket splits (or repositions) first, like C's
        // `insertToBucket_RAX` → `splitBucketIfPossible` path.
        let full = matches!(rax.get(&bts), Some(Bucket::Vec(v)) if v.len() >= VECTOR_MAX);
        if full {
            if split_rax_bucket(rax, bts, get) {
                return insert_rax(rax, get, entry);
            }
            // Unsplittable: convert to the pointer set (C's HT tier).
            let bucket = rax.get_mut(&bts).expect("bucket just found");
            if let Bucket::Vec(v) = bucket {
                let taken = std::mem::take(v);
                let mut set: HashSet<*mut c_void> = HashSet::with_capacity(taken.len() + 1);
                for e in taken {
                    set.insert(e);
                }
                set.insert(entry);
                *bucket = Bucket::Set(set);
                return true;
            }
        }
        let bucket = rax.get_mut(&bts).expect("bucket just found");
        return bucket_insert(bucket, get, entry);
    }
    // No candidate: a new bucket keyed by the max window.
    rax.insert(max_bucket_ts(expiry), Bucket::Vec(vec![entry]));
    true
}

// port of valkey-9.1.2 vset.c:splitBucketIfPossible
/// Splits (or repositions) the full vector bucket at `bts`: sorted first,
/// like C; a bucket spanning a larger window than needed moves to its true
/// max window, otherwise the 16 ms split point divides it in two. Returns
/// true when the map changed and the caller must retry the insert.
fn split_rax_bucket(rax: &mut BTreeMap<Mstime, Bucket>, bts: Mstime, get: GetExpiry) -> bool {
    let Some(Bucket::Vec(mut v)) = rax.remove(&bts) else {
        return false;
    };
    // C sorts the vector before deciding.
    v.sort_by_key(|&e| expiry_of(get, e as *const c_void));
    if v.len() < 2 {
        rax.insert(bts, Bucket::Vec(v));
        return false;
    }
    let lo = bucket_ts(expiry_of(get, v[0] as *const c_void));
    let hi = bucket_ts(expiry_of(get, v[v.len() - 1] as *const c_void));
    if hi < bts {
        // The bucket spans a larger window than needed: reposition it.
        merge_bucket_vec(rax, hi, v, get);
        true
    } else if lo != hi {
        let Some((at, split_ts)) = split_position(&v, get) else {
            rax.insert(bts, Bucket::Vec(v));
            return false;
        };
        if split_ts == bts {
            rax.insert(bts, Bucket::Vec(v));
            return false;
        }
        let tail = v.split_off(at);
        // C keeps the tail under the old key and files the head at the
        // split window.
        rax.insert(bts, Bucket::Vec(tail));
        merge_bucket_vec(rax, split_ts, v, get);
        true
    } else {
        // Unsplittable: the caller converts to the pointer set.
        rax.insert(bts, Bucket::Vec(v));
        false
    }
}

/// Files a split-off head vector under `key`, merging with a bucket that
/// may already sit there (same window, created concurrently).
fn merge_bucket_vec(
    rax: &mut BTreeMap<Mstime, Bucket>,
    key: Mstime,
    mut v: Vec<*mut c_void>,
    get: GetExpiry,
) {
    match rax.remove(&key) {
        None => {
            rax.insert(key, Bucket::Vec(v));
        }
        Some(Bucket::Vec(mut w)) => {
            w.append(&mut v);
            w.sort_by_key(|&e| expiry_of(get, e as *const c_void));
            rax.insert(key, Bucket::Vec(w));
        }
        Some(Bucket::Set(mut s)) => {
            for e in v.drain(..) {
                s.insert(e);
            }
            rax.insert(key, Bucket::Set(s));
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn bucket_contains(bucket: &Bucket, entry: *mut c_void) -> bool {
    match bucket {
        Bucket::Vec(v) => v.contains(&entry),
        Bucket::Set(s) => s.contains(&entry),
    }
}

fn bucket_insert(bucket: &mut Bucket, get: GetExpiry, entry: *mut c_void) -> bool {
    match bucket {
        Bucket::Vec(v) => {
            if v.contains(&entry) {
                return false;
            }
            if v.len() < VECTOR_MAX {
                let expiry = expiry_of(get, entry as *const c_void);
                let pos = v.partition_point(|&e| expiry_of(get, e as *const c_void) < expiry);
                v.insert(pos, entry);
                return true;
            }
            // Full: the RAX caller splits first and only falls through here
            // when the bucket is unsplittable, so convert to the pointer set
            // (C's HT tier).
            let taken = std::mem::take(v);
            let mut set: HashSet<*mut c_void> = HashSet::with_capacity(taken.len() + 1);
            for e in taken {
                set.insert(e);
            }
            set.insert(entry);
            *bucket = Bucket::Set(set);
            true
        }
        Bucket::Set(s) => s.insert(entry),
    }
}

/// C's `findSplitPosition`: the first index where adjacent 16 ms windows
/// differ, searching outward from the middle. `None` = unsplittable.
fn split_position(v: &[*mut c_void], get: GetExpiry) -> Option<(usize, Mstime)> {
    if v.len() < 2 {
        return None;
    }
    let mid = v.len() / 2;
    let mut offset = 0usize;
    loop {
        let left = mid.saturating_sub(offset);
        let right = mid + offset;
        if left > 0 && left < v.len() {
            let a = bucket_ts(expiry_of(get, v[left - 1] as *const c_void));
            let b = bucket_ts(expiry_of(get, v[left] as *const c_void));
            if a < b {
                return Some((left, a));
            }
        }
        if right > 0 && right < v.len() {
            let a = bucket_ts(expiry_of(get, v[right - 1] as *const c_void));
            let b = bucket_ts(expiry_of(get, v[right] as *const c_void));
            if a < b {
                return Some((right, a));
            }
        }
        offset += 1;
        if mid.saturating_sub(offset) < 1 && mid + offset >= v.len() {
            break;
        }
    }
    None
}

// port of valkey-9.1.2 vset.c:vsetRemoveEntryWithExpiry
/// Removes `entry` known to expire at `expiry`. Returns whether it was present.
///
/// # Safety
/// `slot` points to the hash table's live metadata slot.
pub unsafe fn vset_remove_with_expiry(
    slot: *mut *mut c_void,
    get: GetExpiry,
    entry: *mut c_void,
    expiry: Mstime,
) -> bool {
    // SAFETY: `slot` is the table's live metadata word (caller contract).
    unsafe {
        let cur = *slot;
        match tier_of(cur as *const c_void) {
            Tier::None => false,
            Tier::Single => {
                if single_entry(cur as *const c_void) == entry {
                    *slot = std::ptr::null_mut();
                    true
                } else {
                    false
                }
            }
            Tier::Vector => {
                // Take ownership up front so the box is freed on every path
                // below (re-boxed on stay, dropped on collapse to SINGLE).
                let mut v = take_vec(cur);
                let Some(pos) = v.iter().position(|&e| e == entry) else {
                    *slot = install_vec(v);
                    return false;
                };
                v.swap_remove(pos);
                // Keep sorted (swap_remove may break order; re-sort is O(n log
                // n) but removals are rare).
                v.sort_by_key(|&e| expiry_of(get, e as *const c_void));
                if v.len() <= 1 {
                    let only = v.pop();
                    // `v` drops here, freeing a shrunken buffer if any.
                    *slot = match only {
                        // SAFETY: `only` came from this table's set (live entry).
                        Some(e) => install_single(e),
                        None => std::ptr::null_mut(),
                    };
                } else {
                    *slot = install_vec(v);
                }
                true
            }
            Tier::Rax => {
                // The map borrows end before any slot rewrite: removals take
                // ownership-free borrows, and the collapse path re-adds the
                // survivor through the top-level add below.
                let removed;
                let mut survivors: Vec<*mut c_void> = Vec::new();
                {
                    let rax = rax_box(cur);
                    removed = rax_remove(rax, get, entry, expiry, &mut survivors);
                }
                if !removed {
                    return false;
                }
                for e in survivors {
                    vset_add(slot, get, e);
                }
                if slot_is_empty(*slot as *const c_void) {
                    // The map emptied: free the box (C's `raxFree` when the
                    // last bucket goes).
                    drop(take_rax(*slot));
                    *slot = std::ptr::null_mut();
                } else {
                    shrink_rax(slot, get);
                }
                true
            }
        }
    }
}

// port of valkey-9.1.2 vset.c:vsetRemoveEntry
///
/// # Safety
/// `slot` points to the hash table's live metadata slot.
pub unsafe fn vset_remove(slot: *mut *mut c_void, get: GetExpiry, entry: *mut c_void) -> bool {
    let expiry = expiry_of(get, entry as *const c_void);
    // SAFETY: forwarded contract.
    unsafe { vset_remove_with_expiry(slot, get, entry, expiry) }
}

fn rax_remove(
    rax: &mut BTreeMap<Mstime, Bucket>,
    get: GetExpiry,
    entry: *mut c_void,
    expiry: Mstime,
    survivors: &mut Vec<*mut c_void>,
) -> bool {
    let key = if expiry == i64::MAX {
        expiry
    } else {
        expiry.wrapping_add(1)
    };
    let bts = rax
        .range(key..)
        .next()
        .map(|(&k, _)| k)
        .filter(|&b| max_bucket_ts(expiry) >= b);
    let Some(bts) = bts else { return false };
    let mut drop_bucket = false;
    {
        let bucket = rax.get_mut(&bts).expect("bucket just found");
        let removed = match bucket {
            Bucket::Vec(v) => {
                if let Some(pos) = v.iter().position(|&e| e == entry) {
                    // C's RAX-sub-vector removal is order-preserving (pop=true
                    // only at top level); keep sorted.
                    v.remove(pos);
                    true
                } else {
                    false
                }
            }
            Bucket::Set(s) => s.remove(&entry),
        };
        if !removed {
            return false;
        }
        // C's shrinkRaxBucketIfPossible collapses a single small bucket. A
        // bucket left with one entry hands its survivor back so the caller
        // re-tracks it at top level (dropping it here would lose expiry
        // tracking for a live field). C's `removeFromBucket_HASHTABLE`
        // downgrades an HT of size 1 to SINGLE and keeps it.
        if bucket.is_empty() {
            drop_bucket = true;
        } else if bucket.len() == 1 {
            match bucket {
                Bucket::Vec(v) => survivors.push(v[0]),
                Bucket::Set(s) => {
                    let sole = *s.iter().next().expect("len 1 set has a survivor");
                    survivors.push(sole);
                }
            }
            drop_bucket = true;
        }
    }
    if drop_bucket {
        rax.remove(&bts);
    }
    let _ = get;
    true
}

// port of valkey-9.1.2 vset.c:shrinkRaxBucketIfPossible
/// Collapses a RAX holding a single small vector bucket back to the
/// top-level SINGLE (one entry) or VECTOR tier, like C. A full vector or a
/// pointer-set bucket stays RAX (C never converts its only HT bucket).
///
/// # Safety
/// `slot` points to the hash table's live metadata slot.
unsafe fn shrink_rax(slot: *mut *mut c_void, get: GetExpiry) {
    // SAFETY: `slot` is the table's live metadata word (caller contract).
    unsafe {
        if tier_of(*slot as *const c_void) != Tier::Rax {
            return;
        }
        let collapse = {
            let rax = rax_box(*slot);
            if rax.len() != 1 {
                return;
            }
            let (_, bucket) = rax.iter().next().expect("len 1 map has a bucket");
            matches!(bucket, Bucket::Vec(v) if v.len() < VECTOR_MAX)
        };
        if !collapse {
            return;
        }
        let mut rax = take_rax(*slot);
        let (_, bucket) = rax.pop_first().expect("len 1 map has a bucket");
        let Bucket::Vec(mut v) = bucket else {
            *slot = install_rax(rax);
            return;
        };
        // C sorts the surviving vector before making it the top bucket.
        v.sort_by_key(|&e| expiry_of(get, e as *const c_void));
        // `rax` drops here (now empty); the box shell is freed.
        drop(rax);
        *slot = match v.len() {
            0 => std::ptr::null_mut(),
            1 => {
                // SAFETY: the survivor came from this table's set (live entry).
                install_single(v[0])
            }
            _ => install_vec(v),
        };
    }
}

// port of valkey-9.1.2 vset.c:vsetUpdateEntry
/// Moves `old_entry` (expiring at `old_expiry`) to `new_entry` at `new_expiry`.
/// Either pointer may be null (add-only / remove-only), like C.
///
/// # Safety
/// `slot` points to the hash table's live metadata slot.
#[allow(clippy::too_many_arguments)]
pub unsafe fn vset_update(
    slot: *mut *mut c_void,
    get: GetExpiry,
    old_entry: *mut c_void,
    new_entry: *mut c_void,
    old_expiry: Mstime,
    new_expiry: Mstime,
) -> bool {
    // SAFETY: `slot` is the table's live metadata word (caller contract).
    unsafe {
        if !old_entry.is_null() && !new_entry.is_null() && old_entry == new_entry {
            if old_expiry == new_expiry {
                return true;
            }
            // Same pointer, new expiry: remove + re-add (resorts).
            vset_remove_with_expiry(slot, get, old_entry, old_expiry);
            return vset_add(slot, get, new_entry);
        }
        if !new_entry.is_null() && (old_entry.is_null() || old_expiry == EXPIRY_NONE) {
            if new_expiry == EXPIRY_NONE {
                return true;
            }
            return vset_add(slot, get, new_entry);
        }
        if !old_entry.is_null() && (new_entry.is_null() || new_expiry == EXPIRY_NONE) {
            if old_expiry == EXPIRY_NONE {
                return true;
            }
            return vset_remove_with_expiry(slot, get, old_entry, old_expiry);
        }
        if old_entry.is_null() || new_entry.is_null() {
            return true;
        }
        vset_remove_with_expiry(slot, get, old_entry, old_expiry);
        vset_add(slot, get, new_entry)
    }
}

// port of valkey-9.1.2 vset.c:vsetRemoveExpired
/// Removes up to `max_count` entries expiring at or before `now`, oldest
/// first. Removed pointers are pushed to `out` (the caller pops them from its
/// hash table and frees them, like C's `expiryFunc`).
///
/// # Safety
/// `slot` points to the hash table's live metadata slot.
pub unsafe fn vset_remove_expired(
    slot: *mut *mut c_void,
    get: GetExpiry,
    now: Mstime,
    max_count: usize,
    out: &mut Vec<*mut c_void>,
) -> usize {
    // SAFETY: `slot` is the table's live metadata word (caller contract).
    unsafe {
        let cur = *slot;
        let mut removed = 0usize;
        // SINGLE: expiry <= now -> NONE.
        if tier_of(cur as *const c_void) == Tier::Single {
            let single = single_entry(cur as *const c_void);
            if expiry_of(get, single as *const c_void) <= now && out.len() < max_count {
                out.push(single);
                *slot = std::ptr::null_mut();
                return 1;
            }
            return 0;
        }
        // Top-level VECTOR: sorted, so a linear prefix expires. Take
        // ownership up front so the box is freed on collapse to SINGLE.
        if tier_of(cur as *const c_void) == Tier::Vector {
            let mut v = take_vec(cur);
            // Port of C's `vsetBucketRemoveExpired_VECTOR`: at most the
            // remaining budget expires, oldest first (the vector is sorted).
            let budget = max_count.saturating_sub(out.len());
            let mut n = 0usize;
            while n < v.len() && n < budget && expiry_of(get, v[n] as *const c_void) <= now {
                n += 1;
            }
            for &e in v.iter().take(n) {
                out.push(e);
                removed += 1;
            }
            v.drain(..n);
            if v.len() <= 1 {
                let only = v.pop();
                // `v` drops here, freeing a shrunken buffer if any.
                *slot = match only {
                    // SAFETY: `only` is this table's live entry.
                    Some(e) => install_single(e),
                    None => std::ptr::null_mut(),
                };
            } else {
                // port of valkey-9.1.2 vset.c `pvShrinkToFit`: a
                // partially drained vector keeps no slack.
                if n > 0 {
                    v.shrink_to_fit();
                }
                *slot = install_vec(v);
            }
            return removed;
        }
        // RAX: earliest bucket first while its window end <= now... C trusts
        // the bucket key: a bucket whose key <= now is wholly expired.
        if tier_of(cur as *const c_void) == Tier::Rax {
            let rax = rax_box(cur);
            while out.len() < max_count {
                let first = rax.keys().next().copied();
                let Some(bts) = first else { break };
                if bts > now {
                    break;
                }
                let bucket = rax.remove(&bts).expect("bucket just found");
                match bucket {
                    Bucket::Vec(v) => {
                        // Port of C's `vsetBucketRemoveExpired_VECTOR` with
                        // `max_count - count`: the sorted prefix expires;
                        // the remainder (live suffix or over-budget) stays
                        // under its key (C's `raxSetData` + break).
                        let budget = max_count - out.len();
                        let mut v = v;
                        let mut n = 0usize;
                        while n < v.len()
                            && n < budget
                            && expiry_of(get, v[n] as *const c_void) <= now
                        {
                            n += 1;
                        }
                        for &e in v.iter().take(n) {
                            out.push(e);
                            removed += 1;
                        }
                        v.drain(..n);
                        if v.is_empty() {
                            // Bucket drained: continue to the next bucket.
                            continue;
                        }
                        // port of valkey-9.1.2 vset.c `pvShrinkToFit`.
                        if n > 0 {
                            v.shrink_to_fit();
                        }
                        rax.insert(bts, Bucket::Vec(v));
                        break;
                    }
                    Bucket::Set(st) => {
                        // Port of C's `vsetBucketRemoveExpired_HASHTABLE`:
                        // up to the remaining budget expires; the rest stays
                        // tracked (a lone survivor downgrades to a vector,
                        // like C's SINGLE downgrade).
                        let budget = max_count - out.len();
                        let mut kept: Vec<*mut c_void> = Vec::new();
                        let mut n = 0usize;
                        for e in st {
                            if n < budget && expiry_of(get, e as *const c_void) <= now {
                                out.push(e);
                                removed += 1;
                                n += 1;
                            } else {
                                kept.push(e);
                            }
                        }
                        if kept.is_empty() {
                            continue;
                        }
                        if kept.len() == 1 {
                            rax.insert(bts, Bucket::Vec(kept));
                        } else {
                            rax.insert(bts, Bucket::Set(kept.into_iter().collect()));
                        }
                        break;
                    }
                }
            }
            let empty = rax.is_empty();
            // The borrow ends here; ownership transfers below.
            if empty {
                // The map emptied: free the box (slot goes back to NONE).
                drop(take_rax(cur));
                *slot = std::ptr::null_mut();
            } else {
                shrink_rax(slot, get);
            }
            return removed;
        }
        removed
    }
}

// port of valkey-9.1.2 vset.c:vsetEstimatedEarliestExpiry
///
/// # Safety
/// `slot` holds a live tagged payload (or null); only reads.
pub unsafe fn vset_estimated_earliest_expiry(slot: *const c_void, get: GetExpiry) -> Mstime {
    // SAFETY: slot payloads are live (caller contract); only reads.
    unsafe {
        match tier_of(slot) {
            Tier::None => -1,
            Tier::Single => expiry_of(get, single_entry(slot)),
            Tier::Vector => {
                let v = &*vec_box(slot as *mut c_void);
                match v.first() {
                    Some(&first) => expiry_of(get, first as *const c_void),
                    None => -1,
                }
            }
            Tier::Rax => {
                let rax = &*rax_box(slot as *mut c_void);
                rax.keys().next().copied().unwrap_or(-1)
            }
        }
    }
}

// port of valkey-9.1.2 vset.c:vsetMemUsage
///
/// # Safety
/// `slot` holds a live tagged payload (or null); only reads.
pub unsafe fn vset_mem_usage(slot: *const c_void) -> usize {
    // SAFETY: slot payloads are live (caller contract); only reads.
    unsafe {
        match tier_of(slot) {
            // SINGLE is the bare entry pointer: no allocation (like C).
            Tier::None | Tier::Single => 0,
            Tier::Vector => {
                let v = &*vec_box(slot as *mut c_void);
                size_of::<Vec<*mut c_void>>() + v.capacity() * size_of::<*mut c_void>()
            }
            Tier::Rax => {
                let rax = &*rax_box(slot as *mut c_void);
                let mut total = size_of::<BTreeMap<Mstime, Bucket>>();
                // BTreeMap nodes are heap-allocated; approximate per bucket.
                for bucket in rax.values() {
                    total += 48 + bucket.mem_usage();
                }
                total
            }
        }
    }
}

/// A detached vset payload (ADR-0010 (c) §5.2 M-e), moved out of the hash
/// metadata slot in O(1). Opaque: the payload boxes are not exposed, and the
/// entry pointers inside are **never dereferenced** (the hash owns the
/// entries). Dropping it frees only the `Vec`/`HashSet`/`BTreeMap` storage.
pub struct VsetPayload(VsetPayloadInner);

enum VsetPayloadInner {
    Vector(Vec<*mut c_void>),
    /// The map is only moved/dropped, never inspected (is_large is constant
    /// for this tier); keep the field for its Drop impl.
    #[allow(dead_code)]
    Rax(BTreeMap<Mstime, Bucket>),
}

impl VsetPayload {
    /// Whether freeing the payload is worth a bio job: a RAX tree always; a
    /// VECTOR above 64 entry pointers (the same effort threshold the lazy
    /// free decision uses).
    pub fn is_large(&self) -> bool {
        match &self.0 {
            VsetPayloadInner::Vector(v) => v.len() > 64,
            VsetPayloadInner::Rax(_) => true,
        }
    }
}

// SAFETY: the payload is an exclusively owned box of pointers. The pointers
// are only ever moved/dropped as values, never dereferenced, and dropping the
// payload frees only the `Vec`/`HashSet`/`BTreeMap` storage; no executor
// state is touched. The hash entries they name are freed separately by the
// hash, on the same thread that owns them.
unsafe impl Send for VsetPayload {}

/// Detach the vset payload in O(1) and null the slot, leaving the entries
/// owned by the hash (ADR §5.2). `None` for NONE/SINGLE, which hold no
/// allocation.
///
/// # Safety
/// `slot` points to the hash table's live metadata slot whose payload (if
/// any) is owned by this table; the caller must not use the old payload.
pub unsafe fn vset_take_payload(slot: *mut *mut c_void) -> Option<VsetPayload> {
    // SAFETY: caller contract; each box pairs with its `install_*`.
    unsafe {
        let cur = *slot;
        let payload = match tier_of(cur as *const c_void) {
            Tier::Vector => Some(VsetPayload(VsetPayloadInner::Vector(take_vec(cur)))),
            Tier::Rax => Some(VsetPayload(VsetPayloadInner::Rax(take_rax(cur)))),
            Tier::None | Tier::Single => None,
        };
        *slot = std::ptr::null_mut();
        payload
    }
}

/// Frees a VECTOR or RAX payload box and nulls the slot (entries stay owned
/// by the hash, like C's `vsetRelease` which frees buckets but not entries).
/// SINGLE and NONE hold no allocation.
///
/// # Safety
/// `slot` points to the hash table's live metadata slot whose payload (if
/// any) is owned by this table.
pub unsafe fn vset_free_payload(slot: *mut *mut c_void) {
    // SAFETY: caller contract.
    unsafe {
        drop(vset_take_payload(slot));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    thread_local! {
        static EXPIRIES: Cell<*const Vec<Mstime>> = const { Cell::new(std::ptr::null()) };
    }

    // Fake entries live at odd addresses (like real field-sds data
    // pointers): an 8-aligned 16-byte box with the expiry written unaligned
    // at +1 (the +1 offset of an even base is always odd).
    fn box_expiry(v: Mstime) -> Box<[u64; 2]> {
        let mut b = Box::new([0u64; 2]);
        unsafe {
            ((&mut *b as *mut [u64; 2]) as *mut u8)
                .add(1)
                .cast::<Mstime>()
                .write_unaligned(v);
        }
        b
    }
    fn entry_ptr(b: &mut Box<[u64; 2]>) -> *mut c_void {
        unsafe { ((&mut **b as *mut [u64; 2]) as *mut u8).add(1) as *mut c_void }
    }
    fn get(e: *const c_void) -> Mstime {
        unsafe { (e as *const u8).cast::<Mstime>().read_unaligned() }
    }
    fn set_box_expiry(b: &mut Box<[u64; 2]>, v: Mstime) {
        unsafe {
            ((&mut **b as *mut [u64; 2]) as *mut u8)
                .add(1)
                .cast::<Mstime>()
                .write_unaligned(v);
        }
    }

    #[test]
    fn tiers_and_order() {
        unsafe {
            let mut slot: *mut c_void = std::ptr::null_mut();
            let slot_p: *mut *mut c_void = &raw mut slot;
            assert!(slot_is_empty(slot as *const c_void));
            let mut boxes: Vec<Box<[u64; 2]>> = vec![100, 50, 200, 10, 300]
                .into_iter()
                .map(box_expiry)
                .collect();
            for b in &mut boxes {
                let p = entry_ptr(b);
                assert!(vset_add(slot_p, get, p));
                assert!(!vset_add(slot_p, get, p));
            }
            // 5 entries: still a vector.
            assert_eq!(tier_of(slot as *const c_void), Tier::Vector);
            // Sorted: earliest first.
            let v = vec_box(slot);
            let got: Vec<Mstime> = v.iter().map(|&e| get(e as *const c_void)).collect();
            assert_eq!(got, vec![10, 50, 100, 200, 300]);
            // Remove expired up to now=100.
            let mut out = Vec::new();
            assert_eq!(vset_remove_expired(slot_p, get, 100, 10, &mut out), 3);
            assert_eq!(out.len(), 3);
            // 2 left: still a vector.
            assert_eq!(tier_of(slot as *const c_void), Tier::Vector);
            // Update moves within the vector.
            set_box_expiry(&mut boxes[2], 5);
            let p = entry_ptr(&mut boxes[2]);
            assert!(vset_update(slot_p, get, p, p, 200, 5));
            let mut out2 = Vec::new();
            assert_eq!(vset_remove_expired(slot_p, get, 5, 10, &mut out2), 1);
            vset_free_payload(slot_p);
            assert!(slot.is_null());
            let _ = EXPIRIES;
        }
    }

    // NEW-3: a partially drained vector keeps no slack (port of C's
    // `pvSplit` + `pvShrinkToFit`): memory usage follows the remainder.
    #[test]
    fn partial_drain_shrinks_vector_capacity() {
        unsafe {
            // Top-level VECTOR tier.
            let mut slot: *mut c_void = std::ptr::null_mut();
            let slot_p: *mut *mut c_void = &raw mut slot;
            let mut boxes: Vec<Box<[u64; 2]>> = (0..10).map(|i| box_expiry(10 + i * 10)).collect();
            for b in &mut boxes {
                let p = entry_ptr(b);
                assert!(vset_add(slot_p, get, p));
            }
            assert_eq!(tier_of(slot as *const c_void), Tier::Vector);
            let before = vset_mem_usage(slot as *const c_void);
            let mut out = Vec::new();
            assert_eq!(vset_remove_expired(slot_p, get, 50, 100, &mut out), 5);
            assert_eq!(
                vset_mem_usage(slot as *const c_void),
                size_of::<Vec<*mut c_void>>() + 5 * size_of::<*mut c_void>()
            );
            assert!(vset_mem_usage(slot as *const c_void) < before);
            vset_free_payload(slot_p);
            // RAX bucket tier: one window, over budget.
            let mut slot: *mut c_void = std::ptr::null_mut();
            let slot_p: *mut *mut c_void = &raw mut slot;
            let base: Mstime = 81920;
            let now = base + BUCKET_MAX;
            let mut boxes: Vec<Box<[u64; 2]>> =
                (0..200).map(|i| box_expiry(base + i * 20)).collect();
            for b in &mut boxes {
                let p = entry_ptr(b);
                assert!(vset_add(slot_p, get, p));
            }
            assert_eq!(tier_of(slot as *const c_void), Tier::Rax);
            let before = vset_mem_usage(slot as *const c_void);
            let mut out = Vec::new();
            assert_eq!(vset_remove_expired(slot_p, get, now, 80, &mut out), 80);
            assert!(vset_mem_usage(slot as *const c_void) < before);
            vset_free_payload(slot_p);
            let _ = EXPIRIES;
        }
    }

    #[test]
    fn single_needs_no_allocation() {
        // The SINGLE tier is the bare entry pointer: no box, and the memory
        // usage reports zero (like C).
        unsafe {
            let mut slot: *mut c_void = std::ptr::null_mut();
            let slot_p: *mut *mut c_void = &raw mut slot;
            let mut b = box_expiry(42);
            let p = entry_ptr(&mut b);
            assert!(vset_add(slot_p, get, p));
            assert_eq!(tier_of(slot as *const c_void), Tier::Single);
            assert_eq!(single_entry(slot as *const c_void), p);
            assert_eq!(vset_mem_usage(slot as *const c_void), 0);
            assert!(!slot_is_empty(slot as *const c_void));
            assert_eq!(
                vset_estimated_earliest_expiry(slot as *const c_void, get),
                42
            );
            assert!(vset_remove(slot_p, get, p));
            assert!(slot.is_null());
            assert_eq!(vset_mem_usage(slot as *const c_void), 0);
        }
    }

    // CRITICAL #1: a RAX bucket holding more entries than the per-key
    // budget must not lose the rest when the budget is hit. Port of C's
    // `vsetBucketRemoveExpired_RAX` partial-bucket path: the remainder stays
    // tracked and drains on later cycles, and live fields stay present.
    #[test]
    fn rax_partial_bucket_survives_budget() {
        unsafe {
            let mut slot: *mut c_void = std::ptr::null_mut();
            let slot_p: *mut *mut c_void = &raw mut slot;
            // One 8192 ms window, 20 ms steps: several 16 ms windows, so the
            // migration folds the vector into a single RAX bucket; plus
            // live fields in a later window. C only processes a bucket
            // whose key (window end) is <= now, so `now` is the window end.
            let base: Mstime = 81920;
            let now = base + BUCKET_MAX;
            let mut boxes: Vec<Box<[u64; 2]>> = (0..200)
                .map(|i| box_expiry(base + i * 20))
                .chain((0..50).map(|i| box_expiry(200_000 + i * 20)))
                .collect();
            for b in &mut boxes {
                let p = entry_ptr(b);
                assert!(vset_add(slot_p, get, p));
            }
            assert_eq!(tier_of(slot as *const c_void), Tier::Rax);
            let mut out = Vec::new();
            assert_eq!(vset_remove_expired(slot_p, get, now, 80, &mut out), 80);
            assert_eq!(out.len(), 80);
            // The rest (120 expired + 50 live) is still tracked: a later
            // cycle reclaims the expired remainder, and the live fields go
            // only when their time comes.
            let mut rest = Vec::new();
            assert_eq!(
                vset_remove_expired(slot_p, get, now, 10_000, &mut rest),
                120
            );
            assert_eq!(rest.len(), 120);
            let mut live = Vec::new();
            assert_eq!(
                vset_remove_expired(slot_p, get, i64::MAX, 10_000, &mut live),
                50
            );
            assert!(slot.is_null());
            vset_free_payload(slot_p);
            let _ = EXPIRIES;
        }
    }

    // HIGH #2: a pointer-set bucket shrinking 2->1 keeps its survivor
    // (C's `removeFromBucket_HASHTABLE` downgrades to SINGLE), and every
    // tier transition works both ways with survivors intact.
    #[test]
    fn set_shrink_keeps_the_survivor() {
        unsafe {
            let mut slot: *mut c_void = std::ptr::null_mut();
            let slot_p: *mut *mut c_void = &raw mut slot;
            // Same expiry: unsplittable, so the 128th insert converts the
            // full vector into a pointer set (C's HT tier).
            let mut boxes: Vec<Box<[u64; 2]>> = (0..128).map(|_| box_expiry(50_000)).collect();
            let mut ptrs: Vec<*mut c_void> = Vec::new();
            for b in &mut boxes {
                let p = entry_ptr(b);
                ptrs.push(p);
                assert!(vset_add(slot_p, get, p));
            }
            assert_eq!(tier_of(slot as *const c_void), Tier::Rax);
            // Remove all but the last: every removal hits, and the survivor
            // stays tracked (collapsing back to SINGLE at the end).
            for &p in &ptrs[..127] {
                assert!(vset_remove(slot_p, get, p), "tracked entry must remove");
            }
            assert_eq!(tier_of(slot as *const c_void), Tier::Single);
            assert_eq!(single_entry(slot as *const c_void), ptrs[127]);
            // The survivor still expires on schedule.
            let mut out = Vec::new();
            assert_eq!(vset_remove_expired(slot_p, get, 50_000, 1000, &mut out), 1);
            assert_eq!(out, vec![ptrs[127]]);
            assert!(slot.is_null());
            vset_free_payload(slot_p);
            let _ = EXPIRIES;
        }
    }

    #[test]
    fn tier_transitions_round_trip() {
        unsafe {
            let mut slot: *mut c_void = std::ptr::null_mut();
            let slot_p: *mut *mut c_void = &raw mut slot;
            // NONE -> SINGLE -> VECTOR -> SINGLE -> NONE.
            let mut a = box_expiry(100);
            let mut b = box_expiry(200);
            let mut c = box_expiry(300);
            let (pa, pb, pc) = (entry_ptr(&mut a), entry_ptr(&mut b), entry_ptr(&mut c));
            assert!(vset_add(slot_p, get, pa));
            assert_eq!(tier_of(slot as *const c_void), Tier::Single);
            assert!(vset_add(slot_p, get, pb));
            assert!(vset_add(slot_p, get, pc));
            assert_eq!(tier_of(slot as *const c_void), Tier::Vector);
            assert!(vset_remove(slot_p, get, pa));
            assert!(vset_remove(slot_p, get, pb));
            assert_eq!(tier_of(slot as *const c_void), Tier::Single);
            assert_eq!(single_entry(slot as *const c_void), pc);
            assert!(vset_remove(slot_p, get, pc));
            assert!(slot.is_null());
            // VECTOR -> RAX (two 8192 ms windows) -> VECTOR -> SINGLE -> NONE.
            let mut boxes: Vec<Box<[u64; 2]>> = (0..65)
                .map(|i| box_expiry(8192 + i * 100))
                .chain((0..65).map(|i| box_expiry(16384 + i * 100)))
                .collect();
            let mut ptrs: Vec<*mut c_void> = Vec::new();
            for bx in &mut boxes {
                let p = entry_ptr(bx);
                ptrs.push(p);
                assert!(vset_add(slot_p, get, p));
            }
            assert_eq!(tier_of(slot as *const c_void), Tier::Rax);
            // Drop the whole later window: one bucket stays and the set
            // collapses to a top-level VECTOR with every survivor intact.
            for &p in &ptrs[65..] {
                assert!(vset_remove(slot_p, get, p));
            }
            assert_eq!(tier_of(slot as *const c_void), Tier::Vector);
            let mut out = Vec::new();
            assert_eq!(
                vset_remove_expired(slot_p, get, i64::MAX, 10_000, &mut out),
                65
            );
            assert_eq!(out.len(), 65);
            for &p in &ptrs[..65] {
                assert!(out.contains(&p), "survivor lost in RAX->VECTOR");
            }
            assert!(slot.is_null());
            vset_free_payload(slot_p);
            let _ = EXPIRIES;
        }
    }

    // MEDIUM #9: the top-level VECTOR honors `max_count` exactly (C's
    // `vsetBucketRemoveExpired_VECTOR` drains at most the remaining budget).
    #[test]
    fn top_vector_respects_max_count() {
        unsafe {
            let mut slot: *mut c_void = std::ptr::null_mut();
            let slot_p: *mut *mut c_void = &raw mut slot;
            let mut boxes: Vec<Box<[u64; 2]>> =
                (0..100).map(|i| box_expiry(10_000 + i as i64)).collect();
            for b in &mut boxes {
                assert!(vset_add(slot_p, get, entry_ptr(b)));
            }
            assert_eq!(tier_of(slot as *const c_void), Tier::Vector);
            let mut out = Vec::new();
            assert_eq!(vset_remove_expired(slot_p, get, i64::MAX, 80, &mut out), 80);
            assert_eq!(out.len(), 80);
            let mut rest = Vec::new();
            assert_eq!(
                vset_remove_expired(slot_p, get, i64::MAX, 10_000, &mut rest),
                20
            );
            assert!(slot.is_null());
            vset_free_payload(slot_p);
            let _ = EXPIRIES;
        }
    }

    // MEDIUM #8: RAX buckets split like C's `splitBucketIfPossible`, so
    // every vector bucket stays bounded under many expiries.
    #[test]
    fn rax_buckets_stay_bounded_under_many_expiries() {
        unsafe {
            let mut slot: *mut c_void = std::ptr::null_mut();
            let slot_p: *mut *mut c_void = &raw mut slot;
            // One 8192 ms window, 20 ms steps: several 16 ms windows, so the
            // full vector must split instead of growing without bound.
            let base: Mstime = 81920;
            let mut boxes: Vec<Box<[u64; 2]>> =
                (0..300).map(|i| box_expiry(base + i * 20)).collect();
            for b in &mut boxes {
                let p = entry_ptr(b);
                assert!(vset_add(slot_p, get, p));
            }
            assert_eq!(tier_of(slot as *const c_void), Tier::Rax);
            let rax = rax_box(slot);
            let biggest = rax.values().map(Bucket::len).max().unwrap_or(0);
            assert!(
                biggest <= VECTOR_MAX,
                "every RAX bucket stays bounded, biggest is {biggest}"
            );
            // Nothing was lost in the splits.
            let mut out = Vec::new();
            assert_eq!(
                vset_remove_expired(slot_p, get, i64::MAX, 10_000, &mut out),
                300
            );
            assert!(slot.is_null());
            vset_free_payload(slot_p);
            let _ = EXPIRIES;
        }
    }

    #[test]
    fn grows_into_rax_buckets() {
        unsafe {
            let mut slot: *mut c_void = std::ptr::null_mut();
            let slot_p: *mut *mut c_void = &raw mut slot;
            let mut boxes: Vec<Box<[u64; 2]>> = (0..300)
                .map(|i| box_expiry(1_000_000 + (i as i64) * 100))
                .collect();
            for b in &mut boxes {
                let p = entry_ptr(b);
                assert!(vset_add(slot_p, get, p));
            }
            assert_eq!(tier_of(slot as *const c_void), Tier::Rax);
            // Everything expires eventually.
            let mut out = Vec::new();
            let n = vset_remove_expired(slot_p, get, i64::MAX, 10_000, &mut out);
            assert_eq!(n, 300);
            assert!(slot.is_null());
            assert_eq!(vset_mem_usage(slot as *const c_void), 0);
            vset_free_payload(slot_p);
        }
    }
}
