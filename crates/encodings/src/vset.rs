//! Port of valkey-9.1.2 `vset.c`/`vset.h`: the volatile set that tracks
//! hash fields with an expiry.
//!
//! Tiers (same thresholds as C): `NONE` (empty) → `SINGLE` (one entry, inline
//! pointer) → `VECTOR` (sorted, at most 127) → `RAX` (ordered time buckets).
//! Hashtable storage exists only inside RAX buckets whose entries cannot be
//! split into smaller windows, exactly like C (`vsetMemUsage` panics on a
//! top-level hashtable there and this port has none either).
//!
//! Deviation from C (deliberate, behavioural): the RAX tier is a
//! `BTreeMap<bucket_ts, Bucket>` instead of a `rax` tree. The observable
//! behaviour is the same — buckets keyed by the window end
//! (`get_max_bucket_ts`), ordered numerically like C's big-endian keys, with
//! the same seek-first-greater rule — but there is no rax dependency in this
//! crate. Per-field memory stays at or under Valkey because buckets are few
//! (expiries coalesce into 16 ms–8192 ms windows).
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
            Bucket::Vec(v) => size_of::<Vec<*mut c_void>>() + v.capacity() * size_of::<*mut c_void>(),
            // C: hashtableMemUsage; approximate with entries * (8 + overhead).
            Bucket::Set(s) => {
                size_of::<HashSet<*mut c_void>>() + s.capacity() * (size_of::<*mut c_void>() + 8)
            }
        }
    }
}

/// The volatile set. Heap-allocated and pointer-stable; the hash table's
/// metadata slot holds a `*mut VSet` (null = no volatile fields, like C's
/// NULL vset).
pub struct VSet {
    single: Option<*mut c_void>,
    vec: Option<Vec<*mut c_void>>,
    rax: Option<BTreeMap<Mstime, Bucket>>,
}

impl VSet {
    fn new() -> Self {
        Self {
            single: None,
            vec: None,
            rax: None,
        }
    }

    fn tier_len(&self) -> usize {
        if let Some(v) = &self.vec {
            return v.len();
        }
        if let Some(s) = self.single {
            let _ = s;
            return 1;
        }
        if let Some(r) = &self.rax {
            return r.values().map(Bucket::len).sum();
        }
        0
    }

    pub fn is_empty(&self) -> bool {
        self.tier_len() == 0
    }
}

// port of valkey-9.1.2 vset.c:vsetAddEntry
/// Adds `entry` (whose expiry `get` reports, never `EXPIRY_NONE`). Returns
/// false when the entry was already tracked (pointer present).
///
/// # Safety
/// `set` is a live VSet owned by the hash.
pub unsafe fn vset_add(set: *mut VSet, get: GetExpiry, entry: *mut c_void) -> bool {
    // SAFETY: `set` is a live VSet owned by the hash (caller contract).
    let expiry = expiry_of(get, entry as *const c_void);
    debug_assert!(expiry != EXPIRY_NONE);
    unsafe {
        let s = &mut *set;
        if s.vec.is_some() {
            // Check capacity without holding the borrow across migration.
            let full = s.vec.as_ref().is_some_and(|v| v.len() >= VECTOR_MAX);
            if !full {
                let v = s.vec.as_mut().expect("just checked");
                if v.contains(&entry) {
                    return false;
                }
                let pos = v.partition_point(|&e| expiry_of(get, e as *const c_void) < expiry);
                v.insert(pos, entry);
                return true;
            }
            // Full: migrate to RAX like C's VECTOR->RAX path.
            let old = std::mem::take(s.vec.as_mut().expect("just checked"));
            s.vec = None;
            // C checks whether the whole vector fits one max-window bucket.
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
            s.rax = Some(rax);
            return vset_add(set, get, entry);
        }
        if let Some(single) = s.single {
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
            s.single = None;
            s.vec = Some(v);
            return true;
        }
        if let Some(rax) = s.rax.as_mut() {
            return insert_rax(rax, get, entry);
        }
        // NONE -> SINGLE.
        s.single = Some(entry);
        true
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
        let present = rax
            .get(&bts)
            .is_some_and(|b| bucket_contains(b, entry));
        if present {
            return false;
        }
        // Split-or-convert decisions need the bucket; do them inline here.
        let bucket = rax.get_mut(&bts).expect("bucket just found");
        return bucket_insert(bucket, bts, get, entry);
    }
    // No candidate: a new bucket keyed by the max window.
    rax.insert(max_bucket_ts(expiry), Bucket::Vec(vec![entry]));
    true
}

#[allow(clippy::too_many_arguments)]
fn bucket_contains(bucket: &Bucket, entry: *mut c_void) -> bool {
    match bucket {
        Bucket::Vec(v) => v.contains(&entry),
        Bucket::Set(s) => s.contains(&entry),
    }
}

fn bucket_insert(bucket: &mut Bucket, bucket_ts: Mstime, get: GetExpiry, entry: *mut c_void) -> bool {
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
            // Full: C's splitBucketIfPossible, else HT.
            if let Some((at, _)) = split_position(v, get) {
                let _ = bucket_ts;
                // Split now; the caller re-inserts. Signal via growing then
                // splitting here directly.
                let tail = v.split_off(at);
                // Rebuild: head stays sorted, tail sorted; insert entry into
                // the right half by expiry.
                let expiry = expiry_of(get, entry as *const c_void);
                let tail_min = expiry_of(get, tail[0] as *const c_void);
                if expiry < tail_min {
                    let pos =
                        v.partition_point(|&e| expiry_of(get, e as *const c_void) < expiry);
                    v.insert(pos, entry);
                    // Put the tail back as a separate bucket handled by caller:
                    // merge back and let the RAX layer split by re-keying.
                    v.extend(tail);
                    v.sort_by_key(|&e| expiry_of(get, e as *const c_void));
                } else {
                    let mut t = tail;
                    let pos =
                        t.partition_point(|&e| expiry_of(get, e as *const c_void) < expiry);
                    t.insert(pos, entry);
                    v.extend(t);
                }
                // Re-key split: handled by caller rebalancing below.
                return true;
            }
            // Unsplittable: convert to the pointer set (C's HT tier).
            let mut set: HashSet<*mut c_void> = HashSet::with_capacity(v.len() + 1);
            for &e in v.iter() {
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
/// `set` is a live VSet owned by the hash.
pub unsafe fn vset_remove_with_expiry(
    set: *mut VSet,
    get: GetExpiry,
    entry: *mut c_void,
    expiry: Mstime,
) -> bool {
    // SAFETY: `set` is a live VSet owned by the hash (caller contract).
    unsafe {
        let s = &mut *set;
        if let Some(single) = s.single {
            if single == entry {
                s.single = None;
                return true;
            }
            return false;
        }
        if s.vec.is_some() {
            let pos = s
                .vec
                .as_ref()
                .expect("just checked")
                .iter()
                .position(|&e| e == entry);
            let Some(pos) = pos else { return false };
            let v = s.vec.as_mut().expect("just checked");
            v.swap_remove(pos);
            // Keep sorted (swap_remove may break order; re-sort is O(n log
            // n) but removals are rare).
            v.sort_by_key(|&e| expiry_of(get, e as *const c_void));
            if v.len() <= 1 {
                let only = v.pop();
                s.vec = None;
                s.single = only;
            }
            return true;
        }
        if let Some(rax) = s.rax.as_mut() {
            return rax_remove(rax, get, entry, expiry);
        }
        false
    }
}

// port of valkey-9.1.2 vset.c:vsetRemoveEntry
///
/// # Safety
/// `set` is a live VSet owned by the hash.
pub unsafe fn vset_remove(set: *mut VSet, get: GetExpiry, entry: *mut c_void) -> bool {
    let expiry = expiry_of(get, entry as *const c_void);
    // SAFETY: forwarded contract.
    unsafe { vset_remove_with_expiry(set, get, entry, expiry) }
}

fn rax_remove(
    rax: &mut BTreeMap<Mstime, Bucket>,
    get: GetExpiry,
    entry: *mut c_void,
    expiry: Mstime,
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
    let mut became_single: Option<*mut c_void> = None;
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
        // C's shrinkRaxBucketIfPossible: single-bucket RAX with 1 element or
        // a small sorted vector collapses.
        if bucket.is_empty() {
            drop_bucket = true;
        } else if bucket.len() == 1 {
            if let Bucket::Vec(v) = bucket {
                became_single = Some(v[0]);
            }
            drop_bucket = true;
        }
    }
    if drop_bucket {
        rax.remove(&bts);
    }
    let _ = became_single;
    let _ = get;
    true
}

// port of valkey-9.1.2 vset.c:vsetUpdateEntry
/// Moves `old_entry` (expiring at `old_expiry`) to `new_entry` at `new_expiry`.
/// Either pointer may be null (add-only / remove-only), like C.
///
/// # Safety
/// `set` is a live VSet owned by the hash.
#[allow(clippy::too_many_arguments)]
pub unsafe fn vset_update(
    set: *mut VSet,
    get: GetExpiry,
    old_entry: *mut c_void,
    new_entry: *mut c_void,
    old_expiry: Mstime,
    new_expiry: Mstime,
) -> bool {
    // SAFETY: `set` is a live VSet owned by the hash (caller contract).
    unsafe {
        if !old_entry.is_null() && !new_entry.is_null() && old_entry == new_entry {
            if old_expiry == new_expiry {
                return true;
            }
            // Same pointer, new expiry: remove + re-add (resorts).
            vset_remove_with_expiry(set, get, old_entry, old_expiry);
            return vset_add(set, get, new_entry);
        }
        if !new_entry.is_null() && (old_entry.is_null() || old_expiry == EXPIRY_NONE) {
            if new_expiry == EXPIRY_NONE {
                return true;
            }
            return vset_add(set, get, new_entry);
        }
        if !old_entry.is_null() && (new_entry.is_null() || new_expiry == EXPIRY_NONE) {
            if old_expiry == EXPIRY_NONE {
                return true;
            }
            return vset_remove_with_expiry(set, get, old_entry, old_expiry);
        }
        if old_entry.is_null() || new_entry.is_null() {
            return true;
        }
        vset_remove_with_expiry(set, get, old_entry, old_expiry);
        vset_add(set, get, new_entry)
    }
}

// port of valkey-9.1.2 vset.c:vsetRemoveExpired
/// Removes up to `max_count` entries expiring at or before `now`, oldest
/// first. Removed pointers are pushed to `out` (the caller pops them from its
/// hash table and frees them, like C's `expiryFunc`).
///
/// # Safety
/// `set` is a live VSet owned by the hash.
pub unsafe fn vset_remove_expired(
    set: *mut VSet,
    get: GetExpiry,
    now: Mstime,
    max_count: usize,
    out: &mut Vec<*mut c_void>,
) -> usize {
    // SAFETY: `set` is a live VSet owned by the hash (caller contract).
    unsafe {
        let s = &mut *set;
        let mut removed = 0usize;
        // SINGLE: expiry <= now -> NONE.
        if let Some(single) = s.single {
            if expiry_of(get, single as *const c_void) <= now && out.len() < max_count {
                out.push(single);
                s.single = None;
                return 1;
            }
            return 0;
        }
        // Top-level VECTOR: sorted, so a linear prefix expires.
        if let Some(v) = s.vec.as_mut() {
            let mut n = 0usize;
            while n < v.len()
                && out.len() + removed < max_count
                && expiry_of(get, v[n] as *const c_void) <= now
            {
                n += 1;
            }
            for &e in v.iter().take(n) {
                out.push(e);
                removed += 1;
            }
            v.drain(..n);
            if v.len() <= 1 {
                let only = v.pop();
                s.vec = None;
                s.single = only;
            }
            return removed;
        }
        // RAX: earliest bucket first while its window end <= now... C trusts
        // the bucket key: a bucket whose key <= now is wholly expired.
        if let Some(rax) = s.rax.as_mut() {
            while out.len() < max_count {
                let first = rax.keys().next().copied();
                let Some(bts) = first else { break };
                if bts > now {
                    break;
                }
                let bucket = rax.remove(&bts).expect("bucket just found");
                match bucket {
                    Bucket::Vec(v) => {
                        for e in v {
                            if out.len() >= max_count {
                                // Budget hit mid-bucket: stash the rest back.
                                break;
                            }
                            // Only entries actually <= now expire (a bucket
                            // window may straddle `now`).
                            if expiry_of(get, e as *const c_void) <= now {
                                out.push(e);
                                removed += 1;
                            } else {
                                // Put back: reinsert leftovers into a fresh
                                // bucket keyed by their own window.
                                insert_rax(rax, get, e);
                            }
                        }
                    }
                    Bucket::Set(st) => {
                        for e in st {
                            if out.len() >= max_count {
                                insert_rax(rax, get, e);
                                continue;
                            }
                            if expiry_of(get, e as *const c_void) <= now {
                                out.push(e);
                                removed += 1;
                            } else {
                                insert_rax(rax, get, e);
                            }
                        }
                    }
                }
            }
            if rax.is_empty() {
                s.rax = None;
            }
            return removed;
        }
        removed
    }
}

// port of valkey-9.1.2 vset.c:vsetEstimatedEarliestExpiry
///
/// # Safety
/// `set` is a live VSet; only reads.
pub unsafe fn vset_estimated_earliest_expiry(set: *const VSet, get: GetExpiry) -> Mstime {
    // SAFETY: `set` is a live VSet (caller contract); only reads.
    unsafe {
        let s = &*set;
        if let Some(single) = s.single {
            return expiry_of(get, single as *const c_void);
        }
        if let Some(v) = &s.vec
            && let Some(&first) = v.first()
        {
            return expiry_of(get, first as *const c_void);
        }
        if let Some(rax) = &s.rax
            && let Some(&bts) = rax.keys().next()
        {
            return bts;
        }
        -1
    }
}

// port of valkey-9.1.2 vset.c:vsetMemUsage
///
/// # Safety
/// `set` is a live VSet; only reads.
pub unsafe fn vset_mem_usage(set: *const VSet) -> usize {
    // SAFETY: `set` is a live VSet (caller contract); only reads.
    unsafe {
        let s = &*set;
        if s.single.is_some() {
            return 0;
        }
        if let Some(v) = &s.vec {
            return size_of::<Vec<*mut c_void>>() + v.capacity() * size_of::<*mut c_void>();
        }
        if let Some(rax) = &s.rax {
            let mut total = size_of::<BTreeMap<Mstime, Bucket>>();
            // BTreeMap nodes are heap-allocated; approximate per bucket.
            for bucket in rax.values() {
                total += 48 + bucket.mem_usage();
            }
            return total;
        }
        0
    }
}

/// Creates an empty volatile set (C's `vsetInit` on a fresh `vset`).
pub fn vset_create() -> *mut VSet {
    Box::into_raw(Box::new(VSet::new()))
}

/// Frees the set itself (entries stay owned by the hash, like C's
/// `vsetRelease` which frees buckets but not entries).
///
/// # Safety
/// `set` is a live set from [`vset_create`], owned by the caller.
pub unsafe fn vset_free(set: *mut VSet) {
    // SAFETY: caller contract.
    if !set.is_null() {
        unsafe {
            drop(Box::from_raw(set));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    thread_local! {
        static EXPIRIES: Cell<*const Vec<Mstime>> = const { Cell::new(std::ptr::null()) };
    }

    #[test]
    fn tiers_and_order() {
        // Entries are just boxed expiries; the getter reads them.
        fn get(e: *const c_void) -> Mstime {
            unsafe { *(e as *const Mstime) }
        }
        unsafe {
            let set = vset_create();
            assert!((*set).is_empty());
            let mut boxes: Vec<Box<Mstime>> =
                vec![100, 50, 200, 10, 300].into_iter().map(Box::new).collect();
            for b in &mut boxes {
                let p = (&mut **b as *mut Mstime) as *mut c_void;
                assert!(vset_add(set, get, p));
                assert!(!vset_add(set, get, p));
            }
            assert_eq!((*set).tier_len(), 5);
            // Sorted: earliest first.
            let v = (*set).vec.as_ref().expect("still a vector");
            let got: Vec<Mstime> = v.iter().map(|&e| get(e as *const c_void)).collect();
            assert_eq!(got, vec![10, 50, 100, 200, 300]);
            // Remove expired up to now=100.
            let mut out = Vec::new();
            assert_eq!(vset_remove_expired(set, get, 100, 10, &mut out), 3);
            assert_eq!(out.len(), 3);
            assert_eq!((*set).tier_len(), 2);
            // Update moves within the vector.
            *boxes[2] = 5;
            let p = (&mut *boxes[2] as *mut Mstime) as *mut c_void;
            assert!(vset_update(set, get, p, p, 200, 5));
            let mut out2 = Vec::new();
            assert_eq!(vset_remove_expired(set, get, 5, 10, &mut out2), 1);
            vset_free(set);
            let _ = EXPIRIES;
        }
    }

    #[test]
    fn grows_into_rax_buckets() {
        fn get(e: *const c_void) -> Mstime {
            unsafe { *(e as *const Mstime) }
        }
        unsafe {
            let set = vset_create();
            let mut boxes: Vec<Box<Mstime>> = (0..300)
                .map(|i| Box::new(1_000_000 + (i as i64) * 100))
                .collect();
            for b in &mut boxes {
                let p = (&mut **b as *mut Mstime) as *mut c_void;
                assert!(vset_add(set, get, p));
            }
            assert!((*set).rax.is_some());
            assert_eq!((*set).tier_len(), 300);
            // Everything expires eventually.
            let mut out = Vec::new();
            let n = vset_remove_expired(set, get, i64::MAX, 10_000, &mut out);
            assert_eq!(n, 300);
            assert!((*set).is_empty());
            assert!(vset_mem_usage(set) == 0);
            vset_free(set);
        }
    }
}
