// Copyright (c) 2009-2012, Redis Ltd. All rights reserved.
// Copyright (c) 2024-present, Valkey contributors. All rights reserved.
//! The hash type (`OBJ_HASH`) in the keyspace, with its two encodings: a listpack of
//! field/value pairs and a hashtable of field/value entries (ADR-0009 sections 1-3).
//!
//! * The value pointer of a listpack-encoded hash is the listpack block itself; that of
//!   a hashtable-encoded hash is the `Hashtable` header (with an 8-byte metadata slot
//!   that counts the entries' bytes, see below). Neither has a wrapper.
//! * Read commands use [`HashRef`], which only reads: listpack entries come from
//!   `lp_*` lookups, hashtable entries through a short-lived heap iterator that is
//!   always cleaned up (the M1 pinning contract is kept by never moving the storage).
//! * Write commands use [`HashWrite`], which can only be obtained through
//!   [`Db::write_object`]'s snapshot rule (clone a small unvisited hash into a new entry,
//!   record a large one under its SNAP_CLAIM before the first write).
//! * **Field expiry** (ADR-0009 E5 step 4): any expiry forces the hashtable
//!   encoding (there is no listpackex). The table type carries the volatile
//!   `vset*` in its metadata slot and swaps between `hashHashtableType` (no
//!   `validateEntry`) and `hashWithVolatileItemsHashtableType` (`validateEntry`
//!   hides expired fields: E1 reads never reclaim) via `hashTypeIgnoreTTL`.
//!   Reclaiming happens only in writes and active field expiry.
//! * `hash-max-listpack-entries` and `hash-max-listpack-value` apply to hashes created
//!   or converted after the change; a live hash keeps the limits it was built with only
//!   in the sense that conversions never run backwards (a hash never converts back to
//!   a listpack).
use crate::entry::{Encoding, ObjType};
use crate::snapshot_stream::{rdb_compression, rdb_length, rdb_raw_string_dump};
use crate::value::{OwnedObject, ValueOps, register_value_ops};
use crate::{Db, ObjWrite, WrongType, lazyfree};
pub use encodings::entry::EXPIRY_NONE;
use encodings::entry::{self as ent, Entry};
use encodings::hashtable as ht;
use encodings::listpack::{self as lp, ListpackEntry};
use encodings::vset::{self};
use std::cell::Cell;
use std::ffi::c_void;
use std::marker::PhantomData;
use std::ptr::{self, NonNull};
use std::sync::Once;
use std::sync::atomic::{AtomicI64, Ordering};

/// `RDB_TYPE_HASH`.
pub const RDB_TYPE_HASH: u8 = 4;
/// `RDB_TYPE_HASH_ZIPMAP` (Redis <= 2.4, converted on load).
pub const RDB_TYPE_HASH_ZIPMAP: u8 = 9;
/// `RDB_TYPE_HASH_ZIPLIST` (Redis <= 6.2, converted on load).
pub const RDB_TYPE_HASH_ZIPLIST: u8 = 13;
/// `RDB_TYPE_HASH_LISTPACK`.
pub const RDB_TYPE_HASH_LISTPACK: u8 = 16;
/// `RDB_TYPE_HASH_2` (volatile fields, RDB version >= 80): saved when the
/// hash tracks field expiry, loaded with per-field expiries and tracking.
pub const RDB_TYPE_HASH_2: u8 = 22;

static HASH_MAX_LISTPACK_ENTRIES: AtomicI64 = AtomicI64::new(512);
static HASH_MAX_LISTPACK_VALUE: AtomicI64 = AtomicI64::new(64);

/// `server.hash_max_listpack_entries`.
pub fn set_max_listpack_entries(n: i64) {
    HASH_MAX_LISTPACK_ENTRIES.store(n, Ordering::Relaxed);
}
pub fn max_listpack_entries() -> usize {
    HASH_MAX_LISTPACK_ENTRIES.load(Ordering::Relaxed).max(0) as usize
}
/// `server.hash_max_listpack_value`.
pub fn set_max_listpack_value(n: i64) {
    HASH_MAX_LISTPACK_VALUE.store(n, Ordering::Relaxed);
}
pub fn max_listpack_value() -> usize {
    HASH_MAX_LISTPACK_VALUE.load(Ordering::Relaxed).max(0) as usize
}

// ---------------------------------------------------------------------------------------
// The collection table types (port of valkey-9.1.2 server.c:hashHashtableType
// and hashWithVolatileItemsHashtableType) plus the volatile set in metadata
// (port of valkey-9.1.2 t_hash.c:hashTypeGetVolatileSet and friends)
// ---------------------------------------------------------------------------------------

thread_local! {
    /// The current command time in ms for `validateEntry` (like Valkey's
    /// `commandTimeSnapshot` global read by `entryIsExpired`). The server sets
    /// it before every hash read/write; anywhere else it is 0, so nothing is
    /// hidden (RDB save, clone, digests see every entry, like C's
    /// `hashTypeIgnoreTTL(true)` / SKIP_VALIDATION walks).
    static HASH_NOW_MS: Cell<i64> = const { Cell::new(0) };
    /// Whether the dataset is loading (AOF/RDB replay). Port of expire.c
    /// `checkAlreadyExpired`'s `!server.loading` term: while loading, a past
    /// deadline is stored, never executed as a delete, so a later replay of
    /// the same stream sees the same hidden field.
    static HASH_LOADING: Cell<bool> = const { Cell::new(false) };
}

/// Sets the command time seen by hash field-expiry checks. Returns a guard
/// that restores the previous value on drop.
pub fn with_hash_now<R>(now_ms: i64, f: impl FnOnce() -> R) -> R {
    let prev = HASH_NOW_MS.with(|c| c.replace(now_ms));
    let out = f();
    HASH_NOW_MS.with(|c| c.set(prev));
    out
}

fn hash_now() -> i64 {
    HASH_NOW_MS.with(|c| c.get())
}

/// Whether the dataset is loading (port of expire.c `checkAlreadyExpired`'s
/// `!server.loading` term, set by the server around hash reads/writes).
fn hash_loading() -> bool {
    HASH_LOADING.with(|c| c.get())
}

/// Runs `f` with the loading flag set (nestable; restores on return). The
/// server wraps every hash read/write with it during AOF/RDB replay.
pub fn with_hash_loading<R>(loading: bool, f: impl FnOnce() -> R) -> R {
    let prev = HASH_LOADING.with(|c| c.replace(loading));
    let out = f();
    HASH_LOADING.with(|c| c.set(prev));
    out
}

/// Runs `f` with both the command time and the loading flag set (nestable).
pub fn with_hash_context<R>(now_ms: i64, loading: bool, f: impl FnOnce() -> R) -> R {
    with_hash_now(now_ms, || with_hash_loading(loading, f))
}

// port of valkey-9.1.2 t_hash.c:entryGetExpiryVsetFunc
fn entry_get_expiry_vset(entry: *const c_void) -> i64 {
    // SAFETY: the vset only holds live hash entries (hash layer contract).
    unsafe { ent::entry_get_expiry(entry as *const Entry) }
}

fn hash_entry_get_key(entry: *const c_void) -> *const c_void {
    // SAFETY: entries stored in a hash table are live `Entry`s (vtable contract).
    unsafe { ent::entry_get_field(entry as *const Entry) as *const c_void }
}

fn hash_hash(key: *const c_void) -> u64 {
    // SAFETY: lookup and entry keys are both bare sds from `sds_newlen_tmp` or an
    // entry field (hash layer contract); an sds carries its length.
    unsafe {
        let s = key as *const u8;
        ht::hashtable_gen_hash_function(std::slice::from_raw_parts(s, ent::sds_len(s)))
    }
}

fn hash_key_compare(a: *const c_void, b: *const c_void) -> i32 {
    // Port of `hashtableSdsKeyCompare`: 0 when equal, nonzero otherwise.
    // SAFETY: as in `hash_hash`.
    unsafe {
        let (a, b) = (a as *const u8, b as *const u8);
        let (la, lb) = (ent::sds_len(a), ent::sds_len(b));
        if la != lb {
            return 1;
        }
        let (sa, sb) = (
            std::slice::from_raw_parts(a, la),
            std::slice::from_raw_parts(b, lb),
        );
        (sa != sb) as i32
    }
}

fn hash_entry_destructor(entry: *mut c_void) {
    // SAFETY: the table owns this live entry (vtable contract).
    unsafe { ent::entry_free(entry as *mut Entry) };
}

/// Step 1d: the pin's initial byte count. Port of `objectComputeSize`'s
/// hashtable-hash arm (table usage + entries), vset excluded.
fn hash_snapshot_alloc_bytes(ht: *const ht::Hashtable) -> usize {
    // SAFETY: the table is live during adopt (the caller owns it).
    unsafe { ht::hashtable_mem_usage(ht) + entries_bytes(ht as *mut ht::Hashtable) as usize }
}

/// Step 1d: per-entry accounted bytes (`entry_mem_usage`), matching the
/// `entries_bytes` counter.
fn hash_snapshot_entry_usage(entry: *const c_void) -> usize {
    // SAFETY: the table owns this live entry (vtable contract).
    unsafe { ent::entry_mem_usage(entry as *const Entry) }
}

fn hash_volatile_validate(_ht: *mut ht::Hashtable, entry: *mut c_void) -> bool {
    // port of valkey-9.1.2 t_hash.c:hashHashtableTypeValidate (the volatile
    // variant; the plain type has no `validateEntry`, i.e. IGNORE).
    // SAFETY: the table only holds live entries (vtable contract).
    // port of valkey-9.1.2 entry.c:timestampIsExpired (`now > when`): an
    // expiry equal to now is live.
    let expiry = unsafe { ent::entry_get_expiry(entry as *const Entry) };
    expiry == ent::EXPIRY_NONE || expiry >= hash_now()
}

// The metadata slot: the volatile `vset*`, the O(1) entries-bytes counter,
// and the dense volatile-index position. Both table types share this layout
// (like C, whose metadata is the vset slot), so `hashtable_set_type` can swap
// them freely. Stays 16 bytes (C's metadata is one pointer): `bytes`
// saturates at u32::MAX (only MEMORY USAGE on a >4 GiB hash is affected;
// the E6 clone-cap threshold is far below it) to make room for the index.
#[repr(C)]
struct HashMeta {
    /// Tagged vset pointer (C's `vset`, just `void *`): null = no volatile
    /// fields, bit 0 = SINGLE entry pointer, 0x2 = boxed `Vec`, 0x6 = boxed
    /// time-bucket map.
    vset: *mut c_void,
    bytes: u32,
    /// Dense volatile-index position plus one (`VIDX_NONE` = untracked).
    /// Plus-one so zeroed metadata (fresh tables) means untracked, with no
    /// per-creation-site init; only the same-key clone swap carries it
    /// across (`clone_into_new_entry`), never `dup_table` copies.
    vidx: u32,
}

/// Plus-one `vidx` meaning "not in the dense volatile index".
const VIDX_NONE: u32 = 0;

/// The dense volatile-index position of `ht`'s hash (`None` = untracked).
/// Stored plus-one so zeroed metadata means untracked.
///
/// # Safety
/// `ht` is a live hash table.
pub(crate) unsafe fn volatile_index(ht: *mut ht::Hashtable) -> Option<usize> {
    // SAFETY: by the contract; the metadata is a `HashMeta`.
    unsafe {
        let v = (*meta(ht)).vidx;
        if v == VIDX_NONE {
            None
        } else {
            Some((v - 1) as usize)
        }
    }
}

/// Sets the dense volatile-index position of `ht`'s hash (`None` = untracked).
///
/// # Safety
/// `ht` is a live hash table owned by the caller; `idx` fits in u32.
pub(crate) unsafe fn set_volatile_index(ht: *mut ht::Hashtable, idx: Option<usize>) {
    // SAFETY: by the contract.
    unsafe {
        (*meta(ht)).vidx = match idx {
            None => VIDX_NONE,
            Some(i) => (i as u32) + 1,
        };
    }
}

fn hash_metadata_size() -> usize {
    size_of::<HashMeta>()
}

// SAFETY: `ht` is a live hash table whose metadata is a `HashMeta`.
unsafe fn meta(ht: *mut ht::Hashtable) -> *mut HashMeta {
    unsafe { ht::hashtable_metadata(ht) as *mut HashMeta }
}

static mut HASH_TYPE: ht::HashtableType = ht::HashtableType {
    entry_get_key: Some(hash_entry_get_key),
    hash_function: Some(hash_hash),
    key_compare: Some(hash_key_compare),
    validate_entry: None,
    entry_destructor: Some(hash_entry_destructor),
    entry_prefetch_value: None,
    resize_allowed: None,
    rehashing_started: None,
    rehashing_completed: None,
    track_mem_usage: None,
    get_metadata_size: Some(hash_metadata_size),
    instant_rehashing: false,
    snapshot_item_len: Some(ht::view::hash_snapshot_item_len),
    snapshot_copy_range: Some(ht::view::hash_snapshot_copy_range),
    snapshot_alloc_bytes: Some(hash_snapshot_alloc_bytes),
    snapshot_entry_usage: Some(hash_snapshot_entry_usage),
};

static mut HASH_VOLATILE_TYPE: ht::HashtableType = ht::HashtableType {
    entry_get_key: Some(hash_entry_get_key),
    hash_function: Some(hash_hash),
    key_compare: Some(hash_key_compare),
    validate_entry: Some(hash_volatile_validate),
    entry_destructor: Some(hash_entry_destructor),
    entry_prefetch_value: None,
    resize_allowed: None,
    rehashing_started: None,
    rehashing_completed: None,
    track_mem_usage: None,
    get_metadata_size: Some(hash_metadata_size),
    instant_rehashing: false,
    snapshot_item_len: Some(ht::view::hash_snapshot_item_len),
    snapshot_copy_range: Some(ht::view::hash_snapshot_copy_range),
    snapshot_alloc_bytes: Some(hash_snapshot_alloc_bytes),
    snapshot_entry_usage: Some(hash_snapshot_entry_usage),
};

/// The table type for hash values without volatile fields: no `validateEntry`,
/// like C's `hashHashtableType`.
///
/// # Safety
/// The returned pointer is a process-global vtable valid forever.
unsafe fn hash_table_type() -> *mut ht::HashtableType {
    // Fully initialized at declaration (L6); no `Once` overwrite needed.
    ptr::addr_of_mut!(HASH_TYPE)
}

/// The table type for hash values with volatile fields: `validateEntry` hides
/// expired fields (E1: reads never reclaim), like C's
/// `hashWithVolatileItemsHashtableType`.
///
/// # Safety
/// The returned pointer is a process-global vtable valid forever.
unsafe fn hash_volatile_type() -> *mut ht::HashtableType {
    // Fully initialized at declaration (L6); no `Once` overwrite needed.
    ptr::addr_of_mut!(HASH_VOLATILE_TYPE)
}

// port of valkey-9.1.2 t_hash.c:hashTypeIgnoreTTL
/// Swaps the table between the plain and volatile types. Both share the
/// metadata layout, so the swap never frees the wrong size.
///
/// # Safety
/// `ht` is a live hash table owned by the caller.
unsafe fn ignore_ttl(ht: *mut ht::Hashtable, ignore: bool) {
    // SAFETY: by the contract; both types share `HashMeta`.
    unsafe {
        ht::hashtable_set_type(
            ht,
            if ignore {
                hash_table_type()
            } else {
                hash_volatile_type()
            },
        );
    }
}

// port of valkey-9.1.2 t_hash.c:hashTypeGetVolatileSet
/// The volatile set slot of `ht`: a tagged pointer, or null when it has no
/// volatile fields (like C's `vset`, just `void *`).
///
/// # Safety
/// `ht` is a live hash table.
unsafe fn volatile_set(ht: *mut ht::Hashtable) -> *mut c_void {
    // SAFETY: by the contract; the metadata is a `HashMeta`.
    unsafe { (*meta(ht)).vset }
}

/// The address of the volatile slot (for the mutating vset calls).
///
/// # Safety
/// As in [`volatile_set`]; the caller holds the table.
unsafe fn volatile_slot(ht: *mut ht::Hashtable) -> *mut *mut c_void {
    // SAFETY: by the contract; the metadata word is a stable slot.
    unsafe { &mut (*meta(ht)).vset }
}

// port of valkey-9.1.2 t_hash.c:hashTypeGetOrCreateVolatileSet
/// Arms the volatile table type when the set is missing (no allocation: the
/// SINGLE tier is the bare entry pointer, like C).
///
/// # Safety
/// `ht` is a live hash table owned by the caller.
unsafe fn volatile_set_or_create(ht: *mut ht::Hashtable) {
    // SAFETY: by the contract.
    unsafe {
        if volatile_set(ht).is_null() {
            ignore_ttl(ht, false);
        }
    }
}

// port of valkey-9.1.2 t_hash.c:hashTypeHasVolatileFields
/// Whether the hash has any tracked volatile field.
///
/// # Safety
/// `ht` is a live hash table.
pub(crate) unsafe fn has_volatile_fields(ht: *mut ht::Hashtable) -> bool {
    // SAFETY: by the contract.
    unsafe {
        let slot = volatile_set(ht);
        !slot.is_null() && !vset::slot_is_empty(slot)
    }
}

/// ADR-0010 (c) §2.2/§2.6: the frozen clone head captured at attach. The RDB
/// type is `HASH_2` iff the hash tracks field expiry at attach, and then every
/// item carries a per-field expiry; otherwise `HASH`. The head never changes
/// afterwards (invariant #16), even if a HEXPIRE lands after attach.
///
/// # Safety
/// `ht` is a live hashtable hash.
pub(crate) unsafe fn clone_head(ht: *mut ht::Hashtable) -> ht::view::CloneHead {
    // SAFETY: by the contract; both helpers read only.
    unsafe {
        let volatile = has_volatile_fields(ht);
        ht::view::CloneHead {
            type_byte: if volatile {
                RDB_TYPE_HASH_2
            } else {
                RDB_TYPE_HASH
            },
            len: ht::hashtable_size(ht as *const ht::Hashtable),
            with_expiry: volatile,
        }
    }
}

// port of valkey-9.1.2 t_hash.c:hashTypeFreeVolatileSet
/// Releases the volatile set and resets the table type (the hash no longer
/// tracks expiry).
///
/// # Safety
/// `ht` is a live hash table owned by the caller.
unsafe fn free_volatile_set(ht: *mut ht::Hashtable) {
    // SAFETY: by the contract.
    unsafe {
        vset::vset_free_payload(volatile_slot(ht));
        ignore_ttl(ht, true);
    }
}

// port of valkey-9.1.2 t_hash.c:hashTypeTrackEntry
/// Tracks `entry` (which carries an expiry) in the volatile set.
///
/// # Safety
/// `ht` is a live hash table and `entry` a live entry of it, both owned by
/// the caller.
unsafe fn track_entry(ht: *mut ht::Hashtable, entry: *mut Entry) {
    // SAFETY: by the contract.
    unsafe {
        debug_assert!(ent::entry_get_expiry(entry as *const Entry) != ent::EXPIRY_NONE);
        volatile_set_or_create(ht);
        vset::vset_add(
            volatile_slot(ht),
            entry_get_expiry_vset,
            entry as *mut c_void,
        );
    }
}

// port of valkey-9.1.2 t_hash.c:hashTypeUntrackEntry
/// Stops tracking `entry` (which carried an expiry); frees the set when it
/// empties.
///
/// # Safety
/// As in [`track_entry`].
unsafe fn untrack_entry(ht: *mut ht::Hashtable, entry: *mut Entry) {
    // SAFETY: by the contract.
    unsafe {
        if volatile_set(ht).is_null() {
            return;
        }
        vset::vset_remove(
            volatile_slot(ht),
            entry_get_expiry_vset,
            entry as *mut c_void,
        );
        if vset::slot_is_empty(volatile_set(ht)) {
            free_volatile_set(ht);
        }
    }
}

// port of valkey-9.1.2 t_hash.c:hashTypeTrackUpdateEntry
/// Re-tracks an entry whose pointer and/or expiry changed (`entry_update` may
/// reallocate). Either expiry may be `EXPIRY_NONE`.
///
/// # Safety
/// As in [`track_entry`]; `old_entry` may already be freed (only its pointer
/// identity and `old_expiry` are used).
#[allow(clippy::too_many_arguments)]
unsafe fn track_update_entry(
    ht: *mut ht::Hashtable,
    old_entry: *mut Entry,
    new_entry: *mut Entry,
    old_expiry: i64,
    new_expiry: i64,
) {
    // SAFETY: by the contract.
    unsafe {
        if old_expiry == ent::EXPIRY_NONE && new_expiry == ent::EXPIRY_NONE {
            return;
        }
        volatile_set_or_create(ht);
        vset::vset_update(
            volatile_slot(ht),
            entry_get_expiry_vset,
            old_entry as *mut c_void,
            new_entry as *mut c_void,
            old_expiry,
            new_expiry,
        );
        if vset::slot_is_empty(volatile_set(ht)) {
            free_volatile_set(ht);
        }
    }
}

/// A transient bare-sds lookup key: the table callbacks see sds on both sides,
/// exactly like C (where callers pass an `sds` field).
struct TmpKey(*mut u8);
fn tmp_key(field: &[u8]) -> TmpKey {
    TmpKey(ent::sds_newlen_tmp(field))
}
impl Drop for TmpKey {
    fn drop(&mut self) {
        // SAFETY: the key is a live bare sds owned by us, stored nowhere.
        unsafe { ent::sds_free_tmp(self.0) };
    }
}
impl TmpKey {
    fn as_ptr(&self) -> *mut c_void {
        self.0 as *mut c_void
    }
}

// The entries-bytes counter: total `entry_mem_usage` of every live entry
// (saturates at u32::MAX; only MEMORY USAGE on a >4 GiB hash is affected).
unsafe fn entries_bytes(ht: *mut ht::Hashtable) -> u64 {
    // SAFETY: `ht` is a live hash table whose metadata is a `HashMeta`.
    unsafe { u64::from((*meta(ht)).bytes) }
}
unsafe fn entries_bytes_add(ht: *mut ht::Hashtable, delta: i64) {
    // SAFETY: as above; saturating keeps the counter O(1) under concurrent
    // reads (all writes run on the executor).
    unsafe {
        let slot = &mut (*meta(ht)).bytes;
        if delta >= 0 {
            *slot = slot.saturating_add(delta as u64 as u32);
        } else {
            *slot = slot.saturating_sub(delta.unsigned_abs() as u32);
        }
    }
}
// Sets the entries-bytes counter (fresh tables built by copy/load).
//
// # Safety
// `ht` is a live hash table owned by the caller.
unsafe fn entries_bytes_set(ht: *mut ht::Hashtable, total: u64) {
    // SAFETY: by the contract.
    unsafe {
        (*meta(ht)).bytes = total.min(u64::from(u32::MAX)) as u32;
    }
}

// ---------------------------------------------------------------------------------------
// ValueOps
// ---------------------------------------------------------------------------------------

struct HashpackOps;
struct HashtableOps;
static HASHPACK_OPS: HashpackOps = HashpackOps;
static HASHTABLE_OPS: HashtableOps = HashtableOps;

static REGISTER: Once = Once::new();

/// Registers the hash encodings with the value registry. Called when a [`Db`] is created.
pub(crate) fn ensure_registered() {
    REGISTER.call_once(|| {
        register_value_ops(ObjType::Hash, Encoding::Listpack, &HASHPACK_OPS);
        register_value_ops(ObjType::Hash, Encoding::Hashtable, &HASHTABLE_OPS);
    });
}

// SAFETY: a listpack is a plain byte block: `rdb_save`/`rdb_dump` only read it,
// `alloc_bytes` is the allocator-reported size of the block, `clone_value` copies it
// (`lpDup`) and `free` releases it (`lpFree`). A listpack owns no shared state.
unsafe impl ValueOps for HashpackOps {
    unsafe fn clone_value(&self, value: NonNull<u8>) -> NonNull<u8> {
        // SAFETY: `value` is a live listpack (trait contract).
        let copy = unsafe { lp::lp_dup(value.as_ptr()) };
        NonNull::new(copy)
            .unwrap_or_else(|| std::alloc::handle_alloc_error(std::alloc::Layout::new::<u8>()))
    }
    unsafe fn free(&self, value: NonNull<u8>) {
        // SAFETY: `value` is a live listpack owned by the caller.
        unsafe { lp::lp_free(value.as_ptr()) }
    }
    unsafe fn alloc_bytes(&self, value: NonNull<u8>) -> usize {
        // SAFETY: `value` is a live listpack.
        unsafe { lp::lp_alloc_bytes(value.as_ptr()) }
    }
    unsafe fn rdb_save(&self, value: NonNull<u8>, out: &mut Vec<u8>) -> u8 {
        // SAFETY: forwarded contract. The file path honours the live
        // `rdbcompression` like C's `rdbSaveObject` (unlike DUMP there is no
        // per-call flag, so the live setting is read here).
        unsafe { self.rdb_dump(value, out, rdb_compression()) }
    }
    unsafe fn rdb_dump(&self, value: NonNull<u8>, out: &mut Vec<u8>, compress: bool) -> u8 {
        // port of valkey-9.1.2 rdb.c:rdbSaveObject (OBJ_HASH, listpack): the
        // whole listpack is one raw string, compressed like any other when
        // DUMP asks (`rdbSaveRawString` with `rdbcompression`, rdb.c:933-941).
        // SAFETY: `value` is a live listpack that nothing mutates during the call.
        let bytes = unsafe { lp::lp_as_slice(value.as_ptr()) };
        rdb_raw_string_dump(out, bytes, compress);
        RDB_TYPE_HASH_LISTPACK
    }
}

// Duplicate a whole hash table with the same type: fresh table, fresh entries,
// volatile tracking rebuilt, counter rebuilt. Used by `clone_value`
// (COPY, the frozen-`take_object` copy). The fresh table starts untracked
// (`vidx` NONE, like zeroed metadata): the installing key re-tracks it
// (`set_object`), so a copy never aliases the source's dense position. Only
// the same-key clone swap (`clone_into_new_entry`) carries the position
// across explicitly.
unsafe fn dup_table(ht: *mut ht::Hashtable) -> *mut ht::Hashtable {
    // SAFETY: `ht` is a live hash table (caller contract).
    unsafe {
        // port of valkey-9.1.2 t_hash.c:hashTypeDup: the type follows the
        // source (volatile when it tracks expiry); the walk skips validation
        // (RDB save iterates with SKIP_VALIDATION in C), so expired entries
        // copy with their expiry.
        let volatile = has_volatile_fields(ht);
        let fresh = ht::hashtable_create(if volatile {
            hash_volatile_type()
        } else {
            hash_table_type()
        });
        if fresh.is_null() {
            std::alloc::handle_alloc_error(std::alloc::Layout::new::<u8>());
        }
        ht::hashtable_expand(fresh, ht::hashtable_size(ht));
        let mut total = 0u64;
        let mut it = ht::HashtableIterator::zeroed();
        let it_p = ptr::addr_of_mut!(it);
        ht::hashtable_init_iterator(it_p, ht, ht::HASHTABLE_ITER_SKIP_VALIDATION);
        let mut e: *const c_void = ptr::null();
        while ht::hashtable_next(it_p, Some(&mut e)) {
            let entry = e as *const Entry;
            let field = ent::entry_get_field_bytes(entry);
            let value = ent::entry_get_value_bytes(entry);
            let expiry = ent::entry_get_expiry(entry);
            let copy = ent::entry_create(field, value, expiry).into_raw();
            // FUNNEL (ADR-0010 (c) step 1a M4): fresh-table exception — `fresh`
            // is a clone-local table, unattached (view == 0); see
            // `hashtable_add` docs.
            #[allow(clippy::disallowed_methods)]
            if !ht::hashtable_add(fresh, copy as *mut c_void) {
                ent::entry_free(copy);
                ht::hashtable_cleanup_iterator(it_p);
                free_hash_table(fresh);
                std::alloc::handle_alloc_error(std::alloc::Layout::new::<u8>());
            }
            if expiry != ent::EXPIRY_NONE {
                track_entry(fresh, copy);
            }
            total += ent::entry_mem_usage(copy as *const Entry) as u64;
        }
        ht::hashtable_cleanup_iterator(it_p);
        entries_bytes_set(fresh, total);
        fresh
    }
}

// SAFETY: the table header is behind the value pointer; every op routes through
// the table API, entries are freed by the type destructor, and `alloc_bytes` is
// the O(1) table-usage-plus-entries counter. The object is `Send`.
unsafe impl ValueOps for HashtableOps {
    unsafe fn clone_value(&self, value: NonNull<u8>) -> NonNull<u8> {
        // SAFETY: `value` is a live hash table (trait contract); the dup only reads it.
        let fresh = unsafe { dup_table(value.as_ptr() as *mut ht::Hashtable) };
        NonNull::new(fresh as *mut u8).expect("fresh hash table is non-null")
    }
    unsafe fn free(&self, value: NonNull<u8>) {
        // SAFETY: `value` is a live table owned by the caller.
        unsafe { free_hash_table(value.as_ptr() as *mut ht::Hashtable) }
    }
    unsafe fn alloc_bytes(&self, value: NonNull<u8>) -> usize {
        // SAFETY: `value` is a live table.
        // port of valkey-9.1.2 object.c:objectComputeSize (OBJ_HASH,
        // hashtable): the table usage, the entries counter and the volatile
        // set (`vsetMemUsage`).
        unsafe {
            let ht = value.as_ptr() as *mut ht::Hashtable;
            ht::hashtable_mem_usage(ht) + entries_bytes(ht) as usize + volatile_mem(ht)
        }
    }
    unsafe fn rdb_save(&self, value: NonNull<u8>, out: &mut Vec<u8>) -> u8 {
        // SAFETY: forwarded contract (live `rdbcompression`, as above).
        unsafe { self.rdb_dump(value, out, rdb_compression()) }
    }
    unsafe fn rdb_dump(&self, value: NonNull<u8>, out: &mut Vec<u8>, compress: bool) -> u8 {
        // port of valkey-9.1.2 rdb.c:rdbSaveObject (OBJ_HASH, hashtable):
        // length, then field/value pairs through `rdbSaveRawString`, plus a
        // per-field `rdbSaveMillisecondTime` when the hash has volatile fields
        // (HASH_2, rdb.c:1014-1021). Reads with SKIP_VALIDATION (rdb.c:997),
        // so expired-but-unreclaimed fields are saved like Valkey (E3).
        // SAFETY: `value` is a live table no thread mutates during the call. In the
        // default build there is no concurrent reader at all. In the thread build the
        // caller won this entry's SNAP_CLAIM, so an executor write waits on the claim
        // (or records the pre-image first) and never mutates under us; executor reads
        // never mutate either, because the first executor read of an unvisited hash
        // froze its table (`Db::maybe_freeze_hash`: rehash steps, shrink and
        // compaction are paused by construction) and visited tables are never
        // iterated. Freezing touches only pause counters the iteration never reads,
        // and `hashtable_cleanup_iterator` fingerprints only structural fields, so a
        // freeze/unfreeze cannot disturb this walk.
        unsafe {
            use crate::snapshot_stream::rdb_millisecond_time;
            let ht = value.as_ptr() as *mut ht::Hashtable;
            let volatile = has_volatile_fields(ht);
            rdb_length(out, ht::hashtable_size(ht));
            let mut it = ht::HashtableIterator::zeroed();
            let it_p = ptr::addr_of_mut!(it);
            ht::hashtable_init_iterator(it_p, ht, ht::HASHTABLE_ITER_SKIP_VALIDATION);
            let mut e: *const c_void = ptr::null();
            while ht::hashtable_next(it_p, Some(&mut e)) {
                let entry = e as *const Entry;
                rdb_raw_string_dump(out, ent::entry_get_field_bytes(entry), compress);
                rdb_raw_string_dump(out, ent::entry_get_value_bytes(entry), compress);
                if volatile {
                    rdb_millisecond_time(out, ent::entry_get_expiry(entry));
                }
            }
            ht::hashtable_cleanup_iterator(it_p);
        }
        if unsafe { has_volatile_fields(value.as_ptr() as *mut ht::Hashtable) } {
            RDB_TYPE_HASH_2
        } else {
            RDB_TYPE_HASH
        }
    }
}

// port of valkey-9.1.2 object.c:freeHashObject (the volatile half:
/// `hashTypeFreeVolatileSet` before `hashtableRelease`).
/// Releases a hash table: the volatile set first, then the table itself.
///
/// 2a-i M-e (ADR §5.2, G10): the vset payload is detached in O(1) before the
/// table is released. A large payload (a RAX tree, or a VECTOR above 64 entry
/// pointers) goes to `Job::VsetPayload`; a small one, or any payload on the
/// bio thread itself, is dropped inline. The executor therefore pays O(1) for
/// the volatile set, not O(vset size).
///
/// # Safety
/// `ht` is a live hash table owned by the caller (null is a no-op).
unsafe fn free_hash_table(ht: *mut ht::Hashtable) {
    // SAFETY: by the contract; the metadata slot is read before the header
    // is freed (both types share the layout).
    unsafe {
        if ht.is_null() {
            return;
        }
        if !volatile_set(ht).is_null()
            && let Some(payload) = vset::vset_take_payload(volatile_slot(ht))
        {
            if payload.is_large() && !lazyfree::is_bio_thread() {
                lazyfree::submit_vset(payload);
            } else {
                drop(payload);
            }
        }
        ht::hashtable_release(ht);
    }
}
/// The volatile set's memory, or 0 when the hash tracks no expiry.
///
/// # Safety
/// `ht` is a live hash table.
unsafe fn volatile_mem(ht: *mut ht::Hashtable) -> usize {
    // SAFETY: by the contract; only reads.
    unsafe {
        let set = volatile_set(ht);
        if set.is_null() {
            0
        } else {
            vset::vset_mem_usage(set)
        }
    }
}

// ---------------------------------------------------------------------------------------
// Read access
// ---------------------------------------------------------------------------------------

/// A hash field's value: borrowed bytes, or a decoded integer (listpack ints).
#[derive(Clone, Copy, Debug)]
pub enum HashValue<'a> {
    Str(&'a [u8]),
    Int(i64),
}

impl<'a> HashValue<'a> {
    /// The value as bytes (an integer as its decimal text).
    pub fn to_vec(&self) -> Vec<u8> {
        match self {
            HashValue::Str(s) => s.to_vec(),
            HashValue::Int(n) => n.to_string().into_bytes(),
        }
    }
    /// The value's length in bytes (an integer as its decimal text).
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    /// The value's length in bytes (an integer as its decimal text).
    pub fn len(&self) -> usize {
        match self {
            HashValue::Str(s) => s.len(),
            HashValue::Int(n) => {
                if *n == 0 {
                    1
                } else {
                    let mut v = n.unsigned_abs();
                    let mut digits = 0;
                    if *n < 0 {
                        digits += 1;
                    }
                    while v > 0 {
                        digits += 1;
                        v /= 10;
                    }
                    digits
                }
            }
        }
    }
}

enum Repr<'a> {
    Listpack(NonNull<u8>, PhantomData<&'a ()>),
    Hashtable(NonNull<u8>, PhantomData<&'a ()>),
}

/// A read handle on a hash. It never mutates and never reclaims.
pub struct HashRef<'a> {
    repr: Repr<'a>,
}

impl<'a> HashRef<'a> {
    /// # Safety
    /// `ptr` is the live value pointer of a hash of encoding `enc`, valid and
    /// unmutated for `'a`.
    pub(crate) unsafe fn new(enc: Encoding, ptr: NonNull<u8>) -> Self {
        let repr = match enc {
            Encoding::Listpack => Repr::Listpack(ptr, PhantomData),
            Encoding::Hashtable => Repr::Hashtable(ptr, PhantomData),
            other => panic!("a hash cannot have the {other:?} encoding"),
        };
        Self { repr }
    }

    pub fn encoding(&self) -> Encoding {
        match self.repr {
            Repr::Listpack(..) => Encoding::Listpack,
            Repr::Hashtable(..) => Encoding::Hashtable,
        }
    }

    /// The raw listpack of a listpack-encoded hash, for HRANDFIELD's random-pair
    /// helpers (the server crate drives `lp_random_*` itself). `None` for tables.
    pub fn table_listpack(&self) -> Option<*mut u8> {
        match self.repr {
            Repr::Listpack(p, _) => Some(p.as_ptr()),
            Repr::Hashtable(..) => None,
        }
    }

    /// The raw table of a hashtable-encoded hash, for HSCAN's cursor loop
    /// (the server crate drives scans through [`HashRef::scan_page`]).
    /// `None` for listpacks. Crate-internal in step 1a (ADR-0010 (c) H1):
    /// a public `*mut Hashtable` would let downstream code forge a
    /// `TableMut::mint(ht, &mut ())` witness around the funnel.
    pub(crate) fn table_ptr(&self) -> Option<*mut ht::Hashtable> {
        match self.repr {
            Repr::Hashtable(p, _) => Some(p.as_ptr() as *mut ht::Hashtable),
            Repr::Listpack(..) => None,
        }
    }

    // port of valkey-9.1.2 t_hash.c:hashTypeLength
    pub fn len(&self) -> usize {
        match self.repr {
            // SAFETY: a live listpack of even length.
            Repr::Listpack(p, _) => unsafe { lp::lp_length(p.as_ptr()) / 2 },
            // SAFETY: a live table.
            Repr::Hashtable(p, _) => unsafe {
                ht::hashtable_size(p.as_ptr() as *mut ht::Hashtable)
            },
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// O(1) bytes held by the hash: the listpack block, or table usage plus
    /// the entries counter plus the volatile set (`vsetMemUsage`).
    pub fn alloc_bytes(&self) -> usize {
        match self.repr {
            // SAFETY: a live listpack.
            Repr::Listpack(p, _) => unsafe { lp::lp_alloc_bytes(p.as_ptr()) },
            // SAFETY: a live table.
            Repr::Hashtable(p, _) => unsafe {
                let ht = p.as_ptr() as *mut ht::Hashtable;
                ht::hashtable_mem_usage(ht) + entries_bytes(ht) as usize + volatile_mem(ht)
            },
        }
    }

    // port of valkey-9.1.2 t_hash.c:hashTypeGetValue
    /// The value of `field`, or `None` when it is missing.
    pub fn get(&self, field: &[u8]) -> Option<HashValue<'_>> {
        match self.repr {
            Repr::Listpack(p, _) => {
                // SAFETY: a live listpack; every pointer comes from lp_first/find/next.
                unsafe {
                    let zl = p.as_ptr();
                    let mut fptr = lp::lp_first(zl);
                    if fptr.is_null() {
                        return None;
                    }
                    fptr = lp::lp_find(zl, fptr, field, 1);
                    if fptr.is_null() {
                        return None;
                    }
                    let vptr = lp::lp_next(zl, fptr);
                    if vptr.is_null() {
                        return None;
                    }
                    Some(match lp::lp_value(vptr) {
                        lp::Value::Str(s) => HashValue::Str(s),
                        lp::Value::Int(n) => HashValue::Int(n),
                    })
                }
            }
            Repr::Hashtable(p, _) => {
                // SAFETY: a live table; the temp key lives for the probe.
                unsafe {
                    let ht = p.as_ptr() as *mut ht::Hashtable;
                    let key = tmp_key(field);
                    let mut found: *const c_void = ptr::null();
                    if !ht::hashtable_find(ht, key.as_ptr(), Some(&mut found)) {
                        return None;
                    }
                    Some(HashValue::Str(ent::entry_get_value_bytes(
                        found as *const Entry,
                    )))
                }
            }
        }
    }

    // port of valkey-9.1.2 t_hash.c:hashTypeExists
    pub fn exists(&self, field: &[u8]) -> bool {
        self.get(field).is_some()
    }

    // port of valkey-9.1.2 t_hash.c:hashTypeGetExpiry
    /// The expiry of `field`: `None` when the field is missing (or expired,
    /// which reads hide); otherwise the timestamp or `EXPIRY_NONE`.
    pub fn field_expiry(&self, field: &[u8]) -> Option<i64> {
        match self.repr {
            Repr::Listpack(p, _) => {
                // SAFETY: a live listpack; listpack fields never carry expiry.
                unsafe {
                    let zl = p.as_ptr();
                    let first = lp::lp_first(zl);
                    if first.is_null() || lp::lp_find(zl, first, field, 1).is_null() {
                        return None;
                    }
                }
                Some(ent::EXPIRY_NONE)
            }
            Repr::Hashtable(p, _) => {
                // SAFETY: a live table; the temp key lives for the probe. The
                // probe hides expired fields (E1), like every read.
                unsafe {
                    let ht = p.as_ptr() as *mut ht::Hashtable;
                    let key = tmp_key(field);
                    let mut slot: *const c_void = ptr::null();
                    if !ht::hashtable_find(ht, key.as_ptr(), Some(&mut slot)) {
                        return None;
                    }
                    Some(ent::entry_get_expiry(slot as *const Entry))
                }
            }
        }
    }

    // port of valkey-9.1.2 t_hash.c:hashTypeGetValueLength
    /// The length of the value of `field` (0 when missing).
    pub fn value_len(&self, field: &[u8]) -> usize {
        self.get(field).map_or(0, |v| v.len())
    }

    // port of valkey-9.1.2 t_hash.c:hashTypeRandomElement
    /// A fair random field/value pair, or `None` on an empty hash. Expired
    /// fields are skipped without deleting them (E1: reads never reclaim),
    /// with C's 100-try retry budget.
    pub fn random_pair(&self) -> Option<(Vec<u8>, Vec<u8>)> {
        match self.repr {
            Repr::Listpack(p, _) => {
                let zl = p.as_ptr();
                // SAFETY: a live non-empty listpack of pairs.
                unsafe {
                    if lp::lp_length(zl) == 0 {
                        return None;
                    }
                    let mut key = ListpackEntry::default();
                    let mut val = ListpackEntry::default();
                    lp::lp_random_pair(
                        zl,
                        (lp::lp_length(zl) / 2) as u64,
                        &mut key,
                        Some(&mut val),
                        &mut || ht::hashtable_random_u32(),
                    );
                    Some((listpack_entry_bytes(&key), listpack_entry_bytes(&val)))
                }
            }
            Repr::Hashtable(p, _) => {
                // SAFETY: a live table, unmutated for the call.
                unsafe {
                    let ht = p.as_ptr() as *mut ht::Hashtable;
                    // port of valkey-9.1.2 t_hash.c:hashTypeRandomElement: the
                    // expiry test is the caller's `entryIsExpired` check, up
                    // to 100 fair draws, skipping expired entries without
                    // deleting them (E1). The sampler itself enumerates
                    // without validation (`hashtable_scan_unvalidated`, like
                    // C's unvalidated scan under `hashTypeIgnoreTTL`), so an
                    // all-expired table terminates instead of hanging — and no
                    // shared type is swapped, so a concurrent snapshot reader
                    // never observes a torn rtype.
                    let mut out = None;
                    for _ in 0..100 {
                        let mut found: *const c_void = ptr::null();
                        if !ht::hashtable_fair_random_entry(ht, &mut found) {
                            break;
                        }
                        let entry = found as *const Entry;
                        let expiry = ent::entry_get_expiry(entry);
                        // port of valkey-9.1.2 entry.c:timestampIsExpired
                        // (`now > when`): an expiry equal to now is live.
                        if expiry != ent::EXPIRY_NONE && expiry < hash_now() {
                            continue;
                        }
                        out = Some((
                            ent::entry_get_field_bytes(entry).to_vec(),
                            ent::entry_get_value_bytes(entry).to_vec(),
                        ));
                        break;
                    }
                    out
                }
            }
        }
    }

    // port of valkey-9.1.2 object.c:objectComputeSize
    /// The size `objectComputeSize` gives for a hash whose object header
    /// (`zmalloc_size(o)`) is `base`, as Valkey would report it: the listpack
    /// block at its size class, or, for a hashtable, `hashtableMemUsage` plus
    /// the sampled average of `entryMemUsage` over `sample_size` entries times
    /// the field count, plus `vsetMemUsage`. The sample walk hides expired
    /// fields (E1), like every read.
    pub fn memory_usage(&self, base: usize, sample_size: usize) -> usize {
        match self.repr {
            // SAFETY: a live listpack.
            Repr::Listpack(p, _) => base + crate::size_class(unsafe { lp::lp_bytes(p.as_ptr()) }),
            Repr::Hashtable(p, _) => {
                // SAFETY: a live table; the heap iterator only reads.
                unsafe {
                    let ht = p.as_ptr() as *mut ht::Hashtable;
                    let mut asize = base + ht::hashtable_mem_usage(ht) + volatile_mem(ht);
                    let (mut elesize, mut samples) = (0usize, 0usize);
                    let mut it = ht::HashtableIterator::zeroed();
                    let it_p = ptr::addr_of_mut!(it);
                    ht::hashtable_init_iterator(it_p, ht, 0);
                    let mut e: *const c_void = ptr::null();
                    while ht::hashtable_next(it_p, Some(&mut e)) && samples < sample_size {
                        elesize += ent::entry_mem_usage(e as *const Entry);
                        samples += 1;
                    }
                    ht::hashtable_cleanup_iterator(it_p);
                    if samples > 0 {
                        asize = (asize as f64
                            + elesize as f64 / samples as f64 * ht::hashtable_size(ht) as f64)
                            as usize;
                    }
                    asize
                }
            }
        }
    }
}

fn listpack_entry_bytes(e: &ListpackEntry) -> Vec<u8> {
    if e.sval.is_null() {
        e.lval.to_string().into_bytes()
    } else {
        // SAFETY: `sval`/`slen` describe live listpack bytes (random-pair contract).
        unsafe { std::slice::from_raw_parts(e.sval, e.slen as usize).to_vec() }
    }
}

// ---------------------------------------------------------------------------------------
// Write access
// ---------------------------------------------------------------------------------------

/// The outcome of [`HashWrite::set`]: like C's `hashTypeSet` return plus the
/// `expired_overwritten` out-flag.
pub struct SetOutcome {
    /// True when the field is new (C returns 0) or overwrote an expired field.
    pub created: bool,
    /// True when an expired field was overwritten (lazy expiry: the caller
    /// emits `hexpired` and counts `stat_expiredfields`).
    pub expired_overwritten: bool,
}

/// The outcome of [`HashWrite::delete`].
pub struct DeleteOutcome {
    pub deleted: bool,
    pub expired_overwritten: bool,
}

impl DeleteOutcome {
    fn missing() -> Self {
        Self {
            deleted: false,
            expired_overwritten: false,
        }
    }
    fn deleted() -> Self {
        Self {
            deleted: true,
            expired_overwritten: false,
        }
    }
}

/// The `NX|XX|GT|LT` condition of `hashTypeSetExpire` (`expire.h:EXPIRE_*`),
/// plus the no-flag unconditional set (C passes flag 0).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExpireFlag {
    Always,
    Nx,
    Xx,
    Gt,
    Lt,
}

impl ExpireFlag {
    pub fn parse(arg: &[u8]) -> Option<Self> {
        if arg.eq_ignore_ascii_case(b"NX") {
            Some(ExpireFlag::Nx)
        } else if arg.eq_ignore_ascii_case(b"XX") {
            Some(ExpireFlag::Xx)
        } else if arg.eq_ignore_ascii_case(b"GT") {
            Some(ExpireFlag::Gt)
        } else if arg.eq_ignore_ascii_case(b"LT") {
            Some(ExpireFlag::Lt)
        } else {
            None
        }
    }
}

/// The `hashTypeSetExpire` verdict (`t_hash.c:46-53`): `NonexistentKey` is -2,
/// `Successful` 1, `FailedCondition` 0, `NoExpiry` -1, `ExpiredAsap` 2.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SetExpireResult {
    NotExist,
    Successful,
    FailedCondition,
    NoExpiry,
    ExpiredAsap,
}

/// The `hashTypePersist` verdict: -2 missing, -1 no expiry, 1 cleared.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PersistResult {
    NotExist,
    NoExpiry,
    Successful,
}

// port of valkey-9.1.2 t_hash.c:hashTypeIgnoreTTL(o, false), guarded
/// Restores the volatile table type when the hash still tracks expiry.
///
/// # Safety
/// `ht` is a live hash table owned by the caller.
unsafe fn restore_ttl(ht: *mut ht::Hashtable) {
    // SAFETY: by the contract; the metadata slot survives the type swap.
    unsafe {
        if !volatile_set(ht).is_null() {
            ignore_ttl(ht, false);
        }
    }
}

/// Write access to a hash, valid for the life of the handle. Obtained only through
/// [`Db::write_object`], so the snapshot rule has been applied.
pub struct HashWrite<'a> {
    w: ObjWrite<'a>,
}

impl<'a> HashWrite<'a> {
    pub(crate) fn new(w: ObjWrite<'a>) -> Self {
        debug_assert_eq!(w.ty(), ObjType::Hash);
        Self { w }
    }

    /// A read view of the hash.
    pub fn as_ref(&self) -> HashRef<'_> {
        // SAFETY: the write handle owns the entry for its lifetime, `&self` excludes mutation
        // for the view's.
        unsafe { HashRef::new(self.w.enc(), self.w.value()) }
    }

    pub fn encoding(&self) -> Encoding {
        self.w.enc()
    }

    pub fn len(&self) -> usize {
        self.as_ref().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn lp(&self) -> *mut u8 {
        debug_assert_eq!(self.w.enc(), Encoding::Listpack);
        self.w.value().as_ptr()
    }

    fn set_lp(&mut self, new: *mut u8) {
        // A null result is an allocation failure; Valkey aborts.
        let Some(new) = NonNull::new(new) else {
            std::alloc::handle_alloc_error(std::alloc::Layout::new::<u8>());
        };
        if new != self.w.value() {
            self.w.set_value(new);
        }
    }

    fn ht(&self) -> *mut ht::Hashtable {
        debug_assert_eq!(self.w.enc(), Encoding::Hashtable);
        self.w.value().as_ptr() as *mut ht::Hashtable
    }

    /// Mints the table write witness (ADR-0010 (c) §3.2 H2): the only way to
    /// obtain a `TableMut`, and therefore any funnelled write handle, for this
    /// hash. The witness borrows the write handle, so no `Db` call can run while
    /// a handle minted from it is live. Sanctioned `TableMut::mint` site
    /// (workspace clippy.toml H1 ban): the witness borrows `self.w`, binding
    /// its lifetime — and every handle minted from it — to this borrow.
    #[allow(clippy::disallowed_methods)]
    pub fn table(&mut self) -> ht::TableMut<'_> {
        self.w.assert_writable();
        // SAFETY: the write handle owns a live table for the call (keyspace
        // write-handle contract); the witness borrows `self.w`, binding its
        // lifetime — and every handle minted from it — to this borrow.
        unsafe { ht::TableMut::mint(self.ht(), &mut self.w) }
    }

    /// Whether `field` exists.
    pub fn exists(&self, field: &[u8]) -> bool {
        self.as_ref().exists(field)
    }

    /// Pauses the table's auto-shrink across a multi-delete loop (no-op for
    /// listpacks). The caller resumes it unless the key was emptied.
    pub fn pause_auto_shrink(&mut self) {
        if self.w.enc() == Encoding::Hashtable {
            self.w.assert_writable();
            // SAFETY: the write handle owns a live table for the call.
            unsafe { ht::hashtable_pause_auto_shrink(self.ht()) };
        }
    }

    /// Resumes the table's auto-shrink (no-op for listpacks).
    pub fn resume_auto_shrink(&mut self) {
        if self.w.enc() == Encoding::Hashtable {
            self.w.assert_writable();
            // SAFETY: the write handle owns a live table for the call.
            unsafe { ht::hashtable_resume_auto_shrink(self.ht()) };
        }
    }

    // port of valkey-9.1.2 t_hash.c:hashTypeTryConversion
    /// `hashTypeTryConversion(o, argv, start, end)`: converts the listpack to a
    /// hashtable when the new fields would exceed the listpack limits. Only
    /// HSET/HMSET/HSETNX call this (ADR-0009 E3); HINCRBY* go through [`set`].
    /// A no-op for hashtable hashes, which never convert back.
    pub fn try_convert(&mut self, fields: &[&[u8]], values: &[&[u8]]) {
        if self.w.enc() != Encoding::Listpack {
            return;
        }
        debug_assert_eq!(fields.len(), values.len());
        self.w.assert_writable();
        let new_fields = fields.len();
        if new_fields > max_listpack_entries() {
            self.convert_to_hashtable();
            // SAFETY: presizing a live table (grow-only, no shrink here).
            unsafe { ht::hashtable_expand(self.ht(), new_fields) };
            return;
        }
        let max_value = max_listpack_value();
        let mut sum = 0usize;
        for (f, v) in fields.iter().zip(values.iter()) {
            if f.len() > max_value || v.len() > max_value {
                self.convert_to_hashtable();
                return;
            }
            sum += f.len() + v.len();
        }
        // SAFETY: a live listpack.
        if unsafe { !lp::lp_safe_to_add(self.lp(), sum) } {
            self.convert_to_hashtable();
        }
    }

    // port of valkey-9.1.2 t_hash.c:hashTypeConvertListpack
    /// Converts a listpack hash to a hashtable hash (never back). A corrupt
    /// listpack (duplicate fields) panics, like Valkey's `serverPanic`.
    pub fn convert_to_hashtable(&mut self) {
        if self.w.enc() != Encoding::Listpack {
            return;
        }
        self.w.assert_writable();
        let zl = self.lp();
        // SAFETY: `zl` is a live listpack; the fresh table takes over fresh entries.
        let table = unsafe {
            let table = ht::hashtable_create(hash_table_type());
            if table.is_null() {
                std::alloc::handle_alloc_error(std::alloc::Layout::new::<u8>());
            }
            ht::hashtable_expand(table, lp::lp_length(zl) / 2);
            let mut fptr = lp::lp_first(zl);
            let mut total = 0u64;
            while !fptr.is_null() {
                let vptr = lp::lp_next(zl, fptr);
                assert!(!vptr.is_null(), "listpack hash holds field/value pairs");
                let (field, value) = (lp::lp_value(fptr), lp::lp_value(vptr));
                let entry = ent::entry_create(
                    &lp_value_bytes(&field),
                    &lp_value_bytes(&value),
                    ent::EXPIRY_NONE,
                )
                .into_raw();
                // FUNNEL (ADR-0010 (c) step 1a M4): fresh-table exception —
                // `table` is a conversion/loader-local table, unattached
                // (view == 0); see `hashtable_add` docs.
                #[allow(clippy::disallowed_methods)]
                if !ht::hashtable_add(table, entry as *mut c_void) {
                    ent::entry_free(entry);
                    free_hash_table(table);
                    panic!("Listpack corruption detected");
                }
                total += ent::entry_mem_usage(entry as *const Entry) as u64;
                fptr = lp::lp_next(zl, vptr);
            }
            entries_bytes_set(table, total);
            table
        };
        // SAFETY: `table` is a fresh table owned by us; `convert` frees the listpack.
        unsafe {
            self.w.convert(
                Encoding::Hashtable,
                NonNull::new(table as *mut u8).expect("fresh table is non-null"),
            );
        }
    }

    // port of valkey-9.1.2 t_hash.c:hashTypeSet
    /// Inserts or overwrites `field` with `value` and `expiry`
    /// (`EXPIRY_NONE` clears any expiry). `keep_expiry` keeps the old expiry
    /// (`HASH_SET_KEEP_EXPIRY`, for HSETEX KEEPTTL). Any expiry forces the
    /// hashtable encoding (there is no listpackex).
    ///
    /// Returns `(created, expired_overwritten)`: like C, overwriting an
    /// expired field counts as a creation and reports the lazy expiry.
    pub fn set(
        &mut self,
        field: &[u8],
        value: &[u8],
        expiry: i64,
        keep_expiry: bool,
    ) -> SetOutcome {
        self.w.assert_writable();
        if self.w.enc() == Encoding::Listpack
            && (expiry != ent::EXPIRY_NONE
                || field.len() > max_listpack_value()
                || value.len() > max_listpack_value())
        {
            self.convert_to_hashtable();
        }
        if self.w.enc() == Encoding::Listpack {
            // SAFETY: a live listpack; pointers come from lp_first/find/next.
            // Listpacks never carry expiry (any expiry converted above).
            debug_assert_eq!(expiry, ent::EXPIRY_NONE);
            let updated = unsafe {
                let mut zl = self.lp();
                let mut update = false;
                let first = lp::lp_first(zl);
                if !first.is_null() {
                    let fptr = lp::lp_find(zl, first, field, 1);
                    if !fptr.is_null() {
                        let vptr = lp::lp_next(zl, fptr);
                        assert!(!vptr.is_null(), "listpack hash holds field/value pairs");
                        let mut v = vptr;
                        zl = lp::lp_replace(zl, &mut v, value);
                        update = true;
                    }
                }
                if !update {
                    zl = lp::lp_append(zl, field);
                    zl = lp::lp_append(zl, value);
                }
                self.set_lp(zl);
                update
            };
            if self.len() > max_listpack_entries() {
                self.convert_to_hashtable();
            }
            return SetOutcome {
                created: !updated,
                expired_overwritten: false,
            };
        }
        // Hashtable path.
        // SAFETY: a live table; the temp key lives for the probe.
        unsafe {
            let ht = self.ht();
            // Ignore the TTL during the lookup (like C's `hashTypeIgnoreTTL(o,
            // true)`), so an expired entry can be found and overwritten.
            ignore_ttl(ht, true);
            let key = tmp_key(field);
            // Funnelled probe (ADR-0010 (c) §3.3): `Replace` mints an `EntryMut`
            // for the update arm; the vacant position is owned data. The probe
            // borrow ends before `tm` is reused for the insert below.
            let mut tm = self.table();
            let probe =
                ht::hashtable_find_position_for_insert(&mut tm, key.as_ptr(), ht::Intent::Replace);
            let pos = match probe {
                ht::Target::Vacant(pos) => pos,
                ht::Target::PresentMut(em) => {
                    // port of valkey-9.1.2 t_hash.c:hashTypeSet (update arm)
                    // The old identity is captured before `entry_update` consumes
                    // the handle; the rebuilt entry is recognised below.
                    let existing = em.as_ptr();
                    let old_expiry = ent::entry_get_expiry(existing as *const Entry);
                    // port of valkey-9.1.2 t_hash.c:checkAlreadyExpired inline:
                    // an overwrite of an expired field counts as a creation, but
                    // never while loading (expire.c `!server.loading`): the past
                    // expiry is kept, hidden, for the replay to agree on.
                    let is_expired = !hash_loading()
                        && old_expiry != ent::EXPIRY_NONE
                        && old_expiry <= hash_now();
                    let eff_expiry = if !is_expired && keep_expiry {
                        old_expiry
                    } else {
                        expiry
                    };
                    let old_usage = ent::entry_mem_usage(existing as *const Entry);
                    let rebuilt = ent::entry_update(em, Some(value), eff_expiry);
                    let new_entry = rebuilt.as_ptr() as *mut Entry;
                    // L-f: table-resident entries never carry a stringRef.
                    debug_assert!(!ent::entry_has_string_ref(new_entry as *const Entry));
                    if !ptr::eq(new_entry as *mut c_void, existing as *mut c_void)
                        && let Err(rebuilt) =
                            ht::hashtable_replace_reallocated_entry(&mut tm, existing, rebuilt)
                    {
                        // Unreachable in production (the entry came from this
                        // table's own slot): free the detached rebuild instead
                        // of leaking it, then fail-stop. `abort` (not `panic`):
                        // the table is corrupt at this point, and unwinding
                        // through a caught panic would resume on that corrupt
                        // table; aborting cannot be caught.
                        ent::entry_free(rebuilt.into_raw());
                        eprintln!(
                            "FATAL: entry returned by this table's own probe is missing from its slot"
                        );
                        std::process::abort();
                    }
                    entries_bytes_add(
                        ht,
                        ent::entry_mem_usage(new_entry as *const Entry) as i64 - old_usage as i64,
                    );
                    track_update_entry(
                        ht,
                        existing as *mut Entry,
                        new_entry,
                        old_expiry,
                        eff_expiry,
                    );
                    // port of valkey-9.1.2 t_hash.c:hashTypeSet (the closing
                    // `hashTypeIgnoreTTL(o, false)`).
                    restore_ttl(ht);
                    return SetOutcome {
                        created: is_expired,
                        expired_overwritten: is_expired,
                    };
                }
                ht::Target::Present(_) => {
                    unreachable!("Replace intent always mints an EntryMut")
                }
            };
            // port of valkey-9.1.2 t_hash.c:hashTypeSet (insert arm)
            let entry = ent::entry_create(field, value, expiry).into_raw();
            ht::hashtable_insert_at_position(&mut tm, entry as *mut c_void, &pos);
            entries_bytes_add(ht, ent::entry_mem_usage(entry as *const Entry) as i64);
            if expiry != ent::EXPIRY_NONE {
                track_entry(ht, entry);
            } else {
                ignore_ttl(ht, true);
            }
            // port of valkey-9.1.2 t_hash.c:hashTypeSet (the closing
            // `hashTypeIgnoreTTL(o, false)`): re-arm validation whenever
            // the set still tracks expiry.
            restore_ttl(ht);
            SetOutcome {
                created: true,
                expired_overwritten: false,
            }
        }
    }

    // port of valkey-9.1.2 t_hash.c:hashTypeDelete
    /// Deletes `field`. Like C's `hashtablePop` (whose probe validates),
    /// a lazy-expired field is invisible: it is neither deleted nor counted.
    /// Use [`delete_ignoring_ttl`](Self::delete_ignoring_ttl) for the HSETEX
    /// past-expiry path, where C deletes under `hashTypeIgnoreTTL(o, true)`.
    pub fn delete(&mut self, field: &[u8]) -> DeleteOutcome {
        self.w.assert_writable();
        match self.w.enc() {
            Encoding::Listpack => {
                // SAFETY: a live listpack; pointers come from lp_first/find.
                // Listpacks never carry expiry.
                unsafe {
                    let mut zl = self.lp();
                    let first = lp::lp_first(zl);
                    if first.is_null() {
                        return DeleteOutcome::missing();
                    }
                    let mut fptr = lp::lp_find(zl, first, field, 1);
                    if fptr.is_null() {
                        return DeleteOutcome::missing();
                    }
                    // Delete both field and value.
                    zl = lp::lp_delete_range_with_entry(zl, &mut fptr, 2);
                    self.set_lp(zl);
                }
                DeleteOutcome::deleted()
            }
            _ => self.pop_hashtable(field, false),
        }
    }

    /// Deletes `field` with the TTL check disabled (C's
    /// `hashTypeIgnoreTTL(o, true)` + `hashTypeDelete` + `hashTypeIgnoreTTL(o,
    /// false)` in the HSETEX past-expiry loop): even a lazy-expired field is
    /// removed. Returns whether anything was deleted.
    pub fn delete_ignoring_ttl(&mut self, field: &[u8]) -> bool {
        self.w.assert_writable();
        if self.w.enc() == Encoding::Listpack {
            return self.delete(field).deleted;
        }
        self.pop_hashtable(field, true).deleted
    }

    /// The hashtable arm shared by [`delete`](Self::delete) (validating
    /// probe, like C's `hashtablePop`) and
    /// [`delete_ignoring_ttl`](Self::delete_ignoring_ttl) (TTL exposed, like
    /// C's HSETEX past-expiry loop).
    fn pop_hashtable(&mut self, field: &[u8], ignore_ttl_flag: bool) -> DeleteOutcome {
        // SAFETY: a live table; the temp key lives for the probe.
        unsafe {
            let ht = self.ht();
            if ignore_ttl_flag {
                // See `set`: expose expired entries to the probe.
                ignore_ttl(ht, true);
            }
            let key = tmp_key(field);
            // Read-only probe for the expiry read (ADR-0010 (c) §3.3): a
            // `find_mut` here would mint an `EntryMut` plus its chain seam
            // that this path never consumes (the delete goes through `pop`
            // below), over-capturing for step 1b. The single 1b seam for this
            // delete is the `pop`.
            let mut entry_found: *const c_void = ptr::null();
            if !ht::hashtable_find(ht, key.as_ptr(), Some(&mut entry_found)) {
                restore_ttl(ht);
                return DeleteOutcome::missing();
            }
            let entry_expiry = ent::entry_get_expiry(entry_found as *const Entry);
            let expired = entry_expiry != ent::EXPIRY_NONE && entry_expiry <= hash_now();
            // Funnelled delete (ADR-0010 (c) §3.3): pop plus `Removed::release`.
            // The unlink happens first; the volatile-set untrack below runs on
            // an already-unlinked entry, so an unwind there (which cannot
            // happen today — `vset_remove` does not panic — but 1b's `touch`
            // hooks in at the `pop` seam above) must treat the entry as gone
            // from the table while still tracked.
            let mut tm = self.table();
            let removed =
                ht::hashtable_pop(&mut tm, key.as_ptr()).expect("entry found but pop failed");
            debug_assert_eq!(removed.as_ptr(), entry_found);
            let popped = removed.as_ptr();
            entries_bytes_add(ht, -(ent::entry_mem_usage(popped as *const Entry) as i64));
            if entry_expiry != ent::EXPIRY_NONE {
                untrack_entry(ht, popped as *mut Entry);
            }
            // Re-arm validation whenever the set still tracks expiry
            // (`untrack` only resets the type when it empties, like
            // C's `hashTypeFreeVolatileSet`).
            restore_ttl(ht);
            removed.release();
            DeleteOutcome {
                deleted: true,
                // Only the TTL-ignoring path can observe an expired entry.
                expired_overwritten: ignore_ttl_flag && expired,
            }
        }
    }

    /// Whether the hash tracks any field expiry (the DB volatile index follows
    /// this; port of valkey-9.1.2 t_hash.c:hashTypeHasVolatileFields).
    pub fn has_volatile(&self) -> bool {
        if self.w.enc() != Encoding::Hashtable {
            return false;
        }
        // SAFETY: the write handle owns a live table.
        unsafe { has_volatile_fields(self.ht()) }
    }

    // port of valkey-9.1.2 t_hash.c:hashTypeSetExpire
    /// Sets the expiry of `field` to `expiry` under the `flag` condition
    /// (`b"NX" | b"XX" | b"GT" | b"LT"`, like `expire.h:EXPIRE_*`). Any expiry
    /// forces the hashtable encoding. A past expiry deletes the field at once
    /// (`HASH_SET_EXPIRE_ASAP`), unless loading (expire.c `!server.loading`):
    /// then the past deadline is stored, hidden, like C's
    /// `hashTypeSetExpire` with `checkAlreadyExpired` false.
    pub fn set_expire(&mut self, field: &[u8], expiry: i64, flag: ExpireFlag) -> SetExpireResult {
        self.w.assert_writable();
        if self.w.enc() == Encoding::Listpack {
            // SAFETY: a live listpack.
            let found = unsafe {
                let zl = self.lp();
                let first = lp::lp_first(zl);
                !first.is_null() && !lp::lp_find(zl, first, field, 1).is_null()
            };
            if !found {
                return SetExpireResult::NotExist;
            }
            match flag {
                // port of valkey-9.1.2 t_hash.c:hashTypeSetExpire (listpack
                // arm): XX/GT fail on a field with no expiry; a past expiry
                // deletes the field at once.
                ExpireFlag::Xx | ExpireFlag::Gt => return SetExpireResult::FailedCondition,
                ExpireFlag::Nx | ExpireFlag::Lt | ExpireFlag::Always => {}
            }
            if !hash_loading() && expiry <= hash_now() {
                let out = self.delete(field);
                debug_assert!(out.deleted);
                return SetExpireResult::ExpiredAsap;
            }
            self.convert_to_hashtable();
        }
        // Hashtable arm. The probe validates (C's `hashtableFindRef` hides
        // lazy-expired fields), so an expired field reads as missing (-2)
        // and is never resurrected.
        // SAFETY: a live table; the temp key lives for the probe.
        unsafe {
            let ht = self.ht();
            let key = tmp_key(field);
            // Funnelled probe (ADR-0010 (c) §3.3 `find_mut`): an `EntryMut`
            // with no insert intent and no steal target (expiry-only, L1).
            let mut tm = self.table();
            let em = match ht::hashtable_find_mut(&mut tm, key.as_ptr()) {
                Some(em) => em,
                None => {
                    restore_ttl(ht);
                    return SetExpireResult::NotExist;
                }
            };
            let entry = em.as_ptr();
            let current = ent::entry_get_expiry(entry as *const Entry);
            // port of valkey-9.1.2 t_hash.c:hashTypeSetExpire (condition arm)
            let failed = match flag {
                ExpireFlag::Always => false,
                ExpireFlag::Nx => current != ent::EXPIRY_NONE,
                ExpireFlag::Xx => current == ent::EXPIRY_NONE,
                ExpireFlag::Gt => current == ent::EXPIRY_NONE || expiry <= current,
                ExpireFlag::Lt => current != ent::EXPIRY_NONE && expiry >= current,
            };
            if failed {
                restore_ttl(ht);
                return SetExpireResult::FailedCondition;
            }
            if !hash_loading() && expiry <= hash_now() {
                // `HASH_SET_EXPIRE_ASAP`: delete at once (`delete` manages
                // the type itself; drop the probe key first — the handles are
                // dead on this path, so no borrow is live across the call).
                drop(key);
                let out = self.delete(field);
                debug_assert!(out.deleted);
                return SetExpireResult::ExpiredAsap;
            }
            let old_usage = ent::entry_mem_usage(entry as *const Entry);
            let rebuilt = ent::entry_set_expiry(em, expiry);
            let new_entry = rebuilt.as_ptr() as *mut Entry;
            // L-f: table-resident entries never carry a stringRef.
            debug_assert!(!ent::entry_has_string_ref(new_entry as *const Entry));
            if !ptr::eq(new_entry as *mut c_void, entry as *mut c_void)
                && let Err(rebuilt) =
                    ht::hashtable_replace_reallocated_entry(&mut tm, entry, rebuilt)
            {
                // Unreachable in production (the entry came from this
                // table's own slot): free the detached rebuild instead of
                // leaking it, then fail-stop (`abort`, not `panic`: the table
                // is corrupt, and unwinding must not resume on it).
                ent::entry_free(rebuilt.into_raw());
                eprintln!(
                    "FATAL: entry returned by this table's own probe is missing from its slot"
                );
                std::process::abort();
            }
            entries_bytes_add(
                ht,
                ent::entry_mem_usage(new_entry as *const Entry) as i64 - old_usage as i64,
            );
            track_update_entry(ht, entry as *mut Entry, new_entry, current, expiry);
            // The probe ignored TTL; re-arm validation whenever the set
            // still tracks expiry (like C's `hashTypeSetExpire`, whose callers
            // restore the type around it).
            restore_ttl(ht);
            SetExpireResult::Successful
        }
    }

    // port of valkey-9.1.2 t_hash.c:hashTypePersist
    /// Clears the expiry of `field`. Listpack fields never carry expiry.
    pub fn persist(&mut self, field: &[u8]) -> PersistResult {
        self.w.assert_writable();
        if self.w.enc() != Encoding::Hashtable {
            // SAFETY: a live listpack.
            let found = unsafe {
                let zl = self.lp();
                let first = lp::lp_first(zl);
                !first.is_null() && !lp::lp_find(zl, first, field, 1).is_null()
            };
            if !found {
                return PersistResult::NotExist;
            }
            return PersistResult::NoExpiry;
        }
        // SAFETY: a live table; the temp key lives for the probe.
        // Like `set_expire`, the probe validates, so a lazy-expired field
        // reads as missing (-2) instead of being resurrected.
        unsafe {
            let ht = self.ht();
            let key = tmp_key(field);
            // Funnelled probe (ADR-0010 (c) §3.3 `find_mut`).
            let mut tm = self.table();
            let em = match ht::hashtable_find_mut(&mut tm, key.as_ptr()) {
                Some(em) => em,
                None => {
                    restore_ttl(ht);
                    return PersistResult::NotExist;
                }
            };
            let entry = em.as_ptr();
            let current = ent::entry_get_expiry(entry as *const Entry);
            if current == ent::EXPIRY_NONE {
                restore_ttl(ht);
                return PersistResult::NoExpiry;
            }
            let old_usage = ent::entry_mem_usage(entry as *const Entry);
            let rebuilt = ent::entry_set_expiry(em, ent::EXPIRY_NONE);
            let new_entry = rebuilt.as_ptr() as *mut Entry;
            // L-f: table-resident entries never carry a stringRef.
            debug_assert!(!ent::entry_has_string_ref(new_entry as *const Entry));
            if !ptr::eq(new_entry as *mut c_void, entry as *mut c_void)
                && let Err(rebuilt) =
                    ht::hashtable_replace_reallocated_entry(&mut tm, entry, rebuilt)
            {
                // Unreachable in production (the entry came from this
                // table's own slot): free the detached rebuild instead of
                // leaking it, then fail-stop (`abort`, not `panic`: the table
                // is corrupt, and unwinding must not resume on it).
                ent::entry_free(rebuilt.into_raw());
                eprintln!(
                    "FATAL: entry returned by this table's own probe is missing from its slot"
                );
                std::process::abort();
            }
            entries_bytes_add(
                ht,
                ent::entry_mem_usage(new_entry as *const Entry) as i64 - old_usage as i64,
            );
            // Untrack by OLD pointer and OLD expiry: `entry_set_expiry` may
            // have reallocated (freeing the old entry), and RAX buckets are keyed
            // by expiry, so neither the new pointer (wrong bucket, and it
            // carries no expiry) nor the new expiry (NONE, wrong bucket) can
            // locate the tracked record. `track_update_entry` would re-add
            // the entry in place; the explicit remove below does not.
            if !volatile_set(ht).is_null() {
                let removed = vset::vset_remove_with_expiry(
                    volatile_slot(ht),
                    entry_get_expiry_vset,
                    entry as *mut c_void,
                    current,
                );
                debug_assert!(removed, "persisted field was tracked");
                if vset::slot_is_empty(volatile_set(ht)) {
                    free_volatile_set(ht);
                }
            }
            // The probe ignored TTL; re-arm validation whenever the set
            // still tracks expiry.
            restore_ttl(ht);
            PersistResult::Successful
        }
    }

    // port of valkey-9.1.2 t_hash.c:hashTypeDeleteExpiredFields
    /// Reclaims up to `max_count` expired fields (`vsetRemoveExpired` under
    /// the caller's budget). Returns the reclaimed field names. Empties the
    /// volatile set tracking when nothing tracked is left.
    pub fn remove_expired(&mut self, now: i64, max_count: usize) -> Vec<Vec<u8>> {
        self.w.assert_writable();
        if self.w.enc() != Encoding::Hashtable {
            return Vec::new();
        }
        // SAFETY: a live table owned by us.
        unsafe {
            let ht = self.ht();
            if volatile_set(ht).is_null() {
                return Vec::new();
            }
            ignore_ttl(ht, true);
            let mut popped: Vec<*mut c_void> = Vec::new();
            vset::vset_remove_expired(
                volatile_slot(ht),
                entry_get_expiry_vset,
                now,
                max_count,
                &mut popped,
            );
            let mut fields = Vec::with_capacity(popped.len());
            // Funnelled deletes (ADR-0010 (c) §3.3): pop plus `release`.
            let mut tm = self.table();
            for ptr in popped {
                let entry = ptr as *const Entry;
                fields.push(ent::entry_get_field_bytes(entry).to_vec());
                let key = tmp_key(&fields[fields.len() - 1]);
                let removed = ht::hashtable_pop(&mut tm, key.as_ptr());
                debug_assert!(removed.is_some(), "tracked entry missing from its table");
                if let Some(removed) = removed {
                    entries_bytes_add(
                        ht,
                        -(ent::entry_mem_usage(removed.as_ptr() as *const Entry) as i64),
                    );
                    removed.release();
                }
            }
            if vset::slot_is_empty(volatile_set(ht)) {
                free_volatile_set(ht);
            } else {
                restore_ttl(ht);
            }
            fields
        }
    }
}

fn lp_value_bytes(v: &lp::Value<'_>) -> Vec<u8> {
    match v {
        lp::Value::Str(s) => s.to_vec(),
        lp::Value::Int(n) => n.to_string().into_bytes(),
    }
}

// ---------------------------------------------------------------------------------------
// Db access
// ---------------------------------------------------------------------------------------

/// The result of [`Db::lookup_hash_unless_due`].
pub enum HashLookup<'a> {
    Missing,
    /// The key's deadline has passed: the caller runs its own expiry path.
    Due,
    /// The key holds something that is not a hash.
    WrongType,
    Hash(HashRef<'a>),
}

/// The result of [`Db::lookup_hash_write_unless_due`].
pub enum HashWriteLookup<'a> {
    Missing,
    Due,
    WrongType,
    Hash(HashWrite<'a>),
}

impl Db {
    /// `lookupKey` for a hash command, in one table probe: the key is missing, due, of
    /// another type, or a hash (read-only view). The LRU word is refreshed when `touch`.
    // port of valkey-9.1.2 db.c:lookupKey (expireIfNeeded after the single dictFind)
    pub fn lookup_hash_unless_due(
        &mut self,
        key: &[u8],
        touch: bool,
        is_due: impl FnOnce(i64) -> bool,
    ) -> HashLookup<'_> {
        let Some(entry) = self.keys.get(key) else {
            return HashLookup::Missing;
        };
        if entry.expire().is_some_and(is_due) {
            return HashLookup::Due;
        }
        if touch && !crate::no_touch() {
            entry.set_lru(crate::lru_clock(), self.lru_needs_cas());
        }
        if entry.obj_type() != ObjType::Hash {
            return HashLookup::WrongType;
        }
        // A thread snapshot may be streaming this table on the reader: reads must
        // not mutate it (P1-2b fix1: freeze on first executor read).
        self.maybe_freeze_hash(entry);
        // SAFETY: `&mut self` keeps the entry live and unmutated while the view lives.
        HashLookup::Hash(unsafe { HashRef::new(entry.encoding(), entry.value_ptr()) })
    }

    /// As [`Db::lookup_hash_unless_due`] for a command that will write: the hash comes back
    /// as a write handle, with the snapshot rule applied (cloned or recorded when a snapshot
    /// has not visited it yet). The LRU word is refreshed (`lookupKeyWrite`).
    // port of valkey-9.1.2 db.c:lookupKeyWrite
    pub fn lookup_hash_write_unless_due(
        &mut self,
        key: &[u8],
        is_due: impl FnOnce(i64) -> bool,
    ) -> HashWriteLookup<'_> {
        let Some(entry) = self.keys.get(key) else {
            return HashWriteLookup::Missing;
        };
        if entry.expire().is_some_and(is_due) {
            return HashWriteLookup::Due;
        }
        if !crate::no_touch() {
            entry.set_lru(crate::lru_clock(), self.lru_needs_cas());
        }
        if entry.obj_type() != ObjType::Hash {
            return HashWriteLookup::WrongType;
        }
        HashWriteLookup::Hash(HashWrite::new(self.write_entry(key, entry)))
    }

    /// A read view of the hash at `key` with no expiry check and no LRU update (DEBUG,
    /// digests, MEMORY USAGE).
    pub fn hash_ref(&mut self, key: &[u8]) -> Result<Option<HashRef<'_>>, WrongType> {
        match self.keys.get(key) {
            None => Ok(None),
            Some(entry) if entry.obj_type() == ObjType::Hash => {
                // As in `lookup_hash_unless_due`: a thread-snapshot read must not
                // mutate the table.
                self.maybe_freeze_hash(entry);
                // SAFETY: as in `lookup_hash_unless_due`.
                Ok(Some(unsafe {
                    HashRef::new(entry.encoding(), entry.value_ptr())
                }))
            }
            Some(_) => Err(WrongType),
        }
    }

    /// A write handle on the hash at `key`, with the snapshot rule applied.
    pub fn hash_write(&mut self, key: &[u8]) -> Result<Option<HashWrite<'_>>, WrongType> {
        match self.keys.get(key) {
            None => Ok(None),
            Some(entry) if entry.obj_type() == ObjType::Hash => {
                Ok(Some(HashWrite::new(self.write_entry(key, entry))))
            }
            Some(_) => Err(WrongType),
        }
    }

    /// Creates an empty hash at `key`, which must not exist, with no expire
    /// (`createHashObject` + `dbAdd`), and returns its write handle.
    pub fn hash_create(&mut self, key: &[u8]) -> HashWrite<'_> {
        debug_assert!(self.keys.get(key).is_none());
        let obj = new_hash_object();
        self.set_owned_object(key, obj, None);
        self.hash_write(key)
            .expect("the key holds a hash")
            .expect("the key was just created")
    }
}

/// A new, empty hash in listpack encoding (`createHashObject`).
pub fn new_hash_object() -> OwnedObject {
    ensure_registered();
    let zl = lp::lp_new(0);
    let zl = NonNull::new(zl)
        .unwrap_or_else(|| std::alloc::handle_alloc_error(std::alloc::Layout::new::<u8>()));
    // SAFETY: a fresh listpack, owned by nothing else, of the registered layout.
    unsafe { OwnedObject::from_raw(ObjType::Hash, Encoding::Listpack, zl) }
}

/// A new, empty hashtable-encoded hash, presized for `size` fields.
pub fn new_hashtable_hash(size: usize) -> OwnedObject {
    ensure_registered();
    // SAFETY: a fresh table of the hash type, owned by nothing else.
    unsafe {
        let table = ht::hashtable_create(hash_table_type());
        if table.is_null() {
            std::alloc::handle_alloc_error(std::alloc::Layout::new::<u8>());
        }
        ht::hashtable_expand(table, size);
        OwnedObject::from_raw(
            ObjType::Hash,
            Encoding::Hashtable,
            NonNull::new(table as *mut u8).expect("fresh table is non-null"),
        )
    }
}

/// The field count of the hashtable at `value` (the `hashtableSize` term of
/// `lazyfreeGetFreeEffort`).
///
/// # Safety
/// `value` is a live hashtable-encoded hash; the size is a read-only load.
pub(crate) unsafe fn hashtable_field_count(value: NonNull<u8>) -> usize {
    // SAFETY: by the contract.
    unsafe { ht::hashtable_size(value.as_ptr() as *mut ht::Hashtable) }
}

/// Whether the value is a hash (either encoding).
pub(crate) fn is_hash(ty: ObjType, enc: Encoding) -> bool {
    ty == ObjType::Hash && matches!(enc, Encoding::Listpack | Encoding::Hashtable)
}

/// Whether the value object is a hash that tracks field expiry (for the DB
/// volatile index; port of valkey-9.1.2 t_hash.c:hashTypeHasVolatileFields on
/// a whole object).
pub(crate) fn object_has_volatile(ty: ObjType, enc: Encoding, value: NonNull<u8>) -> bool {
    if !is_hash(ty, enc) || enc != Encoding::Hashtable {
        return false;
    }
    // SAFETY: `value` is a live hashtable-encoded hash (caller contract).
    unsafe { has_volatile_fields(value.as_ptr() as *mut ht::Hashtable) }
}

// ---------------------------------------------------------------------------------------
// Pair iteration (HGETALL/HKEYS/HVALS, digests, COPY-free paths)
// ---------------------------------------------------------------------------------------

/// A heap-allocated unsafe iterator session: the storage is heap-pinned, so the
/// table's registered raw pointer can never dangle through a move.
struct TableIter {
    it: *mut ht::HashtableIterator,
}

impl TableIter {
    /// # Safety
    /// `ht` is a live hash table, unmutated for the guard's life.
    unsafe fn new(ht: *mut ht::Hashtable, flags: u8) -> Self {
        // SAFETY: by the contract.
        let it = unsafe { ht::hashtable_create_iterator(ht, flags) };
        Self { it }
    }

    /// # Safety
    /// As in `new`; the table is still live and unmutated.
    unsafe fn next(&mut self) -> Option<*mut Entry> {
        // SAFETY: by the contract; the heap storage never moves.
        let mut e: *const c_void = ptr::null();
        if unsafe { ht::hashtable_next(self.it, Some(&mut e)) } {
            Some(e as *mut Entry)
        } else {
            None
        }
    }
}

impl Drop for TableIter {
    fn drop(&mut self) {
        // SAFETY: the iterator came from `hashtable_create_iterator` and is
        // cleaned up exactly once here.
        unsafe { ht::hashtable_release_iterator(self.it) };
    }
}

impl<'a> HashRef<'a> {
    /// Calls `f` for every field/value pair in iterator order (bucket order for
    /// hashtable hashes, like `hashTypeInitIterator`/`hashTypeNext`). Reads only.
    pub fn for_each(&self, mut f: impl FnMut(&[u8], HashValue<'_>)) {
        match self.repr {
            Repr::Listpack(p, _) => {
                // SAFETY: a live listpack of even length.
                unsafe {
                    let zl = p.as_ptr();
                    let mut fptr = lp::lp_first(zl);
                    while !fptr.is_null() {
                        let vptr = lp::lp_next(zl, fptr);
                        assert!(!vptr.is_null(), "listpack hash holds field/value pairs");
                        // Fields are strings, except after a legacy ziplist load,
                        // whose integer entries stay integers (like C's
                        // `lpAppendInteger` in `_ziplistPairsEntryConvertAndValidate`).
                        let field_text;
                        let field = match lp::lp_value(fptr) {
                            lp::Value::Str(fs) => fs,
                            lp::Value::Int(n) => {
                                field_text = n.to_string();
                                field_text.as_bytes()
                            }
                        };
                        let value = match lp::lp_value(vptr) {
                            lp::Value::Str(vs) => HashValue::Str(vs),
                            lp::Value::Int(n) => HashValue::Int(n),
                        };
                        f(field, value);
                        fptr = lp::lp_next(zl, vptr);
                    }
                }
            }
            Repr::Hashtable(p, _) => {
                // SAFETY: a live table, unmutated for the walk.
                unsafe {
                    let mut it = TableIter::new(p.as_ptr() as *mut ht::Hashtable, 0);
                    while let Some(e) = it.next() {
                        f(
                            ent::entry_get_field_bytes(e as *const Entry),
                            HashValue::Str(ent::entry_get_value_bytes(e as *const Entry)),
                        );
                    }
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------------------
// RDB loading (port of valkey-9.1.2 rdb.c:rdbLoadObject, hash arms)
// ---------------------------------------------------------------------------------------

/// The result of a hash RDB load helper: a ready object, or `None` for an empty key.
pub type LoadResult = Result<Option<OwnedObject>, &'static str>;

/// Appends one field/value pair to the listpack `zl`, like the load loop's
/// `lpAppend` pair. Returns the (possibly moved) listpack, or null on OOM.
///
/// # Safety
/// `zl` is a live listpack owned by the caller.
pub unsafe fn lp_append_pair(zl: *mut u8, field: &[u8], value: &[u8]) -> *mut u8 {
    // SAFETY: `zl` is a live listpack owned by the caller; inputs are borrowed.
    unsafe {
        let zl = lp::lp_append(zl, field);
        if zl.is_null() {
            return zl;
        }
        lp::lp_append(zl, value)
    }
}

/// Validates the listpack `data` (RDB type 16 body) and copies it into an owned
/// block, checking entry integrity, duplicate fields and an even entry count
/// (`lpValidateIntegrityAndDups` with pairs=1). Integer entries canonicalize to
/// their decimal text for the dup check, like C's `_lpEntryValidation`.
pub fn lp_validate_and_dup(data: &[u8]) -> Option<*mut u8> {
    let zl = lp::lp_from_bytes(data);
    if zl.is_null() {
        return None;
    }
    // SAFETY: `zl` holds a copy of `data`; validation only reads it.
    let ok = unsafe {
        let mut seen = std::collections::HashSet::new();
        let mut count = 0u64;
        let cb: lp::ValidateEntryCb<'_> = &mut |p, _| {
            // Even records are field names (pairs=1).
            if count & 1 == 0 {
                let key = match lp::lp_value(p) {
                    lp::Value::Str(s) => s.to_vec(),
                    lp::Value::Int(n) => n.to_string().into_bytes(),
                };
                if !seen.insert(key) {
                    return false;
                }
            }
            count += 1;
            true
        };
        let valid = lp::lp_validate_integrity(zl, data.len(), Some(cb));
        valid && count & 1 == 0
    };
    if !ok {
        // SAFETY: `zl` is a live block owned by us.
        unsafe { lp::lp_free(zl) };
        return None;
    }
    Some(zl)
}

/// Loads an RDB type 16 body: validates, converts to a hashtable when the
/// entry count exceeds the limit, and skips empty keys.
pub fn hash_from_listpack_bytes(data: &[u8]) -> LoadResult {
    let Some(zl) = lp_validate_and_dup(data) else {
        return Err("Hash listpack integrity check failed.");
    };
    ensure_registered();
    // SAFETY: `zl` is a validated listpack owned by us.
    unsafe {
        if lp::lp_length(zl) == 0 {
            lp::lp_free(zl);
            return Ok(None);
        }
        if lp::lp_length(zl) / 2 <= max_listpack_entries() {
            return Ok(Some(OwnedObject::from_raw(
                ObjType::Hash,
                Encoding::Listpack,
                NonNull::new(zl).expect("validated listpack is non-null"),
            )));
        }
        let table = ht::hashtable_create(hash_table_type());
        if table.is_null() {
            lp::lp_free(zl);
            return Err("Out of memory loading a hash");
        }
        ht::hashtable_expand(table, lp::lp_length(zl) / 2);
        let mut total = 0u64;
        let mut fptr = lp::lp_first(zl);
        let mut dup = false;
        while !fptr.is_null() {
            let vptr = lp::lp_next(zl, fptr);
            let entry = ent::entry_create(
                &lp_value_bytes(&lp::lp_value(fptr)),
                &lp_value_bytes(&lp::lp_value(vptr)),
                ent::EXPIRY_NONE,
            )
            .into_raw();
            // FUNNEL (ADR-0010 (c) step 1a M4): fresh-table exception —
            // `table` is a loader-local table, unattached (view == 0); see
            // `hashtable_add` docs.
            #[allow(clippy::disallowed_methods)]
            if !ht::hashtable_add(table, entry as *mut c_void) {
                ent::entry_free(entry);
                dup = true;
                break;
            }
            total += ent::entry_mem_usage(entry as *const Entry) as u64;
            fptr = lp::lp_next(zl, vptr);
        }
        if dup {
            free_hash_table(table);
            lp::lp_free(zl);
            return Err("Duplicate hash fields");
        }
        entries_bytes_set(table, total);
        lp::lp_free(zl);
        Ok(Some(OwnedObject::from_raw(
            ObjType::Hash,
            Encoding::Hashtable,
            NonNull::new(table as *mut u8).expect("fresh table is non-null"),
        )))
    }
}

/// Loads an RDB type 9 (ZIPMAP) body: validates deep, converts every pair to a
/// listpack with duplicate detection, then converts to a hashtable when the
/// entry count or the longest field/value exceeds the limits. Mirrors the C
/// loop, including the hard failure when the listpack would be unsafe to grow
/// (`"Hash zipmap with dup elements, or big length (...)"`).
pub fn hash_from_zipmap_bytes(data: &[u8]) -> LoadResult {
    use encodings::zipmap::validate_and_iter;
    ensure_registered();
    // SAFETY: listpack appends below only run on live blocks owned here.
    unsafe {
        let mut zl = lp::lp_new(0);
        if zl.is_null() {
            return Err("Out of memory loading a hash");
        }
        let mut seen = std::collections::HashSet::new();
        let mut maxlen = 0usize;
        let mut count = 0usize;
        let mut err: Option<&'static str> = None;
        let raw = &mut zl;
        let ok = validate_and_iter(data, |pair| {
            if err.is_some() {
                return false;
            }
            maxlen = maxlen.max(pair.field.len()).max(pair.value.len());
            // Duplicate fields, and a listpack that would be unsafe to grow,
            // both fail the load (like C's `!lpSafeToAdd || !hashtableAdd`).
            if !seen.insert(pair.field.to_vec())
                || !lp::lp_safe_to_add(*raw, pair.field.len() + pair.value.len())
            {
                err = Some("Hash zipmap with dup elements, or big length");
                return false;
            }
            let next = lp::lp_append(*raw, pair.field);
            if next.is_null() {
                err = Some("Out of memory loading a hash");
                return false;
            }
            *raw = next;
            let next = lp::lp_append(*raw, pair.value);
            if next.is_null() {
                err = Some("Out of memory loading a hash");
                return false;
            }
            *raw = next;
            count += 1;
            true
        });
        if !ok {
            lp::lp_free(zl);
            // `validate_and_iter` fails on corrupt blobs and on empty maps; C
            // reports both as an integrity failure.
            return Err(err.unwrap_or("Zipmap integrity check failed."));
        }
        if let Some(msg) = err {
            lp::lp_free(zl);
            return Err(msg);
        }
        if count == 0 {
            lp::lp_free(zl);
            return Ok(None);
        }
        if count > max_listpack_entries() || maxlen > max_listpack_value() {
            let table = ht::hashtable_create(hash_table_type());
            if table.is_null() {
                lp::lp_free(zl);
                return Err("Out of memory loading a hash");
            }
            ht::hashtable_expand(table, count);
            let mut total = 0u64;
            let mut fptr = lp::lp_first(zl);
            while !fptr.is_null() {
                let vptr = lp::lp_next(zl, fptr);
                let entry = ent::entry_create(
                    &lp_value_bytes(&lp::lp_value(fptr)),
                    &lp_value_bytes(&lp::lp_value(vptr)),
                    ent::EXPIRY_NONE,
                )
                .into_raw();
                // FUNNEL (ADR-0010 (c) step 1a M4): fresh-table exception —
                // `table` is a conversion/loader-local table, unattached
                // (view == 0); see `hashtable_add` docs.
                #[allow(clippy::disallowed_methods)]
                if !ht::hashtable_add(table, entry as *mut c_void) {
                    ent::entry_free(entry);
                    free_hash_table(table);
                    lp::lp_free(zl);
                    return Err("Duplicate hash fields");
                }
                total += ent::entry_mem_usage(entry as *const Entry) as u64;
                fptr = lp::lp_next(zl, vptr);
            }
            entries_bytes_set(table, total);
            lp::lp_free(zl);
            return Ok(Some(OwnedObject::from_raw(
                ObjType::Hash,
                Encoding::Hashtable,
                NonNull::new(table as *mut u8).expect("fresh table is non-null"),
            )));
        }
        Ok(Some(OwnedObject::from_raw(
            ObjType::Hash,
            Encoding::Listpack,
            NonNull::new(zl).expect("built listpack is non-null"),
        )))
    }
}

/// Loads an RDB type 13 (ZIPLIST) body: validates and converts pairs to a
/// listpack (integer entries stay integers, like C's `lpAppendInteger`),
/// checking duplicates with decimal-canonicalized field names and an even
/// entry count (`ziplistPairsConvertAndValidateIntegrity`). Converts to a
/// hashtable when the entry count exceeds the limit.
pub fn hash_from_ziplist_bytes(data: &[u8]) -> LoadResult {
    ensure_registered();
    // Owned copy of the entries (the validator only lends them to the callback).
    let mut flat: Vec<(Vec<u8>, Option<i64>)> = Vec::new();
    if !encodings::ziplist::validate_integrity(data, true, |e| {
        match e {
            encodings::ziplist::Entry::Str(s) => flat.push((s.to_vec(), None)),
            encodings::ziplist::Entry::Int(n) => flat.push((Vec::new(), Some(n))),
        }
        true
    }) {
        return Err("Hash ziplist integrity check failed.");
    }
    // C fails the load on an odd entry count.
    if flat.len() & 1 != 0 {
        return Err("Hash ziplist integrity check failed.");
    }
    if flat.is_empty() {
        return Ok(None);
    }
    // Duplicate fields, with integers canonicalized to decimal text (like C's
    // `sdsfromlonglong` in `_ziplistPairsEntryConvertAndValidate`).
    {
        let mut seen = std::collections::HashSet::new();
        for chunk in flat.chunks(2) {
            let fkey = match (chunk[0].0.as_slice(), chunk[0].1) {
                (_, Some(n)) => n.to_string().into_bytes(),
                (s, None) => s.to_vec(),
            };
            if !seen.insert(fkey) {
                return Err("Hash ziplist integrity check failed.");
            }
        }
    }
    // SAFETY: listpack appends below only run on live blocks owned here.
    unsafe {
        let mut zl = lp::lp_new(data.len());
        if zl.is_null() {
            return Err("Out of memory loading a hash");
        }
        let mut ok = true;
        for chunk in flat.chunks(2) {
            for (bytes, int) in chunk.iter() {
                let next = match (bytes.as_slice(), int) {
                    // Integer entries stay integers in the listpack (C appends
                    // the raw entry); fields were canonicalized to text only
                    // for the dup check above.
                    (_, Some(n)) => lp::lp_append_integer(zl, *n),
                    (s, None) => lp::lp_append(zl, s),
                };
                if next.is_null() {
                    ok = false;
                    break;
                }
                zl = next;
            }
            if !ok {
                break;
            }
        }
        if !ok {
            lp::lp_free(zl);
            return Err("Out of memory loading a hash");
        }
        let nfields = flat.len() / 2;
        if nfields > max_listpack_entries() {
            let table = ht::hashtable_create(hash_table_type());
            if table.is_null() {
                lp::lp_free(zl);
                return Err("Out of memory loading a hash");
            }
            ht::hashtable_expand(table, nfields);
            let mut total = 0u64;
            let mut fptr = lp::lp_first(zl);
            while !fptr.is_null() {
                let vptr = lp::lp_next(zl, fptr);
                let entry = ent::entry_create(
                    &lp_value_bytes(&lp::lp_value(fptr)),
                    &lp_value_bytes(&lp::lp_value(vptr)),
                    ent::EXPIRY_NONE,
                )
                .into_raw();
                // FUNNEL (ADR-0010 (c) step 1a M4): fresh-table exception —
                // `table` is a conversion/loader-local table, unattached
                // (view == 0); see `hashtable_add` docs.
                #[allow(clippy::disallowed_methods)]
                if !ht::hashtable_add(table, entry as *mut c_void) {
                    ent::entry_free(entry);
                    free_hash_table(table);
                    lp::lp_free(zl);
                    return Err("Duplicate hash fields");
                }
                total += ent::entry_mem_usage(entry as *const Entry) as u64;
                fptr = lp::lp_next(zl, vptr);
            }
            entries_bytes_set(table, total);
            lp::lp_free(zl);
            return Ok(Some(OwnedObject::from_raw(
                ObjType::Hash,
                Encoding::Hashtable,
                NonNull::new(table as *mut u8).expect("fresh table is non-null"),
            )));
        }
        Ok(Some(OwnedObject::from_raw(
            ObjType::Hash,
            Encoding::Listpack,
            NonNull::new(zl).expect("built listpack is non-null"),
        )))
    }
}

// ---------------------------------------------------------------------------------------
// RDB type 4 streaming loader (port of valkey-9.1.2 rdb.c:rdbLoadObject, HASH arm)
// ---------------------------------------------------------------------------------------

/// A hash under construction by the RDB loader: the key does not exist yet, so
/// there is no Db, no expiry and no snapshot rule. Mirrors the C load loop,
/// including the mid-load conversion and both duplicate-field errors.
pub struct HashBuilder {
    lp: *mut u8,
    table: *mut ht::Hashtable,
    dups: std::collections::HashSet<Vec<u8>>,
    len: usize,
}

impl HashBuilder {
    /// Starts the load of `len` pairs: a table right away when the count
    /// exceeds the listpack limit (with a capped presize: the length is
    /// untrusted), else a listpack with a duplicate-search set.
    pub fn new(len: u64) -> Self {
        ensure_registered();
        Self::new_inner(len, false)
    }

    // port of valkey-9.1.2 rdb.c:rdbLoadObject (RDB_TYPE_HASH_2): a hash with
    // volatile fields uses a hashtable right from the start, whatever `len`
    // is (`len > server.hash_max_listpack_entries || rdbtype == HASH_2`).
    pub fn new_volatile(len: u64) -> Self {
        ensure_registered();
        Self::new_inner(len, true)
    }

    fn new_inner(len: u64, volatile: bool) -> Self {
        ensure_registered();
        let want = len;
        if volatile || want > max_listpack_entries() as u64 {
            // SAFETY: a fresh table of the hash type, owned by us.
            let table = unsafe {
                let table = ht::hashtable_create(hash_table_type());
                if table.is_null() {
                    std::alloc::handle_alloc_error(std::alloc::Layout::new::<u8>());
                }
                // Cap the presize: `len` is untrusted, and the table grows
                // incrementally as pairs arrive.
                ht::hashtable_expand(table, (want.min(1 << 20)) as usize);
                table
            };
            Self {
                lp: ptr::null_mut(),
                table,
                dups: std::collections::HashSet::new(),
                len: 0,
            }
        } else {
            Self {
                lp: lp::lp_new(0),
                table: ptr::null_mut(),
                dups: std::collections::HashSet::new(),
                len: 0,
            }
        }
    }

    /// Adds one pair with its loaded `itemexpiry` (HASH_2 only; the builder
    /// is in table mode from the start). `EXPIRY_NONE` (-1) means no expiry.
    /// Fails on duplicates (`"Duplicate hash fields"`).
    ///
    /// The caller validates the range (`itemexpiry >= EXPIRY_NONE`) and
    /// skips already-expired fields before calling (a primary skips
    /// `itemexpiry < now`).
    pub fn push_with_expiry(
        &mut self,
        field: Vec<u8>,
        value: Vec<u8>,
        itemexpiry: i64,
    ) -> Result<(), &'static str> {
        debug_assert!(!self.table.is_null(), "volatile loads start as tables");
        // SAFETY: `self.table` is a live table owned by us.
        unsafe {
            let entry = ent::entry_create(&field, &value, itemexpiry).into_raw();
            // FUNNEL (ADR-0010 (c) step 1a M4): fresh-table exception —
            // `self.table` is a builder-owned table, installed only at
            // `finish`, unattached (view == 0); see `hashtable_add` docs.
            #[allow(clippy::disallowed_methods)]
            if !ht::hashtable_add(self.table, entry as *mut c_void) {
                ent::entry_free(entry);
                return Err("Duplicate hash fields");
            }
            // port of valkey-9.1.2 rdb.c:rdbLoadObject (HASH_2 tracking)
            if itemexpiry != ent::EXPIRY_NONE {
                track_entry(self.table, entry);
            }
            entries_bytes_add(
                self.table,
                ent::entry_mem_usage(entry as *const Entry) as i64,
            );
        }
        self.len += 1;
        Ok(())
    }

    /// Adds one pair. Fails on duplicates (`"Duplicate hash fields"`) and on
    /// allocation failure.
    pub fn push(&mut self, field: Vec<u8>, value: Vec<u8>) -> Result<(), &'static str> {
        if !self.table.is_null() {
            // SAFETY: `self.table` is a live table owned by us.
            unsafe {
                let entry = ent::entry_create(&field, &value, ent::EXPIRY_NONE).into_raw();
                // FUNNEL (ADR-0010 (c) step 1a M4): fresh-table exception —
                // `self.table` is a builder-owned table, installed only at
                // `finish`, unattached (view == 0); see `hashtable_add` docs.
                #[allow(clippy::disallowed_methods)]
                if !ht::hashtable_add(self.table, entry as *mut c_void) {
                    ent::entry_free(entry);
                    return Err("Duplicate hash fields");
                }
                entries_bytes_add(
                    self.table,
                    ent::entry_mem_usage(entry as *const Entry) as i64,
                );
            }
            self.len += 1;
            return Ok(());
        }
        // Listpack phase with a duplicate-search set (like C's dupSearchHashtable).
        if !self.dups.insert(field.clone()) {
            return Err("Duplicate hash fields");
        }
        // SAFETY: `self.lp` is a live listpack owned by us.
        unsafe {
            if field.len() > max_listpack_value()
                || value.len() > max_listpack_value()
                || !lp::lp_safe_to_add(self.lp, field.len() + value.len())
            {
                self.convert_to_table()?;
                let entry = ent::entry_create(&field, &value, ent::EXPIRY_NONE).into_raw();
                // FUNNEL (ADR-0010 (c) step 1a M4): fresh-table exception —
                // `self.table` converted mid-load from our own listpack,
                // unattached (view == 0); see `hashtable_add` docs.
                #[allow(clippy::disallowed_methods)]
                if !ht::hashtable_add(self.table, entry as *mut c_void) {
                    ent::entry_free(entry);
                    return Err("Duplicate hash fields");
                }
                entries_bytes_add(
                    self.table,
                    ent::entry_mem_usage(entry as *const Entry) as i64,
                );
                self.len += 1;
                return Ok(());
            }
            let mut zl = lp_append_pair(self.lp, &field, &value);
            if zl.is_null() {
                return Err("Out of memory loading a hash");
            }
            // `lp_append_pair` may move the block: keep the current pointer.
            let _ = &mut zl;
            self.lp = zl;
            self.len += 1;
            Ok(())
        }
    }

    /// Mid-load conversion of the listpack (with its pairs) to a table.
    fn convert_to_table(&mut self) -> Result<(), &'static str> {
        // SAFETY: `self.lp` is a live listpack owned by us.
        unsafe {
            let table = ht::hashtable_create(hash_table_type());
            if table.is_null() {
                return Err("Out of memory loading a hash");
            }
            ht::hashtable_expand(table, self.len.max(1));
            let mut total = 0u64;
            let mut fptr = lp::lp_first(self.lp);
            while !fptr.is_null() {
                let vptr = lp::lp_next(self.lp, fptr);
                let entry = ent::entry_create(
                    &lp_value_bytes(&lp::lp_value(fptr)),
                    &lp_value_bytes(&lp::lp_value(vptr)),
                    ent::EXPIRY_NONE,
                )
                .into_raw();
                // FUNNEL (ADR-0010 (c) step 1a M4): fresh-table exception —
                // `table` is a conversion/loader-local table, unattached
                // (view == 0); see `hashtable_add` docs.
                #[allow(clippy::disallowed_methods)]
                if !ht::hashtable_add(table, entry as *mut c_void) {
                    ent::entry_free(entry);
                    free_hash_table(table);
                    return Err("Duplicate hash fields");
                }
                total += ent::entry_mem_usage(entry as *const Entry) as u64;
                fptr = lp::lp_next(self.lp, vptr);
            }
            entries_bytes_set(table, total);
            lp::lp_free(self.lp);
            self.lp = ptr::null_mut();
            self.table = table;
            self.dups.clear();
            Ok(())
        }
    }

    /// Finishes the load: the ready object, or `None` for an empty key
    /// (including a HASH_2 whose every field was skipped as expired, which
    /// the caller reports as `RDB_LOAD_ERR_ALL_ITEMS_EXPIRED`, like C's
    /// `hashTypeLength(o) == 0` check in rdb.c).
    pub fn finish(mut self) -> LoadResult {
        if !self.table.is_null() {
            let table = std::mem::replace(&mut self.table, ptr::null_mut());
            // SAFETY: `table` is a live table owned by us.
            unsafe {
                if ht::hashtable_size(table) == 0 {
                    free_hash_table(table);
                    return Ok(None);
                }
            }
            // SAFETY: `table` is a live table owned by us.
            return Ok(Some(unsafe {
                OwnedObject::from_raw(
                    ObjType::Hash,
                    Encoding::Hashtable,
                    NonNull::new(table as *mut u8).expect("built table is non-null"),
                )
            }));
        }
        let lp = std::mem::replace(&mut self.lp, ptr::null_mut());
        if lp.is_null() {
            return Err("Out of memory loading a hash");
        }
        // SAFETY: `lp` is a live listpack owned by us.
        unsafe {
            if lp::lp_length(lp) == 0 {
                lp::lp_free(lp);
                return Ok(None);
            }
            Ok(Some(OwnedObject::from_raw(
                ObjType::Hash,
                Encoding::Listpack,
                NonNull::new(lp).expect("built listpack is non-null"),
            )))
        }
    }
}

impl Drop for HashBuilder {
    fn drop(&mut self) {
        // `finish` moves the live encoding out and nulls its pointer, so only
        // the duplicate-search set (and any partial state left by an error)
        // remains to be released here.
        // SAFETY: partial state owned by us.
        unsafe {
            if !self.table.is_null() {
                free_hash_table(self.table);
            }
            if !self.lp.is_null() {
                lp::lp_free(self.lp);
            }
        }
    }
}

// ---------------------------------------------------------------------------------------
// Cursor scan pages and random sampling (HSCAN, HRANDFIELD listpack paths)
// ---------------------------------------------------------------------------------------

/// One HSCAN page: the next cursor plus the emitted field/value pairs.
pub type ScanPage = (u64, Vec<(Vec<u8>, Vec<u8>)>);

impl<'a> HashRef<'a> {
    /// One `hashtable_scan` page: the next cursor and every non-expired
    /// field/value pair of this page (copies, integers as decimal text).
    /// `None` for listpack hashes (the caller replies with the whole hash).
    ///
    /// The server filters by MATCH after this returns and counts every emitted
    /// pair toward COUNT first, like `hashtableScanCallback` does. Expired
    /// fields are hidden (E1), never reclaimed.
    pub fn scan_page(&self, cursor: usize) -> Option<ScanPage> {
        let table = self.table_ptr()?;
        // SAFETY: a live table, unmutated for the call.
        unsafe {
            let now = hash_now();
            struct Ctx {
                out: Vec<(Vec<u8>, Vec<u8>)>,
                now: i64,
            }
            fn cb(privdata: *mut c_void, entry: *const c_void) {
                // SAFETY: privdata is the live Ctx; entry is a live hash entry.
                // port of valkey-9.1.2 entry.c:timestampIsExpired (`now >
                // when`): an expiry equal to now is live.
                unsafe {
                    let ctx = &mut *(privdata as *mut Ctx);
                    let e = entry as *const Entry;
                    let expiry = ent::entry_get_expiry(e);
                    if expiry != ent::EXPIRY_NONE && expiry < ctx.now {
                        return;
                    }
                    ctx.out.push((
                        ent::entry_get_field_bytes(e).to_vec(),
                        ent::entry_get_value_bytes(e).to_vec(),
                    ));
                }
            }
            let mut ctx = Ctx {
                out: Vec::new(),
                now,
            };
            let next = ht::hashtable_scan(table, cursor, cb, &mut ctx as *mut Ctx as *mut c_void);
            Some((next as u64, ctx.out))
        }
    }

    /// `count` unique random pairs from a listpack hash (`lpRandomPairsUnique`).
    /// `None` for hashtable hashes.
    pub fn random_pairs_unique(&self, count: usize) -> Option<Vec<(Vec<u8>, Vec<u8>)>> {
        let zl = self.table_listpack()?;
        // SAFETY: a live non-empty listpack of pairs; draws use the shared
        // sampling RNG (exact streams are not comparable with C, only the
        // sampling properties are). `lpNextRandom` divides by `RAND_MAX`, so
        // the draw is masked to C `rand()`'s `0..=RAND_MAX` range first: a
        // full-range `u32` would push the quotient past 1.0 and skip to the
        // end of the listpack (`lpRandomPairsUnique` returning short).
        unsafe {
            let mut keys = vec![ListpackEntry::default(); count];
            let mut vals = vec![ListpackEntry::default(); count];
            let got = lp::lp_random_pairs_unique(
                zl,
                count as u32,
                &mut keys,
                Some(&mut vals),
                &mut || ht::hashtable_random_u32() & lp::RAND_MAX,
            );
            Some(
                keys[..got as usize]
                    .iter()
                    .zip(vals[..got as usize].iter())
                    .map(|(f, v)| (listpack_entry_bytes(f), listpack_entry_bytes(v)))
                    .collect(),
            )
        }
    }

    /// `count` random pairs with replacement from a listpack hash
    /// (`lpRandomPairs`). `None` for hashtable hashes.
    pub fn random_pairs_repeat(&self, count: usize) -> Option<Vec<(Vec<u8>, Vec<u8>)>> {
        let zl = self.table_listpack()?;
        // SAFETY: as above.
        unsafe {
            let mut keys = vec![ListpackEntry::default(); count];
            let mut vals = vec![ListpackEntry::default(); count];
            lp::lp_random_pairs(zl, count as u32, &mut keys, Some(&mut vals), &mut || {
                ht::hashtable_random_u32()
            });
            Some(
                keys.iter()
                    .zip(vals.iter())
                    .map(|(f, v)| (listpack_entry_bytes(f), listpack_entry_bytes(v)))
                    .collect(),
            )
        }
    }
}

#[cfg(test)]
mod snapshot_vtable_tests {
    /// ADR-0010 (c) §2.1: all three collection table types wire the
    /// clone-record item functions (step 1b item format).
    #[test]
    fn hash_types_carry_snapshot_items() {
        unsafe {
            for ty in [super::hash_table_type(), super::hash_volatile_type()] {
                assert!((*ty).snapshot_item_len.is_some());
                assert!((*ty).snapshot_copy_range.is_some());
                assert!((*ty).snapshot_alloc_bytes.is_some());
                assert!((*ty).snapshot_entry_usage.is_some());
            }
        }
    }

    /// 1d-ii M-b: on the real keyspace vtable, after mixed ops the pin seed
    /// equals `hashtable_mem_usage` plus the sum of `snapshot_entry_usage`
    /// over the live entries. A wrong counter would make adopt under- or
    /// over-charge (and the reclaim pin would not reach the table usage).
    #[test]
    fn pin_seed_matches_table_plus_entry_usage() {
        use std::ffi::c_void;
        let mut db = crate::Db::new();
        {
            let mut w = db.hash_create(b"h");
            // A listpack first, then convert, then exercise overwrite, delete,
            // expiry and a fresh insert on the hashtable type.
            for i in 0..8u32 {
                w.set(format!("l{i:02}").as_bytes(), b"v", -1, false);
            }
            w.convert_to_hashtable();
            for i in 0..300u32 {
                w.set(format!("f{i:04}").as_bytes(), b"value", -1, false);
            }
            w.set(b"f0000", b"overwritten", -1, false);
            w.delete(b"f0001");
            w.set_expire(b"f0002", 9_999_999_999, super::ExpireFlag::Always);
            w.set(b"f9999", b"fresh", -1, false);
        }
        let entry = db.keys.get(b"h").expect("hash key");
        // SAFETY: the value is a live hashtable-encoded hash; read-only.
        unsafe {
            let table = entry.value_ptr().as_ptr() as *mut super::ht::Hashtable;
            assert_eq!(entry.encoding(), crate::entry::Encoding::Hashtable);

            let seed = super::hash_snapshot_alloc_bytes(table);
            let mut total = super::ht::hashtable_mem_usage(table);

            let mut it = super::ht::HashtableIterator::zeroed();
            let it_p = &mut it as *mut super::ht::HashtableIterator;
            super::ht::hashtable_init_iterator(
                it_p,
                table,
                super::ht::HASHTABLE_ITER_SKIP_VALIDATION,
            );
            let mut e: *const c_void = std::ptr::null();
            while super::ht::hashtable_next(it_p, Some(&mut e)) {
                total += super::hash_snapshot_entry_usage(e);
            }
            super::ht::hashtable_cleanup_iterator(it_p);

            assert_eq!(
                seed, total,
                "pin seed must equal table usage + Σ entry usage after mixed ops"
            );
        }
    }
}

/// FU-RDB-LOAD-LEAK: `HashBuilder::finish` used to `mem::forget(self)` after
/// moving the encoding out. That skipped `Drop` for the builder's
/// `dups: HashSet<Vec<u8>>`, so every RDB-loaded hash leaked the set's
/// allocation (the whole field copies for a listpack result, the retained
/// bucket capacity after a mid-load conversion for a table result). These
/// tests drive both result encodings; Miri's default leak check is the guard.
#[cfg(test)]
mod builder_leak_tests {
    use super::{HashBuilder, max_listpack_value};
    use crate::entry::Encoding;

    /// A listpack-result hash: `dups` holds every field copy at `finish`.
    #[test]
    fn rdb_hash_builder_listpack_result_releases_its_duplicate_set() {
        let mut b = HashBuilder::new(2);
        b.push(b"field-one".to_vec(), b"value-one".to_vec())
            .expect("first field");
        b.push(b"field-two".to_vec(), b"value-two".to_vec())
            .expect("second field");
        let obj = b.finish().expect("hash loads").expect("non-empty hash");
        assert_eq!(obj.enc(), Encoding::Listpack);
        drop(obj);
    }

    /// A table-result hash reached by the mid-load conversion: `dups.clear()`
    /// drops the keys but keeps the bucket allocation until the builder drops.
    #[test]
    fn rdb_hash_builder_table_result_releases_its_duplicate_set() {
        let mut b = HashBuilder::new(3);
        b.push(b"field-one".to_vec(), b"value-one".to_vec())
            .expect("first field");
        // Past `hash-max-listpack-value`, so the second pair converts the
        // listpack (and clears the duplicate set, retaining its capacity).
        let big = vec![b'v'; max_listpack_value() + 1];
        b.push(b"field-two".to_vec(), big)
            .expect("converting field");
        let obj = b.finish().expect("hash loads").expect("non-empty hash");
        assert_eq!(obj.enc(), Encoding::Hashtable);
        drop(obj);
    }

    /// Native allocator accounting (jemalloc): load many hashes of both result
    /// encodings and require the per-thread accounted bytes to return exactly
    /// to the starting value once every object is dropped.
    #[cfg(all(feature = "jemalloc", not(miri)))]
    #[test]
    fn rdb_hash_builder_allocations_return_to_baseline() {
        const SLOT: usize = 10;
        alloc_acct::set_thread_slot(SLOT);
        let before = alloc_acct::slot_bytes(SLOT);
        for _ in 0..32 {
            let mut b = HashBuilder::new(2);
            b.push(b"field-one".to_vec(), b"value-one".to_vec())
                .expect("first field");
            b.push(b"field-two".to_vec(), b"value-two".to_vec())
                .expect("second field");
            let obj = b.finish().expect("hash loads").expect("non-empty hash");
            assert_eq!(obj.enc(), Encoding::Listpack);
            drop(obj);
        }
        for _ in 0..32 {
            let mut b = HashBuilder::new(3);
            b.push(b"field-one".to_vec(), b"value-one".to_vec())
                .expect("first field");
            let big = vec![b'v'; max_listpack_value() + 1];
            b.push(b"field-two".to_vec(), big)
                .expect("converting field");
            let obj = b.finish().expect("hash loads").expect("non-empty hash");
            assert_eq!(obj.enc(), Encoding::Hashtable);
            drop(obj);
        }
        assert_eq!(
            alloc_acct::slot_bytes(SLOT),
            before,
            "every builder allocation must be released after the object drops"
        );
    }
}
