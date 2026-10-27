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
//! * There is **no field expiry** in this step (ADR-0009 E5 steps 1+3): every entry is
//!   created with `EXPIRY_NONE`, the table type carries no `validateEntry` (like C's
//!   `hashHashtableType`, as opposed to the volatile variant), and reads never reclaim.
//! * `hash-max-listpack-entries` and `hash-max-listpack-value` apply to hashes created
//!   or converted after the change; a live hash keeps the limits it was built with only
//!   in the sense that conversions never run backwards (a hash never converts back to
//!   a listpack).
use crate::entry::{Encoding, ObjType};
use crate::snapshot_stream::{rdb_length, rdb_raw_string_dump};
use crate::value::{OwnedObject, ValueOps, register_value_ops};
use crate::{Db, ObjWrite, WrongType};
use encodings::entry::{self as ent, Entry};
use encodings::hashtable as ht;
use encodings::listpack::{self as lp, ListpackEntry};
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
/// `RDB_TYPE_HASH_2` (volatile fields): refused by this build, with Valkey's message.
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
// The collection table type (port of valkey-9.1.2 server.c:hashHashtableType)
// ---------------------------------------------------------------------------------------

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

// The C metadata slot holds the volatile `vset*`; with no field expiry this
// build counts the entries' bytes there instead (an O(1) `alloc_bytes`).
fn hash_metadata_size() -> usize {
    size_of::<u64>()
}

static HASH_TYPE_ONCE: Once = Once::new();
static mut HASH_TYPE: ht::HashtableType = ht::HashtableType {
    entry_get_key: None,
    hash_function: None,
    key_compare: None,
    validate_entry: None,
    entry_destructor: None,
    entry_prefetch_value: None,
    resize_allowed: None,
    rehashing_started: None,
    rehashing_completed: None,
    track_mem_usage: None,
    get_metadata_size: None,
    instant_rehashing: false,
};

/// The table type for hash values (no expiry: no `validateEntry`, like C's
/// `hashHashtableType` rather than the volatile variant).
///
/// # Safety
/// The returned pointer is a process-global vtable valid forever.
unsafe fn hash_table_type() -> *mut ht::HashtableType {
    HASH_TYPE_ONCE.call_once(|| {
        // SAFETY: one-time initialization of plain-data before sharing.
        unsafe {
            HASH_TYPE = ht::HashtableType {
                entry_get_key: Some(hash_entry_get_key),
                hash_function: Some(hash_hash),
                key_compare: Some(hash_key_compare),
                entry_destructor: Some(hash_entry_destructor),
                get_metadata_size: Some(hash_metadata_size),
                ..ht::HashtableType::default()
            };
        }
    });
    ptr::addr_of_mut!(HASH_TYPE)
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

// The metadata slot: total `entry_mem_usage` of every live entry.
unsafe fn entries_bytes(ht: *mut ht::Hashtable) -> u64 {
    // SAFETY: `ht` is a live hash table whose metadata slot is the counter.
    unsafe { *(ht::hashtable_metadata(ht) as *const u64) }
}
unsafe fn entries_bytes_add(ht: *mut ht::Hashtable, delta: i64) {
    // SAFETY: as above; wrapping keeps the counter O(1) under concurrent reads
    // (all writes run on the executor).
    unsafe {
        let slot = ht::hashtable_metadata(ht) as *mut u64;
        *slot = (*slot).wrapping_add(delta as u64);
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
        // SAFETY: forwarded contract.
        unsafe { self.rdb_dump(value, out, false) }
    }
    unsafe fn rdb_dump(&self, value: NonNull<u8>, out: &mut Vec<u8>, compress: bool) -> u8 {
        // port of valkey-9.1.2 rdb.c:rdbSaveObject (OBJ_HASH, listpack): the
        // whole listpack is one raw string. `compress` is ignored (C never
        // compresses here: no rdbSaveRawString path on save).
        // SAFETY: `value` is a live listpack that nothing mutates during the call.
        let bytes = unsafe { lp::lp_as_slice(value.as_ptr()) };
        let _ = compress;
        crate::snapshot_stream::rdb_raw_string(out, bytes);
        RDB_TYPE_HASH_LISTPACK
    }
}

// Duplicate a whole hash table with the same type: fresh table, fresh entries,
// counter rebuilt. Used by `clone_value` (snapshot clone path) and COPY.
unsafe fn dup_table(ht: *mut ht::Hashtable) -> *mut ht::Hashtable {
    // SAFETY: `ht` is a live hash table (caller contract).
    unsafe {
        let fresh = ht::hashtable_create(hash_table_type());
        if fresh.is_null() {
            std::alloc::handle_alloc_error(std::alloc::Layout::new::<u8>());
        }
        ht::hashtable_expand(fresh, ht::hashtable_size(ht));
        let mut total = 0u64;
        let mut it = ht::HashtableIterator::zeroed();
        let it_p = ptr::addr_of_mut!(it);
        ht::hashtable_init_iterator(it_p, ht, 0);
        let mut e: *mut c_void = ptr::null_mut();
        while ht::hashtable_next(it_p, Some(&mut e)) {
            let entry = e as *const Entry;
            let field = ent::entry_get_field_bytes(entry);
            let value = ent::entry_get_value_bytes(entry);
            let copy = ent::entry_create(field, value, ent::EXPIRY_NONE);
            if !ht::hashtable_add(fresh, copy as *mut c_void) {
                ent::entry_free(copy);
                ht::hashtable_cleanup_iterator(it_p);
                ht::hashtable_release(fresh);
                std::alloc::handle_alloc_error(std::alloc::Layout::new::<u8>());
            }
            total += ent::entry_mem_usage(copy as *const Entry) as u64;
        }
        ht::hashtable_cleanup_iterator(it_p);
        *(ht::hashtable_metadata(fresh) as *mut u64) = total;
        fresh
    }
}

/// Test hook: whole-table clones performed by [`HashtableOps::clone_value`]
/// (snapshot clone path, COPY). Lets tests assert a path moved the original table
/// instead of deep-copying it (P1-2b fix1, MEDIUM).
#[cfg(test)]
pub(crate) static HASH_TABLE_CLONES: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

// SAFETY: the table header is behind the value pointer; every op routes through
// the table API, entries are freed by the type destructor, and `alloc_bytes` is
// the O(1) table-usage-plus-entries counter. The object is `Send`.
unsafe impl ValueOps for HashtableOps {
    unsafe fn clone_value(&self, value: NonNull<u8>) -> NonNull<u8> {
        // SAFETY: `value` is a live hash table (trait contract); the dup only reads it.
        #[cfg(test)]
        HASH_TABLE_CLONES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let fresh = unsafe { dup_table(value.as_ptr() as *mut ht::Hashtable) };
        NonNull::new(fresh as *mut u8).expect("fresh hash table is non-null")
    }
    unsafe fn free(&self, value: NonNull<u8>) {
        // SAFETY: `value` is a live table owned by the caller.
        unsafe { ht::hashtable_release(value.as_ptr() as *mut ht::Hashtable) }
    }
    unsafe fn alloc_bytes(&self, value: NonNull<u8>) -> usize {
        // SAFETY: `value` is a live table.
        unsafe {
            let ht = value.as_ptr() as *mut ht::Hashtable;
            ht::hashtable_mem_usage(ht) + entries_bytes(ht) as usize
        }
    }
    unsafe fn rdb_save(&self, value: NonNull<u8>, out: &mut Vec<u8>) -> u8 {
        // SAFETY: forwarded contract.
        unsafe { self.rdb_dump(value, out, false) }
    }
    unsafe fn rdb_dump(&self, value: NonNull<u8>, out: &mut Vec<u8>, compress: bool) -> u8 {
        // port of valkey-9.1.2 rdb.c:rdbSaveObject (OBJ_HASH, hashtable, no
        // expiry): length, then field/value pairs through `rdbSaveRawString`.
        // Reads only (RDB save iterates with SKIP_VALIDATION in C; there is
        // nothing to skip without expiry).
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
            let ht = value.as_ptr() as *mut ht::Hashtable;
            rdb_length(out, ht::hashtable_size(ht));
            let mut it = ht::HashtableIterator::zeroed();
            let it_p = ptr::addr_of_mut!(it);
            ht::hashtable_init_iterator(it_p, ht, 0);
            let mut e: *mut c_void = ptr::null_mut();
            while ht::hashtable_next(it_p, Some(&mut e)) {
                let entry = e as *const Entry;
                rdb_raw_string_dump(out, ent::entry_get_field_bytes(entry), compress);
                rdb_raw_string_dump(out, ent::entry_get_value_bytes(entry), compress);
            }
            ht::hashtable_cleanup_iterator(it_p);
        }
        RDB_TYPE_HASH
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
    /// (the server crate drives `hashtable_scan` itself). `None` for listpacks.
    pub fn table_ptr(&self) -> Option<*mut ht::Hashtable> {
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
    /// the entries counter.
    pub fn alloc_bytes(&self) -> usize {
        match self.repr {
            // SAFETY: a live listpack.
            Repr::Listpack(p, _) => unsafe { lp::lp_alloc_bytes(p.as_ptr()) },
            // SAFETY: a live table.
            Repr::Hashtable(p, _) => unsafe {
                let ht = p.as_ptr() as *mut ht::Hashtable;
                ht::hashtable_mem_usage(ht) + entries_bytes(ht) as usize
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
                    let mut found: *mut c_void = ptr::null_mut();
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

    // port of valkey-9.1.2 t_hash.c:hashTypeGetValueLength
    /// The length of the value of `field` (0 when missing).
    pub fn value_len(&self, field: &[u8]) -> usize {
        self.get(field).map_or(0, |v| v.len())
    }

    // port of valkey-9.1.2 t_hash.c:hashTypeRandomElement (no-expiry path)
    /// A fair random field/value pair, or `None` on an empty hash. Reads never
    /// reclaim (ADR-0009 E1): there is nothing expired to skip.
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
                // SAFETY: a live table.
                unsafe {
                    let ht = p.as_ptr() as *mut ht::Hashtable;
                    let mut found: *mut c_void = ptr::null_mut();
                    if !ht::hashtable_fair_random_entry(ht, &mut found) {
                        return None;
                    }
                    let entry = found as *const Entry;
                    Some((
                        ent::entry_get_field_bytes(entry).to_vec(),
                        ent::entry_get_value_bytes(entry).to_vec(),
                    ))
                }
            }
        }
    }

    // port of valkey-9.1.2 object.c:objectComputeSize
    /// The size `objectComputeSize` gives for a hash whose object header
    /// (`zmalloc_size(o)`) is `base`, as Valkey would report it: the listpack
    /// block at its size class, or, for a hashtable, `hashtableMemUsage` plus
    /// the sampled average of `entryMemUsage` over `sample_size` entries times
    /// the field count. (No volatile set exists in this build.)
    pub fn memory_usage(&self, base: usize, sample_size: usize) -> usize {
        match self.repr {
            // SAFETY: a live listpack.
            Repr::Listpack(p, _) => base + crate::size_class(unsafe { lp::lp_bytes(p.as_ptr()) }),
            Repr::Hashtable(p, _) => {
                // SAFETY: a live table; the heap iterator only reads.
                unsafe {
                    let ht = p.as_ptr() as *mut ht::Hashtable;
                    let mut asize = base + ht::hashtable_mem_usage(ht);
                    let (mut elesize, mut samples) = (0usize, 0usize);
                    let mut it = ht::HashtableIterator::zeroed();
                    let it_p = ptr::addr_of_mut!(it);
                    ht::hashtable_init_iterator(it_p, ht, 0);
                    let mut e: *mut c_void = ptr::null_mut();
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
                );
                if !ht::hashtable_add(table, entry as *mut c_void) {
                    ent::entry_free(entry);
                    ht::hashtable_release(table);
                    panic!("Listpack corruption detected");
                }
                total += ent::entry_mem_usage(entry as *const Entry) as u64;
                fptr = lp::lp_next(zl, vptr);
            }
            *(ht::hashtable_metadata(table) as *mut u64) = total;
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

    // port of valkey-9.1.2 t_hash.c:hashTypeSet (no expiry: EXPIRY_NONE throughout,
    // no volatile tracking, no expired-overwrite path)
    /// Inserts or overwrites `field` with `value`. Returns true when the field
    /// is new (C returns 0 on insert, 1 on update; this returns "created").
    pub fn set(&mut self, field: &[u8], value: &[u8]) -> bool {
        self.w.assert_writable();
        if self.w.enc() == Encoding::Listpack
            && (field.len() > max_listpack_value() || value.len() > max_listpack_value())
        {
            self.convert_to_hashtable();
        }
        if self.w.enc() == Encoding::Listpack {
            // SAFETY: a live listpack; pointers come from lp_first/find/next.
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
            return !updated;
        }
        // Hashtable path.
        // SAFETY: a live table; the temp key lives for the probe.
        unsafe {
            let ht = self.ht();
            let key = tmp_key(field);
            let mut pos = ht::HashtablePosition::default();
            let mut existing: *mut c_void = ptr::null_mut();
            if ht::hashtable_find_position_for_insert(
                ht,
                key.as_ptr(),
                &mut pos,
                Some(&mut existing),
            ) {
                let entry = ent::entry_create(field, value, ent::EXPIRY_NONE);
                ht::hashtable_insert_at_position(ht, entry as *mut c_void, &pos);
                entries_bytes_add(ht, ent::entry_mem_usage(entry as *const Entry) as i64);
                true
            } else {
                let old = existing as *mut Entry;
                let old_usage = ent::entry_mem_usage(old as *const Entry);
                let new_entry = ent::entry_update(old, Some(value), ent::EXPIRY_NONE);
                if new_entry as *mut c_void != existing {
                    let replaced = ht::hashtable_replace_reallocated_entry(
                        ht,
                        existing,
                        new_entry as *mut c_void,
                    );
                    assert!(replaced, "entry taken from its own table slot");
                }
                entries_bytes_add(
                    ht,
                    ent::entry_mem_usage(new_entry as *const Entry) as i64 - old_usage as i64,
                );
                false
            }
        }
    }

    // port of valkey-9.1.2 t_hash.c:hashTypeDelete (no expiry: no untrack)
    /// Deletes `field`. Returns true when something was deleted.
    pub fn delete(&mut self, field: &[u8]) -> bool {
        self.w.assert_writable();
        match self.w.enc() {
            Encoding::Listpack => {
                // SAFETY: a live listpack; pointers come from lp_first/find.
                unsafe {
                    let mut zl = self.lp();
                    let first = lp::lp_first(zl);
                    if first.is_null() {
                        return false;
                    }
                    let mut fptr = lp::lp_find(zl, first, field, 1);
                    if fptr.is_null() {
                        return false;
                    }
                    // Delete both field and value.
                    zl = lp::lp_delete_range_with_entry(zl, &mut fptr, 2);
                    self.set_lp(zl);
                }
                true
            }
            _ => {
                // SAFETY: a live table; the temp key lives for the probe.
                unsafe {
                    let ht = self.ht();
                    let key = tmp_key(field);
                    let mut popped: *mut c_void = ptr::null_mut();
                    if !ht::hashtable_pop(ht, key.as_ptr(), Some(&mut popped)) {
                        return false;
                    }
                    entries_bytes_add(ht, -(ent::entry_mem_usage(popped as *const Entry) as i64));
                    ent::entry_free(popped as *mut Entry);
                    true
                }
            }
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
        let mut e: *mut c_void = ptr::null_mut();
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
            );
            if !ht::hashtable_add(table, entry as *mut c_void) {
                ent::entry_free(entry);
                dup = true;
                break;
            }
            total += ent::entry_mem_usage(entry as *const Entry) as u64;
            fptr = lp::lp_next(zl, vptr);
        }
        if dup {
            ht::hashtable_release(table);
            lp::lp_free(zl);
            return Err("Duplicate hash fields");
        }
        *(ht::hashtable_metadata(table) as *mut u64) = total;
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
                );
                if !ht::hashtable_add(table, entry as *mut c_void) {
                    ent::entry_free(entry);
                    ht::hashtable_release(table);
                    lp::lp_free(zl);
                    return Err("Duplicate hash fields");
                }
                total += ent::entry_mem_usage(entry as *const Entry) as u64;
                fptr = lp::lp_next(zl, vptr);
            }
            *(ht::hashtable_metadata(table) as *mut u64) = total;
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
                );
                if !ht::hashtable_add(table, entry as *mut c_void) {
                    ent::entry_free(entry);
                    ht::hashtable_release(table);
                    lp::lp_free(zl);
                    return Err("Duplicate hash fields");
                }
                total += ent::entry_mem_usage(entry as *const Entry) as u64;
                fptr = lp::lp_next(zl, vptr);
            }
            *(ht::hashtable_metadata(table) as *mut u64) = total;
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
        let want = len;
        if want > max_listpack_entries() as u64 {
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

    /// Adds one pair. Fails on duplicates (`"Duplicate hash fields"`) and on
    /// allocation failure.
    pub fn push(&mut self, field: Vec<u8>, value: Vec<u8>) -> Result<(), &'static str> {
        if !self.table.is_null() {
            // SAFETY: `self.table` is a live table owned by us.
            unsafe {
                let entry = ent::entry_create(&field, &value, ent::EXPIRY_NONE);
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
                let entry = ent::entry_create(&field, &value, ent::EXPIRY_NONE);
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
                );
                if !ht::hashtable_add(table, entry as *mut c_void) {
                    ent::entry_free(entry);
                    ht::hashtable_release(table);
                    return Err("Duplicate hash fields");
                }
                total += ent::entry_mem_usage(entry as *const Entry) as u64;
                fptr = lp::lp_next(self.lp, vptr);
            }
            *(ht::hashtable_metadata(table) as *mut u64) = total;
            lp::lp_free(self.lp);
            self.lp = ptr::null_mut();
            self.table = table;
            self.dups.clear();
            Ok(())
        }
    }

    /// Finishes the load: the ready object, or `None` for an empty key.
    pub fn finish(mut self) -> LoadResult {
        if !self.table.is_null() {
            let table = std::mem::replace(&mut self.table, ptr::null_mut());
            std::mem::forget(self);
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
        std::mem::forget(self);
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
        // SAFETY: partial state owned by us (a forgotten builder skips this).
        unsafe {
            if !self.table.is_null() {
                ht::hashtable_release(self.table);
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
    /// One `hashtable_scan` page: the next cursor and every emitted field/value
    /// pair of this page (copies, integers as decimal text). Reads only.
    /// `None` for listpack hashes (the caller replies with the whole hash).
    ///
    /// The server filters by MATCH after this returns and counts every emitted
    /// pair toward COUNT first, like `hashtableScanCallback` does.
    pub fn scan_page(&self, cursor: usize) -> Option<ScanPage> {
        let table = self.table_ptr()?;
        // SAFETY: a live table, unmutated for the call.
        unsafe {
            struct Ctx {
                out: Vec<(Vec<u8>, Vec<u8>)>,
            }
            fn cb(privdata: *mut c_void, entry: *mut c_void) {
                // SAFETY: privdata is the live Ctx; entry is a live hash entry.
                unsafe {
                    let ctx = &mut *(privdata as *mut Ctx);
                    let e = entry as *const Entry;
                    ctx.out.push((
                        ent::entry_get_field_bytes(e).to_vec(),
                        ent::entry_get_value_bytes(e).to_vec(),
                    ));
                }
            }
            let mut ctx = Ctx { out: Vec::new() };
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
