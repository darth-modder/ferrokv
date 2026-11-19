//! The set type (`OBJ_SET`) in the keyspace, with its three encodings: an intset of
//! integers, a listpack of members and a hashtable of SDS members (ADR-0009 pattern,
//! mirroring `hash.rs`).
//!
//! * The value pointer of an intset-encoded set is the intset block itself; that of a
//!   listpack-encoded set is the listpack block; that of a hashtable-encoded set is the
//!   `Hashtable` header (with an 8-byte metadata slot that counts the members' bytes).
//!   None has a wrapper. Sets never track expiry, so there is no volatile set and no
//!   `vidx`: a set is never in the DB volatile index.
//! * Read commands use [`SetRef`], which only reads; write commands use [`SetWrite`],
//!   which can only be obtained through [`Db::write_object`]'s snapshot rule (clone a
//!   small unvisited set into a new entry, record a large one under its SNAP_CLAIM
//!   before the first write) — the same rule as hashes.
//! * The hashtable entries are bare SDS strings (like C's `setHashtableType`, whose
//!   entries *are* the SDS), not `Entry`s: there are no values and no expiries.
//! * A set never converts back down (like C, except `maybe_convert_to_intset` where C
//!   calls it: SINTERSTORE/SDIFFSTORE/SUNIONSTORE results and SPOP case 3).

use crate::entry::{Encoding, ObjType};
use crate::snapshot_stream::{rdb_compression, rdb_length, rdb_raw_string_dump};
use crate::value::{OwnedObject, ValueOps, register_value_ops};
use crate::{Db, ObjWrite, WrongType};
use encodings::entry as ent;
use encodings::hashtable as ht;
use encodings::intset as ist;
use encodings::listpack as lp;
use std::ffi::c_void;
use std::marker::PhantomData;
use std::ptr::{self, NonNull};
use std::sync::Once;
use std::sync::atomic::{AtomicI64, Ordering};

/// `RDB_TYPE_SET`.
pub const RDB_TYPE_SET: u8 = 2;
/// `RDB_TYPE_SET_INTSET`.
pub const RDB_TYPE_SET_INTSET: u8 = 11;
/// `RDB_TYPE_SET_LISTPACK`.
pub const RDB_TYPE_SET_LISTPACK: u8 = 20;

static SET_MAX_INTSET_ENTRIES: AtomicI64 = AtomicI64::new(512);
static SET_MAX_LISTPACK_ENTRIES: AtomicI64 = AtomicI64::new(128);
static SET_MAX_LISTPACK_VALUE: AtomicI64 = AtomicI64::new(64);

/// `server.set_max_intset_entries`.
pub fn set_max_intset_entries(n: i64) {
    SET_MAX_INTSET_ENTRIES.store(n, Ordering::Relaxed);
}
pub fn max_intset_entries() -> usize {
    // P1-3a fix2: tests retune the thresholds per-thread (see `Thresholds`
    // below) instead of mutating the process globals, so tests that run
    // concurrently in one `cargo test` process can never observe each other's
    // values. The override costs nothing in production (compiled out).
    #[cfg(test)]
    if let Some((intset, _, _)) = TEST_THRESHOLDS.with(|c| c.get()) {
        return intset;
    }
    SET_MAX_INTSET_ENTRIES.load(Ordering::Relaxed).max(0) as usize
}
/// `server.set_max_listpack_entries`.
pub fn set_max_listpack_entries(n: i64) {
    SET_MAX_LISTPACK_ENTRIES.store(n, Ordering::Relaxed);
}
pub fn max_listpack_entries() -> usize {
    #[cfg(test)]
    if let Some((_, entries, _)) = TEST_THRESHOLDS.with(|c| c.get()) {
        return entries;
    }
    SET_MAX_LISTPACK_ENTRIES.load(Ordering::Relaxed).max(0) as usize
}
/// `server.set_max_listpack_value`.
pub fn set_max_listpack_value(n: i64) {
    SET_MAX_LISTPACK_VALUE.store(n, Ordering::Relaxed);
}
pub fn max_listpack_value() -> usize {
    #[cfg(test)]
    if let Some((_, _, value)) = TEST_THRESHOLDS.with(|c| c.get()) {
        return value;
    }
    SET_MAX_LISTPACK_VALUE.load(Ordering::Relaxed).max(0) as usize
}

#[cfg(test)]
thread_local! {
    // Per-test set thresholds: a thread-local override read by the `max_*`
    // getters above (test builds only). `Thresholds::set` installs it instead
    // of touching the process globals, so no test can race another.
    static TEST_THRESHOLDS: std::cell::Cell<Option<(usize, usize, usize)>> =
        const { std::cell::Cell::new(None) };
}

// port of valkey-9.1.2 t_set.c:intsetMaxEntries
/// The intset entry cap: `set_max_intset_entries`, limited to 1 GiB like C.
fn intset_max_entries() -> usize {
    max_intset_entries().min(1 << 30)
}

// ---------------------------------------------------------------------------------------
// The collection table type (port of valkey-9.1.2 server.c:setHashtableType)
// ---------------------------------------------------------------------------------------

fn set_entry_get_key(entry: *const c_void) -> *const c_void {
    // The entry *is* the SDS (C's `setHashtableType` has no `entryGetKey`:
    // entries are SDS strings directly).
    entry
}

fn set_hash(key: *const c_void) -> u64 {
    // SAFETY: lookup and entry keys are both bare SDS from `sds_newlen_tmp` or
    // table entries (set layer contract); an SDS carries its length.
    unsafe {
        let s = key as *const u8;
        ht::hashtable_gen_hash_function(std::slice::from_raw_parts(s, ent::sds_len(s)))
    }
}

fn set_key_compare(a: *const c_void, b: *const c_void) -> i32 {
    // Port of `hashtableSdsKeyCompare`: 0 when equal, nonzero otherwise.
    // SAFETY: as in `set_hash`.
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

fn set_entry_destructor(entry: *mut c_void) {
    // SAFETY: the table owns this live bare SDS (vtable contract).
    unsafe { ent::sds_free_tmp(entry as *mut u8) };
}

/// Step 1d: the pin's initial byte count (`hashtable_mem_usage + entries`).
fn set_snapshot_alloc_bytes(ht: *const ht::Hashtable) -> usize {
    // SAFETY: the table is live during adopt (the caller owns it).
    unsafe { ht::hashtable_mem_usage(ht) + entries_bytes(ht as *mut ht::Hashtable) as usize }
}

/// ADR-0010 (c) §2.2/§2.6: the frozen clone head captured at attach. Sets
/// carry no per-member expiry, so the type is `SET` and `with_expiry` is false.
///
/// # Safety
/// `ht` is a live hashtable set.
pub(crate) unsafe fn clone_head(ht: *mut ht::Hashtable) -> ht::view::CloneHead {
    // SAFETY: by the contract; only reads the size.
    unsafe {
        ht::view::CloneHead {
            type_byte: RDB_TYPE_SET,
            len: ht::hashtable_size(ht as *const ht::Hashtable),
            with_expiry: false,
        }
    }
}

/// Step 1d: per-member accounted bytes (`sds_alloc`), matching the members
/// counter.
fn set_snapshot_entry_usage(entry: *const c_void) -> usize {
    // SAFETY: the table owns this live bare SDS (vtable contract).
    unsafe { ent::sds_alloc(entry as *const u8) }
}

/// The metadata slot: the O(1) members-bytes counter. Stays 4 bytes.
#[repr(C)]
struct SetMeta {
    /// Total `sds_alloc` of every live member (saturates at u32::MAX).
    bytes: u32,
}

/// Plus-one-free: zeroed metadata (fresh tables) means an empty counter.
const _: () = assert!(std::mem::size_of::<SetMeta>() == 4);

static mut SET_TYPE: ht::HashtableType = ht::HashtableType {
    entry_get_key: Some(set_entry_get_key),
    hash_function: Some(set_hash),
    key_compare: Some(set_key_compare),
    validate_entry: None,
    entry_destructor: Some(set_entry_destructor),
    entry_prefetch_value: None,
    resize_allowed: None,
    rehashing_started: None,
    rehashing_completed: None,
    track_mem_usage: None,
    get_metadata_size: Some(set_metadata_size),
    instant_rehashing: false,
    snapshot_item_len: Some(ht::view::set_snapshot_item_len),
    snapshot_copy_range: Some(ht::view::set_snapshot_copy_range),
    snapshot_alloc_bytes: Some(set_snapshot_alloc_bytes),
    snapshot_entry_usage: Some(set_snapshot_entry_usage),
};

/// The table type for set values (no `validateEntry`, like C's `setHashtableType`).
///
/// # Safety
/// The returned pointer is a process-global vtable valid forever.
unsafe fn set_table_type() -> *mut ht::HashtableType {
    // Fully initialized at declaration (L6); no `Once` overwrite needed.
    ptr::addr_of_mut!(SET_TYPE)
}

fn set_metadata_size() -> usize {
    size_of::<SetMeta>()
}

// SAFETY: `ht` is a live set table whose metadata is a `SetMeta`.
unsafe fn meta(ht: *mut ht::Hashtable) -> *mut SetMeta {
    unsafe { ht::hashtable_metadata(ht) as *mut SetMeta }
}

/// An owned bare-SDS member for table insertion (like C's `sdsnewlen`).
///
/// # Safety
/// The caller stores the result in a set table (which then owns it) or frees it.
unsafe fn sds_owned(member: &[u8]) -> *mut u8 {
    ent::sds_newlen_tmp(member)
}

/// A transient bare-sds lookup key: the table callbacks see SDS on both sides,
/// exactly like C (where callers pass an `sds` member).
struct TmpKey(*mut u8);
fn tmp_key(member: &[u8]) -> TmpKey {
    TmpKey(ent::sds_newlen_tmp(member))
}
impl Drop for TmpKey {
    fn drop(&mut self) {
        // SAFETY: the key is a live bare SDS owned by us, stored nowhere.
        unsafe { ent::sds_free_tmp(self.0) };
    }
}
impl TmpKey {
    fn as_ptr(&self) -> *mut c_void {
        self.0 as *mut c_void
    }
}

// The members-bytes counter: total `sds_alloc` of every live member
// (saturates at u32::MAX, like the hash entries counter).
unsafe fn entries_bytes(ht: *mut ht::Hashtable) -> u64 {
    // SAFETY: `ht` is a live set table whose metadata is a `SetMeta`.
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
// Sets the members-bytes counter (fresh tables built by copy/load).
//
// # Safety
// `ht` is a live set table owned by the caller.
unsafe fn entries_bytes_set(ht: *mut ht::Hashtable, total: u64) {
    // SAFETY: by the contract.
    unsafe {
        (*meta(ht)).bytes = total.min(u64::from(u32::MAX)) as u32;
    }
}

// ---------------------------------------------------------------------------------------
// ValueOps
// ---------------------------------------------------------------------------------------

struct SetIntsetOps;
struct SetListpackOps;
struct SetHashtableOps;
static SET_INTSET_OPS: SetIntsetOps = SetIntsetOps;
static SET_LISTPACK_OPS: SetListpackOps = SetListpackOps;
static SET_HASHTABLE_OPS: SetHashtableOps = SetHashtableOps;

static REGISTER: Once = Once::new();

/// Registers the set encodings with the value registry. Called when a [`Db`] is created.
pub(crate) fn ensure_registered() {
    REGISTER.call_once(|| {
        register_value_ops(ObjType::Set, Encoding::Intset, &SET_INTSET_OPS);
        register_value_ops(ObjType::Set, Encoding::Listpack, &SET_LISTPACK_OPS);
        register_value_ops(ObjType::Set, Encoding::Hashtable, &SET_HASHTABLE_OPS);
    });
}

// port of valkey-9.1.2 object.c:freeSetObject (intset/listpack arms)
unsafe fn free_set_table(ht: *mut ht::Hashtable) {
    // SAFETY: `ht` is a live table owned by the caller (null is a no-op); the
    // entry destructor frees every bare-SDS member.
    unsafe {
        if ht.is_null() {
            return;
        }
        ht::hashtable_release(ht);
    }
}

// SAFETY: an intset is a plain byte block: `clone_value` copies it (`intsetDup`),
// `free` releases it, `alloc_bytes` is the usable size, `rdb_save` writes the blob
// verbatim (RDB_TYPE_SET_INTSET). The block owns no shared state.
unsafe impl ValueOps for SetIntsetOps {
    unsafe fn clone_value(&self, value: NonNull<u8>) -> NonNull<u8> {
        // SAFETY: `value` is a live intset (trait contract); the dup only reads it.
        let copy = unsafe { ist::is_dup(value.as_ptr()) };
        NonNull::new(copy)
            .unwrap_or_else(|| std::alloc::handle_alloc_error(std::alloc::Layout::new::<u8>()))
    }
    unsafe fn free(&self, value: NonNull<u8>) {
        // SAFETY: `value` is a live intset owned by the caller.
        unsafe { ist::is_free(value.as_ptr()) }
    }
    unsafe fn alloc_bytes(&self, value: NonNull<u8>) -> usize {
        // SAFETY: `value` is a live intset.
        unsafe { ist::is_alloc_bytes(value.as_ptr()) }
    }
    unsafe fn rdb_save(&self, value: NonNull<u8>, out: &mut Vec<u8>) -> u8 {
        // SAFETY: forwarded contract. The file path honours the live
        // `rdbcompression` like C's `rdbSaveObject` (unlike DUMP there is no
        // per-call flag, so the live setting is read here).
        unsafe { self.rdb_dump(value, out, rdb_compression()) }
    }
    unsafe fn rdb_dump(&self, value: NonNull<u8>, out: &mut Vec<u8>, compress: bool) -> u8 {
        // port of valkey-9.1.2 rdb.c:rdbSaveObject (OBJ_SET, intset): the
        // block is one raw string, compressed like any other when DUMP asks
        // (`rdbSaveRawString` with `rdbcompression`, rdb.c:933-941).
        // SAFETY: `value` is a live intset that nothing mutates during the call.
        let bytes = unsafe { ist::is_as_slice(value.as_ptr()) };
        crate::snapshot_stream::rdb_raw_string_dump(out, bytes, compress);
        RDB_TYPE_SET_INTSET
    }
}

// SAFETY: a listpack is a plain byte block (see `HashpackOps` in hash.rs).
unsafe impl ValueOps for SetListpackOps {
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
        // SAFETY: forwarded contract (live `rdbcompression`, as above).
        unsafe { self.rdb_dump(value, out, rdb_compression()) }
    }
    unsafe fn rdb_dump(&self, value: NonNull<u8>, out: &mut Vec<u8>, compress: bool) -> u8 {
        // port of valkey-9.1.2 rdb.c:rdbSaveObject (OBJ_SET, listpack): the
        // whole listpack is one raw string, compressed like any other when
        // DUMP asks (`rdbSaveRawString` with `rdbcompression`, rdb.c:933-941).
        // SAFETY: `value` is a live listpack that nothing mutates during the call.
        let bytes = unsafe { lp::lp_as_slice(value.as_ptr()) };
        crate::snapshot_stream::rdb_raw_string_dump(out, bytes, compress);
        RDB_TYPE_SET_LISTPACK
    }
}

// Duplicate a whole set table: fresh table, fresh SDS members. Used by
// `clone_value` (COPY, the frozen-`take_object` copy).
unsafe fn dup_table(ht: *mut ht::Hashtable) -> *mut ht::Hashtable {
    // SAFETY: `ht` is a live set table (caller contract).
    unsafe {
        // port of valkey-9.1.2 t_set.c:setTypeDup (hashtable arm).
        let fresh = ht::hashtable_create(set_table_type());
        if fresh.is_null() {
            std::alloc::handle_alloc_error(std::alloc::Layout::new::<u8>());
        }
        ht::hashtable_expand(fresh, ht::hashtable_size(ht));
        let mut total = 0u64;
        let mut it = ht::HashtableIterator::zeroed();
        let it_p = ptr::addr_of_mut!(it);
        ht::hashtable_init_iterator(it_p, ht, 0);
        let mut e: *const c_void = ptr::null();
        while ht::hashtable_next(it_p, Some(&mut e)) {
            let bytes = std::slice::from_raw_parts(e as *const u8, ent::sds_len(e as *const u8));
            let copy = sds_owned(bytes);
            // FUNNEL (ADR-0010 (c) step 1a M4): fresh-table exception — `fresh`
            // is a clone-local table, unattached (view == 0); see
            // `hashtable_add` docs.
            #[allow(clippy::disallowed_methods)]
            if !ht::hashtable_add(fresh, copy as *mut c_void) {
                ent::sds_free_tmp(copy);
                ht::hashtable_cleanup_iterator(it_p);
                free_set_table(fresh);
                std::alloc::handle_alloc_error(std::alloc::Layout::new::<u8>());
            }
            total += ent::sds_alloc(copy) as u64;
        }
        ht::hashtable_cleanup_iterator(it_p);
        entries_bytes_set(fresh, total);
        fresh
    }
}

// SAFETY: the table header is behind the value pointer; every op routes through
// the table API, members are freed by the type destructor, and `alloc_bytes` is
// the O(1) table-usage-plus-members counter. The object is `Send`.
unsafe impl ValueOps for SetHashtableOps {
    unsafe fn clone_value(&self, value: NonNull<u8>) -> NonNull<u8> {
        // SAFETY: `value` is a live set table (trait contract); the dup only reads it.
        let fresh = unsafe { dup_table(value.as_ptr() as *mut ht::Hashtable) };
        NonNull::new(fresh as *mut u8).expect("fresh set table is non-null")
    }
    unsafe fn free(&self, value: NonNull<u8>) {
        // SAFETY: `value` is a live table owned by the caller.
        unsafe { free_set_table(value.as_ptr() as *mut ht::Hashtable) }
    }
    unsafe fn alloc_bytes(&self, value: NonNull<u8>) -> usize {
        // SAFETY: `value` is a live table.
        // port of valkey-9.1.2 object.c:objectComputeSize (OBJ_SET,
        // hashtable): the table usage plus the members counter.
        unsafe {
            let ht = value.as_ptr() as *mut ht::Hashtable;
            ht::hashtable_mem_usage(ht) + entries_bytes(ht) as usize
        }
    }
    unsafe fn rdb_save(&self, value: NonNull<u8>, out: &mut Vec<u8>) -> u8 {
        // SAFETY: forwarded contract (live `rdbcompression`, as above).
        unsafe { self.rdb_dump(value, out, rdb_compression()) }
    }
    unsafe fn rdb_dump(&self, value: NonNull<u8>, out: &mut Vec<u8>, compress: bool) -> u8 {
        // port of valkey-9.1.2 rdb.c:rdbSaveObject (OBJ_SET, hashtable):
        // length, then every member through `rdbSaveRawString`.
        // SAFETY: `value` is a live table no thread mutates during the call
        // (same freeze/claim contract as the hash table walk in hash.rs).
        unsafe {
            let ht = value.as_ptr() as *mut ht::Hashtable;
            rdb_length(out, ht::hashtable_size(ht));
            let mut it = ht::HashtableIterator::zeroed();
            let it_p = ptr::addr_of_mut!(it);
            ht::hashtable_init_iterator(it_p, ht, 0);
            let mut e: *const c_void = ptr::null();
            while ht::hashtable_next(it_p, Some(&mut e)) {
                let bytes =
                    std::slice::from_raw_parts(e as *const u8, ent::sds_len(e as *const u8));
                rdb_raw_string_dump(out, bytes, compress);
            }
            ht::hashtable_cleanup_iterator(it_p);
        }
        RDB_TYPE_SET
    }
}

// ---------------------------------------------------------------------------------------
// Read access
// ---------------------------------------------------------------------------------------

/// One set member: a string, or an integer for the intset/listpack-integer slots
/// (like C's `setTypeNext`, which reports the storage kind).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Member<'a> {
    Str(&'a [u8]),
    Int(i64),
}

impl<'a> Member<'a> {
    /// The member bytes (integers as decimal text, like C's `setTypeNextObject`).
    pub fn bytes(&self) -> Vec<u8> {
        match self {
            Member::Str(s) => s.to_vec(),
            Member::Int(n) => n.to_string().into_bytes(),
        }
    }
}

/// A read view of a set. Only reads: every pointer comes from a live table or
/// block that outlives the view.
pub struct SetRef<'a> {
    repr: Repr<'a>,
}

enum Repr<'a> {
    Listpack(NonNull<u8>, PhantomData<&'a ()>),
    Intset(NonNull<u8>, PhantomData<&'a ()>),
    Hashtable(NonNull<u8>, PhantomData<&'a ()>),
}

impl<'a> SetRef<'a> {
    /// # Safety
    /// `ptr` is the live value pointer of a set of encoding `enc`, valid and
    /// unmutated for `'a`.
    pub(crate) unsafe fn new(enc: Encoding, ptr: NonNull<u8>) -> Self {
        let repr = match enc {
            Encoding::Listpack => Repr::Listpack(ptr, PhantomData),
            Encoding::Intset => Repr::Intset(ptr, PhantomData),
            Encoding::Hashtable => Repr::Hashtable(ptr, PhantomData),
            other => panic!("a set cannot have the {other:?} encoding"),
        };
        Self { repr }
    }

    pub fn encoding(&self) -> Encoding {
        match self.repr {
            Repr::Listpack(..) => Encoding::Listpack,
            Repr::Intset(..) => Encoding::Intset,
            Repr::Hashtable(..) => Encoding::Hashtable,
        }
    }

    /// The raw listpack of a listpack-encoded set, for the server's listpack
    /// sampling/popping helpers. `None` for other encodings.
    pub fn table_listpack(&self) -> Option<*mut u8> {
        match self.repr {
            Repr::Listpack(p, _) => Some(p.as_ptr()),
            _ => None,
        }
    }

    /// The raw intset of an intset-encoded set. `None` for other encodings.
    pub fn table_intset(&self) -> Option<*mut u8> {
        match self.repr {
            Repr::Intset(p, _) => Some(p.as_ptr()),
            _ => None,
        }
    }

    /// The raw table of a hashtable-encoded set, for the SSCAN cursor loop
    /// (the server crate drives scans through [`SetRef::scan_page`]).
    /// `None` for others. Crate-internal in step 1a (ADR-0010 (c) H1): a
    /// public `*mut Hashtable` would let downstream code forge a
    /// `TableMut::mint(ht, &mut ())` witness around the funnel.
    pub(crate) fn table_ptr(&self) -> Option<*mut ht::Hashtable> {
        match self.repr {
            Repr::Hashtable(p, _) => Some(p.as_ptr() as *mut ht::Hashtable),
            _ => None,
        }
    }

    // port of valkey-9.1.2 t_set.c:setTypeSize
    pub fn len(&self) -> usize {
        match self.repr {
            // SAFETY: a live listpack.
            Repr::Listpack(p, _) => unsafe { lp::lp_length(p.as_ptr()) },
            // SAFETY: a live intset.
            Repr::Intset(p, _) => unsafe { ist::is_len(p.as_ptr()) as usize },
            // SAFETY: a live table.
            Repr::Hashtable(p, _) => unsafe {
                ht::hashtable_size(p.as_ptr() as *mut ht::Hashtable)
            },
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// O(1) bytes held by the set: the block, or table usage plus the members
    /// counter.
    pub fn alloc_bytes(&self) -> usize {
        match self.repr {
            // SAFETY: a live listpack.
            Repr::Listpack(p, _) => unsafe { lp::lp_alloc_bytes(p.as_ptr()) },
            // SAFETY: a live intset.
            Repr::Intset(p, _) => unsafe { ist::is_alloc_bytes(p.as_ptr()) },
            // SAFETY: a live table.
            Repr::Hashtable(p, _) => unsafe {
                let ht = p.as_ptr() as *mut ht::Hashtable;
                ht::hashtable_mem_usage(ht) + entries_bytes(ht) as usize
            },
        }
    }

    // port of valkey-9.1.2 t_set.c:setTypeIsMemberAux
    /// Whether `member` is in the set.
    pub fn contains(&self, member: &[u8]) -> bool {
        match self.repr {
            Repr::Listpack(p, _) => {
                // SAFETY: a live listpack; every pointer comes from lp_first/find.
                unsafe {
                    let zl = p.as_ptr();
                    let first = lp::lp_first(zl);
                    !first.is_null() && !lp::lp_find(zl, first, member, 0).is_null()
                }
            }
            Repr::Intset(p, _) => {
                // SAFETY: a live intset.
                unsafe { lp::string2ll(member).is_some_and(|v| ist::is_find(p.as_ptr(), v)) }
            }
            Repr::Hashtable(p, _) => {
                // SAFETY: a live table; the temp key lives for the probe.
                unsafe {
                    let ht = p.as_ptr() as *mut ht::Hashtable;
                    let key = tmp_key(member);
                    ht::hashtable_find(ht, key.as_ptr(), None)
                }
            }
        }
    }

    // port of valkey-9.1.2 t_set.c:setTypeIsMemberAux (the `llval` arm: an
    // integer is looked up directly in an intset, as decimal text elsewhere).
    /// Whether the integer `v` is in the set.
    pub fn contains_int(&self, v: i64) -> bool {
        match self.repr {
            // SAFETY: a live intset.
            Repr::Intset(p, _) => unsafe { ist::is_find(p.as_ptr(), v) },
            _ => self.contains(v.to_string().as_bytes()),
        }
    }

    /// Every member in storage order (intset ascending, listpack insertion,
    /// hashtable bucket order, like C's iterators).
    pub fn for_each(&self, mut f: impl FnMut(Member<'_>)) {
        match self.repr {
            Repr::Listpack(p, _) => {
                // SAFETY: a live listpack; pointers come from lp_first/next.
                unsafe {
                    let zl = p.as_ptr();
                    let mut q = lp::lp_first(zl);
                    while !q.is_null() {
                        f(match lp::lp_value(q) {
                            lp::Value::Str(s) => Member::Str(s),
                            lp::Value::Int(n) => Member::Int(n),
                        });
                        q = lp::lp_next(zl, q);
                    }
                }
            }
            Repr::Intset(p, _) => {
                // SAFETY: a live intset.
                unsafe {
                    let is = p.as_ptr();
                    let mut i = 0u32;
                    let mut v = 0i64;
                    while ist::is_get(is, i, &mut v) != 0 {
                        f(Member::Int(v));
                        i += 1;
                    }
                }
            }
            Repr::Hashtable(p, _) => {
                // SAFETY: a live table; the heap iterator only reads.
                unsafe {
                    let ht = p.as_ptr() as *mut ht::Hashtable;
                    let mut it = ht::HashtableIterator::zeroed();
                    let it_p = ptr::addr_of_mut!(it);
                    ht::hashtable_init_iterator(it_p, ht, 0);
                    let mut e: *const c_void = ptr::null();
                    while ht::hashtable_next(it_p, Some(&mut e)) {
                        let bytes = std::slice::from_raw_parts(
                            e as *const u8,
                            ent::sds_len(e as *const u8),
                        );
                        f(Member::Str(bytes));
                    }
                    ht::hashtable_cleanup_iterator(it_p);
                }
            }
        }
    }

    /// Every member as owned bytes (integers as decimal text).
    pub fn members(&self) -> Vec<Vec<u8>> {
        let mut out = Vec::with_capacity(self.len());
        self.for_each(|m| out.push(m.bytes()));
        out
    }

    // port of valkey-9.1.2 t_set.c:setTypeRandomElement
    /// A fair random member, or `None` on an empty set.
    pub fn random_item(&self) -> Option<Member<'_>> {
        match self.repr {
            Repr::Listpack(p, _) => {
                // SAFETY: a live non-empty listpack.
                unsafe {
                    let zl = p.as_ptr();
                    if lp::lp_length(zl) == 0 {
                        return None;
                    }
                    let r = ht::hashtable_random_u32() as usize % lp::lp_length(zl);
                    let q = lp::lp_seek(zl, r as i64);
                    if q.is_null() {
                        return None;
                    }
                    Some(match lp::lp_value(q) {
                        lp::Value::Str(s) => Member::Str(s),
                        lp::Value::Int(n) => Member::Int(n),
                    })
                }
            }
            Repr::Intset(p, _) => {
                // SAFETY: a live intset.
                unsafe {
                    let is = p.as_ptr();
                    if ist::is_len(is) == 0 {
                        return None;
                    }
                    Some(Member::Int(ist::is_random(is)))
                }
            }
            Repr::Hashtable(p, _) => {
                // SAFETY: a live table, unmutated for the call.
                unsafe {
                    let ht = p.as_ptr() as *mut ht::Hashtable;
                    let mut found: *const c_void = ptr::null();
                    if !ht::hashtable_fair_random_entry(ht, &mut found) {
                        return None;
                    }
                    let bytes = std::slice::from_raw_parts(
                        found as *const u8,
                        ent::sds_len(found as *const u8),
                    );
                    Some(Member::Str(bytes))
                }
            }
        }
    }

    /// `count` random members with replacement from a listpack set
    /// (`lpRandomEntries`). `None` for other encodings. Callers pass
    /// chunked counts (at most SRANDMEMBER_RANDOM_SAMPLE_LIMIT) so the
    /// auxiliary picks buffer inside stays bounded (M-E).
    pub fn random_entries_repeat(&self, count: usize) -> Option<Vec<Member<'_>>> {
        let zl = self.table_listpack()?;
        // SAFETY: a live non-empty listpack; draws use the shared sampling RNG
        // (exact streams are not comparable with C, only the sampling
        // properties are). `lpNextRandom`-style draws divide by `RAND_MAX`, so
        // the draw is masked to C `rand()`'s range first.
        unsafe {
            let mut items = vec![lp::ListpackEntry::default(); count];
            lp::lp_random_entries(zl, count as u32, &mut items, &mut || {
                ht::hashtable_random_u32()
            });
            Some(
                items
                    .iter()
                    .map(|e| {
                        if e.sval.is_null() {
                            Member::Int(e.lval)
                        } else {
                            Member::Str(std::slice::from_raw_parts(e.sval, e.slen as usize))
                        }
                    })
                    .collect(),
            )
        }
    }

    /// One `hashtable_scan` page: the next cursor and every member of this
    /// page (copies). `None` for intset/listpack sets (the caller replies with
    /// the whole set).
    pub fn scan_page(&self, cursor: usize) -> Option<ScanPage> {
        let table = self.table_ptr()?;
        // SAFETY: a live table, unmutated for the call.
        unsafe {
            struct Ctx {
                out: Vec<Vec<u8>>,
            }
            fn cb(privdata: *mut c_void, entry: *const c_void) {
                // SAFETY: privdata is the live Ctx; entry is a live bare SDS.
                unsafe {
                    let ctx = &mut *(privdata as *mut Ctx);
                    let e = entry as *const u8;
                    ctx.out
                        .push(std::slice::from_raw_parts(e, ent::sds_len(e)).to_vec());
                }
            }
            let mut ctx = Ctx { out: Vec::new() };
            let next = ht::hashtable_scan(table, cursor, cb, &mut ctx as *mut Ctx as *mut c_void);
            Some((next as u64, ctx.out))
        }
    }

    // port of valkey-9.1.2 object.c:objectComputeSize
    /// The size `objectComputeSize` gives for a set whose object header
    /// (`zmalloc_size(o)`) is `base`, as Valkey would report it: the block at
    /// its size class, or, for a hashtable, `hashtableMemUsage` plus the
    /// sampled average of `sdsAllocSize` over `sample_size` members times the
    /// member count.
    pub fn memory_usage(&self, base: usize, sample_size: usize) -> usize {
        match self.repr {
            // SAFETY: live blocks.
            Repr::Listpack(p, _) => base + crate::size_class(unsafe { lp::lp_bytes(p.as_ptr()) }),
            Repr::Intset(p, _) => base + crate::size_class(unsafe { ist::is_blob_len(p.as_ptr()) }),
            Repr::Hashtable(p, _) => {
                // SAFETY: a live table; the heap iterator only reads.
                unsafe {
                    let ht = p.as_ptr() as *mut ht::Hashtable;
                    let mut asize = base + ht::hashtable_mem_usage(ht);
                    let (mut elesize, mut samples) = (0usize, 0usize);
                    let mut it = ht::HashtableIterator::zeroed();
                    let it_p = ptr::addr_of_mut!(it);
                    ht::hashtable_init_iterator(it_p, ht, 0);
                    let mut e: *const c_void = ptr::null();
                    while ht::hashtable_next(it_p, Some(&mut e)) && samples < sample_size {
                        elesize += ent::sds_alloc(e as *const u8);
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

/// One SSCAN page: the next cursor plus the emitted members.
pub type ScanPage = (u64, Vec<Vec<u8>>);

/// An owned set member with its storage kind (for multi-key commands, which
/// load their inputs before computing: kinds drive the result encodings, like
/// C's `setTypeNext` str/int split).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SetItem {
    Str(Vec<u8>),
    Int(i64),
}

impl SetItem {
    /// The member bytes (integers as decimal text, like C's `setTypeNextObject`).
    pub fn bytes(&self) -> Vec<u8> {
        match self {
            SetItem::Str(s) => s.clone(),
            SetItem::Int(n) => n.to_string().into_bytes(),
        }
    }

    pub fn is_int(&self) -> bool {
        matches!(self, SetItem::Int(_))
    }
}

impl<'a> From<Member<'a>> for SetItem {
    fn from(m: Member<'a>) -> Self {
        match m {
            Member::Str(s) => SetItem::Str(s.to_vec()),
            Member::Int(n) => SetItem::Int(n),
        }
    }
}

/// One loaded input of a multi-key set command: the encoding plus every member
/// in storage order with its kind (mirrors C iterating `sets[]`).
pub struct LoadedSet {
    pub encoding: Encoding,
    pub items: Vec<SetItem>,
}

impl<'a> SetRef<'a> {
    /// Loads the whole set (for SINTER/SUNION/SDIFF/SRANDMEMBER inputs).
    pub fn loaded(&self) -> LoadedSet {
        let mut items = Vec::with_capacity(self.len());
        self.for_each(|m| items.push(SetItem::from(m)));
        #[cfg(any(test, feature = "test-hooks"))]
        SET_LOADED_MEMBERS.with(|c| c.set(c.get() + items.len() as u64));
        LoadedSet {
            encoding: self.encoding(),
            items,
        }
    }
}

// Step counter for the SRANDMEMBER O(n) gate: every member materialised by
// SetRef::loaded (one owned copy, one heap allocation for `Str` members).
// The fixed SRANDMEMBER cases 1 and 4 never call `loaded`, so a
// `SRANDMEMBER key -1` on a 100k-member set leaves this at zero; the old
// code added 100k. Thread-local so parallel tests that call `loaded`
// (SINTER/SUNION/...) on other threads never move this test's counter.
// Test-only (also on with `test-hooks` so the server crate's unit tests
// can read it).
#[cfg(any(test, feature = "test-hooks"))]
thread_local! {
    pub static SET_LOADED_MEMBERS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

// ---------------------------------------------------------------------------------------
// Write access
// ---------------------------------------------------------------------------------------

/// A write handle on a set, with the snapshot rule applied (only obtainable
/// through [`Db::write_object`] / [`Db::set_write`]).
pub struct SetWrite<'a> {
    w: ObjWrite<'a>,
}

impl<'a> SetWrite<'a> {
    pub(crate) fn new(w: ObjWrite<'a>) -> Self {
        debug_assert_eq!(w.ty(), ObjType::Set);
        Self { w }
    }

    /// A read view of the set.
    pub fn as_ref(&self) -> SetRef<'_> {
        // SAFETY: the write handle owns the entry for its lifetime, `&self` excludes mutation
        // for the view's.
        unsafe { SetRef::new(self.w.enc(), self.w.value()) }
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

    pub fn contains(&self, member: &[u8]) -> bool {
        self.as_ref().contains(member)
    }

    pub fn contains_int(&self, v: i64) -> bool {
        self.as_ref().contains_int(v)
    }

    fn lp(&self) -> *mut u8 {
        debug_assert_eq!(self.w.enc(), Encoding::Listpack);
        self.w.value().as_ptr()
    }

    fn set_lp(&mut self, new: *mut u8) {
        let Some(new) = NonNull::new(new) else {
            std::alloc::handle_alloc_error(std::alloc::Layout::new::<u8>());
        };
        if new != self.w.value() {
            self.w.set_value(new);
        }
    }

    fn is(&self) -> *mut u8 {
        debug_assert_eq!(self.w.enc(), Encoding::Intset);
        self.w.value().as_ptr()
    }

    fn set_is(&mut self, new: *mut u8) {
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
    /// set. The witness borrows the write handle, so no `Db` call can run while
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

    /// Pauses the table's auto-shrink across a multi-delete loop (no-op for
    /// other encodings). The caller resumes it unless the key was emptied.
    pub fn pause_auto_shrink(&mut self) {
        if self.w.enc() == Encoding::Hashtable {
            self.w.assert_writable();
            // SAFETY: the write handle owns a live table for the call.
            unsafe { ht::hashtable_pause_auto_shrink(self.ht()) };
        }
    }

    /// Resumes the table's auto-shrink (no-op for other encodings).
    pub fn resume_auto_shrink(&mut self) {
        if self.w.enc() == Encoding::Hashtable {
            self.w.assert_writable();
            // SAFETY: the write handle owns a live table for the call.
            unsafe { ht::hashtable_resume_auto_shrink(self.ht()) };
        }
    }

    // port of valkey-9.1.2 util.c:sdigits10
    /// Decimal width of `v`, including the minus sign.
    fn sdigits10(v: i64) -> usize {
        if v < 0 {
            let uv = if v == i64::MIN {
                i64::MAX as u64 + 1
            } else {
                (-v) as u64
            };
            digits10(uv) + 1
        } else {
            digits10(v as u64)
        }
    }

    // port of valkey-9.1.2 t_set.c:setTypeConvertAndExpand
    /// Converts the set to `enc` (hashtable or listpack), presizing for `cap`
    /// members. The source members keep their values (integers stay integers
    /// in a listpack, become decimal text in a table).
    pub fn convert(&mut self, enc: Encoding, cap: usize) {
        let from = self.w.enc();
        if from == enc {
            return;
        }
        assert!(matches!(enc, Encoding::Hashtable | Encoding::Listpack));
        self.w.assert_writable();
        match enc {
            Encoding::Hashtable => {
                // SAFETY: the handle owns a live set of the source encoding;
                // the fresh table takes over fresh SDS copies.
                let (table, total) = unsafe {
                    let table = ht::hashtable_create(set_table_type());
                    if table.is_null() {
                        std::alloc::handle_alloc_error(std::alloc::Layout::new::<u8>());
                    }
                    ht::hashtable_expand(table, cap);
                    let mut total = 0u64;
                    let mut ok = true;
                    self.as_ref().for_each(|m| {
                        if !ok {
                            return;
                        }
                        let owned = sds_owned(&m.bytes());
                        // FUNNEL (ADR-0010 (c) step 1a M4): fresh-table
                        // exception — `table` is a convert-local table,
                        // unattached (view == 0); see `hashtable_add` docs.
                        #[allow(clippy::disallowed_methods)]
                        if !ht::hashtable_add(table, owned as *mut c_void) {
                            ent::sds_free_tmp(owned);
                            ok = false;
                            return;
                        }
                        total += ent::sds_alloc(owned) as u64;
                    });
                    if !ok {
                        free_set_table(table);
                        std::alloc::handle_alloc_error(std::alloc::Layout::new::<u8>());
                    }
                    entries_bytes_set(table, total);
                    (table, total)
                };
                let _ = total;
                // SAFETY: `table` is a fresh set table owned by us; `convert`
                // frees the old object through its ops.
                unsafe {
                    self.w.convert(
                        Encoding::Hashtable,
                        NonNull::new(table as *mut u8).expect("fresh table is non-null"),
                    );
                }
            }
            Encoding::Listpack => {
                // port of valkey-9.1.2 t_set.c:setTypeConvertAndExpand
                // (listpack arm): `estcap` is two bytes per member, or the
                // repeated-integer estimate when converting from an intset.
                let estcap = if from == Encoding::Intset && !self.is_empty() {
                    // SAFETY: a live intset.
                    unsafe {
                        let (lo, hi) = (ist::is_min(self.is()), ist::is_max(self.is()));
                        let rep = cap as u64;
                        lp::lp_estimate_bytes_repeated_integer(hi, rep)
                            .max(lp::lp_estimate_bytes_repeated_integer(lo, rep))
                    }
                } else {
                    cap * 2
                };
                let mut lp = lp::lp_new(estcap);
                if lp.is_null() {
                    std::alloc::handle_alloc_error(std::alloc::Layout::new::<u8>());
                }
                // SAFETY: fresh listpack; appends only read the source.
                unsafe {
                    let mut ok = true;
                    self.as_ref().for_each(|m| {
                        if !ok {
                            return;
                        }
                        lp = match m {
                            Member::Str(s) => lp::lp_append(lp, s),
                            Member::Int(n) => lp::lp_append_integer(lp, n),
                        };
                        if lp.is_null() {
                            ok = false;
                        }
                    });
                    if !ok {
                        std::alloc::handle_alloc_error(std::alloc::Layout::new::<u8>());
                    }
                }
                // SAFETY: `lp` is a fresh listpack owned by us; `convert`
                // frees the old object through its ops.
                unsafe {
                    self.w.convert(
                        Encoding::Listpack,
                        NonNull::new(lp).expect("fresh listpack is non-null"),
                    );
                }
            }
            _ => unreachable!("convert target checked above"),
        }
    }

    /// Converts an intset/listpack set to a hashtable, presized for its size.
    pub fn convert_to_hashtable(&mut self) {
        if self.w.enc() != Encoding::Hashtable {
            let len = self.len();
            self.convert(Encoding::Hashtable, len);
        }
    }

    // port of valkey-9.1.2 t_set.c:setTypeMaybeConvert
    /// `setTypeMaybeConvert(set, size_hint)`: converts a listpack/intset set
    /// to a hashtable when the hint exceeds its limit, presizing for `hint`.
    pub fn maybe_convert_for_add(&mut self, hint: usize) {
        if (self.w.enc() == Encoding::Listpack && hint > max_listpack_entries())
            || (self.w.enc() == Encoding::Intset && hint > max_intset_entries())
        {
            self.convert(Encoding::Hashtable, hint);
            // SAFETY: a live table just installed; grow-only presize.
            unsafe { ht::hashtable_expand(self.ht(), hint) };
        }
    }

    // port of valkey-9.1.2 t_set.c:maybeConvertToIntset
    /// Converts an all-integer set to an intset (no-op when it is too large,
    /// like C, which then keeps the encoding).
    pub fn maybe_convert_to_intset(&mut self) {
        if self.w.enc() == Encoding::Intset {
            return;
        }
        if self.len() > intset_max_entries() {
            return;
        }
        self.w.assert_writable();
        // SAFETY: the handle owns a live set; the fresh intset takes over.
        let mut is = ist::is_new();
        if is.is_null() {
            std::alloc::handle_alloc_error(std::alloc::Layout::new::<u8>());
        }
        let mut ok = true;
        self.as_ref().for_each(|m| {
            if !ok {
                return;
            }
            let v = match m {
                Member::Int(n) => n,
                Member::Str(s) => match lp::string2ll(s) {
                    // port of valkey-9.1.2 t_set.c:maybeConvertToIntset
                    // (the `serverAssert(string2ll(...))` arm).
                    Some(n) => n,
                    None => {
                        ok = false;
                        return;
                    }
                },
            };
            // SAFETY: `is` is a live intset owned by us.
            unsafe {
                let mut added = 0u8;
                is = ist::is_add(is, v, &mut added);
                if is.is_null() {
                    ok = false;
                    return;
                }
                assert!(added != 0, "intset rebuilt from unique members");
            }
        });
        if !ok {
            // SAFETY: `is` is a live intset owned by us.
            unsafe { ist::is_free(is) };
            return;
        }
        // SAFETY: `is` is a fresh intset owned by us; `convert` frees the old
        // object through its ops.
        unsafe {
            self.w.convert(
                Encoding::Intset,
                NonNull::new(is).expect("fresh intset is non-null"),
            );
        }
    }

    // port of valkey-9.1.2 t_set.c:setTypeAddAux
    /// Adds `member`. Returns true when it was new.
    pub fn add(&mut self, member: &[u8]) -> bool {
        self.w.assert_writable();
        if self.w.enc() == Encoding::Hashtable {
            // SAFETY: a live table; the temp key lives for the probe.
            // Funnelled probe (ADR-0010 (c) §3.3): `Probe` reports a hit as
            // `*const` with no mint; only a miss yields an insert position.
            return unsafe {
                let ht = self.ht();
                let key = tmp_key(member);
                let mut tm = self.table();
                let probe = ht::hashtable_find_position_for_insert(
                    &mut tm,
                    key.as_ptr(),
                    ht::Intent::Probe,
                );
                // The probe borrow ends here: only owned data flows out.
                let pos = match probe {
                    ht::Target::Vacant(pos) => pos,
                    ht::Target::Present(_) => return false,
                    ht::Target::PresentMut(_) => {
                        unreachable!("Probe intent never mints an EntryMut")
                    }
                };
                let owned = sds_owned(member);
                ht::hashtable_insert_at_position(&mut tm, owned as *mut c_void, &pos);
                entries_bytes_add(ht, ent::sds_alloc(owned) as i64);
                true
            };
        }
        if self.w.enc() == Encoding::Listpack {
            // SAFETY: a live listpack; pointers come from lp_first/find.
            unsafe {
                let mut zl = self.lp();
                let first = lp::lp_first(zl);
                if !first.is_null() && !lp::lp_find(zl, first, member, 0).is_null() {
                    return false;
                }
                if lp::lp_length(zl) < max_listpack_entries()
                    && member.len() <= max_listpack_value()
                    && lp::lp_safe_to_add(zl, member.len())
                {
                    zl = lp::lp_append(zl, member);
                    self.set_lp(zl);
                } else {
                    // port of valkey-9.1.2 t_set.c:setTypeAddAux
                    // (listpack overflow): convert and add.
                    let cap = lp::lp_length(zl) + 1;
                    self.convert(Encoding::Hashtable, cap);
                    let ht = self.ht();
                    let owned = sds_owned(member);
                    // FUNNEL (ADR-0010 (c) step 1a M4): fresh-table exception —
                    // `ht` was installed-fresh by `convert` above under this
                    // exclusive write handle, unattached (view == 0); attach
                    // runs only at snapshot start, outside command execution.
                    // (Bound first: `allow` does not reach into `assert!`.)
                    #[allow(clippy::disallowed_methods)]
                    let added = ht::hashtable_add(ht, owned as *mut c_void);
                    assert!(added);
                    entries_bytes_add(ht, ent::sds_alloc(owned) as i64);
                }
            }
            return true;
        }
        // Intset path.
        if let Some(v) = lp::string2ll(member) {
            // SAFETY: a live intset; `is_add` may move the block.
            unsafe {
                let mut added = 0u8;
                let is = ist::is_add(self.is(), v, &mut added);
                self.set_is(is);
                if added != 0 {
                    self.maybe_convert_intset_full();
                    return true;
                }
            }
            return false;
        }
        // port of valkey-9.1.2 t_set.c:setTypeAddAux (intset, non-integer):
        // convert to a listpack when the whole set fits, else a hashtable.
        let (n, maxelelen, totsize) = unsafe {
            let is = self.is();
            let n = ist::is_len(is) as usize;
            if n == 0 {
                (0, 0, 0)
            } else {
                let (lo, hi) = (ist::is_min(is), ist::is_max(is));
                let maxelelen = Self::sdigits10(hi).max(Self::sdigits10(lo));
                let rep = n as u64;
                let totsize = lp::lp_estimate_bytes_repeated_integer(hi, rep)
                    .max(lp::lp_estimate_bytes_repeated_integer(lo, rep));
                (n, maxelelen, totsize)
            }
        };
        if n < max_listpack_entries()
            && member.len() <= max_listpack_value()
            && maxelelen <= max_listpack_value()
            && unsafe { lp::lp_safe_to_add(std::ptr::null_mut(), totsize + member.len()) }
        {
            self.convert(Encoding::Listpack, n + 1);
            // SAFETY: a live listpack just installed.
            unsafe {
                let zl = lp::lp_append(self.lp(), member);
                let zl = lp::lp_shrink_to_fit(zl);
                self.set_lp(zl);
            }
        } else {
            self.convert(Encoding::Hashtable, n + 1);
            // SAFETY: a live table just installed.
            unsafe {
                let ht = self.ht();
                let owned = sds_owned(member);
                // FUNNEL (ADR-0010 (c) step 1a M4): fresh-table exception —
                // `ht` was installed-fresh by `convert` above under this
                // exclusive write handle, unattached (view == 0); attach
                // runs only at snapshot start, outside command execution.
                // (Bound first: `allow` does not reach into `assert!`.)
                #[allow(clippy::disallowed_methods)]
                let added = ht::hashtable_add(ht, owned as *mut c_void);
                assert!(added);
                entries_bytes_add(ht, ent::sds_alloc(owned) as i64);
            }
        }
        true
    }

    // port of valkey-9.1.2 t_set.c:setTypeAddAux (the `llval` arm): an integer
    // goes straight into an intset, else through its decimal text.
    /// Adds the integer `v`. Returns true when it was new.
    pub fn add_int(&mut self, v: i64) -> bool {
        if self.w.enc() == Encoding::Intset {
            self.w.assert_writable();
            // SAFETY: a live intset; `is_add` may move the block.
            unsafe {
                let mut added = 0u8;
                let is = ist::is_add(self.is(), v, &mut added);
                self.set_is(is);
                if added != 0 {
                    self.maybe_convert_intset_full();
                    return true;
                }
                return false;
            }
        }
        self.add(v.to_string().as_bytes())
    }

    // port of valkey-9.1.2 t_set.c:maybeConvertIntset
    /// Converts a too-large intset to a hashtable.
    fn maybe_convert_intset_full(&mut self) {
        debug_assert_eq!(self.w.enc(), Encoding::Intset);
        // SAFETY: a live intset.
        let len = unsafe { ist::is_len(self.is()) as usize };
        if len > intset_max_entries() {
            self.convert(Encoding::Hashtable, len);
        }
    }

    // port of valkey-9.1.2 t_set.c:setTypeRemoveAux
    /// Removes `member`. Returns true when it was present.
    pub fn remove(&mut self, member: &[u8]) -> bool {
        self.w.assert_writable();
        if self.w.enc() == Encoding::Hashtable {
            // SAFETY: a live table; the temp key lives for the call. The
            // destructor frees the member SDS.
            // Funnelled delete (ADR-0010 (c) §3.3): `delete` = pop + release.
            unsafe {
                let ht = self.ht();
                let key = tmp_key(member);
                let mut tm = self.table();
                let mut found: *const c_void = ptr::null();
                if ht::hashtable_find(ht, key.as_ptr(), Some(&mut found)) {
                    entries_bytes_add(ht, -(ent::sds_alloc(found as *const u8) as i64));
                    assert!(ht::hashtable_delete(&mut tm, key.as_ptr()));
                    return true;
                }
                return false;
            }
        }
        if self.w.enc() == Encoding::Listpack {
            // SAFETY: a live listpack; pointers come from lp_first/find.
            unsafe {
                let mut zl = self.lp();
                let first = lp::lp_first(zl);
                if first.is_null() {
                    return false;
                }
                let found = lp::lp_find(zl, first, member, 0);
                if found.is_null() {
                    return false;
                }
                zl = lp::lp_delete(zl, found, ptr::null_mut());
                self.set_lp(zl);
                return true;
            }
        }
        // Intset path.
        match lp::string2ll(member) {
            // SAFETY: a live intset; `is_remove` may move the block.
            Some(v) => unsafe {
                let mut gone = 0i32;
                let is = ist::is_remove(self.is(), v, &mut gone);
                self.set_is(is);
                gone != 0
            },
            None => false,
        }
    }

    // port of valkey-9.1.2 t_set.c:setTypeRemoveAux (the `llval` arm).
    /// Removes the integer `v`. Returns true when it was present.
    pub fn remove_int(&mut self, v: i64) -> bool {
        if self.w.enc() == Encoding::Intset {
            self.w.assert_writable();
            // SAFETY: a live intset; `is_remove` may move the block.
            unsafe {
                let mut gone = 0i32;
                let is = ist::is_remove(self.is(), v, &mut gone);
                self.set_is(is);
                return gone != 0;
            }
        }
        self.remove(v.to_string().as_bytes())
    }

    // port of valkey-9.1.2 t_set.c:setTypePopRandom
    /// Pops a random member (owned bytes, integers as decimal text), or `None`
    /// on an empty set.
    pub fn pop_random(&mut self) -> Option<Vec<u8>> {
        self.w.assert_writable();
        if self.w.enc() == Encoding::Listpack {
            // SAFETY: a live listpack; the pointer comes from lp_first/next-random.
            unsafe {
                let mut zl = self.lp();
                let first = lp::lp_first(zl);
                if first.is_null() {
                    return None;
                }
                let mut index = 0u32;
                let p = lp::lp_next_random(zl, first, &mut index, 1, false, &mut || {
                    ht::hashtable_random_u32() & lp::RAND_MAX
                });
                if p.is_null() {
                    return None;
                }
                let mut slen = 0u32;
                let mut lval = 0i64;
                let s = lp::lp_get_value(p, &mut slen, &mut lval);
                let out = if s.is_null() {
                    lval.to_string().into_bytes()
                } else {
                    std::slice::from_raw_parts(s, slen as usize).to_vec()
                };
                zl = lp::lp_delete(zl, p, ptr::null_mut());
                self.set_lp(zl);
                return Some(out);
            }
        }
        let (bytes, int) = {
            let r = self.as_ref();
            match r.random_item()? {
                Member::Int(n) => (n.to_string().into_bytes(), Some(n)),
                Member::Str(s) => (s.to_vec(), None),
            }
        };
        let removed = match int {
            Some(n) => self.remove_int(n),
            None => self.remove(&bytes),
        };
        debug_assert!(removed);
        Some(bytes)
    }
}

fn digits10(mut v: u64) -> usize {
    // port of valkey-9.1.2 util.c:digits10 (via sdigits10's shape).
    let mut n = 1;
    while v >= 10 {
        v /= 10;
        n += 1;
    }
    n
}

/// Whether the value is a set (any encoding).
pub(crate) fn is_set(ty: ObjType, enc: Encoding) -> bool {
    ty == ObjType::Set
        && matches!(
            enc,
            Encoding::Listpack | Encoding::Intset | Encoding::Hashtable
        )
}

/// The member count of the hashtable at `value` (the `hashtableSize` term of
/// `lazyfreeGetFreeEffort`).
///
/// # Safety
/// `value` is a live hashtable-encoded set; the size is a read-only load.
pub(crate) unsafe fn hashtable_member_count(value: NonNull<u8>) -> usize {
    // SAFETY: by the contract.
    unsafe { ht::hashtable_size(value.as_ptr() as *mut ht::Hashtable) }
}

/// A new, empty listpack-encoded set (`createSetListpackObject`).
pub fn new_listpack_set() -> OwnedObject {
    ensure_registered();
    let zl = lp::lp_new(0);
    let zl = NonNull::new(zl)
        .unwrap_or_else(|| std::alloc::handle_alloc_error(std::alloc::Layout::new::<u8>()));
    // SAFETY: a fresh listpack, owned by nothing else, of the registered layout.
    unsafe { OwnedObject::from_raw(ObjType::Set, Encoding::Listpack, zl) }
}

/// A new, empty intset-encoded set (`createIntsetObject`).
pub fn new_intset_set() -> OwnedObject {
    ensure_registered();
    let is = ist::is_new();
    let is = NonNull::new(is)
        .unwrap_or_else(|| std::alloc::handle_alloc_error(std::alloc::Layout::new::<u8>()));
    // SAFETY: a fresh intset, owned by nothing else, of the registered layout.
    unsafe { OwnedObject::from_raw(ObjType::Set, Encoding::Intset, is) }
}

/// A new, empty hashtable-encoded set, presized for `size` members
/// (`createSetObject` + `hashtableExpand`).
pub fn new_hashtable_set(size: usize) -> OwnedObject {
    ensure_registered();
    // SAFETY: a fresh table of the set type, owned by nothing else.
    unsafe {
        let table = ht::hashtable_create(set_table_type());
        if table.is_null() {
            std::alloc::handle_alloc_error(std::alloc::Layout::new::<u8>());
        }
        ht::hashtable_expand(table, size);
        OwnedObject::from_raw(
            ObjType::Set,
            Encoding::Hashtable,
            NonNull::new(table as *mut u8).expect("fresh table is non-null"),
        )
    }
}

/// The lookup result of a read-only set command.
pub enum SetLookup<'a> {
    Missing,
    Due,
    WrongType,
    Set(SetRef<'a>),
}

/// The lookup result of a set command that writes.
pub enum SetWriteLookup<'a> {
    Missing,
    Due,
    WrongType,
    Set(SetWrite<'a>),
}

impl Db {
    /// `lookupKey` for a set command, in one table probe: the key is missing, due, of
    /// another type, or a set (read-only view). The LRU word is refreshed when `touch`.
    // port of valkey-9.1.2 db.c:lookupKey (expireIfNeeded after the single dictFind)
    pub fn lookup_set_unless_due(
        &mut self,
        key: &[u8],
        touch: bool,
        is_due: impl FnOnce(i64) -> bool,
    ) -> SetLookup<'_> {
        let Some(entry) = self.keys.get(key) else {
            return SetLookup::Missing;
        };
        if entry.expire().is_some_and(is_due) {
            return SetLookup::Due;
        }
        if touch && !crate::no_touch() {
            entry.set_lru(crate::lru_clock(), self.lru_needs_cas());
        }
        if entry.obj_type() != ObjType::Set {
            return SetLookup::WrongType;
        }
        // A thread snapshot may be streaming this table on the reader: reads must not
        // mutate it (same freeze rule as hashes).
        self.maybe_freeze_set(entry);
        // SAFETY: `&mut self` keeps the entry live and unmutated while the view lives.
        SetLookup::Set(unsafe { SetRef::new(entry.encoding(), entry.value_ptr()) })
    }

    /// Port of valkey-9.1.2 t_set.c:setTypeIsMemberAux for one known-kind member
    /// against the live set at `key`: an integer probes an intset directly and
    /// every other encoding by canonical decimal text; a string probes
    /// byte-exact (listpack, hashtable) or by integer value (intset). Missing
    /// (or due) keys read as absent, other types are an error, and no members
    /// are copied: the lazy SINTER/SDIFF/SINTERCARD probe path (C iterates the
    /// smallest set and probes the rest instead of materialising every input).
    pub fn set_is_member(
        &mut self,
        key: &[u8],
        item: &SetItem,
        is_due: impl FnOnce(i64) -> bool,
    ) -> Result<bool, WrongType> {
        match self.lookup_set_unless_due(key, false, is_due) {
            SetLookup::Missing | SetLookup::Due => Ok(false),
            SetLookup::WrongType => Err(WrongType),
            SetLookup::Set(s) => {
                let hit = match item {
                    SetItem::Int(n) => match s.encoding() {
                        Encoding::Intset => s.contains_int(*n),
                        _ => s.contains(n.to_string().as_bytes()),
                    },
                    SetItem::Str(m) => s.contains(m),
                };
                // `s` is dead here; the counter bump is the only write.
                #[cfg(any(test, feature = "test-hooks"))]
                {
                    self.set_probe_count += 1;
                }
                Ok(hit)
            }
        }
    }

    /// Test hook: live lazy membership probes (`set_is_member`) so far.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn set_probe_count(&self) -> u64 {
        self.set_probe_count
    }

    /// Streams every member of the set at `key` through `f` in storage order,
    /// without copying the input: the lazy SUNION / SDIFF-algorithm-2 path (C
    /// iterates each input once into the temp set). Missing (or due) keys
    /// yield nothing, other types are an error.
    pub fn set_for_each(
        &mut self,
        key: &[u8],
        is_due: impl FnOnce(i64) -> bool,
        mut f: impl FnMut(Member<'_>),
    ) -> Result<bool, WrongType> {
        match self.lookup_set_unless_due(key, false, is_due) {
            SetLookup::Missing | SetLookup::Due => Ok(false),
            SetLookup::WrongType => Err(WrongType),
            SetLookup::Set(s) => {
                s.for_each(&mut f);
                Ok(true)
            }
        }
    }

    /// As [`Db::lookup_set_unless_due`] for a command that will write: the set comes back
    /// as a write handle, with the snapshot rule applied (cloned or recorded when a snapshot
    /// has not visited it yet). The LRU word is refreshed (`lookupKeyWrite`).
    // port of valkey-9.1.2 db.c:lookupKeyWrite
    pub fn lookup_set_write_unless_due(
        &mut self,
        key: &[u8],
        is_due: impl FnOnce(i64) -> bool,
    ) -> SetWriteLookup<'_> {
        let Some(entry) = self.keys.get(key) else {
            return SetWriteLookup::Missing;
        };
        if entry.expire().is_some_and(is_due) {
            return SetWriteLookup::Due;
        }
        if !crate::no_touch() {
            entry.set_lru(crate::lru_clock(), self.lru_needs_cas());
        }
        if entry.obj_type() != ObjType::Set {
            return SetWriteLookup::WrongType;
        }
        SetWriteLookup::Set(SetWrite::new(self.write_entry(key, entry)))
    }

    /// A read view of the set at `key` with no expiry check and no LRU update (DEBUG,
    /// digests, MEMORY USAGE).
    pub fn set_ref(&mut self, key: &[u8]) -> Result<Option<SetRef<'_>>, WrongType> {
        match self.keys.get(key) {
            None => Ok(None),
            Some(entry) if entry.obj_type() == ObjType::Set => {
                // As in `lookup_set_unless_due`: a thread-snapshot read must not
                // mutate the table.
                self.maybe_freeze_set(entry);
                // SAFETY: as in `lookup_set_unless_due`.
                Ok(Some(unsafe {
                    SetRef::new(entry.encoding(), entry.value_ptr())
                }))
            }
            Some(_) => Err(WrongType),
        }
    }

    /// A write handle on the set at `key`, with the snapshot rule applied.
    pub fn set_write(&mut self, key: &[u8]) -> Result<Option<SetWrite<'_>>, WrongType> {
        match self.keys.get(key) {
            None => Ok(None),
            Some(entry) if entry.obj_type() == ObjType::Set => {
                Ok(Some(SetWrite::new(self.write_entry(key, entry))))
            }
            Some(_) => Err(WrongType),
        }
    }

    // port of valkey-9.1.2 t_set.c:setTypeCreate
    /// Creates the set a write command starts from (`setTypeCreate` + `dbAdd`):
    /// an intset when `first` is integer-representable and the hint fits, else
    /// a listpack when the hint fits, else a presized hashtable. The key must
    /// not exist.
    pub fn set_create_for_add(&mut self, key: &[u8], first: &[u8], hint: usize) -> SetWrite<'_> {
        debug_assert!(self.keys.get(key).is_none());
        let obj = if lp::string2ll(first).is_some() && hint <= max_intset_entries() {
            new_intset_set()
        } else if hint <= max_listpack_entries() {
            new_listpack_set()
        } else {
            new_hashtable_set(hint)
        };
        self.set_owned_object(key, obj, None);
        self.set_write(key)
            .expect("the key holds a set")
            .expect("the key was just created")
    }

    /// Creates an empty listpack set at `key`, which must not exist, and
    /// returns its write handle (SPOP case 3 / store-command scratch sets).
    pub fn set_create_listpack(&mut self, key: &[u8]) -> SetWrite<'_> {
        debug_assert!(self.keys.get(key).is_none());
        self.set_owned_object(key, new_listpack_set(), None);
        self.set_write(key)
            .expect("the key holds a set")
            .expect("the key was just created")
    }

    /// Creates an empty intset set at `key`, which must not exist, and returns
    /// its write handle.
    pub fn set_create_intset(&mut self, key: &[u8]) -> SetWrite<'_> {
        debug_assert!(self.keys.get(key).is_none());
        self.set_owned_object(key, new_intset_set(), None);
        self.set_write(key)
            .expect("the key holds a set")
            .expect("the key was just created")
    }
}

// ---------------------------------------------------------------------------------------
// RDB loading (port of valkey-9.1.2 rdb.c:rdbLoadObject, set arms)
// ---------------------------------------------------------------------------------------

/// The result of a set RDB load helper: a ready object, or `None` for an empty key.
pub type LoadResult = Result<Option<OwnedObject>, &'static str>;

/// Validates the listpack `data` (RDB type 20 body) and copies it into an owned
/// block, checking entry integrity and duplicates (`lpValidateIntegrityAndDups`
/// with pairs=0: every element must be unique). Integer entries canonicalize to
/// their decimal text for the dup check, like C's `_lpEntryValidation`.
pub fn set_lp_validate_and_dup(data: &[u8]) -> Option<*mut u8> {
    let zl = lp::lp_from_bytes(data);
    if zl.is_null() {
        return None;
    }
    // SAFETY: `zl` holds a copy of `data`; validation only reads it.
    let ok = unsafe {
        let mut seen = std::collections::HashSet::new();
        let mut count = 0u64;
        let cb: lp::ValidateEntryCb<'_> = &mut |p, _| {
            let key = match lp::lp_value(p) {
                lp::Value::Str(s) => s.to_vec(),
                lp::Value::Int(n) => n.to_string().into_bytes(),
            };
            if !seen.insert(key) {
                return false;
            }
            count += 1;
            true
        };
        lp::lp_validate_integrity(zl, data.len(), Some(cb))
    };
    if !ok {
        // SAFETY: `zl` is a live block owned by us.
        unsafe { lp::lp_free(zl) };
        return None;
    }
    Some(zl)
}

/// Loads an RDB type 20 body: validates, converts to a hashtable when the
/// member count exceeds the limit, and skips empty keys.
pub fn set_from_listpack_bytes(data: &[u8]) -> LoadResult {
    let Some(zl) = set_lp_validate_and_dup(data) else {
        return Err("Set listpack integrity check failed.");
    };
    ensure_registered();
    // SAFETY: `zl` is a validated listpack owned by us.
    unsafe {
        if lp::lp_length(zl) == 0 {
            lp::lp_free(zl);
            return Ok(None);
        }
        if lp::lp_length(zl) <= max_listpack_entries() {
            return Ok(Some(OwnedObject::from_raw(
                ObjType::Set,
                Encoding::Listpack,
                NonNull::new(zl).expect("validated listpack is non-null"),
            )));
        }
        let table = ht::hashtable_create(set_table_type());
        if table.is_null() {
            lp::lp_free(zl);
            return Err("Out of memory loading a set");
        }
        ht::hashtable_expand(table, lp::lp_length(zl));
        let mut total = 0u64;
        let mut q = lp::lp_first(zl);
        let mut dup = false;
        while !q.is_null() {
            let owned = match lp::lp_value(q) {
                lp::Value::Str(s) => sds_owned(s),
                lp::Value::Int(n) => sds_owned(n.to_string().as_bytes()),
            };
            // FUNNEL (ADR-0010 (c) step 1a M4): fresh-table exception —
            // `table` is a loader-local table, unattached (view == 0); see
            // `hashtable_add` docs.
            #[allow(clippy::disallowed_methods)]
            if !ht::hashtable_add(table, owned as *mut c_void) {
                ent::sds_free_tmp(owned);
                dup = true;
                break;
            }
            total += ent::sds_alloc(owned) as u64;
            q = lp::lp_next(zl, q);
        }
        if dup {
            free_set_table(table);
            lp::lp_free(zl);
            return Err("Duplicate set members detected");
        }
        entries_bytes_set(table, total);
        lp::lp_free(zl);
        Ok(Some(OwnedObject::from_raw(
            ObjType::Set,
            Encoding::Hashtable,
            NonNull::new(table as *mut u8).expect("fresh table is non-null"),
        )))
    }
}

/// Loads an RDB type 11 body: validates deep, converts to a hashtable when the
/// member count exceeds the limit.
pub fn set_from_intset_bytes(data: &[u8]) -> LoadResult {
    if unsafe { !ist::is_validate_integrity(data.as_ptr(), data.len(), 1) } {
        return Err("Intset integrity check failed.");
    }
    ensure_registered();
    // SAFETY: validated above; `is_from_bytes` copies into an owned block.
    let is = ist::is_from_bytes(data);
    if is.is_null() {
        return Err("Out of memory loading a set");
    }
    // SAFETY: `is` is a validated intset owned by us.
    unsafe {
        if ist::is_len(is) as usize > max_intset_entries() {
            let table = ht::hashtable_create(set_table_type());
            if table.is_null() {
                ist::is_free(is);
                return Err("Out of memory loading a set");
            }
            ht::hashtable_expand(table, ist::is_len(is) as usize);
            let mut total = 0u64;
            let mut i = 0u32;
            let mut v = 0i64;
            let mut dup = false;
            while ist::is_get(is, i, &mut v) != 0 {
                let owned = sds_owned(v.to_string().as_bytes());
                // FUNNEL (ADR-0010 (c) step 1a M4): fresh-table exception —
                // `table` is a loader-local table, unattached (view == 0);
                // see `hashtable_add` docs.
                #[allow(clippy::disallowed_methods)]
                if !ht::hashtable_add(table, owned as *mut c_void) {
                    ent::sds_free_tmp(owned);
                    dup = true;
                    break;
                }
                total += ent::sds_alloc(owned) as u64;
                i += 1;
            }
            ist::is_free(is);
            if dup {
                free_set_table(table);
                return Err("Duplicate set members detected");
            }
            entries_bytes_set(table, total);
            return Ok(Some(OwnedObject::from_raw(
                ObjType::Set,
                Encoding::Hashtable,
                NonNull::new(table as *mut u8).expect("fresh table is non-null"),
            )));
        }
    }
    Ok(Some(unsafe {
        OwnedObject::from_raw(
            ObjType::Set,
            Encoding::Intset,
            NonNull::new(is).expect("validated intset is non-null"),
        )
    }))
}

/// Builds the RDB type 2 (hashtable/intset/listpack) set body, with the
/// mid-load conversions of `rdbLoadObject` (intset to listpack to hashtable).
pub struct SetBuilder {
    intset: *mut u8,
    lp: *mut u8,
    table: *mut ht::Hashtable,
    dups: std::collections::HashSet<Vec<u8>>,
    maxelelen: usize,
    sumelelen: usize,
    len: usize,
    want: usize,
}

impl SetBuilder {
    /// Starts the load of `len` members: an intset-backed build when the count
    /// fits, else a table right away (with a capped presize: the length is
    /// untrusted). Like C (`rdbLoadObject`, RDB_TYPE_SET), the intset choice
    /// is capped at 1 GiB entries even for huge configured limits.
    pub fn new(len: u64) -> Self {
        ensure_registered();
        if len > intset_max_entries() as u64 {
            // SAFETY: a fresh table of the set type, owned by us.
            let table = unsafe {
                let table = ht::hashtable_create(set_table_type());
                if table.is_null() {
                    std::alloc::handle_alloc_error(std::alloc::Layout::new::<u8>());
                }
                ht::hashtable_expand(table, (len.min(1 << 20)) as usize);
                table
            };
            Self {
                intset: ptr::null_mut(),
                lp: ptr::null_mut(),
                table,
                dups: std::collections::HashSet::new(),
                maxelelen: 0,
                sumelelen: 0,
                len: 0,
                want: len as usize,
            }
        } else {
            Self {
                intset: ist::is_new(),
                lp: ptr::null_mut(),
                table: ptr::null_mut(),
                dups: std::collections::HashSet::new(),
                maxelelen: 0,
                sumelelen: 0,
                len: 0,
                want: len as usize,
            }
        }
    }

    // port of valkey-9.1.2 rdb.c:rdbLoadObject (RDB_TYPE_SET, intset arm)
    /// Adds one member. Fails on duplicates (`"Duplicate set members detected"`)
    /// and on allocation failure.
    pub fn push(&mut self, member: Vec<u8>) -> Result<(), &'static str> {
        // Port of valkey-9.1.2 rdb.c:rdbLoadObject (RDB_TYPE_SET): the length
        // totals cover every member, integers included (the later listpack-fit
        // checks consult them).
        self.sumelelen += member.len();
        self.maxelelen = self.maxelelen.max(member.len());
        if !self.table.is_null() {
            // SAFETY: `self.table` is a live table owned by us.
            unsafe {
                let owned = sds_owned(&member);
                // FUNNEL (ADR-0010 (c) step 1a M4): fresh-table exception —
                // `self.table` is a builder-owned table, installed only at
                // `finish`, unattached (view == 0); see `hashtable_add` docs.
                #[allow(clippy::disallowed_methods)]
                if !ht::hashtable_add(self.table, owned as *mut c_void) {
                    ent::sds_free_tmp(owned);
                    return Err("Duplicate set members detected");
                }
                entries_bytes_add(self.table, ent::sds_alloc(owned) as i64);
            }
            self.len += 1;
            return Ok(());
        }
        if !self.intset.is_null() {
            if let Some(v) = lp::string2ll(&member) {
                // SAFETY: `self.intset` is a live intset owned by us.
                unsafe {
                    let mut added = 0u8;
                    let is = ist::is_add(self.intset, v, &mut added);
                    if is.is_null() {
                        return Err("Out of memory loading a set");
                    }
                    self.intset = is;
                    if added == 0 {
                        return Err("Duplicate set members detected");
                    }
                }
                self.len += 1;
                return Ok(());
            }
            // port of valkey-9.1.2 rdb.c:rdbLoadObject (RDB_TYPE_SET): a
            // non-integer member of an intset-backed load converts to a
            // listpack when the whole set fits, else to a hashtable.
            if self.len_of_intset() < max_listpack_entries()
                && self.maxelelen <= max_listpack_value()
                && unsafe { lp::lp_safe_to_add(ptr::null_mut(), self.sumelelen) }
            {
                self.convert_intset_to_listpack();
            } else {
                self.convert_to_table(self.want.max(1))?;
                return self.push(member);
            }
        }
        // Listpack phase.
        if self.len_of_lp() < max_listpack_entries()
            && member.len() <= max_listpack_value()
            && unsafe { lp::lp_safe_to_add(self.lp, member.len()) }
        {
            // SAFETY: `self.lp` is a live listpack owned by us.
            unsafe {
                let first = lp::lp_first(self.lp);
                if !first.is_null() && !lp::lp_find(self.lp, first, &member, 0).is_null() {
                    return Err("Duplicate set members detected");
                }
                let zl = lp::lp_append(self.lp, &member);
                if zl.is_null() {
                    return Err("Out of memory loading a set");
                }
                self.lp = zl;
            }
            self.len += 1;
            return Ok(());
        }
        self.convert_to_table(self.want.max(1))?;
        self.push(member)
    }

    fn len_of_intset(&self) -> usize {
        if self.intset.is_null() {
            return 0;
        }
        // SAFETY: `self.intset` is a live intset owned by us.
        unsafe { ist::is_len(self.intset) as usize }
    }

    fn len_of_lp(&self) -> usize {
        if self.lp.is_null() {
            return 0;
        }
        // SAFETY: `self.lp` is a live listpack owned by us.
        unsafe { lp::lp_length(self.lp) }
    }

    // port of valkey-9.1.2 t_set.c:setTypeConvert (intset to listpack arm)
    fn convert_intset_to_listpack(&mut self) {
        // SAFETY: `self.intset` is a live intset owned by us; the fresh
        // listpack takes over integer appends.
        unsafe {
            let n = ist::is_len(self.intset) as usize;
            let (lo, hi) = if n == 0 {
                (0, 0)
            } else {
                (ist::is_min(self.intset), ist::is_max(self.intset))
            };
            let estcap = if n == 0 {
                0
            } else {
                lp::lp_estimate_bytes_repeated_integer(hi, n as u64)
                    .max(lp::lp_estimate_bytes_repeated_integer(lo, n as u64))
            };
            let mut lp = lp::lp_new(estcap);
            if lp.is_null() {
                std::alloc::handle_alloc_error(std::alloc::Layout::new::<u8>());
            }
            let mut i = 0u32;
            let mut v = 0i64;
            while ist::is_get(self.intset, i, &mut v) != 0 {
                lp = lp::lp_append_integer(lp, v);
                if lp.is_null() {
                    std::alloc::handle_alloc_error(std::alloc::Layout::new::<u8>());
                }
                i += 1;
            }
            ist::is_free(self.intset);
            self.intset = ptr::null_mut();
            self.lp = lp;
        }
    }

    /// Mid-load conversion to a table, moving every member built so far.
    fn convert_to_table(&mut self, cap: usize) -> Result<(), &'static str> {
        // SAFETY: the current intset/listpack (if any) is live and owned by us.
        unsafe {
            let table = ht::hashtable_create(set_table_type());
            if table.is_null() {
                return Err("Out of memory loading a set");
            }
            ht::hashtable_expand(table, cap);
            let mut total = 0u64;
            if !self.intset.is_null() {
                let mut i = 0u32;
                let mut v = 0i64;
                while ist::is_get(self.intset, i, &mut v) != 0 {
                    let owned = sds_owned(v.to_string().as_bytes());
                    // FUNNEL (ADR-0010 (c) step 1a M4): fresh-table exception —
                    // `table` is a loader-local table, unattached (view == 0); see
                    // `hashtable_add` docs.
                    #[allow(clippy::disallowed_methods)]
                    if !ht::hashtable_add(table, owned as *mut c_void) {
                        ent::sds_free_tmp(owned);
                        free_set_table(table);
                        return Err("Duplicate set members detected");
                    }
                    total += ent::sds_alloc(owned) as u64;
                    i += 1;
                }
                ist::is_free(self.intset);
                self.intset = ptr::null_mut();
            }
            if !self.lp.is_null() {
                let mut q = lp::lp_first(self.lp);
                while !q.is_null() {
                    let owned = match lp::lp_value(q) {
                        lp::Value::Str(s) => sds_owned(s),
                        lp::Value::Int(n) => sds_owned(n.to_string().as_bytes()),
                    };
                    // FUNNEL (ADR-0010 (c) step 1a M4): fresh-table exception —
                    // `table` is a loader-local table, unattached (view == 0); see
                    // `hashtable_add` docs.
                    #[allow(clippy::disallowed_methods)]
                    if !ht::hashtable_add(table, owned as *mut c_void) {
                        ent::sds_free_tmp(owned);
                        free_set_table(table);
                        lp::lp_free(self.lp);
                        self.lp = ptr::null_mut();
                        return Err("Duplicate set members detected");
                    }
                    total += ent::sds_alloc(owned) as u64;
                    q = lp::lp_next(self.lp, q);
                }
                lp::lp_free(self.lp);
                self.lp = ptr::null_mut();
            }
            entries_bytes_set(table, total);
            self.table = table;
            self.dups.clear();
            Ok(())
        }
    }

    /// Finishes the load: the ready object, or `None` for an empty key.
    pub fn finish(mut self) -> LoadResult {
        if !self.table.is_null() {
            let table = std::mem::replace(&mut self.table, ptr::null_mut());
            // SAFETY: `table` is a live table owned by us.
            unsafe {
                if ht::hashtable_size(table) == 0 {
                    free_set_table(table);
                    return Ok(None);
                }
            }
            return Ok(Some(unsafe {
                OwnedObject::from_raw(
                    ObjType::Set,
                    Encoding::Hashtable,
                    NonNull::new(table as *mut u8).expect("built table is non-null"),
                )
            }));
        }
        if !self.intset.is_null() {
            let is = std::mem::replace(&mut self.intset, ptr::null_mut());
            // SAFETY: `is` is a live intset owned by us.
            unsafe {
                if ist::is_len(is) == 0 {
                    ist::is_free(is);
                    return Ok(None);
                }
            }
            return Ok(Some(unsafe {
                OwnedObject::from_raw(
                    ObjType::Set,
                    Encoding::Intset,
                    NonNull::new(is).expect("built intset is non-null"),
                )
            }));
        }
        let lp = std::mem::replace(&mut self.lp, ptr::null_mut());
        if lp.is_null() {
            return Err("Out of memory loading a set");
        }
        // SAFETY: `lp` is a live listpack owned by us.
        unsafe {
            if lp::lp_length(lp) == 0 {
                lp::lp_free(lp);
                return Ok(None);
            }
            Ok(Some(OwnedObject::from_raw(
                ObjType::Set,
                Encoding::Listpack,
                NonNull::new(lp).expect("built listpack is non-null"),
            )))
        }
    }
}

impl Drop for SetBuilder {
    fn drop(&mut self) {
        // `finish` moves the live encoding out and nulls its pointer, so only
        // the duplicate-search set (and any partial state left by an error)
        // remains to be released here.
        // SAFETY: partial state owned by us.
        unsafe {
            if !self.table.is_null() {
                free_set_table(self.table);
            }
            if !self.intset.is_null() {
                ist::is_free(self.intset);
            }
            if !self.lp.is_null() {
                lp::lp_free(self.lp);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn empty_db() -> Db {
        Db::new()
    }

    /// Installs per-test set thresholds (intset entries, listpack entries,
    /// listpack value) for the calling thread only, restoring the previous
    /// override on drop. Unlike mutating the process globals under a mutex,
    /// this cannot race with other tests in a single-process `cargo test`
    /// run: threads that never install an override keep reading the globals.
    struct Thresholds {
        saved: Option<(usize, usize, usize)>,
    }
    impl Thresholds {
        fn set(value: i64, entries: i64, intset: i64) -> Self {
            let next = (
                intset.max(0) as usize,
                entries.max(0) as usize,
                value.max(0) as usize,
            );
            let saved = TEST_THRESHOLDS.with(|c| c.replace(Some(next)));
            Self { saved }
        }
    }
    impl Drop for Thresholds {
        fn drop(&mut self) {
            TEST_THRESHOLDS.with(|c| c.set(self.saved));
        }
    }

    #[test]
    fn add_remove_intset_listpack_hashtable() {
        let mut db = empty_db();
        let mut w = db.set_create_for_add(b"s", b"1", 1);
        assert_eq!(w.encoding(), Encoding::Intset);
        assert!(w.add(b"1"));
        assert!(w.add(b"2"));
        assert!(w.add(b"3"));
        assert!(!w.add(b"2"));
        assert!(w.contains(b"3"));
        assert!(w.contains_int(3));
        assert!(!w.contains(b"4"));
        assert_eq!(w.len(), 3);
        // A non-integer member converts intset(3) to listpack.
        assert!(w.add(b"hello"));
        assert_eq!(w.encoding(), Encoding::Listpack);
        assert!(w.contains(b"hello"));
        assert_eq!(w.len(), 4);
        // Overflow the listpack value limit converts to hashtable.
        let big = vec![b'x'; max_listpack_value() + 1];
        assert!(w.add(&big));
        assert_eq!(w.encoding(), Encoding::Hashtable);
        assert_eq!(w.len(), 5);
        assert!(w.remove(b"2"));
        assert!(!w.remove(b"2"));
        assert!(!w.contains(b"2"));
        assert_eq!(w.len(), 4);
        drop(w);
    }

    #[test]
    fn intset_full_converts_to_hashtable() {
        let mut db = empty_db();
        let mut w = db.set_create_for_add(b"s", b"1", 1);
        assert!(w.add(b"1"));
        let max = intset_max_entries();
        // Force a tiny cap path via direct conversion check: fill past the
        // 1GiB-capped helper is infeasible; instead convert explicitly.
        w.convert_to_hashtable();
        assert_eq!(w.encoding(), Encoding::Hashtable);
        assert!(w.contains(b"1"));
        assert_eq!(max, max_intset_entries().min(1 << 30));
        drop(w);
    }

    #[test]
    fn builder_mid_load_conversions_and_dups() {
        // Intset-backed build with integers.
        let mut b = SetBuilder::new(3);
        b.push(b"3".to_vec()).unwrap();
        b.push(b"1".to_vec()).unwrap();
        assert!(b.push(b"1".to_vec()).is_err());
        b.push(b"2".to_vec()).unwrap();
        let obj = b.finish().unwrap().unwrap();
        assert_eq!(obj.enc(), Encoding::Intset);
        drop(obj);
        // A non-integer member mid-load converts to listpack.
        let mut b = SetBuilder::new(10);
        b.push(b"1".to_vec()).unwrap();
        b.push(b"a".to_vec()).unwrap();
        let obj = b.finish().unwrap().unwrap();
        assert_eq!(obj.enc(), Encoding::Listpack);
        drop(obj);
        // A huge member mid-load converts to hashtable.
        let mut b = SetBuilder::new(10);
        b.push(b"1".to_vec()).unwrap();
        b.push(vec![b'y'; max_listpack_value() + 1]).unwrap();
        let obj = b.finish().unwrap().unwrap();
        assert_eq!(obj.enc(), Encoding::Hashtable);
        drop(obj);
        // Empty build finishes as None.
        let b = SetBuilder::new(0);
        assert!(b.finish().unwrap().is_none());
    }

    #[test]
    fn builder_length_totals_cover_integer_members() {
        // Port of valkey-9.1.2 rdb.c:rdbLoadObject (RDB_TYPE_SET): the length
        // totals cover every member, integers included. The 5-byte integer
        // already exceeds a `set-max-listpack-value` of 3, so the non-integer
        // member forces a table in C; excluding integers (the old code) fits
        // the listpack instead.
        let _cfg = Thresholds::set(3, 1 << 20, 1 << 20);
        let mut b = SetBuilder::new(10);
        b.push(b"12345".to_vec()).unwrap();
        b.push(b"abc".to_vec()).unwrap();
        let obj = b.finish().unwrap().unwrap();
        assert_eq!(obj.enc(), Encoding::Hashtable);
        drop(obj);
    }

    #[test]
    fn builder_intset_choice_is_capped_at_1gib() {
        // Port of valkey-9.1.2 rdb.c:rdbLoadObject (RDB_TYPE_SET): the intset
        // choice caps at `1 << 30` entries even when the configured limit is
        // higher. A declared length above the cap builds a table right away,
        // so the first member lands in a hashtable, not an intset.
        let _cfg = Thresholds::set(64, 128, (1 << 30) + 5);
        let mut b = SetBuilder::new((1 << 30) + 1);
        b.push(b"1".to_vec()).unwrap();
        let obj = b.finish().unwrap().unwrap();
        assert_eq!(obj.enc(), Encoding::Hashtable);
        drop(obj);
    }

    #[test]
    fn hostile_blobs_rejected() {
        // Bad intset blob.
        assert!(set_from_intset_bytes(&[0u8; 4]).is_err());
        // SAFETY: all blocks below are live and owned by the test.
        unsafe {
            // Dup listpack blob.
            let mut lp = lp::lp_new(0);
            lp = lp::lp_append(lp, b"a");
            lp = lp::lp_append(lp, b"a");
            let bytes = lp::lp_as_slice(lp).to_vec();
            assert!(set_from_listpack_bytes(&bytes).is_err());
            lp::lp_free(lp);
            // Empty listpack loads as None.
            lp = lp::lp_new(0);
            let bytes = lp::lp_as_slice(lp).to_vec();
            assert!(set_from_listpack_bytes(&bytes).unwrap().is_none());
            lp::lp_free(lp);
        }
    }

    #[test]
    fn set_dup_preserves_encoding() {
        for enc in [Encoding::Intset, Encoding::Listpack, Encoding::Hashtable] {
            let mut db = empty_db();
            let mut w = match enc {
                Encoding::Intset => db.set_create_for_add(b"s", b"7", 1),
                Encoding::Listpack => db.set_create_for_add(b"s", b"seven", 1),
                _ => db.set_create_for_add(b"s", b"seven", 10_000),
            };
            w.add(b"8");
            w.add(b"eight");
            drop(w);
            let copy = db.dup_object(b"s").expect("copy");
            assert_eq!(copy.enc(), db.set_ref(b"s").unwrap().unwrap().encoding());
            drop(copy);
        }
    }

    #[test]
    fn random_entries_repeat_listpack() {
        // M-E/LOW: exercises the unsafe `lp_random_entries` path from
        // keyspace (the server suite cannot run under Miri because the
        // server forbids unsafe code; keyspace --lib does). The count
        // crosses the chunk boundary the server chunks at.
        let mut db = empty_db();
        {
            let mut w = db.set_create_listpack(b"s");
            for m in [b"a".as_slice(), b"b", b"c", b"d", b"e"] {
                assert!(w.add(m));
            }
        }
        let s = db.set_ref(b"s").unwrap().expect("listpack set");
        assert_eq!(s.encoding(), Encoding::Listpack);
        let got = s.random_entries_repeat(2500).expect("listpack set");
        assert_eq!(got.len(), 2500);
        let want: Vec<Vec<u8>> = [b"a", b"b", b"c", b"d", b"e"]
            .iter()
            .map(|m| m.to_vec())
            .collect();
        assert!(got.iter().all(|m| want.contains(&m.bytes())));
        // Non-listpack sets answer None.
        let mut db2 = empty_db();
        {
            let mut w = db2.set_create_for_add(b"i", b"7", 1);
            w.add(b"8");
        }
        let s2 = db2.set_ref(b"i").unwrap().expect("intset set");
        assert!(s2.random_entries_repeat(3).is_none());
    }
}

#[cfg(test)]
mod snapshot_vtable_tests {
    /// ADR-0010 (c) §2.1: the set table type wires the clone-record item
    /// functions (step 1b item format).
    #[test]
    fn set_type_carries_snapshot_items() {
        unsafe {
            let ty = super::set_table_type();
            assert!((*ty).snapshot_item_len.is_some());
            assert!((*ty).snapshot_copy_range.is_some());
            assert!((*ty).snapshot_alloc_bytes.is_some());
            assert!((*ty).snapshot_entry_usage.is_some());
        }
    }

    /// 1d-ii M-b: on the real keyspace vtable, after mixed ops (SADD/SREM and
    /// intset→hashtable) the pin seed equals `hashtable_mem_usage` plus the
    /// sum of `snapshot_entry_usage` over the live members.
    #[test]
    fn pin_seed_matches_table_plus_entry_usage() {
        use std::ffi::c_void;
        let mut db = crate::Db::new();
        {
            let mut w = db.set_create_for_add(b"s", b"seed", 300);
            for i in 0..400u32 {
                w.add(format!("m{i:04}").as_bytes());
            }
            for i in 0..50u32 {
                w.remove(format!("m{i:04}").as_bytes());
            }
            w.add(b"late");
        }
        {
            let mut w = db.set_create_intset(b"i");
            for i in 0..20i64 {
                w.add_int(i);
            }
            w.convert_to_hashtable();
            for i in 20..100u32 {
                w.add(format!("x{i}").as_bytes());
            }
            w.remove(b"x20");
        }

        for key in [b"s".as_slice(), b"i".as_slice()] {
            let entry = db.keys.get(key).expect("set key");
            // SAFETY: the value is a live hashtable-encoded set; read-only.
            unsafe {
                let table = entry.value_ptr().as_ptr() as *mut super::ht::Hashtable;
                assert_eq!(entry.encoding(), crate::entry::Encoding::Hashtable);

                let seed = super::set_snapshot_alloc_bytes(table);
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
                    total += super::set_snapshot_entry_usage(e);
                }
                super::ht::hashtable_cleanup_iterator(it_p);

                assert_eq!(
                    seed, total,
                    "set pin seed must equal table usage + Σ member usage after mixed ops"
                );
            }
        }
    }
}

/// FU-RDB-LOAD-LEAK: `SetBuilder::finish` used to `mem::forget(self)` after
/// moving the encoding out, which skipped `Drop` for the builder's
/// `dups: HashSet<Vec<u8>>`. Production set loads dedup with the intset /
/// listpack scans, so the field is empty today; the tests populate it to pin
/// that every finish arm still releases owned heap state (and Miri's default
/// leak check would report it if a future change starts storing members).
#[cfg(test)]
mod builder_leak_tests {
    use super::{SetBuilder, max_listpack_value};
    use crate::entry::Encoding;

    /// An intset-result set with an owned duplicate set.
    #[test]
    fn rdb_set_builder_intset_result_releases_its_duplicate_set() {
        let mut b = SetBuilder::new(3);
        b.push(b"1".to_vec()).expect("first member");
        b.push(b"2".to_vec()).expect("second member");
        b.dups.insert(b"1".to_vec());
        let obj = b.finish().expect("set loads").expect("non-empty set");
        assert_eq!(obj.enc(), Encoding::Intset);
        drop(obj);
    }

    /// A listpack-result set with an owned duplicate set.
    #[test]
    fn rdb_set_builder_listpack_result_releases_its_duplicate_set() {
        let mut b = SetBuilder::new(2);
        b.push(b"1".to_vec()).expect("integer member");
        b.push(b"member".to_vec()).expect("non-integer member");
        b.dups.insert(b"member".to_vec());
        let obj = b.finish().expect("set loads").expect("non-empty set");
        assert_eq!(obj.enc(), Encoding::Listpack);
        drop(obj);
    }

    /// A table-result set reached by the mid-load conversion, with an owned
    /// duplicate set (the conversion clears it, so populate it afterwards).
    #[test]
    fn rdb_set_builder_table_result_releases_its_duplicate_set() {
        let mut b = SetBuilder::new(3);
        b.push(b"1".to_vec()).expect("integer member");
        let big = vec![b'x'; max_listpack_value() + 1];
        b.push(big).expect("converting member");
        b.dups.insert(b"1".to_vec());
        let obj = b.finish().expect("set loads").expect("non-empty set");
        assert_eq!(obj.enc(), Encoding::Hashtable);
        drop(obj);
    }
}
