//! Value objects of the non-string types (ADR-0007 section 1).
//!
//! A non-string entry keeps the raw type object (a listpack, an intset, a quicklist, ...)
//! behind the value pointer at offset 8 of its entry, with no wrapper allocation. The
//! operations that need to know the layout of that object are supplied by a [`ValueOps`]
//! registered for the (type, encoding) pair. Every pointer handed to an op is the entry's
//! value pointer, which is never null for a non-string entry.
use crate::entry::{Encoding, ObjType};
use std::marker::PhantomData;
use std::ptr::NonNull;
use std::sync::OnceLock;

/// What a type must provide so the keyspace can clone, free, size and serialise its objects.
///
/// # Safety
/// Implementing this trait promises what the keyspace relies on without checking:
/// * `rdb_save` only reads the object (no interior mutation, no lazy caches), because the
///   snapshot reader calls it on another thread while the executor may be reading the same
///   frozen value;
/// * `alloc_bytes` is exact (the sum of every allocation the object owns, kept current by
///   every mutation), because the keyspace charges and discharges memory by it;
/// * `clone_value` returns an independent object that shares nothing mutable with the
///   original, and `free` releases everything `clone_value` or the constructor allocated;
/// * the ops are called from the executor, the snapshot reader (`rdb_save`, read-only) and
///   the background free thread (through raw pointers, never an `OwnedObject`). The bio
///   thread only ever receives UNMARKED tables: `should_free_async` refuses a marked table
///   (so it is released on its owner thread, where `hashtable_release` can adopt it) and
///   `flush_async` aborts every clone before it submits tables. An op may therefore consult
///   thread-local state for the tables the bio thread sees. The `OwnedObject` wrapper itself
///   is `!Send` (it may carry a marked table pinned to its registry's thread).
///
/// All methods are `unsafe` because `value` must be a live pointer of exactly the layout the
/// ops were registered for; the keyspace guarantees that by routing on the header's
/// (type, encoding). The executor is the only caller except for [`ValueOps::rdb_save`], which the
/// snapshot reader may also call on a value that is frozen (version below the snapshot epoch,
/// or claimed), so it must only read.
pub unsafe trait ValueOps: Sync + Send + 'static {
    /// A deep copy used by the clone-then-mutate rule for small unvisited values.
    ///
    /// # Safety
    /// `value` is a live object of this type and encoding.
    unsafe fn clone_value(&self, value: NonNull<u8>) -> NonNull<u8>;
    /// Releases the object and every allocation it owns.
    ///
    /// # Safety
    /// `value` is a live object of this type and encoding, owned by the caller, and is not
    /// used again.
    unsafe fn free(&self, value: NonNull<u8>);
    /// Bytes of every allocation the object owns, kept in an O(1) counter inside the object.
    /// This feeds `allocation_bytes()` and snapshot back-pressure.
    ///
    /// # Safety
    /// `value` is a live object of this type and encoding.
    unsafe fn alloc_bytes(&self, value: NonNull<u8>) -> usize;
    /// Appends the RDB body of the value (everything after the key) to `out` and returns
    /// the RDB type code that precedes the key. Read-only.
    ///
    /// # Safety
    /// `value` is a live object of this type and encoding that nothing mutates meanwhile.
    unsafe fn rdb_save(&self, value: NonNull<u8>, out: &mut Vec<u8>) -> u8;
    /// As [`ValueOps::rdb_save`], for a DUMP payload: `compress` says that blobs above 20 bytes
    /// that LZF shrinks are written compressed (`rdbSaveRawString` with `rdbcompression yes`).
    /// The default ignores `compress`.
    ///
    /// # Safety
    /// As [`ValueOps::rdb_save`].
    unsafe fn rdb_dump(&self, value: NonNull<u8>, out: &mut Vec<u8>, compress: bool) -> u8 {
        let _ = compress;
        // SAFETY: forwarded contract.
        unsafe { self.rdb_save(value, out) }
    }
}

const SLOTS: usize = 5 * 16;
static REGISTRY: [OnceLock<&'static dyn ValueOps>; SLOTS] = [const { OnceLock::new() }; SLOTS];

fn slot(ty: ObjType, enc: Encoding) -> usize {
    ty as usize * 16 + enc as usize
}

/// Registers the ops of a (type, encoding) pair. Registering the same pair twice is a
/// programming error unless it is the identical `&'static` object.
pub fn register_value_ops(ty: ObjType, enc: Encoding, ops: &'static dyn ValueOps) {
    assert!(ty != ObjType::String, "strings are not value objects");
    let cell = &REGISTRY[slot(ty, enc)];
    let first = cell.get_or_init(|| ops);
    assert!(
        std::ptr::addr_eq(*first as *const dyn ValueOps, ops as *const dyn ValueOps),
        "value ops for {ty:?}/{enc:?} registered twice"
    );
}

pub(crate) fn ops_for(ty: ObjType, enc: Encoding) -> &'static dyn ValueOps {
    REGISTRY[slot(ty, enc)]
        .get()
        .copied()
        .unwrap_or_else(|| panic!("no value ops registered for {ty:?}/{enc:?}"))
}

/// A read handle on a non-string value object, valid while its entry is live and frozen or
/// not being written.
#[derive(Clone, Copy)]
pub struct ObjRef<'a> {
    pub ty: ObjType,
    pub enc: Encoding,
    ptr: NonNull<u8>,
    ops: &'static dyn ValueOps,
    _entry: PhantomData<&'a ()>,
}
impl ObjRef<'_> {
    /// # Safety
    /// `ptr` is the live value pointer of an entry of this (type, encoding), and stays live
    /// and unmutated for the lifetime of the handle.
    pub(crate) unsafe fn new(ty: ObjType, enc: Encoding, ptr: NonNull<u8>) -> Self {
        Self {
            ty,
            enc,
            ptr,
            ops: ops_for(ty, enc),
            _entry: PhantomData,
        }
    }
    /// The raw type object (the listpack bytes, the quicklist struct, ...).
    pub fn as_ptr(&self) -> *const u8 {
        self.ptr.as_ptr()
    }
    pub fn alloc_bytes(&self) -> usize {
        // SAFETY: `new` guarantees a live object of the registered layout.
        unsafe { self.ops.alloc_bytes(self.ptr) }
    }
    /// The RDB body and type code, see [`ValueOps::rdb_save`].
    pub fn rdb_save(&self, out: &mut Vec<u8>) -> u8 {
        // SAFETY: `new` guarantees a live object that nothing mutates during the call.
        unsafe { self.ops.rdb_save(self.ptr, out) }
    }
    /// The RDB body and type code of a DUMP payload, see [`ValueOps::rdb_dump`].
    pub fn rdb_dump(&self, out: &mut Vec<u8>, compress: bool) -> u8 {
        // SAFETY: as `rdb_save`.
        unsafe { self.ops.rdb_dump(self.ptr, out, compress) }
    }
}

/// A value object that belongs to no key: built by a loader, cloned for COPY, or taken out of
/// a key by RENAME and MOVE. Dropping it frees the object through its ops.
///
/// `OwnedObject` is `!Send` by design (I14): a taken value may carry a marked (attached)
/// table whose clone lives in the calling thread's registry, so the object must stay on that
/// thread. Objects that outlive their owner are freed through the background table/entry
/// path using raw pointers, never through an `OwnedObject`, so nothing needs to send one.
pub struct OwnedObject {
    ty: ObjType,
    enc: Encoding,
    ptr: NonNull<u8>,
}
impl OwnedObject {
    /// # Safety
    /// `ptr` is a live object of exactly the layout registered for (`ty`, `enc`), owned by
    /// nothing else.
    pub unsafe fn from_raw(ty: ObjType, enc: Encoding, ptr: NonNull<u8>) -> Self {
        let _ = ops_for(ty, enc);
        Self { ty, enc, ptr }
    }
    pub fn ty(&self) -> ObjType {
        self.ty
    }
    pub fn enc(&self) -> Encoding {
        self.enc
    }
    /// The raw object, still owned by `self`.
    pub fn as_ptr(&self) -> NonNull<u8> {
        self.ptr
    }
    /// Gives up ownership: the caller now owns the raw object.
    pub(crate) fn into_parts(self) -> (ObjType, Encoding, NonNull<u8>) {
        let parts = (self.ty, self.enc, self.ptr);
        std::mem::forget(self);
        parts
    }
}
impl Drop for OwnedObject {
    fn drop(&mut self) {
        // SAFETY: the object is live and owned by `self`; the registered ops free it once.
        unsafe { ops_for(self.ty, self.enc).free(self.ptr) }
    }
}
