// Copyright (c) 2009-2012, Redis Ltd. All rights reserved.
// Copyright (c) 2024-present, Valkey contributors. All rights reserved.
//! The list type (`OBJ_LIST`) in the keyspace, with its two encodings: a bare listpack and a
//! quicklist (ADR-0007 sections 1 and 3).
//!
//! * The value pointer of a listpack-encoded list is the listpack block itself; that of a
//!   quicklist-encoded list is the quicklist header. Neither has a wrapper.
//! * Read commands use [`ListRef`], which only ever calls the quicklist's frozen API
//!   (`frozen_iter`, `frozen_get`, `nodes`, `dup`): it takes `&self`, decompresses into a
//!   caller-owned scratch buffer and never writes a node, so it is safe on a value the
//!   snapshot reader is still serialising. The snapshot reader itself reaches a list through
//!   [`ListOps`] and a borrowed, non-owning handle ([`encodings::quicklist::QuicklistRef`]),
//!   never through `Quicklist::from_raw`, whose `Drop` would free the list.
//! * Write commands use [`ListWrite`], which can only be obtained through
//!   [`Db::write_object`]'s snapshot rule (clone a small unvisited list into a new entry,
//!   record a large one under its SNAP_CLAIM before the first write). It is the only place
//!   that uses the mutating quicklist iterator.
//! * `list-max-listpack-size` and `list-compress-depth` apply to lists created after the
//!   change. A live list keeps the fill and compress depth it was built with (a quicklist
//!   carries them in its header), as in Valkey.
use crate::entry::{Encoding, ObjType};
use crate::snapshot_stream::{rdb_compression, rdb_length, rdb_lzf_blob, rdb_raw_string_dump};
use crate::value::{OwnedObject, ValueOps, register_value_ops};
use crate::{Db, ObjWrite, WrongType};
use encodings::listpack::{self as lp, Where};
pub use encodings::listpack::{Value as ListValue, string2ll};
use encodings::quicklist::{
    self as qlist, Container, Direction, FrozenIter, NodeEncoding, QuicklistMut, QuicklistRef,
};
pub use encodings::quicklist::{ElementTooLarge, End, MAX_ELEMENT_SIZE, Quicklist, Scratch};
use std::marker::PhantomData;
use std::ptr::{self, NonNull};
use std::sync::Once;
use std::sync::atomic::{AtomicI32, Ordering};

/// `RDB_TYPE_LIST_QUICKLIST_2`.
pub const RDB_TYPE_LIST_QUICKLIST_2: u8 = 18;
/// `QUICKLIST_NODE_CONTAINER_PLAIN` / `_PACKED` as written in an RDB file.
pub const NODE_CONTAINER_PLAIN: u64 = 1;
pub const NODE_CONTAINER_PACKED: u64 = 2;
/// A node's entry count is 16 bits (`quicklistNode::count`).
pub const MAX_NODE_ENTRIES: usize = 0xFFFF;

static LIST_MAX_LISTPACK_SIZE: AtomicI32 = AtomicI32::new(-2);
static LIST_COMPRESS_DEPTH: AtomicI32 = AtomicI32::new(0);

/// `server.list_max_listpack_size`. Lists created from now on use it; a live list keeps its own.
pub fn set_max_listpack_size(fill: i32) {
    LIST_MAX_LISTPACK_SIZE.store(fill, Ordering::Relaxed);
}
pub fn max_listpack_size() -> i32 {
    LIST_MAX_LISTPACK_SIZE.load(Ordering::Relaxed)
}
/// `server.list_compress_depth`. Lists created from now on use it.
pub fn set_compress_depth(depth: i32) {
    LIST_COMPRESS_DEPTH.store(depth, Ordering::Relaxed);
}
pub fn compress_depth() -> i32 {
    LIST_COMPRESS_DEPTH.load(Ordering::Relaxed)
}

/// `quicklistSetPackedThreshold` (`DEBUG QUICKLIST-PACKED-THRESHOLD`): false when above 4 GiB.
pub fn set_packed_threshold(size: usize) -> bool {
    qlist::set_packed_threshold(size)
}

// ---------------------------------------------------------------------------------------
// ValueOps
// ---------------------------------------------------------------------------------------

struct ListpackOps;
struct QuicklistOps;
static LISTPACK_OPS: ListpackOps = ListpackOps;
static QUICKLIST_OPS: QuicklistOps = QuicklistOps;

static REGISTER: Once = Once::new();

/// Registers the list encodings with the value registry. Called when a [`Db`] is created.
pub(crate) fn ensure_registered() {
    REGISTER.call_once(|| {
        register_value_ops(ObjType::List, Encoding::Listpack, &LISTPACK_OPS);
        register_value_ops(ObjType::List, Encoding::Quicklist, &QUICKLIST_OPS);
    });
}

// SAFETY: a listpack is a plain byte block: `rdb_save` only reads it, `alloc_bytes` is the
// allocator-reported size of the block, `clone_value` copies it (`lpDup`) and `free` releases
// it (`lpFree`). A listpack owns no shared state, so it is `Send`.
unsafe impl ValueOps for ListpackOps {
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
        // port of valkey-9.1.2 rdb.c:rdbSaveObject (a listpack list is saved as a fake
        // quicklist that has a single node)
        // SAFETY: `value` is a live listpack that nothing mutates during the call.
        let bytes = unsafe { lp::lp_as_slice(value.as_ptr()) };
        rdb_length(out, 1);
        rdb_length(out, NODE_CONTAINER_PACKED as usize);
        rdb_raw_string_dump(out, bytes, compress);
        RDB_TYPE_LIST_QUICKLIST_2
    }
}

// SAFETY: the quicklist header is behind the value pointer: `rdb_save` reads it through the
// non-owning `QuicklistRef` and its `&self` frozen API only, `alloc_bytes` is the list's O(1)
// byte counter, `clone_value` is `quicklistDup` (read-only on the original) and `free` is the
// quicklist's own `Drop`. A quicklist owns its nodes exclusively and is `Send`.
unsafe impl ValueOps for QuicklistOps {
    unsafe fn clone_value(&self, value: NonNull<u8>) -> NonNull<u8> {
        // SAFETY: `value` is a live quicklist header; the borrowed handle frees nothing.
        let copy = unsafe { Quicklist::borrow_raw(value.as_ptr()) }.dup();
        NonNull::new(copy.into_raw()).expect("quicklist header is non-null")
    }
    unsafe fn free(&self, value: NonNull<u8>) {
        // SAFETY: `value` is a live quicklist owned by the caller, which is not used again.
        drop(unsafe { Quicklist::from_raw(value.as_ptr()) });
    }
    unsafe fn alloc_bytes(&self, value: NonNull<u8>) -> usize {
        // SAFETY: `value` is a live quicklist header.
        unsafe { Quicklist::borrow_raw(value.as_ptr()) }.alloc_bytes()
    }
    unsafe fn rdb_save(&self, value: NonNull<u8>, out: &mut Vec<u8>) -> u8 {
        // SAFETY: forwarded contract (live `rdbcompression`, as above).
        unsafe { self.rdb_dump(value, out, rdb_compression()) }
    }
    unsafe fn rdb_dump(&self, value: NonNull<u8>, out: &mut Vec<u8>, compress: bool) -> u8 {
        // port of valkey-9.1.2 rdb.c:rdbSaveObject
        // SAFETY: `value` is a live quicklist that nothing mutates during the call (an
        // unvisited value is frozen, or claimed by the caller); the handle is borrowed and
        // read-only, so it frees nothing and writes no node.
        let ql = unsafe { Quicklist::borrow_raw(value.as_ptr()) };
        rdb_length(out, ql.node_count());
        for node in ql.nodes() {
            rdb_save_node(out, &node, compress);
        }
        RDB_TYPE_LIST_QUICKLIST_2
    }
}

/// Bytes of snapshot orphans now, and their high-water mark since the last snapshot began
/// (INFO `snapshot_orphan_bytes`, `snapshot_orphan_bytes_peak`).
pub fn snapshot_orphan_bytes() -> (usize, usize) {
    (qlist::orphan_bytes(), qlist::orphan_bytes_peak())
}

/// One quicklist node as `rdbSaveObject` writes it, shared by the live list and a spine view
/// so both produce identical bytes (ADR-0008). A compressed node is written from its in-memory
/// LZF form; a raw one from its stored bytes, never from `sz()`.
fn rdb_save_node(out: &mut Vec<u8>, node: &encodings::quicklist::NodeView<'_>, compress: bool) {
    let (container, form) = node.save_form();
    rdb_length(
        out,
        match container {
            Container::Plain => NODE_CONTAINER_PLAIN,
            Container::Packed => NODE_CONTAINER_PACKED,
        } as usize,
    );
    match form {
        encodings::quicklist::SaveForm::Lzf { blob, sz } => rdb_lzf_blob(out, blob, sz),
        encodings::quicklist::SaveForm::Raw(bytes) => rdb_raw_string_dump(out, bytes, compress),
    }
}

// ---------------------------------------------------------------------------------------
// Spine views (ADR-0008)
// ---------------------------------------------------------------------------------------

/// A spine view of one quicklist value: the registry slot (spine copy and orphans) plus
/// the key and expire as they were at attach. Owned by the snapshot: queued in the sink
/// (`Chunk::View`) on both builds, written by the writer thread. On the thread build it is
/// captured under the value's SNAP_CLAIM; on the default build the executor owns the list
/// exclusively, so no claim is needed.
pub(crate) struct ListView {
    slot: encodings::quicklist::ViewSlot,
    pub(crate) key: Box<[u8]>,
    pub(crate) expire: Option<i64>,
    pub(crate) db: u32,
    /// Upper-bound estimate of the encoded record, computed once at attach from the spine
    /// copy (so `estimated_bytes` stays O(1) under the sink lock): the uncompressed payload
    /// plus per-node framing, the node-count prefix and the head.
    est: usize,
    /// Counts the open views of the owning snapshot. Declared LAST: fields drop in declaration
    /// order, so the count falls only after `slot` has closed its registry slot and freed its
    /// orphans, and no waiter for the count (the thread build's `abort_and_wait`, the
    /// default build's `finish_snapshot` retry) proceeds while the slot is still live. The
    /// bio thread may run this drop (see `lazyfree::submit_view`): `ViewSlot::drop` takes
    /// only the view-registry mutex and writes the exclusively owned node bits/marked epoch,
    /// and `_open` is an atomic decrement after the slot closes.
    _open: OpenGuard,
}

impl Drop for ListView {
    fn drop(&mut self) {
        // Test hook: a view dropped on the executor means its orphans were freed there.
        // Writer-taken views drop on the writer and bio-routed ones on the bio thread;
        // neither counts.
        #[cfg(any(test, feature = "test-hooks"))]
        if !crate::lazyfree::on_bio_thread() && !crate::lazyfree::on_writer_thread() {
            crate::lazyfree::note_sync_view();
        }
    }
}

struct OpenGuard(std::sync::Arc<std::sync::atomic::AtomicUsize>);

impl Drop for OpenGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
    }
}

/// Whether the value behind an entry is a quicklist (the only type with views).
pub(crate) fn is_quicklist(ty: ObjType, enc: Encoding) -> bool {
    ty == ObjType::List && enc == Encoding::Quicklist
}

/// The node count of the quicklist at `value` (the `ql->len` term of
/// `lazyfreeGetFreeEffort`).
///
/// # Safety
/// `value` is a live quicklist header; the count is a read-only load.
pub(crate) unsafe fn quicklist_node_count(value: NonNull<u8>) -> usize {
    // SAFETY: by the contract; `node_count` only reads the header.
    unsafe { Quicklist::borrow_raw(value.as_ptr()).node_count() }
}

/// Copies the spine of the quicklist at `value`, opens a slot and stores its tag in the list.
///
/// # Safety
/// `value` is a live quicklist header that nobody writes for the call: on the thread build
/// the caller holds its SNAP_CLAIM (version below the epoch); on the default build the
/// executor owns the list exclusively.
pub(crate) unsafe fn attach_view(
    value: NonNull<u8>,
    key: &[u8],
    expire: Option<i64>,
    db: u32,
    open: &std::sync::Arc<std::sync::atomic::AtomicUsize>,
) -> ListView {
    // SAFETY: by the contract the list is live and unwritten; both calls are `&self`.
    let ql = unsafe { Quicklist::borrow_raw(value.as_ptr()) };
    let slot = encodings::quicklist::ViewSlot::open(ql.view_spine());
    // Upper bound, computed here while the spine is copied (not under the sink lock): the
    // payload plus up to 32 framing bytes per node (container id, length prefixes and a
    // possible LZF header; the wire form is never larger than the uncompressed payload),
    // plus the node-count prefix, the key and the head. The head allowance (+64) also
    // covers the KSS length prefix and metadata, so the estimate is a true bound for an
    // empty (`n == 0`) list in every format.
    let est = slot.spine().payload_bytes()
        + slot.spine().node_count() * 32
        + key.len()
        + 64
        + if expire.is_some() { 9 } else { 0 };
    ql.set_view_tag(slot.tag());
    open.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
    ListView {
        slot,
        key: key.into(),
        expire,
        db,
        est,
        _open: OpenGuard(std::sync::Arc::clone(open)),
    }
}

/// Whether the quicklist at `value` still carries a live view tag: a previous snapshot's
/// writer may still read its leaves. A new view must never overwrite a live tag (I1: a
/// shared entry has exactly one slot), so the caller leaves the entry unvisited (traversal)
/// or records it whole (write hook) instead of attaching.
///
/// # Safety
/// `value` is a live quicklist header.
pub(crate) unsafe fn has_live_view(value: NonNull<u8>) -> bool {
    // SAFETY: by the contract; a read-only load.
    unsafe { Quicklist::borrow_raw(value.as_ptr()) }.has_live_view()
}

#[cfg(feature = "snapshot-thread")]
/// For a visited quicklist, whether or not its view slot is still open: takes the value out
/// of the entry and drops it here, on the executor. That is O(nodes): the leaves the view still shares become
/// orphans of its slot, the private ones are freed. Returns whether it did (the entry is then
/// a shell with no value). The reader would otherwise do the same when it frees the entry, but
/// the executor would wait for it behind the view serialisation (ADR-0008, review 2b H1).
///
/// The caller is the executor and the entry is visited (`version >= epoch`): the reader
/// never reads its value.
pub(crate) fn drop_viewed_quicklist(entry: crate::entry::EntryPtr) -> bool {
    if entry.is_string() || !is_quicklist(entry.obj_type(), entry.encoding()) {
        return false;
    }
    // A shell whose value was taken (RENAME, MOVE) has nothing left to drop.
    if entry.value_ptr_opt().is_none() {
        return false;
    }
    let value = entry.detach_value();
    // SAFETY: dropping the value here is sound whether or not its view is still open. The
    // entry is visited (`version >= epoch`, set after the claim tag CAS), so the reader never
    // reads this value again: it reads only its spine copy, whose leaves are B_SHARED (the
    // list's Drop marks them first) or already orphaned. If the slot has finished, nobody
    // reads the leaves and the list's Drop frees them; if it is open, they become orphans of
    // the slot. Private leaves were never in the spine. Retiring the value whole instead
    // would make the retire limit wait for a reader that is busy encoding another list
    // (review 2c, residual stall: 45 ms for a 40 MB DEL).
    // The entry gave up its quicklist to us, which is not used again; the list's own Drop marks
    // and orphans the shared leaves.
    unsafe { crate::value::ops_for(entry.obj_type(), entry.encoding()).free(value) };
    true
}

/// `ensure_marked` for the quicklist at `value` (executor, or the exclusive owner of a
/// retired list).
///
/// # Safety
/// `value` is a live quicklist header that the caller may write (exclusive access).
pub(crate) unsafe fn mark_list(value: NonNull<u8>) {
    // SAFETY: by the contract.
    unsafe { Quicklist::borrow_raw_mut(value.as_ptr()) }.ensure_marked();
}

/// A view is written by the snapshot writer thread, node by node from the spine copy alone (the
/// live list is never read), straight into its output (ADR-0008 step 5b). Dropping it after the
/// write closes the slot and frees its orphans. Both builds share this writer path.
impl crate::StreamedRecord for ListView {
    fn db(&self) -> u32 {
        self.db
    }
    fn key(&self) -> &[u8] {
        &self.key
    }
    fn expire(&self) -> Option<i64> {
        self.expire
    }
    fn type_byte(&self) -> u8 {
        RDB_TYPE_LIST_QUICKLIST_2
    }
    fn estimated_bytes(&self) -> usize {
        self.est
    }
    fn write_body(
        &self,
        emit: &mut dyn FnMut(&[u8]) -> std::io::Result<()>,
    ) -> std::io::Result<()> {
        let mut scratch = Vec::new();
        rdb_length(&mut scratch, self.slot.spine().node_count());
        emit(&scratch)?;
        // SAFETY: the slot was opened before its tag was stored (`attach_view`), the list is
        // marked before its first write (every mutator marks), the tag is never overwritten
        // while the slot is open (`set_view_tag` asserts it), and `self` owns the slot, which
        // stays open until `self` is dropped, so this holds on whichever thread calls.
        for node in unsafe { self.slot.nodes() } {
            scratch.clear();
            rdb_save_node(&mut scratch, &node, rdb_compression());
            emit(&scratch)?;
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------------------
// Values
// ---------------------------------------------------------------------------------------

/// An element as bytes (an integer entry as its decimal text).
pub fn value_to_vec(value: ListValue<'_>) -> Vec<u8> {
    match value {
        ListValue::Str(s) => s.to_vec(),
        ListValue::Int(n) => n.to_string().into_bytes(),
    }
}

// port of valkey-9.1.2 listpack.c:lpCompare
// port of valkey-9.1.2 quicklist.c:quicklistCompare
/// Whether the element equals `s`: strings byte for byte, an integer entry when `s` is the
/// canonical text of the same integer.
pub fn value_eq(value: ListValue<'_>, s: &[u8]) -> bool {
    match value {
        ListValue::Str(v) => v == s,
        ListValue::Int(n) => lp::string2ll(s) == Some(n),
    }
}

/// A new, empty list in listpack encoding (`createListListpackObject`).
pub fn new_list_object() -> OwnedObject {
    ensure_registered();
    let zl = lp::lp_new(0);
    let zl = NonNull::new(zl)
        .unwrap_or_else(|| std::alloc::handle_alloc_error(std::alloc::Layout::new::<u8>()));
    // SAFETY: a fresh listpack, owned by nothing else, of the registered layout.
    unsafe { OwnedObject::from_raw(ObjType::List, Encoding::Listpack, zl) }
}

/// A new quicklist with the configured fill and compress depth (`quicklistNew(
/// server.list_max_listpack_size, server.list_compress_depth)`), for a loader to fill.
pub fn new_quicklist() -> Quicklist {
    Quicklist::new(max_listpack_size(), compress_depth())
}

/// Wraps a quicklist into a list object, then applies `listTypeTryConversion(o,
/// LIST_CONV_AUTO)`: a quicklist that is one small node becomes a listpack.
pub fn list_object_from_quicklist(ql: Quicklist) -> OwnedObject {
    ensure_registered();
    match try_convert_quicklist(ql, false) {
        Ok(zl) => {
            // SAFETY: the listpack was taken out of the dissolved quicklist; nothing else owns it.
            unsafe {
                OwnedObject::from_raw(
                    ObjType::List,
                    Encoding::Listpack,
                    NonNull::new_unchecked(zl),
                )
            }
        }
        Err(ql) => {
            // SAFETY: `into_raw` yields the header of a live quicklist, owned only by us.
            unsafe {
                OwnedObject::from_raw(
                    ObjType::List,
                    Encoding::Quicklist,
                    NonNull::new_unchecked(ql.into_raw()),
                )
            }
        }
    }
}

/// Wraps a quicklist into a list object *without* the automatic conversion: a list loaded
/// from an RDB_TYPE_LIST_ZIPLIST stays a quicklist however small (rdb.c sets
/// `OBJ_ENCODING_QUICKLIST` and does not call `listTypeTryConversion` there; it converts
/// later, on the first write that shrinks it).
pub fn list_object_from_quicklist_unconverted(ql: Quicklist) -> OwnedObject {
    ensure_registered();
    // SAFETY: `into_raw` yields the header of a live quicklist, owned only by us.
    unsafe {
        OwnedObject::from_raw(
            ObjType::List,
            Encoding::Quicklist,
            NonNull::new_unchecked(ql.into_raw()),
        )
    }
}

// port of valkey-9.1.2 t_list.c:listTypeTryConvertQuicklist
/// Dissolves `ql` into its listpack when it is one packed node within the (halved when
/// `shrinking`) limits; returns the quicklist unchanged otherwise.
fn try_convert_quicklist(ql: Quicklist, shrinking: bool) -> Result<*mut u8, Quicklist> {
    // A quicklist can be converted to listpack only if it has only one packed node.
    if ql.node_count() != 1 {
        return Err(ql);
    }
    let (mut sz_limit, mut count_limit) = qlist::node_limit(max_listpack_size());
    if shrinking {
        sz_limit /= 2;
        count_limit /= 2;
    }
    let ok = match ql.nodes().next() {
        Some(head) => {
            head.container() == Container::Packed
                && head.sz() <= sz_limit
                && ql.count() <= count_limit as usize
        }
        None => false,
    };
    if !ok {
        return Err(ql);
    }
    ql.into_single_listpack()
}

// ---------------------------------------------------------------------------------------
// Read access
// ---------------------------------------------------------------------------------------

enum Repr<'a> {
    Listpack(NonNull<u8>, PhantomData<&'a ()>),
    Quicklist(QuicklistRef<'a>),
}

/// A read handle on a list. It never mutates: a quicklist is read through its frozen API.
pub struct ListRef<'a> {
    repr: Repr<'a>,
}

/// Counters of a quicklist for `DEBUG OBJECT`.
#[derive(Clone, Copy, Debug)]
pub struct QuicklistInfo {
    pub nodes: usize,
    pub count: usize,
    pub fill: i32,
    pub compressed: bool,
    pub uncompressed_size: usize,
}

impl<'a> ListRef<'a> {
    /// # Safety
    /// `ptr` is the live value pointer of a list of encoding `enc`, valid and unmutated for
    /// `'a`.
    pub(crate) unsafe fn new(enc: Encoding, ptr: NonNull<u8>) -> Self {
        let repr = match enc {
            Encoding::Listpack => Repr::Listpack(ptr, PhantomData),
            Encoding::Quicklist => {
                // SAFETY: by the contract; the handle only reads.
                Repr::Quicklist(unsafe { Quicklist::borrow_raw(ptr.as_ptr()) })
            }
            other => panic!("a list cannot have the {other:?} encoding"),
        };
        Self { repr }
    }

    pub fn encoding(&self) -> Encoding {
        match self.repr {
            Repr::Listpack(..) => Encoding::Listpack,
            Repr::Quicklist(_) => Encoding::Quicklist,
        }
    }

    // port of valkey-9.1.2 t_list.c:listTypeLength
    pub fn len(&self) -> usize {
        match &self.repr {
            // SAFETY: a live listpack.
            Repr::Listpack(p, _) => unsafe { lp::lp_length(p.as_ptr()) },
            Repr::Quicklist(q) => q.count(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// O(1) bytes held by the list at the allocator's usable size.
    pub fn alloc_bytes(&self) -> usize {
        match &self.repr {
            // SAFETY: a live listpack.
            Repr::Listpack(p, _) => unsafe { lp::lp_alloc_bytes(p.as_ptr()) },
            Repr::Quicklist(q) => q.alloc_bytes(),
        }
    }

    /// The element at `index` (negative counts from the tail), or `None` out of range.
    // port of valkey-9.1.2 t_list.c:listTypeInitIterator (lindexCommand)
    pub fn get<'s>(&'s self, index: i64, scratch: &'s mut Scratch) -> Option<ListValue<'s>> {
        match &self.repr {
            Repr::Listpack(p, _) => {
                // SAFETY: a live listpack; `lp_seek` returns null or a valid entry.
                unsafe {
                    let e = lp::lp_seek(p.as_ptr(), index);
                    if e.is_null() {
                        None
                    } else {
                        Some(lp::lp_value(e))
                    }
                }
            }
            Repr::Quicklist(q) => q.frozen_get(index, scratch),
        }
    }

    /// Calls `f` for each element from index `start` (negative counts from the tail), moving
    /// towards the tail, or towards the head when `reverse`, until `f` returns false or the
    /// list ends. Reads only.
    pub fn iterate<F: FnMut(ListValue<'_>) -> bool>(&self, start: i64, reverse: bool, mut f: F) {
        match &self.repr {
            Repr::Listpack(p, _) => {
                let zl = p.as_ptr();
                // SAFETY: a live listpack; every entry pointer comes from lp_seek/next/prev.
                unsafe {
                    let mut e = lp::lp_seek(zl, start);
                    while !e.is_null() {
                        if !f(lp::lp_value(e)) {
                            return;
                        }
                        e = if reverse {
                            lp::lp_prev(zl, e)
                        } else {
                            lp::lp_next(zl, e)
                        };
                    }
                }
            }
            Repr::Quicklist(q) => {
                let mut scratch = Scratch::new();
                let direction = if reverse {
                    Direction::StartTail
                } else {
                    Direction::StartHead
                };
                let Some(mut it) = q.frozen_iter_at_idx(direction, start, &mut scratch) else {
                    return;
                };
                while let Some(v) = it.next() {
                    if !f(v) {
                        return;
                    }
                }
            }
        }
    }

    /// `count` elements starting at index `from`, towards the tail or (reverse) the head.
    // port of valkey-9.1.2 t_list.c:addListListpackRangeReply
    // port of valkey-9.1.2 t_list.c:addListQuicklistRangeReply
    pub fn range<F: FnMut(ListValue<'_>)>(&self, from: i64, count: usize, reverse: bool, mut f: F) {
        if count == 0 {
            return;
        }
        let mut left = count;
        self.iterate(from, reverse, |v| {
            f(v);
            left -= 1;
            left > 0
        });
    }

    /// Index of the first element equal to `s` scanning from the head, or from the tail when
    /// `reverse` (the index is still counted from the head).
    pub fn find(&self, s: &[u8], reverse: bool) -> Option<usize> {
        let len = self.len();
        let mut at = 0usize;
        let mut found = None;
        self.iterate(if reverse { -1 } else { 0 }, reverse, |v| {
            if value_eq(v, s) {
                found = Some(if reverse { len - at - 1 } else { at });
                return false;
            }
            at += 1;
            true
        });
        found
    }

    // port of valkey-9.1.2 t_list.c:listTypeTryConvertListpack
    /// Whether adding `add_bytes` bytes in `add_len` elements would convert this listpack to a
    /// quicklist (`quicklistNodeExceedsLimit`). False for a quicklist.
    pub fn would_convert_growing(&self, add_bytes: usize, add_len: usize) -> bool {
        match &self.repr {
            Repr::Listpack(p, _) => {
                // SAFETY: a live listpack.
                let (bytes, count) =
                    unsafe { (lp::lp_bytes(p.as_ptr()), lp::lp_length(p.as_ptr())) };
                qlist::node_exceeds_limit(
                    max_listpack_size(),
                    bytes + add_bytes,
                    (count + add_len) as u32,
                )
            }
            Repr::Quicklist(_) => false,
        }
    }

    // port of valkey-9.1.2 t_list.c:listTypeTryConvertQuicklist
    /// Whether `listTypeTryConversion(o, LIST_CONV_SHRINKING)` would turn this quicklist into a
    /// listpack. False for a listpack.
    pub fn would_convert_shrinking(&self) -> bool {
        let Repr::Quicklist(q) = &self.repr else {
            return false;
        };
        if q.node_count() != 1 {
            return false;
        }
        let (sz_limit, count_limit) = qlist::node_limit(max_listpack_size());
        let (sz_limit, count_limit) = (sz_limit / 2, count_limit / 2);
        match q.nodes().next() {
            Some(head) => {
                head.container() == Container::Packed
                    && head.sz() <= sz_limit
                    && q.count() <= count_limit as usize
            }
            None => false,
        }
    }

    /// Counters of a quicklist (`None` for a listpack).
    pub fn quicklist_info(&self) -> Option<QuicklistInfo> {
        let Repr::Quicklist(q) = &self.repr else {
            return None;
        };
        Some(QuicklistInfo {
            nodes: q.node_count(),
            count: q.count(),
            fill: q.fill(),
            compressed: q.compress_depth() != 0,
            uncompressed_size: q.nodes().map(|n| n.sz()).sum(),
        })
    }

    // port of valkey-9.1.2 object.c:objectComputeSize
    /// The size `objectComputeSize` gives for a list whose object header (`zmalloc_size(o)`) is
    /// `base`, as Valkey would report it
    /// (`MEMORY USAGE` is a documented estimate, and this keeps it comparable): the listpack
    /// block at its jemalloc size class, or, for a quicklist, `sizeof(quicklist)` (40) plus the
    /// sampled average over `sample_size` nodes of `sizeof(quicklistNode)` (40) and the size
    /// class of the node's entry, times the node count. The classes are the reference build's
    /// (8-byte quantum), computed from the sizes, not read from this process's allocator, and
    /// the struct sizes are Valkey's: FerroKV's own nodes are 32 bytes and its header 64, see
    /// [`ListRef::alloc_bytes`] for the real figure.
    pub fn memory_usage(&self, base: usize, sample_size: usize) -> usize {
        // sizeof(quicklist) and sizeof(quicklistNode) of valkey-9.1.2.
        const SIZEOF_QUICKLIST: usize = 40;
        const SIZEOF_QUICKLIST_NODE: usize = 40;
        // sizeof(quicklistLZF): the length word before the compressed bytes.
        const SIZEOF_QUICKLIST_LZF: usize = 8;
        match &self.repr {
            // SAFETY: a live listpack.
            Repr::Listpack(p, _) => base + crate::size_class(unsafe { lp::lp_bytes(p.as_ptr()) }),
            Repr::Quicklist(q) => {
                let mut asize = base + SIZEOF_QUICKLIST;
                let (mut elesize, mut samples) = (0usize, 0usize);
                for node in q.nodes() {
                    let entry = match node.encoding() {
                        NodeEncoding::Lzf => SIZEOF_QUICKLIST_LZF + node.stored().len(),
                        NodeEncoding::Raw => node.stored().len(),
                    };
                    elesize += SIZEOF_QUICKLIST_NODE + crate::size_class(entry);
                    samples += 1;
                    if samples >= sample_size {
                        break;
                    }
                }
                if samples > 0 {
                    // `asize += (double)elesize / samples * ql->len`: the sum is made in
                    // floating point and truncated once, which can differ by one from
                    // truncating the product first.
                    asize = (asize as f64 + elesize as f64 / samples as f64 * q.node_count() as f64)
                        as usize;
                }
                asize
            }
        }
    }

    /// A frozen iterator over a quicklist (used by tests and the digest).
    pub fn quicklist_iter<'s>(
        &'s self,
        direction: Direction,
        scratch: &'s mut Scratch,
    ) -> Option<FrozenIter<'s>> {
        match &self.repr {
            Repr::Quicklist(q) => Some(q.frozen_iter(direction, scratch)),
            Repr::Listpack(..) => None,
        }
    }
}

// ---------------------------------------------------------------------------------------
// Write access
// ---------------------------------------------------------------------------------------

/// Write access to a list, valid for the life of the handle. Obtained only through
/// [`Db::write_object`], so the snapshot rule has been applied: the list is writable (cloned
/// into a new entry, or recorded under its SNAP_CLAIM, when a snapshot had not visited it).
/// Dropping it settles the database's byte count.
pub struct ListWrite<'a> {
    w: ObjWrite<'a>,
}

impl<'a> ListWrite<'a> {
    pub(crate) fn new(w: ObjWrite<'a>) -> Self {
        debug_assert_eq!(w.ty(), ObjType::List);
        Self { w }
    }

    /// A read view of the list.
    pub fn as_ref(&self) -> ListRef<'_> {
        // SAFETY: the write handle owns the entry for its lifetime, `&self` excludes mutation
        // for the view's.
        unsafe { ListRef::new(self.w.enc(), self.w.value()) }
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
        // A null result is an allocation failure (or a 4 GiB listpack); Valkey aborts.
        let Some(new) = NonNull::new(new) else {
            std::alloc::handle_alloc_error(std::alloc::Layout::new::<u8>());
        };
        if new != self.w.value() {
            self.w.set_value(new);
        }
    }

    fn qlm(&mut self) -> QuicklistMut<'_> {
        self.w.assert_writable();
        debug_assert_eq!(self.w.enc(), Encoding::Quicklist);
        // SAFETY: the entry owns a live quicklist for the handle's life, writable (the
        // snapshot rule ran), and the borrow of `self` excludes any other access.
        unsafe { Quicklist::borrow_raw_mut(self.w.value().as_ptr()) }
    }

    // port of valkey-9.1.2 t_list.c:listTypeTryConvertListpack
    /// `listTypeTryConversionAppend`: converts a listpack to a quicklist when `add_len`
    /// elements of `add_bytes` bytes in total would exceed the listpack limits.
    pub fn try_convert_growing(&mut self, add_bytes: usize, add_len: usize) {
        if !self.as_ref().would_convert_growing(add_bytes, add_len) {
            return;
        }
        self.w.assert_writable();
        let zl = self.lp();
        let mut ql = new_quicklist();
        // SAFETY: `zl` is a live listpack that the quicklist takes ownership of (or that is
        // freed here when empty); the entry is re-pointed at the quicklist right below.
        unsafe {
            if lp::lp_length(zl) > 0 {
                ql.append_listpack(zl);
            } else {
                lp::lp_free(zl);
            }
            let raw = NonNull::new_unchecked(ql.into_raw());
            self.w.adopt(Encoding::Quicklist, raw);
        }
    }

    // port of valkey-9.1.2 t_list.c:listTypeTryConvertQuicklist
    /// `listTypeTryConversion(o, LIST_CONV_SHRINKING)`: a quicklist that is one small node
    /// (below half the limits) becomes a listpack again.
    pub fn try_convert_shrinking(&mut self) {
        if !self.as_ref().would_convert_shrinking() {
            return;
        }
        self.w.assert_writable();
        // SAFETY: the entry owns the quicklist; `into_single_listpack` takes the listpack out
        // and releases the shell, so the entry is re-pointed at the listpack without freeing.
        unsafe {
            let ql = Quicklist::from_raw(self.w.value().as_ptr());
            match ql.into_single_listpack() {
                Ok(zl) => self.w.adopt(Encoding::Listpack, NonNull::new_unchecked(zl)),
                Err(ql) => {
                    let _ = ql.into_raw();
                }
            }
        }
    }

    // port of valkey-9.1.2 t_list.c:listTypePush
    /// Pushes `value` at the head or tail. The caller has validated the size.
    pub fn push(&mut self, end: End, value: &[u8]) -> Result<(), ElementTooLarge> {
        self.w.assert_writable();
        match self.w.enc() {
            Encoding::Quicklist => self.qlm().push(value, end),
            _ => {
                if value.len() >= MAX_ELEMENT_SIZE {
                    return Err(ElementTooLarge);
                }
                // SAFETY: a live listpack; `value` is not part of it.
                let new = unsafe {
                    match end {
                        End::Head => lp::lp_prepend(self.lp(), value),
                        End::Tail => lp::lp_append(self.lp(), value),
                    }
                };
                self.set_lp(new);
                Ok(())
            }
        }
    }

    // port of valkey-9.1.2 t_list.c:listTypePop
    /// Removes the head or tail element and returns `f` of it.
    pub fn pop_with<R>(&mut self, end: End, f: impl FnOnce(ListValue<'_>) -> R) -> Option<R> {
        self.w.assert_writable();
        match self.w.enc() {
            Encoding::Quicklist => self.qlm().pop_with(end, f),
            _ => {
                let zl = self.lp();
                // SAFETY: a live listpack; the entry pointer comes from lp_first/last and is
                // read before the delete.
                unsafe {
                    let p = match end {
                        End::Head => lp::lp_first(zl),
                        End::Tail => lp::lp_last(zl),
                    };
                    if p.is_null() {
                        return None;
                    }
                    let r = f(lp::lp_value(p));
                    let new = lp::lp_delete(zl, p, ptr::null_mut());
                    self.set_lp(new);
                    Some(r)
                }
            }
        }
    }

    /// Removes the head or tail element and returns it as bytes.
    pub fn pop(&mut self, end: End) -> Option<Vec<u8>> {
        self.pop_with(end, value_to_vec)
    }

    // port of valkey-9.1.2 t_list.c:listTypeReplaceAtIndex
    /// Replaces the element at `index` (negative counts from the tail). `Ok(false)` when out
    /// of range, with nothing changed.
    pub fn replace_at_index(&mut self, index: i64, value: &[u8]) -> Result<bool, ElementTooLarge> {
        self.w.assert_writable();
        match self.w.enc() {
            Encoding::Quicklist => self.qlm().replace_at_index(index, value),
            _ => {
                if value.len() >= MAX_ELEMENT_SIZE {
                    return Err(ElementTooLarge);
                }
                let zl = self.lp();
                // SAFETY: a live listpack; `p` comes from lp_seek.
                unsafe {
                    let mut p = lp::lp_seek(zl, index);
                    if p.is_null() {
                        return Ok(false);
                    }
                    let new = lp::lp_replace(zl, &mut p, value);
                    self.set_lp(new);
                }
                Ok(true)
            }
        }
    }

    // port of valkey-9.1.2 t_list.c:listTypeInsert
    /// Inserts `value` before or after the element at `index`, which must exist.
    pub fn insert_at(
        &mut self,
        index: i64,
        value: &[u8],
        after: bool,
    ) -> Result<(), ElementTooLarge> {
        self.w.assert_writable();
        match self.w.enc() {
            Encoding::Quicklist => {
                let mut ql = self.qlm();
                let mut it = ql
                    .iter_entry_at_idx(index)
                    .expect("the pivot index is in range");
                if after {
                    it.insert_after_current(value)
                } else {
                    it.insert_before_current(value)
                }
            }
            _ => {
                if value.len() >= MAX_ELEMENT_SIZE {
                    return Err(ElementTooLarge);
                }
                let zl = self.lp();
                // SAFETY: a live listpack; `p` comes from lp_seek; `value` is not part of it.
                unsafe {
                    let p = lp::lp_seek(zl, index);
                    assert!(!p.is_null(), "the pivot index is in range");
                    let new = lp::lp_insert_string(
                        zl,
                        value,
                        p,
                        if after { Where::After } else { Where::Before },
                        ptr::null_mut(),
                    );
                    self.set_lp(new);
                }
                Ok(())
            }
        }
    }

    // port of valkey-9.1.2 t_list.c:listTypeDelRange
    /// Deletes up to `count` elements starting at `start` (negative counts from the tail).
    pub fn del_range(&mut self, start: i64, count: i64) {
        self.w.assert_writable();
        match self.w.enc() {
            Encoding::Quicklist => {
                self.qlm().del_range(start, count);
            }
            _ => {
                // SAFETY: a live listpack.
                let new = unsafe { lp::lp_delete_range(self.lp(), start, count.max(0) as u64) };
                self.set_lp(new);
            }
        }
    }

    // port of valkey-9.1.2 t_list.c:lremCommand
    // port of valkey-9.1.2 t_list.c:listTypeDelete
    /// Removes the elements equal to `s`, scanning from the head or (`from_tail`) the tail,
    /// at most `limit` of them (0 for all). Returns how many were removed.
    pub fn remove_equal(&mut self, s: &[u8], limit: usize, from_tail: bool) -> usize {
        self.w.assert_writable();
        let mut removed = 0usize;
        match self.w.enc() {
            Encoding::Quicklist => {
                let mut ql = self.qlm();
                let direction = if from_tail {
                    Direction::StartTail
                } else {
                    Direction::StartHead
                };
                let start = if from_tail { -1 } else { 0 };
                let Some(mut it) = ql.iter_at_idx(direction, start) else {
                    return 0;
                };
                while it.next().is_some() {
                    if it.compare_current(s) {
                        it.del_current();
                        removed += 1;
                        if limit != 0 && removed == limit {
                            break;
                        }
                    }
                }
            }
            _ => {
                let mut zl = self.lp();
                // The iterator of the listpack encoding always points at the entry after the
                // current one in its direction (`li->lpi`).
                // SAFETY: a live listpack; every pointer comes from lp_seek/next/prev/delete
                // on the current block.
                unsafe {
                    let mut lpi = lp::lp_seek(zl, if from_tail { -1 } else { 0 });
                    while !lpi.is_null() {
                        let cur = lpi;
                        lpi = if from_tail {
                            lp::lp_prev(zl, lpi)
                        } else {
                            lp::lp_next(zl, lpi)
                        };
                        if !lp::lp_compare(cur, s) {
                            continue;
                        }
                        let mut next = cur;
                        let new = lp::lp_delete(zl, cur, &mut next);
                        self.set_lp(new);
                        zl = self.lp();
                        // Update the position of the iterator depending on the direction.
                        if !from_tail {
                            lpi = next;
                        } else if !next.is_null() {
                            lpi = lp::lp_prev(zl, next);
                        } else {
                            // We deleted the last element: continue from the new last one.
                            lpi = lp::lp_last(zl);
                        }
                        removed += 1;
                        if limit != 0 && removed == limit {
                            break;
                        }
                    }
                }
            }
        }
        removed
    }

    /// `quicklistRepr` / `lpRepr` text for `DEBUG QUICKLIST` and `DEBUG LISTPACK`.
    pub fn repr(&mut self, full: bool) -> String {
        match self.w.enc() {
            Encoding::Quicklist => self.qlm().repr(full),
            // SAFETY: a live listpack.
            _ => unsafe { lp::lp_repr(self.lp()) },
        }
    }
}

// ---------------------------------------------------------------------------------------
// Db access
// ---------------------------------------------------------------------------------------

/// The result of [`Db::lookup_list_unless_due`].
pub enum ListLookup<'a> {
    Missing,
    /// The key's deadline has passed: the caller runs its own expiry path.
    Due,
    /// The key holds something that is not a list.
    WrongType,
    List(ListRef<'a>),
}

/// The result of [`Db::lookup_list_write_unless_due`].
pub enum ListWriteLookup<'a> {
    Missing,
    Due,
    WrongType,
    List(ListWrite<'a>),
}

impl Db {
    /// `lookupKey` for a list command, in one table probe: the key is missing, due, of
    /// another type, or a list (read-only view). The LRU word is refreshed when `touch`.
    // port of valkey-9.1.2 db.c:lookupKey (expireIfNeeded after the single dictFind)
    pub fn lookup_list_unless_due(
        &mut self,
        key: &[u8],
        touch: bool,
        is_due: impl FnOnce(i64) -> bool,
    ) -> ListLookup<'_> {
        let Some(entry) = self.keys.get(key) else {
            return ListLookup::Missing;
        };
        if entry.expire().is_some_and(is_due) {
            return ListLookup::Due;
        }
        if touch && !crate::no_touch() {
            entry.set_lru(crate::lru_clock(), self.lru_needs_cas());
        }
        if entry.obj_type() != ObjType::List {
            return ListLookup::WrongType;
        }
        // SAFETY: `&mut self` keeps the entry live and unmutated while the view lives.
        ListLookup::List(unsafe { ListRef::new(entry.encoding(), entry.value_ptr()) })
    }

    /// As [`Db::lookup_list_unless_due`] for a command that will write: the list comes back
    /// as a write handle, with the snapshot rule applied (cloned or recorded when a snapshot
    /// has not visited it yet). The LRU word is refreshed (`lookupKeyWrite`).
    // port of valkey-9.1.2 db.c:lookupKeyWrite
    pub fn lookup_list_write_unless_due(
        &mut self,
        key: &[u8],
        is_due: impl FnOnce(i64) -> bool,
    ) -> ListWriteLookup<'_> {
        let Some(entry) = self.keys.get(key) else {
            return ListWriteLookup::Missing;
        };
        if entry.expire().is_some_and(is_due) {
            return ListWriteLookup::Due;
        }
        if !crate::no_touch() {
            entry.set_lru(crate::lru_clock(), self.lru_needs_cas());
        }
        if entry.obj_type() != ObjType::List {
            return ListWriteLookup::WrongType;
        }
        ListWriteLookup::List(ListWrite::new(self.write_entry(key, entry)))
    }

    /// A read view of the list at `key` with no expiry check and no LRU update (DEBUG,
    /// digests, MEMORY USAGE).
    pub fn list_ref(&mut self, key: &[u8]) -> Result<Option<ListRef<'_>>, WrongType> {
        match self.keys.get(key) {
            None => Ok(None),
            Some(entry) if entry.obj_type() == ObjType::List => {
                // SAFETY: as in `lookup_list_unless_due`.
                Ok(Some(unsafe {
                    ListRef::new(entry.encoding(), entry.value_ptr())
                }))
            }
            Some(_) => Err(WrongType),
        }
    }

    /// A write handle on the list at `key`, with the snapshot rule applied.
    pub fn list_write(&mut self, key: &[u8]) -> Result<Option<ListWrite<'_>>, WrongType> {
        match self.keys.get(key) {
            None => Ok(None),
            Some(entry) if entry.obj_type() == ObjType::List => {
                Ok(Some(ListWrite::new(self.write_entry(key, entry))))
            }
            Some(_) => Err(WrongType),
        }
    }

    /// Creates an empty list at `key`, which must not exist, with no expire
    /// (`createListListpackObject` + `dbAdd`), and returns its write handle.
    pub fn list_create(&mut self, key: &[u8]) -> ListWrite<'_> {
        debug_assert!(self.keys.get(key).is_none());
        let obj = new_list_object();
        self.set_owned_object(key, obj, None);
        self.list_write(key)
            .expect("the key holds a list")
            .expect("the key was just created")
    }
}

// ---------------------------------------------------------------------------------------
// A tiny helper for tests and tools
// ---------------------------------------------------------------------------------------

/// Builds a list object of the given elements in the encoding the configured limits give.
pub fn list_object_of(elements: &[&[u8]]) -> OwnedObject {
    let mut ql = new_quicklist();
    for e in elements {
        ql.push(e, End::Tail).expect("element within limits");
    }
    if ql.count() == 0 {
        return new_list_object();
    }
    list_object_from_quicklist(ql)
}

// port of valkey-9.1.2 rdb.c:rdbLoadObject (RDB_TYPE_LIST_ZIPLIST) and
// rdb.c:_listZiplistEntryConvertAndValidate
/// Loads a legacy ziplist (RDB type 10, Redis <= 6.2) into `ql`: the blob is validated
/// (`ziplistValidateIntegrity`, deep) and every entry pushed to the tail, integers as their
/// decimal strings. `ql` may be left partly filled on `Err`; the caller drops it.
pub fn push_ziplist(ql: &mut Quicklist, zl: &[u8]) -> Result<(), &'static str> {
    let mut too_large = false;
    let ok = encodings::ziplist::validate_integrity(zl, true, |e| {
        let r = match e {
            encodings::ziplist::Entry::Str(s) => ql.push(s, End::Tail),
            encodings::ziplist::Entry::Int(v) => {
                let mut buf = [0u8; 24];
                let n = lp::ll2string(&mut buf, v);
                ql.push(&buf[..n], End::Tail)
            }
        };
        too_large = r.is_err();
        !too_large
    });
    if too_large {
        return Err("List element too large");
    }
    if ok {
        Ok(())
    } else {
        Err("List ziplist integrity check failed.")
    }
}

/// Entries per listpack node when a ziplist is split. A node counts at most [`MAX_NODE_ENTRIES`]
/// (65535); under Miri the split point is 100 so the interpreter can reach it.
pub(crate) const ZIPLIST_NODE_ENTRIES: usize = if cfg!(miri) { 100 } else { MAX_NODE_ENTRIES };

/// Owns the listpacks built so far while a ziplist is converted, so every exit frees them.
struct NodeBuilder {
    done: Vec<*mut u8>,
    cur: *mut u8,
    failed: bool,
}

impl Drop for NodeBuilder {
    fn drop(&mut self) {
        // SAFETY: every pointer in `done` and `cur` is a live listpack this builder owns.
        unsafe {
            for &n in &self.done {
                lp::lp_free(n);
            }
            if !self.cur.is_null() {
                lp::lp_free(self.cur);
            }
        }
    }
}

// port of valkey-9.1.2 rdb.c:rdbLoadObject (the ziplist branch of RDB_TYPE_LIST_QUICKLIST) and
// rdb.c:_ziplistEntryConvertAndValidate
/// Converts the ziplist `data` (a node of an RDB type 14 quicklist, untrusted) to listpack
/// nodes and appends them to `ql`. Valkey converts one ziplist to one listpack
/// (`lpNew(encoded_len)`, `lpAppend` per entry, `lpShrinkToFit`) and skips an empty one
/// silently (`Ok(false)`). A node here counts its entries in 16 bits, so a ziplist of more
/// than 65535 entries (legal in Redis with a positive `list-max-ziplist-size`) is split into
/// several nodes instead of refused; the list's contents and order are unchanged. Nothing is
/// appended to `ql` unless the whole ziplist validated.
pub fn append_ziplist_nodes(ql: &mut Quicklist, data: &[u8]) -> Result<bool, &'static str> {
    const OOM: &str = "Out of memory loading a quicklist node";
    let mut b = NodeBuilder {
        done: Vec::new(),
        cur: ptr::null_mut(),
        failed: false,
    };
    // Lower bound of the ziplist bytes already moved into finished nodes: a later node is
    // sized from what remains, not from the whole blob, so a split blob does not reserve
    // (node count x blob) bytes with a size-class allocator.
    let mut consumed = 0usize;
    let mut node_bytes = 0usize;
    let ok = encodings::ziplist::validate_integrity(data, true, |e| {
        // SAFETY: `b.cur` is null or a live listpack owned by `b`; lp_append* return the
        // (possibly moved) listpack, or null on OOM / overflow with the old block still live.
        unsafe {
            if b.cur.is_null() {
                b.cur = lp::lp_new(data.len().saturating_sub(consumed));
                if b.cur.is_null() {
                    b.failed = true;
                    return false;
                }
            }
            node_bytes += 2 + match e {
                encodings::ziplist::Entry::Str(s) => s.len(),
                encodings::ziplist::Entry::Int(_) => 0,
            };
            let next = match e {
                encodings::ziplist::Entry::Str(s) => lp::lp_append(b.cur, s),
                encodings::ziplist::Entry::Int(v) => lp::lp_append_integer(b.cur, v),
            };
            if next.is_null() {
                b.failed = true;
                return false;
            }
            b.cur = next;
            if lp::lp_length(b.cur) >= ZIPLIST_NODE_ENTRIES {
                let full = std::mem::replace(&mut b.cur, ptr::null_mut());
                // port of valkey-9.1.2 listpack.c:lpShrinkToFit, per node
                let shrunk = lp::lp_shrink_to_fit(full);
                if shrunk.is_null() {
                    b.cur = full;
                    b.failed = true;
                    return false;
                }
                b.done.push(shrunk);
                consumed += node_bytes;
                node_bytes = 0;
            }
        }
        true
    });
    if b.failed {
        return Err(OOM);
    }
    if !ok {
        return Err("Ziplist integrity check failed.");
    }
    if !b.cur.is_null() {
        let cur = std::mem::replace(&mut b.cur, ptr::null_mut());
        // SAFETY: a live listpack owned by `b`.
        let shrunk = unsafe { lp::lp_shrink_to_fit(cur) };
        if shrunk.is_null() {
            b.cur = cur;
            return Err(OOM);
        }
        b.done.push(shrunk);
    }
    let nodes = std::mem::take(&mut b.done);
    let appended = !nodes.is_empty();
    for n in nodes {
        // SAFETY: `n` is a live, non-empty listpack of at most MAX_NODE_ENTRIES entries that
        // the quicklist now owns (it was taken out of `b`).
        unsafe { ql.append_listpack(n) };
    }
    Ok(appended)
}

// port of valkey-9.1.2 rdb.c:rdbLoadObject (the packed-node branch of RDB_TYPE_LIST_QUICKLIST_2)
/// Appends the listpack `data` (read from an RDB file or a DUMP payload, so untrusted) to `ql`
/// as a packed node. The listpack is validated first (`lpValidateIntegrity`); an empty one is
/// skipped (`Ok(false)`); one with more than 65535 entries, whose node could not count them, is
/// refused, like any corrupt one.
pub fn append_packed_node(ql: &mut Quicklist, data: &[u8]) -> Result<bool, &'static str> {
    let zl = lp::lp_from_bytes(data);
    if zl.is_null() {
        return Err("Out of memory loading a quicklist node");
    }
    // SAFETY: `zl` is a fresh block holding a copy of `data`, readable for its length; it is
    // freed here unless the quicklist takes ownership at the end.
    unsafe {
        if !lp::lp_validate_integrity(zl, data.len(), None) {
            lp::lp_free(zl);
            return Err("Listpack integrity check failed.");
        }
        let entries = lp::lp_length(zl);
        if entries == 0 {
            lp::lp_free(zl);
            return Ok(false);
        }
        if entries > MAX_NODE_ENTRIES {
            lp::lp_free(zl);
            return Err("Quicklist node has too many entries");
        }
        ql.append_listpack(zl);
    }
    Ok(true)
}
