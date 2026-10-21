//! Spine views (ADR-0008): node-level copy-on-write of a quicklist for a snapshot.
//!
//! A *view* is a read-only copy of the list's 32-byte node spine ([`ViewSpine`]); the listpack,
//! LZF and plain entries stay shared with the live list. The live list is told about the view
//! by a 64-bit **tag** in its header ([`Quicklist::set_view_tag`]) and, before it is next
//! written, by [`Quicklist::ensure_marked`], which sets `B_SHARED` on every node. From then on
//! nothing writes, reallocs or frees a shared entry in place: the four primitives
//! (`lp_update_soft`, `listpack_merge`, `split_node`, `into_single_listpack`) copy a shared
//! packed leaf first (`unshare`), and every free of a node entry goes through `release_entry`,
//! which hands a shared entry to the [`OrphanSink`] instead of freeing it.
//!
//! # Where orphans go
//! This crate does not know the keyspace. A process registers one [`OrphanSink`] with
//! [`set_orphan_sink`] (once, at startup). The sink maps a tag to the snapshot's view slot:
//! * [`OrphanSink::is_live`]: the tag's epoch is the active snapshot's and the slot is not
//!   done. `unshare` copies a leaf only when this is true; with a stale tag the entry is
//!   private again and is written in place.
//! * [`OrphanSink::push`]: takes ownership of an [`Orphan`] (the slot keeps it until the view
//!   is serialised, then drops it, which frees it) or hands it back (`Err`) when the slot is
//!   done or stale; the caller then drops it, which frees it. The sink may be called from any
//!   thread (the executor, the snapshot reader, a background-free thread). It must not call
//!   back into the quicklist.
//!
//! An [`Orphan`] owns its allocation and frees it when dropped, so a sink can neither leak
//! nor double-free through the type system alone: dropping the slot's orphans is the free.
//! [`CollectingSink`] is a complete reference sink (used by the tests and a model for the
//! keyspace's).
//!
//! # Contracts the caller keeps (the keyspace, step 2 of ADR-0008)
//! * Attach order: build the [`ViewSpine`] from a quiescent list, register the slot with the
//!   sink so that `is_live(tag)` holds, then [`Quicklist::set_view_tag`] (Release).
//! * Call [`Quicklist::ensure_marked`] (executor only) before every write to, take of, or drop
//!   of a list that has a tag. (Drop marks as a backstop. A debug build asserts on a mutator
//!   that runs with a live tag on an unmarked list.)
//! * A [`ViewSpine`] is read ([`ViewSpine::nodes`]) only until its slot is done; the sink keeps
//!   every orphan until then, and a leaf that is still live is never freed or written in place.
use super::*;
use std::cell::Cell;
use std::sync::{Mutex, OnceLock};

// ---------------------------------------------------------------------------------------
// The tag
// ---------------------------------------------------------------------------------------

/// The tag of a view: `epoch << 32 | slot + 1`. `epoch` is the snapshot's (never 0, so that a
/// fresh list's `marked_epoch` of 0 never matches), `slot` is the sink's index of the view.
/// A tag of 0 means "no view".
pub const fn view_tag(epoch: u32, slot: u32) -> u64 {
    assert!(epoch != 0, "a view epoch must not be 0");
    assert!(slot != u32::MAX, "view slot out of range");
    ((epoch as u64) << 32) | (slot as u64 + 1)
}

/// The epoch of a tag (0 for the tag 0).
pub const fn tag_epoch(tag: u64) -> u32 {
    (tag >> 32) as u32
}

/// The slot of a tag, `None` for the tag 0.
pub const fn tag_slot(tag: u64) -> Option<u32> {
    let low = tag as u32;
    if low == 0 { None } else { Some(low - 1) }
}

// ---------------------------------------------------------------------------------------
// Orphans and the sink
// ---------------------------------------------------------------------------------------

/// The form of an entry, which decides how it is deallocated.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum OrphanKind {
    /// A listpack (`lp_free`).
    Packed,
    /// A plain element of this many bytes.
    Plain(usize),
    /// An LZF blob (`quicklistLZF`; its size is in its first word).
    Lzf,
}

thread_local! {
    /// (created, freed) orphans of this thread. A test aid (an orphan is created and freed on
    /// the same thread in single-threaded tests); the keyspace keeps its own atomic counters.
    static STATS: Cell<(usize, usize)> = const { Cell::new((0, 0)) };
}

/// The (created, freed) orphan counts of the calling thread: every [`Orphan`] built by this
/// thread, and every one dropped (freed) by it. For tests.
pub fn orphan_stats() -> (usize, usize) {
    STATS.try_with(Cell::get).unwrap_or((0, 0))
}

/// A node entry that the live list no longer owns but a view may still read. Dropping it
/// frees the entry; the [`OrphanSink`] keeps it until the view is done.
pub struct Orphan {
    ptr: *mut u8,
    kind: OrphanKind,
    bytes: usize,
}

// SAFETY: an Orphan is the unique owner of a heap allocation (nothing else may free or write
// it: the live node was repointed or released before the orphan was built), so moving it to
// another thread, which may then free it, is sound.
unsafe impl Send for Orphan {}

impl Orphan {
    /// # Safety
    /// `ptr` is a live entry of `kind` that the caller no longer owns or references for
    /// writing; `bytes` is what the live list had charged for it.
    pub(super) unsafe fn new(ptr: *mut u8, kind: OrphanKind, bytes: usize) -> Orphan {
        let _ = STATS.try_with(|s| s.set((s.get().0 + 1, s.get().1)));
        Orphan { ptr, kind, bytes }
    }
    /// Allocator-usable bytes of the entry (what the live list's counter lost).
    pub fn bytes(&self) -> usize {
        self.bytes
    }
    /// The address of the entry (for tests and diagnostics).
    pub fn addr(&self) -> usize {
        self.ptr.addr()
    }
}

impl Drop for Orphan {
    fn drop(&mut self) {
        // SAFETY: the orphan uniquely owns a live entry of exactly `kind` (see `new`).
        unsafe { free_entry_raw(self.ptr, self.kind) };
        let _ = STATS.try_with(|s| s.set((s.get().0, s.get().1 + 1)));
    }
}

impl std::fmt::Debug for Orphan {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Orphan({:?} {} B at {:#x})",
            self.kind,
            self.bytes,
            self.addr()
        )
    }
}

/// Where orphans go (see the module docs).
pub trait OrphanSink: Sync {
    /// Whether `tag` names a view that is still being read: its epoch is the active
    /// snapshot's and its slot is not done.
    fn is_live(&self, tag: u64) -> bool;
    /// Takes ownership of `orphan` for the view `tag`, or hands it back when the view is done
    /// or stale (the caller then drops it, freeing the entry).
    fn push(&self, tag: u64, orphan: Orphan) -> Result<(), Orphan>;
}

static SINK: OnceLock<&'static dyn OrphanSink> = OnceLock::new();

/// Registers the process-wide orphan sink. Only the first call succeeds; a later one returns
/// the sink that is already registered. Until one is registered no tag is live.
pub fn set_orphan_sink(sink: &'static dyn OrphanSink) -> Result<(), &'static dyn OrphanSink> {
    match SINK.set(sink) {
        Ok(()) => Ok(()),
        Err(_) => Err(SINK.get().copied().unwrap_or(sink)),
    }
}

pub(super) fn orphan_sink() -> Option<&'static dyn OrphanSink> {
    SINK.get().copied()
}

// ---------------------------------------------------------------------------------------
// Marking
// ---------------------------------------------------------------------------------------

/// `ensure_marked` on a raw header: when the tag is live and this list was not yet marked for
/// its epoch, sets `B_SHARED` on every node that has an entry (plain stores, executor only) and
/// records the epoch. Returns whether it walked.
pub(super) unsafe fn mark_if_needed(h: *mut Header) -> bool {
    // SAFETY: `h` is a live header owned (for writing) by the caller.
    unsafe {
        let tag = (*h).view.load(Ordering::Acquire);
        if tag == 0 {
            return false;
        }
        let epoch = tag_epoch(tag);
        if (*h).marked_epoch == epoch {
            return false;
        }
        // Whatever the answer, this epoch is settled for this list: a stale tag stays stale.
        (*h).marked_epoch = epoch;
        if !orphan_sink().is_some_and(|s| s.is_live(tag)) {
            return false;
        }
        let mut n = (*h).head;
        while !n.is_null() {
            if !(*n).entry.is_null() {
                n_set_flag(n, B_SHARED, true);
            }
            n = (*n).next;
        }
        true
    }
}

/// Debug check run by every mutator: a list with a live tag must have been marked.
#[cfg(debug_assertions)]
pub(super) unsafe fn debug_assert_marked(h: *mut Header) {
    // SAFETY: `h` is a live header.
    unsafe {
        let tag = (*h).view.load(Ordering::Acquire);
        if tag != 0 && (*h).marked_epoch != tag_epoch(tag) {
            debug_assert!(
                !orphan_sink().is_some_and(|s| s.is_live(tag)),
                "quicklist: written with a live view but not marked (ensure_marked)"
            );
        }
    }
}

// ---------------------------------------------------------------------------------------
// ViewSpine
// ---------------------------------------------------------------------------------------

/// How a node is written to an RDB file, see [`NodeView::save_form`].
#[derive(Debug)]
pub enum SaveForm<'a> {
    /// The in-memory LZF blob, written as is, with the uncompressed size.
    Lzf { blob: &'a [u8], sz: usize },
    /// The raw listpack or plain element bytes.
    Raw(&'a [u8]),
}

/// The read-only copy of a list's node spine (links nulled; `entry`, `sz` and `bits` as they
/// were), 32 bytes per node. Reading it yields exactly the list as it was when it was copied,
/// provided the entries it points at stay alive and unwritten, which the shared-leaf protocol
/// guarantees until the owning slot is done.
pub struct ViewSpine {
    nodes: Box<[Node]>,
    count: usize,
}

// SAFETY: the spine is plain data (copied nodes) that is never written after construction;
// the entries it points at are only read, and the protocol keeps them alive and unwritten
// until the slot is done (module docs). Dropping a ViewSpine frees only the spine.
unsafe impl Send for ViewSpine {}
// SAFETY: as above; shared access is read-only.
unsafe impl Sync for ViewSpine {}

impl ViewSpine {
    /// Number of nodes.
    pub fn node_count(&self) -> usize {
        self.nodes.len()
    }
    /// Number of entries in the list when it was copied.
    pub fn count(&self) -> usize {
        self.count
    }
    /// The nodes, head to tail, without decompressing anything (a slice walk, no links).
    ///
    /// # Safety
    /// The view's slot is not done: every entry of the spine is still alive and unwritten
    /// (it is a live shared leaf, or an orphan the sink still holds).
    pub unsafe fn nodes(&self) -> NodeViews<'_> {
        NodeViews::slice(&self.nodes)
    }
    /// Addresses of the spine's entries (for tests: each must be a live node's entry or an
    /// orphan, invariants I1 and I3).
    pub fn entry_addrs(&self) -> Vec<usize> {
        self.nodes
            .iter()
            .filter(|n| !n.entry.is_null())
            .map(|n| n.entry.addr())
            .collect()
    }
}

impl Quicklist {
    /// Copies the node spine (links nulled) into a [`ViewSpine`]: a read-only walk, O(nodes),
    /// 32 bytes per node. It reads no entry and writes nothing.
    pub fn view_spine(&self) -> ViewSpine {
        // INVARIANT: &self method; read-only (no write to any node, link or counter).
        // SAFETY: live list; read-only walk.
        unsafe {
            let h = self.hp();
            let mut nodes = Vec::with_capacity((*h).len);
            let mut n = (*h).head;
            while !n.is_null() {
                nodes.push(Node {
                    prev: ptr::null_mut(),
                    next: ptr::null_mut(),
                    entry: (*n).entry,
                    sz: (*n).sz,
                    bits: (*n).bits,
                });
                n = (*n).next;
            }
            ViewSpine {
                nodes: nodes.into_boxed_slice(),
                count: (*h).count,
            }
        }
    }

    /// The list's view tag (0: none).
    pub fn view_tag(&self) -> u64 {
        // INVARIANT: &self method; read-only (an atomic load).
        // SAFETY: the header is live.
        unsafe { (*self.hp()).view.load(Ordering::Acquire) }
    }

    /// Stores the view tag (Release). The caller has copied the spine and registered the slot
    /// first; the list must be marked ([`Quicklist::ensure_marked`]) before it is written.
    pub fn set_view_tag(&self, tag: u64) {
        // INVARIANT: &self method; the only write is an atomic store to the `view` tag.
        // SAFETY: the header is live; the tag is atomic.
        unsafe { (*self.hp()).view.store(tag, Ordering::Release) }
    }

    /// `ensure_marked` (ADR-0008): if the tag is live and this list has not been marked for the
    /// tag's epoch, sets `B_SHARED` on every node (plain stores) and records the epoch. The
    /// executor calls it before it writes, takes or drops a list that may have a view.
    /// O(nodes) once per list per snapshot; one load and compare otherwise. Returns whether it
    /// walked.
    pub fn ensure_marked(&mut self) -> bool {
        // SAFETY: `&mut self` is the executor's exclusive access to the list's nodes.
        unsafe { mark_if_needed(self.hp()) }
    }

    /// Addresses of the entries of the live nodes, head to tail (for tests).
    pub fn entry_addrs(&self) -> Vec<usize> {
        // INVARIANT: &self method; read-only (no write to any node, link or counter).
        // SAFETY: live list; read-only walk.
        unsafe {
            let mut out = vec![];
            let mut n = (*self.hp()).head;
            while !n.is_null() {
                if !(*n).entry.is_null() {
                    out.push((*n).entry.addr());
                }
                n = (*n).next;
            }
            out
        }
    }

    /// How many nodes currently have `B_SHARED` set (for tests).
    pub fn shared_node_count(&self) -> usize {
        // INVARIANT: &self method; read-only (no write to any node, link or counter).
        // SAFETY: live list; read-only walk.
        unsafe {
            let mut c = 0;
            let mut n = (*self.hp()).head;
            while !n.is_null() {
                c += n_flag(n, B_SHARED) as usize;
                n = (*n).next;
            }
            c
        }
    }
}

// ---------------------------------------------------------------------------------------
// A reference sink
// ---------------------------------------------------------------------------------------

struct SinkSlot {
    epoch: u32,
    done: bool,
    orphans: Vec<Orphan>,
}

/// A complete [`OrphanSink`] that keeps each view's orphans in a vector until
/// [`CollectingSink::finish`]. Used by the tests; the keyspace's `ViewSlot` does the same under
/// its own mutex.
pub struct CollectingSink {
    slots: Mutex<Vec<SinkSlot>>,
}

static COLLECTING: OnceLock<CollectingSink> = OnceLock::new();

impl CollectingSink {
    /// The process-wide instance, registered as the orphan sink on first use. (Panics if some
    /// other sink was registered first.)
    pub fn global() -> &'static CollectingSink {
        let s = COLLECTING.get_or_init(|| CollectingSink {
            slots: Mutex::new(Vec::new()),
        });
        match set_orphan_sink(s) {
            Ok(()) => {}
            Err(other) => assert!(
                std::ptr::addr_eq(other as *const dyn OrphanSink, s as *const CollectingSink),
                "another orphan sink is registered"
            ),
        }
        s
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Vec<SinkSlot>> {
        self.slots.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Opens a view slot and returns its tag (a new epoch each time).
    pub fn open(&self) -> u64 {
        let mut slots = self.lock();
        let slot = slots.len() as u32;
        let epoch = slot + 1;
        slots.push(SinkSlot {
            epoch,
            done: false,
            orphans: Vec::new(),
        });
        view_tag(epoch, slot)
    }

    /// Addresses of the orphans pushed to `tag` so far.
    pub fn orphan_addrs(&self, tag: u64) -> Vec<usize> {
        let slots = self.lock();
        match tag_slot(tag).and_then(|s| slots.get(s as usize)) {
            Some(s) => s.orphans.iter().map(Orphan::addr).collect(),
            None => vec![],
        }
    }

    /// Marks the view done and returns its orphans (dropping them frees them). A later push
    /// for this tag is refused, and the tag is no longer live.
    pub fn finish(&self, tag: u64) -> Vec<Orphan> {
        let mut slots = self.lock();
        match tag_slot(tag).and_then(|s| slots.get_mut(s as usize)) {
            Some(s) => {
                s.done = true;
                std::mem::take(&mut s.orphans)
            }
            None => vec![],
        }
    }
}

impl OrphanSink for CollectingSink {
    fn is_live(&self, tag: u64) -> bool {
        let slots = self.lock();
        match tag_slot(tag).and_then(|s| slots.get(s as usize)) {
            Some(s) => s.epoch == tag_epoch(tag) && !s.done,
            None => false,
        }
    }
    fn push(&self, tag: u64, orphan: Orphan) -> Result<(), Orphan> {
        let mut slots = self.lock();
        match tag_slot(tag).and_then(|s| slots.get_mut(s as usize)) {
            Some(s) if s.epoch == tag_epoch(tag) && !s.done => {
                s.orphans.push(orphan);
                Ok(())
            }
            _ => Err(orphan),
        }
    }
}

#[cfg(test)]
mod tests;
