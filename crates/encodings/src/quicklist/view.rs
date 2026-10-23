//! Spine views (ADR-0008): node-level copy-on-write of a quicklist for a snapshot.
//!
//! A *view* is a read-only copy of the list's 32-byte node spine ([`ViewSpine`]); the listpack,
//! LZF and plain entries stay shared with the live list. The live list is told about the view
//! by a 64-bit **tag** in its header ([`Quicklist::set_view_tag`]) and, before it is next
//! written, by [`Quicklist::ensure_marked`], which sets `B_SHARED` on every node. From then on
//! nothing writes, reallocs or frees a shared entry in place: the four primitives
//! (`lp_update_soft`, `listpack_merge`, `split_node`, `into_single_listpack`) copy a shared
//! packed leaf first (`unshare`), and every free of a node entry goes through `release_entry`,
//! which hands a shared entry to the view's [`ViewSlot`] instead of freeing it.
//!
//! # Where orphans go: the registry
//! `encodings` owns a process-wide **registry** of view slots; there is no sink to install and
//! nothing for the keyspace to implement. The snapshot owner turns a [`ViewSpine`] into a
//! [`ViewSlot`] with [`ViewSlot::open`], which takes a fresh *epoch* from a global `AtomicU32`
//! (never 0, never reused in the life of the process) and a registry index. The slot's **tag**
//! ([`ViewSlot::tag`]) encodes `(epoch, generation, index)`. A lookup succeeds only when the
//! index names a slot that is open *and* whose epoch and generation both equal the tag's, so a
//! stale tag (the slot was finished, even if its index was reused by another owner), a foreign
//! tag or a forged one is never live. Two keyspaces or snapshot owners in one process therefore
//! never see each other's orphans, whatever their slot indices.
//! * `unshare` copies a leaf only when the list's tag is live; with a tag that is not live
//!   (no slot was ever opened, or it was finished) the entry is private again and is written
//!   in place, exactly as for a list with no view at all. There is no "registry not set up"
//!   state to get wrong: with no slot open, no tag is live.
//! * Releasing a shared entry pushes an [`Orphan`] into the tag's slot, which keeps it until
//!   [`ViewSlot::finish`] (or drop); a push for a slot that is no longer live is refused and
//!   the caller frees the orphan. Any thread may push (the executor, the snapshot reader, a
//!   background-free thread). `push` does not call back into the quicklist and cannot panic
//!   (it reserves first and aborts on allocation failure), so an orphan under a view is never
//!   freed by an unwind.
//! * [`ViewSlot::finish`] closes the slot under the registry lock and hands the orphans back;
//!   dropping them (outside the lock) frees them. It consumes the slot, and
//!   [`ViewSlot::nodes`] borrows it, so a view can not be read after it is finished.
//!
//! An [`Orphan`] owns its allocation and frees it when dropped, so the registry can neither
//! leak nor double-free through the type system alone.
//!
//! # Contracts the caller keeps (the keyspace, step 2 of ADR-0008)
//! * Attach order: build the [`ViewSpine`] from a quiescent list, [`ViewSlot::open`] it, then
//!   [`Quicklist::set_view_tag`] (Release) with the slot's tag.
//! * Call [`Quicklist::ensure_marked`] (executor only) before every write to, take of, or drop
//!   of a list that has a tag. (Drop marks as a backstop.)
//! * A [`ViewSlot`] is read ([`ViewSlot::nodes`]) only while the list protocol holds for it;
//!   see the Safety contract there.
use super::*;
use std::cell::Cell;
use std::mem::ManuallyDrop;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU32, AtomicUsize};

// ---------------------------------------------------------------------------------------
// The tag
// ---------------------------------------------------------------------------------------

/// The tag of a view: `epoch << 32 | generation << 24 | index`. `epoch` comes from [`new_epoch`]
/// (never 0, so a tag is never 0 and a fresh list's `marked_epoch` of 0 never matches), the
/// generation counts reuses of the registry index, and the index is the slot's position in the
/// registry (below 2^24). A tag of 0 means "no view".
pub const fn view_tag(epoch: u32, generation: u8, index: u32) -> u64 {
    assert!(epoch != 0, "a view epoch must not be 0");
    assert!(index < MAX_SLOTS, "view slot index out of range");
    ((epoch as u64) << 32) | ((generation as u64) << 24) | index as u64
}

/// The most slots open at once.
const MAX_SLOTS: u32 = 1 << 24;

/// The epoch of a tag (0 for the tag 0).
pub const fn tag_epoch(tag: u64) -> u32 {
    (tag >> 32) as u32
}

/// The generation of a tag.
pub const fn tag_generation(tag: u64) -> u8 {
    (tag >> 24) as u8
}

/// The registry index of a tag, `None` for the tag 0.
pub const fn tag_slot(tag: u64) -> Option<u32> {
    if tag == 0 {
        None
    } else {
        Some((tag & (MAX_SLOTS as u64 - 1)) as u32)
    }
}

static EPOCH: AtomicU32 = AtomicU32::new(1);

/// A fresh epoch: unique across the process, never 0, never reused. Panics after 2^32 - 1
/// epochs (a process would have to open that many views).
pub fn new_epoch() -> u32 {
    let e = EPOCH
        .try_update(Ordering::Relaxed, Ordering::Relaxed, |e| e.checked_add(1))
        .expect("view epochs exhausted");
    debug_assert!(e != 0);
    e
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
/// frees the entry; the [`ViewSlot`] keeps it until the view is done.
pub struct Orphan {
    ptr: *mut u8,
    kind: OrphanKind,
    bytes: usize,
    /// Set when a slot took it: its bytes are then charged to `Category::SnapshotBuffer` and
    /// counted in the INFO orphan counters until it is dropped.
    charged: bool,
}

static ORPHAN_BYTES: AtomicUsize = AtomicUsize::new(0);
/// Orphans ever built and ever freed, process wide: a cold-path pair of relaxed counters that
/// lets a multi-threaded test check "freed exactly once" (created == freed once the dust settles).
static ORPHANS_CREATED: AtomicUsize = AtomicUsize::new(0);
static ORPHANS_FREED: AtomicUsize = AtomicUsize::new(0);

/// (created, freed) orphan counts of the whole process.
pub fn orphan_totals() -> (usize, usize) {
    (
        ORPHANS_CREATED.load(Ordering::Relaxed),
        ORPHANS_FREED.load(Ordering::Relaxed),
    )
}
static ORPHAN_PEAK: AtomicUsize = AtomicUsize::new(0);

/// Bytes of orphans currently held by view slots, process wide (INFO `snapshot_orphan_bytes`).
pub fn orphan_bytes() -> usize {
    ORPHAN_BYTES.load(Ordering::Relaxed)
}
/// High-water mark of [`orphan_bytes`] (INFO `snapshot_orphan_bytes_peak`).
pub fn orphan_bytes_peak() -> usize {
    ORPHAN_PEAK.load(Ordering::Relaxed)
}
/// Restarts the peak at the current value (a new snapshot begins).
pub fn reset_orphan_bytes_peak() {
    ORPHAN_PEAK.store(ORPHAN_BYTES.load(Ordering::Relaxed), Ordering::Relaxed);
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
        ORPHANS_CREATED.fetch_add(1, Ordering::Relaxed);
        Orphan {
            ptr,
            kind,
            bytes,
            charged: false,
        }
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
        if self.charged {
            alloc_acct::discharge(alloc_acct::Category::SnapshotBuffer, self.bytes);
            ORPHAN_BYTES.fetch_sub(self.bytes, Ordering::Relaxed);
        }
        let _ = STATS.try_with(|s| s.set((s.get().0, s.get().1 + 1)));
        ORPHANS_FREED.fetch_add(1, Ordering::Relaxed);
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

/// One registry slot. `epoch == 0` means free.
struct RegSlot {
    epoch: u32,
    generation: u8,
    orphans: Vec<Orphan>,
    orphan_bytes: usize,
}

struct Registry {
    slots: Vec<RegSlot>,
    free: Vec<u32>,
}

static REGISTRY: Mutex<Registry> = Mutex::new(Registry {
    slots: Vec::new(),
    free: Vec::new(),
});

fn registry() -> std::sync::MutexGuard<'static, Registry> {
    // A poisoned lock is still consistent: every critical section is a few plain stores.
    REGISTRY.lock().unwrap_or_else(|e| e.into_inner())
}

impl Registry {
    /// The open slot `tag` names: index in range, slot open, epoch and generation equal.
    fn live_mut(&mut self, tag: u64) -> Option<&mut RegSlot> {
        let i = tag_slot(tag)? as usize;
        let s = self.slots.get_mut(i)?;
        (s.epoch != 0 && s.epoch == tag_epoch(tag) && s.generation == tag_generation(tag))
            .then_some(s)
    }
}

/// Whether `tag` names a view slot that is open (see the module docs). A tag of 0, a stale
/// tag and a foreign tag are all not live.
pub(super) fn tag_is_live(tag: u64) -> bool {
    tag != 0 && registry().live_mut(tag).is_some()
}

/// Takes ownership of `orphan` for the slot `tag` names, or hands it back when no open slot
/// answers to the tag (the caller then frees it). Cannot panic: it reserves room first and
/// aborts on allocation failure, so the orphan is never dropped by an unwind.
pub(super) fn push_orphan(tag: u64, orphan: Orphan) -> Result<(), Orphan> {
    // From here until it is stored the orphan is never dropped by a panic.
    let orphan = ManuallyDrop::new(orphan);
    let mut reg = registry();
    match reg.live_mut(tag) {
        Some(s) => {
            #[cfg(test)]
            tests::inject_push_panic();
            if s.orphans.try_reserve(1).is_err() {
                alloc::handle_alloc_error(Layout::new::<Orphan>());
            }
            s.orphan_bytes += orphan.bytes;
            let mut orphan = ManuallyDrop::into_inner(orphan);
            orphan.charged = true;
            alloc_acct::charge(alloc_acct::Category::SnapshotBuffer, orphan.bytes);
            let now = ORPHAN_BYTES.fetch_add(orphan.bytes, Ordering::Relaxed) + orphan.bytes;
            ORPHAN_PEAK.fetch_max(now, Ordering::Relaxed);
            s.orphans.push(orphan);
            Ok(())
        }
        None => Err(ManuallyDrop::into_inner(orphan)),
    }
}

/// A view: the spine copy, and the registry slot that keeps the orphans it needs. Owned by
/// the snapshot. Dropping it (or [`ViewSlot::finish`]) closes the slot.
pub struct ViewSlot {
    spine: ViewSpine,
    /// 0 once released.
    tag: u64,
}

impl ViewSlot {
    /// Registers `spine` as a new view: a fresh epoch and a free (or new) registry index.
    /// The returned slot is live; store its [`tag`](ViewSlot::tag) in the list
    /// ([`Quicklist::set_view_tag`]) afterwards.
    pub fn open(spine: ViewSpine) -> ViewSlot {
        let epoch = new_epoch();
        let mut reg = registry();
        let index = match reg.free.pop() {
            Some(i) => i,
            None => {
                let i = reg.slots.len() as u32;
                assert!(i < MAX_SLOTS, "too many open view slots");
                reg.slots.push(RegSlot {
                    epoch: 0,
                    generation: 0,
                    orphans: Vec::new(),
                    orphan_bytes: 0,
                });
                i
            }
        };
        let s = &mut reg.slots[index as usize];
        debug_assert!(s.epoch == 0 && s.orphans.is_empty());
        s.epoch = epoch;
        let tag = view_tag(epoch, s.generation, index);
        drop(reg);
        ViewSlot { spine, tag }
    }

    /// The slot's tag (never 0 while the slot exists).
    pub fn tag(&self) -> u64 {
        self.tag
    }

    /// The spine copy (counts and entry addresses; reading its nodes needs [`ViewSlot::nodes`]).
    pub fn spine(&self) -> &ViewSpine {
        &self.spine
    }

    /// The nodes of the view, head to tail, without decompressing anything (a slice walk, no
    /// links). The iterator borrows the slot, so it can not outlive [`ViewSlot::finish`].
    ///
    /// # Safety
    /// The list protocol holds for this view:
    /// * the slot was opened (live) *before* its tag was stored in the list
    ///   ([`Quicklist::set_view_tag`] enforces it);
    /// * the list was marked ([`Quicklist::ensure_marked`]) before its first write after the
    ///   tag was stored (the mutators enforce it); and
    /// * the tag stored in the list was never overwritten while the slot was open
    ///   ([`Quicklist::set_view_tag`] enforces it).
    ///
    /// Then every entry of the spine is a live shared leaf or an orphan this slot holds, and
    /// neither is written or freed until the slot is finished.
    ///
    /// The returned iterator borrows the slot, so it can not outlive [`ViewSlot::finish`]:
    ///
    /// ```compile_fail
    /// use encodings::quicklist::{Quicklist, ViewSlot};
    /// let ql = Quicklist::new(-2, 0);
    /// let slot = ViewSlot::open(ql.view_spine());
    /// // SAFETY: (the protocol holds; this only shows the lifetime)
    /// let nodes = unsafe { slot.nodes() };
    /// drop(slot.finish());
    /// for n in nodes {
    ///     let _ = n.count();
    /// }
    /// ```
    pub unsafe fn nodes(&self) -> NodeViews<'_> {
        NodeViews::slice(&self.spine.nodes)
    }

    /// Addresses of the orphans pushed so far (for tests and diagnostics).
    pub fn orphan_addrs(&self) -> Vec<usize> {
        let mut reg = registry();
        reg.live_mut(self.tag)
            .map(|s| s.orphans.iter().map(Orphan::addr).collect())
            .unwrap_or_default()
    }

    /// Number of orphans pushed so far.
    pub fn orphan_count(&self) -> usize {
        let mut reg = registry();
        reg.live_mut(self.tag).map_or(0, |s| s.orphans.len())
    }

    /// Allocator-usable bytes of the orphans pushed so far.
    pub fn orphan_bytes(&self) -> usize {
        let mut reg = registry();
        reg.live_mut(self.tag).map_or(0, |s| s.orphan_bytes)
    }

    /// Closes the slot (the tag is no longer live, a later push for it is refused) and returns
    /// its orphans; dropping them frees them. The registry lock is not held when this returns,
    /// so the caller frees them outside it. The spine is dropped here.
    #[must_use = "dropping the orphans frees them"]
    pub fn finish(mut self) -> Vec<Orphan> {
        self.release()
    }

    fn release(&mut self) -> Vec<Orphan> {
        if self.tag == 0 {
            return Vec::new();
        }
        let tag = std::mem::replace(&mut self.tag, 0);
        let mut reg = registry();
        let Some(s) = reg.live_mut(tag) else {
            return Vec::new();
        };
        s.epoch = 0;
        s.generation = s.generation.wrapping_add(1);
        s.orphan_bytes = 0;
        let orphans = std::mem::take(&mut s.orphans);
        reg.free.push(tag_slot(tag).unwrap_or(0));
        orphans
    }
}

impl Drop for ViewSlot {
    fn drop(&mut self) {
        // Frees the orphans after the slot is closed and the lock is released.
        drop(self.release());
    }
}

// ---------------------------------------------------------------------------------------
// Marking
// ---------------------------------------------------------------------------------------

/// Clears a tag that is known not to be live (a finished or foreign slot never becomes live
/// again: epochs are never reused), so later writes skip the registry lock. Compare-exchange,
/// so a new tag stored meanwhile is kept.
pub(super) unsafe fn clear_stale_tag(h: *mut Header, tag: u64) {
    // SAFETY: `h` is a live header; the tag is atomic.
    unsafe {
        let _ = (*h)
            .view
            .compare_exchange(tag, 0, Ordering::AcqRel, Ordering::Relaxed);
    }
}

/// `ensure_marked` on a raw header: when the tag is live and this list was not yet marked for
/// its epoch, sets `B_SHARED` on every node that has an entry (plain stores, executor only) and
/// records the epoch. Returns whether it walked. Every mutator runs it (`assert_mutable`,
/// `into_single_listpack`, `Drop`): with no tag that is one Acquire load.
///
/// The epoch is recorded only after a walk, never for a tag that is not live: a not-live tag
/// is cleared instead, so an epoch can not be recorded as "done" for a view that was not yet
/// registered when the tag was stored.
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
        if !tag_is_live(tag) {
            clear_stale_tag(h, tag);
            return false;
        }
        let mut n = (*h).head;
        while !n.is_null() {
            if !(*n).entry.is_null() {
                n_set_flag(n, B_SHARED, true);
            }
            n = (*n).next;
        }
        (*h).marked_epoch = epoch;
        true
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
    /// Sum of the nodes' `sz` (uncompressed bytes): an estimate of the encoded size, from the
    /// spine copy alone (reads no entry).
    pub fn payload_bytes(&self) -> usize {
        self.nodes.iter().map(|n| n.sz as usize).sum()
    }
    /// Number of entries in the list when it was copied.
    pub fn count(&self) -> usize {
        self.count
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

    /// Whether the list carries a tag whose slot is still open (a snapshot may be reading its
    /// leaves). Dropping such a list orphans the shared leaves instead of freeing them.
    pub fn has_live_view(&self) -> bool {
        let tag = self.view_tag();
        tag != 0 && tag_is_live(tag)
    }

    /// The list's view tag (0: none).
    pub fn view_tag(&self) -> u64 {
        // INVARIANT: &self method; read-only (an atomic load).
        // SAFETY: the header is live.
        unsafe { (*self.hp()).view.load(Ordering::Acquire) }
    }

    /// Stores the view tag (Release). The caller has opened the slot ([`ViewSlot::open`]) and
    /// copied the spine first; the list is marked ([`Quicklist::ensure_marked`], or by the
    /// next mutator) before it is written.
    ///
    /// # Panics
    /// In release builds too, so that the protocol can not be broken silently:
    /// * if `tag` is not live (its slot must be open *before* the tag is stored), and
    /// * if the list already has a live tag other than `tag` (a live view is never overwritten:
    ///   its leaves would be orphaned into the new slot and freed under the old view). A tag
    ///   that is not live (finished, or cleared) may be replaced.
    pub fn set_view_tag(&self, tag: u64) {
        assert!(tag != 0, "set_view_tag: the tag 0 is not a view");
        assert!(
            tag_is_live(tag),
            "set_view_tag: the slot of the tag is not open (open the ViewSlot first)"
        );
        // INVARIANT: &self method; the only write is an atomic store to the `view` tag.
        // SAFETY: the header is live; the tag is atomic.
        unsafe {
            let h = self.hp();
            let old = (*h).view.load(Ordering::Acquire);
            assert!(
                old == 0 || old == tag || !tag_is_live(old),
                "set_view_tag: the list already has a live view (finish it first)"
            );
            if (*h)
                .view
                .compare_exchange(old, tag, Ordering::AcqRel, Ordering::Relaxed)
                .is_err()
            {
                panic!("set_view_tag: the tag changed concurrently");
            }
        }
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

#[cfg(test)]
mod tests;
