use crate::entry::EntryPtr;
use std::alloc::{Layout, alloc_zeroed, dealloc, handle_alloc_error};
use std::hash::{BuildHasher, RandomState};
use std::ptr;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicPtr, AtomicU64, Ordering};
use std::time::{Duration, Instant};

#[repr(C)]
struct Bucket {
    /// Flags in the low byte, then seven hash fingerprints. Atomic words make a
    /// concurrent seqlock copy data-race-free without changing the 64-byte layout.
    meta: AtomicU64,
    entries: [AtomicPtr<u8>; 7],
}
impl Default for Bucket {
    fn default() -> Self {
        Self {
            meta: AtomicU64::new(0),
            entries: std::array::from_fn(|_| AtomicPtr::new(ptr::null_mut())),
        }
    }
}
const _: () = assert!(std::mem::size_of::<Bucket>() == 64);
const CHAINED: u8 = 128;
// ORDERING: every bucket word is accessed Relaxed. Executor-only paths (locate, GET,
// insert, remove) therefore compile to plain loads and stores on x86 and AArch64. The
// snapshot reader gets its consistency from the per-root-bucket seqlock (Boehm's
// recipe): the writer brackets mutations with `seq += 1; fence(Release); ...; seq += 1
// (Release)` and the reader validates with `seq (Acquire); ...; fence(Acquire); seq`.
// The only Release/Acquire pair on a bucket word itself is the chain publish (slot 6,
// then CHAINED), so the reader never follows a child pointer it cannot yet see.

struct BucketArray {
    ptr: NonNull<Bucket>,
    len: usize,
}
impl BucketArray {
    fn new(len: usize) -> Self {
        let layout = Layout::array::<Bucket>(len).expect("bucket array layout");
        // SAFETY: valid nonzero layout; the zero representation is an empty Bucket.
        let ptr = unsafe { alloc_zeroed(layout) }.cast::<Bucket>();
        if ptr.is_null() {
            handle_alloc_error(layout);
        }
        Self {
            ptr: NonNull::new(ptr).expect("allocator returned non-null"),
            len,
        }
    }
    fn len(&self) -> usize {
        self.len
    }
    fn capacity(&self) -> usize {
        self.len
    }
    fn is_empty(&self) -> bool {
        self.len == 0
    }
    fn as_ptr(&self) -> *const Bucket {
        self.ptr.as_ptr()
    }
    fn as_mut_ptr(&mut self) -> *mut Bucket {
        self.ptr.as_ptr()
    }
    /// Port of Valkey's `dismissRehashedBucketsIfNeeded` (hashtable.c): once `done` buckets
    /// (a multiple of 1024 = 16 pages) have been rehashed, give the pages of the latest
    /// 1024 buckets back to the OS with `MADV_DONTNEED`, so the final dealloc of the old
    /// table does not release everything in one stall. Released pages read back as zero,
    /// which is a valid empty `Bucket` (see `zero_bucket_is_empty` test); the caller has
    /// already reset every bucket below `done` and no lookup reads them.
    #[cfg(all(target_os = "linux", not(miri), not(feature = "no-dismiss")))]
    fn dismiss_rehashed(&mut self, done: usize) {
        const PAGES_PER_DISMISS: usize = 16;
        // SAFETY: sysconf has no preconditions.
        let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        if page <= 0 {
            return;
        }
        let page = page as usize;
        let per_dismiss = page / std::mem::size_of::<Bucket>() * PAGES_PER_DISMISS;
        if per_dismiss == 0 || !done.is_multiple_of(per_dismiss) || done > self.len {
            return;
        }
        let base = self.ptr.as_ptr() as usize;
        let from = base + (done - per_dismiss) * std::mem::size_of::<Bucket>();
        let to = base + done * std::mem::size_of::<Bucket>();
        // Only whole pages lying entirely inside the table (never touch neighbours).
        let start = from.next_multiple_of(page);
        let end = to & !(page - 1);
        if end <= start {
            return;
        }
        // SAFETY: [start, end) is page aligned and lies inside this live anonymous
        // allocation; all buckets in it were already migrated and reset to the empty
        // (all-zero) state, and nothing reads them again before the table is freed.
        unsafe {
            libc::madvise(start as *mut libc::c_void, end - start, libc::MADV_DONTNEED);
        }
    }
    // TODO(windows): no incremental page release on other OSes (and under Miri).
    #[cfg(not(all(target_os = "linux", not(miri), not(feature = "no-dismiss"))))]
    fn dismiss_rehashed(&mut self, _done: usize) {}
}
impl Default for BucketArray {
    fn default() -> Self {
        Self {
            ptr: NonNull::dangling(),
            len: 0,
        }
    }
}
impl Drop for BucketArray {
    fn drop(&mut self) {
        if self.len == 0 {
            return;
        }
        let layout = Layout::array::<Bucket>(self.len).expect("bucket array layout");
        // SAFETY: ptr was allocated with this layout in BucketArray::new.
        unsafe {
            dealloc(self.ptr.as_ptr().cast(), layout);
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ResizePolicy {
    Allow,
    Avoid,
    Forbid,
}

pub(crate) struct HashTable {
    tables: [BucketArray; 2],
    pub(crate) used: [usize; 2],
    pub(crate) rehash_idx: Option<usize>,
    pub(crate) children: [usize; 2],
    seed: RandomState,
    policy: ResizePolicy,
    pub(crate) pause: usize,
    #[cfg(feature = "snapshot-thread")]
    snapshot_seq: Option<[Vec<AtomicU64>; 2]>,
    /// Test-only: chains published while snapshot access was active.
    #[cfg(all(test, feature = "snapshot-thread"))]
    pub(crate) snapshot_chain_publishes: usize,
}

/// Debug-only bookkeeping for the invariant "every meta store to a snapshot-visible root
/// bucket happens inside a seq_guard". Thread-local: the executor is the only writer.
#[cfg(all(feature = "snapshot-thread", debug_assertions))]
mod window {
    use std::cell::{Cell, RefCell};
    thread_local! {
        /// Live seq guards on this thread.
        static DEPTH: Cell<usize> = const { Cell::new(0) };
        /// Address ranges of root bucket arrays whose snapshot access is active.
        static ACTIVE: RefCell<Vec<(usize, usize)>> = const { RefCell::new(Vec::new()) };
    }
    pub(super) fn enter() {
        DEPTH.with(|d| d.set(d.get() + 1));
    }
    pub(super) fn leave() {
        DEPTH.with(|d| d.set(d.get() - 1));
    }
    pub(super) fn register(range: (usize, usize)) {
        if range.0 != range.1 {
            ACTIVE.with(|a| a.borrow_mut().push(range));
        }
    }
    pub(super) fn unregister(range: (usize, usize)) {
        ACTIVE.with(|a| a.borrow_mut().retain(|r| *r != range));
    }
    pub(super) fn check_store(bucket: usize) {
        let active = ACTIVE.with(|a| a.borrow().iter().any(|r| (r.0..r.1).contains(&bucket)));
        assert!(
            !active || DEPTH.with(Cell::get) > 0,
            "meta/entry store to a snapshot-visible bucket outside a seq_guard"
        );
    }
}

#[cfg(feature = "snapshot-thread")]
struct SeqGuard(*const AtomicU64);
#[cfg(not(feature = "snapshot-thread"))]
struct SeqGuard;
#[cfg(feature = "snapshot-thread")]
impl Drop for SeqGuard {
    fn drop(&mut self) {
        // SAFETY: HashTable keeps the side array allocated until the reader joins;
        // this guard is created and destroyed inside one executor table mutation.
        // ORDERING: Release makes the Relaxed word stores of this mutation happen
        // before any reader that Acquire-loads the new even value.
        unsafe { (*self.0).fetch_add(1, Ordering::Release) };
        #[cfg(debug_assertions)]
        window::leave();
    }
}

/// Frozen bucket-array addresses plus snapshot-only sequence counters. The executor keeps
/// both arrays allocated, forbids rehash, and skips child compaction until the reader joins.
#[cfg(feature = "snapshot-thread")]
pub(crate) struct SnapshotView {
    buckets: [*const Bucket; 2],
    sequences: [*const AtomicU64; 2],
    lengths: [usize; 2],
    rehash_idx: Option<usize>,
}
// SAFETY: SnapshotView contains only stable addresses. A concurrent executor modifies
// bucket words atomically under their root sequence, and never frees a child or table
// while the reader owns this view. Db joins the reader before ending snapshot access.
#[cfg(feature = "snapshot-thread")]
unsafe impl Send for SnapshotView {}

#[cfg(feature = "snapshot-thread")]
impl SnapshotView {
    pub(crate) fn len(&self, table: usize) -> usize {
        self.lengths[table]
    }
    pub(crate) fn next_cursor(cursor: usize, mask: usize) -> usize {
        next_cursor(cursor, mask)
    }
    pub(crate) fn collect(&self, table: usize, index: usize) -> Vec<EntryPtr> {
        if self.lengths[table] == 0 || (table == 0 && self.rehash_idx.is_some_and(|i| index < i)) {
            return Vec::new();
        }
        assert!(index < self.lengths[table]);
        // SAFETY: start_snapshot_access froze both bucket arrays and the side sequence
        // arrays. Db does not end access until this view's reader thread joins.
        let seq = unsafe { &*self.sequences[table].add(index) };
        loop {
            // ORDERING: Acquire pairs with the writer's closing Release increment, so
            // the words loaded below include every completed mutation.
            let before = seq.load(Ordering::Acquire);
            if before & 1 != 0 {
                std::thread::yield_now();
                continue;
            }
            // SAFETY: index is in range and root/children cannot be freed while paused.
            let mut bucket = unsafe { self.buckets[table].add(index) as *mut Bucket };
            let mut raw = Vec::new();
            loop {
                // ORDERING: the child deref below is made before validation, so a visible
                // CHAINED flag must imply a visible slot 6 (the child pointer) and an
                // initialized child bucket. That holds because EVERY meta store made while
                // the snapshot is active sits inside a seq_guard: the guard's
                // fence(Release) comes before the store, and this Acquire load reads it
                // (or a later store), so everything before that fence, including the
                // Release slot-6 store of publish_chain, happens-before this reader. A
                // meta store outside a guard would break it: C++20 release sequences
                // exclude later Relaxed stores, so the load could pair with a Relaxed
                // set_flags/set_hash and miss slot 6. `set_meta` debug_asserts the
                // invariant. Word values themselves are validated by the sequence check
                // below.
                let word = meta_acquire(bucket);
                let slots: [*mut u8; 7] = std::array::from_fn(|pos| entry_at(bucket, pos));
                let count = if word as u8 & CHAINED != 0 { 6 } else { 7 };
                for (pos, &pointer) in slots.iter().enumerate().take(count) {
                    if word as u8 & (1 << pos) != 0 {
                        raw.push(pointer);
                    }
                }
                if word as u8 & CHAINED == 0 {
                    break;
                }
                bucket = slots[6].cast();
            }
            // ORDERING: the Acquire fence orders all Relaxed word loads above before the
            // second sequence read; equal even values prove no writer overlapped them.
            std::sync::atomic::fence(Ordering::Acquire);
            if before == seq.load(Ordering::Relaxed) {
                return raw
                    .into_iter()
                    .map(|pointer| {
                        // SAFETY: validation found a stable occupied slot. Entries removed
                        // afterward remain live in the retire queue until this reader drains.
                        unsafe { EntryPtr::from_raw(pointer) }
                    })
                    .collect();
            }
        }
    }
}

fn buckets_for(capacity: usize) -> usize {
    let n = capacity.max(1).saturating_mul(5).div_ceil(32).max(1);
    n.next_power_of_two()
}
fn child(b: *mut Bucket) -> *mut Bucket {
    if flags(b) & CHAINED != 0 {
        entry_at(b, 6).cast()
    } else {
        ptr::null_mut()
    }
}
fn meta(b: *const Bucket) -> u64 {
    // SAFETY: callers pass a live, 8-byte-aligned bucket.
    unsafe { (*b).meta.load(Ordering::Relaxed) }
}
#[cfg(feature = "snapshot-thread")]
fn meta_acquire(b: *const Bucket) -> u64 {
    // SAFETY: callers pass a live, 8-byte-aligned bucket.
    unsafe { (*b).meta.load(Ordering::Acquire) }
}
fn flags(b: *const Bucket) -> u8 {
    meta(b) as u8
}
fn hash_at(b: *const Bucket, pos: usize) -> u8 {
    (meta(b) >> (8 + pos * 8)) as u8
}
fn entry_at(b: *const Bucket, pos: usize) -> *mut u8 {
    // SAFETY: callers pass a live bucket and a position within its seven slots.
    unsafe { (*b).entries[pos].load(Ordering::Relaxed) }
}
fn set_meta(b: *mut Bucket, value: u64) {
    #[cfg(all(feature = "snapshot-thread", debug_assertions))]
    window::check_store(b as usize);
    // SAFETY: the sole executor owns all writes; concurrent reader loads are atomic.
    unsafe { (*b).meta.store(value, Ordering::Relaxed) }
}
fn set_flags(b: *mut Bucket, value: u8) {
    set_meta(b, (meta(b) & !0xff) | u64::from(value));
}
fn set_hash(b: *mut Bucket, pos: usize, value: u8) {
    let shift = 8 + pos * 8;
    set_meta(
        b,
        (meta(b) & !(0xff << shift)) | (u64::from(value) << shift),
    );
}
fn set_entry(b: *mut Bucket, pos: usize, value: *mut u8) {
    #[cfg(all(feature = "snapshot-thread", debug_assertions))]
    window::check_store(b as usize);
    // SAFETY: the sole executor owns writes to this live bucket; the reader loads atomically.
    unsafe { (*b).entries[pos].store(value, Ordering::Relaxed) }
}
/// Publishes a freshly built child bucket: slot 6 first, then the CHAINED flag. Must be
/// called inside a `seq_guard` while a snapshot is active (see `seq_guard`).
fn publish_chain(b: *mut Bucket, child: *mut Bucket) {
    #[cfg(all(feature = "snapshot-thread", debug_assertions))]
    window::check_store(b as usize);
    let flags_now = flags(b);
    // SAFETY: the sole executor owns writes to this live bucket; the reader loads atomically.
    // ORDERING: Release on slot 6 and on the meta word (which carries CHAINED) makes the
    // child's initialization visible to a reader that Acquire-loads the meta word and sees
    // CHAINED. Plain stores on x86; chain creation is rare so ARM `stlr` cost is irrelevant.
    unsafe {
        (*b).entries[6].store(child.cast(), Ordering::Release);
        let word = (meta(b) & !0xff) | u64::from((flags_now & !(1 << 6)) | CHAINED);
        (*b).meta.store(word, Ordering::Release);
    }
}
fn filled(b: *const Bucket, pos: usize) -> bool {
    flags(b) & (1 << pos) != 0
}
fn capacity(b: *const Bucket) -> usize {
    if flags(b) & CHAINED != 0 { 6 } else { 7 }
}
/// A cache hint for `p` (`_mm_prefetch`); a no-op on other targets and under Miri. A prefetch
/// never faults, whatever the address.
#[inline(always)]
fn prefetch<T>(p: *const T) {
    #[cfg(all(target_arch = "x86_64", not(miri)))]
    // SAFETY: the instruction only hints the cache and cannot fault or change memory.
    unsafe {
        std::arch::x86_64::_mm_prefetch::<{ std::arch::x86_64::_MM_HINT_T0 }>(p.cast::<i8>());
    }
    #[cfg(not(all(target_arch = "x86_64", not(miri))))]
    let _ = p;
}
fn next_cursor(mut v: usize, mask: usize) -> usize {
    v |= !mask;
    v = v.reverse_bits();
    v = v.wrapping_add(1);
    v.reverse_bits()
}

impl HashTable {
    pub fn new() -> Self {
        Self {
            tables: [BucketArray::default(), BucketArray::default()],
            used: [0, 0],
            rehash_idx: None,
            children: [0, 0],
            seed: RandomState::new(),
            policy: ResizePolicy::Allow,
            pause: 0,
            #[cfg(feature = "snapshot-thread")]
            snapshot_seq: None,
            #[cfg(all(test, feature = "snapshot-thread"))]
            snapshot_chain_publishes: 0,
        }
    }
    /// Opens the odd window of a root bucket's sequence counter. INVARIANT (relied on by
    /// `SnapshotView::collect`): while a snapshot is active, every store to a root or child
    /// bucket's meta word or entry slots, including `publish_chain`, happens inside one of
    /// these guards. The Release fence here precedes those stores, so the reader's Acquire
    /// load of the meta word sees slot 6 and the child bucket whenever it sees CHAINED.
    /// Debug builds assert this for root buckets in `set_meta`/`set_entry`/`publish_chain`.
    #[cfg(feature = "snapshot-thread")]
    fn seq_guard(&self, table: usize, index: usize) -> Option<SeqGuard> {
        let ptr = self.snapshot_seq.as_ref()?.get(table)?.get(index)? as *const AtomicU64;
        // SAFETY: the side array is live and this is the single executor writer.
        // ORDERING: the odd increment is Relaxed; the Release fence after it keeps it
        // ordered before every following word store, so a reader that sees any of those
        // stores and then Acquire-fences must observe an odd or changed sequence.
        unsafe {
            (*ptr).fetch_add(1, Ordering::Relaxed);
        }
        std::sync::atomic::fence(Ordering::Release);
        #[cfg(debug_assertions)]
        window::enter();
        Some(SeqGuard(ptr))
    }
    #[cfg(not(feature = "snapshot-thread"))]
    fn seq_guard(&self, _table: usize, _index: usize) -> SeqGuard {
        SeqGuard
    }
    /// Address ranges of the two root bucket arrays (debug bookkeeping for `window`).
    #[cfg(all(feature = "snapshot-thread", debug_assertions))]
    fn root_ranges(&self) -> [(usize, usize); 2] {
        std::array::from_fn(|t| {
            let start = self.tables[t].as_ptr() as usize;
            (
                start,
                start + self.tables[t].len() * std::mem::size_of::<Bucket>(),
            )
        })
    }
    #[cfg(feature = "snapshot-thread")]
    pub(crate) fn start_snapshot_access(&mut self) -> SnapshotView {
        assert!(self.snapshot_seq.is_none());
        self.pause += 1;
        self.snapshot_seq = Some(std::array::from_fn(|t| {
            std::iter::repeat_with(|| AtomicU64::new(0))
                .take(self.tables[t].len())
                .collect()
        }));
        let seq = self.snapshot_seq.as_ref().expect("side array allocated");
        #[cfg(debug_assertions)]
        for range in self.root_ranges() {
            window::register(range);
        }
        SnapshotView {
            buckets: std::array::from_fn(|t| self.tables[t].as_ptr()),
            sequences: std::array::from_fn(|t| seq[t].as_ptr()),
            lengths: std::array::from_fn(|t| self.tables[t].len()),
            rehash_idx: self.rehash_idx,
        }
    }
    #[cfg(feature = "snapshot-thread")]
    pub(crate) fn end_snapshot_access(&mut self) {
        assert!(self.snapshot_seq.is_some());
        #[cfg(debug_assertions)]
        for range in self.root_ranges() {
            window::unregister(range);
        }
        self.snapshot_seq = None;
        self.pause -= 1;
    }
    #[cfg(feature = "snapshot-thread")]
    pub(crate) fn snapshot_metadata_bytes(&self) -> usize {
        self.snapshot_seq
            .as_ref()
            .map_or(0, |arrays| arrays.iter().map(|a| a.len() * 8).sum())
    }
    pub fn len(&self) -> usize {
        self.used[0] + self.used[1]
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    pub fn policy(&self) -> ResizePolicy {
        self.policy
    }
    pub fn set_policy(&mut self, p: ResizePolicy) {
        self.policy = p;
    }
    pub fn rehashing(&self) -> bool {
        self.rehash_idx.is_some()
    }
    pub fn table_bytes(&self) -> usize {
        (self.tables[0].capacity()
            + self.tables[1].capacity()
            + self.children[0]
            + self.children[1])
            * 64
    }
    pub(crate) fn active_capacity(&self) -> usize {
        self.tables[0].len().max(self.tables[1].len())
    }
    pub(crate) fn child_buckets(&self) -> usize {
        self.children[0] + self.children[1]
    }
    pub fn hash(&self, key: &[u8]) -> u64 {
        self.seed.hash_one(key)
    }
    fn begin_resize(&mut self, capacity: usize) -> bool {
        if self.rehashing() || (self.policy == ResizePolicy::Forbid && !self.tables[0].is_empty()) {
            return false;
        }
        let n = buckets_for(capacity);
        if n == self.tables[0].len() {
            return false;
        }
        self.tables[1] = BucketArray::new(n);
        self.used[1] = 0;
        self.rehash_idx = Some(0);
        if self.tables[0].is_empty() || self.used[0] == 0 {
            self.finish_rehash();
        }
        true
    }
    fn finish_rehash(&mut self) {
        if self.rehash_idx.is_none() {
            return;
        }
        // Chains left in the old table (removals while paused skip compaction, and an empty
        // old table is replaced without migrating) would leak when the table is dropped.
        if self.children[0] > 0 {
            self.free_chains(0);
        }
        self.tables[0] = std::mem::take(&mut self.tables[1]);
        self.used[0] = self.used[1];
        self.used[1] = 0;
        self.children[0] = self.children[1];
        self.children[1] = 0;
        self.rehash_idx = None;
    }
    /// Frees every child bucket chained to the root buckets of table `t`, resetting the
    /// root's chain link. Only called when no entry pointer in those children is live.
    fn free_chains(&mut self, t: usize) {
        for i in 0..self.tables[t].len() {
            // SAFETY: i is within the table; child links belong exclusively to this table.
            let root = unsafe { self.tables[t].as_mut_ptr().add(i) };
            let mut b = child(root);
            while !b.is_null() {
                let next = child(b);
                // SAFETY: b was allocated with Box::into_raw and next was read before freeing b.
                unsafe {
                    drop(Box::from_raw(b));
                }
                b = next;
            }
            set_flags(root, flags(root) & !CHAINED);
        }
        self.children[t] = 0;
    }
    fn expand_if_needed(&mut self) {
        if self.rehashing() {
            return;
        }
        let cap = self.tables[0].len() * 7;
        let limit = if self.policy == ResizePolicy::Allow {
            100
        } else {
            500
        };
        if (self.len() + 1) * 100 > cap * limit {
            self.begin_resize(self.len() + 1);
        }
    }
    fn shrink_if_needed(&mut self) {
        if self.rehashing()
            || self.pause > 0
            || self.tables[0].len() <= 1
            || self.policy == ResizePolicy::Forbid
        {
            return;
        }
        let cap = self.tables[0].len() * 7;
        let limit = if self.policy == ResizePolicy::Allow {
            13
        } else {
            3
        };
        if self.len() * 100 <= cap * limit {
            self.begin_resize(self.len());
        }
    }
    fn step_on_read(&mut self) {
        if self.policy == ResizePolicy::Allow && self.pause == 0 {
            self.rehash_step();
        }
    }
    fn step_on_write(&mut self) {
        if self.policy == ResizePolicy::Avoid && self.pause == 0 {
            self.rehash_step();
        }
    }
    fn locate(&self, key: &[u8], hash: u64) -> Option<(*mut AtomicPtr<u8>, usize, usize)> {
        for t in 0..2 {
            if self.tables[t].is_empty() {
                continue;
            }
            let idx = hash as usize & (self.tables[t].len() - 1);
            if t == 0 && self.rehash_idx.is_some_and(|i| idx < i) {
                continue;
            }
            // SAFETY: bucket pointer is stable during this lookup; child links are owned by the table.
            let mut b = unsafe { self.tables[t].as_ptr().add(idx) as *mut Bucket };
            while !b.is_null() {
                for pos in 0..capacity(b) {
                    if filled(b, pos) && hash_at(b, pos) == (hash >> 56) as u8 {
                        // SAFETY: the occupied slot contains a live entry.
                        unsafe {
                            let e = EntryPtr::from_raw(entry_at(b, pos));
                            if e.key() == key {
                                return Some((&raw mut (*b).entries[pos], t, idx));
                            }
                        }
                    }
                }
                b = child(b);
            }
        }
        None
    }
    /// Stage 1 of the pipelined-lookup prefetch: hash `key` and hint the cache about the
    /// bucket(s) `locate` will read. port of valkey-9.1.2 memory_prefetch.c
    /// (`prefetchEntry` / `prefetchValue`: step each key of a batch through bucket, then entry, so
    /// the misses of the batch overlap).
    pub(crate) fn prefetch_bucket(&self, key: &[u8]) -> u64 {
        let hash = self.hash(key);
        for table in &self.tables {
            if !table.is_empty() {
                let idx = hash as usize & (table.len() - 1);
                prefetch(table.as_ptr().wrapping_add(idx));
            }
        }
        hash
    }
    /// Stage 2: the bucket line is (usually) cached by now; hint the cache about the entry of
    /// the first slot whose hash byte matches. Mirrors the walk of `locate`, reads only
    /// bucket words and never dereferences an entry, so a wrong guess costs nothing but a hint.
    pub(crate) fn prefetch_entry(&self, hash: u64) {
        for t in 0..2 {
            if self.tables[t].is_empty() {
                continue;
            }
            let idx = hash as usize & (self.tables[t].len() - 1);
            if t == 0 && self.rehash_idx.is_some_and(|i| idx < i) {
                continue;
            }
            // SAFETY: same bucket walk as `locate`; `&self` excludes concurrent mutation.
            let mut b = unsafe { self.tables[t].as_ptr().add(idx) as *mut Bucket };
            while !b.is_null() {
                for pos in 0..capacity(b) {
                    if filled(b, pos) && hash_at(b, pos) == (hash >> 56) as u8 {
                        prefetch(entry_at(b, pos));
                        return;
                    }
                }
                b = child(b);
            }
        }
    }
    pub fn get(&mut self, key: &[u8]) -> Option<EntryPtr> {
        self.step_on_read();
        let (p, _, _) = self.locate(key, self.hash(key))?;
        // SAFETY: locate returns an occupied slot holding a live entry.
        Some(unsafe { EntryPtr::from_raw((*p).load(Ordering::Relaxed)) })
    }
    pub fn find_ref(&mut self, key: &[u8]) -> Option<FindRef<'_>> {
        self.step_on_read();
        let (slot, table_index, root_index) = self.locate(key, self.hash(key))?;
        self.pause += 1;
        Some(FindRef {
            table: self,
            slot,
            table_index,
            root_index,
            active: true,
        })
    }
    fn insert_hashed(&mut self, e: EntryPtr, hash: u64) {
        let t = if self.rehashing() { 1 } else { 0 };
        let idx = hash as usize & (self.tables[t].len() - 1);
        let _guard = self.seq_guard(t, idx);
        // SAFETY: table exists and bucket pointer remains stable until a resize starts.
        let mut b = unsafe { self.tables[t].as_mut_ptr().add(idx) };
        loop {
            for pos in 0..capacity(b) {
                if !filled(b, pos) {
                    set_entry(b, pos, e.as_ptr());
                    set_hash(b, pos, (hash >> 56) as u8);
                    set_flags(b, flags(b) | 1 << pos);
                    self.used[t] += 1;
                    return;
                }
            }
            let next = child(b);
            if next.is_null() {
                let next = Box::into_raw(Box::new(Bucket::default()));
                // A full unchained bucket has slot 6 occupied; move it to child slot 0.
                set_entry(next, 0, entry_at(b, 6));
                set_hash(next, 0, hash_at(b, 6));
                set_flags(next, flags(next) | 1);
                publish_chain(b, next);
                #[cfg(all(test, feature = "snapshot-thread"))]
                if self.snapshot_seq.is_some() {
                    self.snapshot_chain_publishes += 1;
                }
                self.children[t] += 1;
                b = next;
            } else {
                b = next;
            }
        }
    }
    pub fn insert(&mut self, e: EntryPtr) {
        // Valkey 9.1.2 hashtable.c:hashtableAddOrFind calls findBucket, which runs
        // rehashStepOnReadIfNeeded before insert. db.c:setExpire adds to the
        // expires index even when no command reads that index.
        self.step_on_read();
        self.step_on_write();
        self.expand_if_needed();
        self.insert_hashed(e, self.hash(e.key()));
    }
    fn remove_hashed<F: FnOnce(EntryPtr)>(
        &mut self,
        key: &[u8],
        hash: u64,
        on_remove: F,
    ) -> Option<EntryPtr> {
        for t in 0..2 {
            if self.tables[t].is_empty() {
                continue;
            }
            let idx = hash as usize & (self.tables[t].len() - 1);
            if t == 0 && self.rehash_idx.is_some_and(|i| idx < i) {
                continue;
            }
            let _guard = self.seq_guard(t, idx);
            // SAFETY: valid bucket in a live table.
            let root = unsafe { self.tables[t].as_mut_ptr().add(idx) };
            let mut b = root;
            while !b.is_null() {
                for pos in 0..capacity(b) {
                    if filled(b, pos) && hash_at(b, pos) == (hash >> 56) as u8 {
                        // SAFETY: the occupied slot contains a live entry.
                        unsafe {
                            let e = EntryPtr::from_raw(entry_at(b, pos));
                            if e.key() == key {
                                set_flags(b, flags(b) & !(1 << pos));
                                self.used[t] -= 1;
                                if self.pause == 0 {
                                    self.compact(root, b, pos, t);
                                }
                                on_remove(e);
                                return Some(e);
                            }
                        }
                    }
                }
                b = child(b);
            }
        }
        None
    }
    fn compact(&mut self, root: *mut Bucket, hole: *mut Bucket, pos: usize, t: usize) {
        let mut last = root;
        let mut before = ptr::null_mut();
        while !child(last).is_null() {
            before = last;
            last = child(last);
        }
        {
            let last_pos = (0..capacity(last)).rev().find(|&i| filled(last, i));
            if let Some(i) = last_pos {
                set_entry(hole, pos, entry_at(last, i));
                set_hash(hole, pos, hash_at(last, i));
                set_flags(hole, flags(hole) | 1 << pos);
                set_flags(last, flags(last) & !(1 << i));
            }
        }
        if !before.is_null() {
            let remaining = (0..7).find(|&i| filled(last, i));
            if (flags(last) & 0x7f).count_ones() <= 1 {
                set_flags(before, flags(before) & !CHAINED);
                if let Some(i) = remaining {
                    set_entry(before, 6, entry_at(last, i));
                    set_hash(before, 6, hash_at(last, i));
                    set_flags(before, flags(before) | 1 << 6);
                }
                // SAFETY: last is a boxed child no longer linked from its parent.
                unsafe {
                    drop(Box::from_raw(last));
                }
                self.children[t] -= 1;
            }
        }
    }
    pub fn remove(&mut self, key: &[u8]) -> Option<EntryPtr> {
        self.remove_with(key, |_| {})
    }
    pub(crate) fn remove_with<F: FnOnce(EntryPtr)>(
        &mut self,
        key: &[u8],
        on_remove: F,
    ) -> Option<EntryPtr> {
        self.step_on_read();
        self.step_on_write();
        let e = self.remove_hashed(key, self.hash(key), on_remove);
        if e.is_some() {
            self.shrink_if_needed();
        }
        e
    }
    #[cfg(feature = "snapshot-thread")]
    pub(crate) fn hard_expand_needed(&self) -> bool {
        let cap = self.tables[0].len() * 7;
        self.policy == ResizePolicy::Forbid
            && !self.rehashing()
            && cap > 0
            && (self.len() + 1) > cap * 5
    }
    /// Fill percentage at a hard-expand kill: `len / (buckets * 7) * 100`,
    /// the same nominal capacity `hard_expand_needed` uses (500% trips it).
    #[cfg(feature = "snapshot-thread")]
    pub(crate) fn hard_expand_fill_pct(&self) -> u64 {
        let cap = self.tables[0].len() * 7;
        if cap == 0 {
            0
        } else {
            ((self.len() as u128) * 100 / (cap as u128)) as u64
        }
    }
    pub fn rehash_step(&mut self) -> bool {
        let Some(idx) = self.rehash_idx else {
            return false;
        };
        if self.pause > 0 {
            return false;
        }
        if idx >= self.tables[0].len() {
            self.finish_rehash();
            return false;
        }
        let mut entries = Vec::new();
        // SAFETY: idx is valid and child links are owned by this table.
        let mut b = unsafe { self.tables[0].as_mut_ptr().add(idx) };
        loop {
            for pos in 0..capacity(b) {
                if filled(b, pos) {
                    // SAFETY: occupied slot points to a live entry.
                    entries.push(unsafe { EntryPtr::from_raw(entry_at(b, pos)) });
                }
            }
            let next = child(b);
            if b != self.tables[0].as_mut_ptr().wrapping_add(idx) {
                // SAFETY: b is an owned child allocated with Box::into_raw.
                unsafe {
                    drop(Box::from_raw(b));
                }
                self.children[0] -= 1;
            } else {
                // SAFETY: root remains allocated as part of table.
                unsafe {
                    *b = Bucket::default();
                }
            }
            if next.is_null() {
                break;
            }
            b = next;
        }
        self.used[0] -= entries.len();
        for e in entries {
            self.insert_hashed(e, self.hash(e.key()));
        }
        self.rehash_idx = Some(idx + 1);
        self.tables[0].dismiss_rehashed(idx + 1);
        if idx + 1 == self.tables[0].len() {
            self.finish_rehash();
        }
        true
    }
    pub fn rehash_microseconds(&mut self, budget: u64) -> usize {
        if self.policy != ResizePolicy::Allow || self.pause > 0 {
            return 0;
        }
        let start = Instant::now();
        let mut n = 0;
        while self.rehash_step() {
            n += 1;
            if n % 128 == 0 && start.elapsed() >= Duration::from_micros(budget) {
                break;
            }
        }
        n
    }
    fn collect_bucket(&self, table: usize, idx: usize, out: &mut Vec<EntryPtr>) {
        if self.tables[table].is_empty() {
            return;
        }
        // SAFETY: idx is within the selected table.
        let mut b = unsafe { self.tables[table].as_ptr().add(idx) as *mut Bucket };
        while !b.is_null() {
            for pos in 0..capacity(b) {
                if filled(b, pos) {
                    // SAFETY: occupied slot contains a live entry.
                    out.push(unsafe { EntryPtr::from_raw(entry_at(b, pos)) });
                }
            }
            b = child(b);
        }
    }
    /// The callback receives `&Self` so it cannot mutate the table (and free entries) while
    /// this scan still holds pointers from the same bucket batch.
    pub fn scan<F: FnMut(&Self, EntryPtr)>(&mut self, mut cursor: usize, mut f: F) -> usize {
        if self.is_empty() {
            return 0;
        }
        self.pause += 1;
        if !self.rehashing() {
            let mask = self.tables[0].len() - 1;
            let mut entries = Vec::new();
            self.collect_bucket(0, cursor & mask, &mut entries);
            for e in entries {
                f(&*self, e);
            }
            cursor = next_cursor(cursor, mask);
        } else {
            let (small, large) = if self.tables[0].len() <= self.tables[1].len() {
                (0, 1)
            } else {
                (1, 0)
            };
            let sm = self.tables[small].len() - 1;
            let lg = self.tables[large].len() - 1;
            let mut entries = Vec::new();
            let i = cursor & sm;
            if small == 1 || self.rehash_idx.is_none_or(|r| i >= r) {
                self.collect_bucket(small, i, &mut entries);
            }
            for e in entries.drain(..) {
                f(&*self, e);
            }
            loop {
                let i = cursor & lg;
                if large == 1 || self.rehash_idx.is_none_or(|r| i >= r) {
                    self.collect_bucket(large, i, &mut entries);
                }
                for e in entries.drain(..) {
                    f(&*self, e);
                }
                cursor = next_cursor(cursor, lg);
                if cursor & (sm ^ lg) == 0 {
                    break;
                }
            }
        }
        self.pause -= 1;
        cursor
    }
    pub fn scan_collect(&mut self, cursor: usize) -> (usize, Vec<EntryPtr>) {
        let mut entries = Vec::new();
        let next = self.scan(cursor, |_, e| entries.push(e));
        (next, entries)
    }
    pub fn for_each<F: FnMut(EntryPtr)>(&self, mut f: F) {
        for t in 0..2 {
            for i in 0..self.tables[t].len() {
                let mut entries = Vec::new();
                self.collect_bucket(t, i, &mut entries);
                for e in entries {
                    f(e);
                }
            }
        }
    }
}
impl Default for HashTable {
    fn default() -> Self {
        Self::new()
    }
}
impl Drop for HashTable {
    fn drop(&mut self) {
        self.free_chains(0);
        self.free_chains(1);
    }
}

pub(crate) struct FindRef<'a> {
    table: &'a mut HashTable,
    slot: *mut AtomicPtr<u8>,
    table_index: usize,
    root_index: usize,
    active: bool,
}
impl FindRef<'_> {
    pub fn replace(self, new: EntryPtr) {
        self.replace_with(new, || {});
    }
    pub fn replace_with(mut self, new: EntryPtr, on_replace: impl FnOnce()) {
        let _guard = self.table.seq_guard(self.table_index, self.root_index);
        // SAFETY: the exclusive table borrow and pause keep this occupied slot stable.
        unsafe {
            (*self.slot).store(new.as_ptr(), Ordering::Relaxed);
        }
        on_replace();
        self.table.pause -= 1;
        self.active = false;
    }
}
impl Drop for FindRef<'_> {
    fn drop(&mut self) {
        if self.active {
            self.table.pause -= 1;
        }
    }
}

#[cfg(test)]
mod dismiss_tests {
    use super::*;
    #[test]
    fn zero_bucket_is_empty() {
        // SAFETY: zero is the valid empty representation of both atomic words and pointers.
        let zero: Bucket = unsafe { std::mem::zeroed() };
        let d = Bucket::default();
        assert_eq!(flags(&zero), 0);
        assert_eq!(flags(&d), 0);
        assert!((0..7).all(|i| entry_at(&zero, i).is_null()));
        assert!((0..7).all(|i| entry_at(&d, i).is_null()));
        assert!(child(&zero as *const Bucket as *mut Bucket).is_null());
        assert!(!filled(&zero, 0));
    }
    #[cfg(all(target_os = "linux", not(miri)))]
    #[test]
    fn dismiss_during_rehash_keeps_data() {
        use crate::Db;
        let mut db = Db::new();
        let n = 200_000usize;
        let key = |i: usize| format!("{i:016x}").into_bytes();
        let mut saw_rehash = false;
        for i in 0..n {
            db.set(&key(i), b"v", None);
            if db.rehashing() {
                saw_rehash = true;
                db.rehash_microseconds(50);
                // Keys below and above the rehash cursor stay reachable.
                assert_eq!(db.get(&key(i / 2)), Some(b"v".to_vec()));
            }
        }
        assert!(saw_rehash);
        while db.rehashing() {
            db.rehash_microseconds(1_000);
        }
        for i in 0..n {
            assert_eq!(db.get(&key(i)), Some(b"v".to_vec()), "key {i}");
        }
        for i in 0..n {
            assert!(db.delete(&key(i)));
            if db.rehashing() {
                db.rehash_microseconds(50);
            }
        }
    }
    #[cfg(all(target_os = "linux", not(miri)))]
    #[test]
    fn dismiss_keeps_every_entry_for_each() {
        use crate::Db;
        let mut db = Db::new();
        let mut n = 0usize;
        // Insert until an expansion is in flight with many buckets still to migrate.
        while !(db.rehashing() && db.keys.table.tables[0].len() >= 8192) {
            db.set(format!("{n:016x}").as_bytes(), b"v", None);
            n += 1;
            assert!(n < 2_000_000);
        }
        let count = |db: &Db| {
            let mut c = 0;
            db.keys.for_each(|_| c += 1);
            c
        };
        // Mid-rehash: some old buckets are dismissed, others not yet migrated.
        let mut mid = false;
        while db.rehashing() {
            for _ in 0..512 {
                db.keys.rehash_step();
            }
            if db.rehashing() && db.keys.table.rehash_idx.is_some_and(|i| i >= 2048) {
                mid = true;
                assert_eq!(count(&db), n);
            }
        }
        assert!(mid, "expected to observe a dismissed prefix mid-rehash");
        assert_eq!(count(&db), n);
    }
    #[test]
    fn finish_rehash_of_empty_paused_table_frees_chains() {
        let mut t = HashTable::new();
        let ents: Vec<_> = (0..40)
            .map(|i| EntryPtr::new(format!("k{i}").as_bytes(), b"v", None, 0))
            .collect();
        t.insert(ents[0]);
        t.set_policy(ResizePolicy::Forbid);
        for e in &ents[1..] {
            t.insert(*e);
        }
        assert!(t.children[0] > 0);
        // Removal while paused leaves the chains in place (no compaction).
        t.pause += 1;
        for i in 0..40 {
            assert!(t.remove(format!("k{i}").as_bytes()).is_some());
        }
        t.pause -= 1;
        assert_eq!(t.used[0], 0);
        assert!(t.children[0] > 0, "chains remain after paused removals");
        t.set_policy(ResizePolicy::Allow);
        // used[0] == 0, so this finishes immediately and must free the old chains
        // (Miri reports the leak otherwise).
        assert!(t.begin_resize(1000));
        assert_eq!(t.children[0], 0);
        assert!(!t.rehashing());
        for e in ents {
            // SAFETY: every entry was removed from the table above.
            unsafe { e.destroy() };
        }
    }
}

#[cfg(all(test, feature = "snapshot-thread", debug_assertions))]
mod window_tests {
    use super::*;

    /// The M1 invariant: a meta store to a snapshot-visible root bucket outside a
    /// seq_guard trips the debug assertion; inside a guard (and with no snapshot) it does not.
    #[test]
    fn meta_store_during_snapshot_outside_a_guard_panics() {
        let mut table = HashTable::new();
        let entry = EntryPtr::new(b"k", b"v", None, 0);
        table.insert(entry);
        let root = table.tables[0].as_mut_ptr();
        set_meta(root, meta(root)); // no snapshot yet: fine
        let _view = table.start_snapshot_access();
        {
            let _guard = table.seq_guard(0, 0);
            set_meta(root, meta(root)); // inside a guard: fine
        }
        let outside = std::panic::catch_unwind(|| set_meta(root, meta(root)));
        table.end_snapshot_access();
        let message = *outside
            .expect_err("a store outside a guard must panic")
            .downcast::<&str>()
            .expect("assert message");
        assert!(message.contains("outside a seq_guard"));
        set_meta(root, meta(root)); // snapshot over: fine again
        table.remove(b"k");
        // SAFETY: removed from the table, never shared with a reader.
        unsafe { entry.destroy() };
    }
}
