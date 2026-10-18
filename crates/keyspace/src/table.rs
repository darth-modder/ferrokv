use crate::entry::EntryPtr;
use std::alloc::{Layout, alloc_zeroed, dealloc, handle_alloc_error};
use std::hash::{BuildHasher, RandomState};
use std::ptr;
use std::ptr::NonNull;
use std::time::{Duration, Instant};

#[repr(C)]
#[derive(Clone, Copy)]
struct Bucket {
    flags: u8,
    hashes: [u8; 7],
    entries: [*mut u8; 7],
}
impl Default for Bucket {
    fn default() -> Self {
        Self {
            flags: 0,
            hashes: [0; 7],
            entries: [ptr::null_mut(); 7],
        }
    }
}
const _: () = assert!(std::mem::size_of::<Bucket>() == 64);
const CHAINED: u8 = 128;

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
}

fn buckets_for(capacity: usize) -> usize {
    let n = capacity.max(1).saturating_mul(5).div_ceil(32).max(1);
    n.next_power_of_two()
}
fn child(b: *mut Bucket) -> *mut Bucket {
    // SAFETY: caller passes a live bucket. A chained bucket stores the child pointer in slot 6.
    unsafe {
        if (*b).flags & CHAINED != 0 {
            (*b).entries[6].cast()
        } else {
            ptr::null_mut()
        }
    }
}
fn filled(b: *const Bucket, pos: usize) -> bool {
    // SAFETY: caller passes a live bucket and pos within 0..7.
    unsafe { (*b).flags & (1 << pos) != 0 }
}
fn capacity(b: *const Bucket) -> usize {
    // SAFETY: caller passes a live bucket.
    unsafe { if (*b).flags & CHAINED != 0 { 6 } else { 7 } }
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
        }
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
            // SAFETY: root is a live bucket; clearing the chain flag drops the dangling link.
            unsafe {
                (*root).flags &= !CHAINED;
            }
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
    fn locate(&self, key: &[u8], hash: u64) -> Option<*mut *mut u8> {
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
                    // SAFETY: pos is valid and presence is checked before entry dereference.
                    unsafe {
                        if filled(b, pos) && (*b).hashes[pos] == (hash >> 56) as u8 {
                            let e = EntryPtr::from_raw((*b).entries[pos]);
                            if e.key() == key {
                                return Some(&mut (*b).entries[pos]);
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
                    // SAFETY: pos is valid; only bucket words are read.
                    unsafe {
                        if filled(b, pos) && (*b).hashes[pos] == (hash >> 56) as u8 {
                            prefetch((*b).entries[pos]);
                            return;
                        }
                    }
                }
                b = child(b);
            }
        }
    }
    pub fn get(&mut self, key: &[u8]) -> Option<EntryPtr> {
        self.step_on_read();
        let p = self.locate(key, self.hash(key))?;
        // SAFETY: locate returns an occupied slot holding a live entry.
        Some(unsafe { EntryPtr::from_raw(*p) })
    }
    pub fn find_ref(&mut self, key: &[u8]) -> Option<FindRef<'_>> {
        self.step_on_read();
        let p = self.locate(key, self.hash(key))?;
        self.pause += 1;
        Some(FindRef {
            table: self,
            slot: p,
            active: true,
        })
    }
    fn insert_hashed(&mut self, e: EntryPtr, hash: u64) {
        let t = if self.rehashing() { 1 } else { 0 };
        let idx = hash as usize & (self.tables[t].len() - 1);
        // SAFETY: table exists and bucket pointer remains stable until a resize starts.
        let mut b = unsafe { self.tables[t].as_mut_ptr().add(idx) };
        loop {
            for pos in 0..capacity(b) {
                if !filled(b, pos) {
                    // SAFETY: vacant slot in a live bucket.
                    unsafe {
                        (*b).entries[pos] = e.as_ptr();
                        (*b).hashes[pos] = (hash >> 56) as u8;
                        (*b).flags |= 1 << pos;
                    }
                    self.used[t] += 1;
                    return;
                }
            }
            let next = child(b);
            if next.is_null() {
                let next = Box::into_raw(Box::new(Bucket::default()));
                // SAFETY: a full unchained bucket has slot 6 occupied; move it to child slot 0.
                unsafe {
                    (*next).entries[0] = (*b).entries[6];
                    (*next).hashes[0] = (*b).hashes[6];
                    (*next).flags |= 1;
                    (*b).entries[6] = next.cast();
                    (*b).flags = ((*b).flags & !(1 << 6)) | CHAINED;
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
    fn remove_hashed(&mut self, key: &[u8], hash: u64) -> Option<EntryPtr> {
        for t in 0..2 {
            if self.tables[t].is_empty() {
                continue;
            }
            let idx = hash as usize & (self.tables[t].len() - 1);
            if t == 0 && self.rehash_idx.is_some_and(|i| idx < i) {
                continue;
            }
            // SAFETY: valid bucket in a live table.
            let root = unsafe { self.tables[t].as_mut_ptr().add(idx) };
            let mut b = root;
            while !b.is_null() {
                for pos in 0..capacity(b) {
                    // SAFETY: occupied slot points to live entry.
                    unsafe {
                        if filled(b, pos) && (*b).hashes[pos] == (hash >> 56) as u8 {
                            let e = EntryPtr::from_raw((*b).entries[pos]);
                            if e.key() == key {
                                (*b).flags &= !(1 << pos);
                                self.used[t] -= 1;
                                if self.pause == 0 {
                                    self.compact(root, b, pos, t);
                                }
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
                // SAFETY: last slot is live, hole is vacant, and both buckets belong to table.
                unsafe {
                    (*hole).entries[pos] = (*last).entries[i];
                    (*hole).hashes[pos] = (*last).hashes[i];
                    (*hole).flags |= 1 << pos;
                    (*last).flags &= !(1 << i);
                }
            }
        }
        if !before.is_null() {
            // SAFETY: last is a boxed child with no more than one remaining entry after removal.
            unsafe {
                let remaining = (0..7).find(|&i| filled(last, i));
                if ((*last).flags & 0x7f).count_ones() <= 1 {
                    (*before).flags &= !CHAINED;
                    if let Some(i) = remaining {
                        (*before).entries[6] = (*last).entries[i];
                        (*before).hashes[6] = (*last).hashes[i];
                        (*before).flags |= 1 << 6;
                    }
                    drop(Box::from_raw(last));
                    self.children[t] -= 1;
                }
            }
        }
    }
    pub fn remove(&mut self, key: &[u8]) -> Option<EntryPtr> {
        self.step_on_read();
        self.step_on_write();
        let e = self.remove_hashed(key, self.hash(key));
        if e.is_some() {
            self.shrink_if_needed();
        }
        e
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
                // SAFETY: occupied slots point to live entries.
                unsafe {
                    if filled(b, pos) {
                        entries.push(EntryPtr::from_raw((*b).entries[pos]));
                    }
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
                // SAFETY: occupied slot contains a live entry.
                unsafe {
                    if filled(b, pos) {
                        out.push(EntryPtr::from_raw((*b).entries[pos]));
                    }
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
    slot: *mut *mut u8,
    active: bool,
}
impl FindRef<'_> {
    pub fn replace(mut self, new: EntryPtr) {
        // SAFETY: the exclusive table borrow and pause keep this occupied slot stable.
        unsafe {
            *self.slot = new.as_ptr();
        }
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
        // SAFETY: all-zero is a valid Bucket (integers and null raw pointers).
        let zero: Bucket = unsafe { std::mem::zeroed() };
        let d = Bucket::default();
        // SAFETY: Bucket is plain old data (u8s and raw pointers), 64 bytes.
        let (a, b) = unsafe {
            (
                std::mem::transmute::<Bucket, [u8; 64]>(zero),
                std::mem::transmute::<Bucket, [u8; 64]>(d),
            )
        };
        assert_eq!(a, [0u8; 64]);
        assert_eq!(b, [0u8; 64]);
        assert_eq!(zero.flags, 0);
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
        while !(db.rehashing() && db.keys.tables[0].len() >= 8192) {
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
            if db.rehashing() && db.keys.rehash_idx.is_some_and(|i| i >= 2048) {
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
