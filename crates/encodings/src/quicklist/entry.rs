//! The node-entry pointer, and the only code that may look inside it (ADR-0008, invariant I2).
//!
//! `Node.entry` is an [`Entry`], a newtype whose raw pointer is private to this module. Outside
//! it an entry can be
//! * tested and compared ([`Entry::is_null`], [`Entry::addr`]),
//! * read: [`Entry::as_ptr`] (a `*const u8`, for slices and copies) and the read-only listpack
//!   queries ([`Entry::lp_length`], [`Entry::lp_seek`], ...), and
//! * replaced or released, only through [`set_entry`] and [`release_entry`] (in this module).
//!
//! The only way to get a `*mut u8` to write through is a [`Private`] token, and the only
//! function that returns one is [`unshare`], which copies a shared leaf first. So a write to a
//! shared entry does not type-check: there is nothing to pass to `lp_insert`, `lp_delete`,
//! `lp_replace`, `lp_merge`, `realloc` or `free`. (The CI grep, scripts/check_quicklist_sites.sh,
//! stays as a second check on the call sites.) A freshly allocated listpack, plain element or
//! LZF blob is wrapped by [`Entry::from_raw`] when it is installed.
use super::*;

/// A node's entry: the packed listpack, plain element or LZF blob, or null.
#[derive(Clone, Copy)]
#[repr(transparent)]
pub(super) struct Entry(*mut u8);

impl Entry {
    pub(super) const NULL: Entry = Entry(ptr::null_mut());

    /// Wraps a pointer that is about to become a node's entry.
    ///
    /// # Safety
    /// `p` is null or a live entry of the node's form that no other node, view or orphan
    /// references.
    #[inline(always)]
    pub(super) unsafe fn from_raw(p: *mut u8) -> Entry {
        Entry(p)
    }

    #[inline(always)]
    pub(super) fn is_null(self) -> bool {
        self.0.is_null()
    }

    #[inline(always)]
    pub(super) fn addr(self) -> usize {
        self.0.addr()
    }

    /// A pointer for reading (slices, copies). Never write through it.
    #[inline(always)]
    pub(super) fn as_ptr(self) -> *const u8 {
        self.0
    }

    // Read-only queries on a packed (listpack) entry.

    /// # Safety
    /// The entry is a live raw packed listpack.
    pub(super) unsafe fn lp_bytes(self) -> usize {
        // SAFETY: by the contract; read-only.
        unsafe { lp::lp_bytes(self.0) }
    }
    /// # Safety
    /// As [`Entry::lp_bytes`].
    pub(super) unsafe fn lp_alloc_bytes(self) -> usize {
        // SAFETY: by the contract; read-only.
        unsafe { lp::lp_alloc_bytes(self.0) }
    }
    /// # Safety
    /// As [`Entry::lp_bytes`].
    pub(super) unsafe fn lp_length(self) -> usize {
        // SAFETY: by the contract; read-only.
        unsafe { lp::lp_length(self.0) }
    }
    /// An independent copy of the listpack.
    ///
    /// # Safety
    /// As [`Entry::lp_bytes`].
    pub(super) unsafe fn lp_dup(self) -> *mut u8 {
        // SAFETY: by the contract; read-only.
        unsafe { lp::lp_dup(self.0) }
    }
    /// An interior pointer to the element at `index` (null when out of range).
    ///
    /// # Safety
    /// As [`Entry::lp_bytes`].
    pub(super) unsafe fn lp_seek(self, index: i64) -> *mut u8 {
        // SAFETY: by the contract; read-only.
        unsafe { lp::lp_seek(self.0, index) }
    }
    /// # Safety
    /// As [`Entry::lp_bytes`]; `p` is an element of it.
    pub(super) unsafe fn lp_next(self, p: *mut u8) -> *mut u8 {
        // SAFETY: by the contract; read-only.
        unsafe { lp::lp_next(self.0, p) }
    }
    /// # Safety
    /// As [`Entry::lp_bytes`]; `p` is an element of it.
    pub(super) unsafe fn lp_prev(self, p: *mut u8) -> *mut u8 {
        // SAFETY: by the contract; read-only.
        unsafe { lp::lp_prev(self.0, p) }
    }
    /// Whether `lp_merge` keeps `self` (as `first`) rather than `second`: the larger one.
    ///
    /// # Safety
    /// Both are live raw packed listpacks.
    pub(super) unsafe fn lp_merge_keeps_first(self, second: Entry) -> bool {
        // SAFETY: by the contract; read-only.
        unsafe { lp::lp_merge_keeps_first(self.0, second.0) }
    }
    /// Merges this listpack (the smaller one; only read, so it may be shared) into the private
    /// `target` (the larger one) by realloc of `target`, and returns the merged listpack (null
    /// on failure, `target` then still valid). The caller releases `self` afterwards.
    ///
    /// # Safety
    /// Both are live raw packed listpacks of different nodes; `target` is the larger.
    pub(super) unsafe fn lp_merge_into(self, target: Private, source_is_first: bool) -> *mut u8 {
        // SAFETY: by the contract; `self` is only read.
        unsafe { lp::lp_merge_into(target.ptr(), self.0, source_is_first) }
    }
    /// # Safety
    /// As [`Entry::lp_bytes`].
    pub(super) unsafe fn lp_repr(self) -> String {
        // SAFETY: by the contract; read-only.
        unsafe { lp::lp_repr(self.0) }
    }
}

#[cfg(test)]
thread_local! {
    /// Leaves copied by `unshare` on this thread (a test aid).
    static COPIES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Leaves copied by `unshare` on the calling thread so far (tests).
#[cfg(test)]
pub(super) fn unshare_copies() -> usize {
    COPIES.with(|c| c.get())
}

/// Proof that [`unshare`] ran: the packed entry it names is private to its list and may be
/// written (in place or by realloc). Only `unshare` builds one.
pub(super) struct Private(*mut u8);

impl Private {
    /// The writable pointer to the private entry.
    #[inline(always)]
    pub(super) fn ptr(self) -> *mut u8 {
        self.0
    }
}

/// The single store site of a node's `entry` (the CI grep rejects any other). Installs a new
/// entry; the previous one must already be released.
#[inline(always)]
pub(super) unsafe fn set_entry(n: *mut Node, e: Entry) {
    // SAFETY: `n` is a live node.
    unsafe { (*n).entry = e }
}

/// Releases `n`'s entry, whatever its form (port of the frees in quicklist.c, ADR-0008):
/// subtracts it from the counter, clears `B_SHARED` and nulls the entry.
/// * Not shared (the common case): the entry is freed.
/// * `B_SHARED` and the list's view tag is live: the entry becomes an [`Orphan`] handed to the
///   tag's [`ViewSlot`], which keeps it alive for the view; if the slot refuses it (the
///   view is done) it is freed.
/// * `B_SHARED` with no or a stale tag: freed.
pub(super) unsafe fn release_entry(h: *mut Header, n: *mut Node) {
    // SAFETY: `n` is a live node of `h`.
    unsafe {
        let e = (*n).entry;
        if e.is_null() {
            return;
        }
        let bytes = entry_bytes(n);
        let kind = entry_kind(n);
        acct_sub(h, bytes);
        set_entry(n, Entry::NULL);
        if !n_flag(n, B_SHARED) {
            free_entry_raw(e.0, kind);
            return;
        }
        n_set_flag(n, B_SHARED, false);
        if (*h).view.load(Ordering::Acquire) == 0 {
            // A shared bit left over from a view that is gone (its stale tag was cleared).
            free_entry_raw(e.0, kind);
            return;
        }
        orphan_or_free(h, Orphan::new(e.0, kind, bytes));
    }
}

/// Hands `o` to the slot of `h`'s tag, or drops (frees) it.
unsafe fn orphan_or_free(h: *mut Header, o: Orphan) {
    // SAFETY: `h` is a live header.
    unsafe {
        let tag = (*h).view.load(Ordering::Acquire);
        if tag != 0 {
            // An Err hands the orphan back: the slot is done or stale, so it is freed here.
            if let Some(o) = push_orphan(tag, o).err() {
                view::clear_stale_tag(h, tag);
                drop(o);
            }
        }
        // else: `o` drops here and frees the entry.
    }
}

/// Makes `n`'s raw packed entry private before a write (ADR-0008 `unshare`) and returns the
/// [`Private`] token that is the only way to a writable pointer. When `B_SHARED` is clear this
/// is one bit test. When it is set and the tag is live, the leaf is copied byte for byte
/// (`lp_dup`), the node is repointed, the old leaf becomes an [`Orphan`], the counter is
/// adjusted and every location in `rebase` that points into the old leaf is rewritten
/// (`p = new + (p - old)`, valid because the copy is byte-identical; I6). With no or a stale
/// tag the bit is just cleared.
///
/// Only raw packed nodes are unshared. PLAIN and LZF entries are never written in place; their
/// owners allocate a new entry and call [`release_entry`], which orphans the old one.
///
/// # Safety
/// `n` is a live raw packed node of `h` with an entry; every `*r` in `rebase` is a valid,
/// writable location holding null or a pointer into `n`'s current entry, and no reference to
/// that location is live across the call (callers pass raw pointers and read the location
/// afterwards).
#[inline(always)]
pub(super) unsafe fn unshare(h: *mut Header, n: *mut Node, rebase: &mut [*mut *mut u8]) -> Private {
    // SAFETY: forwarded contract.
    unsafe {
        if n_flag(n, B_SHARED) {
            unshare_slow(h, n, rebase);
        }
        debug_assert!(!(*n).entry.is_null());
        Private((*n).entry.0)
    }
}

#[cold]
#[inline(never)]
unsafe fn unshare_slow(h: *mut Header, n: *mut Node, rebase: &mut [*mut *mut u8]) {
    // SAFETY: forwarded contract of `unshare`.
    unsafe {
        debug_assert!(!is_plain(n) && !is_lzf(n), "unshare of a plain or LZF node");
        let tag = (*h).view.load(Ordering::Acquire);
        let live = tag_is_live(tag);
        if !live {
            if tag != 0 {
                view::clear_stale_tag(h, tag);
            }
            n_set_flag(n, B_SHARED, false);
            return;
        }
        // Two locations that are the same would be rebased twice, the second time from an
        // address in the copy (offset_from across allocations: UB). Hard assert, release too.
        for (i, a) in rebase.iter().enumerate() {
            for b in &rebase[i + 1..] {
                assert!(a != b, "unshare: duplicate location in the rebase list");
            }
        }
        #[cfg(test)]
        COPIES.with(|c| c.set(c.get() + 1));
        let old = (*n).entry.0;
        let old_bytes = lp::lp_alloc_bytes(old);
        let copy = lpnn(lp::lp_dup(old));
        let len = lp::lp_bytes(old);
        set_entry(n, Entry::from_raw(copy));
        acct_add(h, lp::lp_alloc_bytes(copy));
        acct_sub(h, old_bytes);
        for &loc in rebase.iter() {
            let p = *loc;
            if !p.is_null() {
                debug_assert!(p.addr() >= old.addr() && p.addr() < old.addr() + len);
                *loc = copy.add(p.offset_from(old) as usize);
            }
        }
        n_set_flag(n, B_SHARED, false);
        orphan_or_free(h, Orphan::new(old, OrphanKind::Packed, old_bytes));
    }
}
