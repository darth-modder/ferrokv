//! Allocation accounting using requested layouts and allocator size classes.
#![cfg_attr(all(feature = "jemalloc", feature = "mimalloc"), allow(dead_code))]

#[cfg(not(any(feature = "jemalloc", feature = "mimalloc")))]
use std::alloc::System;
use std::alloc::{GlobalAlloc, Layout};
use std::sync::atomic::{AtomicIsize, AtomicUsize, Ordering};

#[cfg(all(feature = "jemalloc", feature = "mimalloc"))]
compile_error!("select exactly one allocator");

#[repr(align(64))]
struct UsedSlot(AtomicIsize);
#[repr(align(64))]
struct CategorySlot(AtomicUsize);
static USED: [UsedSlot; 16] = [const { UsedSlot(AtomicIsize::new(0)) }; 16];
static CATEGORIES: [CategorySlot; 4] = [const { CategorySlot(AtomicUsize::new(0)) }; 4];

#[derive(Clone, Copy, Debug)]
#[repr(usize)]
pub enum Category {
    SnapshotBuffer = 0,
    ClientBuffers = 1,
    AofBuffer = 2,
    ReplicationBacklog = 3,
}

pub fn charge(category: Category, bytes: usize) {
    CATEGORIES[category as usize]
        .0
        .fetch_add(bytes, Ordering::Relaxed);
}
pub fn discharge(category: Category, bytes: usize) {
    CATEGORIES[category as usize]
        .0
        .fetch_sub(bytes, Ordering::Relaxed);
}
pub fn category_bytes(category: Category) -> usize {
    CATEGORIES[category as usize].0.load(Ordering::Relaxed)
}
pub fn used_bytes() -> usize {
    let total: i128 = USED
        .iter()
        .map(|s| s.0.load(Ordering::Relaxed) as i128)
        .sum();
    total.max(0) as usize
}
pub fn slot_bytes(slot: usize) -> isize {
    USED[slot].0.load(Ordering::Relaxed)
}

thread_local! { static SLOT: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }
/// Set a fixed accounting slot for the current executor or I/O thread.
pub fn set_thread_slot(slot: usize) {
    assert!(slot < USED.len());
    SLOT.with(|s| s.set(slot));
}
fn slot() -> usize {
    SLOT.try_with(std::cell::Cell::get).unwrap_or(0)
}

pub fn usable_size(layout: Layout) -> usize {
    #[cfg(feature = "jemalloc")]
    {
        let flags = if layout.align() > 8 {
            tikv_jemalloc_sys::MALLOCX_ALIGN(layout.align())
        } else {
            0
        };
        // SAFETY: nallocx only inspects size and alignment flags.
        unsafe { tikv_jemalloc_sys::nallocx(layout.size().max(1), flags) }
    }
    #[cfg(all(not(feature = "jemalloc"), feature = "mimalloc"))]
    {
        // SAFETY: mi_good_size only inspects the requested size.
        unsafe { libmimalloc_sys::mi_good_size(layout.size().max(layout.align())) }
    }
    #[cfg(not(any(feature = "jemalloc", feature = "mimalloc")))]
    {
        layout.size()
    }
}

/// Usable size of the live block at `ptr`: the size class when the selected allocator can
/// report it (jemalloc `sallocx`, mimalloc `mi_usable_size`), otherwise `requested`, the size
/// the caller knows it asked for. Used by objects that grow in place by exact realloc and
/// hold no allocation size of their own (listpack).
///
/// # Safety
/// `ptr` must be a live block obtained from the selected allocator (that is, through
/// `AccountedAllocator` as the global allocator when `jemalloc` or `mimalloc` is on).
pub unsafe fn block_usable_size(ptr: *const u8, requested: usize) -> usize {
    require_accounted_global_allocator();
    #[cfg(feature = "jemalloc")]
    {
        let _ = requested;
        // SAFETY: the caller guarantees `ptr` is a live jemalloc block.
        unsafe { tikv_jemalloc_sys::sallocx(ptr.cast(), 0) }
    }
    #[cfg(all(not(feature = "jemalloc"), feature = "mimalloc"))]
    {
        let _ = requested;
        // SAFETY: the caller guarantees `ptr` is a live mimalloc block.
        unsafe { libmimalloc_sys::mi_usable_size(ptr.cast()) }
    }
    #[cfg(not(any(feature = "jemalloc", feature = "mimalloc")))]
    {
        let _ = ptr;
        requested
    }
}

/// Set by the first allocation that goes through [`AccountedAllocator`].
#[cfg(any(feature = "jemalloc", feature = "mimalloc"))]
static INSTALLED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

#[cfg(any(feature = "jemalloc", feature = "mimalloc"))]
#[inline(always)]
fn mark_installed() {
    // Load first so the hot path stays a shared read once the flag is set.
    if !INSTALLED.load(Ordering::Relaxed) {
        INSTALLED.store(true, Ordering::Relaxed);
    }
}
#[cfg(not(any(feature = "jemalloc", feature = "mimalloc")))]
#[inline(always)]
fn mark_installed() {}

/// True when [`AccountedAllocator`] has served an allocation, that is, it is the process's
/// `#[global_allocator]` (any Rust program allocates before `main`). Without the `jemalloc` or
/// `mimalloc` feature the selected allocator is `System`, which is always usable, so this is
/// always true.
pub fn accounted_allocator_installed() -> bool {
    #[cfg(any(feature = "jemalloc", feature = "mimalloc"))]
    {
        INSTALLED.load(Ordering::Relaxed)
    }
    #[cfg(not(any(feature = "jemalloc", feature = "mimalloc")))]
    {
        true
    }
}

/// Panics, with an explanation, in a debug build when [`block_usable_size`] would be called in
/// a process whose global allocator is not [`AccountedAllocator`]. That is undefined behaviour
/// (jemalloc `sallocx` or `mi_usable_size` on a block from another allocator), so callers that
/// own such blocks (`encodings::listpack`) also call this when they allocate.
#[inline(always)]
pub fn require_accounted_global_allocator() {
    debug_assert!(
        accounted_allocator_installed(),
        "alloc-acct was built with the jemalloc or mimalloc feature, but AccountedAllocator is \
         not this binary's #[global_allocator]: size-class queries on blocks from another \
         allocator are undefined behaviour. Add \
         `#[global_allocator] static A: alloc_acct::AccountedAllocator = alloc_acct::AccountedAllocator;`"
    );
}

/// Runtime state of jemalloc's background purge thread (`mallctl("background_thread")`).
/// `None` when jemalloc is not the allocator or the query failed.
#[cfg(feature = "jemalloc")]
pub fn jemalloc_background_thread() -> Option<bool> {
    let mut v = false;
    let mut len = std::mem::size_of::<bool>();
    // SAFETY: name is NUL-terminated; oldp/oldlenp point to a bool and its size.
    let rc = unsafe {
        tikv_jemalloc_sys::mallctl(
            c"background_thread".as_ptr(),
            (&mut v as *mut bool).cast(),
            &mut len,
            std::ptr::null_mut(),
            0,
        )
    };
    (rc == 0).then_some(v)
}
#[cfg(not(feature = "jemalloc"))]
pub fn jemalloc_background_thread() -> Option<bool> {
    None
}

/// The process allocator's name for INFO `mem_allocator` (FT-1, 4c-B).
///
/// `jemalloc-<major>.<minor>.<bugfix>` from `mallctl("version")` (Valkey's
/// `zmalloc.h:ZMALLOC_LIB` shape), `mimalloc-<v/100>.<(v/10)%10>.<v%10>` from
/// `mi_version()` (212 -> `mimalloc-2.1.2`), or `libc` otherwise.
pub fn allocator_name() -> String {
    #[cfg(feature = "jemalloc")]
    {
        let mut vp: *const std::os::raw::c_char = std::ptr::null();
        let mut len = std::mem::size_of::<*const std::os::raw::c_char>();
        // SAFETY: name is NUL-terminated; oldp/oldlenp point to a char* and its size.
        let rc = unsafe {
            tikv_jemalloc_sys::mallctl(
                c"version".as_ptr(),
                (&mut vp as *mut *const std::os::raw::c_char).cast(),
                &mut len,
                std::ptr::null_mut(),
                0,
            )
        };
        if rc == 0 && !vp.is_null() {
            // SAFETY: jemalloc returns a NUL-terminated static version string.
            let s = unsafe { std::ffi::CStr::from_ptr(vp) }.to_string_lossy();
            let ver = s.split('-').next().unwrap_or(&s);
            return format!("jemalloc-{ver}");
        }
        "libc".to_string()
    }
    #[cfg(all(not(feature = "jemalloc"), feature = "mimalloc"))]
    {
        // SAFETY: `mi_version` is a pure accessor in libmimalloc.
        let v = unsafe { libmimalloc_sys::mi_version() };
        if v > 0 {
            return format!("mimalloc-{}.{}.{}", v / 100, (v / 10) % 10, v % 10);
        }
        "libc".to_string()
    }
    #[cfg(not(any(feature = "jemalloc", feature = "mimalloc")))]
    {
        "libc".to_string()
    }
}

pub struct AccountedAllocator;

// With the `global` feature this crate installs the allocator itself, so a binary that
// enables a size-class allocator cannot forget it (the listpack queries the size class of a
// live block, which is undefined behaviour on a block from another allocator) and cannot
// install a second one (that is a link error).
#[cfg(feature = "global")]
#[cfg(not(any(feature = "jemalloc", feature = "mimalloc")))]
compile_error!("the `global` feature needs the `jemalloc` or `mimalloc` feature");
#[cfg(feature = "global")]
#[global_allocator]
static GLOBAL: AccountedAllocator = AccountedAllocator;

/// Installs [`AccountedAllocator`] as this binary's `#[global_allocator]` unless the `global`
/// feature already does (cargo unifies features across a build, so `-p server` together with
/// `-p keyspace` turns `global` on for keyspace's test and bench binaries too; a second
/// `#[global_allocator]` is a link error). The choice is made by alloc-acct's own features,
/// so it is correct under feature unification. Invoke at most once per binary.
#[cfg(feature = "global")]
#[macro_export]
macro_rules! install_global_allocator {
    () => {};
}
#[cfg(not(feature = "global"))]
#[macro_export]
macro_rules! install_global_allocator {
    () => {
        #[global_allocator]
        static __ACCOUNTED_GLOBAL: $crate::AccountedAllocator = $crate::AccountedAllocator;
    };
}

#[cfg(feature = "jemalloc")]
const INNER: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;
#[cfg(all(not(feature = "jemalloc"), feature = "mimalloc"))]
const INNER: mimalloc::MiMalloc = mimalloc::MiMalloc;
#[cfg(not(any(feature = "jemalloc", feature = "mimalloc")))]
const INNER: System = System;

// SAFETY: forwarding preserves GlobalAlloc's pointer and layout contract.
unsafe impl GlobalAlloc for AccountedAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: delegated to the selected allocator with the same layout.
        let ptr = unsafe { INNER.alloc(layout) };
        mark_installed();
        if !ptr.is_null() {
            USED[slot()]
                .0
                .fetch_add(usable_size(layout) as isize, Ordering::Relaxed);
        }
        ptr
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        // SAFETY: delegated to the selected allocator with the same layout.
        let ptr = unsafe { INNER.alloc_zeroed(layout) };
        mark_installed();
        if !ptr.is_null() {
            USED[slot()]
                .0
                .fetch_add(usable_size(layout) as isize, Ordering::Relaxed);
        }
        ptr
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        USED[slot()]
            .0
            .fetch_sub(usable_size(layout) as isize, Ordering::Relaxed);
        // SAFETY: caller guarantees this pointer was allocated with layout.
        unsafe { INNER.dealloc(ptr, layout) };
    }
    unsafe fn realloc(&self, ptr: *mut u8, old: Layout, new_size: usize) -> *mut u8 {
        // SAFETY: caller guarantees the old allocation's pointer and layout.
        let next = unsafe { INNER.realloc(ptr, old, new_size) };
        mark_installed();
        if !next.is_null() {
            // SAFETY: GlobalAlloc::realloc's contract requires new_size, rounded up to a
            // multiple of old.align(), to not overflow isize, and old.align() is already a
            // valid power-of-two alignment, so this layout is valid. No panic in the allocator.
            let new = unsafe { Layout::from_size_align_unchecked(new_size, old.align()) };
            let counter = &USED[slot()].0;
            counter.fetch_sub(usable_size(old) as isize, Ordering::Relaxed);
            counter.fetch_add(usable_size(new) as isize, Ordering::Relaxed);
        }
        next
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// FT-1 (4c-B): `allocator_name` names the allocator this build ships.
    #[test]
    fn allocator_name_reports_the_global_allocator() {
        let name = allocator_name();
        assert!(!name.is_empty());
        #[cfg(feature = "jemalloc")]
        assert!(name.starts_with("jemalloc-"), "got {name}");
        #[cfg(all(not(feature = "jemalloc"), feature = "mimalloc"))]
        assert!(name.starts_with("mimalloc-"), "got {name}");
        #[cfg(not(any(feature = "jemalloc", feature = "mimalloc")))]
        assert_eq!(name, "libc", "got {name}");
    }

    /// B12 (4c fix round 1): print the runtime `opt.*` values of the jemalloc
    /// this build ships. Printer only; ignores failures of individual reads.
    #[cfg(feature = "jemalloc")]
    #[test]
    #[ignore = "B12 report printer; run explicitly with --ignored --nocapture"]
    fn print_jemalloc_runtime_opts() {
        use std::ffi::CStr;
        use std::mem::size_of;
        use std::os::raw::c_void;

        // SAFETY (all three helpers): `name` is a NUL-terminated `CStr` and
        // each `oldp`/`oldlenp` pair points at a live, correctly sized local
        // whose length matches what jemalloc documents for that mallctl.
        unsafe fn get_bool(name: &CStr) -> Option<bool> {
            let mut v: bool = false;
            let mut len = size_of::<bool>();
            let rc = unsafe {
                tikv_jemalloc_sys::mallctl(
                    name.as_ptr(),
                    (&mut v as *mut bool).cast::<c_void>(),
                    &mut len,
                    std::ptr::null_mut(),
                    0,
                )
            };
            (rc == 0).then_some(v)
        }
        // SAFETY: as above; jemalloc writes one `ssize_t` and updates `len`.
        unsafe fn get_ssize(name: &CStr) -> Option<isize> {
            let mut v: isize = 0;
            let mut len = size_of::<isize>();
            let rc = unsafe {
                tikv_jemalloc_sys::mallctl(
                    name.as_ptr(),
                    (&mut v as *mut isize).cast::<c_void>(),
                    &mut len,
                    std::ptr::null_mut(),
                    0,
                )
            };
            (rc == 0).then_some(v)
        }
        // SAFETY: `opt.*` string mallctls return a `const char *` and require
        // `*oldlenp == size_of::<*const c_char>()`. We read the pointer, then
        // dereference it as a NUL-terminated jemalloc-owned static string.
        unsafe fn get_cstr(name: &CStr) -> Option<String> {
            let mut p: *const std::os::raw::c_char = std::ptr::null();
            let mut len = size_of::<*const std::os::raw::c_char>();
            let rc = unsafe {
                tikv_jemalloc_sys::mallctl(
                    name.as_ptr(),
                    (&mut p as *mut *const std::os::raw::c_char).cast::<c_void>(),
                    &mut len,
                    std::ptr::null_mut(),
                    0,
                )
            };
            if rc != 0 || p.is_null() {
                return None;
            }
            // SAFETY: mallctl wrote a non-null `const char *` to a static,
            // NUL-terminated jemalloc option string (F7).
            Some(unsafe { CStr::from_ptr(p) }.to_string_lossy().into_owned())
        }
        println!("allocator_name={}", allocator_name());
        println!("opt.thp={:?}", unsafe { get_cstr(c"opt.thp") });
        println!(
            "sys_thp_enabled={:?}",
            std::fs::read_to_string("/sys/kernel/mm/transparent_hugepage/enabled")
                .ok()
                .map(|s| s.trim().to_string())
        );
        println!("opt.retain={:?}", unsafe { get_bool(c"opt.retain") });
        println!("opt.dirty_decay_ms={:?}", unsafe {
            get_ssize(c"opt.dirty_decay_ms")
        });
        println!("opt.muzzy_decay_ms={:?}", unsafe {
            get_ssize(c"opt.muzzy_decay_ms")
        });
        println!("background_thread={:?}", jemalloc_background_thread());
    }
    // Each test uses its own accounting slots (tests run on their own threads), so the
    // assertions do not depend on what other tests allocate concurrently.
    #[test]
    fn cross_thread_free_keeps_total() {
        const A: usize = 12;
        const B: usize = 13;
        set_thread_slot(A);
        let before = slot_bytes(A) + slot_bytes(B);
        let layout = Layout::from_size_align(48, 8).expect("layout");
        // SAFETY: the layout is valid and the returned pointer is checked.
        let ptr = unsafe { AccountedAllocator.alloc(layout) };
        assert!(!ptr.is_null());
        assert!(slot_bytes(A) > slot_bytes(B));
        let addr = ptr as usize;
        std::thread::spawn(move || {
            set_thread_slot(B);
            // SAFETY: this allocation came from AccountedAllocator with the same layout.
            unsafe {
                AccountedAllocator.dealloc(addr as *mut u8, layout);
            }
        })
        .join()
        .expect("thread joined");
        assert_eq!(slot_bytes(A) + slot_bytes(B), before);
        assert!(
            slot_bytes(B) < 0,
            "free was charged to the freeing thread's slot"
        );
    }
    #[test]
    fn roundtrip() {
        const S: usize = 14;
        set_thread_slot(S);
        let before = slot_bytes(S);
        let layout = Layout::from_size_align(48, 8).expect("layout");
        // SAFETY: the same allocator and layout are used for allocation and deallocation.
        let p = unsafe { AccountedAllocator.alloc(layout) };
        assert!(!p.is_null());
        assert!(slot_bytes(S) >= before + 48);
        // SAFETY: p came from the call above with this layout; the new size is valid.
        let p = unsafe { AccountedAllocator.realloc(p, layout, 200) };
        assert!(!p.is_null());
        assert!(slot_bytes(S) >= before + 200);
        let layout = Layout::from_size_align(200, 8).expect("layout");
        // SAFETY: p is the live reallocation of size 200.
        unsafe {
            AccountedAllocator.dealloc(p, layout);
        }
        assert_eq!(slot_bytes(S), before);
    }
}
