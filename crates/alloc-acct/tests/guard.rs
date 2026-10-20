//! This test binary deliberately installs no `#[global_allocator]`: with the jemalloc or
//! mimalloc feature, asking for a block's size class must then fail loudly (debug builds)
//! instead of calling `sallocx`/`mi_usable_size` on a block from the system allocator.
#![cfg(all(
    any(feature = "jemalloc", feature = "mimalloc"),
    debug_assertions,
    not(miri)
))]

#[test]
#[should_panic(expected = "#[global_allocator]")]
fn block_usable_size_without_accounted_global_allocator_panics() {
    assert!(!alloc_acct::accounted_allocator_installed());
    // The check fires before the pointer is looked at, so null is fine here.
    // SAFETY: never reaches the allocator query; the guard panics first.
    let _ = unsafe { alloc_acct::block_usable_size(std::ptr::null(), 0) };
}
