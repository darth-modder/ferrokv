//! Exact ports of Valkey 9.1.2's compact encodings (ADR-0007). Currently: [`listpack`].
//!
//! This crate is audited like `keyspace`: it uses `unsafe` on purpose, because the encodings
//! are raw byte blobs addressed by a bare pointer (no Box/Vec wrapper) that grow by exact
//! `realloc`, exactly as Valkey does. Every `unsafe` block carries a `// SAFETY:` comment.
pub mod listpack;

// With a size-class allocator the listpack asks the allocator for the size class of its block
// (`alloc_acct::block_usable_size`), which is only sound when that allocator really is the
// global one. Test binaries therefore install it (Miri uses the system allocator).
#[cfg(all(
    test,
    any(feature = "jemalloc", feature = "mimalloc"),
    not(feature = "size-check"),
    not(miri)
))]
#[global_allocator]
static TEST_ALLOC: alloc_acct::AccountedAllocator = alloc_acct::AccountedAllocator;

// Test-only checking allocator (feature `size-check`): wraps AccountedAllocator and verifies
// the Layout size of every dealloc/realloc.
#[cfg(all(
    test,
    feature = "size-check",
    any(feature = "jemalloc", feature = "mimalloc"),
    not(miri)
))]
mod size_check;
