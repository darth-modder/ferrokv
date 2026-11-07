//! Exact ports of Valkey 9.1.2's compact encodings (ADR-0007). Currently: [`listpack`], [`lzf`], [`quicklist`] and the read-only [`ziplist`] loader.
//!
//! This crate is audited like `keyspace`: it uses `unsafe` on purpose, because the encodings
//! are raw byte blobs addressed by a bare pointer (no Box/Vec wrapper) that grow by exact
//! `realloc`, exactly as Valkey does. Every `unsafe` block carries a `// SAFETY:` comment.
pub mod entry;
pub mod fpconv;
pub mod hashtable;
pub mod intset;
pub mod listpack;
pub mod lzf;
pub mod quicklist;
pub mod skiplist;
pub mod vset;
pub mod ziplist;
pub mod zipmap;

// With a size-class allocator the listpack asks the allocator for the size class of its block
// (`alloc_acct::block_usable_size`), which is only sound when that allocator really is the
// global one. Test binaries therefore install it (also with the system allocator, so the
// quicklist tests can compare their byte counter with the allocator's own slot accounting;
// Miri uses the plain system allocator and skips that comparison).
#[cfg(all(test, not(feature = "size-check"), not(miri)))]
alloc_acct::install_global_allocator!();

// Test-only checking allocator (feature `size-check`): wraps AccountedAllocator and verifies
// the Layout size of every dealloc/realloc.
#[cfg(all(
    test,
    feature = "size-check",
    any(feature = "jemalloc", feature = "mimalloc"),
    not(miri)
))]
mod size_check;
