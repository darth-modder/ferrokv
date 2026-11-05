// UI RED `gated_seam` (ADR-0010 (c) Appendix A, step 1a F4): the gated
// raw-pointer seams (`__mint`, `__mint_unchecked`, `__from_raw`) exist only
// under `cfg(test)` inside `encodings` or the `oracle-seams` cargo feature,
// so downstream code naming them must fail with E0599 — the cfg gate holding.
// Removing a gate (making a seam always available) lets this file compile, and
// the test below fails; unsanctioned use where the seams DO exist is instead
// denied by the workspace clippy.toml `disallowed_methods` ban (pinned by
// scripts/ci-1a-forge-red.sh runs A2/B).
//
// Separate file from `handle_from_raw_ptr.rs` on purpose: a resolution
// failure (E0599) aborts rustc before type checking, so mixing a gated-seam
// case into the privacy RED would suppress the privacy diagnostics the other
// file asserts.
use std::ffi::c_void;

fn forge(ht: *mut encodings::hashtable::Hashtable, e: *mut c_void) {
    // ERROR: no such function downstream — the `__mint` gate holds.
    let _tm = unsafe { encodings::hashtable::TableMut::__mint(ht) };
    // ERROR: no such function downstream — the `__mint_unchecked` gate holds.
    let _em = unsafe { encodings::hashtable::EntryMut::__mint_unchecked(e) };
    // ERROR: no such function downstream — the `__from_raw` gate holds.
    let _o =
        unsafe { encodings::entry::OwnedEntry::__from_raw(e as *mut encodings::entry::Entry) };
}
