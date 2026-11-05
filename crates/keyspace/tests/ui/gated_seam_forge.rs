// Gated-seam forge (ADR-0010 (c) step 1a H1), run TWICE by
// scripts/ci-1a-forge-red.sh — never compiled into any target:
// - run A links production rlibs (no `oracle-seams` downstream): none of the
//   three seams resolve, so each must be an E0599 — the cfg gate holding;
// - run B links ONLY an `oracle-seams` `encodings` rlib (never keyspace, to
//   avoid feature skew): the same three spellings must each be a `disallowed`
//   denial — i.e. even where the seams exist, unsanctioned downstream code
//   cannot use them.
// It is a separate file from `mint_forge.rs` on purpose: resolution failures
// suppress clippy's lint pass, so mixing E0599 cases with disallowed-denial
// cases would hide the latter.
#![allow(dead_code)]
use std::ffi::c_void;

fn forge_gated_mint(ht: *mut encodings::hashtable::Hashtable) {
    let _tm = unsafe { encodings::hashtable::TableMut::__mint(ht) };
}

fn forge_gated_mint_unchecked(e: *mut c_void) {
    let _em = unsafe { encodings::hashtable::EntryMut::__mint_unchecked(e) };
}

fn forge_gated_from_raw(e: *mut encodings::entry::Entry) {
    let _o = unsafe { encodings::entry::OwnedEntry::__from_raw(e) };
}
