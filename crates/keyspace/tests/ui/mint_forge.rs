// CLIPPY RED (ADR-0010 (c) step 1a H1): from downstream of `encodings` —
// production keyspace/server code naming only the public funnel surface — no
// banned path can be used. This file must FAIL `clippy -D warnings`
// (path-resolved `clippy::disallowed_methods`, workspace clippy.toml): it is
// pinned by scripts/ci-1a-forge-red.sh, never compiled into any target.
//
// Covered bans and spellings (each asserted by name in forge-red's log):
// - `TableMut::mint`: direct call, alias call (`TM::mint`), `<Type>::` call,
//   and all three as *values* (`let f = TM::mint; f(...)`);
// - `hashtable_add` / `hashtable_add_or_find`: call and as-value;
// - `chain_mut`: call (via the minted handle above) and as-value;
// - `Db::start_snapshot_run` (2a-ii M1/L11): as-value, plain and UFCS.
// The gated raw mints live in `gated_seam_forge.rs` (same script): they do
// not resolve in this build, and resolution failures suppress clippy's lint
// pass, so they must be a separate file from the disallowed-denial cases.
#![allow(dead_code)]
use encodings::hashtable::TableMut as TM;
use std::ffi::c_void;

fn forge_direct(ht: *mut encodings::hashtable::Hashtable) {
    // Same-scope junk witness: compiles under rustc, denied by clippy.
    let mut junk = ();
    let mut tm = unsafe { TM::mint(ht, &mut junk) };
    let _cm = unsafe { encodings::hashtable::chain_mut(&mut tm, 0, 0) };
}

fn forge_qualified(ht: *mut encodings::hashtable::Hashtable) {
    // Fully-qualified spelling: same callee, same denial.
    let mut junk = ();
    let _tm = unsafe { <encodings::hashtable::TableMut>::mint(ht, &mut junk) };
}

fn forge_fnptr_alias(ht: *mut encodings::hashtable::Hashtable) {
    // Alias as a value: the path still resolves to the banned callee.
    let mut junk = ();
    let f = TM::mint;
    let _tm = unsafe { f(ht, &mut junk) };
}

fn forge_fnptr_full(ht: *mut encodings::hashtable::Hashtable) {
    // Full path as a value: same denial.
    let mut junk = ();
    let f = encodings::hashtable::TableMut::mint;
    let _tm = unsafe { f(ht, &mut junk) };
}

fn forge_fnptr_qualified(ht: *mut encodings::hashtable::Hashtable) {
    // Qualified path as a value: same denial.
    let mut junk = ();
    let f = <encodings::hashtable::TableMut>::mint;
    let _tm = unsafe { f(ht, &mut junk) };
}

fn forge_add(ht: *mut encodings::hashtable::Hashtable, e: *mut c_void) {
    let _b = unsafe { encodings::hashtable::hashtable_add(ht, e) };
}

fn forge_add_fnptr(ht: *mut encodings::hashtable::Hashtable, e: *mut c_void) {
    let f = encodings::hashtable::hashtable_add;
    let _b = unsafe { f(ht, e) };
}

fn forge_add_or_find(ht: *mut encodings::hashtable::Hashtable, e: *mut c_void) {
    let _b = unsafe { encodings::hashtable::hashtable_add_or_find(ht, e, None) };
}

fn forge_add_or_find_fnptr(ht: *mut encodings::hashtable::Hashtable, e: *mut c_void) {
    let f = encodings::hashtable::hashtable_add_or_find;
    let _b = unsafe { f(ht, e, None) };
}

fn forge_chain_mut_fnptr(tm: &mut encodings::hashtable::TableMut<'_>) {
    let f = encodings::hashtable::chain_mut;
    let _cm = unsafe { f(tm, 0, 0) };
}

fn forge_start_snapshot_run_value() {
    // As-value spelling of the keyspace attach ban: the path still resolves
    // to the banned callee even when it is not called here.
    let f = keyspace::Db::start_snapshot_run;
    let _ = f;
}

fn forge_start_snapshot_run_ufcs_value() {
    // UFCS path as a value: same callee, same denial.
    let f = <keyspace::Db>::start_snapshot_run;
    let _ = f;
}

// ADR-0010 (c) 4e-2h carry (a) / 4c-B B6: the test-only copy-step delay
// setters are clippy-banned outside the single sanctioned gate-negative site.
fn forge_copy_step_setters() {
    encodings::hashtable::view::set_copy_step_sleep_us(1);
    encodings::hashtable::view::set_copy_step_spin_us(1);
}
