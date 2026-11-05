// UI RED `handle_from_raw_ptr` (ADR-0010 (c) Appendix A, step 1a): funnelled
// handle types have private fields and crate-internal constructors, so building
// a handle from a raw pointer (or a struct literal) in downstream code cannot
// compile. (The hidden oracle seams are the only raw-pointer paths and are
// pinned to their allowlisted files by the CI seam grep.)
use std::ffi::c_void;

fn forge(ht: *mut encodings::hashtable::Hashtable, e: *mut c_void) {
    // ERROR: fields are private; handles are minted, never built.
    let _tm = encodings::hashtable::TableMut {
        ht,
        marker: std::marker::PhantomData,
    };
    // ERROR: same for EntryMut — `table`/`root` name the hit chain's slot, so
    // making the fields public would compile this (E0063 if the privacy guard
    // is removed without adding the fields is NOT the point; the fields must
    // be listed for the privacy RED to be valid).
    let _em = encodings::hashtable::EntryMut {
        entry: e,
        table: 0,
        root: 0,
        marker: std::marker::PhantomData,
    };
}
