// UI RED `find_result_mutation` (ADR-0010 (c) Appendix A, step 1a): the read
// surface hands out `*const`, and the entry mutators take `EntryMut`, so
// mutating through a `find` result cannot compile.
use encodings::entry as ent;
use encodings::hashtable as ht;
use std::ffi::c_void;

fn mutate(t: *mut ht::Hashtable, k: *const c_void) {
    let mut e: *const c_void = std::ptr::null();
    unsafe {
        ht::hashtable_find(t, k, Some(&mut e));
        // ERROR: `entry_update` takes `EntryMut`, not a raw pointer.
        let _ = ent::entry_update(e as *mut ent::Entry, None, -1);
    }
}
