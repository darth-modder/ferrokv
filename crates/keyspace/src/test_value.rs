//! A minimal value object used by this crate's tests: a byte string behind a bare
//! allocation `[bytes: usize][len: usize][payload...]`, with an exact-size realloc on growth
//! like a listpack. It is registered as a sorted set in skiplist encoding and serialises as an RDB
//! string, so the snapshot tests can read its pre-images back as plain bytes.
//!
//! Behind `test-hooks` it is also visible to other crates' tests (the server forbids
//! `unsafe`, so it installs objects through [`install`]); never in production builds.
use crate::snapshot_stream::rdb_raw_string;
use crate::{Encoding, ObjType, ValueOps, register_value_ops};
use std::alloc::{Layout, alloc, dealloc, handle_alloc_error, realloc};
use std::ptr::NonNull;

pub const TY: ObjType = ObjType::Zset;
pub const ENC: Encoding = Encoding::Skiplist;
const HDR: usize = 16;

struct TestOps;
static OPS: TestOps = TestOps;

pub fn register() {
    register_value_ops(TY, ENC, &OPS);
}

/// Test-only installer for crates that forbid `unsafe` (behind `test-hooks`, never
/// production): registers the test encoding and installs `payload` as a value object at
/// `key`, so over-cap *object* gates can be driven without raw pointers.
#[cfg(feature = "test-hooks")]
pub fn install(db: &mut crate::Db, key: &[u8], payload: &[u8], expire: Option<i64>) {
    register();
    // SAFETY: `make` returns a live object of the registered layout, owned by nobody;
    // ownership moves to the Db here.
    unsafe { db.set_object(key, TY, ENC, make(payload), expire) };
}

fn layout(len: usize) -> Layout {
    Layout::from_size_align(HDR + len, 8).expect("test value layout")
}
fn payload_len(v: NonNull<u8>) -> usize {
    // SAFETY: every test value starts with the two header words.
    unsafe { v.as_ptr().cast::<usize>().add(1).read() }
}

/// A new value holding `bytes`.
pub fn make(bytes: &[u8]) -> NonNull<u8> {
    let l = layout(bytes.len());
    // SAFETY: nonzero layout, failure handled; the header and payload stay inside it.
    unsafe {
        let p = alloc(l);
        if p.is_null() {
            handle_alloc_error(l);
        }
        p.cast::<usize>().write(alloc_acct::usable_size(l));
        p.cast::<usize>().add(1).write(bytes.len());
        std::ptr::copy_nonoverlapping(bytes.as_ptr(), p.add(HDR), bytes.len());
        NonNull::new(p).expect("non-null")
    }
}
/// The payload of a value.
pub fn bytes<'a>(v: NonNull<u8>) -> &'a [u8] {
    // SAFETY: the caller keeps the value live and unmutated for `'a`.
    unsafe { std::slice::from_raw_parts(v.as_ptr().add(HDR), payload_len(v)) }
}
/// Appends `extra` with an exact realloc (the pointer moves) and returns the new pointer.
/// Callers must hold write access (`ObjWrite::assert_writable`).
#[cfg_attr(not(test), allow(dead_code))]
pub fn append(v: NonNull<u8>, extra: &[u8]) -> NonNull<u8> {
    let len = payload_len(v);
    let new_len = len + extra.len();
    // SAFETY: `v` was allocated with `layout(len)`; the new size is nonzero.
    unsafe {
        let p = realloc(v.as_ptr(), layout(len), HDR + new_len);
        if p.is_null() {
            handle_alloc_error(layout(new_len));
        }
        p.cast::<usize>()
            .write(alloc_acct::usable_size(layout(new_len)));
        p.cast::<usize>().add(1).write(new_len);
        std::ptr::copy_nonoverlapping(extra.as_ptr(), p.add(HDR + len), extra.len());
        NonNull::new(p).expect("non-null")
    }
}

// SAFETY: the test object is a counted byte buffer: `rdb_save` only reads it, `alloc_bytes`
// returns its exact capacity header, and clone and free are a matching allocate and release.
unsafe impl ValueOps for TestOps {
    unsafe fn clone_value(&self, value: NonNull<u8>) -> NonNull<u8> {
        make(bytes(value))
    }
    unsafe fn free(&self, value: NonNull<u8>) {
        // SAFETY: the value was allocated with `layout(len)`.
        unsafe { dealloc(value.as_ptr(), layout(payload_len(value))) };
    }
    unsafe fn alloc_bytes(&self, value: NonNull<u8>) -> usize {
        // SAFETY: the first header word is the byte counter.
        unsafe { value.as_ptr().cast::<usize>().read() }
    }
    unsafe fn rdb_save(&self, value: NonNull<u8>, out: &mut Vec<u8>) -> u8 {
        rdb_raw_string(out, bytes(value));
        0
    }
}
