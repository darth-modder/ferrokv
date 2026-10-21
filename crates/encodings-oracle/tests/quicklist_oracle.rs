//! Differential tests: the Rust quicklist port against Valkey 9.1.2's own quicklist.c.
//!
//! Every generated operation is applied to a Rust `Quicklist` and to the C quicklist (with
//! `lzf_c.c` built with `INIT_HTAB=1`, see lzf_oracle.rs). After EVERY operation the two lists
//! must agree on: entry count, node count, fill and compress depth, the full logical content
//! (read without touching either list's nodes), and for each node its container (plain or
//! packed), encoding (raw or LZF), entry count, `sz`, `recompress` and `dont_compress` flags
//! and stored bytes (the listpack or plain element when raw, the compressed bytes when LZF).
//! Pops, iterator walks and deletes must return the same values.
//!
//! One Valkey 9.1.2 defect that the Rust port deliberately does not copy is steered around (C
//! leaves a compressed tail and then asserts on the next push or pop): rotating a plain tail
//! whose predecessor is compressed (see `Pair::apply` and the port's module docs). The list's
//! compress depth is only changed while it is empty, as Valkey does (it sets the options when
//! it creates a list).
#![cfg(all(not(windows), not(miri)))]
#![allow(clippy::missing_safety_doc, clippy::too_many_arguments)]

// Links the C archives that the crate's build script compiles.
extern crate encodings_oracle;

use encodings::listpack as lp;
use encodings::quicklist::{self as rq, Direction, End, Quicklist};
use proptest::prelude::*;
use std::ffi::{c_int, c_long, c_longlong, c_ulong};
use std::ptr::{null, null_mut};
use std::sync::{Mutex, MutexGuard};

// ------------------------------------------------------------------ the C side

#[repr(C)]
struct CNode {
    prev: *mut CNode,
    next: *mut CNode,
    entry: *mut u8,
    sz: usize,
    bits: u32,
}
#[repr(C)]
struct CQl {
    head: *mut CNode,
    tail: *mut CNode,
    count: c_ulong,
    len: c_ulong,
    bits: u32,
}
#[repr(C)]
struct CIter {
    ql: *mut CQl,
    current: *mut CNode,
    zi: *mut u8,
    offset: c_long,
    direction: c_int,
}
#[repr(C)]
struct CEntry {
    ql: *const CQl,
    node: *mut CNode,
    zi: *mut u8,
    value: *mut u8,
    longval: c_longlong,
    sz: usize,
    offset: c_int,
}
impl CEntry {
    fn new() -> Self {
        CEntry {
            ql: null(),
            node: null_mut(),
            zi: null_mut(),
            value: null_mut(),
            longval: 0,
            sz: 0,
            offset: 0,
        }
    }
}

unsafe extern "C" {
    fn quicklistNew(fill: c_int, compress: c_int) -> *mut CQl;
    fn quicklistSetOptions(ql: *mut CQl, fill: c_int, compress: c_int);
    fn quicklistRelease(ql: *mut CQl);
    fn quicklistPushHead(ql: *mut CQl, v: *const u8, sz: usize) -> c_int;
    fn quicklistPushTail(ql: *mut CQl, v: *const u8, sz: usize) -> c_int;
    fn quicklistAppendListpack(ql: *mut CQl, zl: *mut u8);
    fn quicklistAppendPlainNode(ql: *mut CQl, data: *mut u8, sz: usize);
    fn quicklistInsertAfter(it: *mut CIter, e: *mut CEntry, v: *const u8, sz: usize);
    fn quicklistInsertBefore(it: *mut CIter, e: *mut CEntry, v: *const u8, sz: usize);
    fn quicklistDelEntry(it: *mut CIter, e: *mut CEntry);
    fn quicklistReplaceAtIndex(ql: *mut CQl, idx: c_long, data: *const u8, sz: usize) -> c_int;
    fn quicklistDelRange(ql: *mut CQl, start: c_long, count: c_long) -> c_int;
    fn quicklistGetIterator(ql: *mut CQl, dir: c_int) -> *mut CIter;
    fn quicklistGetIteratorEntryAtIdx(ql: *mut CQl, idx: c_longlong, e: *mut CEntry) -> *mut CIter;
    fn quicklistNext(it: *mut CIter, e: *mut CEntry) -> c_int;
    fn quicklistReleaseIterator(it: *mut CIter);
    fn quicklistCompare(e: *mut CEntry, p: *const u8, len: usize) -> c_int;
    fn quicklistDup(ql: *mut CQl) -> *mut CQl;
    fn quicklistRotate(ql: *mut CQl);
    fn quicklistPop(
        ql: *mut CQl,
        where_: c_int,
        data: *mut *mut u8,
        sz: *mut usize,
        slong: *mut c_longlong,
    ) -> c_int;
    fn quicklistSetPackedThreshold(sz: usize) -> c_int;
    fn zmalloc(sz: usize) -> *mut u8;
    fn zfree(p: *mut u8);
    // listpack.c (to build and read listpacks on the C side)
    fn lpNew(cap: usize) -> *mut u8;
    fn lpAppend(lp: *mut u8, s: *const u8, slen: u32) -> *mut u8;
    fn lpFree(lp: *mut u8);
    fn lpBytes(lp: *mut u8) -> usize;
    fn lpFirst(lp: *mut u8) -> *mut u8;
    fn lpNext(lp: *mut u8, p: *mut u8) -> *mut u8;
    fn lpGet(p: *mut u8, count: *mut i64, intbuf: *mut u8) -> *mut u8;
    fn lzf_decompress(inp: *const u8, in_len: usize, out: *mut u8, out_len: usize) -> usize;
}

fn c_fill(c: *mut CQl) -> i32 {
    // SAFETY: live C list; `fill` is the low 16 bits of the bit-field word (signed).
    unsafe { ((*c).bits & 0xFFFF) as u16 as i16 as i32 }
}
fn c_compress_depth(c: *mut CQl) -> i32 {
    // SAFETY: live C list; `compress` is bits 16..32.
    unsafe { ((*c).bits >> 16) as i32 }
}

const NB_COUNT: u32 = 0xFFFF;
unsafe fn cn_count(n: *mut CNode) -> u32 {
    unsafe { (*n).bits & NB_COUNT }
}
unsafe fn cn_enc(n: *mut CNode) -> u32 {
    unsafe { ((*n).bits >> 16) & 3 }
}
unsafe fn cn_container(n: *mut CNode) -> u32 {
    unsafe { ((*n).bits >> 18) & 3 }
}
unsafe fn cn_recompress(n: *mut CNode) -> bool {
    unsafe { (*n).bits & (1 << 20) != 0 }
}
unsafe fn cn_dont_compress(n: *mut CNode) -> bool {
    unsafe { (*n).bits & (1 << 22) != 0 }
}

/// What both sides expose about one node.
#[derive(Debug, PartialEq, Eq, Clone)]
struct NodeInfo {
    plain: bool,
    lzf: bool,
    count: usize,
    sz: usize,
    recompress: bool,
    dont_compress: bool,
    bytes: Vec<u8>,
}

fn c_nodes(c: *mut CQl) -> Vec<NodeInfo> {
    let mut out = vec![];
    // SAFETY: read-only walk of a live C list; entry layouts as documented in quicklist.h.
    unsafe {
        let mut n = (*c).head;
        while !n.is_null() {
            let plain = cn_container(n) == 1;
            let lzf = cn_enc(n) == 2;
            let bytes = if lzf {
                let csz = *((*n).entry as *const usize);
                std::slice::from_raw_parts((*n).entry.add(8), csz).to_vec()
            } else if plain {
                std::slice::from_raw_parts((*n).entry, (*n).sz).to_vec()
            } else {
                std::slice::from_raw_parts((*n).entry, lpBytes((*n).entry)).to_vec()
            };
            out.push(NodeInfo {
                plain,
                lzf,
                count: cn_count(n) as usize,
                sz: (*n).sz,
                recompress: cn_recompress(n),
                dont_compress: cn_dont_compress(n),
                bytes,
            });
            n = (*n).next;
        }
    }
    out
}

fn rs_nodes(q: &Quicklist) -> Vec<NodeInfo> {
    q.nodes()
        .map(|n| {
            let (recompress, _attempted, dont_compress) = n.flags();
            NodeInfo {
                plain: n.container() == rq::Container::Plain,
                lzf: n.encoding() == rq::NodeEncoding::Lzf,
                count: n.count(),
                sz: n.sz(),
                recompress,
                dont_compress,
                bytes: n.stored().to_vec(),
            }
        })
        .collect()
}

/// Logical content of the C list without touching its nodes (decompresses copies).
fn c_content(c: *mut CQl) -> Vec<Vec<u8>> {
    let mut out = vec![];
    // SAFETY: read-only walk; decompression goes into private copies.
    unsafe {
        let mut n = (*c).head;
        while !n.is_null() {
            let raw: Vec<u8>;
            let (entry, plain): (*mut u8, bool) = if cn_enc(n) == 2 {
                let csz = *((*n).entry as *const usize);
                let mut buf = vec![0u8; (*n).sz];
                let got = lzf_decompress((*n).entry.add(8), csz, buf.as_mut_ptr(), buf.len());
                assert_eq!(got, (*n).sz, "C node does not decompress");
                raw = buf;
                (raw.as_ptr() as *mut u8, cn_container(n) == 1)
            } else {
                ((*n).entry, cn_container(n) == 1)
            };
            if plain {
                out.push(std::slice::from_raw_parts(entry, (*n).sz).to_vec());
            } else {
                let mut p = lpFirst(entry);
                while !p.is_null() {
                    let mut cnt = 0i64;
                    let mut ibuf = [0u8; 32];
                    let s = lpGet(p, &mut cnt, ibuf.as_mut_ptr());
                    if s.is_null() {
                        out.push(cnt.to_string().into_bytes());
                    } else {
                        out.push(std::slice::from_raw_parts(s, cnt as usize).to_vec());
                    }
                    p = lpNext(entry, p);
                }
            }
            n = (*n).next;
        }
    }
    out
}

fn rs_content(q: &Quicklist) -> Vec<Vec<u8>> {
    let mut scratch = rq::Scratch::new();
    let mut it = q.frozen_iter(Direction::StartHead, &mut scratch);
    let mut out = vec![];
    while let Some(v) = it.next() {
        out.push(vbytes(v));
    }
    out
}

fn vbytes(v: lp::Value<'_>) -> Vec<u8> {
    match v {
        lp::Value::Int(i) => i.to_string().into_bytes(),
        lp::Value::Str(s) => s.to_vec(),
    }
}

unsafe fn c_entry_bytes(e: &CEntry) -> Vec<u8> {
    unsafe {
        if e.value.is_null() {
            e.longval.to_string().into_bytes()
        } else {
            std::slice::from_raw_parts(e.value, e.sz).to_vec()
        }
    }
}

// ------------------------------------------------------------------ the pair

/// The packed threshold is a process-global in both implementations; tests hold this lock.
static GLOBAL: Mutex<()> = Mutex::new(());
fn guard() -> MutexGuard<'static, ()> {
    let g = GLOBAL.lock().unwrap_or_else(|e| e.into_inner());
    set_threshold(0);
    g
}
fn set_threshold(sz: usize) {
    // SAFETY: plain setter on the C global.
    unsafe { quicklistSetPackedThreshold(sz) };
    assert!(rq::set_packed_threshold(sz));
}

#[derive(Clone, Debug)]
enum Op {
    PushHead(Vec<u8>),
    PushTail(Vec<u8>),
    Pop {
        head: bool,
    },
    Insert {
        a: u64,
        after: bool,
        val: Vec<u8>,
    },
    InsertViaIter {
        head_dir: bool,
        skip: u8,
        after: bool,
        val: Vec<u8>,
    },
    Replace {
        a: u64,
        val: Vec<u8>,
    },
    DelAt {
        a: u64,
    },
    IterDelete {
        head_dir: bool,
        modulus: u8,
        phase: u8,
        limit: u16,
    },
    IterCompare {
        head_dir: bool,
        needle: Vec<u8>,
    },
    DelRange {
        a: u64,
        count: u16,
    },
    Rotate,
    Dup,
    SetOptions {
        fill: i32,
        compress: i32,
    },
    Threshold(usize),
    AppendPlain(Vec<u8>),
    AppendListpack(Vec<Vec<u8>>),
}

struct Pair {
    r: Quicklist,
    c: *mut CQl,
}
impl Drop for Pair {
    fn drop(&mut self) {
        // SAFETY: the C list is owned by the pair.
        unsafe { quicklistRelease(self.c) }
    }
}

fn index_from(a: u64, count: usize) -> i64 {
    let n = count as i64;
    (a % (2 * n as u64 + 4)) as i64 - (n + 2)
}

impl Pair {
    fn new(fill: i32, compress: i32) -> Pair {
        // SAFETY: plain constructor.
        let c = unsafe { quicklistNew(fill, compress) };
        Pair {
            r: Quicklist::new(fill, compress),
            c,
        }
    }

    fn count(&self) -> usize {
        self.r.count()
    }

    fn c_would_corrupt_on_rotate(&self) -> bool {
        // SAFETY: read-only.
        unsafe {
            let t = (*self.c).tail;
            !t.is_null()
                && cn_container(t) == 1
                && !(*t).prev.is_null()
                && cn_enc((*t).prev) == 2
                && (*self.c).count > 1
        }
    }

    fn apply(&mut self, op: &Op) {
        // SAFETY: both lists are live and owned by the pair; every C call follows quicklist.h.
        unsafe {
            match op {
                Op::PushHead(v) => {
                    let rn = self.r.push_head(v).unwrap();
                    let cn = quicklistPushHead(self.c, v.as_ptr(), v.len());
                    assert_eq!(rn as i32, cn, "push_head return");
                }
                Op::PushTail(v) => {
                    let rn = self.r.push_tail(v).unwrap();
                    let cn = quicklistPushTail(self.c, v.as_ptr(), v.len());
                    assert_eq!(rn as i32, cn, "push_tail return");
                }
                Op::Pop { head } => {
                    let r = self.r.pop(if *head { End::Head } else { End::Tail });
                    let mut data: *mut u8 = null_mut();
                    let mut sz = 0usize;
                    let mut slong = 0i64;
                    let ok = quicklistPop(
                        self.c,
                        if *head { 0 } else { -1 },
                        &mut data,
                        &mut sz,
                        &mut slong,
                    );
                    let c = if ok == 0 {
                        None
                    } else if data.is_null() {
                        Some(rq::OwnedValue::Int(slong))
                    } else {
                        let v = std::slice::from_raw_parts(data, sz).to_vec();
                        zfree(data);
                        Some(rq::OwnedValue::Str(v))
                    };
                    assert_eq!(r, c, "pop");
                }
                Op::Insert { a, after, val } => {
                    let idx = index_from(*a, self.count());
                    let mut e = CEntry::new();
                    let ci = quicklistGetIteratorEntryAtIdx(self.c, idx, &mut e);
                    let ri = self.r.iter_entry_at_idx(idx);
                    assert_eq!(ri.is_some(), !ci.is_null(), "iterator at {idx}");
                    if let Some(mut it) = ri {
                        if *after {
                            it.insert_after_current(val).unwrap();
                            quicklistInsertAfter(ci, &mut e, val.as_ptr(), val.len());
                        } else {
                            it.insert_before_current(val).unwrap();
                            quicklistInsertBefore(ci, &mut e, val.as_ptr(), val.len());
                        }
                        drop(it);
                        quicklistReleaseIterator(ci);
                    }
                }
                Op::InsertViaIter {
                    head_dir,
                    skip,
                    after,
                    val,
                } => {
                    let dir = if *head_dir {
                        Direction::StartHead
                    } else {
                        Direction::StartTail
                    };
                    let cdir = if *head_dir { 0 } else { 1 };
                    let ci = quicklistGetIterator(self.c, cdir);
                    let mut e = CEntry::new();
                    let mut it = self.r.iter(dir);
                    let mut got = true;
                    for _ in 0..=*skip {
                        let rv = it.next().map(vbytes);
                        let cv = if quicklistNext(ci, &mut e) != 0 {
                            Some(c_entry_bytes(&e))
                        } else {
                            None
                        };
                        assert_eq!(rv, cv, "iterator value");
                        if rv.is_none() {
                            got = false;
                            break;
                        }
                    }
                    if got {
                        if *after {
                            it.insert_after_current(val).unwrap();
                            quicklistInsertAfter(ci, &mut e, val.as_ptr(), val.len());
                        } else {
                            it.insert_before_current(val).unwrap();
                            quicklistInsertBefore(ci, &mut e, val.as_ptr(), val.len());
                        }
                    }
                    drop(it);
                    quicklistReleaseIterator(ci);
                }
                Op::Replace { a, val } => {
                    let idx = index_from(*a, self.count());
                    let r = self.r.replace_at_index(idx, val).unwrap();
                    let c = quicklistReplaceAtIndex(self.c, idx, val.as_ptr(), val.len());
                    assert_eq!(r as i32, c, "replace_at_index {idx}");
                }
                Op::DelAt { a } => {
                    let idx = index_from(*a, self.count());
                    let mut e = CEntry::new();
                    let ci = quicklistGetIteratorEntryAtIdx(self.c, idx, &mut e);
                    let ri = self.r.iter_entry_at_idx(idx);
                    assert_eq!(ri.is_some(), !ci.is_null());
                    if let Some(mut it) = ri {
                        it.del_current();
                        drop(it);
                        quicklistDelEntry(ci, &mut e);
                        quicklistReleaseIterator(ci);
                    }
                }
                Op::IterDelete {
                    head_dir,
                    modulus,
                    phase,
                    limit,
                } => {
                    let dir = if *head_dir {
                        Direction::StartHead
                    } else {
                        Direction::StartTail
                    };
                    let cdir = if *head_dir { 0 } else { 1 };
                    let m = (*modulus as usize % 6) + 1;
                    let ph = *phase as usize % m;
                    let ci = quicklistGetIterator(self.c, cdir);
                    let mut e = CEntry::new();
                    let mut it = self.r.iter(dir);
                    let mut i = 0usize;
                    loop {
                        let rv = it.next().map(vbytes);
                        let cv = if quicklistNext(ci, &mut e) != 0 {
                            Some(c_entry_bytes(&e))
                        } else {
                            None
                        };
                        assert_eq!(rv, cv, "iterate/delete value #{i}");
                        if rv.is_none() {
                            break;
                        }
                        if i % m == ph {
                            it.del_current();
                            quicklistDelEntry(ci, &mut e);
                        }
                        i += 1;
                        if i >= *limit as usize {
                            break;
                        }
                    }
                    drop(it);
                    quicklistReleaseIterator(ci);
                }
                Op::IterCompare { head_dir, needle } => {
                    let dir = if *head_dir {
                        Direction::StartHead
                    } else {
                        Direction::StartTail
                    };
                    let cdir = if *head_dir { 0 } else { 1 };
                    let ci = quicklistGetIterator(self.c, cdir);
                    let mut e = CEntry::new();
                    let mut it = self.r.iter(dir);
                    let mut i = 0;
                    loop {
                        let rv = it.next().map(vbytes);
                        let cv = if quicklistNext(ci, &mut e) != 0 {
                            Some(c_entry_bytes(&e))
                        } else {
                            None
                        };
                        assert_eq!(rv, cv, "compare-walk value #{i}");
                        if rv.is_none() {
                            break;
                        }
                        let rc = it.compare_current(needle);
                        let cc = quicklistCompare(&mut e, needle.as_ptr(), needle.len()) != 0;
                        assert_eq!(rc, cc, "compare #{i} with {needle:?}");
                        i += 1;
                    }
                    drop(it);
                    quicklistReleaseIterator(ci);
                }
                Op::DelRange { a, count } => {
                    let start = index_from(*a, self.count());
                    let count = *count as i64;
                    let r = self.r.del_range(start, count);
                    let c = quicklistDelRange(self.c, start, count);
                    assert_eq!(r as i32, c, "del_range {start} {count}");
                }
                Op::Rotate => {
                    // C 9.1.2 leaves a compressed tail after rotating a plain tail, and then
                    // asserts on the next push or pop; the port decompresses it. Skip.
                    if self.c_would_corrupt_on_rotate() {
                        return;
                    }
                    self.r.rotate();
                    quicklistRotate(self.c);
                }
                Op::Dup => {
                    let rd = self.r.dup();
                    let cd = quicklistDup(self.c);
                    assert_eq!(rs_nodes(&rd), c_nodes(cd), "dup structure");
                    assert_eq!(rs_content(&rd), c_content(cd), "dup content");
                    assert_eq!(rd.count(), (*cd).count as usize);
                    rd.check_invariants();
                    quicklistRelease(cd);
                }
                Op::SetOptions { fill, compress } => {
                    // Valkey sets the options when it creates a list. Changing the compress
                    // depth of a list that has nodes can leave a compressed node at an end
                    // (C asserts on the next push). The port decompresses and recompresses
                    // every node instead (a deliberate deviation, tested without the C
                    // oracle in quicklist/tests.rs), so the two would differ in node
                    // encodings: only an empty list gets a new depth here.
                    let compress = if self.r.node_count() == 0 {
                        *compress
                    } else {
                        self.r.compress_depth()
                    };
                    self.r.set_options(*fill, compress);
                    quicklistSetOptions(self.c, *fill, compress);
                }
                Op::Threshold(t) => set_threshold(*t),
                Op::AppendPlain(v) => {
                    if v.is_empty() {
                        return;
                    }
                    self.r
                        .append_plain_node(v.clone().into_boxed_slice())
                        .unwrap();
                    let buf = zmalloc(v.len());
                    std::ptr::copy_nonoverlapping(v.as_ptr(), buf, v.len());
                    quicklistAppendPlainNode(self.c, buf, v.len());
                }
                Op::AppendListpack(vals) => {
                    if vals.is_empty() {
                        return;
                    }
                    let mut rz = lp::lp_new(0);
                    let mut cz = lpNew(0);
                    for v in vals {
                        rz = lp::lp_append(rz, v);
                        cz = lpAppend(cz, v.as_ptr(), v.len() as u32);
                    }
                    assert_eq!(lp::lp_bytes(rz), lpBytes(cz));
                    self.r.append_listpack(rz);
                    quicklistAppendListpack(self.c, cz);
                }
            }
        }
        let _ = lpFree as unsafe extern "C" fn(*mut u8);
    }

    /// Compare everything. `deep` also compares stored bytes and the logical content.
    fn verify(&self, deep: bool, what: &str) {
        // SAFETY: read-only access to the live C list.
        unsafe {
            assert_eq!(
                self.r.count(),
                (*self.c).count as usize,
                "count after {what}"
            );
            assert_eq!(
                self.r.node_count(),
                (*self.c).len as usize,
                "node count after {what}"
            );
            assert_eq!(self.r.fill(), c_fill(self.c), "fill after {what}");
            assert_eq!(
                self.r.compress_depth(),
                c_compress_depth(self.c),
                "compress after {what}"
            );
        }
        let rn = rs_nodes(&self.r);
        let cn = c_nodes(self.c);
        assert_eq!(rn.len(), cn.len());
        for (i, (a, b)) in rn.iter().zip(cn.iter()).enumerate() {
            if deep {
                assert_eq!(a, b, "node {i} of {} after {what}", rn.len());
            } else {
                let strip = |n: &NodeInfo| {
                    (
                        n.plain,
                        n.lzf,
                        n.count,
                        n.sz,
                        n.recompress,
                        n.dont_compress,
                        n.bytes.len(),
                    )
                };
                assert_eq!(strip(a), strip(b), "node {i} metadata after {what}");
            }
        }
        if deep {
            assert_eq!(
                rs_content(&self.r),
                c_content(self.c),
                "content after {what}"
            );
        }
        self.r.check_invariants();
    }
}

// ------------------------------------------------------------------ generation

fn compressible(seed: u64, len: usize) -> Vec<u8> {
    let mut v = format!("v{:x}-", seed % 4096).into_bytes();
    let pat: &[u8] = [
        &b"abcabcabc"[..],
        b"0123456789",
        b"xyxyxyxyxyxyxyxy",
        b"hello world ",
    ][(seed % 4) as usize];
    while v.len() < len {
        v.extend_from_slice(pat);
    }
    v.truncate(len);
    v
}

fn random_bytes(seed: u64, len: usize) -> Vec<u8> {
    let mut x = seed | 1;
    (0..len)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 24) as u8
        })
        .collect()
}

/// A value of one of the interesting kinds: integers, short strings, sizes around the
/// compression minimum and the node limits.
fn make_value(kind: u8, seed: u64, sel: u32) -> Vec<u8> {
    const LENS: [usize; 24] = [
        0, 1, 3, 10, 20, 40, 46, 47, 48, 49, 55, 70, 120, 300, 700, 1500, 4000, 4090, 4097, 8000,
        8192, 8193, 16384, 16385,
    ];
    match kind % 12 {
        0 | 1 => ((seed as i64) >> (seed % 60)).to_string().into_bytes(),
        2 => (seed % 1000).to_string().into_bytes(),
        3..=7 => compressible(seed, LENS[(sel as usize) % LENS.len()].max(1)),
        8 => random_bytes(seed, LENS[(sel as usize) % 16]),
        9 => compressible(seed, 9000 + (seed % 3000) as usize),
        10 => compressible(seed, 30000 + (seed % 40000) as usize), // above every node limit
        _ => compressible(seed, 2 + (sel as usize % 90)),
    }
}

fn value_strategy() -> impl Strategy<Value = Vec<u8>> {
    prop_oneof![
        6 => (any::<u8>(), any::<u64>(), 0u32..24).prop_map(|(k, s, l)| make_value(k % 10, s, l)),
        1 => (any::<u64>(), any::<u32>()).prop_map(|(s, l)| make_value(10, s, l)),
        1 => (any::<u64>(), any::<u32>()).prop_map(|(s, l)| make_value(9, s, l)),
    ]
}

fn op_strategy() -> impl Strategy<Value = Op> {
    prop_oneof![
        10 => value_strategy().prop_map(Op::PushTail),
        6 => value_strategy().prop_map(Op::PushHead),
        3 => any::<bool>().prop_map(|head| Op::Pop { head }),
        5 => (any::<u64>(), any::<bool>(), value_strategy())
            .prop_map(|(a, after, val)| Op::Insert { a, after, val }),
        3 => (any::<bool>(), 0u8..40, any::<bool>(), value_strategy())
            .prop_map(|(head_dir, skip, after, val)| Op::InsertViaIter { head_dir, skip, after, val }),
        4 => (any::<u64>(), value_strategy()).prop_map(|(a, val)| Op::Replace { a, val }),
        2 => any::<u64>().prop_map(|a| Op::DelAt { a }),
        2 => (any::<bool>(), any::<u8>(), any::<u8>(), 1u16..400)
            .prop_map(|(head_dir, modulus, phase, limit)| Op::IterDelete { head_dir, modulus, phase, limit }),
        1 => (any::<bool>(), value_strategy()).prop_map(|(head_dir, needle)| Op::IterCompare { head_dir, needle }),
        3 => (any::<u64>(), 1u16..30).prop_map(|(a, count)| Op::DelRange { a, count }),
        2 => Just(Op::Rotate),
        1 => Just(Op::Dup),
        1 => (-6i32..40, -1i32..4).prop_map(|(fill, compress)| Op::SetOptions { fill, compress }),
        1 => prop_oneof![Just(0usize), Just(64), Just(500), Just(5000), Just(100_000)].prop_map(Op::Threshold),
        1 => value_strategy().prop_map(Op::AppendPlain),
        1 => proptest::collection::vec(value_strategy(), 1..6)
            .prop_map(|v| Op::AppendListpack(v.into_iter().map(|x| if x.len() > 2000 { x[..2000].to_vec() } else { x }).collect())),
    ]
}

fn cases() -> u32 {
    std::env::var("QL_PROPTEST_CASES")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(10_000)
}

fn run_ops(fill: i32, compress: i32, ops: &[Op]) {
    let _g = guard();
    let trace = std::env::var("QL_TRACE").ok();
    let mut pair = Pair::new(fill, compress);
    pair.verify(true, "setup");
    for (i, op) in ops.iter().enumerate() {
        if let Some(path) = &trace {
            let _ = std::fs::write(
                path,
                format!("fill {fill} compress {compress} op {i}: {op:?}\n"),
            );
        }
        pair.apply(op);
        pair.verify(true, &format!("op {i} {:?}", short(op)));
    }
    set_threshold(0);
}

fn short(op: &Op) -> String {
    let s = format!("{op:?}");
    if s.len() > 200 {
        format!("{}...", &s[..200])
    } else {
        s
    }
}

fn fill_strategy() -> impl Strategy<Value = i32> {
    prop_oneof![
        Just(-2),
        Just(-1),
        Just(-3),
        Just(-4),
        Just(-5),
        Just(0),
        Just(1),
        Just(2),
        Just(3),
        Just(4),
        Just(8),
        Just(32),
        Just(100),
        Just(-2),
        Just(5)
    ]
}

proptest! {
    #![proptest_config(ProptestConfig { cases: cases(), failure_persistence: None, .. ProptestConfig::default() })]

    /// Random operation sequences, no compression.
    #[test]
    fn sequences_without_compression_match_c(
        fill in fill_strategy(),
        ops in proptest::collection::vec(op_strategy(), 1..80),
    ) {
        run_ops(fill, 0, &ops);
    }

    /// Random operation sequences with compress depth 1..3: LZF nodes, recompression and the
    /// compressed bytes must match C.
    #[test]
    fn sequences_with_compression_match_c(
        fill in fill_strategy(),
        depth in 1i32..4,
        ops in proptest::collection::vec(op_strategy(), 1..100),
    ) {
        run_ops(fill, depth, &ops);
    }
}

// ------------------------------------------------------------------ spine views (ADR-0008)

fn view_nodes(v: &rq::ViewSpine) -> Vec<NodeInfo> {
    // SAFETY: the view's slot is finished only after this read.
    unsafe { v.nodes() }
        .map(|n| {
            let (recompress, _attempted, dont_compress) = n.flags();
            NodeInfo {
                plain: n.container() == rq::Container::Plain,
                lzf: n.encoding() == rq::NodeEncoding::Lzf,
                count: n.count(),
                sz: n.sz(),
                recompress,
                dont_compress,
                bytes: n.stored().to_vec(),
            }
        })
        .collect()
}

struct AttachedView {
    tag: u64,
    spine: rq::ViewSpine,
    /// The C list's nodes at attach time: the pre-image.
    pre: Vec<NodeInfo>,
    /// Entries of the C list at attach time, as logical content.
    pre_content: Vec<Vec<u8>>,
}

/// Runs `ops` against the pair; a view is attached after `attach_at` ops (the spine is copied,
/// the tag stored and the list marked) and checked after `finish_at` more ops, optionally
/// after the live list was dropped. The view must equal the C list as it was at attach time,
/// every view entry must be live or an orphan, `check_invariants` must hold throughout, and
/// orphans created must equal orphans freed. `attach_at >= ops.len()` attaches nothing.
fn run_ops_with_view(
    fill: i32,
    compress: i32,
    ops: &[Op],
    attach_at: usize,
    finish_at: usize,
    drop_live_first: bool,
) {
    let _g = guard();
    let sink = rq::CollectingSink::global();
    let stats0 = rq::orphan_stats();
    let mut pair = Pair::new(fill, compress);
    let mut view: Option<AttachedView> = None;
    let mut done = false;
    for (i, op) in ops.iter().enumerate() {
        if i == attach_at && view.is_none() {
            let tag = sink.open();
            let spine = pair.r.view_spine();
            pair.r.set_view_tag(tag);
            pair.r.ensure_marked();
            view = Some(AttachedView {
                tag,
                spine,
                pre: c_nodes(pair.c),
                pre_content: c_content(pair.c),
            });
        }
        pair.apply(op);
        pair.verify(true, &format!("op {i} {:?}", short(op)));
        if view.is_some() && !done && i >= finish_at.max(attach_at) {
            done = true;
            finish_view(&mut pair, view.take().unwrap(), sink, drop_live_first);
            if drop_live_first {
                break; // the live list is gone; the C list is not compared any further
            }
        }
    }
    if let Some(v) = view.take() {
        finish_view(&mut pair, v, sink, drop_live_first);
    }
    drop(pair);
    let stats1 = rq::orphan_stats();
    assert_eq!(
        stats1.0 - stats0.0,
        stats1.1 - stats0.1,
        "orphans created != orphans freed"
    );
    set_threshold(0);
}

fn finish_view(pair: &mut Pair, v: AttachedView, sink: &rq::CollectingSink, drop_live_first: bool) {
    // The view bytes equal the pre-image: the C list as it was at attach time.
    assert_eq!(view_nodes(&v.spine), v.pre, "view != pre-image");
    let orphans = sink.orphan_addrs(v.tag);
    let live = if drop_live_first {
        // The keyspace marks before dropping; the Drop backstop would do it too.
        pair.r.ensure_marked();
        drop(std::mem::replace(&mut pair.r, Quicklist::create()));
        let after = sink.orphan_addrs(v.tag);
        // everything the live list still held (and had not copied) became an orphan
        assert!(after.len() >= orphans.len());
        for e in v.spine.entry_addrs() {
            assert!(after.contains(&e), "an entry of the dropped list was freed");
        }
        assert_eq!(view_nodes(&v.spine), v.pre, "view != pre-image after drop");
        after
    } else {
        pair.r.check_invariants();
        let live = pair.r.entry_addrs();
        for e in v.spine.entry_addrs() {
            assert!(
                live.contains(&e) || orphans.contains(&e),
                "a view entry is neither live nor an orphan"
            );
        }
        orphans
    };
    for o in &live {
        assert!(
            v.spine.entry_addrs().contains(o),
            "an orphan the view does not reference"
        );
    }
    // the logical content of the view equals the C list's at attach time
    let mut content = vec![];
    for n in unsafe { v.spine.nodes() } {
        let mut scratch = rq::Scratch::new();
        let bytes = n.contents(&mut scratch).to_vec();
        if n.container() == rq::Container::Plain {
            content.push(bytes);
        } else {
            // SAFETY: `bytes` is a complete listpack.
            unsafe {
                let base = bytes.as_ptr() as *mut u8;
                let mut p = lp::lp_first(base);
                while !p.is_null() {
                    content.push(vbytes(lp::lp_value(p)));
                    p = lp::lp_next(base, p);
                }
            }
        }
    }
    assert_eq!(content, v.pre_content, "view content != pre-image content");
    drop(sink.finish(v.tag));
}

proptest! {
    #![proptest_config(ProptestConfig { cases: cases(), failure_persistence: None, .. ProptestConfig::default() })]

    /// A view attached at a random point and read at a random later point is the pre-image,
    /// no compression.
    #[test]
    fn views_attached_at_random_points_without_compression(
        fill in fill_strategy(),
        ops in proptest::collection::vec(op_strategy(), 1..80),
        attach_at in 0usize..80,
        finish_after in 0usize..80,
        drop_live_first in any::<bool>(),
    ) {
        run_ops_with_view(fill, 0, &ops, attach_at, attach_at + finish_after, drop_live_first);
    }

    /// The same with compress depth 1..3 (LZF nodes are released, never copied).
    #[test]
    fn views_attached_at_random_points_with_compression(
        fill in fill_strategy(),
        depth in 1i32..4,
        ops in proptest::collection::vec(op_strategy(), 1..100),
        attach_at in 0usize..100,
        finish_after in 0usize..100,
        drop_live_first in any::<bool>(),
    ) {
        run_ops_with_view(fill, depth, &ops, attach_at, attach_at + finish_after, drop_live_first);
    }

}

proptest! {
    // Values of 9-20 KB make each case slow: an eighth of the cases.
    #![proptest_config(ProptestConfig { cases: (cases() / 8).max(8), failure_persistence: None, .. ProptestConfig::default() })]

    /// Fills -2 and -5 at depth 0 and 1 with plain-node-sized values and longer sequences.
    #[test]
    fn views_on_fill_minus_2_and_minus_5_with_plain_nodes(
        fill in prop_oneof![Just(-2), Just(-5)],
        depth in 0i32..2,
        ops in proptest::collection::vec(
            prop_oneof![
                4 => (any::<u64>(), 9000usize..20000).prop_map(|(s, l)| Op::PushTail(compressible(s, l))),
                2 => (any::<u64>(), 9000usize..20000).prop_map(|(s, l)| Op::PushHead(compressible(s, l))),
                8 => op_strategy(),
            ],
            20..120,
        ),
        attach_at in 0usize..120,
        finish_after in 0usize..120,
    ) {
        run_ops_with_view(fill, depth, &ops, attach_at, attach_at + finish_after, false);
    }
}

// ------------------------------------------------------------------ deterministic checks

#[test]
fn layout_assumptions_hold() {
    let _g = guard();
    // SAFETY: plain constructor and release.
    unsafe {
        let c = quicklistNew(-3, 5);
        assert_eq!((c_fill(c), c_compress_depth(c)), (-3, 5));
        quicklistRelease(c);
    }
    assert_eq!(
        std::mem::size_of::<CNode>(),
        40,
        "Valkey 9.1.2's node is 40 bytes"
    );
}

#[test]
fn packed_threshold_makes_plain_nodes_in_both() {
    let _g = guard();
    for (fill, depth) in [(-2, 1), (4, 0), (1, 2), (-1, 0)] {
        for thr in [40usize, 64, 100, 500] {
            let mut pair = Pair::new(fill, depth);
            pair.apply(&Op::Threshold(thr));
            // lengths just under, at and just over the threshold, at both ends, in the middle,
            // and as replacements
            for (i, len) in [thr - 1, thr, thr + 1, thr, thr - 1]
                .into_iter()
                .enumerate()
            {
                let v = compressible(i as u64 + 7, len);
                pair.apply(&Op::PushTail(v.clone()));
                pair.verify(true, "threshold push tail");
                pair.apply(&Op::PushHead(v.clone()));
                pair.verify(true, "threshold push head");
                pair.apply(&Op::Insert {
                    a: i as u64 * 3,
                    after: i % 2 == 0,
                    val: v.clone(),
                });
                pair.verify(true, "threshold insert");
                pair.apply(&Op::Replace {
                    a: i as u64 * 5 + 1,
                    val: v,
                });
                pair.verify(true, "threshold replace");
            }
            let plain = rs_nodes(&pair.r).iter().filter(|n| n.plain).count();
            assert!(plain >= 6, "threshold {thr}: {plain} plain nodes");
            pair.apply(&Op::Threshold(0));
        }
    }
    let mut pair = Pair::new(-2, 1);
    pair.apply(&Op::Threshold(100));
    for i in 0..10 {
        pair.apply(&Op::PushTail(compressible(i, 99 + (i as usize % 3))));
        pair.verify(true, "threshold push");
    }
    assert!(rs_nodes(&pair.r).iter().any(|n| n.plain && n.lzf));
    pair.apply(&Op::Threshold(0));
}

// ------------------------------------------------------------------ fuzz

/// `a` such that `index_from(a, count) == 0`.
fn n_for_index(pair: &Pair) -> usize {
    pair.count()
}

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

fn fuzz_value(r: &mut Rng) -> Vec<u8> {
    let k = r.below(40);
    // mostly small, sometimes node-limit sized, rarely above every limit
    let kind = match k {
        0 => 10,
        1 | 2 => 9,
        3..=8 => 3 + (r.below(5) as u8),
        9..=11 => 8,
        12..=15 => 2,
        _ => 11,
    };
    make_value(kind, r.next(), r.next() as u32)
}

fn fuzz_op(r: &mut Rng, grow: bool, count: usize) -> Op {
    let k = r.below(100);
    if grow {
        match k {
            0..=29 => Op::PushTail(fuzz_value(r)),
            30..=44 => Op::PushHead(fuzz_value(r)),
            45..=54 => Op::Insert {
                a: r.next(),
                after: r.below(2) == 0,
                val: fuzz_value(r),
            },
            55..=59 => Op::InsertViaIter {
                head_dir: r.below(2) == 0,
                skip: r.below(30) as u8,
                after: r.below(2) == 0,
                val: fuzz_value(r),
            },
            60..=69 => Op::Replace {
                a: r.next(),
                val: fuzz_value(r),
            },
            70..=73 => Op::Rotate,
            74..=77 => Op::Pop {
                head: r.below(2) == 0,
            },
            78..=79 => Op::AppendPlain(fuzz_value(r)),
            80..=81 => Op::IterCompare {
                head_dir: r.below(2) == 0,
                needle: fuzz_value(r),
            },
            82..=84 => Op::DelAt { a: r.next() },
            85..=86 => Op::DelRange {
                a: r.next(),
                count: 1 + r.below(8) as u16,
            },
            87 => Op::Dup,
            _ => Op::Pop {
                head: r.below(2) == 0,
            },
        }
    } else {
        match k {
            0..=19 => Op::Pop {
                head: r.below(2) == 0,
            },
            20..=34 => Op::DelAt { a: r.next() },
            35..=49 => Op::DelRange {
                a: r.next(),
                count: 1 + r.below(30.min(count as u64 + 1)) as u16,
            },
            50..=59 => Op::IterDelete {
                head_dir: r.below(2) == 0,
                modulus: r.next() as u8,
                phase: r.next() as u8,
                limit: 1 + r.below(300) as u16,
            },
            60..=64 => Op::Replace {
                a: r.next(),
                val: fuzz_value(r),
            },
            65..=69 => Op::Rotate,
            70..=74 => Op::Insert {
                a: r.next(),
                after: r.below(2) == 0,
                val: fuzz_value(r),
            },
            75..=76 => Op::Dup,
            _ => Op::Pop {
                head: r.below(2) == 0,
            },
        }
    }
}

/// 1M random operations against C, with the fill, compress depth and packed threshold changed
/// along the way; a light comparison (counts, node metadata) after every one and the full
/// comparison (stored bytes, content) whenever the list is small or every 16th op.
#[test]
fn ql_fuzz_one_million_ops() {
    let _g = guard();
    let total: u64 = std::env::var("QL_FUZZ_OPS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(if cfg!(debug_assertions) {
            20_000
        } else {
            1_000_000
        });
    let trace = std::env::var("QL_TRACE").ok();
    let mut r = Rng(0x1234_5678_9ABC_DEF1);
    let mut pair = Pair::new(-2, 1);
    let mut target = 300usize;
    for i in 0..total {
        if i % 4000 == 0 {
            target = if target > 150 {
                0
            } else {
                150 + r.below(2500) as usize
            };
        }
        if i % 25_000 == 0 {
            let fills = [-2, -1, -3, -5, 0, 1, 4, 16, -2, 32];
            let fill = fills[r.below(fills.len() as u64) as usize];
            let depth = r.below(4) as i32;
            pair.apply(&Op::DelRange {
                a: 2 + n_for_index(&pair) as u64,
                count: u16::MAX,
            });
            assert_eq!(pair.count(), 0);
            pair.apply(&Op::SetOptions {
                fill,
                compress: depth,
            });
            set_threshold(if r.below(5) == 0 {
                40 + r.below(400) as usize
            } else {
                0
            });
        }
        let n = pair.count();
        let grow = n < target || n == 0;
        let op = fuzz_op(&mut r, grow, n);
        if let (Some(path), true) = (&trace, i % 64 == 0) {
            let _ = std::fs::write(path, format!("fuzz op {i}: {}\n", short(&op)));
        }
        pair.apply(&op);
        let deep = n < 64 || i % 16 == 0;
        pair.verify(deep, &format!("fuzz op {i} {}", short(&op)));
    }
    pair.verify(true, "end");
    set_threshold(0);
}

#[cfg(all(any(feature = "jemalloc", feature = "mimalloc"), not(miri)))]
#[global_allocator]
static TEST_ALLOC: alloc_acct::AccountedAllocator = alloc_acct::AccountedAllocator;
