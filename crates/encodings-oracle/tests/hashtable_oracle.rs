//! Differential tests: the Rust hashtable port against Valkey 9.1.2's own hashtable.c,
//! compiled from `oracle/` by build.rs (test-only crate, never linked into the server).
//!
//! Both tables run the same `HashtableType` semantics (sds/string key, SipHash with a fixed
//! seed, byte-wise compare, hide-`X*` validation, destructor, memory tracking) and the same
//! random op sequence. After EVERY op the two tables must agree on: size, bucket count,
//! rehash index, per-table used/child-bucket counts, memory usage, presence of every model
//! key, and (for scan ops) the cursor + emitted key multiset. Full iteration-set equality is
//! checked at the end of each sequence, and exact scan-cursor sequences in
//! `hashtable_scan_sequences_match`.
#![cfg(all(not(windows), not(miri)))]
#![allow(clippy::missing_safety_doc, clippy::too_many_arguments)]
// FUNNEL (ADR-0010 (c) step 1a H1): the oracle drives raw tables with no
// keyspace write handle, so it mints through the `__mint` / `hashtable_add`
// oracle seams (workspace clippy.toml bans); scoped to this test-only crate
// (publish = false, never linked into production).
#![allow(clippy::disallowed_methods)]

extern crate encodings_oracle;

// Size-class allocators (jemalloc/mimalloc features): the table queries the block's size
// class, so AccountedAllocator must be this binary's global allocator.
#[cfg(all(any(feature = "jemalloc", feature = "mimalloc"), not(miri)))]
alloc_acct::install_global_allocator!();

use encodings::entry as re;
use encodings::hashtable as rh;
use proptest::prelude::*;
use std::collections::BTreeMap;
use std::ffi::c_void;
use std::ptr::{null, null_mut};
use std::sync::{Mutex, MutexGuard};

// ------------------------------------------------------------------ the C side

unsafe extern "C" {
    fn ht_test_create() -> *mut c_void;
    fn ht_test_destroy(ht: *mut c_void);
    fn ht_test_set_seed(seed: *const u8);
    fn ht_test_set_validate(on: std::ffi::c_int);
    fn ht_test_reset_counters();
    fn ht_test_new_entry(k: *const u8, len: usize) -> *mut c_void;
    fn ht_test_free_entry(entry: *mut c_void);
    fn ht_test_add(ht: *mut c_void, k: *const u8, len: usize) -> *mut c_void;
    fn ht_test_add_or_find(
        ht: *mut c_void,
        k: *const u8,
        len: usize,
        existing: *mut *mut c_void,
    ) -> bool;
    fn ht_test_find(ht: *mut c_void, k: *const u8, len: usize) -> *mut c_void;
    fn ht_test_del(ht: *mut c_void, k: *const u8, len: usize) -> std::ffi::c_int;
    fn ht_test_pop(ht: *mut c_void, k: *const u8, len: usize) -> *mut c_void;
    fn ht_test_entry_key(entry: *mut c_void, len: *mut usize) -> *const u8;
    fn ht_test_size(ht: *mut c_void) -> usize;
    fn ht_test_buckets(ht: *mut c_void) -> usize;
    fn ht_test_rehash_idx(ht: *mut c_void) -> std::ffi::c_longlong;
    fn ht_test_mem(ht: *mut c_void) -> usize;
    fn ht_test_used(ht: *mut c_void, table: std::ffi::c_int) -> usize;
    fn ht_test_child(ht: *mut c_void, table: std::ffi::c_int) -> usize;
    fn ht_test_expand(ht: *mut c_void, size: usize) -> bool;
    fn ht_test_expand_if_needed(ht: *mut c_void) -> bool;
    fn ht_test_shrink_if_needed(ht: *mut c_void) -> bool;
    fn ht_test_try_expand(ht: *mut c_void, size: usize) -> bool;
    fn ht_test_shrink(ht: *mut c_void) -> bool;
    fn ht_test_rightsize(ht: *mut c_void) -> bool;
    fn ht_test_rehash_us(ht: *mut c_void, us: std::ffi::c_ulonglong) -> std::ffi::c_int;
    fn ht_test_empty_count(ht: *mut c_void) -> usize;
    fn ht_test_dtor_count() -> std::ffi::c_long;
    fn ht_test_mem_tracked() -> std::ffi::c_long;
    fn ht_test_rehash_completed() -> std::ffi::c_long;
    fn ht_test_set_resize_policy(policy: std::ffi::c_int);
    fn ht_test_set_can_abort_shrink(on: std::ffi::c_int);
    fn ht_test_create_meta() -> *mut c_void;
    fn ht_test_metadata(ht: *mut c_void) -> *mut c_void;
    fn ht_test_stats_text(
        ht: *mut c_void,
        table: std::ffi::c_int,
        buf: *mut std::ffi::c_char,
        cap: usize,
    ) -> usize;
    fn ht_test_longest_chain(ht: *mut c_void) -> std::ffi::c_ulong;
    fn ht_test_step_iter_open(ht: *mut c_void, flags: u8);
    fn ht_test_step_iter_next() -> std::ffi::c_int;
    fn ht_test_step_iter_close();
    fn ht_test_pause_shrink(ht: *mut c_void);
    fn ht_test_resume_shrink(ht: *mut c_void);
    fn ht_test_pop_find_ref(
        ht: *mut c_void,
        k: *const u8,
        len: usize,
        pos: *mut u64,
    ) -> *mut *mut c_void;
    fn ht_test_pop_delete(ht: *mut c_void, pos: *mut u64);
    fn ht_test_find_pos_for_insert(
        ht: *mut c_void,
        k: *const u8,
        len: usize,
        pos: *mut u64,
        existing: *mut *mut c_void,
    ) -> bool;
    fn ht_test_insert_at_pos(ht: *mut c_void, entry: *mut c_void, pos: *mut u64);
    fn ht_test_replace(ht: *mut c_void, old: *const c_void, new: *mut c_void) -> bool;
    fn ht_test_inc_init(state: *mut u64, ht: *mut c_void, k: *const u8, len: usize);
    fn ht_test_inc_step(state: *mut u64) -> bool;
    fn ht_test_inc_result(state: *mut u64) -> *mut c_void;
    fn ht_test_scan(ht: *mut c_void, cursor: usize) -> usize;
    fn ht_test_scan_del(ht: *mut c_void, cursor: usize) -> usize;
    fn ht_test_iter(ht: *mut c_void, flags: u8) -> usize;
    fn ht_test_col_n() -> usize;
    fn ht_test_col_key(i: usize, len: *mut usize) -> *const u8;
    fn ht_test_random(ht: *mut c_void) -> *mut c_void;
    fn ht_test_fair_random(ht: *mut c_void) -> *mut c_void;
    fn ht_test_sample(
        ht: *mut c_void,
        dst: *mut *mut c_void,
        n: std::ffi::c_uint,
    ) -> std::ffi::c_uint;
}

static GLOBAL: Mutex<()> = Mutex::new(());
static R_VALIDATE_ON: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(true);
static R_DTOR_COUNT: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);
static R_COMPLETED_COUNT: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);
static R_MEM_TRACKED: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);
fn guard() -> MutexGuard<'static, ()> {
    GLOBAL.lock().unwrap_or_else(|e| e.into_inner())
}

// ------------------------------------------------------------------ the Rust side

const MAX_KEY: usize = 32;

#[repr(C)]
struct TKey {
    len: usize,
    buf: [u8; MAX_KEY],
}

fn tkey(k: &[u8]) -> TKey {
    assert!(k.len() <= MAX_KEY);
    let mut buf = [0u8; MAX_KEY];
    buf[..k.len()].copy_from_slice(k);
    TKey { len: k.len(), buf }
}

fn tkey_bytes(k: *const c_void) -> Vec<u8> {
    // SAFETY: keys are live TKeys (harness contract).
    unsafe {
        let k = &*(k as *const TKey);
        k.buf[..k.len].to_vec()
    }
}

struct TEntry {
    key: TKey,
}

fn r_entry_get_key(e: *const c_void) -> *const c_void {
    // SAFETY: entries are live TEntrys (harness contract).
    unsafe { &(*(e as *const TEntry)).key as *const TKey as *const c_void }
}

fn r_hash(key: *const c_void) -> u64 {
    let b = tkey_bytes(key);
    rh::hashtable_gen_hash_function(&b)
}

fn r_cmp(a: *const c_void, b: *const c_void) -> i32 {
    let (a, b) = (tkey_bytes(a), tkey_bytes(b));
    if a.len() != b.len() {
        return if a.len() < b.len() { -1 } else { 1 };
    }
    match a.cmp(&b) {
        std::cmp::Ordering::Less => -1,
        std::cmp::Ordering::Equal => 0,
        std::cmp::Ordering::Greater => 1,
    }
}

fn r_validate(_ht: *mut rh::Hashtable, e: *mut c_void) -> bool {
    // SAFETY: entries are live (harness contract).
    if !R_VALIDATE_ON.load(std::sync::atomic::Ordering::Relaxed) {
        return true;
    }
    unsafe {
        let k = &(*(e as *const TEntry)).key;
        !(k.len > 0 && k.buf[0] == b'X')
    }
}

fn r_dtor(e: *mut c_void) {
    // SAFETY: entries are boxes leaked by the harness.
    R_DTOR_COUNT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    unsafe {
        drop(Box::from_raw(e as *mut TEntry));
    }
}

fn r_completed(_ht: *mut rh::Hashtable) {
    R_COMPLETED_COUNT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
}

fn r_track(_ht: *mut rh::Hashtable, delta: isize) {
    R_MEM_TRACKED.fetch_add(delta as i64, std::sync::atomic::Ordering::Relaxed);
}

fn r_mk(k: &[u8]) -> *mut c_void {
    Box::into_raw(Box::new(TEntry { key: tkey(k) })) as *mut c_void
}

fn r_key_bytes_of_entry(e: *const c_void) -> Vec<u8> {
    // SAFETY: entries are live (harness contract).
    unsafe {
        let k = &(*(e as *const TEntry)).key;
        k.buf[..k.len].to_vec()
    }
}

fn test_type() -> rh::HashtableType {
    rh::HashtableType {
        entry_get_key: Some(r_entry_get_key),
        hash_function: Some(r_hash),
        key_compare: Some(r_cmp),
        validate_entry: Some(r_validate),
        entry_destructor: Some(r_dtor),
        rehashing_completed: Some(r_completed),
        track_mem_usage: Some(r_track),
        ..rh::HashtableType::default()
    }
}

fn reset_r_counters() {
    R_DTOR_COUNT.store(0, std::sync::atomic::Ordering::Relaxed);
    R_COMPLETED_COUNT.store(0, std::sync::atomic::Ordering::Relaxed);
    R_MEM_TRACKED.store(0, std::sync::atomic::Ordering::Relaxed);
}

fn is_hidden(k: &[u8]) -> bool {
    !k.is_empty() && k[0] == b'X'
}

// ------------------------------------------------------------------ harness

struct Tables {
    c: *mut c_void,
    r: *mut rh::Hashtable,
    ty: Box<rh::HashtableType>,
    model: BTreeMap<Vec<u8>, usize>,
    validate_on: bool,
    checks: std::cell::Cell<usize>,
}

impl Tables {
    fn new(seed: &[u8; 16]) -> Self {
        unsafe {
            ht_test_set_seed(seed.as_ptr());
            ht_test_set_validate(1);
            ht_test_reset_counters();
            ht_test_set_resize_policy(0);
            ht_test_set_can_abort_shrink(1);
        }
        rh::hashtable_set_resize_policy(rh::ResizePolicy::Allow);
        rh::hashtable_set_can_abort_shrink(true);
        reset_r_counters();
        rh::hashtable_set_hash_function_seed(seed);
        R_VALIDATE_ON.store(true, std::sync::atomic::Ordering::Relaxed);
        let mut ty = Box::new(test_type());
        // SAFETY: tables/entries are live under the oracle lock (see module docs).
        let r = unsafe { rh::hashtable_create(&mut *ty as *mut rh::HashtableType) };
        let c = unsafe { ht_test_create() };
        Self {
            c,
            r,
            ty,
            model: BTreeMap::new(),
            validate_on: true,
            checks: std::cell::Cell::new(0),
        }
    }

    fn check(&self, ctx: &str) {
        self.check_shapes(ctx);
        // Every model key: same presence on both sides (validation may mask).
        for k in self.model.keys() {
            self.check_key(k, ctx);
        }
    }

    /// After-every-op check: shapes + presence of a rotating sample (full presence in
    /// `check`, called every N ops; per-op full presence is too slow in debug builds).
    fn check_sampled(&self, ctx: &str) {
        self.check_shapes(ctx);
        let n = self.checks.get();
        self.checks.set(n + 1);
        for (i, k) in self.model.keys().enumerate() {
            if i % 8 == n % 8 {
                self.check_key(k, ctx);
            }
        }
    }

    fn check_shapes(&self, ctx: &str) {
        // SAFETY: tables/entries are live under the oracle lock (see module docs).
        unsafe {
            assert_eq!(
                ht_test_size(self.c),
                rh::hashtable_size(self.r),
                "size {ctx}"
            );
            assert_eq!(
                ht_test_buckets(self.c),
                rh::hashtable_buckets(self.r),
                "buckets {ctx}"
            );
            assert_eq!(
                ht_test_rehash_idx(self.c),
                rh::get_rehashing_index(self.r) as std::ffi::c_longlong,
                "rehash_idx {ctx}"
            );
            assert_eq!(
                ht_test_mem(self.c),
                rh::hashtable_mem_usage(self.r),
                "mem {ctx}"
            );
            // Byte-accounting hook deltas agree too (request sizes, both sides).
            assert_eq!(
                ht_test_mem_tracked(),
                R_MEM_TRACKED.load(std::sync::atomic::Ordering::Relaxed) as std::ffi::c_long,
                "tracked {ctx}"
            );
            for t in 0..2 {
                assert_eq!(
                    ht_test_used(self.c, t),
                    rh::hashtable_get_stats_ht(self.r, t as usize, false).used,
                    "used[{t}] {ctx}"
                );
                assert_eq!(
                    ht_test_child(self.c, t),
                    rh::hashtable_chained_buckets(self.r, t as usize),
                    "child[{t}] {ctx}"
                );
            }
        }
    }

    fn check_key(&self, k: &[u8], ctx: &str) {
        let tk = tkey(k);
        let kp = &tk as *const TKey as *const c_void;
        let mut rf: *const c_void = null();
        // SAFETY: tables/entries are live under the oracle lock (see module docs).
        let rfound = unsafe { rh::hashtable_find(self.r, kp, Some(&mut rf)) };
        let cfound = unsafe { !ht_test_find(self.c, k.as_ptr(), k.len()).is_null() };
        let expect = !is_hidden(k) || !self.validate_on;
        assert_eq!((rfound, cfound), (expect, expect), "presence {k:?} {ctx}");
        if rfound {
            assert_eq!(r_key_bytes_of_entry(rf), *k, "key bytes {ctx}");
        }
    }

    fn inc(&mut self, k: &[u8]) {
        *self.model.entry(k.to_vec()).or_insert(0) += 1;
    }
    fn dec(&mut self, k: &[u8]) {
        let c = self.model.get_mut(k).expect("model count");
        *c -= 1;
        if *c == 0 {
            self.model.remove(k);
        }
    }
    fn has(&self, k: &[u8]) -> bool {
        self.model.get(k).copied().unwrap_or(0) > 0
    }
    /// Visible (emittable) entry count. Random sampling loops until it has collected
    /// enough *emitted* entries, so with zero visible entries it would spin forever —
    /// identically in C and in this port (Valkey's HRANDFIELD caps retries at its own
    /// layer). The harness skips sampling ops in that state instead of hanging both.
    fn visible_total(&self) -> usize {
        self.model
            .iter()
            .filter(|(k, _)| !is_hidden(k) || !self.validate_on)
            .map(|(_, n)| *n)
            .sum()
    }
    fn full_scan_sets(&self) -> (Vec<Vec<u8>>, Vec<Vec<u8>>) {
        (c_full_scan(self.c), r_full_scan(self.r))
    }

    /// Slot-level invariant after every op (no state change: no find, no rehash step).
    /// Every filled slot must hold a distinct live entry, and the slot multiset must
    /// equal the model multiset (catches dangling/aliased slots immediately).
    fn check_slots(&self, ctx: &str) {
        // SAFETY: table and entries are live under the oracle lock (see module docs).
        let slots = unsafe { rh::hashtable_debug_slot_entries(self.r) };
        // SAFETY: size query only.
        assert_eq!(
            slots.len(),
            unsafe { rh::hashtable_size(self.r) },
            "slot count == size {ctx}"
        );
        let mut seen = std::collections::HashSet::new();
        for s in &slots {
            assert!(seen.insert(*s), "aliased slot {s:p} {ctx}");
        }
        let mut got: Vec<Vec<u8>> = Vec::with_capacity(slots.len());
        for s in &slots {
            // SAFETY: slot is filled; if it dangles this read may fault (that is the
            // bug being hunted); len is bounds-checked before slicing.
            let k = unsafe { &*(*s as *const TKey) };
            assert!(k.len <= MAX_KEY, "dangling slot {s:p} len={} {ctx}", k.len);
            got.push(k.buf[..k.len].to_vec());
        }
        let mut model: Vec<Vec<u8>> = self
            .model
            .iter()
            .flat_map(|(k, n)| std::iter::repeat_n(k.clone(), *n))
            .collect();
        got.sort();
        model.sort();
        assert_eq!(got, model, "slots == model {ctx}");
    }

    fn check_full_sets(&self, ctx: &str) {
        let (mut c, mut r) = self.full_scan_sets();
        c.sort();
        r.sort();
        assert_eq!(c, r, "full scan sets {ctx}");
        let mut model: Vec<Vec<u8>> = self
            .model
            .iter()
            .filter(|(k, _)| !is_hidden(k) || !self.validate_on)
            .flat_map(|(k, n)| std::iter::repeat_n(k.clone(), *n))
            .collect();
        model.sort();
        assert_eq!(r, model, "scan == model {ctx}");
    }
}

impl Drop for Tables {
    fn drop(&mut self) {
        // SAFETY: tables/entries are live under the oracle lock (see module docs).
        unsafe { rh::hashtable_release(self.r) };
        unsafe { ht_test_destroy(self.c) };
        let _ = &self.ty;
    }
}

fn c_full_scan(ht: *mut c_void) -> Vec<Vec<u8>> {
    let mut out = Vec::new();
    let mut cursor = 0usize;
    loop {
        cursor = unsafe { ht_test_scan(ht, cursor) };
        let n = unsafe { ht_test_col_n() };
        for i in 0..n {
            let mut len = 0usize;
            let p = unsafe { ht_test_col_key(i, &mut len) };
            // SAFETY: collected keys are live until the next table mutation.
            out.push(unsafe { std::slice::from_raw_parts(p, len).to_vec() });
        }
        if cursor == 0 {
            break;
        }
    }
    out
}

fn r_scan_step(ht: *mut rh::Hashtable, cursor: usize, out: &mut Vec<Vec<u8>>) -> usize {
    struct Ctx(*mut Vec<Vec<u8>>);
    fn cb(privdata: *mut c_void, entry: *const c_void) {
        // SAFETY: privdata is the live out vec; entries are live TEntrys.
        unsafe {
            (*(privdata as *mut Ctx))
                .0
                .as_mut()
                .unwrap()
                .push(r_key_bytes_of_entry(entry));
        }
    }
    let mut ctx = Ctx(out as *mut Vec<Vec<u8>>);
    // SAFETY: tables/entries are live under the oracle lock (see module docs).
    unsafe { rh::hashtable_scan(ht, cursor, cb, &mut ctx as *mut Ctx as *mut c_void) }
}

fn r_scan_del_step(ht: *mut rh::Hashtable, cursor: usize, out: &mut Vec<Vec<u8>>) -> usize {
    // M3: the scan callback deletes every emitted entry, so the scan-site
    // compaction paths (used < usedBefore) run on the steps that follow.
    struct Ctx {
        ht: *mut rh::Hashtable,
        out: *mut Vec<Vec<u8>>,
    }
    fn cb(privdata: *mut c_void, entry: *const c_void) {
        // SAFETY: privdata is the live Ctx; entry is a live TEntry (deleted below).
        unsafe {
            let ctx = &mut *(privdata as *mut Ctx);
            let k = r_key_bytes_of_entry(entry);
            let tk = tkey(&k);
            let mut tm = rh::TableMut::__mint(ctx.ht);
            assert!(rh::hashtable_delete(
                &mut tm,
                &tk as *const TKey as *const c_void
            ));
            (*ctx.out).push(k);
        }
    }
    let mut ctx = Ctx {
        ht,
        out: out as *mut Vec<Vec<u8>>,
    };
    // SAFETY: tables/entries are live under the oracle lock; the Ctx outlives the call.
    unsafe { rh::hashtable_scan(ht, cursor, cb, &mut ctx as *mut Ctx as *mut c_void) }
}

fn r_full_scan(ht: *mut rh::Hashtable) -> Vec<Vec<u8>> {
    let mut out = Vec::new();
    let mut cursor = 0usize;
    loop {
        cursor = r_scan_step(ht, cursor, &mut out);
        if cursor == 0 {
            break;
        }
    }
    out
}

fn c_collected() -> Vec<Vec<u8>> {
    let n = unsafe { ht_test_col_n() };
    let mut out = Vec::with_capacity(n);
    for i in 0..n {
        let mut len = 0usize;
        let p = unsafe { ht_test_col_key(i, &mut len) };
        // SAFETY: collected keys are live until the next table mutation.
        out.push(unsafe { std::slice::from_raw_parts(p, len).to_vec() });
    }
    out
}

// ------------------------------------------------------------------ ops

#[derive(Clone, Debug)]
enum Op {
    Add(Vec<u8>),
    Del(Vec<u8>),
    Pop(Vec<u8>),
    AddOrFind(Vec<u8>),
    TwoPhaseInsert(Vec<u8>),
    TwoPhasePop(Vec<u8>),
    Replace(Vec<u8>),
    Find(Vec<u8>),
    IncFind(Vec<u8>),
    Expand(usize),
    TryExpand(usize),
    Shrink,
    Rightsize,
    RehashUs(u64),
    PauseResume,
    Validate(bool),
    ScanStep,
    DeleteInScan,
    DeleteInScanCb,
    DeleteInSafeIter,
    SetPolicy(u8),
    CanAbort(bool),
    Random,
    FairRandom,
    Sample(u32),
}

fn vis_key_strategy() -> impl Strategy<Value = Vec<u8>> {
    prop::collection::vec(any::<u8>(), 0..6)
}

fn key_strategy() -> impl Strategy<Value = Vec<u8>> {
    prop_oneof![
        vis_key_strategy(),
        // Hidden-by-validation keys.
        prop::collection::vec(any::<u8>(), 0..5).prop_map(|mut v| {
            v.insert(0, b'X');
            v
        }),
    ]
}

fn op_strategy() -> impl Strategy<Value = Op> {
    prop_oneof![
        key_strategy().prop_map(Op::Add),
        key_strategy().prop_map(Op::Del),
        key_strategy().prop_map(Op::Pop),
        key_strategy().prop_map(Op::AddOrFind),
        key_strategy().prop_map(Op::TwoPhaseInsert),
        key_strategy().prop_map(Op::TwoPhasePop),
        key_strategy().prop_map(Op::Replace),
        key_strategy().prop_map(Op::Find),
        key_strategy().prop_map(Op::IncFind),
        (0usize..3000).prop_map(Op::Expand),
        (0usize..3000).prop_map(Op::TryExpand),
        Just(Op::Shrink),
        Just(Op::Rightsize),
        // Fixed 0µs: chunked 128-bucket steps, deterministic on both sides. A positive
        // budget breaks on wall-clock time, which legitimately differs between C and Rust.
        Just(Op::RehashUs(0)),
        Just(Op::PauseResume),
        any::<bool>().prop_map(Op::Validate),
        Just(Op::ScanStep),
        Just(Op::DeleteInScan),
        Just(Op::DeleteInScanCb),
        Just(Op::DeleteInSafeIter),
        (0u8..3).prop_map(Op::SetPolicy),
        any::<bool>().prop_map(Op::CanAbort),
        Just(Op::Random),
        Just(Op::FairRandom),
        (0u32..16).prop_map(Op::Sample),
    ]
}

impl Tables {
    #[allow(clippy::too_many_lines)]
    fn apply(&mut self, op: &Op, cursor: &mut usize) {
        match op {
            Op::Add(k) => {
                let new = r_mk(k);
                // SAFETY: tables/entries are live under the oracle lock (see module docs).
                let r = unsafe { rh::hashtable_add(self.r, new) };
                let c = unsafe { ht_test_add(self.c, k.as_ptr(), k.len()) };
                assert_eq!(r, !c.is_null(), "add {k:?}");
                if r {
                    *self.model.entry(k.clone()).or_insert(0) += 1;
                } else {
                    // Duplicate: the table owns nothing (mirrors ht_test_add's free).
                    r_dtor(new);
                }
            }
            Op::Del(k) => {
                let tk = tkey(k);
                // SAFETY: tables/entries are live under the oracle lock (see module docs).
                let mut tm = unsafe { rh::TableMut::__mint(self.r) };
                let r =
                    unsafe { rh::hashtable_delete(&mut tm, &tk as *const TKey as *const c_void) };
                let c = unsafe { ht_test_del(self.c, k.as_ptr(), k.len()) };
                assert_eq!(r, c != 0, "del {k:?}");
                if r {
                    self.dec(k);
                }
            }
            Op::Pop(k) => {
                let tk = tkey(k);
                // SAFETY: tables/entries are live under the oracle lock (see module docs).
                let mut tm = unsafe { rh::TableMut::__mint(self.r) };
                let r = unsafe { rh::hashtable_pop(&mut tm, &tk as *const TKey as *const c_void) };
                let cp = unsafe { ht_test_pop(self.c, k.as_ptr(), k.len()) };
                assert_eq!(r.is_some(), !cp.is_null(), "pop {k:?}");
                if let Some(removed) = r {
                    assert_eq!(r_key_bytes_of_entry(removed.as_ptr()), *k);
                    let mut len = 0usize;
                    let ck = unsafe { ht_test_entry_key(cp, &mut len) };
                    assert_eq!(unsafe { std::slice::from_raw_parts(ck, len) }, k.as_slice());
                    // `release` runs the vtable destructor (here `r_dtor`,
                    // which also frees the box); nothing further to free.
                    removed.release();
                    unsafe { ht_test_free_entry(cp) };
                    self.dec(k);
                }
            }
            Op::AddOrFind(k) => {
                let new = r_mk(k);
                // `add_or_find` keeps its read-only out-param (the hit is
                // `*const` per §3.1(3); mutation needs an `EntryMut` probe).
                let mut re: *const c_void = null();
                // SAFETY: tables/entries are live under the oracle lock (see module docs).
                let r = unsafe { rh::hashtable_add_or_find(self.r, new, Some(&mut re)) };
                let mut cex: *mut c_void = null_mut();
                let c = unsafe { ht_test_add_or_find(self.c, k.as_ptr(), k.len(), &mut cex) };
                assert_eq!(r, c, "addorfind {k:?}");
                if r {
                    self.inc(k);
                } else {
                    assert_eq!(r_key_bytes_of_entry(re), *k);
                    let mut len = 0usize;
                    let ck = unsafe { ht_test_entry_key(cex, &mut len) };
                    assert_eq!(unsafe { std::slice::from_raw_parts(ck, len) }, k.as_slice());
                    r_dtor(new);
                }
            }
            Op::TwoPhaseInsert(k) => {
                let tk = tkey(k);
                // SAFETY: tables/entries are live under the oracle lock (see module docs).
                // Funnelled probe: `Replace` mints an `EntryMut` on a hit.
                let mut tm = unsafe { rh::TableMut::__mint(self.r) };
                let r = unsafe {
                    rh::hashtable_find_position_for_insert(
                        &mut tm,
                        &tk as *const TKey as *mut c_void,
                        rh::Intent::Replace,
                    )
                };
                let mut cpos = [0u64; 2];
                let mut cex: *mut c_void = null_mut();
                let c = unsafe {
                    ht_test_find_pos_for_insert(
                        self.c,
                        k.as_ptr(),
                        k.len(),
                        cpos.as_mut_ptr(),
                        &mut cex,
                    )
                };
                assert_eq!(matches!(r, rh::Target::Vacant(_)), c, "2phase-insert {k:?}");
                // The probe borrow ends here: only owned data flows out.
                enum Staged {
                    Ins(rh::HashtablePosition),
                    Hit(*const c_void),
                }
                let staged = match r {
                    rh::Target::Vacant(pos) => Staged::Ins(pos),
                    rh::Target::PresentMut(em) => Staged::Hit(em.as_ptr()),
                    rh::Target::Present(_) => {
                        panic!("Replace intent always mints an EntryMut")
                    }
                };
                match staged {
                    Staged::Ins(pos) => {
                        // SAFETY: tables/entries are live under the oracle lock (see module docs).
                        unsafe { rh::hashtable_insert_at_position(&mut tm, r_mk(k), &pos) };
                        let ce = unsafe { ht_test_new_entry(k.as_ptr(), k.len()) };
                        unsafe { ht_test_insert_at_pos(self.c, ce, cpos.as_mut_ptr()) };
                        *self.model.entry(k.clone()).or_insert(0) += 1;
                    }
                    Staged::Hit(re) => {
                        assert_eq!(r_key_bytes_of_entry(re as *mut c_void), *k);
                    }
                }
            }
            Op::TwoPhasePop(k) => {
                // Step 1a: the two-phase pop is deleted (no slot refs escape the
                // funnel). This arm now covers the funnelled `hashtable_pop` +
                // `Removed::release` against C's pop; the op keeps its name so
                // the proptest plan is unchanged.
                let tk = tkey(k);
                // SAFETY: tables/entries are live under the oracle lock (see module docs).
                let mut tm = unsafe { rh::TableMut::__mint(self.r) };
                let rr = unsafe { rh::hashtable_pop(&mut tm, &tk as *const TKey as *const c_void) };
                let mut cpos = [0u64; 2];
                let cr =
                    unsafe { ht_test_pop_find_ref(self.c, k.as_ptr(), k.len(), cpos.as_mut_ptr()) };
                assert_eq!(rr.is_some(), !cr.is_null(), "2phase-pop {k:?}");
                if let Some(removed) = rr {
                    // SAFETY: the unlinked entry is live until `release` below.
                    assert_eq!(r_key_bytes_of_entry(removed.as_ptr()), *k);
                    let cp = unsafe { *cr };
                    let mut len = 0usize;
                    let ck = unsafe { ht_test_entry_key(cp, &mut len) };
                    assert_eq!(unsafe { std::slice::from_raw_parts(ck, len) }, k.as_slice());
                    // `release` runs the vtable destructor (here `r_dtor`,
                    // which also frees the box); nothing further to free.
                    removed.release();
                    unsafe { ht_test_pop_delete(self.c, cpos.as_mut_ptr()) };
                    unsafe { ht_test_free_entry(cp) };
                    self.dec(k);
                }
            }
            Op::Replace(k) => {
                // Old entry must be the table's own pointer; a fresh box never matches.
                let tk = tkey(k);
                let mut rold: *const c_void = null();
                // SAFETY: tables/entries are live under the oracle lock (see module docs).
                let rfound = unsafe {
                    rh::hashtable_find(self.r, &tk as *const TKey as *const c_void, Some(&mut rold))
                };
                let cold = unsafe { ht_test_find(self.c, k.as_ptr(), k.len()) };
                assert_eq!(rfound, !cold.is_null(), "replace-find {k:?}");
                // A bogus old pointer matches nothing on either side.
                let bogus = r_mk(b"__bogus__");
                let bogus_c = unsafe { ht_test_new_entry(b"__bogus__".as_ptr(), 9) };
                let new_r = r_mk(k);
                let new_c = unsafe { ht_test_new_entry(k.as_ptr(), k.len()) };
                // SAFETY: tables/entries are live under the oracle lock (see module docs).
                // Funnelled replace: the oracle mints a witness per op and wraps
                // its raw test entries (production code passes `OwnedEntry`
                // from `entry_create` / `entry_update`).
                let mut tm = unsafe { rh::TableMut::__mint(self.r) };
                let rr = unsafe {
                    rh::hashtable_replace_reallocated_entry(
                        &mut tm,
                        bogus,
                        re::OwnedEntry::__from_raw(new_r as *mut re::Entry),
                    )
                };
                let cr = unsafe { ht_test_replace(self.c, bogus_c, new_c) };
                // Failure returns the rebuilt entry instead of leaking it.
                match rr {
                    Ok(()) => panic!("replace bogus {k:?}"),
                    Err(owned) => {
                        assert!(!cr, "replace bogus {k:?}");
                        r_dtor(owned.into_raw() as *mut c_void);
                    }
                }
                r_dtor(bogus);
                unsafe {
                    ht_test_free_entry(new_c);
                    ht_test_free_entry(bogus_c);
                }
                if rfound {
                    let new_r = r_mk(k);
                    let new_c = unsafe { ht_test_new_entry(k.as_ptr(), k.len()) };
                    // SAFETY: tables/entries are live under the oracle lock (see module docs).
                    assert!(unsafe {
                        rh::hashtable_replace_reallocated_entry(
                            &mut tm,
                            rold,
                            re::OwnedEntry::__from_raw(new_r as *mut re::Entry),
                        )
                        .is_ok()
                    });
                    assert!(unsafe { ht_test_replace(self.c, cold, new_c) });
                    r_dtor(rold as *mut c_void);
                    unsafe { ht_test_free_entry(cold) };
                }
            }
            Op::Find(k) | Op::IncFind(k) => {
                let tk = tkey(k);
                let kp = &tk as *const TKey as *const c_void;
                // Note: incremental find does NOT apply validateEntry (neither in C nor
                // here); it reports raw presence, while find masks hidden entries.
                let expect = if matches!(op, Op::Find(_)) {
                    self.has(k) && !(is_hidden(k) && self.validate_on)
                } else {
                    self.has(k)
                };
                if matches!(op, Op::Find(_)) {
                    let mut rf: *const c_void = null();
                    // SAFETY: tables/entries are live under the oracle lock (see module docs).
                    let r = unsafe { rh::hashtable_find(self.r, kp, Some(&mut rf)) };
                    let c = unsafe { !ht_test_find(self.c, k.as_ptr(), k.len()).is_null() };
                    assert_eq!((r, c), (expect, expect), "find {k:?}");
                } else {
                    let r = r_inc_find(self.r, kp);
                    let c = unsafe {
                        let mut st = [0u64; 5];
                        ht_test_inc_init(st.as_mut_ptr(), self.c, k.as_ptr(), k.len());
                        while ht_test_inc_step(st.as_mut_ptr()) {}
                        !ht_test_inc_result(st.as_mut_ptr()).is_null()
                    };
                    assert_eq!((r, c), (expect, expect), "incfind {k:?}");
                }
            }
            Op::Expand(n) => {
                // SAFETY: tables/entries are live under the oracle lock (see module docs).
                let r = unsafe { rh::hashtable_expand(self.r, *n) };
                let c = unsafe { ht_test_expand(self.c, *n) };
                assert_eq!(r, c, "expand {n}");
            }
            Op::TryExpand(n) => {
                // SAFETY: tables/entries are live under the oracle lock (see module docs).
                let r = unsafe { rh::hashtable_try_expand(self.r, *n) };
                let c = unsafe { ht_test_try_expand(self.c, *n) };
                assert_eq!(r, c, "tryexpand {n}");
            }
            Op::Shrink => {
                // SAFETY: tables/entries are live under the oracle lock (see module docs).
                let r = unsafe { rh::hashtable_shrink_if_needed(self.r) };
                let c = unsafe { ht_test_shrink(self.c) };
                assert_eq!(r, c, "shrink");
            }
            Op::Rightsize => {
                // SAFETY: tables/entries are live under the oracle lock (see module docs).
                let r = unsafe { rh::hashtable_rightsize_if_needed(self.r) };
                let c = unsafe { ht_test_rightsize(self.c) };
                assert_eq!(r, c, "rightsize");
            }
            Op::RehashUs(u) => {
                // SAFETY: tables/entries are live under the oracle lock (see module docs).
                let r = unsafe { rh::hashtable_rehash_microseconds(self.r, *u) };
                let c = unsafe { ht_test_rehash_us(self.c, *u as std::ffi::c_ulonglong) };
                assert_eq!(r, c as usize, "rehash_us {u}");
            }
            Op::PauseResume => {
                // SAFETY: tables/entries are live under the oracle lock (see module docs).
                unsafe { rh::hashtable_pause_auto_shrink(self.r) };
                unsafe { ht_test_pause_shrink(self.c) };
                // A delete while paused must not shrink either side.
                if let Some(k) = self.model.keys().next().cloned() {
                    let tk = tkey(&k);
                    // SAFETY: tables/entries are live under the oracle lock (see module docs).
                    let mut tm = unsafe { rh::TableMut::__mint(self.r) };
                    let r = unsafe {
                        rh::hashtable_delete(&mut tm, &tk as *const TKey as *const c_void)
                    };
                    let c = unsafe { ht_test_del(self.c, k.as_ptr(), k.len()) };
                    assert_eq!(r, c != 0);
                    if r {
                        self.dec(&k);
                    }
                }
                // SAFETY: tables/entries are live under the oracle lock (see module docs).
                unsafe { rh::hashtable_resume_auto_shrink(self.r) };
                unsafe { ht_test_resume_shrink(self.c) };
            }
            Op::Validate(on) => {
                self.validate_on = *on;
                R_VALIDATE_ON.store(*on, std::sync::atomic::Ordering::Relaxed);
                unsafe { ht_test_set_validate(*on as std::ffi::c_int) };
            }
            Op::ScanStep => {
                let cc = unsafe { ht_test_scan(self.c, *cursor) };
                let mut ckeys = c_collected();
                let mut rkeys = Vec::new();
                let rc = r_scan_step(self.r, *cursor, &mut rkeys);
                assert_eq!(rc, cc, "scan cursor");
                rkeys.sort();
                ckeys.sort();
                assert_eq!(rkeys, ckeys, "scan emitted");
                *cursor = rc;
            }
            Op::DeleteInScan => {
                // Scan to cursor 0, deleting up to 2 just-emitted keys per step
                // on both sides (exercises the scan-site compaction paths on
                // the steps that follow the deletes).
                let mut cur = *cursor;
                for _ in 0..10000 {
                    let cc = unsafe { ht_test_scan(self.c, cur) };
                    let ckeys = c_collected();
                    let mut rkeys = Vec::new();
                    let rc = r_scan_step(self.r, cur, &mut rkeys);
                    assert_eq!(rc, cc, "del-scan cursor");
                    let mut a = rkeys.clone();
                    a.sort();
                    let mut b = ckeys.clone();
                    b.sort();
                    assert_eq!(a, b, "del-scan emitted");
                    let mut gone = 0;
                    for k in &rkeys {
                        if gone >= 2 {
                            break;
                        }
                        if !self.has(k) {
                            continue;
                        }
                        let tk = tkey(k);
                        // SAFETY: tables/entries are live under the oracle lock.
                        let mut tm = unsafe { rh::TableMut::__mint(self.r) };
                        let r = unsafe {
                            rh::hashtable_delete(&mut tm, &tk as *const TKey as *const c_void)
                        };
                        let c = unsafe { ht_test_del(self.c, k.as_ptr(), k.len()) };
                        assert_eq!(r, c != 0, "del-scan del {k:?}");
                        if r {
                            self.dec(k);
                            gone += 1;
                        }
                    }
                    cur = rc;
                    if cur == 0 {
                        break;
                    }
                }
                assert_eq!(cur, 0, "del-scan terminated");
                *cursor = 0;
            }
            Op::DeleteInScanCb => {
                // M3: the scan callback itself deletes every emitted entry on
                // both sides, so the 3 scan-site compaction paths run. Compare
                // the cursor after every step, plus shapes (size, buckets,
                // rehash_idx, mem, tracked, per-table used and child counts).
                let mut cur = *cursor;
                for _ in 0..10000 {
                    let cc = unsafe { ht_test_scan_del(self.c, cur) };
                    let mut remitted = Vec::new();
                    let rc = r_scan_del_step(self.r, cur, &mut remitted);
                    assert_eq!(rc, cc, "delcb-scan cursor");
                    for k in &remitted {
                        if self.has(k) {
                            self.dec(k);
                        }
                    }
                    self.check_shapes("delcb-scan");
                    cur = rc;
                    if cur == 0 {
                        break;
                    }
                }
                assert_eq!(cur, 0, "delcb-scan terminated");
                *cursor = 0;
            }
            Op::DeleteInSafeIter => {
                // Lockstep safe iteration, deleting every 3rd emitted entry on
                // both sides (deletes while paused do not compact immediately;
                // compactBucketChain runs at chain end on both sides).
                let mut rit = rh::HashtableIterator::zeroed();
                let rit_p = &mut rit as *mut rh::HashtableIterator;
                // SAFETY: tables/entries are live under the oracle lock.
                unsafe { rh::hashtable_init_iterator(rit_p, self.r, rh::HASHTABLE_ITER_SAFE) };
                unsafe { ht_test_step_iter_open(self.c, rh::HASHTABLE_ITER_SAFE) };
                let mut count = 0usize;
                loop {
                    let cn0 = unsafe { ht_test_col_n() };
                    let cmore = unsafe { ht_test_step_iter_next() };
                    let mut re: *const c_void = null();
                    // SAFETY: tables/entries are live under the oracle lock.
                    let rmore = unsafe { rh::hashtable_next(rit_p, Some(&mut re)) };
                    assert_eq!(rmore, cmore != 0, "del-iter lockstep");
                    if !rmore {
                        break;
                    }
                    let rk = r_key_bytes_of_entry(re);
                    let mut len = 0usize;
                    let ck = unsafe { ht_test_col_key(cn0, &mut len) };
                    let ck = unsafe { std::slice::from_raw_parts(ck, len).to_vec() };
                    assert_eq!(rk, ck, "del-iter emitted");
                    count += 1;
                    if count.is_multiple_of(3) {
                        let tk = tkey(&rk);
                        // SAFETY: tables/entries are live under the oracle lock.
                        let mut tm = unsafe { rh::TableMut::__mint(self.r) };
                        let r = unsafe {
                            rh::hashtable_delete(&mut tm, &tk as *const TKey as *const c_void)
                        };
                        let c = unsafe { ht_test_del(self.c, rk.as_ptr(), rk.len()) };
                        assert_eq!(r, c != 0, "del-iter del {rk:?}");
                        if r {
                            self.dec(&rk);
                        }
                    }
                }
                unsafe { rh::hashtable_cleanup_iterator(rit_p) };
                unsafe { ht_test_step_iter_close() };
                let mut ckeys = c_collected();
                ckeys.sort();
                // Rust-side set comes from a fresh full scan (iteration sets
                // with mid-iteration deletes need not equal the model).
                let (mut cfull, mut rfull) = self.full_scan_sets();
                cfull.sort();
                rfull.sort();
                assert_eq!(cfull, rfull, "del-iter final sets");
                let _ = ckeys;
            }
            Op::SetPolicy(p) => {
                let pol = match p % 3 {
                    0 => rh::ResizePolicy::Allow,
                    1 => rh::ResizePolicy::Avoid,
                    _ => rh::ResizePolicy::Forbid,
                };
                rh::hashtable_set_resize_policy(pol);
                unsafe { ht_test_set_resize_policy((p % 3) as std::ffi::c_int) };
                // Probe: try-expand behaves identically under each policy.
                // SAFETY: tables/entries are live under the oracle lock.
                let r = unsafe { rh::hashtable_try_expand(self.r, 4000) };
                let c = unsafe { ht_test_try_expand(self.c, 4000) };
                assert_eq!(r, c, "policy probe {p}");
            }
            Op::CanAbort(on) => {
                rh::hashtable_set_can_abort_shrink(*on);
                unsafe { ht_test_set_can_abort_shrink(*on as std::ffi::c_int) };
                // Probe expand_if_needed (abortShrinkIfNeeded lives there).
                // SAFETY: tables/entries are live under the oracle lock.
                let r = unsafe { rh::hashtable_expand_if_needed(self.r) };
                let c = unsafe { ht_test_expand_if_needed(self.c) };
                assert_eq!(r, c, "canabort probe");
            }
            Op::Random | Op::FairRandom => {
                if self.visible_total() == 0 {
                    return;
                }
                let (r, c) = if matches!(op, Op::Random) {
                    let mut rf: *const c_void = null();
                    // SAFETY: tables/entries are live under the oracle lock (see module docs).
                    let r = unsafe { rh::hashtable_random_entry(self.r, &mut rf) };
                    let c = unsafe { ht_test_random(self.c) };
                    (r.then_some(rf), if c.is_null() { None } else { Some(c) })
                } else {
                    let mut rf: *const c_void = null();
                    // SAFETY: tables/entries are live under the oracle lock (see module docs).
                    let r = unsafe { rh::hashtable_fair_random_entry(self.r, &mut rf) };
                    let c = unsafe { ht_test_fair_random(self.c) };
                    (r.then_some(rf), if c.is_null() { None } else { Some(c) })
                };
                assert_eq!(r.is_some(), c.is_some(), "random some {op:?}");
                if let Some(rf) = r {
                    assert!(self.has(&r_key_bytes_of_entry(rf)));
                }
                if let Some(cf) = c {
                    let mut len = 0usize;
                    let ck = unsafe { ht_test_entry_key(cf, &mut len) };
                    assert!(self.has(unsafe { std::slice::from_raw_parts(ck, len) }));
                }
            }
            Op::Sample(n) => {
                if self.visible_total() == 0 {
                    return;
                }
                let n = *n as usize;
                let mut rdst = vec![null(); n.max(1)];
                // SAFETY: tables/entries are live under the oracle lock (see module docs).
                let rc = unsafe { rh::hashtable_sample_entries(self.r, rdst.as_mut_ptr(), n) };
                let mut cdst = vec![null_mut(); n.max(1)];
                let cc =
                    unsafe { ht_test_sample(self.c, cdst.as_mut_ptr(), n as std::ffi::c_uint) };
                assert_eq!(rc, cc as usize, "sample count");
                for e in &rdst[..rc] {
                    assert!(self.has(&r_key_bytes_of_entry(*e)));
                }
                for e in &cdst[..cc as usize] {
                    let mut len = 0usize;
                    let ck = unsafe { ht_test_entry_key(*e, &mut len) };
                    assert!(self.has(unsafe { std::slice::from_raw_parts(ck, len) }));
                }
            }
        }
    }
}

fn r_inc_find(ht: *mut rh::Hashtable, key: *const c_void) -> bool {
    let mut st = rh::IncrementalFindState::uninit();
    // SAFETY: tables/entries are live under the oracle lock (see module docs).
    // The state storage does not move until the search completes below.
    unsafe { rh::incremental_find_init(&mut st, ht, key) };
    while unsafe { rh::incremental_find_step(&mut st as *mut _) } {}
    // SAFETY: tables/entries are live under the oracle lock (see module docs).
    unsafe { rh::incremental_find_get_result(&st, None) }
}

fn cases() -> u32 {
    std::env::var("HT_PROPTEST_CASES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(64)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(cases()))]
    #[test]
    fn hashtable_diff_random_ops(ops in prop::collection::vec(op_strategy(), 20..120)) {
        let _g = guard();
        let mut t = Tables::new(&[0x5Au8; 16]);
        let mut cursor = 0usize;
        for (i, op) in ops.iter().enumerate() {
            if std::env::var("HT_VERBOSE").is_ok() {
                eprintln!("op#{i} {op:?} size={}", t.model.values().sum::<usize>());
            }
            t.apply(op, &mut cursor);
            t.check_slots(&format!("op#{i} {op:?}"));
            if std::env::var("HT_VERBOSE").is_ok() {
                let ci = unsafe { ht_test_rehash_idx(t.c) };
                // SAFETY: tables/entries are live under the oracle lock (see module docs).
                let ri = unsafe { rh::get_rehashing_index(t.r) };
                eprintln!("   after: c_idx={ci} r_idx={ri} c_size={} r_size={}", unsafe { ht_test_size(t.c) }, unsafe { rh::hashtable_size(t.r) });
            }
            // After every op: shapes + sampled presence; full presence + scan sets periodically.
            t.check_sampled(&format!("op#{i} {op:?}"));
            if i % 12 == 0 {
                t.check(&format!("op#{i} deep"));
                t.check_full_sets(&format!("op#{i}"));
            }
        }
        t.check("final");
        t.check_full_sets("final");
        // Draining scan/iteration agreement at the end, both iterator flavors.
        for flags in [0u8, rh::HASHTABLE_ITER_SAFE] {
            let n = unsafe { ht_test_iter(t.c, flags) };
            let ckeys = c_collected();
            let mut it = rh::HashtableIterator::zeroed();
            let it_p = &mut it as *mut rh::HashtableIterator;
            // SAFETY: tables/entries are live under the oracle lock (see module docs).
            // The iterator storage does not move until cleanup below.
            unsafe { rh::hashtable_init_iterator(it_p, t.r, flags) };
            let mut rkeys = Vec::new();
            let mut e: *const c_void = null();
            // SAFETY: tables/entries are live under the oracle lock (see module docs).
            while unsafe { rh::hashtable_next(it_p, Some(&mut e)) } {
                rkeys.push(r_key_bytes_of_entry(e));
            }
            unsafe { rh::hashtable_cleanup_iterator(it_p) };
            assert_eq!(n, rkeys.len(), "iter count flags={flags}");
            let mut ckeys = ckeys;
            ckeys.sort();
            rkeys.sort();
            assert_eq!(ckeys, rkeys, "iter sets flags={flags}");
        }
    }
}

fn c_stats_text(ht: *mut c_void, table: i32) -> String {
    let mut buf = vec![0 as std::ffi::c_char; 65536];
    // SAFETY: tables are live under the oracle lock; buf is ours.
    let n = unsafe { ht_test_stats_text(ht, table, buf.as_mut_ptr(), buf.len()) };
    assert!(n < buf.len());
    // SAFETY: C wrote n bytes of text into buf.
    unsafe {
        std::ffi::CStr::from_ptr(buf.as_ptr())
            .to_string_lossy()
            .into_owned()
    }
}

/// Parse C `hashtableGetStatsMsg` (full): (max_chain_len, chain-length vector,
/// top-level buckets, child buckets).
fn parse_c_stats(text: &str) -> (usize, [usize; 50], usize, usize) {
    let mut max = 0usize;
    let mut vec = [0usize; 50];
    let mut top = 0usize;
    let mut child = 0usize;
    for line in text.lines() {
        let t = line.trim();
        if let Some(v) = t.strip_prefix("max chain length:") {
            max = v.trim().parse().expect("max chain");
        } else if let Some(v) = t.strip_prefix("top-level buckets:") {
            top = v.trim().parse().expect("top-level");
        } else if let Some(v) = t.strip_prefix("child buckets:") {
            child = v.trim().parse().expect("child");
        } else {
            let mut parts = t.splitn(2, ':');
            if let (Some(i), Some(rest)) = (parts.next(), parts.next())
                && let (Ok(i), Some(cnt)) =
                    (i.trim().parse::<usize>(), rest.trim().split(' ').next())
                && i < 50
            {
                vec[i] = cnt.parse().expect("clvector count");
            }
        }
    }
    (max, vec, top, child)
}

fn check_stats(t: &Tables, ctx: &str) {
    // SAFETY: tables are live under the oracle lock (see module docs).
    for table in 0..2 {
        let r = unsafe { rh::hashtable_get_stats_ht(t.r, table, true) };
        let (cmax, cvec, ctop, cchild) = parse_c_stats(&c_stats_text(t.c, table as i32));
        assert_eq!(r.max_chain_len, cmax, "max_chain_len t{table} {ctx}");
        assert_eq!(r.clvector, cvec, "clvector t{table} {ctx}");
        assert_eq!(r.toplevel_buckets, ctop, "toplevel t{table} {ctx}");
        assert_eq!(r.child_buckets, cchild, "child t{table} {ctx}");
    }
    assert_eq!(
        unsafe { rh::hashtable_longest_bucket_chain(t.r) },
        unsafe { ht_test_longest_chain(t.c) } as usize,
        "longest chain {ctx}"
    );
}

fn test_type_meta() -> rh::HashtableType {
    rh::HashtableType {
        get_metadata_size: Some(|| 32),
        ..test_type()
    }
}

#[test]
fn hashtable_metadata_size_matches_c() {
    let _g = guard();
    let seed = [0x77u8; 16];
    unsafe {
        ht_test_set_seed(seed.as_ptr());
        ht_test_set_validate(1);
        ht_test_reset_counters();
        ht_test_set_resize_policy(0);
        ht_test_set_can_abort_shrink(1);
    }
    rh::hashtable_set_hash_function_seed(&seed);
    rh::hashtable_set_resize_policy(rh::ResizePolicy::Allow);
    rh::hashtable_set_can_abort_shrink(true);
    reset_r_counters();
    R_VALIDATE_ON.store(true, std::sync::atomic::Ordering::Relaxed);
    let mut ty = Box::new(test_type_meta());
    // SAFETY: tables/entries are live under the oracle lock (see module docs).
    let r = unsafe { rh::hashtable_create(&mut *ty as *mut rh::HashtableType) };
    let c = unsafe { ht_test_create_meta() };
    // SAFETY: tables are live under the oracle lock (see module docs).
    unsafe {
        assert_eq!(
            std::slice::from_raw_parts(rh::hashtable_metadata(r), 32),
            std::slice::from_raw_parts(ht_test_metadata(c) as *const u8, 32),
            "metadata zeroed"
        );
        assert_eq!(
            rh::hashtable_mem_usage(r),
            ht_test_mem(c),
            "meta mem create"
        );
    }
    for i in 0..200u32 {
        let k = format!("meta-{i:03}").into_bytes();
        // SAFETY: tables/entries are live under the oracle lock (see module docs).
        let added = unsafe { rh::hashtable_add(r, r_mk(&k)) };
        let ce = unsafe { ht_test_add(c, k.as_ptr(), k.len()) };
        assert!(added && !ce.is_null());
    }
    // SAFETY: tables/entries are live under the oracle lock (see module docs).
    unsafe {
        assert_eq!(rh::hashtable_mem_usage(r), ht_test_mem(c), "meta mem adds");
        assert_eq!(
            R_MEM_TRACKED.load(std::sync::atomic::Ordering::Relaxed) as std::ffi::c_long,
            ht_test_mem_tracked(),
            "meta tracked"
        );
        assert!(rh::hashtable_expand(r, 5000));
        assert!(ht_test_expand(c, 5000));
        assert_eq!(
            rh::hashtable_mem_usage(r),
            ht_test_mem(c),
            "meta mem rehash"
        );
        rh::hashtable_release(r);
        ht_test_destroy(c);
        assert_eq!(
            R_MEM_TRACKED.load(std::sync::atomic::Ordering::Relaxed) as std::ffi::c_long,
            ht_test_mem_tracked(),
            "meta tracked after release"
        );
    }
    let _ = &ty;
}

#[test]
fn hashtable_stats_match_c() {
    let _g = guard();
    let mut t = Tables::new(&[0xBEu8; 16]);
    // Enough keys for real bucket chains (child buckets).
    for i in 0..2000u32 {
        let k = format!("stat-{i:05}").into_bytes();
        // SAFETY: tables/entries are live under the oracle lock (see module docs).
        let r = unsafe { rh::hashtable_add(t.r, r_mk(&k)) };
        let c = unsafe { ht_test_add(t.c, k.as_ptr(), k.len()) };
        assert!(r && !c.is_null());
        t.inc(&k);
    }
    t.check("stats build");
    check_stats(&t, "idle");
    // Mid-rehash: per-table chain stats must match on both tables.
    drain_rehash(&t, 2000);
    // SAFETY: tables/entries are live under the oracle lock (see module docs).
    assert!(unsafe { rh::hashtable_expand(t.r, 20000) });
    assert!(unsafe { ht_test_expand(t.c, 20000) });
    for i in 0..10u32 {
        let k = format!("stat-{i:05}").into_bytes();
        let tk = tkey(&k);
        // SAFETY: tables/entries are live under the oracle lock (see module docs).
        let mut rf: *const c_void = null();
        assert!(unsafe {
            rh::hashtable_find(t.r, &tk as *const TKey as *const c_void, Some(&mut rf))
        });
        assert!(!unsafe { ht_test_find(t.c, k.as_ptr(), k.len()) }.is_null());
    }
    check_stats(&t, "mid-rehash");
    drain_rehash(&t, 2000);
    check_stats(&t, "drained");
}

#[test]
fn hashtable_resize_policy_and_abort_match_c() {
    let _g = guard();
    let mut t = Tables::new(&[0xC1u8; 16]);
    for i in 0..500u32 {
        let k = format!("pol-{i:04}").into_bytes();
        // SAFETY: tables/entries are live under the oracle lock (see module docs).
        let r = unsafe { rh::hashtable_add(t.r, r_mk(&k)) };
        let c = unsafe { ht_test_add(t.c, k.as_ptr(), k.len()) };
        assert!(r && !c.is_null());
        t.inc(&k);
    }
    drain_rehash(&t, 500);
    // FORBID: both refuse a fresh resize; ALLOW/AVOID accept it.
    for (pol, allon) in [
        (rh::ResizePolicy::Forbid, 2),
        (rh::ResizePolicy::Avoid, 1),
        (rh::ResizePolicy::Allow, 0),
    ] {
        rh::hashtable_set_resize_policy(pol);
        // SAFETY: tables/entries are live under the oracle lock (see module docs).
        unsafe { ht_test_set_resize_policy(allon) };
        // SAFETY: tables/entries are live under the oracle lock (see module docs).
        let r = unsafe { rh::hashtable_try_expand(t.r, 20000) };
        let c = unsafe { ht_test_try_expand(t.c, 20000) };
        assert_eq!(r, c, "try_expand under {pol:?}");
        if r {
            // A resize started on both sides; drain under ALLOW before the
            // next policy (AVOID only steps on writes).
            rh::hashtable_set_resize_policy(rh::ResizePolicy::Allow);
            // SAFETY: tables/entries are live under the oracle lock (see module docs).
            unsafe { ht_test_set_resize_policy(0) };
            drain_rehash(&t, 500);
        }
        t.check(&format!("policy {pol:?}"));
    }
    rh::hashtable_set_resize_policy(rh::ResizePolicy::Allow);
    // SAFETY: tables/entries are live under the oracle lock (see module docs).
    unsafe { ht_test_set_resize_policy(0) };
    // can-abort-shrink: shrink rehash in progress, then grow back past the hard
    // fill limit and probe expand_if_needed (abortShrinkIfNeeded lives there).
    for on in [true, false] {
        // Restart from a big idle table.
        let mut t2 = Tables::new(&[if on { 0xC2 } else { 0xC3 }; 16]);
        for i in 0..2000u32 {
            let k = format!("abort-{i:05}").into_bytes();
            // SAFETY: tables/entries are live under the oracle lock (see module docs).
            let r = unsafe { rh::hashtable_add(t2.r, r_mk(&k)) };
            let c = unsafe { ht_test_add(t2.c, k.as_ptr(), k.len()) };
            assert!(r && !c.is_null());
            t2.inc(&k);
        }
        drain_rehash(&t2, 2000);
        // Pause auto-shrink so the mass delete cannot shrink incrementally;
        // resume afterwards to start exactly one shrink rehash, still at idx 0
        // (adds under ALLOW do not step it).
        // SAFETY: tables/entries are live under the oracle lock (see module docs).
        unsafe {
            rh::hashtable_pause_auto_shrink(t2.r);
            ht_test_pause_shrink(t2.c);
        }
        // Delete almost everything, then shrink: a shrink rehash must be live.
        let keys: Vec<Vec<u8>> = t2.model.keys().cloned().collect();
        for k in keys.iter().take(1990) {
            let tk = tkey(k);
            // SAFETY: tables/entries are live under the oracle lock (see module docs).
            let mut tm = unsafe { rh::TableMut::__mint(t2.r) };
            let r = unsafe { rh::hashtable_delete(&mut tm, &tk as *const TKey as *const c_void) };
            let c = unsafe { ht_test_del(t2.c, k.as_ptr(), k.len()) };
            assert_eq!(r, c != 0);
            if r {
                t2.dec(k);
            }
        }
        // SAFETY: tables/entries are live under the oracle lock (see module docs).
        unsafe {
            rh::hashtable_resume_auto_shrink(t2.r);
            ht_test_resume_shrink(t2.c);
        }
        assert!(
            unsafe { rh::get_rehashing_index(t2.r) } != -1
                && unsafe { ht_test_rehash_idx(t2.c) } != -1,
            "shrink rehash live"
        );
        rh::hashtable_set_can_abort_shrink(on);
        // SAFETY: tables/entries are live under the oracle lock (see module docs).
        unsafe { ht_test_set_can_abort_shrink(on as std::ffi::c_int) };
        // Grow back hard past the shrink target. Under FORBID nothing steps the
        // rehash (reads step only on ALLOW, writes only on AVOID), so the
        // shrink stays live and abortShrinkIfNeeded — which ignores the policy —
        // is the only thing that can flip it.
        rh::hashtable_set_resize_policy(rh::ResizePolicy::Forbid);
        // SAFETY: tables/entries are live under the oracle lock (see module docs).
        unsafe { ht_test_set_resize_policy(2) };
        for i in 0..1500u32 {
            let k = format!("grow-{i:05}").into_bytes();
            // SAFETY: tables/entries are live under the oracle lock (see module docs).
            let r = unsafe { rh::hashtable_add(t2.r, r_mk(&k)) };
            let c = unsafe { ht_test_add(t2.c, k.as_ptr(), k.len()) };
            assert_eq!(r, !c.is_null());
            if r {
                t2.inc(&k);
            }
        }
        rh::hashtable_set_resize_policy(rh::ResizePolicy::Allow);
        // SAFETY: tables/entries are live under the oracle lock (see module docs).
        unsafe { ht_test_set_resize_policy(0) };
        // SAFETY: tables/entries are live under the oracle lock (see module docs).
        let r = unsafe { rh::hashtable_expand_if_needed(t2.r) };
        let c = unsafe { ht_test_expand_if_needed(t2.c) };
        assert_eq!(r, c, "abort probe on={on}");
        // The abort path must observably run: with on=true the shrink flips to
        // an expand (table 1 bigger than table 0); with on=false it is still a
        // shrink. Both sides agree.
        // SAFETY: tables/entries are live under the oracle lock (see module docs).
        let (r0, r1) = unsafe {
            (
                rh::hashtable_get_stats_ht(t2.r, 0, false).toplevel_buckets,
                rh::hashtable_get_stats_ht(t2.r, 1, false).toplevel_buckets,
            )
        };
        let (_, _, c0, _) = parse_c_stats(&c_stats_text(t2.c, 0));
        let (_, _, c1, _) = parse_c_stats(&c_stats_text(t2.c, 1));
        assert_eq!((r0, r1), (c0, c1), "table sizes on={on}");
        if on {
            assert!(r0 < r1, "abort flipped shrink to expand on={on}");
        } else {
            assert!(r0 > r1, "still shrinking on={on}");
        }
        t2.check(&format!("abort on={on}"));
        t2.check_full_sets(&format!("abort sets on={on}"));
    }
}

#[test]
fn hashtable_scan_sequences_match() {
    let _g = guard();
    let mut t = Tables::new(&[0xA5u8; 16]);
    // Build a table with chains and an active rehash.
    for i in 0..300u32 {
        let k = format!("field-{i:04}").into_bytes();
        // SAFETY: tables/entries are live under the oracle lock (see module docs).
        let r = unsafe { rh::hashtable_add(t.r, r_mk(&k)) };
        let c = unsafe { ht_test_add(t.c, k.as_ptr(), k.len()) };
        assert!(r && !c.is_null());
        t.inc(&k);
    }
    t.check("build");
    // Exact per-step cursor + emission sequence must match, idle and rehashing.
    for _round in 0..2 {
        let mut cc = 0usize;
        let mut rc = 0usize;
        loop {
            let nc = unsafe { ht_test_scan(t.c, cc) };
            let ckeys = c_collected();
            let mut rkeys = Vec::new();
            let nr = r_scan_step(t.r, rc, &mut rkeys);
            assert_eq!(nr, nc, "cursor step");
            // Same multiset per step (order within a bucket is positional on both).
            let mut a = ckeys.clone();
            let mut b = rkeys.clone();
            a.sort();
            b.sort();
            assert_eq!(a, b, "emitted step");
            assert_eq!(rkeys, ckeys, "emitted order");
            (cc, rc) = (nc, nr);
            if cc == 0 {
                break;
            }
            assert_eq!(rc, cc, "cursors stay in lockstep");
        }
        // Start a rehash for the second round.
        if _round == 0 {
            // SAFETY: tables/entries are live under the oracle lock (see module docs).
            assert!(unsafe { rh::hashtable_expand(t.r, 5000) });
            assert!(unsafe { ht_test_expand(t.c, 5000) });
            t.check("rehash started");
        }
    }
    t.check_full_sets("scan-seq");
}

static R_EMPTY_CB_COUNT: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);
fn r_empty_cb(_ht: *mut rh::Hashtable) {
    R_EMPTY_CB_COUNT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
}

/// Drive any in-progress rehash to completion (finds step one bucket per call
/// under ALLOW on both sides), so a later expand starts a fresh rehash.
fn drain_rehash(t: &Tables, _n: u32) {
    let keys: Vec<Vec<u8>> = t.model.keys().cloned().collect();
    assert!(!keys.is_empty(), "drain needs model keys");
    for round in 0..20000 {
        // SAFETY: tables/entries are live under the oracle lock (see module docs).
        let ri = unsafe { rh::get_rehashing_index(t.r) };
        let ci = unsafe { ht_test_rehash_idx(t.c) };
        if ri == -1 && ci == -1 {
            break;
        }
        let k = &keys[round % keys.len()];
        let tk = tkey(k);
        // SAFETY: tables/entries are live under the oracle lock (see module docs).
        let mut rf: *const c_void = null();
        unsafe { rh::hashtable_find(t.r, &tk as *const TKey as *const c_void, Some(&mut rf)) };
        unsafe { ht_test_find(t.c, k.as_ptr(), k.len()) };
    }
    // SAFETY: tables/entries are live under the oracle lock (see module docs).
    assert_eq!(unsafe { rh::get_rehashing_index(t.r) }, -1);
    assert_eq!(unsafe { ht_test_rehash_idx(t.c) }, -1);
}

/// Build both tables with identical entries and leave them mid-rehash.
fn build_mid_rehash(t: &mut Tables, n: u32) {
    for i in 0..n {
        let k = format!("empty-{i:04}").into_bytes();
        // SAFETY: tables/entries are live under the oracle lock (see module docs).
        let r = unsafe { rh::hashtable_add(t.r, r_mk(&k)) };
        let c = unsafe { ht_test_add(t.c, k.as_ptr(), k.len()) };
        assert!(r && !c.is_null());
        t.inc(&k);
    }
    drain_rehash(t, n);
    // SAFETY: tables/entries are live under the oracle lock (see module docs).
    assert!(unsafe { rh::hashtable_expand(t.r, 5000) });
    assert!(unsafe { ht_test_expand(t.c, 5000) });
    // Step partway: both sides must still be rehashing.
    for i in 0..5u32 {
        let k = format!("empty-{i:04}").into_bytes();
        let tk = tkey(&k);
        // SAFETY: tables/entries are live under the oracle lock (see module docs).
        let mut rf: *const c_void = null();
        assert!(unsafe {
            rh::hashtable_find(t.r, &tk as *const TKey as *const c_void, Some(&mut rf))
        });
        assert!(!unsafe { ht_test_find(t.c, k.as_ptr(), k.len()) }.is_null());
    }
    // SAFETY: tables/entries are live under the oracle lock (see module docs).
    let ri = unsafe { rh::get_rehashing_index(t.r) };
    let ci = unsafe { ht_test_rehash_idx(t.c) };
    assert!(ri >= 0 && ci >= 0, "both rehashing: r={ri} c={ci}");
    assert_eq!(ri as std::ffi::c_longlong, ci, "rehash idx in lockstep");
}

#[test]
fn hashtable_empty_mid_rehash_matches_c() {
    let _g = guard();
    let mut t = Tables::new(&[0x3Cu8; 16]);
    build_mid_rehash(&mut t, 500);
    // SAFETY: tables/entries are live under the oracle lock (see module docs).
    let size = unsafe { rh::hashtable_size(t.r) };
    assert_eq!(size, unsafe { ht_test_size(t.c) });
    // Tracked memory agrees before the empty.
    assert_eq!(
        R_MEM_TRACKED.load(std::sync::atomic::Ordering::Relaxed),
        unsafe { ht_test_mem_tracked() } as i64,
        "tracked mem before empty"
    );
    // Empty with a progress callback on both sides.
    R_EMPTY_CB_COUNT.store(0, std::sync::atomic::Ordering::Relaxed);
    let completed_before_r = R_COMPLETED_COUNT.load(std::sync::atomic::Ordering::Relaxed);
    let completed_before_c = unsafe { ht_test_rehash_completed() };
    // SAFETY: tables/entries are live under the oracle lock (see module docs).
    unsafe { rh::hashtable_empty(t.r, Some(r_empty_cb)) };
    let r_cb = R_EMPTY_CB_COUNT.load(std::sync::atomic::Ordering::Relaxed);
    let c_cb = unsafe { ht_test_empty_count(t.c) } as i64;
    assert_eq!(r_cb, c_cb, "progress callback count");
    // Every entry's destructor ran on both sides (no mid-rehash leak).
    assert_eq!(
        R_DTOR_COUNT.load(std::sync::atomic::Ordering::Relaxed),
        unsafe { ht_test_dtor_count() } as i64,
        "destructor count"
    );
    assert_eq!(
        R_DTOR_COUNT.load(std::sync::atomic::Ordering::Relaxed),
        size as i64,
        "all entries destroyed"
    );
    // Pretending rehashing completed fires the hook exactly once per side.
    assert_eq!(
        R_COMPLETED_COUNT.load(std::sync::atomic::Ordering::Relaxed) - completed_before_r,
        unsafe { ht_test_rehash_completed() } - completed_before_c,
        "rehashing_completed count"
    );
    assert_eq!(
        R_COMPLETED_COUNT.load(std::sync::atomic::Ordering::Relaxed) - completed_before_r,
        1,
        "completed hook fired once"
    );
    // Tracked memory agrees after the empty, and shapes are empty/idle.
    assert_eq!(
        R_MEM_TRACKED.load(std::sync::atomic::Ordering::Relaxed),
        unsafe { ht_test_mem_tracked() } as i64,
        "tracked mem after empty"
    );
    t.model.clear();
    t.check_shapes("after empty");
    // SAFETY: tables/entries are live under the oracle lock (see module docs).
    assert_eq!(unsafe { rh::get_rehashing_index(t.r) }, -1);
    assert_eq!(unsafe { ht_test_rehash_idx(t.c) }, -1);
}

#[test]
fn hashtable_release_mid_rehash_matches_c() {
    let _g = guard();
    let mut t = Tables::new(&[0x3Du8; 16]);
    build_mid_rehash(&mut t, 500);
    // SAFETY: tables/entries are live under the oracle lock (see module docs).
    let size = unsafe { rh::hashtable_size(t.r) };
    // Release mid-rehash (release empties first): same destructor/track agreement.
    // SAFETY: tables/entries are live under the oracle lock (see module docs).
    unsafe { rh::hashtable_release(t.r) };
    unsafe { ht_test_destroy(t.c) };
    assert_eq!(
        R_DTOR_COUNT.load(std::sync::atomic::Ordering::Relaxed),
        unsafe { ht_test_dtor_count() } as i64,
        "release destructor count"
    );
    assert_eq!(
        R_DTOR_COUNT.load(std::sync::atomic::Ordering::Relaxed),
        size as i64,
        "release destroyed all entries"
    );
    assert_eq!(
        R_MEM_TRACKED.load(std::sync::atomic::Ordering::Relaxed),
        unsafe { ht_test_mem_tracked() } as i64,
        "release tracked mem"
    );
    // Both tables are gone; prevent Tables::drop from releasing them again.
    std::mem::forget(t);
}

#[test]
fn hashtable_fuzz_1m_ops() {
    let _g = guard();
    // Deterministic xorshift stream; debug builds run a shorter pass.
    let total: usize = if cfg!(debug_assertions) {
        50_000
    } else {
        1_000_000
    };
    let mut rng: u64 = 0x123456789ABCDEF;
    let mut next = || {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        rng
    };
    let mut t = Tables::new(&[0x77u8; 16]);
    // Small key pool (heavy collisions, chains, rehash churn).
    let pool: Vec<Vec<u8>> = (0..64u32)
        .map(|i| format!("k{i:03}").into_bytes())
        .collect();
    let mut cursor = 0usize;
    for i in 0..total {
        let k = &pool[(next() % pool.len() as u64) as usize];
        match next() % 10 {
            0..=3 => {
                // Add (dup-prone).
                // SAFETY: tables/entries are live under the oracle lock (see module docs).
                let r = unsafe { rh::hashtable_add(t.r, r_mk(k)) };
                let c = unsafe { ht_test_add(t.c, k.as_ptr(), k.len()) };
                assert_eq!(r, !c.is_null(), "fuzz add {i}");
                if r {
                    t.inc(k);
                }
            }
            4 => {
                let tk = tkey(k);
                // SAFETY: tables/entries are live under the oracle lock (see module docs).
                let mut tm = unsafe { rh::TableMut::__mint(t.r) };
                let r =
                    unsafe { rh::hashtable_delete(&mut tm, &tk as *const TKey as *const c_void) };
                let c = unsafe { ht_test_del(t.c, k.as_ptr(), k.len()) };
                assert_eq!(r, c != 0, "fuzz del {i}");
                if r {
                    t.dec(k);
                }
            }
            5 => {
                let tk = tkey(k);
                // SAFETY: tables/entries are live under the oracle lock (see module docs).
                let mut tm = unsafe { rh::TableMut::__mint(t.r) };
                let r = unsafe { rh::hashtable_pop(&mut tm, &tk as *const TKey as *const c_void) };
                let cp = unsafe { ht_test_pop(t.c, k.as_ptr(), k.len()) };
                assert_eq!(r.is_some(), !cp.is_null(), "fuzz pop {i}");
                if let Some(removed) = r {
                    removed.release();
                    unsafe { ht_test_free_entry(cp) };
                    t.dec(k);
                }
            }
            6 => {
                let tk = tkey(k);
                let mut rf: *const c_void = null();
                // SAFETY: tables/entries are live under the oracle lock (see module docs).
                let r = unsafe {
                    rh::hashtable_find(t.r, &tk as *const TKey as *const c_void, Some(&mut rf))
                };
                let c = unsafe { !ht_test_find(t.c, k.as_ptr(), k.len()).is_null() };
                assert_eq!(r, c, "fuzz find {i}");
            }
            7 => {
                if next() % 2 == 0 {
                    // SAFETY: tables/entries are live under the oracle lock (see module docs).
                    let r1 = unsafe { rh::hashtable_expand_if_needed(t.r) };
                    let c1 = unsafe { ht_test_expand_if_needed(t.c) };
                    assert_eq!(r1, c1, "fuzz expand_if_needed {i}");
                    // SAFETY: tables/entries are live under the oracle lock (see module docs).
                    let r2 = unsafe { rh::hashtable_shrink_if_needed(t.r) };
                    let c2 = unsafe { ht_test_shrink_if_needed(t.c) };
                    assert_eq!(r2, c2, "fuzz shrink_if_needed {i}");
                } else {
                    // 0µs budget: deterministic 128-step chunks (see proptest note).
                    // SAFETY: tables/entries are live under the oracle lock (see module docs).
                    unsafe { rh::hashtable_rehash_microseconds(t.r, 0) };
                    unsafe { ht_test_rehash_us(t.c, 0) };
                }
            }
            _ => {
                let cc = unsafe { ht_test_scan(t.c, cursor) };
                let mut ckeys = c_collected();
                let mut rkeys = Vec::new();
                let rc = r_scan_step(t.r, cursor, &mut rkeys);
                assert_eq!(rc, cc, "fuzz scan cursor {i}");
                rkeys.sort();
                ckeys.sort();
                assert_eq!(rkeys, ckeys, "fuzz scan {i}");
                cursor = rc;
            }
        }
        if i % 50_000 == 0 {
            t.check(&format!("fuzz@{i}"));
        }
    }
    t.check("fuzz final");
    t.check_full_sets("fuzz sets");
}

/// G5 / Q10: under AVOID, the hashtable forces an expansion only above the
/// 500% HARD fill. Starting from one bucket (capacity 7), four entries, the
/// 36th entry is the first that makes `(used + 1) * 100 > capacity * 500`, so
/// both the Rust port and the C oracle must start the expansion at exactly 36
/// entries and a fill of 514%. The max bucket chain must be EQUAL after every
/// insert on the same seed (Q10: the seeds are byte-identical here, so the
/// weaker "+1 over 3 seeds" fallback is not used). Repeated over three seeds.
#[test]
fn g5_forced_expansion_and_max_chain_match_c_under_avoid() {
    let _g = guard();
    for seed_byte in [0x47u8, 0x83, 0xC5] {
        let seed = [seed_byte; 16];
        let mut t = Tables::new(&seed);
        rh::hashtable_set_resize_policy(rh::ResizePolicy::Avoid);
        // SAFETY: C table is live under the oracle lock; 1 = AVOID (see
        // `hashtable_resize_policy_and_abort_match_c`).
        unsafe { ht_test_set_resize_policy(1) };

        for i in 0..4u32 {
            let k = format!("g5-{i:04}").into_bytes();
            // SAFETY: tables/entries are live under the oracle lock.
            let r = unsafe { rh::hashtable_add(t.r, r_mk(&k)) };
            // SAFETY: same.
            let c = unsafe { ht_test_add(t.c, k.as_ptr(), k.len()) };
            assert!(r && !c.is_null());
            t.inc(&k);
        }
        // SAFETY: tables are live under the oracle lock.
        let settled = unsafe { rh::hashtable_buckets(t.r) };
        // SAFETY: same.
        assert_eq!(
            settled,
            unsafe { ht_test_buckets(t.c) },
            "seed {seed_byte:#x}"
        );
        assert_eq!(settled, 1, "one bucket before the storm");
        assert_eq!(
            unsafe { rh::hashtable_get_stats_ht(t.r, 0, false).size },
            7,
            "seven slots, one bucket"
        );

        let mut forced: Option<(usize, usize, usize)> = None;
        for i in 4..80u32 {
            let cap_before = unsafe { rh::hashtable_buckets(t.r) };
            assert_eq!(
                cap_before,
                unsafe { ht_test_buckets(t.c) },
                "buckets agree before insert {i} (seed {seed_byte:#x})"
            );
            let k = format!("g5-{i:04}").into_bytes();
            // SAFETY: tables/entries are live under the oracle lock.
            let r = unsafe { rh::hashtable_add(t.r, r_mk(&k)) };
            // SAFETY: same.
            let c = unsafe { ht_test_add(t.c, k.as_ptr(), k.len()) };
            assert!(r && !c.is_null());
            t.inc(&k);
            // SAFETY: same.
            let (r_used, r_after) =
                unsafe { (rh::hashtable_size(t.r), rh::hashtable_buckets(t.r)) };
            // SAFETY: same.
            let (c_used, c_after) = unsafe { (ht_test_size(t.c), ht_test_buckets(t.c)) };
            assert_eq!(
                (r_used, r_after),
                (c_used, c_after),
                "used/buckets after insert {i} (seed {seed_byte:#x})"
            );
            if r_after > cap_before && forced.is_none() {
                forced = Some((r_used, cap_before, r_after));
            }
            // Q10: the max chain must be equal after every insert.
            assert_eq!(
                unsafe { rh::hashtable_longest_bucket_chain(t.r) },
                unsafe { ht_test_longest_chain(t.c) } as usize,
                "max chain after insert {i} (seed {seed_byte:#x})"
            );
        }
        let (used, cap_before, cap_after) =
            forced.expect("a forced expansion above the HARD fill limit");
        assert_eq!(
            (used, cap_before),
            (36, 1),
            "the forced expansion is at 36 entries on a one-bucket capacity \
             (seed {seed_byte:#x})"
        );
        assert!(cap_after > cap_before, "the table grew");
        assert!(
            used * 100 > cap_before * 7 * 500,
            "the fill is above the 500% HARD (seed {seed_byte:#x})"
        );
        check_stats(&t, &format!("g5 forced expansion seed {seed_byte:#x}"));
    }
}
