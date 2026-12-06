//! Whole-chain clone view (ADR-0010 (c) step 1c).
//!
//! The registry, the marker byte, attach, touch, the whole-chain pump,
//! partials, retire, seal, abort, the item format and the thread-local
//! resize-policy holds. An entry >= 64 KiB travels as a partial in pieces of
//! at most 64 KiB per copy step; the pump keeps stepping until its deadline,
//! so no single copy step blocks longer than the budget (G10, M4).
//! Adopt/reclaim (1d) and steal (1e) are not here: a Replace or Delete target
//! at or after the partial cursor is copied, not stolen.
//!
//! Only the executor thread drives these tables, so the registry is
//! thread-local. The cold path (`MARKED`) is a process-wide map consulted
//! only when a marked table is released on a thread that does not own it.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeSet, HashMap, VecDeque};
use std::ffi::c_void;
use std::num::NonZeroU64;
use std::sync::{
    Arc, Condvar, Mutex, OnceLock,
    atomic::{AtomicU64, AtomicUsize, Ordering},
};
use std::thread::ThreadId;
use std::time::{Duration, Instant};

use alloc_acct::Category;

use super::{Bucket, ChainMut, Hashtable, HashtableType, num_buckets};
use crate::entry::{self, Entry};

// ---------------------------------------------------------------------------------------
// Run identity (C1)
// ---------------------------------------------------------------------------------------

/// One save sink. Owned by the snapshot run (step 2a); step-1b tests mint one
/// per attach cycle.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct RunId(u64);

static NEXT_RUN: AtomicUsize = AtomicUsize::new(1);

/// A fresh run identity.
pub fn next_run_id() -> RunId {
    RunId(NEXT_RUN.fetch_add(1, Ordering::Relaxed) as u64)
}

// ---------------------------------------------------------------------------------------
// Owner identity (MED-1, I14 half 2)
// ---------------------------------------------------------------------------------------

/// The store a clone belongs to (ADR-0010 (c) step 3-i, MED-1).
///
/// Every clone records the owner passed to [`attach_in`]. [`pump`] takes an
/// owner and touches only that owner's clones in **all four passes** (head
/// selection, pinned reclaim, pending flush and seal), so a pump driven by one
/// store's `&mut` cannot copy another store's attached table while that store
/// holds a live write handle.
#[derive(Clone, Copy, Eq, PartialEq, Hash, Debug)]
pub struct Owner(NonZeroU64);

static NEXT_OWNER: AtomicU64 = AtomicU64::new(2);

/// A fresh owner identity. Every `Db`/`KvStore` gets one; ids are never reused.
pub fn new_owner() -> Owner {
    Owner(
        NonZeroU64::new(NEXT_OWNER.fetch_add(1, Ordering::Relaxed))
            .expect("owner ids start at 2 and wrap only after 2^64 attaches"),
    )
}

/// Owner `1`, reserved for the legacy [`attach`] entry point used by the
/// encodings unit tests. Production must never attach with it: production
/// attaches through [`attach_in`] with the store's fresh owner. A CI grep
/// (`scripts/ci-1a-legacy-owner.sh`) pins every use.
pub const LEGACY_OWNER: Owner = Owner(NonZeroU64::new(1).unwrap());

// ---------------------------------------------------------------------------------------
// ADR-0010 (c) step 4b: per-save observability counters
// ---------------------------------------------------------------------------------------

/// Observability snapshot of one clone run (ADR-0010 (c) step 4b). Every value
/// is process-global and `Relaxed`; [`reset_snapshot_metrics`] clears them at
/// BGSAVE start, so production (one save at a time) reads a per-run view. A
/// second concurrent run on the same process would mix them, which the server
/// already refuses.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct SnapshotMetrics {
    /// Synchronous (command-path) L1 captures that took more than 2 ms.
    pub l1_stalls: u64,
    /// Longest command's synchronous-capture total, in microseconds.
    pub l1_stall_max_us: u64,
    /// Largest payload one command captured synchronously, in bytes.
    ///
    /// This is the **whole captured chain** of every `touch_slot` in the
    /// command, including the target entry's pre-image: an upper bound on the
    /// ADR's "non-target" payload, not that narrower quantity.
    pub l1_capture_max_bytes: u64,
    /// Largest number of entries one command captured synchronously, including
    /// targets (ADR-0010 (c) 4c-B, `snapshot_l1_capture_max_entries`). Per
    /// command, like the bytes counter; a resumed partial counts one entry.
    pub l1_capture_max_entries: u64,
    /// Total time spent inside every `pump` call in the run, in nanoseconds.
    /// Includes executor wait-loop pumps (they advance the same clones).
    pub pump_total_ns: u64,
    /// Event-loop-tick `pump` calls made while the owner had at least one open
    /// clone (the denominator for the ahead-gated share; fixed in 4b fix1b so
    /// the numerator and denominator count the same set).
    pub pump_calls: u64,
    /// Executor wait-loop `pump` calls (reported beside, excluded from
    /// `pump_calls`).
    pub pump_wait_calls: u64,
    /// Longest single head-clone copy step, in microseconds.
    pub copy_step_max_us: u64,
    /// Longest single `pump` call, in microseconds (tick and wait).
    pub pump_call_max_us: u64,
    /// Event-loop-tick head passes that ended because the CLONE_AHEAD gate was
    /// closed (same call set as `pump_calls`).
    pub pump_ahead_gated: u64,
    /// Peak run-wide charged clone bytes.
    pub clone_bytes_peak: usize,
    /// Peak run-wide pinned (adopted) clone bytes.
    pub clone_pin_bytes_peak: usize,
    /// Thread-build hard-expand kills observed since the run started.
    pub hard_expand_kills: u64,
    /// Fill percentage of the table at the last hard-expand kill (0 when no
    /// kill happened). L8 reports this with the kill.
    pub hard_expand_kill_fill_pct: u64,
    /// Clones of the run that received at least one capture (ADR-0010 (c)
    /// step 4e-2i, G4 `snapshot_clones_touched`). Per-run reset.
    pub clones_touched: u64,
    /// Whole entries copied into clone items during the run (ADR-0010 (c)
    /// step 4e-2i fix1b, G4 `snapshot_clone_entries_copied`). Incremented by
    /// every flushed item's entry count on each capture path; a multi-step
    /// partial entry counts once, when it completes; the adopt pin adds 0.
    /// Per-run reset; never decremented.
    pub clone_entries_copied: u64,
    /// Wall-microseconds of the `pump` call that set `copy_step_max_us`
    /// (ADR-0010 (c) 4c-B B5 `thread_preempt` latch).
    pub copy_step_max_pump_wall_us: u64,
    /// Thread-CPU microseconds of the call that set `copy_step_max_us`.
    pub copy_step_max_pump_cpu_us: u64,
    /// `ru_nvcsw` (voluntary switches) delta of that call.
    pub copy_step_max_pump_nvcsw: u64,
    /// `ru_nivcsw` (involuntary switches) delta of that call.
    pub copy_step_max_pump_nivcsw: u64,
    /// Max over calls whose `ru_nivcsw` delta was 0 of that call's largest
    /// copy step, in microseconds.
    pub copy_step_max_unpreempted_us: u64,
}

/// L1 captures longer than this are stall samples (ADR-0010 (c) §8 G2).
const L1_STALL_US: u64 = 2_000;

// ---------------------------------------------------------------------------------------
// ADR-0010 (c) 4c-B B5: the `thread_preempt` latch
// ---------------------------------------------------------------------------------------

/// The latched wall/CPU/switch deltas of the pump call that set
/// `copy_step_max_us` (ADR-0010 (c) 4c-B; gate-spec
/// `common.void.criteria.thread_preempt`). Non-Linux and Miri builds never
/// write them, so they read 0.
static SN_COPY_STEP_MAX_PUMP_WALL_US: AtomicU64 = AtomicU64::new(0);
static SN_COPY_STEP_MAX_PUMP_CPU_US: AtomicU64 = AtomicU64::new(0);
static SN_COPY_STEP_MAX_PUMP_NVCSW: AtomicU64 = AtomicU64::new(0);
static SN_COPY_STEP_MAX_PUMP_NIVCSW: AtomicU64 = AtomicU64::new(0);
/// Max of the largest copy step over calls with a zero involuntary-switch
/// delta (the "unpreempted" sample the rig reads; no threshold here).
static SN_COPY_STEP_MAX_UNPREEMPTED_US: AtomicU64 = AtomicU64::new(0);

/// Fold a pump call's largest step into the unpreempted maximum. Pure so it
/// can be unit-tested; a call that was involuntarily switched out
/// (`nivcsw_delta != 0`) contributes nothing (ADR-0010 (c) 4c-B B5).
/// The only non-test caller is the Linux preemption bracket, so keep it out of
/// other targets' library builds (otherwise `-D dead_code` fails on Windows).
#[cfg(any(test, all(target_os = "linux", not(miri), target_pointer_width = "64")))]
fn fold_unpreempted(prev: u64, call_max_us: u64, nivcsw_delta: u64) -> u64 {
    if nivcsw_delta == 0 {
        prev.max(call_max_us)
    } else {
        prev
    }
}

/// Hand-declared Linux FFI for the latch (ADR-0010 (c) 4c-B B5, FQ-7): the
/// `encodings` crate has no `libc` dependency, so the two syscall structs are
/// declared here and their layout is cross-checked against `libc` in the
/// keyspace tests.
#[cfg(all(target_os = "linux", not(miri), target_pointer_width = "64"))]
#[doc(hidden)]
pub mod preempt {
    #[repr(C)]
    #[derive(Clone, Copy, Default)]
    pub struct Timeval {
        pub tv_sec: i64,
        pub tv_usec: i64,
    }

    #[repr(C)]
    #[derive(Clone, Copy)]
    pub struct Rusage {
        pub ru_utime: Timeval,
        pub ru_stime: Timeval,
        /// `ru_nvcsw` is index [`N_VCSW`], `ru_nivcsw` is [`N_IVCSW`].
        pub longs: [i64; 14],
    }

    #[repr(C)]
    #[derive(Clone, Copy, Default)]
    pub struct Timespec {
        pub tv_sec: i64,
        pub tv_nsec: i64,
    }

    pub const RUSAGE_THREAD: i32 = 1;
    pub const CLOCK_THREAD_CPUTIME_ID: i32 = 3;
    /// `ru_nvcsw` index in [`Rusage::longs`].
    pub const N_VCSW: usize = 12;
    /// `ru_nivcsw` index in [`Rusage::longs`].
    pub const N_IVCSW: usize = 13;

    unsafe extern "C" {
        fn clock_gettime(clk_id: i32, tp: *mut Timespec) -> i32;
        fn getrusage(who: i32, usage: *mut Rusage) -> i32;
    }

    /// The calling thread's CPU time in nanoseconds (`CLOCK_THREAD_CPUTIME_ID`).
    /// `None` on any syscall failure (the caller then skips the latch/fold).
    pub fn thread_cpu_ns() -> Option<u64> {
        let mut ts = Timespec::default();
        // SAFETY: `ts` points at a writable `Timespec`; on success the kernel
        // fills it. On failure the value is ignored.
        let rc = unsafe { clock_gettime(CLOCK_THREAD_CPUTIME_ID, &mut ts) };
        if rc != 0 {
            return None;
        }
        Some(
            (ts.tv_sec as u64)
                .saturating_mul(1_000_000_000)
                .saturating_add(ts.tv_nsec as u64),
        )
    }

    /// The calling thread's `(ru_nvcsw, ru_nivcsw)`. `None` on any syscall
    /// failure (the caller then skips the latch/fold).
    pub fn thread_switch_counts() -> Option<(u64, u64)> {
        let mut ru = Rusage {
            ru_utime: Timeval::default(),
            ru_stime: Timeval::default(),
            longs: [0; 14],
        };
        // SAFETY: `ru` points at a writable `Rusage`; on success the kernel
        // fills it. On failure the counts are ignored.
        let rc = unsafe { getrusage(RUSAGE_THREAD, &mut ru) };
        if rc != 0 {
            return None;
        }
        Some((ru.longs[N_VCSW] as u64, ru.longs[N_IVCSW] as u64))
    }
}

#[cfg(all(target_os = "linux", not(miri), target_pointer_width = "64"))]
thread_local! {
    /// Largest copy step in the current pump call (µs).
    static CALL_STEP_MAX_US: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Whether the current pump call raised `SN_COPY_STEP_MAX_US`.
    static CALL_SET_MAX: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// The latch bracket around one `pump` call (ADR-0010 (c) 4c-B B5). Constructed
/// only when the owner has an open clone, so the no-save cost is zero.
#[cfg(all(target_os = "linux", not(miri), target_pointer_width = "64"))]
struct PreemptBracket {
    wall0: Instant,
    cpu0_ns: Option<u64>,
    switch0: Option<(u64, u64)>,
}

#[cfg(all(target_os = "linux", not(miri), target_pointer_width = "64"))]
impl PreemptBracket {
    fn start() -> Self {
        let _ = CALL_STEP_MAX_US.try_with(|c| c.set(0));
        let _ = CALL_SET_MAX.try_with(|c| c.set(false));
        PreemptBracket {
            wall0: Instant::now(),
            cpu0_ns: preempt::thread_cpu_ns(),
            switch0: preempt::thread_switch_counts(),
        }
    }

    fn finish(self) {
        // ADR-0010 (c) 4c-B fix round 1: on any syscall failure skip the latch
        // and the fold, so a failed read cannot fabricate a VOID (a zero CPU
        // delta would make `wall - cpu` look like off-CPU time).
        let (Some(cpu0), Some((nvcsw0, nivcsw0))) = (self.cpu0_ns, self.switch0) else {
            return;
        };
        let (Some(cpu1), Some((nvcsw1, nivcsw1))) =
            (preempt::thread_cpu_ns(), preempt::thread_switch_counts())
        else {
            return;
        };
        let wall_us = u64::try_from(self.wall0.elapsed().as_micros()).unwrap_or(u64::MAX);
        let cpu_us = cpu1.saturating_sub(cpu0) / 1_000;
        let d_nvcsw = nvcsw1.saturating_sub(nvcsw0);
        let d_nivcsw = nivcsw1.saturating_sub(nivcsw0);
        let call_max = CALL_STEP_MAX_US.with(|c| c.get());
        // Latch the four deltas of the call that set the run's copy-step max.
        if CALL_SET_MAX.with(|c| c.get()) {
            SN_COPY_STEP_MAX_PUMP_WALL_US.store(wall_us, Ordering::Relaxed);
            SN_COPY_STEP_MAX_PUMP_CPU_US.store(cpu_us, Ordering::Relaxed);
            SN_COPY_STEP_MAX_PUMP_NVCSW.store(d_nvcsw, Ordering::Relaxed);
            SN_COPY_STEP_MAX_PUMP_NIVCSW.store(d_nivcsw, Ordering::Relaxed);
        }
        // Fold the unpreempted maximum (pure fn: unit-tested).
        let prev = SN_COPY_STEP_MAX_UNPREEMPTED_US.load(Ordering::Relaxed);
        let folded = fold_unpreempted(prev, call_max, d_nivcsw);
        SN_COPY_STEP_MAX_UNPREEMPTED_US.store(folded, Ordering::Relaxed);
    }
}

static SN_L1_STALLS: AtomicU64 = AtomicU64::new(0);
static SN_L1_STALL_MAX_US: AtomicU64 = AtomicU64::new(0);
static SN_L1_CAPTURE_MAX_BYTES: AtomicU64 = AtomicU64::new(0);
static SN_L1_CAPTURE_MAX_ENTRIES: AtomicU64 = AtomicU64::new(0);
static SN_PUMP_TOTAL_NS: AtomicU64 = AtomicU64::new(0);
static SN_PUMP_CALLS: AtomicU64 = AtomicU64::new(0);
static SN_PUMP_WAIT_CALLS: AtomicU64 = AtomicU64::new(0);
static SN_COPY_STEP_MAX_US: AtomicU64 = AtomicU64::new(0);
static SN_PUMP_CALL_MAX_US: AtomicU64 = AtomicU64::new(0);
static SN_PUMP_AHEAD_GATED: AtomicU64 = AtomicU64::new(0);
static SN_CLONE_BYTES_PEAK: AtomicUsize = AtomicUsize::new(0);
static SN_CLONE_PIN_BYTES_PEAK: AtomicUsize = AtomicUsize::new(0);
static SN_HARD_EXPAND_KILLS: AtomicU64 = AtomicU64::new(0);
static SN_HARD_EXPAND_KILL_FILL_PCT: AtomicU64 = AtomicU64::new(0);
/// Clones of the run that received at least one capture (ADR-0010 (c) 4e-2i).
static SN_CLONES_TOUCHED: AtomicU64 = AtomicU64::new(0);
/// Whole entries copied into clone items during the run (ADR-0010 (c) 4e-2i
/// fix1b, G4 `snapshot_clone_entries_copied`). Every item pushed to an inbox
/// adds its `Item::count()`; per-run reset, never decremented.
static SN_CLONE_ENTRIES_COPIED: AtomicU64 = AtomicU64::new(0);
/// The accounted bytes of every table attached since the last
/// [`reset_snapshot_metrics`] (ADR-0010 (c) 4e-2i, G4
/// `snapshot_last_attached_bytes`). Published as a "last run" value by the
/// server after its attach burst, like [`attached_clone_count`].
static SN_ATTACHED_BYTES: AtomicUsize = AtomicUsize::new(0);
/// The bucket total (both tables of a rehashing table) of every table attached
/// since the last [`reset_snapshot_metrics`] (G4
/// `snapshot_last_attached_buckets`).
static SN_ATTACHED_BUCKETS: AtomicUsize = AtomicUsize::new(0);
/// The live entry count (both tables of a rehashing table) of every table
/// attached since the last [`reset_snapshot_metrics`] (G4
/// `snapshot_last_attached_entries`, ADR-0010 (c) 4e-2i fix1b). O(1) at attach.
static SN_ATTACHED_ENTRIES: AtomicUsize = AtomicUsize::new(0);
/// ADR-0010 (c) step 4e-2h / 4c-B B6: test-only artificial delay for the G10
/// negative proof. Bit 63 selects the busy-spin mode; bits 0-62 are the
/// microseconds. Zero in every production build; the server's non-default
/// `gate-negative-hooks` cargo feature can set it through the hidden
/// [`set_copy_step_sleep_us`] / [`set_copy_step_spin_us`] setters. `pump` reads
/// it once per call and at most one copy step (head or pinned reclaim) pays it.
static SN_COPY_STEP_DELAY: AtomicU64 = AtomicU64::new(0);

/// Bit 63 of [`SN_COPY_STEP_DELAY`]: 1 = busy spin, 0 = sleep (4c-B B6).
const COPY_STEP_SPIN_BIT: u64 = 1 << 63;
/// Bits 0-62 of [`SN_COPY_STEP_DELAY`]: the delay in microseconds.
const COPY_STEP_US_MASK: u64 = !COPY_STEP_SPIN_BIT;
/// Clones attached since the last [`reset_snapshot_metrics`]. This is the
/// O(1) count the server records after its attach burst (M4); it is not a
/// live open-clone count (an aborted attach still counts).
static SN_CLONES_ATTACHED: AtomicU64 = AtomicU64::new(0);

thread_local! {
    /// Nesting depth of the current top-level command (EXEC nests).
    static L1_CMD_DEPTH: Cell<usize> = const { Cell::new(0) };
    /// Payload bytes captured synchronously by the current command.
    static L1_CMD_BYTES: Cell<u64> = const { Cell::new(0) };
    /// Entries captured synchronously by the current command.
    static L1_CMD_ENTRIES: Cell<u64> = const { Cell::new(0) };
    /// Capture nanoseconds accumulated by the current command. The stall
    /// counters are per command (ADR §3.5), so the outermost end reads this.
    static L1_CMD_NS: Cell<u64> = const { Cell::new(0) };
    /// L1 capture nanoseconds in the current event-loop iteration.
    static ITER_L1_NS: Cell<u64> = const { Cell::new(0) };
    /// Pump nanoseconds in the current event-loop iteration.
    static ITER_PUMP_NS: Cell<u64> = const { Cell::new(0) };
    /// Test-only artificial delay added to a synchronous capture (µs).
    #[cfg(test)]
    static TEST_L1_STALL_US: Cell<u64> = const { Cell::new(0) };
}

/// Clear every per-run observability counter (BGSAVE start).
///
/// Also clears this thread's per-iteration accumulators, so a capture from a
/// previous run cannot leak into the new run's first iteration. Called on the
/// executor thread, which is the only thread that captures or pumps. The
/// current command's accumulators are deliberately NOT cleared: BGSAVE can
/// run inside MULTI/EXEC or Lua, and wiping the depth/bytes/time mid-command
/// would lose that command's captures.
pub fn reset_snapshot_metrics() {
    for counter in [
        &SN_L1_STALLS,
        &SN_L1_STALL_MAX_US,
        &SN_L1_CAPTURE_MAX_BYTES,
        &SN_L1_CAPTURE_MAX_ENTRIES,
        &SN_PUMP_TOTAL_NS,
        &SN_PUMP_CALLS,
        &SN_PUMP_WAIT_CALLS,
        &SN_COPY_STEP_MAX_US,
        &SN_PUMP_CALL_MAX_US,
        &SN_PUMP_AHEAD_GATED,
        &SN_HARD_EXPAND_KILLS,
        &SN_HARD_EXPAND_KILL_FILL_PCT,
        &SN_CLONES_TOUCHED,
        &SN_CLONE_ENTRIES_COPIED,
        &SN_CLONES_ATTACHED,
        &SN_COPY_STEP_MAX_PUMP_WALL_US,
        &SN_COPY_STEP_MAX_PUMP_CPU_US,
        &SN_COPY_STEP_MAX_PUMP_NVCSW,
        &SN_COPY_STEP_MAX_PUMP_NIVCSW,
        &SN_COPY_STEP_MAX_UNPREEMPTED_US,
    ] {
        counter.store(0, Ordering::Relaxed);
    }
    SN_CLONE_BYTES_PEAK.store(0, Ordering::Relaxed);
    SN_CLONE_PIN_BYTES_PEAK.store(0, Ordering::Relaxed);
    SN_ATTACHED_BYTES.store(0, Ordering::Relaxed);
    SN_ATTACHED_BUCKETS.store(0, Ordering::Relaxed);
    SN_ATTACHED_ENTRIES.store(0, Ordering::Relaxed);
    let _ = ITER_L1_NS.try_with(|n| n.set(0));
    let _ = ITER_PUMP_NS.try_with(|n| n.set(0));
}

/// ADR-0010 (c) step 4e-2h / 4c-B B6: install a test-only sleeping delay in
/// one copy step per `pump` call. `0` disables it (the production default).
/// Writable but clippy-banned outside the gate-negative config path (4e-2h
/// carry (a)): the cost is one relaxed load per pump call plus an
/// `Option::take` branch per copy step. Always compiled so the server can
/// reach it from its non-default `gate-negative-hooks` feature without adding
/// an encodings cargo-feature seam.
#[doc(hidden)]
pub fn set_copy_step_sleep_us(us: u64) {
    SN_COPY_STEP_DELAY.store(us & COPY_STEP_US_MASK, Ordering::Relaxed);
}

/// ADR-0010 (c) 4c-B B6: the busy-spin variant of
/// [`set_copy_step_sleep_us`]. Runs at the same point (inside `CopyStepTimer`,
/// consumed once per pump) and is tagged `executor-test-sleep`. Always
/// compiled; clippy-banned outside the gate-negative config path.
#[doc(hidden)]
pub fn set_copy_step_spin_us(us: u64) {
    SN_COPY_STEP_DELAY.store(
        (us & COPY_STEP_US_MASK) | COPY_STEP_SPIN_BIT,
        Ordering::Relaxed,
    );
}

/// Read the packed test delay once per pump call: `(spin, microseconds)`.
fn copy_step_delay() -> Option<(bool, u64)> {
    let raw = SN_COPY_STEP_DELAY.load(Ordering::Relaxed);
    let us = raw & COPY_STEP_US_MASK;
    (us != 0).then_some((raw & COPY_STEP_SPIN_BIT != 0, us))
}

/// Read the per-run observability counters (INFO).
pub fn snapshot_metrics() -> SnapshotMetrics {
    SnapshotMetrics {
        l1_stalls: SN_L1_STALLS.load(Ordering::Relaxed),
        l1_stall_max_us: SN_L1_STALL_MAX_US.load(Ordering::Relaxed),
        l1_capture_max_bytes: SN_L1_CAPTURE_MAX_BYTES.load(Ordering::Relaxed),
        l1_capture_max_entries: SN_L1_CAPTURE_MAX_ENTRIES.load(Ordering::Relaxed),
        pump_total_ns: SN_PUMP_TOTAL_NS.load(Ordering::Relaxed),
        pump_calls: SN_PUMP_CALLS.load(Ordering::Relaxed),
        pump_wait_calls: SN_PUMP_WAIT_CALLS.load(Ordering::Relaxed),
        copy_step_max_us: SN_COPY_STEP_MAX_US.load(Ordering::Relaxed),
        pump_call_max_us: SN_PUMP_CALL_MAX_US.load(Ordering::Relaxed),
        pump_ahead_gated: SN_PUMP_AHEAD_GATED.load(Ordering::Relaxed),
        clone_bytes_peak: SN_CLONE_BYTES_PEAK.load(Ordering::Relaxed),
        clone_pin_bytes_peak: SN_CLONE_PIN_BYTES_PEAK.load(Ordering::Relaxed),
        hard_expand_kills: SN_HARD_EXPAND_KILLS.load(Ordering::Relaxed),
        hard_expand_kill_fill_pct: SN_HARD_EXPAND_KILL_FILL_PCT.load(Ordering::Relaxed),
        clones_touched: SN_CLONES_TOUCHED.load(Ordering::Relaxed),
        clone_entries_copied: SN_CLONE_ENTRIES_COPIED.load(Ordering::Relaxed),
        copy_step_max_pump_wall_us: SN_COPY_STEP_MAX_PUMP_WALL_US.load(Ordering::Relaxed),
        copy_step_max_pump_cpu_us: SN_COPY_STEP_MAX_PUMP_CPU_US.load(Ordering::Relaxed),
        copy_step_max_pump_nvcsw: SN_COPY_STEP_MAX_PUMP_NVCSW.load(Ordering::Relaxed),
        copy_step_max_pump_nivcsw: SN_COPY_STEP_MAX_PUMP_NIVCSW.load(Ordering::Relaxed),
        copy_step_max_unpreempted_us: SN_COPY_STEP_MAX_UNPREEMPTED_US.load(Ordering::Relaxed),
    }
}

/// Begin one command's synchronous-capture accounting. Nested calls (EXEC
/// inner commands) keep the outer command's sum; only the outermost publishes.
pub fn l1_command_begin() {
    let _ = L1_CMD_DEPTH.try_with(|depth| {
        if depth.get() == 0 {
            let _ = L1_CMD_BYTES.try_with(|bytes| bytes.set(0));
            let _ = L1_CMD_ENTRIES.try_with(|entries| entries.set(0));
            let _ = L1_CMD_NS.try_with(|ns| ns.set(0));
        }
        depth.set(depth.get().saturating_add(1));
    });
}

/// End one command's synchronous-capture accounting; the outermost call
/// publishes the command's totals (ADR §3.5: the stall counters are per
/// command, not per chain).
pub fn l1_command_end() {
    let _ = L1_CMD_DEPTH.try_with(|depth| {
        let next = depth.get().saturating_sub(1);
        depth.set(next);
        if next != 0 {
            return;
        }
        let bytes = L1_CMD_BYTES.try_with(Cell::take).unwrap_or(0);
        let entries = L1_CMD_ENTRIES.try_with(Cell::take).unwrap_or(0);
        let ns = L1_CMD_NS.try_with(Cell::take).unwrap_or(0);
        let us = ns / 1_000;
        // fix2 M-B: only a command that actually captured pays the relaxed
        // atomic. A no-capture command leaves `ns == 0`, so its `us == 0`
        // fetch_max would be a pure no-op on every top-level command.
        if ns != 0 {
            SN_L1_STALL_MAX_US.fetch_max(us, Ordering::Relaxed);
        }
        if us > L1_STALL_US {
            SN_L1_STALLS.fetch_add(1, Ordering::Relaxed);
        }
        if bytes != 0 {
            SN_L1_CAPTURE_MAX_BYTES.fetch_max(bytes, Ordering::Relaxed);
        }
        if entries != 0 {
            SN_L1_CAPTURE_MAX_ENTRIES.fetch_max(entries, Ordering::Relaxed);
        }
    });
}

/// Drain this thread's (pump + L1 capture) nanoseconds for the current
/// event-loop iteration. `snapshot_tick` folds it into
/// `snapshot_iter_pump_capture_max_us` (ADR-0010 (c) step 4b; the 4c stacking
/// caveat).
pub fn take_iter_snapshot_activity_ns() -> u64 {
    let (l1, pump) = take_iter_snapshot_activity();
    l1.saturating_add(pump)
}

/// Drain this thread's per-iteration L1-capture and pump nanoseconds separately.
///
/// The server needs the pump portion on its own for the pump-exclusive
/// `T_last` (ADR-0010 (c) 4b fix1b), while the iteration maximum still uses the
/// sum.
pub fn take_iter_snapshot_activity() -> (u64, u64) {
    let l1 = ITER_L1_NS.try_with(Cell::take).unwrap_or(0);
    let pump = ITER_PUMP_NS.try_with(Cell::take).unwrap_or(0);
    (l1, pump)
}

/// Record one thread-build hard-expand kill (`abort_for_hard_expand`) and the
/// table's fill percentage at that moment. Counted once per kill event by the
/// caller (not once per Db).
pub fn note_hard_expand_kill(fill_pct: u64) {
    SN_HARD_EXPAND_KILLS.fetch_add(1, Ordering::Relaxed);
    SN_HARD_EXPAND_KILL_FILL_PCT.store(fill_pct, Ordering::Relaxed);
}

/// Clones attached since the last [`reset_snapshot_metrics`] (O(1)). The
/// server reads it after its attach burst instead of scanning the registry.
pub fn attached_clone_count() -> u64 {
    SN_CLONES_ATTACHED.load(Ordering::Relaxed)
}

/// Accounted bytes of every table attached since the last
/// [`reset_snapshot_metrics`] (ADR-0010 (c) 4e-2i, G4). Each table contributes
/// its [`Hashtable::view_snapshot_alloc_bytes`] value at the attach burst: the
/// same `hashtable_mem_usage + entries_bytes` accounting the adopt pin seeds in
/// `snapshot_clone_bytes` (vset excluded). The server copies it into
/// `snapshot_last_attached_bytes` after a successful burst, so a "last run"
/// field is never left half-written by a failed start.
pub fn attached_bytes_total() -> usize {
    SN_ATTACHED_BYTES.load(Ordering::Relaxed)
}

/// Bucket total of every table attached since the last
/// [`reset_snapshot_metrics`] (G4 `snapshot_last_attached_buckets`). Both live
/// tables of a rehashing table are counted in full. The server copies it into
/// `snapshot_last_attached_buckets` after a successful burst.
pub fn attached_buckets_total() -> usize {
    SN_ATTACHED_BUCKETS.load(Ordering::Relaxed)
}

/// Live entry count of every table attached since the last
/// [`reset_snapshot_metrics`] (G4 `snapshot_last_attached_entries`, ADR-0010 (c)
/// 4e-2i fix1b). Each table contributes its O(1) used-count at the attach burst
/// (both live tables of a rehashing table, each entry once). The server copies
/// it into `snapshot_last_attached_entries` after a successful burst, so a
/// failed start leaves the previous value.
pub fn attached_entries_total() -> usize {
    SN_ATTACHED_ENTRIES.load(Ordering::Relaxed)
}

/// Fold one synchronous capture into the L1 counters. Runs only inside
/// `touch_cold`, i.e. only while a table is marked (a save is active).
///
/// Inside a command the bytes and time accumulate in TLS and the outermost
/// `l1_command_end` publishes them per command. At depth 0 (active expire,
/// outside any command) there is no command to close, so each capture
/// publishes its own bytes and time immediately (ADR §3.5).
fn record_l1_capture(elapsed_ns: u64, bytes: u64, entries: u64) {
    let _ = ITER_L1_NS.try_with(|cell| cell.set(cell.get().saturating_add(elapsed_ns)));
    let depth = L1_CMD_DEPTH.try_with(|d| d.get()).unwrap_or(0);
    if depth == 0 {
        let us = elapsed_ns / 1_000;
        SN_L1_STALL_MAX_US.fetch_max(us, Ordering::Relaxed);
        if us > L1_STALL_US {
            SN_L1_STALLS.fetch_add(1, Ordering::Relaxed);
        }
        if bytes != 0 {
            SN_L1_CAPTURE_MAX_BYTES.fetch_max(bytes, Ordering::Relaxed);
        }
        if entries != 0 {
            SN_L1_CAPTURE_MAX_ENTRIES.fetch_max(entries, Ordering::Relaxed);
        }
        return;
    }
    let _ = L1_CMD_BYTES.try_with(|cell| cell.set(cell.get().saturating_add(bytes)));
    let _ = L1_CMD_ENTRIES.try_with(|cell| cell.set(cell.get().saturating_add(entries)));
    let _ = L1_CMD_NS.try_with(|cell| cell.set(cell.get().saturating_add(elapsed_ns)));
}

/// Fold one `pump` call into the pump counters; called only while a clone is
/// open, so there is no no-save cost.
///
/// `source` says whether the call came from the event-loop tick or an executor
/// wait loop. Only tick calls made with a clone already open feed
/// `snapshot_pump_calls` and (via the caller's gate) `snapshot_pump_ahead_gated`;
/// wait-loop calls feed `snapshot_pump_wait_calls`. `snapshot_pump_us`,
/// `snapshot_pump_call_max_us` and the per-iteration accumulator cover both
/// kinds, because a wait pump advances the same clones (ADR-0010 (c) 4b fix1b).
fn record_pump_call(elapsed: Duration, source: PumpSource, count_tick: bool) {
    let ns = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX);
    SN_PUMP_TOTAL_NS.fetch_add(ns, Ordering::Relaxed);
    match source {
        PumpSource::Tick if count_tick => {
            SN_PUMP_CALLS.fetch_add(1, Ordering::Relaxed);
        }
        PumpSource::Tick => {}
        PumpSource::Wait => {
            SN_PUMP_WAIT_CALLS.fetch_add(1, Ordering::Relaxed);
        }
    }
    SN_PUMP_CALL_MAX_US.fetch_max(ns / 1_000, Ordering::Relaxed);
    let _ = ITER_PUMP_NS.try_with(|cell| cell.set(cell.get().saturating_add(ns)));
}

/// Record one copy step's duration; called only from the pump path.
fn record_copy_step(elapsed: Duration) {
    let us = u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX);
    let prev = SN_COPY_STEP_MAX_US.fetch_max(us, Ordering::Relaxed);
    // ADR-0010 (c) 4c-B B5: the call that raises the run max is the one whose
    // wall/CPU/switch deltas the latch records. This is production code in
    // `record_copy_step`, not a `cfg(test)` hook in `CopyStepTimer` (F7).
    #[cfg(all(target_os = "linux", not(miri), target_pointer_width = "64"))]
    {
        if us > prev {
            let _ = CALL_SET_MAX.try_with(|c| c.set(true));
        }
        let _ = CALL_STEP_MAX_US.try_with(|c| c.set(c.get().max(us)));
    }
    #[cfg(not(all(target_os = "linux", not(miri), target_pointer_width = "64")))]
    let _ = prev;
}

/// A run owns its charged-bytes and pin counters (FU-1C-RUNBYTES, A6).
///
/// Production attaches through [`attach_in`] with one `Run` per save, so the
/// counters are never re-created for a run id: `bytes` counts every clone
/// allocation and `pin` counts the adopted (pinned) share of it, so
/// `bytes - pin` is the unwritten clone total back-pressure uses (§2.5).
/// `Run` is `Send + Sync`; the executor owns it in production, but the
/// counters are shared with the inbox and bio charges.
pub struct Run {
    id: RunId,
    bytes: Arc<AtomicUsize>,
    pin: Arc<AtomicUsize>,
}

impl Run {
    /// The run identity used by [`abort_run`] and friends.
    pub fn id(&self) -> RunId {
        self.id
    }

    /// Run-wide charged clone bytes (all clones, pin included).
    pub fn bytes(&self) -> usize {
        self.bytes.load(Ordering::Relaxed)
    }

    /// Run-wide charged pin bytes (the adopted tables' share of `bytes`).
    pub fn pin(&self) -> usize {
        self.pin.load(Ordering::Relaxed)
    }

    /// Unwritten clone bytes: `bytes - pin` (A6, §2.5 back-pressure).
    ///
    /// The two counters are read separately with `Relaxed` ordering, so this
    /// can observe a transient where one has moved and the other has not. It
    /// is benign: the result only feeds back-pressure and the subtraction
    /// saturates, so it can never underflow or affect correctness.
    pub fn unwritten(&self) -> usize {
        self.bytes().saturating_sub(self.pin())
    }

    /// A clone of this run's counters that outlives the `Run` itself. Tests
    /// keep it after the server has taken (and dropped) the run, so the final
    /// charge balance can be asserted rather than read through a `None` slot.
    pub fn counters(&self) -> RunCounters {
        RunCounters {
            bytes: Arc::clone(&self.bytes),
            pin: Some(Arc::clone(&self.pin)),
        }
    }
}

/// The run-wide counters of one clone run, cloned out of a [`CloneInbox`].
///
/// A writer sink that needs the run's unwritten total keeps these instead of
/// an `Arc<CloneInbox>`: holding an inbox across a writer failure would pin
/// the items queued after the writer stopped, stranding their charges until
/// the sink dropped. The counters are the only part the sink needs.
#[derive(Clone)]
pub struct RunCounters {
    bytes: Arc<AtomicUsize>,
    pin: Option<Arc<AtomicUsize>>,
}

impl RunCounters {
    /// Run-wide charged clone bytes.
    pub fn bytes(&self) -> usize {
        self.bytes.load(Ordering::Relaxed)
    }

    /// Run-wide pinned clone bytes (`0` on the legacy no-pin attach path).
    pub fn pin(&self) -> usize {
        self.pin.as_ref().map_or(0, |p| p.load(Ordering::Relaxed))
    }

    /// Run-wide **unwritten** clone bytes (`bytes - pin`, A6). As
    /// [`Run::unwritten`], it reads two `Relaxed` counters non-atomically;
    /// the result is saturating and only drives back-pressure.
    pub fn unwritten(&self) -> usize {
        self.bytes().saturating_sub(self.pin())
    }
}

/// A fresh run with its own counters.
pub fn new_run() -> Run {
    Run {
        id: next_run_id(),
        bytes: Arc::new(AtomicUsize::new(0)),
        pin: Arc::new(AtomicUsize::new(0)),
    }
}

/// Per-run charged-bytes counter (M1, §2.1): every clone of a run shares one
/// `Arc<AtomicUsize>`, so `run_bytes()` and INFO `snapshot_clone_bytes` see
/// the whole run, not one clone. Step-1b tests usually mint one run per
/// attach; entries are dropped when a run's last clone leaves the registry
/// (the counter itself stays alive in the inboxes/charges until discharge).
static RUN_BYTES: std::sync::LazyLock<Mutex<HashMap<u64, Arc<AtomicUsize>>>> =
    std::sync::LazyLock::new(|| Mutex::new(HashMap::new()));

/// The shared counter for `run` (created on first attach of the run).
fn run_bytes_for(run: RunId) -> Arc<AtomicUsize> {
    RUN_BYTES
        .lock()
        .unwrap()
        .entry(run.0)
        .or_insert_with(|| Arc::new(AtomicUsize::new(0)))
        .clone()
}

/// Drop the map entry once no open clone of `run` remains. Callers must hold
/// no `RUN_BYTES` lock (only the registry borrow).
///
/// 4c fix round 1: O(1) via `open_by_run`, never a `by_table` scan. The old
/// `by_table.values().any(..)` walked every open clone on each seal (~100 µs at
/// 16 000 clones) and violated `cells.G10.pump_tail` ("never O(open)").
fn run_release_if_drained(reg: &Registry, run: RunId) {
    // One expression for both builds (4c fix3 F4): the shipped branch is the
    // tested one. The callback records one O(1) registry lookup per call; the
    // guard against a reintroduced O(open) `by_table` scan is the release-check
    // timing assertion in `pump_tail_release_acceptance` (N = 16 000 vs N = 16).
    #[cfg(test)]
    let started = Instant::now();
    let still_open = reg.open_by_run.contains_key(&run);
    #[cfg(test)]
    {
        tests::test_run_release_scans_add(1);
        tests::test_release_ns_add(u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX));
    }
    if !still_open {
        RUN_BYTES
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&run.0);
    }
}

/// Whether `run` still has a map entry (N3 test hook: seal, abort and
/// thread-teardown must remove it once the run's last clone leaves).
#[cfg(test)]
pub(crate) fn test_run_bytes_contains(run: RunId) -> bool {
    RUN_BYTES.lock().unwrap().contains_key(&run.0)
}

// ---------------------------------------------------------------------------------------
// Clone bytes and Charge (N5, N16, N17)
// ---------------------------------------------------------------------------------------

/// Every clone allocation is wrapped in a `Charge`: on drop it discharges
/// `Category::SnapshotBuffer` and decrements the run's `clone_bytes`. Public
/// because it rides on the public `Item`; only the view mints it.
pub struct Charge {
    bytes: usize,
    run: Arc<AtomicUsize>,
    /// The run's pin counter, set only on a pin `Charge` (A6): a pinned
    /// table's bytes still count in `bytes`, and shrink/drop charge them out
    /// of `pin` too, so `bytes - pin` stays the unwritten total.
    pin: Option<Arc<AtomicUsize>>,
}

impl Charge {
    fn new(bytes: usize, run: &Arc<AtomicUsize>) -> Charge {
        alloc_acct::charge(Category::SnapshotBuffer, bytes);
        let after = run
            .fetch_add(bytes, Ordering::Relaxed)
            .saturating_add(bytes);
        // ADR-0010 (c) 4b: the run-wide charged-bytes peak. Save-only path.
        // The `fetch_add` return plus `bytes` is this clone's post-add value,
        // so no second load is needed.
        SN_CLONE_BYTES_PEAK.fetch_max(after, Ordering::Relaxed);
        Charge {
            bytes,
            run: Arc::clone(run),
            pin: None,
        }
    }

    /// The pin `Charge` (A6): charges `bytes` and `pin` together.
    fn new_pin(bytes: usize, run: &Arc<AtomicUsize>, pin: Option<&Arc<AtomicUsize>>) -> Charge {
        alloc_acct::charge(Category::SnapshotBuffer, bytes);
        let after = run
            .fetch_add(bytes, Ordering::Relaxed)
            .saturating_add(bytes);
        SN_CLONE_BYTES_PEAK.fetch_max(after, Ordering::Relaxed);
        let pin = pin.map(|p| {
            let after_pin = p.fetch_add(bytes, Ordering::Relaxed).saturating_add(bytes);
            // ADR-0010 (c) 4b: the run-wide pinned-bytes peak.
            SN_CLONE_PIN_BYTES_PEAK.fetch_max(after_pin, Ordering::Relaxed);
            Arc::clone(p)
        });
        Charge {
            bytes,
            run: Arc::clone(run),
            pin,
        }
    }

    /// Build a standalone `Charge` for a direct bio-job test (step 1d R1).
    ///
    /// # Safety
    ///
    /// The returned `Charge` may only be placed in a bio job whose pointers
    /// (or table) the caller exclusively owns and which is safe to free with
    /// that job's free function: the bio worker frees them. In particular, do
    /// not use it to build an `EntriesFree` / `TableFree` payload with
    /// pointers the caller does not own.
    ///
    /// Production code is banned from it by `clippy.toml`; only the keyspace
    /// lazyfree worker tests use it.
    #[doc(hidden)]
    pub unsafe fn __for_job_test(bytes: usize, run: &Arc<AtomicUsize>) -> Charge {
        Charge::new(bytes, run)
    }

    pub(crate) fn bytes(&self) -> usize {
        self.bytes
    }

    /// Step 1d: hand back `bytes` of this charge as their allocation is freed
    /// (saturating, so a missing vtable counter can never underflow). The
    /// remainder is still discharged by `Drop`.
    pub(crate) fn shrink(&mut self, bytes: usize) {
        let take = bytes.min(self.bytes);
        if take == 0 {
            return;
        }
        self.bytes -= take;
        alloc_acct::discharge(Category::SnapshotBuffer, take);
        self.run.fetch_sub(take, Ordering::Relaxed);
        if let Some(pin) = &self.pin {
            pin.fetch_sub(take, Ordering::Relaxed);
        }
    }
}

impl Drop for Charge {
    fn drop(&mut self) {
        alloc_acct::discharge(Category::SnapshotBuffer, self.bytes);
        self.run.fetch_sub(self.bytes, Ordering::Relaxed);
        if let Some(pin) = &self.pin {
            pin.fetch_sub(self.bytes, Ordering::Relaxed);
        }
    }
}

// ---------------------------------------------------------------------------------------
// Bio free handoff (step 1d, H3)
// ---------------------------------------------------------------------------------------
//
// Frees leave the executor: a reclaimed entry (or batch of small entries) and
// the remaining table at seal/abort are handed to the bio thread. This crate
// cannot name `keyspace::lazyfree`, so keyspace installs the two submit hooks
// at startup. The hooks are PROCESS-GLOBAL (atomic fn pointers, M2): every
// owner thread that adopts routes its frees through them, even a thread that
// never ran `ensure_started` itself. A thread-local hook would silently free
// entry bytes or a table inline on the executor (H3/G10).

/// A batch of detached entries whose destructor must run off the executor.
/// The pointers are exclusively owned: the reclaim walk unlinked them and
/// nothing can reach them again (§2.4 H3).
///
/// L1: no `unsafe impl Send`. The only cross-thread carrier is keyspace's
/// `Job`, which already has the sole `unsafe impl Send` (I4); moving this
/// value into a `Job` on the same thread does not require `Self: Send`.
pub struct EntriesFree {
    // L-c: fields are private. Keyspace moves them through `into_parts` and
    // the test constructor `new`, so safe code cannot assemble a payload
    // around a forged `Charge` (the only unsafe part is the ownership
    // contract, documented on both methods).
    ptrs: Vec<*mut c_void>,
    free: fn(*mut c_void),
    charge: Charge,
}

impl EntriesFree {
    /// Build a bio payload from exclusively owned pointers.
    ///
    /// # Safety
    /// Every pointer in `ptrs` is exclusively owned by the returned job and
    /// may be freed exactly once with `free`; nothing else can reach them.
    pub unsafe fn new(ptrs: Vec<*mut c_void>, free: fn(*mut c_void), charge: Charge) -> Self {
        EntriesFree { ptrs, free, charge }
    }

    /// Split the payload into its exclusive parts for the keyspace job.
    ///
    /// # Safety
    /// The caller takes exclusive ownership of `ptrs` and must free each
    /// exactly once with the returned destructor.
    pub unsafe fn into_parts(self) -> (Vec<*mut c_void>, fn(*mut c_void), Charge) {
        let EntriesFree { ptrs, free, charge } = self;
        (ptrs, free, charge)
    }

    /// Free the payload on the calling thread (the post-shutdown L-e path).
    ///
    /// # Safety
    /// Same exclusive-ownership contract as the payload itself: no other
    /// thread will free these pointers.
    pub unsafe fn free_inline(self) {
        // SAFETY: by the contract.
        unsafe { free_entries_inline(self) };
    }
}

/// A wholly drained (or aborted) pinned table plus its remaining pin charge,
/// handed to bio for the final release.
///
/// L1: no `unsafe impl Send`, same reason as [`EntriesFree`]; the table is
/// exclusively owned by the pinned clone that handed it over (§5.1).
pub struct TableFree {
    table: *mut Hashtable,
    free: unsafe fn(*mut Hashtable),
    charge: Charge,
}

impl TableFree {
    /// Build a table bio payload from an exclusively owned, unmarked table.
    ///
    /// # Safety
    /// `table` is unmarked, exclusively owned by the returned job, and may be
    /// freed exactly once with `free`.
    pub unsafe fn new(
        table: *mut Hashtable,
        free: unsafe fn(*mut Hashtable),
        charge: Charge,
    ) -> Self {
        TableFree {
            table,
            free,
            charge,
        }
    }

    /// Split the payload into its exclusive parts for the keyspace job.
    ///
    /// # Safety
    /// The caller becomes the sole owner of the table and must free it once.
    pub unsafe fn into_parts(self) -> (*mut Hashtable, unsafe fn(*mut Hashtable), Charge) {
        let TableFree {
            table,
            free,
            charge,
        } = self;
        (table, free, charge)
    }

    /// Free the payload on the calling thread (the post-shutdown L-e path).
    ///
    /// # Safety
    /// Same exclusive-ownership contract as the payload itself: no other
    /// thread will free this table.
    pub unsafe fn free_inline(self) {
        // SAFETY: by the contract.
        unsafe { free_table_inline(self) };
    }
}

#[derive(Clone, Copy)]
pub(crate) struct BioHooks {
    pub entries: Option<fn(EntriesFree)>,
    pub table: Option<fn(TableFree)>,
}

/// Process-global submit hooks (M2), set once by
/// `lazyfree::ensure_started` (through `install_view_bio_hooks`). They are
/// process-global, not thread-local: every owner thread that adopts routes its
/// frees through them, even a thread that never ran `ensure_started` itself. A
/// thread-local hook would silently free entry bytes or a table inline on the
/// executor (H3/G10). `OnceLock` keeps function-pointer provenance (an
/// `AtomicUsize` cast is UB under strict provenance/Miri).
static BIO_HOOKS: OnceLock<BioHooks> = OnceLock::new();

/// A second, different `set_bio_free_hooks` install was attempted. The first
/// install wins (the hooks are process-global and must not be swapped under
/// live users), but the caller must see the wiring bug instead of silently
/// shadowing the first set. Returned in release builds too.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BioHooksConflict {
    /// The hooks that won (the first install).
    pub installed: BioHooksInstalled,
    /// The hooks the second caller tried to install.
    pub attempted: BioHooksInstalled,
}

/// Install the process-global bio submit hooks. Keyspace calls this at
/// startup (via `ensure_started`); production installs exactly once per
/// process and caches the result, because function pointers have no
/// guaranteed unique identity. Tests override it per thread (see
/// `TEST_BIO_OVERRIDE`).
///
/// Returns `Ok(())` when this call installed the hooks. Returns
/// `Err(BioHooksConflict)` when any set was already installed: the first set
/// stays in force, and the caller must treat the error as a wiring bug (in
/// release as well as debug). `None, None` is a no-op and returns `Ok(())`.
///
/// # Safety
/// The hooks must only submit payloads whose pointers/tables the job
/// exclusively owns, and must route them to a freer that may run
/// concurrently with the executor (the bio thread). A wrong hook is a
/// cross-thread double free or use-after-free.
pub unsafe fn set_bio_free_hooks(
    entries: Option<fn(EntriesFree)>,
    table: Option<fn(TableFree)>,
) -> Result<(), BioHooksConflict> {
    // `None, None` is "no install", not a hook set that would shadow the
    // never-started inline fallback. Otherwise the first real install wins.
    if entries.is_none() && table.is_none() {
        return Ok(());
    }
    let wanted = BioHooks { entries, table };
    if let Err(rejected) = BIO_HOOKS.set(wanted) {
        // `OnceLock::set` returns the REJECTED value, not the winner. Read the
        // winner explicitly. Any second real install is an error: function
        // pointers have no guaranteed unique identity (`fn_addr_eq` included),
        // so keyspace installs once per process and caches the result rather
        // than re-comparing the hooks on every submit.
        let installed = BIO_HOOKS.get().copied().unwrap_or(rejected);
        return Err(BioHooksConflict {
            installed: (installed.entries, installed.table),
            attempted: (entries, table),
        });
    }
    Ok(())
}

// Test-only per-thread override, so the in-crate tests stay isolated from
// each other while production uses the process-global hooks. `None` means
// "fall through to the process-global hooks"; `Some(BioHooks { entries:
// None, table: None })` forces the inline fallback (the default on a test
// thread, so an unrelated test's global install cannot capture its jobs).
#[cfg(test)]
thread_local! {
    static TEST_BIO_OVERRIDE: Cell<Option<BioHooks>> = const {
        Cell::new(Some(BioHooks { entries: None, table: None }))
    };
}

#[cfg(test)]
pub(crate) fn set_test_bio_hooks(entries: Option<fn(EntriesFree)>, table: Option<fn(TableFree)>) {
    TEST_BIO_OVERRIDE.with(|h| h.set(Some(BioHooks { entries, table })));
}

#[cfg(test)]
pub(crate) fn clear_test_bio_override() {
    TEST_BIO_OVERRIDE.with(|h| h.set(None));
}

fn submit_entries(job: EntriesFree) {
    #[cfg(test)]
    if let Ok(Some(hooks)) = TEST_BIO_OVERRIDE.try_with(|c| c.get()) {
        return match hooks.entries {
            Some(f) => f(job),
            // SAFETY: the job exclusively owns its pointers.
            None => unsafe { free_entries_inline(job) },
        };
    }
    match BIO_HOOKS.get().and_then(|h| h.entries) {
        Some(f) => f(job),
        None => {
            // No entries hook: either nothing was ever installed (unit tests,
            // embedded use) or an embedder installed a half-set. In keyspace
            // the post-shutdown case never reaches here: its installed hook
            // frees inline itself (1d-ii L-e), and it always installs both
            // arms. So the assert only flags a genuinely half-installed set.
            debug_assert!(
                BIO_HOOKS.get().is_none(),
                "inline entries free: no entries hook (never-started or half-installed hook set)"
            );
            // SAFETY: the job exclusively owns its pointers (constructor contract).
            unsafe { free_entries_inline(job) };
        }
    }
}

fn submit_table(job: TableFree) {
    #[cfg(test)]
    if let Ok(Some(hooks)) = TEST_BIO_OVERRIDE.try_with(|c| c.get()) {
        return match hooks.table {
            Some(f) => f(job),
            // SAFETY: the job exclusively owns its table.
            None => unsafe { free_table_inline(job) },
        };
    }
    match BIO_HOOKS.get().and_then(|h| h.table) {
        Some(f) => f(job),
        None => {
            // As in `submit_entries`: keyspace's hook handles the post-shutdown
            // case inline (L-e); this is the never-installed/half-set fallback.
            debug_assert!(
                BIO_HOOKS.get().is_none(),
                "inline table free: no table hook (never-started or half-installed hook set)"
            );
            // SAFETY: the job exclusively owns the table (constructor contract).
            unsafe { free_table_inline(job) };
        }
    }
}

/// Process-global submit hook for items taken out of an aborted clone inbox
/// (2a-iii L-a). Keyspace installs it next to the two free hooks; without it
/// the items are dropped inline (never-started or embedded use).
static CLONE_ITEMS_HOOK: OnceLock<fn(Vec<Item>)> = OnceLock::new();

/// Install the clone-items submit hook (2a-iii L-a). Returns false when a
/// different hook already won (the caller reports it as a wiring bug). `None`
/// is a no-op and returns true.
pub unsafe fn set_clone_items_hook(hook: Option<fn(Vec<Item>)>) -> bool {
    let Some(hook) = hook else {
        return true;
    };
    CLONE_ITEMS_HOOK.set(hook).is_ok()
}

fn submit_clone_items(items: Vec<Item>) {
    if items.is_empty() {
        return;
    }
    match CLONE_ITEMS_HOOK.get().copied() {
        Some(submit) => submit(items),
        None => drop(items),
    }
}

/// A job collected under the registry borrow and submitted after it is
/// dropped (the μ6/borrow rule).
pub(crate) enum BioJob {
    Entries(EntriesFree),
    Table(TableFree),
}

fn submit_job(job: BioJob) {
    match job {
        BioJob::Entries(j) => submit_entries(j),
        BioJob::Table(j) => submit_table(j),
    }
}

/// Inline fallback (no bio hook, or a TLS teardown after shutdown).
///
/// # Safety
/// `job` exclusively owns the entries.
pub(crate) unsafe fn free_entries_inline(job: EntriesFree) {
    let EntriesFree { ptrs, free, charge } = job;
    // SAFETY: each pointer was unlinked from a live table and is owned here.
    for p in ptrs {
        free(p);
    }
    drop(charge);
}

/// Inline fallback for a pinned table remainder.
///
/// # Safety
/// `job` exclusively owns the table.
pub(crate) unsafe fn free_table_inline(job: TableFree) {
    let TableFree {
        table,
        free,
        charge,
    } = job;
    // SAFETY: the table is exclusively owned here and already unmarked.
    unsafe { free(table) };
    drop(charge);
}

// ---------------------------------------------------------------------------------------
// Inbox and items (§2.1, §2.6)
// ---------------------------------------------------------------------------------------

/// Bytes threshold at which a `touch` seals `pending` into an item (M3). The
/// append loops (`touch_slot`, `copy_slot_at`, `continue_after`) also flush at
/// this threshold (FQ-2(a)), so at every instant `pending.len()` is
/// `< PENDING_ITEM_MAX + PARTIAL_MIN_LEN`: before an append it is below the
/// threshold, the appended entry is below `PARTIAL_MIN_LEN`, and everything
/// else is a partial or its own item. A pump flushes the `pending` of every
/// clone touched, stepped, retired or adopted since the owner's last pump
/// (M6's meaning; 4c, Fable 2026-11-27), not every open clone.
pub(crate) const PENDING_ITEM_MAX: usize = 64 * 1024;

/// Inbox size at which the pump stops copying the head clone (CLONE_AHEAD).
const CLONE_AHEAD: usize = 1024 * 1024;

/// Entries with an item length at or above this start a partial (§2.4): they
/// are copied in pieces instead of whole, so no single step blocks longer
/// than the budget (G10).
pub(crate) const PARTIAL_MIN_LEN: usize = 64 * 1024;

/// Max bytes copied from one entry per copy step (§2.4, §6.3 liveness). A
/// 16 MB field therefore advances at most this far per copy step; the pump
/// keeps taking steps until its deadline (M4), so it may advance a partial
/// by more than this per pump. Miri uses 16 KiB (C2) so the 64-72 KiB Miri
/// values span several steps and reach `Advanced` and an off > 0 resume.
pub(crate) const PARTIAL_STEP_MAX: usize = if cfg!(miri) { 16 * 1024 } else { 64 * 1024 };

/// 4c-B: natively a whole entry < 64 KiB fits in one step (`PARTIAL_STEP_MAX = 64
/// KiB`); under Miri the step is 16 KiB so the 64-72 KiB values span several
/// steps. This assertion pins the native guarantee.
const _: () = assert!(cfg!(miri) || PARTIAL_STEP_MAX + 1 >= PARTIAL_MIN_LEN);

/// 4c-B B2 / FQ-6: the per-step byte bound asserted by the tests. Natively
/// every copy step copies at most `PARTIAL_STEP_MAX` (64 KiB). Under Miri the
/// step is 16 KiB but a first entry of 16-64 KiB is copied whole when
/// `copied == 0`, so the bound is `max(PARTIAL_STEP_MAX, PARTIAL_MIN_LEN - 1)`
/// = 65 535 bytes; both are ≤ 64 KiB, so the ADR sentence "every copy step
/// copies ≤ 64 KiB" holds in both builds.
#[cfg(test)]
pub(crate) const STEP_BYTES_BOUND: usize = if PARTIAL_STEP_MAX > PARTIAL_MIN_LEN - 1 {
    PARTIAL_STEP_MAX
} else {
    PARTIAL_MIN_LEN - 1
};

/// The frozen record head, captured at attach.
#[derive(Clone, Copy, Debug)]
pub struct CloneHead {
    /// Hash (`HASH`) vs set (`SET`) item encoding.
    pub type_byte: u8,
    /// Entry count at attach (the writer's count check, step 2a).
    pub len: usize,
    /// Whether hash items carry the trailing expiry.
    pub with_expiry: bool,
}

/// The clone record: whole items, in no guaranteed order.
///
/// The payload layout is private (diffcheck-fix2-1d-i): keyspace moves items
/// through the accessors below and cannot forge a `Charge` around it.
pub struct Item(ItemInner);

enum ItemInner {
    /// A concatenation of whole self-delimiting items, with their count.
    Bytes { data: Vec<u8>, n: u32, _c: Charge },
}

impl Item {
    /// Build a `Bytes` item (view-internal; the keyspace never constructs one).
    fn bytes(data: Vec<u8>, n: u32, charge: Charge) -> Item {
        Item(ItemInner::Bytes {
            data,
            n,
            _c: charge,
        })
    }

    /// Byte length of the payload.
    pub fn len(&self) -> usize {
        self.data().len()
    }

    /// Whether the payload is empty.
    pub fn is_empty(&self) -> bool {
        self.data().is_empty()
    }

    /// The encoded payload.
    pub fn data(&self) -> &[u8] {
        match &self.0 {
            ItemInner::Bytes { data, .. } => data,
        }
    }

    /// Item count of the payload.
    pub fn count(&self) -> u32 {
        match &self.0 {
            ItemInner::Bytes { n, .. } => *n,
        }
    }

    /// Charged bytes backing the payload.
    pub fn charge_bytes(&self) -> usize {
        match &self.0 {
            ItemInner::Bytes { _c, .. } => _c.bytes(),
        }
    }
}

struct InboxState {
    items: VecDeque<Item>,
    /// `CLONE_AHEAD` unwritten bytes, for the pump's head-clone check.
    bytes: usize,
    sealed: bool,
    aborted: bool,
    /// Why the inbox was aborted (R2-a): the writer surfaces it, e.g.
    /// "retire with partial". Set by `abort_with`.
    reason: Option<&'static str>,
}

/// The result of [`CloneInbox::pop_wait`].
pub enum Pop {
    /// One whole item.
    Item(Item),
    /// The timeout expired with nothing queued (a transient state).
    Empty,
    /// The clone sealed and every item was drained.
    Sealed,
    /// The clone was aborted; the writer reports this reason.
    Aborted(&'static str),
}

/// The executor-to-writer handoff (Send + Sync). The writer side lands in
/// step 2a; step-1b tests drain it directly.
pub struct CloneInbox {
    head: CloneHead,
    state: Mutex<InboxState>,
    wake: Condvar,
    clone_bytes: Arc<AtomicUsize>,
    /// The run's pin counter for a `Run`-attached clone (`None` on the legacy
    /// `attach(RunId)` path). With `clone_bytes` it gives the sink the run's
    /// **unwritten** total for back-pressure (A6): pins do not back-pressure.
    pin_bytes: Option<Arc<AtomicUsize>>,
}

impl CloneInbox {
    fn new(
        head: CloneHead,
        clone_bytes: &Arc<AtomicUsize>,
        pin_bytes: Option<Arc<AtomicUsize>>,
    ) -> CloneInbox {
        CloneInbox {
            head,
            state: Mutex::new(InboxState {
                items: VecDeque::new(),
                bytes: 0,
                sealed: false,
                aborted: false,
                reason: None,
            }),
            wake: Condvar::new(),
            clone_bytes: Arc::clone(clone_bytes),
            pin_bytes,
        }
    }

    /// The frozen head.
    pub fn head(&self) -> CloneHead {
        self.head
    }

    fn push(&self, item: Item) {
        // ADR-0010 (c) 4e-2i fix1b, G4 `snapshot_clone_entries_copied`: every
        // item entering an inbox is whole entries copied from the attached
        // table. This one funnel covers the touch, pump-copy and reclaim-copy
        // paths; a completed partial arrives as one item with `n == 1`; the
        // adopt pin pushes nothing and so adds 0.
        SN_CLONE_ENTRIES_COPIED.fetch_add(u64::from(item.count()), Ordering::Relaxed);
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.bytes += item.len();
        st.items.push_back(item);
        self.wake.notify_one();
    }

    /// Non-blocking drain for step-1b tests (the blocking wait is step 2a).
    pub fn pop(&self) -> Option<Item> {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let item = st.items.pop_front()?;
        st.bytes -= item.len();
        Some(item)
    }

    /// Block for at most `timeout` for an item (§2.6 N6). Abort wins over a
    /// queued item so a dead record never writes more bytes.
    ///
    /// L-4: deadline-based, so a spurious wakeup re-waits only the remaining
    /// time and the whole call never exceeds `timeout` (invariant #6: each
    /// `pop_wait` ≤ 10 ms).
    pub fn pop_wait(&self, timeout: Duration) -> Pop {
        let deadline = Instant::now() + timeout;
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if st.aborted {
                return Pop::Aborted(st.reason.unwrap_or("aborted"));
            }
            if let Some(item) = st.items.pop_front() {
                st.bytes -= item.len();
                return Pop::Item(item);
            }
            if st.sealed {
                return Pop::Sealed;
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Pop::Empty;
            }
            let (next, wait) = self
                .wake
                .wait_timeout(st, remaining)
                .unwrap_or_else(|e| e.into_inner());
            st = next;
            if wait.timed_out() && st.items.is_empty() && !st.aborted && !st.sealed {
                return Pop::Empty;
            }
        }
    }

    /// Take every queued item under the lock (the abort/discard path). The
    /// writer may hand them to bio; dropping them discharges their charges.
    pub fn take_items(&self) -> Vec<Item> {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.bytes = 0;
        st.items.drain(..).collect()
    }

    /// Queued item count.
    pub fn queued(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .items
            .len()
    }

    /// Queued payload bytes.
    pub fn queued_bytes(&self) -> usize {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).bytes
    }

    /// Run-wide charged clone bytes.
    pub fn run_bytes(&self) -> usize {
        self.clone_bytes.load(Ordering::Relaxed)
    }

    /// The run-wide counters a sink may clone instead of holding this inbox
    /// (2a-ii M1). The counters outlive the inbox; the inbox itself must not
    /// be pinned by a writer sink.
    pub fn run_counters(&self) -> RunCounters {
        RunCounters {
            bytes: Arc::clone(&self.clone_bytes),
            pin: self.pin_bytes.as_ref().map(Arc::clone),
        }
    }

    /// Run-wide **unwritten** clone bytes (`bytes - pin`, A6): the back-pressure
    /// amount. A pin is pre-existing memory that waiting cannot reduce, so it is
    /// excluded (the legacy `attach` path has no pin counter and is fully
    /// unwritten).
    ///
    /// The two counters are read separately with `Relaxed` ordering, so the
    /// result can straddle an update. It is benign: this only feeds
    /// back-pressure and the subtraction saturates.
    pub fn run_unwritten(&self) -> usize {
        let pin = self
            .pin_bytes
            .as_ref()
            .map_or(0, |p| p.load(Ordering::Relaxed));
        self.run_bytes().saturating_sub(pin)
    }

    /// Seal: no more items will arrive; the writer drains what is queued.
    pub fn seal(&self) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.sealed = true;
        self.wake.notify_all();
    }

    /// Abort: the record is dead; queued items stay droppable. Does not
    /// overwrite a reason an earlier `abort_with` recorded (R2-a: the clone
    /// state's `Drop` must not turn "retire with partial" into "aborted").
    pub fn abort(&self) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.aborted = true;
        if st.reason.is_none() {
            st.reason = Some("aborted");
        }
        self.wake.notify_all();
    }

    /// Abort with the reason the writer reports (R2-a).
    pub fn abort_with(&self, reason: &'static str) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.aborted = true;
        st.reason = Some(reason);
        self.wake.notify_all();
    }

    /// The abort reason, if the inbox was aborted.
    pub fn reason(&self) -> Option<&'static str> {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).reason
    }

    /// Whether the record is sealed.
    pub fn is_sealed(&self) -> bool {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).sealed
    }

    /// Whether the record is aborted.
    pub fn is_aborted(&self) -> bool {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).aborted
    }
}

// ---------------------------------------------------------------------------------------
// Registry (H1) and the cold-path MARKED map
// ---------------------------------------------------------------------------------------

/// One attached table block: `[start, n)` are the attach slots (H1). Blocks
/// allocated after attach hold only post-image data and have no record.
struct AttachBlock {
    base: *const Bucket,
    n: usize,
    start: usize,
    /// Lazily allocated at the first capture; `bit i` covers slot `start + i`.
    bits: Option<Box<[u64]>>,
    /// Set by `retire`; retired blocks are never read again (ABA guard).
    retired: bool,
    bits_c: Option<Charge>,
}

impl AttachBlock {
    fn bit(&self, idx: usize) -> bool {
        match &self.bits {
            None => false,
            Some(bits) => {
                // MEDIUM-2 test probe: counts single-slot bit tests so the
                // scan test can prove word-skipping (zero probes over
                // all-ones words) without timing. Test-only.
                #[cfg(test)]
                tests::test_bit_probe();
                let i = idx - self.start;
                bits[i / 64] & (1 << (i % 64)) != 0
            }
        }
    }

    fn set_range(&mut self, from: usize, to: usize, run: &Arc<AtomicUsize>) -> usize {
        if self.bits.is_none() {
            let words = (self.n - self.start).div_ceil(64);
            let bits = vec![0u64; words].into_boxed_slice();
            let bytes = bits.len() * 8;
            self.bits_c = Some(Charge::new(bytes, run));
            self.bits = Some(bits);
        }
        let mut newly = 0;
        if let Some(bits) = &mut self.bits {
            for i in (from - self.start)..(to - self.start) {
                if bits[i / 64] & (1 << (i % 64)) == 0 {
                    bits[i / 64] |= 1 << (i % 64);
                    newly += 1;
                }
            }
        }
        newly
    }

    #[cfg(test)]
    fn test_bits_charged(&self) -> usize {
        self.bits_c.as_ref().map(|c| c.bytes()).unwrap_or(0)
    }
}

/// Unset slots in `[start, n)` (M3/ADR §2.4): `span` minus the popcount of
/// the bitmap words, O((n - start)/64). The bitmap is `start`-indexed (bit 0
/// is slot `start`), so only the final partial word needs a tail mask; a
/// missing bitmap means nothing was captured, i.e. every slot is unset.
fn unset_slots(blk: &AttachBlock) -> usize {
    let span = blk.n - blk.start;
    match &blk.bits {
        None => span,
        Some(bits) => {
            debug_assert_eq!(bits.len(), span.div_ceil(64));
            let full = span / 64;
            let rem = span % 64;
            let mut set: usize = bits[..full].iter().map(|w| w.count_ones() as usize).sum();
            if rem != 0 {
                set += (bits[full] & ((1u64 << rem) - 1)).count_ones() as usize;
            }
            span - set
        }
    }
}

/// One open clone (executor-owned, `!Send` by the raw table pointer).
///
/// 4c-A dirty-set invariants (see [`mark_dirty`], [`Registry::dirty`]):
/// - **D1:** `dirty` implies the clone's key is in `Registry::dirty`. The
///   converse is not required: stale and duplicate keys are tolerated and
///   skipped by the pump's dirty pass.
/// - **D2:** `pending_n > 0` implies `dirty` (a flushable clone is always
///   visited).
/// - **D3:** a complete clone still in `by_table` is `dirty`, so its owner's
///   next pump seals it.
///
/// P1 (on the registry, not here): for every state in `by_table`,
/// `pinned <=> (seq, key) in Registry::pinned`.
pub(crate) struct CloneState {
    run: RunId,
    /// The store this clone belongs to (MED-1): every pump pass filters on it.
    owner: Owner,
    /// Attach order (4c-A): monotonically assigned per registry at attach.
    /// `Registry::pinned` is keyed `(seq, key)` so the reclaim pass walks
    /// pinned clones in attach order (M-a liveness preserved).
    seq: u64,
    table: *mut Hashtable,
    blocks: [Option<AttachBlock>; 2],
    /// Next copy slot: (block position, root index).
    cursor: (usize, usize),
    /// At most one open partial per clone (N1, §2.4): only the copy cursor
    /// creates one, and the next copy step on this clone always advances it
    /// first, so a second one cannot arise.
    partial: Option<Partial>,
    pending: Vec<u8>,
    pending_n: u32,
    pending_c: Option<Charge>,
    /// 4c-A D1: this clone is currently listed in `Registry::dirty` (cleared
    /// when this owner's pump visits it). Set only through [`mark_dirty`].
    dirty: bool,
    inbox: Arc<CloneInbox>,
    clone_bytes: Arc<AtomicUsize>,
    /// Seal budget (M5, §2.3): attach slots neither captured nor retired.
    /// Every capture and every retire decrements it, so the seal check is
    /// O(1) and every pump step stays inside its deadline.
    remaining: usize,
    /// Step 1d: the table was adopted (its keyspace owner unlinked it) and
    /// the reclaim walk owns it until seal/abort. No command can reach it.
    pinned: bool,
    /// Step 1d reclaim cursor: `(table, root)`, or `(2, 0)` once every root
    /// of both live blocks has been drained (§2.4).
    reclaim: Option<(usize, usize)>,
    /// Step 1d pin: charged table bytes; shrinks per freed entry/child and
    /// the remainder is discharged by the final release or bio table job.
    pin: Option<Charge>,
    /// A6: the run's pin counter for a `Run`-attached clone (`None` on the
    /// legacy `attach(RunId)` path). The pin `Charge` charges it too.
    pin_bytes: Option<Arc<AtomicUsize>>,
    /// Step 1e carry: no steal exists yet, so adopt asserts it stays 0.
    steals_out: u32,
    /// Whether this clone received at least one capture (ADR-0010 (c) 4e-2i,
    /// G4 `snapshot_clones_touched`). Latched true on the first
    /// [`capture_done`]; never cleared, so the per-run count is one per clone.
    touched: bool,
    /// Structural `!Send` pin (ADR §3.1(5), L4): the raw table pointer above
    /// is already `!Send`, but this marker keeps the state non-`Send` even if
    /// the fields are ever reorganised. The executor thread owns every clone.
    _no_send: std::marker::PhantomData<*const ()>,
}

// L11: one open clone is executor-owned and must never cross threads. The
// raw table pointer is already `!Send`; this const assertion pins the
// property even if the fields are ever reorganised.
// Hand-rolled (no crate: the PC builds offline): if `CloneState` were `Send`,
// both impls below would apply and the path `<CloneState as NotSend<_>>`
// would be ambiguous, which fails to compile.
const _: () = {
    trait NotSend<A> {
        fn item() {}
    }
    impl<T: ?Sized> NotSend<()> for T {}
    struct IfSend;
    impl<T: ?Sized + Send> NotSend<IfSend> for T {}
    let _ = <CloneState as NotSend<_>>::item;
};

/// A half-copied entry (§2.4). Entries in walk order before
/// `(depth, pos)` are already items; `buf[..off]` holds the copied prefix of
/// the current entry. `buf` is preallocated to `snapshot_item_len`, charged
/// through `Charge`, and private: only `touch` and `copy_step` read it, and
/// only on this clone (N1), so no other path can observe a torn entry.
pub(crate) struct Partial {
    /// Attach slot: (block position, root index).
    slot: (usize, usize),
    /// Walk coordinates of the entry: bucket depth in the child chain and
    /// position inside the bucket. Walk order is depth-major, ascending
    /// positions — the same order the copy cursor walks.
    depth: usize,
    pos: usize,
    /// Bytes already in `buf`.
    off: usize,
    buf: Vec<u8>,
    _c: Charge,
}

impl CloneState {
    /// Seal predicate (§2.3): O(1) via the `remaining` budget (M5). Every
    /// non-retired attach slot is captured exactly when it reaches 0, and no
    /// partial is open. `remaining` never reaches 0 while a partial is open:
    /// the partial's slot is still uncaptured, so it still counts.
    fn is_complete(&self) -> bool {
        // A pinned clone is complete only when the reclaim walk has drained
        // every root (post-attach roots included); `remaining` alone only
        // covers the attach slots (§2.4 step 7).
        let reclaimed = !self.pinned || self.reclaim == Some((2, 0));
        self.remaining == 0 && self.partial.is_none() && reclaimed
    }

    /// Debug-only O(buckets) recount of the seal predicate (M5 cross-check).
    #[cfg(debug_assertions)]
    fn debug_scan_remaining(&self) -> usize {
        let mut n = 0;
        for b in self.blocks.iter() {
            let Some(blk) = b else { continue };
            if blk.retired {
                continue;
            }
            match &blk.bits {
                None => {
                    n += blk.n - blk.start;
                }
                Some(bits) => {
                    for i in 0..(blk.n - blk.start) {
                        if bits[i / 64] & (1 << (i % 64)) == 0 {
                            n += 1;
                        }
                    }
                }
            }
        }
        n
    }

    /// M5: charge the buffer's CAPACITY, not its length. The pin charge
    /// saturates separately; the final drop discharges whatever remains.
    fn recharge_pending(&mut self) {
        self.pending_c = None;
        if self.pending.capacity() != 0 {
            self.pending_c = Some(Charge::new(self.pending.capacity(), &self.clone_bytes));
        }
    }

    /// Grow `pending` by `want`, recharging only when the capacity changes
    /// (amortised, so the hot path does not pay an atomic per entry).
    fn reserve_pending(&mut self, want: usize) {
        let cap0 = self.pending.capacity();
        self.pending.reserve(want);
        if self.pending.capacity() != cap0 {
            self.recharge_pending();
        }
    }

    #[cfg(test)]
    fn test_pending_charged(&self) -> usize {
        self.pending_c.as_ref().map(|c| c.bytes()).unwrap_or(0)
    }

    #[cfg(test)]
    fn test_bits_charged(&self) -> usize {
        self.blocks
            .iter()
            .filter_map(|b| b.as_ref())
            .map(|b| b.test_bits_charged())
            .sum()
    }

    /// Move `pending` whole items into this clone's inbox (M3 pump flush).
    fn flush_pending(&mut self) {
        if self.pending_n == 0 {
            return;
        }
        debug_assert!(!self.pending.is_empty());
        let data = std::mem::take(&mut self.pending);
        let n = std::mem::replace(&mut self.pending_n, 0);
        // M5: the item keeps the buffer's capacity charge (the pending charge
        // was already the capacity). `pending_c` is `None` only when nothing
        // was ever charged (an empty `pending`); every writer goes through
        // `reserve_pending`, so a grown buffer always carries a fresh charge.
        let charge = self
            .pending_c
            .take()
            .unwrap_or_else(|| Charge::new(data.capacity(), &self.clone_bytes));
        self.inbox.push(Item::bytes(data, n, charge));
    }
}

/// Mark a clone dirty (4c-A): add its key to the pump's O(dirty) work set, at
/// most once until the owner's next pump clears it. A free function over split
/// borrows, so it can be called while `st` is borrowed out of `by_table`.
///
/// Call sites are exhaustive:
/// 0. `attach_impl`, when `remaining == 0` (an empty table is already complete,
///    so D3 requires it dirty at attach; the pump's next pass seals it);
/// 1. [`touch_cold`], after [`touch_slot`] returns;
/// 2. [`pump`]'s head passes, before a head copy step;
/// 3. [`pump`]'s pinned pass, before each reclaim step;
/// 4. [`retire`]'s Fold arm, after `remaining` is folded;
/// 5. tests that poke clone state directly (through a helper that also marks).
fn mark_dirty(dirty: &mut Vec<usize>, st: &mut CloneState, key: usize) {
    if !st.dirty {
        st.dirty = true;
        dirty.push(key);
    }
}

/// Bounded debug check of D1-D3 at pump exit (4c fix round 1, item 4). Only
/// runs on small registries so a 16k-clone gate build does not pay O(n·d).
#[cfg(debug_assertions)]
fn debug_check_dirty_invariants(reg: &Registry) {
    // D1's membership test is O(dirty); bound the total work.
    if reg.by_table.len() > 1024 || reg.dirty.len() > 1024 {
        return;
    }
    for (key, st) in reg.by_table.iter() {
        if st.dirty {
            debug_assert!(
                reg.dirty.contains(key),
                "D1: dirty clone {key} is not in Registry::dirty"
            );
        }
        if st.pending_n > 0 {
            debug_assert!(st.dirty, "D2: clone {key} with pending is not dirty");
        }
        if st.is_complete() {
            debug_assert!(st.dirty, "D3: complete clone {key} is not dirty");
        }
    }
}

/// Drop (N9): an unsealed clone aborts its inbox. A pinned table (step 1d) is
/// unmarked and its remainder handed to bio with the remaining pin `Charge`
/// (§2.4, §5.1). Never touches a keyed table: on a TLS teardown that table may
/// already be gone (the orphan path in `hashtable_release`).
impl Drop for CloneState {
    fn drop(&mut self) {
        if !self.inbox.is_sealed() {
            self.inbox.abort();
        }
        if let Some(charge) = self.pin.take() {
            let table = self.table;
            // SAFETY: the pinned table is exclusively owned by this clone and
            // is still live until the handoff runs.
            unsafe {
                (*table).view_unmark();
            }
            // L-5: never panic in Drop on a poisoned lock (Registry::drop
            // already uses `unwrap_or_else`).
            MARKED
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&(table as usize));
            submit_table(TableFree {
                table,
                free: super::hashtable_release,
                charge,
            });
        }
    }
}

/// The thread-local registry of open clones.
///
/// 4c-A invariants:
/// - **O1:** `open.len() == by_table.len()` after every registry operation, and
///   `open` stays in attach order. `open_count()` reads `open.len()` on the
///   release bump-guard path, so it must stay exact. `remove_from_open` keeps
///   it exact without an O(open) hash pass.
/// - **P1:** for every `st` in `by_table`, `st.pinned <=> (st.seq,key) in
///   pinned` (maintained at adopt, seal and abort).
struct Registry {
    by_table: HashMap<usize, CloneState>,
    /// Attach order; the head (`open[0]`) is the writer-blocked clone.
    open: Vec<usize>,
    /// Live open-clone counts, maintained at insert/remove so the owner/run
    /// guards are O(1) instead of scanning `by_table` (M4).
    open_by_owner: HashMap<Owner, usize>,
    open_by_run: HashMap<RunId, usize>,
    open_by_owner_run: HashMap<(Owner, RunId), usize>,
    /// Next attach sequence number (4c-A).
    next_seq: u64,
    /// Clones touched, stepped, retired or adopted since this owner's last
    /// pump (4c-A). Insertion order; stale/duplicate keys are tolerated and
    /// skipped by the pump's dirty pass. Never edited on removal.
    dirty: Vec<usize>,
    /// Pinned (adopted) clones, keyed `(seq, key)` so iteration is attach order
    /// (4c-A). The reclaim pass walks only these, O(pinned).
    pinned: BTreeSet<(u64, usize)>,
}

impl Registry {
    fn new() -> Registry {
        Registry {
            by_table: HashMap::new(),
            open: Vec::new(),
            open_by_owner: HashMap::new(),
            open_by_run: HashMap::new(),
            open_by_owner_run: HashMap::new(),
            next_seq: 0,
            dirty: Vec::new(),
            pinned: BTreeSet::new(),
        }
    }

    fn add_open_counts(&mut self, owner: Owner, run: RunId) {
        *self.open_by_owner.entry(owner).or_insert(0) += 1;
        *self.open_by_run.entry(run).or_insert(0) += 1;
        *self.open_by_owner_run.entry((owner, run)).or_insert(0) += 1;
    }

    fn remove_open_counts(&mut self, owner: Owner, run: RunId) {
        // fix2 LOW: drop an entry once its count reaches 0, so the maps do not
        // accumulate dead owner/run keys across a long-lived executor.
        if let Some(count) = self.open_by_owner.get_mut(&owner) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                self.open_by_owner.remove(&owner);
            }
        }
        if let Some(count) = self.open_by_run.get_mut(&run) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                self.open_by_run.remove(&run);
            }
        }
        if let Some(count) = self.open_by_owner_run.get_mut(&(owner, run)) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                self.open_by_owner_run.remove(&(owner, run));
            }
        }
    }

    /// Drop detached keys from `open` in one O(`open`) pass (N6): a per-seal
    /// `retain` would make a bulk completion O(`open`²), and `open` only ever
    /// loses keys that left `by_table`. Preserves attach order (the head
    /// stays `open[0]`).
    fn sync_open(&mut self) {
        self.open.retain(|k| self.by_table.contains_key(k));
    }

    /// Drop the just-sealed `keys` from `open` (4c-A), keeping O1. Sorts in
    /// place: the common case (the head sealed) is a prefix drain, one memmove
    /// of ≤ 128 KB at 16k clones; the retain fallback (a non-head clone
    /// completed by a touch or a retire) is O(open · log sealed) integer
    /// compares, no hash lookups. `sync_open` stays for `abort_impl` only.
    fn remove_from_open(&mut self, keys: &mut [usize]) {
        keys.sort_unstable();
        let n = self
            .open
            .iter()
            .take_while(|k| keys.binary_search(k).is_ok())
            .count();
        self.open.drain(..n);
        if n < keys.len() {
            self.open.retain(|k| keys.binary_search(k).is_err());
        }
        debug_assert_eq!(self.open.len(), self.by_table.len()); // O1
    }
}

/// Thread-exit cleanup: drop the cold-path entries and abort the inboxes. The
/// marker byte is left alone so a later release sees the ADR §3.1(4) orphan
/// case instead of a half-owned table.
///
/// N3: the states are drained FIRST and the per-run map entries removed
/// directly afterwards. The old code called `run_release_if_drained` while
/// `by_table` still held the states, which never removes anything (the
/// predicate is "no open clone of this run remains") and leaked the entry —
/// and its counter `Arc` — for every thread that exited with open clones.
///
/// Single-executor assumption: `run_release_if_drained` only consults the
/// local registry, so a `RunId` spanning threads could discard the counter
/// while another thread still holds clones. Step 1b runs one executor
/// thread per run; step 2a owns cross-thread runs.
impl Drop for Registry {
    fn drop(&mut self) {
        if self.by_table.is_empty() {
            return;
        }
        let mut runs: Vec<RunId> = Vec::new();
        // L6/L7: move the states out first. Dropping them (which aborts the
        // inbox and hands a pinned table's remainder to bio/inline free) runs
        // after both locks are released.
        let mut states: Vec<CloneState> = Vec::with_capacity(self.by_table.len());
        {
            let mut marked = MARKED.lock().unwrap_or_else(|e| e.into_inner());
            for (table, st) in self.by_table.drain() {
                if !runs.contains(&st.run) {
                    runs.push(st.run);
                }
                marked.remove(&table);
                st.inbox.abort();
                states.push(st);
            }
        }
        if !runs.is_empty()
            && let Ok(mut map) = RUN_BYTES.lock()
        {
            for run in runs {
                map.remove(&run.0);
            }
        }
        drop(states);
    }
}

thread_local! {
    static VIEWS: RefCell<Registry> = RefCell::new(Registry::new());
}

/// Cold path (H1): every marked table not owned by the current thread's
/// registry is listed here by table address. Consulted only on release.
static MARKED: std::sync::LazyLock<Mutex<HashMap<usize, ThreadId>>> =
    std::sync::LazyLock::new(|| Mutex::new(HashMap::new()));

fn with_registry<R>(f: impl FnOnce(&mut Registry) -> R) -> R {
    VIEWS.with(|r| f(&mut r.borrow_mut()))
}

/// Open clone count on this thread. Safe and teardown-safe (0 after TLS
/// teardown, when there is no registry to drain).
pub fn open_count() -> usize {
    VIEWS.try_with(|r| r.borrow().open.len()).unwrap_or(0)
}

/// Open clones of `owner` on this thread. Safe and teardown-safe.
///
/// This is on the **release bump-guard path**, not only test observability:
/// `Db::start_thread_snapshot` refuses an epoch bump when this is non-zero
/// (a leftover clone would leave a marked-but-unvisited table), and
/// `Db::start_thread_snapshot_run` compares it with `open_count_for_run` for
/// the same predicate. It stays always compiled and
/// `#[doc(hidden)]`, like [`debug_open_inboxes`], so a downstream caller
/// cannot grow a dependency on it.
#[doc(hidden)]
pub fn open_count_for(owner: Owner) -> usize {
    VIEWS
        .try_with(|r| r.borrow().open_by_owner.get(&owner).copied().unwrap_or(0))
        .unwrap_or(0)
}

/// The store that owns `ht`'s open clone on this thread, or `None` when this
/// thread's registry has no clone for `ht`. Read-only and teardown-safe.
///
/// The install-side MED-1 guard (`Db::set_object`) uses it to refuse a
/// same-thread MOVE/RENAME of a marked table into another store: the clone's
/// owner names the store whose `&mut` pump this table must not be copied
/// under. A marked table owned by another thread returns `None` (that path is
/// impossible now that `OwnedObject` is `!Send`; the keyspace keeps it as a
/// release-mode belt).
#[doc(hidden)]
pub fn clone_owner(ht: *const Hashtable) -> Option<Owner> {
    VIEWS
        .try_with(|r| {
            r.try_borrow()
                .ok()
                .and_then(|reg| reg.by_table.get(&(ht as usize)).map(|st| st.owner))
        })
        .unwrap_or(None)
}

/// Open clones of `owner` belonging to `run` on this thread. Safe and
/// teardown-safe.
///
/// M1-2: this is the per-(owner, run) arm of the release bump guard. The guard
/// asks whether this owner has an open clone that is **not** this control's
/// run; `open_count_for(owner) != open_count_for_run(owner, run_id)` is exactly
/// that. Always compiled and `#[doc(hidden)]`, like [`open_count_for`], so a
/// downstream caller cannot grow a dependency on it.
#[doc(hidden)]
pub fn open_count_for_run(owner: Owner, run: RunId) -> usize {
    VIEWS
        .try_with(|r| {
            r.borrow()
                .open_by_owner_run
                .get(&(owner, run))
                .copied()
                .unwrap_or(0)
        })
        .unwrap_or(0)
}

/// Open clones of `run` on this thread. Safe and teardown-safe.
pub fn run_open(run: RunId) -> usize {
    VIEWS
        .try_with(|r| r.borrow().open_by_run.get(&run).copied().unwrap_or(0))
        .unwrap_or(0)
}

/// Test observability (2a-ii B.7, invariant #3): the inbox addresses of the
/// open clones on this thread, in registry `open` order (oldest first). The
/// keyspace uses it to prove that a `record_clones` batch is enqueued in the
/// same order the clones were attached, which is what makes `open[0]` the
/// clone the writer is blocked on. Read-only and teardown-safe (empty after
/// TLS teardown).
#[doc(hidden)]
pub fn debug_open_inboxes() -> Vec<usize> {
    VIEWS
        .try_with(|r| {
            let reg = r.borrow();
            reg.open
                .iter()
                .filter_map(|k| {
                    reg.by_table
                        .get(k)
                        .map(|st| Arc::as_ptr(&st.inbox) as usize)
                })
                .collect()
        })
        .unwrap_or_default()
}

/// Test observability (MED-1): like [`debug_open_inboxes`], but only the open
/// clones of `owner`, in registry `open` order. The B.7 head hook uses it so
/// one store's pump publishes that store's head, not whichever store's clone
/// is thread-oldest. Read-only and teardown-safe (empty after TLS teardown).
#[doc(hidden)]
pub fn debug_open_inboxes_for(owner: Owner) -> Vec<usize> {
    VIEWS
        .try_with(|r| {
            let reg = r.borrow();
            reg.open
                .iter()
                .filter_map(|k| {
                    reg.by_table.get(k).and_then(|st| {
                        (st.owner == owner).then_some(Arc::as_ptr(&st.inbox) as usize)
                    })
                })
                .collect()
        })
        .unwrap_or_default()
}

/// Test observability (2b M10): whole clone items currently queued in every
/// open inbox on this thread. `Run::bytes()` also counts an empty pending
/// buffer's capacity, so it is not a reliable "a whole item is queued"
/// signal; this is. Read-only, teardown-safe and always compiled.
#[doc(hidden)]
pub fn debug_open_inbox_queued() -> usize {
    VIEWS
        .try_with(|r| {
            r.borrow()
                .by_table
                .values()
                .map(|st| st.inbox.queued())
                .sum()
        })
        .unwrap_or(0)
}

/// Test observability (2a-ii M4): of `run`'s open clones on this thread,
/// return `(started, open)` where `started` counts clones that have begun
/// copying (their cursor moved past the first slot or an item is queued).
/// The keyspace proptest uses it to prove an op ran against a clone that was
/// open AND part-way through its copy, so the test cannot silently degenerate
/// to whole-clone pumps again. Read-only and teardown-safe.
#[doc(hidden)]
pub fn debug_run_copy_started(run: RunId) -> (usize, usize) {
    VIEWS
        .try_with(|r| {
            let reg = r.borrow();
            let mut started = 0;
            let mut open = 0;
            for st in reg.by_table.values().filter(|st| st.run == run) {
                open += 1;
                if st.cursor != (0, 0) || st.inbox.queued() > 0 {
                    started += 1;
                }
            }
            (started, open)
        })
        .unwrap_or((0, 0))
}

/// Test observability (2b L-c): whether the clone attached to `table` has
/// begun copying (its cursor moved off the first slot or it queued an item).
/// Lets the G12 MOVE test wait for a *specific* Db-3 clone to have started,
/// instead of any clone (the pump serves the head first). Read-only (the
/// pointer is only a map key, never dereferenced) and teardown-safe; always
/// compiled like `debug_policy_holds`, so no `encodings` test feature exists.
///
/// Accepted exception (2b L3): the "test-only items are gated" hygiene rule is
/// satisfied by `#[doc(hidden)]` + read-only instead of a cargo feature. The
/// `encodings` test-hooks feature was removed deliberately (a dev-dependency
/// feature would make the keyspace tests build a second `encodings` with a
/// different feature set); this is the documented trade-off.
#[doc(hidden)]
pub fn debug_table_copy_started(table: *const Hashtable) -> bool {
    VIEWS
        .try_with(|r| {
            r.borrow()
                .by_table
                .get(&(table as usize))
                .is_some_and(|st| st.cursor != (0, 0) || st.inbox.queued() > 0)
        })
        .unwrap_or(false)
}

// ---------------------------------------------------------------------------------------
// Thread-local resize-policy holds (§4)
// ---------------------------------------------------------------------------------------

thread_local! {
    /// (base policy, hold count). The effective policy is `Avoid` while any
    /// clone is open on this thread.
    static POLICY: Cell<(u8, u32)> = const { Cell::new((super::ResizePolicy::Allow as u8, 0)) };
}

pub(crate) fn effective_policy() -> super::ResizePolicy {
    POLICY.with(|p| {
        let (base, holds) = p.get();
        // L2: a Forbid base stays Forbid under holds (holds only lift Allow
        // to Avoid; they must never weaken Forbid into Avoid).
        if base == super::ResizePolicy::Forbid as u8 {
            return super::ResizePolicy::Forbid;
        }
        if holds > 0 {
            return super::ResizePolicy::Avoid;
        }
        match base {
            1 => super::ResizePolicy::Avoid,
            2 => super::ResizePolicy::Forbid,
            _ => super::ResizePolicy::Allow,
        }
    })
}

/// Test seam: the policy `resize`/`rehash_step` consult on this thread.
#[cfg(test)]
pub(crate) fn test_effective_policy() -> super::ResizePolicy {
    effective_policy()
}

/// Set this thread's base policy (the hold count is preserved).
pub(crate) fn set_base_policy(policy: super::ResizePolicy) {
    POLICY.with(|p| {
        let (_, holds) = p.get();
        p.set((policy as u8, holds));
    });
}

pub(crate) fn policy_hold() {
    POLICY.with(|p| {
        let (base, holds) = p.get();
        p.set((base, holds + 1));
    });
}

pub(crate) fn policy_release() {
    POLICY.with(|p| {
        let (base, holds) = p.get();
        debug_assert!(holds > 0);
        p.set((base, holds.saturating_sub(1)));
    });
}

/// Test observability (2a-iii invariant #15): this thread's live policy-hold
/// count. Back at the base on every run end path (success, kill, writer
/// failure, refusal, shutdown); a leaked `PolicyHold` makes it non-base.
/// Teardown-safe (0 after TLS teardown). Read-only and always compiled, like
/// `debug_open_inboxes`: a feature for it would make the keyspace tests build a
/// second `encodings` with a different feature set (a test seam through a
/// dev-dependency).
#[doc(hidden)]
pub fn debug_policy_holds() -> u32 {
    POLICY.try_with(|p| p.get().1).unwrap_or(0)
}

/// RAII hold on the executor thread's resize policy (§2.5 / §4): while any
/// hold is live the effective policy is `Avoid`. The server takes one for the
/// whole snapshot run (from `start_bgsave` to its end path), so no table can
/// resize between the run's creation and the first attach and after the last
/// clone seals. Dropped on every end path, including unwinds.
#[must_use = "a dropped PolicyHold releases the run's resize hold immediately"]
pub struct PolicyHold {
    _not_send: std::marker::PhantomData<*const ()>,
}

impl PolicyHold {
    /// Take a hold on the calling thread's policy. Must be dropped (directly
    /// or through `Drop`) on the same thread.
    pub fn acquire() -> PolicyHold {
        policy_hold();
        PolicyHold {
            _not_send: std::marker::PhantomData,
        }
    }
}

impl Drop for PolicyHold {
    fn drop(&mut self) {
        policy_release();
    }
}

// ---------------------------------------------------------------------------------------
// Item format (§2.6)
// ---------------------------------------------------------------------------------------

/// Byte length of `put_varint_into(v, ..)`.
fn varint_len(mut v: usize) -> usize {
    let mut n = 1;
    while v >= 0x80 {
        v >>= 7;
        n += 1;
    }
    n
}

/// Write a LEB128 length prefix into a stack buffer; returns bytes used.
/// `usize` needs at most 10 bytes.
fn put_varint_into(mut v: usize, out: &mut [u8; 10]) -> usize {
    let mut n = 0;
    loop {
        let b = (v & 0x7f) as u8;
        v >>= 7;
        if v == 0 {
            out[n] = b;
            return n + 1;
        }
        out[n] = b | 0x80;
        n += 1;
    }
}

/// Copy `[off, off + max)` of the logical byte string `segs` into `out`.
/// Returns the bytes appended (whole entries only at the caller's layer).
fn copy_range_of(segs: &[&[u8]], off: usize, max: usize, out: &mut Vec<u8>) -> usize {
    let total: usize = segs.iter().map(|s| s.len()).sum();
    if off >= total || max == 0 {
        return 0;
    }
    let mut skip = off;
    let mut left = max.min(total - off);
    let mut copied = 0;
    for seg in segs {
        if skip >= seg.len() {
            skip -= seg.len();
            continue;
        }
        let take = (seg.len() - skip).min(left);
        out.extend_from_slice(&seg[skip..skip + take]);
        copied += take;
        left -= take;
        skip = 0;
        if left == 0 {
            break;
        }
    }
    copied
}

/// Hash item: `varint flen | field | varint vlen | value | [i64 LE expiry iff
/// `with_expiry`]`.
pub(crate) struct HashItem;

impl HashItem {
    /// Length from borrowed slices only (H1): no whole-value temporaries, so
    /// the only copy of the value is the charged `pending` buffer itself.
    pub(crate) fn item_len(e: *mut c_void, with_expiry: bool) -> usize {
        unsafe {
            let entry = e as *const Entry;
            let field = entry::entry_get_field_bytes(entry);
            let value = entry::entry_get_value_bytes(entry);
            varint_len(field.len())
                + field.len()
                + varint_len(value.len())
                + value.len()
                + if with_expiry { 8 } else { 0 }
        }
    }

    /// Append `[off, off + max)` of the item to `out` (H1): the field/value
    /// slices are borrowed, the varint prefixes live on the stack, and the
    /// bytes land directly in the charged `pending` buffer. Peak extra is a
    /// few stack bytes, not 2–3 transient copies of the value.
    pub(crate) fn copy_range(
        e: *mut c_void,
        with_expiry: bool,
        off: usize,
        max: usize,
        out: &mut Vec<u8>,
    ) {
        unsafe {
            let entry = e as *const Entry;
            let field = entry::entry_get_field_bytes(entry);
            let value = entry::entry_get_value_bytes(entry);
            let mut flen_buf = [0u8; 10];
            let flen_n = put_varint_into(field.len(), &mut flen_buf);
            let mut vlen_buf = [0u8; 10];
            let vlen_n = put_varint_into(value.len(), &mut vlen_buf);
            let exp = if with_expiry {
                Some(entry::entry_get_expiry(entry).to_le_bytes())
            } else {
                None
            };
            let empty: &[u8] = &[];
            let segs: [&[u8]; 5] = [
                &flen_buf[..flen_n],
                field,
                &vlen_buf[..vlen_n],
                value,
                exp.as_ref().map(|b| &b[..]).unwrap_or(empty),
            ];
            copy_range_of(&segs, off, max, out);
        }
    }
}

/// Set item: `varint mlen | member` (bare SDS member).
pub(crate) struct SetItem;

impl SetItem {
    pub(crate) fn item_len(e: *mut c_void, _with_expiry: bool) -> usize {
        unsafe {
            let s = e as *const u8;
            let len = entry::sds_len(s);
            varint_len(len) + len
        }
    }

    pub(crate) fn copy_range(
        e: *mut c_void,
        _with_expiry: bool,
        off: usize,
        max: usize,
        out: &mut Vec<u8>,
    ) {
        unsafe {
            let s = e as *const u8;
            let len = entry::sds_len(s);
            // L8: the length prefix lives on the stack (no `Vec`
            // allocation per entry on the copy path).
            let mut mlen_buf = [0u8; 10];
            let mlen_n = put_varint_into(len, &mut mlen_buf);
            let member = std::slice::from_raw_parts(s, len);
            copy_range_of(&[&mlen_buf[..mlen_n], member], off, max, out);
        }
    }
}

/// Read one LEB128 length prefix; returns `(value, bytes used)`.
fn read_varint(data: &[u8]) -> (usize, usize) {
    let mut v = 0usize;
    let mut shift = 0u32;
    for (i, &b) in data.iter().enumerate() {
        v |= ((b & 0x7f) as usize) << shift;
        if b & 0x80 == 0 {
            return (v, i + 1);
        }
        shift += 7;
    }
    panic!("truncated varint in a clone item");
}

/// Decode the hash item stream `data` (the encoder beside it is `HashItem`):
/// `varint flen | field | varint vlen | value | [i64 LE expiry iff
/// `with_expiry`]`, repeated. The writer uses this instead of duplicating the
/// format (§2.6).
pub fn for_each_hash_item(
    data: &[u8],
    with_expiry: bool,
    mut f: impl FnMut(&[u8], &[u8], Option<i64>),
) {
    let mut at = 0;
    while at < data.len() {
        let (flen, n) = read_varint(&data[at..]);
        at += n;
        let field = &data[at..at + flen];
        at += flen;
        let (vlen, n) = read_varint(&data[at..]);
        at += n;
        let value = &data[at..at + vlen];
        at += vlen;
        let expiry = if with_expiry {
            let e = i64::from_le_bytes(data[at..at + 8].try_into().expect("8-byte expiry"));
            at += 8;
            Some(e)
        } else {
            None
        };
        f(field, value, expiry);
    }
    assert_eq!(at, data.len(), "hash item stream must be byte-exact");
}

/// Decode the set item stream `data`: `varint mlen | member`, repeated.
pub fn for_each_set_item(data: &[u8], mut f: impl FnMut(&[u8])) {
    let mut at = 0;
    while at < data.len() {
        let (mlen, n) = read_varint(&data[at..]);
        at += n;
        f(&data[at..at + mlen]);
        at += mlen;
    }
    assert_eq!(at, data.len(), "set item stream must be byte-exact");
}

/// Test entries: boxed u64s, fixed 8-byte items. Carries no expiry.
#[cfg(test)]
pub(crate) struct U64Item;

#[cfg(test)]
impl U64Item {
    pub(crate) fn item_len(_e: *mut c_void, _wx: bool) -> usize {
        8
    }

    pub(crate) fn copy_range(e: *mut c_void, _wx: bool, off: usize, max: usize, out: &mut Vec<u8>) {
        unsafe {
            let v = *(e as *const u64);
            copy_range_of(&[&v.to_le_bytes()], off, max, out);
        }
    }
}

// ---------------------------------------------------------------------------------------
// Attach (§2.2)
// ---------------------------------------------------------------------------------------

/// Capture the attach geometry and open a clone. Asserts `view == 0`.
///
/// # Safety
/// `ht` is a live table owned by the calling executor. It stays live and
/// unreachable to commands until the clone is sealed or aborted.
#[allow(dead_code)] // 1b driver: production callers land in step 2a.
pub unsafe fn attach(ht: *mut Hashtable, run: RunId, head: CloneHead) -> Arc<CloneInbox> {
    // Legacy path (§FU-1C-RUNBYTES: kept for the existing encodings tests):
    // the run id looks its counter up in the global map and there is no pin
    // counter. Production uses `attach_in` with a run-owned `Run`.
    unsafe { attach_impl(ht, run, LEGACY_OWNER, run_bytes_for(run), None, head) }
}

/// Capture the attach geometry and open a clone for `run` (FU-1C-RUNBYTES).
/// Production attaches only through this entry point, so the run's counters
/// are the ones the caller owns and are never re-created.
///
/// `owner` is the store this clone belongs to (MED-1): [`pump`] only touches
/// clones of the owner it is given, so a store's `&mut` cannot copy another
/// store's attached table.
///
/// # Safety
/// Same as [`attach`]: `ht` is a live table owned by the calling executor,
/// it stays live and unreachable to commands until the clone is sealed or
/// aborted, and no keyspace writer handle on it is live on this thread.
pub unsafe fn attach_in(
    ht: *mut Hashtable,
    run: &Run,
    owner: Owner,
    head: CloneHead,
) -> Arc<CloneInbox> {
    unsafe {
        attach_impl(
            ht,
            run.id,
            owner,
            Arc::clone(&run.bytes),
            Some(Arc::clone(&run.pin)),
            head,
        )
    }
}

unsafe fn attach_impl(
    ht: *mut Hashtable,
    run: RunId,
    owner: Owner,
    run_bytes: Arc<AtomicUsize>,
    pin_bytes: Option<Arc<AtomicUsize>>,
    head: CloneHead,
) -> Arc<CloneInbox> {
    unsafe {
        // L-e/L-1: in non-test builds an adopt must never meet a missing hook
        // (the server calls `ensure_started` before any command). Encodings'
        // own unit tests intentionally run without the process-global hooks
        // (they use the per-thread override), so the check is production-only.
        #[cfg(not(test))]
        debug_assert!(
            BIO_HOOKS.get().is_some(),
            "attach before the bio hooks were installed"
        );
        assert!(
            !Hashtable::view_is_marked(ht),
            "attach on an attached table (double attach)"
        );
        let (item_len, copy_range) = (*ht).view_snapshot_fns();
        assert!(
            item_len.is_some() && copy_range.is_some(),
            "attach needs snapshot_item_len/snapshot_copy_range on the type"
        );
        let rehashing = super::is_rehashing(ht);
        let mut blocks: [Option<AttachBlock>; 2] = [None, None];
        let mut remaining = 0;
        // G4 attached buckets: both live tables in full (a rehashing table
        // contributes table 0's whole `n` and table 1's `n`).
        let mut attached_buckets = 0usize;
        for (t, slot) in blocks.iter_mut().enumerate() {
            if (*ht).view_table_base(t).is_null() || (*ht).view_table_exp(t) < 0 {
                continue;
            }
            let (start, n) = (
                if t == 0 && rehashing {
                    (*ht).view_rehash_start()
                } else {
                    0
                },
                num_buckets((*ht).view_table_exp(t)),
            );
            remaining += n - start;
            attached_buckets += n;
            *slot = Some(AttachBlock {
                base: (*ht).view_table_base(t),
                n,
                start,
                bits: None,
                retired: false,
                bits_c: None,
            });
        }
        // G4 attached value bytes: the attached table's accounted bytes, the
        // same quantity the adopt pin charges to `snapshot_clone_bytes`
        // (`hashtable_mem_usage + entries_bytes`, vset excluded). O(1): it
        // reads the table metadata and counters, never the entries, so the
        // attach burst and G1 stay O(tables).
        let attached_bytes = (*ht)
            .view_snapshot_alloc_bytes()
            .map(|f| f(ht as *const Hashtable))
            .unwrap_or_else(|| super::hashtable_mem_usage(ht));
        // G4 attached entries: the table's live used-count, read O(1) at the
        // burst. `hashtable_size` sums both live tables (rehashing or not), so
        // every entry is counted once and each table is counted once.
        let attached_entries = super::hashtable_size(ht as *const Hashtable);
        // 4c-A: a fresh clone is usually neither complete (`remaining > 0`)
        // nor flushable (`pending` empty), so it is not dirty at attach. An
        // empty table (no live buckets, `remaining == 0`) is already complete,
        // so D3 requires it to be dirty at attach; the pump then seals it.
        // This is the only way a clone can be complete at attach: an attach
        // block with a live bucket array always has `remaining > 0`.
        debug_assert!(
            remaining > 0 || blocks.iter().all(Option::is_none),
            "attach of an empty attach block with a live bucket array"
        );
        let empty_attach = remaining == 0;
        let inbox = Arc::new(CloneInbox::new(
            head,
            &run_bytes,
            pin_bytes.as_ref().map(Arc::clone),
        ));
        let clone_bytes = Arc::clone(&inbox.clone_bytes);
        let key = ht as usize;
        with_registry(|reg| {
            if reg.by_table.is_empty() {
                policy_hold();
            }
            let seq = reg.next_seq;
            reg.next_seq = reg.next_seq.wrapping_add(1);
            let prev = reg.by_table.insert(
                key,
                CloneState {
                    run,
                    owner,
                    seq,
                    table: ht,
                    blocks,
                    cursor: (0, 0),
                    partial: None,
                    pending: Vec::new(),
                    pending_n: 0,
                    pending_c: None,
                    dirty: empty_attach,
                    inbox: Arc::clone(&inbox),
                    clone_bytes,
                    remaining,
                    pinned: false,
                    reclaim: None,
                    pin: None,
                    pin_bytes,
                    steals_out: 0,
                    touched: false,
                    _no_send: std::marker::PhantomData,
                },
            );
            debug_assert!(prev.is_none());
            reg.open.push(key);
            reg.add_open_counts(owner, run);
            if empty_attach {
                reg.dirty.push(key);
            }
        });
        // M4: the O(1) attach count the server records after its burst.
        SN_CLONES_ATTACHED.fetch_add(1, Ordering::Relaxed);
        // ADR-0010 (c) 4e-2i: the G4 attach totals, latched at the burst.
        SN_ATTACHED_BYTES.fetch_add(attached_bytes, Ordering::Relaxed);
        SN_ATTACHED_BUCKETS.fetch_add(attached_buckets, Ordering::Relaxed);
        SN_ATTACHED_ENTRIES.fetch_add(attached_entries, Ordering::Relaxed);
        // L3: publish the cold-path owner before setting the marker bit, so
        // any thread that observes `view != 0` always finds the MARKED entry
        // (the reverse order leaves a window with mark-but-no-owner).
        MARKED
            .lock()
            .unwrap()
            .insert(key, std::thread::current().id());
        (*ht).view_mark();
        inbox
    }
}

// ---------------------------------------------------------------------------------------
// Bio-hook introspection (step 1d R1)
// ---------------------------------------------------------------------------------------

/// The process-global bio hooks installed by `lazyfree::ensure_started`
/// (through `install_view_bio_hooks`), or `None` if none were installed.
///
/// Safe and read-only. Keyspace's test uses it to prove that `ensure_started`
/// installed keyspace's own submit functions, so the hook → enqueue → worker
/// chain is observable without any `oracle-seams` test seam. In an in-crate
/// test build this reports the process-global hooks, not the per-thread test
/// override.
pub type BioHooksInstalled = (Option<fn(EntriesFree)>, Option<fn(TableFree)>);

pub fn bio_hooks_installed() -> Option<BioHooksInstalled> {
    BIO_HOOKS.get().map(|h| (h.entries, h.table))
}

// ---------------------------------------------------------------------------------------
// Adopt (§2.4, 1d): the keyspace unlinked a marked table; the clone now owns it
// ---------------------------------------------------------------------------------------

/// Take ownership of a marked table on its owner thread: invalidate safe
/// iterators, set `pinned`, seed the pin `Charge` from `snapshot_alloc_bytes`,
/// and start the reclaim walk at root 0. O(1), no frees (borrow rule).
///
/// Returns false when the local registry no longer holds the clone (a TLS
/// teardown race): the caller falls back to the orphan path and frees normally.
pub(crate) unsafe fn adopt(ht: *mut Hashtable) -> bool {
    unsafe {
        // §3.1(4): a safe iterator at the unlink must be detached first.
        super::invalidate_all_safe_iterators(ht);
        let key = ht as usize;
        VIEWS
            .try_with(|r| {
                let reg = &mut r.borrow_mut();
                let Registry {
                    by_table, pinned, ..
                } = &mut **reg;
                let Some(st) = by_table.get_mut(&key) else {
                    return false;
                };
                // L-4: a second release of an already-adopted clone would
                // silently re-seed the pin and restart reclaim. That is a
                // keyspace double-release bug this path must not hide.
                debug_assert!(!st.pinned, "adopt on an already-pinned clone");
                debug_assert_eq!(st.steals_out, 0, "adopt with live steals");
                let bytes = (*ht)
                    .view_snapshot_alloc_bytes()
                    .map(|f| f(ht as *const Hashtable))
                    .unwrap_or_else(|| super::hashtable_mem_usage(ht));
                st.pin = Some(Charge::new_pin(
                    bytes,
                    &st.clone_bytes,
                    st.pin_bytes.as_ref(),
                ));
                st.pinned = true;
                st.reclaim = Some((0, 0));
                // P1: register the pin in attach order for the O(pinned)
                // reclaim pass.
                pinned.insert((st.seq, key));
                // L3 proptest coverage: this release really adopted (rather
                // than freeing an already-sealed/aborted clone).
                #[cfg(test)]
                tests::test_cover_adopt();
                true
            })
            .unwrap_or(false)
    }
}

/// Step 1d reclaim chain mint (§2.4): never calls `touch` and asserts the
/// clone is pinned (M4). Defined here so the walk is the only caller.
impl<'t> ChainMut<'t> {
    /// # Safety
    /// `ht` is live, `table < 2`, and `root` is a live root of it; `st` is the
    /// pinned clone that owns `ht`.
    pub(crate) unsafe fn for_reclaim(
        st: &CloneState,
        ht: *mut Hashtable,
        table: usize,
        root: usize,
    ) -> ChainMut<'t> {
        assert!(st.pinned, "for_reclaim on an unpinned clone");
        // SAFETY: by the contract; the head is a live root bucket.
        unsafe {
            debug_assert!(table < 2 && !(*ht).view_table_base(table).is_null());
            let head = (*ht).view_table_base(table).add(root) as *mut Bucket;
            ChainMut::raw_untouched(ht, table, head, root, 0)
        }
    }
}

// ---------------------------------------------------------------------------------------
// Touch (§2.4, 1b subset: whole-chain copy, no steal)
// ---------------------------------------------------------------------------------------

/// Capture slot `(table, root)` when it is still uncaptured: copy the whole
/// chain's attach pre-image into `pending`, then set the bit. Skips the
/// detached `usize::MAX` sentinel, post-attach blocks, retired blocks,
/// already-captured slots and slots below `start` (N19). Idempotent.
///
/// L12: hot-path wrapper — a single marked-bit test on the fast path, with
/// the real work in the `#[inline(never)]` cold body below.
#[inline]
pub(crate) unsafe fn touch(ht: *mut Hashtable, table: usize, root: usize) {
    unsafe {
        if !Hashtable::view_is_marked(ht) {
            return;
        }
        touch_cold(ht, table, root);
    }
}

/// `touch` cold body: runs only on a marked table.
#[inline(never)]
unsafe fn touch_cold(ht: *mut Hashtable, table: usize, root: usize) {
    unsafe {
        if table == usize::MAX || root == usize::MAX {
            return;
        }
        if table > 1 {
            return;
        }
        let base = (*ht).view_table_base(table);
        if base.is_null() {
            return;
        }
        // L5: `try_with`, never `with`, so a mint racing thread-local
        // teardown returns instead of panicking (the registry is gone then;
        // its `Drop` already aborted every inbox).
        let key = ht as usize;
        let _ = VIEWS.try_with(|r| {
            let reg = &mut r.borrow_mut();
            let Registry {
                by_table, dirty, ..
            } = &mut **reg;
            let Some(st) = by_table.get_mut(&key) else {
                return;
            };
            // M4: no command can reach a pinned table, so this is impossible.
            if st.pinned {
                debug_assert!(false, "touch on a pinned clone");
                return;
            }
            // Match by base pointer, never by table index: a table swap
            // (abort-shrink) can move a block between indices (M5). A
            // `(table, root)` pair is valid only until the next table swap,
            // so every seam touches synchronously at its mint.
            let blk_pos = st
                .blocks
                .iter()
                .position(|b| matches!(b, Some(blk) if !blk.retired && blk.base == base));
            let Some(blk_pos) = blk_pos else { return };
            let (start, n) = {
                let blk = st.blocks[blk_pos].as_ref().unwrap();
                (blk.start, blk.n)
            };
            if root < start || root >= n {
                return;
            }
            if st.blocks[blk_pos].as_ref().unwrap().bit(root) {
                return;
            }
            touch_slot(st, ht, blk_pos, root);
            // D1/D2/D3 site 1: the touched clone may now be flushable and/or
            // complete; its owner's next pump must visit it.
            mark_dirty(dirty, st, key);
        });
    }
}

/// Depth-major walk of one chain: `(depth, position, entry)`. The root
/// bucket is depth 0; positions ascend within each bucket — the same order
/// the copy cursor and the partial coordinates use. Read-only (`*const`).
struct ChainWalk {
    b: *const Bucket,
    depth: usize,
    pos: usize,
}

impl Iterator for ChainWalk {
    type Item = (usize, usize, *mut c_void);
    fn next(&mut self) -> Option<Self::Item> {
        unsafe {
            loop {
                if self.b.is_null() {
                    return None;
                }
                let npos = (*self.b).num_positions();
                while self.pos < npos {
                    let p = self.pos;
                    self.pos += 1;
                    if (*self.b).filled(p) {
                        return Some((self.depth, p, (*self.b).entry(p)));
                    }
                }
                self.b = (*self.b).child();
                self.depth += 1;
                self.pos = 0;
            }
        }
    }
}

/// The live entry at `(depth, pos)` of slot `root` (`None` when the walk ends
/// first). The chain is unchanged while its bit is 0 (I1), so a partial's
/// coordinates always resolve.
unsafe fn walk_to(
    base: *const Bucket,
    root: usize,
    depth: usize,
    pos: usize,
) -> Option<*mut c_void> {
    unsafe {
        let walk = ChainWalk {
            b: base.add(root),
            depth: 0,
            pos: 0,
        };
        for (d, p, e) in walk {
            if (d, p) == (depth, pos) {
                return Some(e);
            }
            if (d, p) > (depth, pos) {
                return None;
            }
        }
        None
    }
}

impl CloneState {
    /// Open a partial on `slot` at `(depth, pos)` for an entry of `total`
    /// item bytes: preallocate `buf` to the full length and charge it
    /// through `Charge` (§2.4). At most one partial is ever open (N1).
    fn open_partial(&mut self, slot: (usize, usize), depth: usize, pos: usize, total: usize) {
        debug_assert!(self.partial.is_none());
        #[cfg(test)]
        if total < PARTIAL_MIN_LEN {
            tests::test_cover_small_partial_open();
        }
        let mut buf = Vec::new();
        buf.reserve_exact(total);
        // M5: charge the allocated capacity (reserve_exact may round up).
        let c = Charge::new(buf.capacity(), &self.clone_bytes);
        self.partial = Some(Partial {
            slot,
            depth,
            pos,
            off: 0,
            buf,
            _c: c,
        });
    }
}

/// Mark slot `(blk_pos, root)` captured: set its bit, fold it out of the
/// `remaining` seal budget, and batch `pending` at `PENDING_ITEM_MAX` (M3).
/// The cursor is the copy path's business and is advanced by the caller.
fn capture_done(st: &mut CloneState, blk_pos: usize, root: usize) {
    // ADR-0010 (c) 4e-2i: count each clone once, on its first capture.
    if !st.touched {
        st.touched = true;
        SN_CLONES_TOUCHED.fetch_add(1, Ordering::Relaxed);
    }
    let run = st.clone_bytes.clone();
    let newly = st.blocks[blk_pos]
        .as_mut()
        .unwrap()
        .set_range(root, root + 1, &run);
    st.remaining -= newly;
    // The captured slot had no open partial (touch clears its own, the copy
    // path only captures a fully walked slot), and an open partial's slot
    // is still uncaptured — so `remaining` never reaches 0 here (§2.3).
    debug_assert!(st.remaining > 0 || st.partial.is_none());
    if st.pending.len() >= PENDING_ITEM_MAX {
        st.flush_pending();
    } else {
        st.recharge_pending();
    }
}

/// Capture slot `(blk_pos, root)` (§2.4, same-slot lemma step 4): copy every
/// entry at or after the resume cursor into `pending`, completing the
/// partial entry from `off` when the partial is on this slot. A partial on
/// any other slot is neither read nor modified (N1, step 5). There is no
/// steal in 1c: a Replace or Delete target at or after `from` is copied, not
/// stolen (steal is 1e). Clears `partial` only when it is on this slot, then
/// captures the slot.
unsafe fn touch_slot(st: &mut CloneState, ht: *mut Hashtable, blk_pos: usize, root: usize) {
    unsafe {
        // ADR-0010 (c) step 4b L1 accounting: one synchronous capture. The two
        // clock reads and the thread-local adds run only on a marked table
        // (a save is active), so the no-save write path pays nothing.
        let capture_start = Instant::now();
        let mut captured_bytes = 0u64;
        let mut captured_entries = 0u64;
        #[cfg(test)]
        tests::test_l1_stall_delay();
        {
            let blk = st.blocks[blk_pos].as_ref().unwrap();
            debug_assert!(!blk.retired && root >= blk.start && root < blk.n);
        }
        let base = {
            let blk = st.blocks[blk_pos].as_ref().unwrap();
            if (*ht).view_table_base(0) == blk.base {
                (*ht).view_table_base(0)
            } else {
                // D6/N9: under Miri the assert is compiled out so a
                // guard-removed build reaches the freed read below
                // (heap-use-after-free) instead of tripping here first;
                // native debug builds keep the early stale-base assert.
                // RED table: `red_block_reuse_aba` (report-fix1.md, LOW-4).
                #[cfg(not(miri))]
                debug_assert!((*ht).view_table_base(1) == blk.base);
                (*ht).view_table_base(1)
            }
        };
        let (item_len, copy_range) = (*ht).view_snapshot_fns();
        let item_len = item_len.unwrap();
        let copy_range = copy_range.unwrap();
        let wx = st.inbox.head.with_expiry;
        // `from` is the partial cursor iff the partial is on this slot;
        // otherwise the chain start (N1).
        let from = st
            .partial
            .as_ref()
            .filter(|p| p.slot == (blk_pos, root))
            .map(|p| (p.depth, p.pos, p.off));
        let mut resume = from;
        let walk = ChainWalk {
            b: base.add(root),
            depth: 0,
            pos: 0,
        };
        for (d, p, e) in walk {
            if let Some((fd, fp, off)) = resume {
                if (d, p) < (fd, fp) {
                    continue;
                }
                // R3 coverage: this touch resumed the open partial.
                #[cfg(test)]
                tests::test_cover_touch_resume();
                // Coordinates are stable while the bit is 0 (I1): the first
                // entry at or after `from` IS the partial entry. A hard check
                // (4c fix round 1 item 9): a mismatch would splice two entries
                // into one record, which no build may do.
                assert_eq!((d, p), (fd, fp));
                let part = st.partial.as_mut().unwrap();
                let total = item_len(e, wx);
                let before = part.buf.len();
                copy_range(e, wx, off, usize::MAX, &mut part.buf);
                captured_bytes = captured_bytes.saturating_add((part.buf.len() - before) as u64);
                part.off += part.buf.len() - before;
                #[cfg(test)]
                tests::test_touch_copy(part.buf.len() - before);
                debug_assert_eq!(part.off, total, "touch completes the partial entry");
                debug_assert_eq!(part.buf.len(), total);
                // Push the completed partial as one whole item, exactly as
                // `advance_partial` does: no second copy through `pending`,
                // and its `Charge` moves with the buffer (R1, §2.6).
                let part = st.partial.take().unwrap();
                st.inbox.push(Item::bytes(part.buf, 1, part._c));
                captured_entries += 1;
                #[cfg(test)]
                tests::test_touch_pending_at_completion(st.pending.len());
                resume = None;
                continue;
            }
            let want = item_len(e, wx);
            // 4c-B B3 (F1(c)): a touch-captured entry ≥ PARTIAL_MIN_LEN is
            // its own exact-size item. It never goes through `pending` and
            // never touches `pending_n`; item order relative to `pending` is
            // free (a completed partial is already pushed out of walk order).
            if want >= PARTIAL_MIN_LEN {
                let mut buf = Vec::new();
                buf.reserve_exact(want);
                let c = Charge::new(buf.capacity(), &st.clone_bytes);
                copy_range(e, wx, 0, usize::MAX, &mut buf);
                debug_assert_eq!(buf.len(), want);
                captured_bytes = captured_bytes.saturating_add(buf.len() as u64);
                #[cfg(test)]
                tests::test_touch_copy(buf.len());
                st.inbox.push(Item::bytes(buf, 1, c));
                captured_entries += 1;
                #[cfg(test)]
                tests::test_pending_high_water(st.pending.len());
                continue;
            }
            st.reserve_pending(want);
            let before = st.pending.len();
            copy_range(e, wx, 0, usize::MAX, &mut st.pending);
            captured_bytes = captured_bytes.saturating_add((st.pending.len() - before) as u64);
            #[cfg(test)]
            tests::test_touch_copy(st.pending.len() - before);
            debug_assert_eq!(st.pending.len() - before, want);
            st.pending_n += 1;
            #[cfg(test)]
            tests::test_pending_high_water(st.pending.len());
            // FQ-2(a): keep `pending` bounded at PENDING_ITEM_MAX inside
            // the loop, not only at slot end / pump end.
            if st.pending.len() >= PENDING_ITEM_MAX {
                st.flush_pending();
            }
            captured_entries += 1;
        }
        // `partial` is `None` here exactly when it was on this slot (N1).
        // L3: O(1) hard check, not `debug_assert`: in release a skipped
        // check would capture a slot whose partial is still open and the
        // pump would later `expect`-panic or seal early.
        assert!(
            st.partial
                .as_ref()
                .is_none_or(|p| p.slot != (blk_pos, root))
        );
        capture_done(st, blk_pos, root);
        record_l1_capture(
            u64::try_from(capture_start.elapsed().as_nanos()).unwrap_or(u64::MAX),
            captured_bytes,
            captured_entries,
        );
    }
}

// ---------------------------------------------------------------------------------------
// Pump (§2.4) and seal
// ---------------------------------------------------------------------------------------

/// Where a pump call originates (ADR-0010 (c) 4b fix1b).
///
/// `Tick` is the event loop's per-iteration pump (`KvStore::snapshot_pump`);
/// `Wait` is an executor wait-loop pump (`pump_in_wait`,
/// `KvStore::snapshot_pump_wait`). The ahead-gated share counts only tick calls
/// made while a clone is open, so the two kinds are reported separately.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PumpSource {
    /// The event loop's per-iteration pump.
    Tick,
    /// An executor wait-loop pump.
    Wait,
}

/// How one head pass ended (4c-A O1).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum HeadEnd {
    /// The CLONE_AHEAD gate closed.
    Gated,
    /// The clone has no open slot and no open partial.
    Drained,
    /// The scan hit the pass deadline: cursor parked, retry with a fresh budget.
    Yielded,
    /// The copy step(s) ran until the pass deadline.
    Deadline,
    /// The head is pinned; the reclaim pass owns it.
    Pinned,
    /// The head left the registry.
    Gone,
}

/// Run the head clone's copy loop until `until` (4c-A O1, 4c-A §1.4).
///
/// The body is the pre-4c head loop: the CLONE_AHEAD check before every step
/// and the deadline check after every step. `dirty` is marked before each copy
/// step (idempotent), so the head's `pending` and completion are seen by the
/// same call's dirty pass.
unsafe fn run_head(
    by_table: &mut HashMap<usize, CloneState>,
    dirty: &mut Vec<usize>,
    head_key: usize,
    until: Instant,
    sleep_once: &mut Option<(bool, u64)>,
    remainder: bool,
) -> HeadEnd {
    // `remainder` only drives a `cfg(test)` probe.
    #[cfg(not(test))]
    let _ = remainder;
    loop {
        let out = match by_table.get_mut(&head_key) {
            None => return HeadEnd::Gone,
            // Step 3: a pinned head is reclaimed below, not copied by the
            // command-path cursor.
            Some(st) if st.pinned => return HeadEnd::Pinned,
            Some(st) => {
                // Backpressure counts bytes about to be flushed too:
                // `copy_step` batches below (M6), so queued alone would
                // understate the head clone.
                if st.inbox.queued_bytes() + st.pending.len() >= CLONE_AHEAD {
                    return HeadEnd::Gated;
                }
                // Site 2: mark before the step so the dirty pass flushes and
                // seals this clone in the same call.
                mark_dirty(dirty, st, head_key);
                #[cfg(test)]
                if remainder {
                    tests::test_head_remainder_step();
                }
                // SAFETY: the head clone's table is live (owned by the
                // keyspace entry while the clone is open).
                unsafe { copy_step(st, until, sleep_once) }
            }
        };
        match out {
            // §6.3: a step that only advanced a partial does not end the pump
            // (M4): keep stepping until the pass deadline or CLONE_AHEAD gate.
            // A scan yield or drain ends the pass.
            CopyOut::Drained => return HeadEnd::Drained,
            CopyOut::Yielded => return HeadEnd::Yielded,
            CopyOut::Advanced | CopyOut::SlotCopied => {}
        }
        if Instant::now() >= until {
            return HeadEnd::Deadline;
        }
    }
}

/// Run copy steps until `deadline`: the head clone gets the first half of the
/// budget, the remainder returns to it under the CLONE_AHEAD gate, the pinned
/// reclaim pass walks pinned clones only in attach order, and the O(dirty) pass
/// flushes and seals clones touched, stepped, retired or adopted since this
/// owner's last pump (4c-A). Returns the elapsed time (N12).
///
/// # Safety
///
/// No keyspace write handle (`ObjWrite`, `HashWrite`, `SetWrite`, `TableMut`
/// or anything minted from one) may be live on this thread, and only clones of
/// `owner` are touched (I14, §2.5, MED-1). The caller must hold the `&mut` of
/// the store that `owner` identifies (all four passes filter on
/// `CloneState::owner`). `pump` reads and rewrites buckets under the registry,
/// so a live handle would defeat the borrow discipline. The safe production
/// entries are `KvStore::snapshot_pump(&mut self, deadline)` /
/// `KvStore::snapshot_pump_wait(&mut self)`; the keyspace-internal wait pump
/// (`keyspace::pump_in_wait`) is `unsafe` and clippy-banned outside the
/// executor wait sites that hold `&mut Db`. Clippy bans the raw call here.
#[allow(dead_code)] // 2a-ii: production callers land there.
pub unsafe fn pump(owner: Owner, deadline: Instant, source: PumpSource) -> Duration {
    // The latch brackets only calls with an open clone (no no-save cost).
    let had_clone = open_count_for(owner) > 0;
    let t0 = Instant::now();
    // ADR-0010 (c) 4c-B B5: the preemption latch reads sit inside the pump's
    // measured window so their cost is charged honestly to pump time (FQ-7).
    #[cfg(all(target_os = "linux", not(miri), target_pointer_width = "64"))]
    let bracket = had_clone.then(PreemptBracket::start);
    // Count tick calls only when a clone was already open at entry: a tick
    // that seals its last clone still counts, but a tick with nothing to pump
    // does not. The tick path also guards on `open_count() > 0`; this keeps
    // the field honest for direct callers (tests).
    let count_tick = source == PumpSource::Tick && had_clone;
    // ADR-0010 (c) step 4e-2h / 4c-B B6: at most one copy step per pump pays
    // the test-only delay. Zero (production) leaves `sleep_once` as `None`, so
    // the step loop only takes a branch.
    let mut sleep_once = copy_step_delay();
    let mut jobs: Vec<BioJob> = Vec::new();
    // 4c-A test probe: by_table lookups in the tail (steps 2 and 4) and the
    // wall time from the end of step 3 (head pass 2) to `elapsed`.
    let mut tail_lookups = 0usize;
    #[cfg(test)]
    let mut tail_start = t0;
    with_registry(|reg| {
        let budget = deadline.saturating_duration_since(t0);
        let head_budget = budget / 2;
        let head_deadline = t0 + head_budget;
        let Registry {
            by_table,
            open,
            dirty,
            pinned,
            ..
        } = reg;
        // MED-1 head pass: the head is the first open clone of THIS owner, not
        // the thread-wide oldest clone.
        let head_key = open
            .iter()
            .copied()
            .find(|key| by_table.get(key).is_some_and(|st| st.owner == owner));
        // FQ-5: `ahead_gated` counts at most once per call.
        let mut ahead_gated = false;
        // Pass 1: the head gets the first half of the budget.
        let end1 = head_key.map(|head_key| {
            // SAFETY: head clone's table is live (owned by the keyspace entry
            // while the clone is open).
            let end = unsafe {
                run_head(
                    by_table,
                    dirty,
                    head_key,
                    head_deadline,
                    &mut sleep_once,
                    false,
                )
            };
            ahead_gated |= end == HeadEnd::Gated;
            end
        });
        // Step 2 (§2.4 pump step 3): pinned reclaim walks use the rest of the
        // budget. O(pinned), in attach order. M-a liveness: the FIRST pinned
        // clone always takes one reclaim step, whatever the deadline; every
        // FURTHER pinned clone checks the deadline first, so a pump with many
        // pinned clones does not take one root step per clone after the
        // deadline (G10 "no pump step exceeds 2 ms").
        #[cfg(test)]
        let reclaim_t0 = Instant::now();
        let mut pinned_seen = false;
        for &(_, key) in pinned.iter() {
            tail_lookups += 1;
            let Some(st) = by_table.get_mut(&key) else {
                debug_assert!(false, "P1: pinned key not in by_table");
                continue;
            };
            if st.owner != owner {
                continue;
            }
            if pinned_seen && Instant::now() >= deadline {
                break;
            }
            // Site 3: the reclaimed clone may be flushable and/or complete.
            mark_dirty(dirty, st, key);
            // SAFETY: the pinned clone's table is exclusively owned by the
            // clone (keyspace unlinked it at adopt).
            unsafe { reclaim_step(st, deadline, &mut jobs, &mut sleep_once) };
            pinned_seen = true;
        }
        #[cfg(test)]
        tests::test_reclaim_ns(reclaim_t0.elapsed());
        // Pass 2 (O1): the remainder returns to the head, under CLONE_AHEAD,
        // iff the deadline has not passed and pass 1 ended Deadline or Yielded.
        if let (Some(head_key), Some(end1)) = (head_key, end1)
            && Instant::now() < deadline
            && matches!(end1, HeadEnd::Deadline | HeadEnd::Yielded)
        {
            let end2 =
                unsafe { run_head(by_table, dirty, head_key, deadline, &mut sleep_once, true) };
            ahead_gated |= end2 == HeadEnd::Gated;
        }
        if ahead_gated && count_tick {
            SN_PUMP_AHEAD_GATED.fetch_add(1, Ordering::Relaxed);
        }
        // End of step 3 (head pass 2): the tail starts here.
        #[cfg(test)]
        {
            tail_start = Instant::now();
        }
        // Step 4: O(dirty) flush + seal predicate, in insertion order, in
        // place, no allocation. Semantically identical to M6 "every pump moves
        // every open clone's pending into its own inbox": `flush_pending` is a
        // no-op unless `pending_n > 0`, and D2 puts every such clone here.
        let mut sealed = Vec::new();
        let mut w = 0;
        for r in 0..dirty.len() {
            let key = dirty[r];
            tail_lookups += 1;
            match by_table.get_mut(&key) {
                None => {} // sealed or aborted since marked
                Some(st) if st.owner != owner => {
                    // Another owner's pump flushes it; keep it queued.
                    dirty[w] = key;
                    w += 1;
                }
                Some(st) if !st.dirty => {} // duplicate visit
                Some(st) => {
                    st.dirty = false;
                    st.flush_pending();
                    if st.is_complete() {
                        #[cfg(debug_assertions)]
                        debug_assert_eq!(st.remaining, st.debug_scan_remaining());
                        sealed.push(key);
                    }
                }
            }
        }
        dirty.truncate(w);
        // Step 5: one map-entry release per distinct sealed run and one
        // `remove_from_open` for the whole batch (O1), so a bulk completion is
        // O(open · log sealed) at worst, with no per-seal allocation.
        if !sealed.is_empty() {
            let mut runs: Vec<RunId> = Vec::new();
            for &key in &sealed {
                if let Some((run, job)) = seal_one_locked(reg, key) {
                    if let Some(job) = job {
                        jobs.push(job);
                    }
                    if !runs.contains(&run) {
                        runs.push(run);
                    }
                }
            }
            for run in runs {
                run_release_if_drained(reg, run);
            }
            reg.remove_from_open(&mut sealed);
        }
        // 4c fix round 1 item 4: a bounded D1-D3 check at pump exit, so a
        // future missed marking site is caught.
        #[cfg(debug_assertions)]
        debug_check_dirty_invariants(reg);
    });
    // Borrow rule (L6): the collected frees/bio handoffs run after the
    // registry borrow is dropped.
    for job in jobs {
        submit_job(job);
    }
    // ADR-0010 (c) 4c-B B5: finish the preemption bracket before `elapsed`, so
    // its reads are charged to the pump call.
    #[cfg(all(target_os = "linux", not(miri), target_pointer_width = "64"))]
    if let Some(b) = bracket {
        b.finish();
    }
    let elapsed = t0.elapsed();
    #[cfg(test)]
    tests::test_pump_tail(tail_lookups, tail_start.elapsed());
    // ADR-0010 (c) 4b: total pump time and the per-call maximum. Only reached
    // with an open clone, so the no-save cost is zero.
    record_pump_call(elapsed, source, count_tick);
    elapsed
}

/// MEDIUM-2: slots scanned between two deadline reads in `find_next_slot`.
/// One bit test is a word load plus shift-and-test (~2-5 ns), so 1024 slots
/// cost ≤ ~5 µs of worst-case overshoot between checks — far below the
/// smallest pump budget (the 200 µs idle tick) — while a clock read (~20 ns)
/// on every slot would dominate a sparse scan. Hence the scan checks the
/// deadline every K slots, not per slot.
const SCAN_DEADLINE_K: usize = 1024;

/// Park the cursor on the next uncaptured slot at or after it.
///
/// Skips missing blocks and retired blocks, jumps straight to `blk.start`
/// (slots below `start` are partition-excluded, H1), skips fully-captured
/// bitmap words 64 slots at a time, and single-steps the remainder. Checks
/// the deadline every [`SCAN_DEADLINE_K`] skipped slots and yields `None`
/// with the cursor parked when it passes; the caller retries with a fresh
/// budget. Returns the slot with the cursor parked on it.
///
/// A `None` with `cursor.0 < 2` is a deadline yield (work remains); a `None`
/// with the cursor past the last block means the clone has no open slot.
fn find_next_slot(st: &mut CloneState, deadline: Instant) -> Option<(usize, usize)> {
    let mut since_check: usize = 0;
    loop {
        let (blk_pos, idx) = st.cursor;
        if blk_pos >= 2 {
            return None;
        }
        let Some(blk) = st.blocks[blk_pos].as_ref() else {
            st.cursor = (blk_pos + 1, 0);
            continue;
        };
        if blk.retired || idx >= blk.n {
            st.cursor = (blk_pos + 1, 0);
            continue;
        }
        // MEDIUM-2: park at `start`, not 0. One-by-one stepping from 0
        // wastes a bit test per excluded slot on a high-`start` (mid-rehash)
        // attach.
        let mut idx = idx.max(blk.start);
        if idx >= blk.n {
            st.cursor = (blk_pos + 1, 0);
            continue;
        }
        // MEDIUM-2: skip fully-captured words 64 slots at a time. A missing
        // bitmap is all-zero (nothing captured yet): `idx` is open.
        if let Some(bits) = blk.bits.as_ref() {
            let span = blk.n - blk.start;
            let mut rel = idx - blk.start;
            // Word-aligned jump: `rel` may start mid-word, so the next
            // candidate is the following word's first slot.
            while rel < span && bits[rel / 64] == u64::MAX {
                rel = ((rel / 64) + 1) * 64;
                since_check += 64;
                if since_check >= SCAN_DEADLINE_K {
                    since_check = 0;
                    if Instant::now() >= deadline {
                        st.cursor = (blk_pos, blk.start + rel.min(span));
                        return None;
                    }
                }
            }
            idx = blk.start + rel.min(span);
            if idx >= blk.n {
                st.cursor = (blk_pos + 1, 0);
                continue;
            }
        }
        // Single-step the at-most-one-word remainder (and the no-bitmap
        // first slot), amortising the clock read the same way.
        if st.blocks[blk_pos].as_ref().unwrap().bit(idx) {
            idx += 1;
            since_check += 1;
            if since_check >= SCAN_DEADLINE_K {
                since_check = 0;
                if Instant::now() >= deadline {
                    st.cursor = (blk_pos, idx);
                    return None;
                }
            }
            st.cursor = (blk_pos, idx);
            continue;
        }
        st.cursor = (blk_pos, idx);
        return Some((blk_pos, idx));
    }
}

/// ADR-0010 (c) 4b: records one copy step's duration on every return path.
/// Only the pump (an open clone) constructs it, so it has no no-save cost.
///
/// ADR-0010 (c) 4e-2b fix1: under `cfg(test)` it also samples the step's wall
/// and thread-CPU time into the bench probe (`tests::step_probe_*`). The probe
/// is armed only by the benchmarks, so ordinary tests pay one thread-local
/// read per step and nothing else; production has no extra field or work.
struct CopyStepTimer {
    start: Instant,
    #[cfg(test)]
    cpu_start: Option<u128>,
}

impl CopyStepTimer {
    fn start() -> Self {
        #[cfg(test)]
        let cpu_start = if tests::step_probe_active() {
            tests::thread_cpu_ns()
        } else {
            None
        };
        Self {
            start: Instant::now(),
            #[cfg(test)]
            cpu_start,
        }
    }
}

impl Drop for CopyStepTimer {
    fn drop(&mut self) {
        let elapsed = self.start.elapsed();
        record_copy_step(elapsed);
        #[cfg(test)]
        if tests::step_probe_active() {
            let cpu = tests::thread_cpu_ns()
                .zip(self.cpu_start)
                .map(|(end, start)| end.saturating_sub(start));
            tests::record_step_sample(elapsed, cpu);
        }
    }
}

/// One copy step's outcome (§2.4, §6.3): a copy step copies at most 64 KiB
/// from one entry. `Advanced` and `SlotCopied` both let the pump continue
/// until its deadline (M4); only `Drained` and `Yielded` end the walk.
enum CopyOut {
    /// The clone has no open slot and no open partial: sealable.
    Drained,
    /// The scan hit the deadline: cursor parked, retry with a fresh budget.
    Yielded,
    /// A partial advanced (possibly completing: pushed as one item with the
    /// walk continued from its position). The pump keeps stepping.
    Advanced,
    /// One slot copied whole, no partial involved. The pump keeps stepping.
    SlotCopied,
}

/// Advance the open partial by at most `PARTIAL_STEP_MAX` bytes (§2.4, §6.3).
/// When it completes, push it as one item (never merged into `pending`) and
/// continue the walk from its position.
///
/// 4c-B B2: `copied` is the step's byte counter. Every byte this writes is
/// added to it before `continue_after` runs, so the walk's check-before sees
/// the partial bytes already copied in this step.
unsafe fn advance_partial(st: &mut CloneState, copied: &mut usize) -> CopyOut {
    unsafe {
        let ht = st.table;
        let (blk_pos, root, depth, pos, off) = {
            let p = st.partial.as_ref().unwrap();
            (p.slot.0, p.slot.1, p.depth, p.pos, p.off)
        };
        {
            let blk = st.blocks[blk_pos].as_ref().unwrap();
            debug_assert!(!blk.retired && root >= blk.start && root < blk.n);
        }
        let (table, base) = {
            let blk = st.blocks[blk_pos].as_ref().unwrap();
            let table = if (*ht).view_table_base(0) == blk.base {
                0
            } else {
                // L2: resolve by base pointer, and prove table 1 really owns
                // the block (same check as `touch_slot`).
                debug_assert_eq!((*ht).view_table_base(1), blk.base);
                1
            };
            (table, (*ht).view_table_base(table))
        };
        let (item_len, copy_range) = (*ht).view_snapshot_fns();
        let item_len = item_len.unwrap();
        let copy_range = copy_range.unwrap();
        let wx = st.inbox.head.with_expiry;
        let e = walk_to(base, root, depth, pos)
            .expect("partial coordinates must resolve: the chain is frozen while its bit is 0");
        let total = item_len(e, wx);
        debug_assert!(off < total);
        let step = (total - off).min(PARTIAL_STEP_MAX);
        let part = st.partial.as_mut().unwrap();
        let before = part.buf.len();
        copy_range(e, wx, off, step, &mut part.buf);
        let wrote = part.buf.len() - before;
        #[cfg(test)]
        tests::test_partial_step(wrote);
        debug_assert_eq!(wrote, step, "snapshot_copy_range must fill the window");
        part.off += wrote;
        *copied += wrote;
        if part.off < total {
            return CopyOut::Advanced;
        }
        debug_assert_eq!(part.buf.len(), total);
        // Complete: push the partial as one item, then continue the walk
        // from its position (§2.4). `copied` already holds `wrote` (4c-B B2).
        #[cfg(test)]
        tests::test_cover_partial_complete();
        let part = st.partial.take().unwrap();
        st.inbox.push(Item::bytes(part.buf, 1, part._c));
        continue_after(st, ht, blk_pos, root, table, depth, pos, copied);
        CopyOut::Advanced
    }
}

/// Copy the rest of slot `(blk_pos, root)` after `(depth, pos)`: whole
/// entries land in `pending`; a huge entry opens a fresh partial and the
/// step yields. When the walk ends, the slot is captured and the cursor
/// advances past it.
#[allow(clippy::too_many_arguments)]
unsafe fn continue_after(
    st: &mut CloneState,
    ht: *mut Hashtable,
    blk_pos: usize,
    root: usize,
    table: usize,
    depth: usize,
    pos: usize,
    copied: &mut usize,
) {
    unsafe {
        let (item_len, copy_range) = (*ht).view_snapshot_fns();
        let item_len = item_len.unwrap();
        let copy_range = copy_range.unwrap();
        let wx = st.inbox.head.with_expiry;
        let base = (*ht).view_table_base(table);
        let walk = ChainWalk {
            b: base.add(root),
            depth: 0,
            pos: 0,
        };
        for (d, p, e) in walk {
            if (d, p) <= (depth, pos) {
                continue;
            }
            let len = item_len(e, wx);
            // 4c-B B2 (F1(b)): check-before. If this step already copied
            // bytes, an entry that would push it past the step bound opens a
            // fresh partial at `off = 0` and the step ends. This branch must
            // come BEFORE the `PARTIAL_MIN_LEN` branch below.
            if *copied > 0 && *copied + len > PARTIAL_STEP_MAX {
                st.open_partial((blk_pos, root), d, p, len);
                return;
            }
            if len >= PARTIAL_MIN_LEN {
                st.open_partial((blk_pos, root), d, p, len);
                return;
            }
            st.reserve_pending(len);
            let before = st.pending.len();
            copy_range(e, wx, 0, usize::MAX, &mut st.pending);
            debug_assert_eq!(st.pending.len() - before, len);
            st.pending_n += 1;
            *copied += len;
            #[cfg(test)]
            tests::test_pending_high_water(st.pending.len());
            // FQ-2(a): keep `pending` bounded at PENDING_ITEM_MAX inside
            // the loop, not only at slot end / pump end.
            if st.pending.len() >= PENDING_ITEM_MAX {
                st.flush_pending();
            }
        }
        capture_done(st, blk_pos, root);
        st.cursor = (blk_pos, root + 1);
    }
}

/// ADR-0010 (c) step 4e-2h / 4c-B B6: pay the test-only copy-step delay at
/// most once per pump call (the `Option` is consumed by the first step, head
/// or reclaim). Busy-spin mode burns CPU on the worker (tagged
/// `executor-test-sleep`); sleep mode is a voluntary block.
fn maybe_delay_copy_step(sleep_once: &mut Option<(bool, u64)>) {
    if let Some((spin, us)) = sleep_once.take() {
        if spin {
            // ADR-0010 (c) 4c-B fix round 1: spin on the thread's own CPU time
            // (`CLOCK_THREAD_CPUTIME_ID`), so an on-CPU busy spin cannot be
            // voided by an off-CPU preemption inside the window (gate-spec
            // v8.4 `cells.G10.negative_proof`: it must FAIL, never VOID). On
            // non-Linux (no thread CPU clock) keep the wall spin; the
            // `thread_preempt` claim is Linux-only.
            #[cfg(all(target_os = "linux", not(miri), target_pointer_width = "64"))]
            {
                if let Some(c0) = preempt::thread_cpu_ns() {
                    let target_ns = us.saturating_mul(1_000);
                    loop {
                        match preempt::thread_cpu_ns() {
                            Some(t) if t.saturating_sub(c0) >= target_ns => return,
                            Some(_) => std::hint::spin_loop(),
                            // A failed read falls through to the wall spin
                            // below so the delay still terminates.
                            None => break,
                        }
                    }
                }
            }
            let t = Instant::now();
            while t.elapsed() < Duration::from_micros(us) {
                std::hint::spin_loop();
            }
        } else {
            std::thread::sleep(Duration::from_micros(us));
        }
    }
}

/// One head-clone copy step (§2.4): advance the partial first (N1), else copy
/// the next 0-bit slot in walk order. An entry ≥ 64 KiB opens a partial and
/// the step returns after its first ≤ 64 KiB; a completed partial is pushed
/// as one item with the walk continued from its position. The pump keeps
/// taking steps until its deadline (M4), so this bound is per step, not per
/// pump.
unsafe fn copy_step(
    st: &mut CloneState,
    deadline: Instant,
    sleep_once: &mut Option<(bool, u64)>,
) -> CopyOut {
    unsafe {
        // ADR-0010 (c) 4b: the per-step bound observed by G10. The guard covers
        // every return path; it is constructed only by the pump. The
        // step-4e-2h test delay is paid inside the guarded window, so it feeds
        // `snapshot_copy_step_max_us` and the enclosing pump call.
        let _step_timer = CopyStepTimer::start();
        maybe_delay_copy_step(sleep_once);
        // 4c-B B2: the step's copied-byte budget, reset per step. Every work
        // return path records it through the test hook.
        let mut copied = 0usize;
        let out = if st.partial.is_some() {
            advance_partial(st, &mut copied)
        } else {
            match find_next_slot(st, deadline) {
                // Drained (cursor past the last block) or deadline yield
                // (cursor parked mid-scan): only the former is done.
                None => {
                    if st.cursor.0 < 2 {
                        CopyOut::Yielded
                    } else {
                        CopyOut::Drained
                    }
                }
                Some((blk_pos, idx)) => copy_slot_at(st, blk_pos, idx, &mut copied),
            }
        };
        #[cfg(test)]
        tests::test_step_bytes(copied);
        out
    }
}

/// Copy slot `(blk_pos, idx)`'s attach chain in walk order: whole entries
/// land in `pending`; an entry ≥ 64 KiB opens a partial and the step returns
/// after its first ≤ 64 KiB` step; when the walk ends the slot is captured.
/// Shared by the head copy cursor and the step-1d reclaim walk.
unsafe fn copy_slot_at(
    st: &mut CloneState,
    blk_pos: usize,
    idx: usize,
    copied: &mut usize,
) -> CopyOut {
    unsafe {
        let ht = st.table;
        {
            let blk = st.blocks[blk_pos].as_ref().unwrap();
            debug_assert!(!blk.retired && idx >= blk.start && idx < blk.n);
        }
        let base = {
            let blk = st.blocks[blk_pos].as_ref().unwrap();
            if (*ht).view_table_base(0) == blk.base {
                (*ht).view_table_base(0)
            } else {
                // L2: same base check as `touch_slot` (table 1 must own it).
                debug_assert_eq!((*ht).view_table_base(1), blk.base);
                (*ht).view_table_base(1)
            }
        };
        let (item_len, copy_range) = (*ht).view_snapshot_fns();
        let item_len = item_len.unwrap();
        let copy_range = copy_range.unwrap();
        let wx = st.inbox.head.with_expiry;
        let walk = ChainWalk {
            b: base.add(idx),
            depth: 0,
            pos: 0,
        };
        for (d, p, e) in walk {
            // Single length call (H1): reserve, stream the borrowed slices
            // straight into `pending`, assert byte-exactness.
            let len = item_len(e, wx);
            // 4c-B B2 (F1(b)): check-before. If this step already copied
            // bytes, an entry that would push it past the step bound opens a
            // fresh partial at `off = 0` and the step ends. This branch must
            // come BEFORE the `PARTIAL_MIN_LEN` branch below.
            if *copied > 0 && *copied + len > PARTIAL_STEP_MAX {
                st.open_partial((blk_pos, idx), d, p, len);
                return CopyOut::Advanced;
            }
            if len >= PARTIAL_MIN_LEN {
                st.open_partial((blk_pos, idx), d, p, len);
                return advance_partial(st, copied);
            }
            st.reserve_pending(len);
            let before = st.pending.len();
            copy_range(e, wx, 0, usize::MAX, &mut st.pending);
            debug_assert_eq!(st.pending.len() - before, len);
            st.pending_n += 1;
            *copied += len;
            #[cfg(test)]
            tests::test_pending_high_water(st.pending.len());
            // FQ-2(a): keep `pending` bounded at PENDING_ITEM_MAX inside
            // the loop, not only at slot end / pump end.
            if st.pending.len() >= PENDING_ITEM_MAX {
                st.flush_pending();
            }
        }
        capture_done(st, blk_pos, idx);
        st.cursor = (blk_pos, idx + 1);
        CopyOut::SlotCopied
    }
}

// ---------------------------------------------------------------------------------------
// Reclaim walk (§2.4, step 1d)
// ---------------------------------------------------------------------------------------

/// Small-entry pointers batched into one bio job (`Job::Entries`), at most
/// 4096 per job (§2.4 H3).
const ENTRIES_PER_JOB: usize = 4096;

/// Hand `ptrs` (summing `bytes` of `snapshot_entry_usage`) to bio, moving the
/// bytes out of the pin first. Runs under the registry borrow; the actual
/// submit happens after it (see `pump`).
unsafe fn queue_entries(
    st: &mut CloneState,
    ht: *mut Hashtable,
    ptrs: Vec<*mut c_void>,
    bytes: usize,
    jobs: &mut Vec<BioJob>,
) {
    if ptrs.is_empty() {
        return;
    }
    if let Some(pin) = st.pin.as_mut() {
        pin.shrink(bytes);
    }
    let free = unsafe { (*ht).view_entry_destructor() }
        .expect("a reclaimable table type needs an entry destructor");
    // M5/M1: the pointer Vec is still live in the job until bio frees it, so
    // charge its CAPACITY alongside the entry payload bytes. `flush_small`
    // discharges the batch's own charge after taking the Vec; this re-charges
    // the same allocation for the in-flight job.
    let ptr_bytes = ptrs.capacity() * std::mem::size_of::<*mut c_void>();
    jobs.push(BioJob::Entries(EntriesFree {
        ptrs,
        free,
        charge: Charge::new(bytes.saturating_add(ptr_bytes), &st.clone_bytes),
    }));
}

/// Small-entry pointers accumulated across roots within one `reclaim_step`
/// call (§2.4 H3). A per-root batch would create one `Job::Entries` per root;
/// this batch flushes at `ENTRIES_PER_JOB` and once at the end of the call.
struct SmallBatch {
    ptrs: Vec<*mut c_void>,
    bytes: usize,
    /// M5: charge the pointer Vec's CAPACITY, not its length. The charge
    /// lives for one `reclaim_step` call and is discharged when it drops (or
    /// when `flush_small` empties the Vec).
    charge: Option<Charge>,
    run: Arc<AtomicUsize>,
}

impl SmallBatch {
    fn new(run: &Arc<AtomicUsize>) -> SmallBatch {
        SmallBatch {
            ptrs: Vec::new(),
            bytes: 0,
            charge: None,
            run: Arc::clone(run),
        }
    }

    /// Push one pointer, recharging the Vec capacity when it grows.
    fn push(&mut self, ptr: *mut c_void) {
        let cap0 = self.ptrs.capacity();
        self.ptrs.push(ptr);
        if self.ptrs.capacity() != cap0 {
            let bytes = self.ptrs.capacity() * std::mem::size_of::<*mut c_void>();
            self.charge = Some(Charge::new(bytes, &self.run));
        }
    }
}

/// Hand the accumulated small entries to bio, if any. Runs under the registry
/// borrow; the actual submit happens after it (see `pump`).
unsafe fn flush_small(st: &mut CloneState, batch: &mut SmallBatch, jobs: &mut Vec<BioJob>) {
    if batch.ptrs.is_empty() {
        return;
    }
    let ptrs = std::mem::take(&mut batch.ptrs);
    // M5/M1: the batch charge covered the Vec while it was being built; the
    // taken Vec is still live in the job, so `queue_entries` re-charges its
    // capacity there. Discharge the batch's copy now (the Vec is empty).
    batch.charge = None;
    let bytes = batch.bytes;
    batch.bytes = 0;
    let ht = st.table;
    // SAFETY: the walk unlinked these entries and none is reachable again.
    unsafe { queue_entries(st, ht, ptrs, bytes, jobs) };
}

/// Drain one root: unlink every entry through `BucketMut::drain`, free child
/// blocks inline (64 B each), shrink the pin, and add the entries to the
/// step-wide batch (huge entries go to their own job).
unsafe fn reclaim_drain_root(
    st: &mut CloneState,
    table: usize,
    root: usize,
    jobs: &mut Vec<BioJob>,
    small: &mut SmallBatch,
) {
    unsafe {
        let ht = st.table;
        let mut entries: Vec<*mut c_void> = Vec::new();
        let children;

        {
            let mut chain = ChainMut::for_reclaim(&*st, ht, table, root);
            let mut b = chain.root();
            children = b.drain(ht, table, &mut entries);
        }
        // M5/M1: the per-root pointer Vec is live until the loop below hands
        // its elements to `small` or a huge-entry job, so charge its capacity
        // for that window instead of leaving it invisible to back-pressure.
        let _entries_charge = (entries.capacity() != 0).then(|| {
            Charge::new(
                entries.capacity() * std::mem::size_of::<*mut c_void>(),
                &st.clone_bytes,
            )
        });
        if children != 0
            && let Some(pin) = st.pin.as_mut()
        {
            pin.shrink(children * std::mem::size_of::<Bucket>());
        }
        let usage_fn = (*ht).view_snapshot_entry_usage();
        for e in entries {
            let usage = usage_fn.map(|f| f(e as *const c_void)).unwrap_or(0);
            if usage >= PARTIAL_MIN_LEN {
                // H3: a huge entry goes to bio whole, one job.
                queue_entries(st, ht, vec![e], usage, jobs);
            } else {
                small.push(e);
                small.bytes += usage;
                if small.ptrs.len() >= ENTRIES_PER_JOB {
                    flush_small(st, small, jobs);
                }
            }
        }
    }
}

/// One reclaim-walk step. It visits every root of both live blocks — post-
/// attach blocks and B0 roots below `start` included. A 0-bit attach slot is
/// copied first (resuming its open partial, if any); every root is then
/// drained. A call always performs at least one root step (the pump calls the
/// first pinned clone whatever the deadline, for liveness), then runs until
/// `deadline`, a partial step, or completion.
///
/// Small entries are batched across every root visited by this call, then
/// flushed once before returning, so no unlinked pointer outlives the pump.
unsafe fn reclaim_step(
    st: &mut CloneState,
    deadline: Instant,
    jobs: &mut Vec<BioJob>,
    sleep_once: &mut Option<(bool, u64)>,
) -> CopyOut {
    let mut small = SmallBatch::new(&st.clone_bytes);
    let out = unsafe { reclaim_step_inner(st, deadline, jobs, &mut small, sleep_once) };
    // SAFETY: the walk owns every pointer in the batch.
    unsafe { flush_small(st, &mut small, jobs) };
    out
}

unsafe fn reclaim_step_inner(
    st: &mut CloneState,
    deadline: Instant,
    jobs: &mut Vec<BioJob>,
    small: &mut SmallBatch,
    sleep_once: &mut Option<(bool, u64)>,
) -> CopyOut {
    unsafe {
        let ht = st.table;
        loop {
            // ADR-0010 (c) 4b H3: every pinned-reclaim loop iteration (a
            // `copy_slot_at`, an `advance_partial` or a `reclaim_drain_root`)
            // feeds `snapshot_copy_step_max_us`, so the max covers reclaim
            // work as well as the command-path copy steps. The timer drops on
            // every `continue`/return below. The step-4e-2h test delay is paid
            // inside the timer when this is the pump's first step.
            let _step_timer = CopyStepTimer::start();
            maybe_delay_copy_step(sleep_once);
            // M-a: no top-of-loop deadline check. The pump calls the first
            // pinned clone unconditionally so it always makes one step; the
            // post-step checks below then bound this call to that one step
            // when the deadline has already passed.
            let Some((table, root)) = st.reclaim else {
                return CopyOut::Drained;
            };
            if table >= 2 {
                return CopyOut::Drained;
            }
            let exp = (*ht).view_table_exp(table);
            if exp < 0 {
                st.reclaim = Some((table + 1, 0));
                continue;
            }
            let n = num_buckets(exp);
            if root >= n {
                st.reclaim = Some((table + 1, 0));
                continue;
            }
            let base = (*ht).view_table_base(table);
            // Only a non-retired attach block still holds attach slots (I8).
            let blk_pos = st
                .blocks
                .iter()
                .position(|b| matches!(b, Some(blk) if !blk.retired && blk.base == base));
            let copy_now = blk_pos.is_some_and(|bp| {
                let blk = st.blocks[bp].as_ref().unwrap();
                root >= blk.start && root < blk.n && !blk.bit(root)
            });
            if copy_now {
                let bp = blk_pos.unwrap();
                // 4c-B B2: one step's copied-byte budget per loop iteration
                // that copies, with the same test hook as the head path.
                let mut copied = 0usize;
                if st.partial.is_some() {
                    // M1: the partial is NOT necessarily on the slot the
                    // walk is visiting. Reclaim visits table order (0 then
                    // 1), while the head cursor walked block order; an
                    // abort-shrink swaps the tables, so a partial opened on
                    // B0 before the swap lives on the block now reached as
                    // table 1. The partial is advanced regardless of which
                    // root reclaim is visiting (§4 step 7: "a slot with bit
                    // 0 is copied, resuming its partial, before it is
                    // drained"), then the current slot is re-evaluated. The
                    // partial's own slot stays uncaptured in the not-yet-
                    // visited table, so it is neither lost nor double
                    // emitted.
                    #[cfg(test)]
                    tests::test_cover_reclaim_partial();
                    advance_partial(st, &mut copied);
                } else {
                    copy_slot_at(st, bp, root, &mut copied);
                }
                #[cfg(test)]
                tests::test_step_bytes(copied);
                #[cfg(test)]
                tests::test_cover_reclaim_step();
                if Instant::now() >= deadline {
                    return CopyOut::Yielded;
                }
                // Re-evaluate: either the slot is captured (drain it next) or
                // a partial is open (advance it next).
                continue;
            }
            // L-3 defence in depth: an attach-block root is drained only when
            // its bit is set, so no open partial may point at it. A missed
            // partial would make the drain free an entry the record still
            // owes; turn a hypothetical release-build UAF into a panic.
            if let Some(bp) = blk_pos {
                assert!(
                    st.partial.as_ref().is_none_or(|p| p.slot != (bp, root)),
                    "reclaim drain of {bp}/{root} with an open partial on the same slot"
                );
            }
            reclaim_drain_root(st, table, root, jobs, small);
            st.reclaim = Some((table, root + 1));
            #[cfg(test)]
            tests::test_cover_reclaim_step();
            if Instant::now() >= deadline {
                return CopyOut::Yielded;
            }
        }
    }
}

/// Seal one clone: flush, mark sealed, clear the marker, drop the state.
/// Returns the run when a clone was sealed (the caller releases the map
/// entry). Does NOT touch `open`: callers rebuild it once via
/// `remove_from_open` (the pump batch and `seal_locked`), O1.
fn seal_one_locked(reg: &mut Registry, key: usize) -> Option<(RunId, Option<BioJob>)> {
    let mut st = reg.by_table.remove(&key)?;
    // P1: a sealed pinned clone leaves the reclaim set. `dirty` is never edited
    // on removal; a stale key is skipped when `by_table.get_mut` returns None.
    if st.pinned {
        reg.pinned.remove(&(st.seq, key));
    }
    reg.remove_open_counts(st.owner, st.run);
    // L4: the seal predicate is the O(1) `remaining` budget (§2.3). A
    // premature seal would silently truncate the record (only the 2a
    // writer check would alarm), so seal asserts completeness; callers
    // must pump to completion or abort instead.
    assert!(
        st.is_complete(),
        "seal on an incomplete clone (remaining {})",
        st.remaining
    );
    #[cfg(debug_assertions)]
    if st.pinned {
        debug_assert_eq!(st.remaining, 0);
        debug_assert!(st.reclaim == Some((2, 0)));
    }
    // 1d-ii M-b: at seal the remaining pin is exactly the table's own usage
    // (every entry and child has been reclaimed). "The pin reaches 0" alone
    // proves nothing because a `Charge` discharges on drop, so the proptest
    // checks the real value here before the remainder is handed to bio.
    #[cfg(test)]
    if let Some(pin) = st.pin.as_ref() {
        // SAFETY: the pinned clone still owns a live table here.
        let mem = unsafe { super::hashtable_mem_usage(st.table) };
        assert_eq!(
            pin.bytes(),
            mem,
            "seal-time pin must equal hashtable_mem_usage"
        );
    }
    let run = st.run;
    st.flush_pending();
    st.inbox.seal();
    unsafe {
        (*st.table).view_unmark();
    }
    MARKED
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .remove(&key);
    if reg.by_table.is_empty() {
        policy_release();
    }
    // §2.4: a pinned clone's remainder (header + root blocks + metadata)
    // goes to bio with the remaining pin Charge. Taking the pin first means
    // `CloneState::drop` frees nothing; the handoff runs after the registry
    // borrow is dropped (borrow rule, L6).
    let job = st.pin.take().map(|charge| {
        BioJob::Table(TableFree {
            table: st.table,
            free: super::hashtable_release,
            charge,
        })
    });
    drop(st);
    Some((run, job))
}

/// Seal a clone known to be in the registry: flush, mark sealed, clear the
/// marker, drop the state, and return the pinned remainder's bio job for the
/// caller to submit after the borrow.
fn seal_locked(reg: &mut Registry, key: usize) -> Option<BioJob> {
    let (run, job) = seal_one_locked(reg, key)?;
    run_release_if_drained(reg, run);
    // 4c fix round 1: use the same O(sealed) removal as the pump batch, not
    // the O(open) `sync_open` (which is now abort-only).
    reg.remove_from_open(&mut [key]);
    job
}

/// Seal the open clone on `ht` (flush + seal + detach).
#[allow(dead_code)] // 1b driver: production callers land in step 2a.
pub(crate) unsafe fn seal(ht: *mut Hashtable) {
    unsafe {
        if !Hashtable::view_is_marked(ht) {
            return;
        }
        // L5: `try_with`, never `with` (see `touch_cold`).
        let job = VIEWS
            .try_with(|r| seal_locked(&mut r.borrow_mut(), ht as usize))
            .ok()
            .flatten();
        if let Some(job) = job {
            submit_job(job);
        }
    }
}

/// Abort every clone of `run`: abort the inbox, clear the marker, drop the
/// state. Never waits (C1). Idempotent and teardown-safe (no registry after
/// TLS teardown is a no-op).
pub fn abort_run(run: RunId) {
    abort_impl(Some(run), None);
}

/// Abort every clone of `run` and record `reason` on each inbox (R2-a): the
/// writer surfaces e.g. "retire with partial".
pub fn abort_run_with_reason(run: RunId, reason: &'static str) {
    abort_impl(Some(run), Some(reason));
}

/// Abort **every** clone on this thread, whatever its run (C1 after MOVE).
///
/// Db-level flush, flush_async, swap and abort call this unconditionally: a
/// marked table may have been MOVEd into a different `Db` (and so a different
/// run id, or none), and the thread-local registry is the only place that
/// knows about it. The cost is that flushing one store on a thread aborts
/// another store's clones: that is the FLUSH-kills-the-save rule anyway.
/// Idempotent and teardown-safe.
pub fn abort_all() {
    abort_impl(None, None);
}

fn abort_impl(filter: Option<RunId>, reason: Option<&'static str>) {
    let mut states: Vec<CloneState> = Vec::new();
    let mut items: Vec<Item> = Vec::new();
    // L5/§13: `try_with`, never `with` — `Db::drop` can run during TLS
    // teardown, where `Registry::drop` has already aborted every clone.
    let _ = VIEWS.try_with(|r| {
        let reg = &mut r.borrow_mut();
        let victims: Vec<usize> = reg
            .by_table
            .iter()
            .filter(|(_, st)| filter.is_none_or(|run| st.run == run))
            .map(|(k, _)| *k)
            .collect();
        if victims.is_empty() {
            return;
        }
        let mut runs: Vec<RunId> = Vec::new();
        for key in victims {
            if let Some(st) = reg.by_table.remove(&key) {
                // P1: an aborted pinned clone leaves the reclaim set.
                if st.pinned {
                    reg.pinned.remove(&(st.seq, key));
                }
                reg.remove_open_counts(st.owner, st.run);
                // ADR §2.5 I14 / L2: abort has no steal resolution; a live
                // steal handle would outlive the clone's record.
                debug_assert_eq!(st.steals_out, 0, "abort with live steals");
                if !runs.contains(&st.run) {
                    runs.push(st.run);
                }
                match reason {
                    Some(reason) => st.inbox.abort_with(reason),
                    None => st.inbox.abort(),
                }
                unsafe {
                    (*st.table).view_unmark();
                }
                MARKED
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&key);
                // L-a: take the queued items while the inbox lock still
                // serialises the writer. Dropping only the state's `Arc` would
                // free them inline on the executor once the last `Arc` went.
                items.extend(st.inbox.take_items());
                // L6/L7: drop outside the registry borrow. `CloneState::drop`
                // hands a pinned table's remainder to bio (or frees inline).
                states.push(st);
            }
        }
        if reg.by_table.is_empty() {
            // Exactly one hold was taken at the empty→open transition in
            // `attach`; release our own hold (L1). Never zero another run's
            // hold count: step 2a adds a per-run server hold on this thread.
            policy_release();
        }
        // N6: one map-entry release per aborted run and one `open` rebuild for
        // the whole batch, not one O(open) retain per victim.
        for run in runs {
            run_release_if_drained(reg, run);
        }
        reg.sync_open();
    });
    drop(states);
    submit_clone_items(items);
}

// ---------------------------------------------------------------------------------------
// Retire (§2.4) and marked-table lifecycle (§3.1(4))
// ---------------------------------------------------------------------------------------

/// Mark every remaining slot of block `t` captured without reading buckets:
/// the caller guarantees the block is empty (`used == 0 && child_buckets == 0`).
/// Runs inside `free_root_block` before every root free of a marked table.
/// M4: `retired` alone is the guard (every reader short-circuits on it), so
/// `retire` never allocates the bitmap and drops any existing bitmap charge
/// (an `n-start`-bit charge with no readers would otherwise sit until seal for
/// nothing). The block's still-uncaptured slots leave the `remaining` budget.
///
/// M8: a partial on this block is a hard error (an empty block holds no
/// entries, so this cannot happen). Debug builds assert; release builds
/// `abort_run`, record "retire with partial" and return so the free can
/// proceed (the snapshot is failed in 2a).
pub(crate) unsafe fn retire(ht: *mut Hashtable, t: usize) {
    unsafe {
        if !Hashtable::view_is_marked(ht) {
            return;
        }
        let base = (*ht).view_table_base(t);
        // Decided under one borrow, applied after it: the M8 abort must not
        // run while the registry is borrowed (it borrows it too), and L5
        // needs `try_with` (no panic during thread-local teardown).
        enum RetireOp {
            Skip,
            Fold {
                blk_pos: usize,
                unset: usize,
            },
            #[cfg(not(debug_assertions))]
            HardError(RunId),
        }
        let op = VIEWS
            .try_with(|r| {
                let reg = &mut r.borrow_mut();
                let Some(st) = reg.by_table.get_mut(&(ht as usize)) else {
                    return RetireOp::Skip;
                };
                let Some(blk_pos) = st
                    .blocks
                    .iter()
                    .position(|b| matches!(b, Some(blk) if !blk.retired && blk.base == base))
                else {
                    return RetireOp::Skip;
                };
                // M8, before the emptiness assert (an open partial implies
                // entries, so the emptiness assert would fire first and hide
                // this path).
                if st.partial.as_ref().is_some_and(|p| p.slot.0 == blk_pos) {
                    debug_assert!(false, "retire with partial");
                    #[cfg(not(debug_assertions))]
                    return RetireOp::HardError(st.run);
                }
                // L4: `retire` runs only under `free_root_block` on an empty
                // block; a non-empty retire would silently drop pre-image
                // bytes, so this is a hard `assert!`, not a `debug_assert!`.
                assert!(
                    (*ht).view_block_counts(t) == (0, 0),
                    "retire on a non-empty block"
                );
                let unset = unset_slots(st.blocks[blk_pos].as_ref().unwrap());
                RetireOp::Fold { blk_pos, unset }
            })
            .unwrap_or(RetireOp::Skip);
        match op {
            RetireOp::Skip => {}
            #[cfg(not(debug_assertions))]
            RetireOp::HardError(run) => {
                // R2-a: record the reason in the inbox (the writer reports
                // "clone aborted: retire with partial") instead of writing to
                // stderr, which can panic inside a rehash free. After the
                // abort the clone is gone and the view is unmarked, so
                // nothing is corrupt and the free may proceed.
                abort_run_with_reason(run, "retire with partial");
                return;
            }
            RetireOp::Fold { blk_pos, unset } => {
                let key = ht as usize;
                let _ = VIEWS.try_with(|r| {
                    let reg = &mut r.borrow_mut();
                    let Registry {
                        by_table, dirty, ..
                    } = &mut **reg;
                    let Some(st) = by_table.get_mut(&key) else {
                        return;
                    };
                    let Some(blk) = st.blocks[blk_pos].as_mut() else {
                        return;
                    };
                    if blk.retired {
                        return;
                    }
                    st.remaining = st.remaining.saturating_sub(unset);
                    blk.bits = None;
                    blk.bits_c = None;
                    blk.retired = true;
                    // Site 4: a retire can complete a clone; the owner's next
                    // pump must seal it (D3).
                    mark_dirty(dirty, st, key);
                });
            }
        }
    }
}

/// Marked-release dispatch (§3.1(4)). A local mark is adopted by its clone
/// (step 1d); an orphan mark is cleared and freed normally.
pub(crate) enum MarkedRelease {
    /// Owned here: adopt the table for the clone; the caller must NOT free.
    AdoptLocal,
    /// Orphan mark (no local owner, no cold-path entry): clear and free.
    Orphan,
    /// Another thread owns it: fail immediately.
    Foreign,
}

pub(crate) unsafe fn classify_marked_release(ht: *mut Hashtable) -> MarkedRelease {
    unsafe {
        if !Hashtable::view_is_marked(ht) {
            return MarkedRelease::Orphan;
        }
        // After TLS teardown `VIEWS` is gone (L2): fall back to the orphan
        // path instead of panicking. The orphan design assumes release
        // happens before teardown or on another thread.
        let owned = VIEWS
            .try_with(|r| r.borrow().by_table.contains_key(&(ht as usize)))
            .unwrap_or(false);
        if owned {
            return MarkedRelease::AdoptLocal;
        }
        if MARKED
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains_key(&(ht as usize))
        {
            return MarkedRelease::Foreign;
        }
        MarkedRelease::Orphan
    }
}

/// Whether defrag may rewrite this table's blocks: never while marked (1b).
pub(crate) unsafe fn defrag_allowed(ht: *mut Hashtable) -> bool {
    unsafe { !Hashtable::view_is_marked(ht) }
}

/// Whether `ht` carries the clone marker (read-only, acquire atomic).
///
/// Keyspace consults this in `should_free_async` (§5.2): a marked table must
/// stay on the executor path so its owner can `adopt` it; a bio-side release
/// of a still-marked table is a `Foreign` panic.
///
/// # Safety
/// `ht` is a live table (or null, which is not marked). Only reads the marker.
pub unsafe fn hashtable_is_marked(ht: *const Hashtable) -> bool {
    // SAFETY: by the contract; only the marker byte is read.
    unsafe { !ht.is_null() && Hashtable::view_is_marked(ht) }
}

/// `hashtable_empty` on a marked table fails immediately (§3.1(4)).
pub(crate) unsafe fn check_empty_allowed(ht: *mut Hashtable) {
    unsafe {
        assert!(
            !Hashtable::view_is_marked(ht),
            "hashtable_empty on a marked table (ADR-0010 (c) §3.1(4))"
        );
    }
}

// ---------------------------------------------------------------------------------------
// HashtableType snapshot vtable (§2.1)
// ---------------------------------------------------------------------------------------

/// Wire the snapshot item functions into a table type (step 1b + keyspace glue).
pub fn snapshot_vtable_hash(ty: &mut HashtableType) {
    ty.snapshot_item_len = Some(hash_snapshot_item_len);
    ty.snapshot_copy_range = Some(hash_snapshot_copy_range);
}

/// Wire the set-member snapshot functions into a table type.
pub fn snapshot_vtable_set(ty: &mut HashtableType) {
    ty.snapshot_item_len = Some(set_snapshot_item_len);
    ty.snapshot_copy_range = Some(set_snapshot_copy_range);
}

/// Hash-entry item functions as plain vtable entries (keyspace names these in
/// its static initializers, where `&mut` statics are denied).
pub fn hash_snapshot_item_len(e: *mut c_void, with_expiry: bool) -> usize {
    HashItem::item_len(e, with_expiry)
}

/// Hash-entry item functions as plain vtable entries (keyspace names these in
/// its static initializers, where `&mut` statics are denied).
pub fn hash_snapshot_copy_range(
    e: *mut c_void,
    with_expiry: bool,
    off: usize,
    max: usize,
    out: &mut Vec<u8>,
) {
    HashItem::copy_range(e, with_expiry, off, max, out);
}

/// Set-member item functions as plain vtable entries (keyspace names these in
/// its static initializers, where `&mut` statics are denied).
pub fn set_snapshot_item_len(e: *mut c_void, with_expiry: bool) -> usize {
    SetItem::item_len(e, with_expiry)
}

/// Set-member item functions as plain vtable entries (keyspace names these in
/// its static initializers, where `&mut` statics are denied).
pub fn set_snapshot_copy_range(
    e: *mut c_void,
    with_expiry: bool,
    off: usize,
    max: usize,
    out: &mut Vec<u8>,
) {
    SetItem::copy_range(e, with_expiry, off, max, out);
}

// ---------------------------------------------------------------------------------------
// Step-1b tests: Appendix A REDs, the item format and the exactly-once proptest
// ---------------------------------------------------------------------------------------

#[cfg(test)]
#[allow(clippy::disallowed_methods)]
// Test driver: builds tables with the bare-ht insert (unattached, view == 0)
// and mints witnesses through the `__mint` seams — the sanctioned test/oracle
// paths. Pinned in scripts/ci-1a-seams.allowlist (§D).
mod tests {
    use super::super::{
        ChainMut, HASHTABLE_ITER_SAFE, Hashtable, HashtableIterator, HashtableType, Intent,
        ResizePolicy, TableMut, Target, hashtable_add, hashtable_chained_buckets,
        hashtable_cleanup_iterator, hashtable_create, hashtable_delete, hashtable_expand,
        hashtable_find, hashtable_find_mut, hashtable_find_position_for_insert,
        hashtable_init_iterator, hashtable_insert_at_position, hashtable_mem_usage, hashtable_next,
        hashtable_pop, hashtable_release, hashtable_replace_reallocated_entry,
        hashtable_set_resize_policy, hashtable_size, is_rehashing, test_abort_shrink_swaps,
        test_pause_rehash, test_resume_rehash,
    };
    use super::{
        CloneHead, LEGACY_OWNER, PumpSource, SetItem, U64Item, abort_all, abort_run, attach,
        attach_in, attached_buckets_total, attached_bytes_total, attached_clone_count,
        attached_entries_total, l1_command_begin, l1_command_end, new_owner, new_run, next_run_id,
        open_count, open_count_for, pump as view_pump, reset_snapshot_metrics, seal,
        snapshot_metrics, take_iter_snapshot_activity, take_iter_snapshot_activity_ns,
    };

    /// Test wrapper: the production `pump` is `unsafe` (I14); the encodings
    /// tests own their tables and hold no keyspace handle. Legacy `attach`
    /// clones carry `LEGACY_OWNER`, so the wrapper pumps that owner.
    fn pump(deadline: Instant) -> Duration {
        unsafe { view_pump(LEGACY_OWNER, deadline, PumpSource::Tick) }
    }

    /// Test wrapper for an executor wait-loop pump (ADR-0010 (c) 4b fix1b).
    fn pump_wait(deadline: Instant) -> Duration {
        unsafe { view_pump(LEGACY_OWNER, deadline, PumpSource::Wait) }
    }
    use crate::entry::{self, EXPIRY_NONE, Entry, Mstime, OwnedEntry, entry_create, entry_free};
    use std::cell::RefCell;
    use std::ffi::c_void;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    // --- per-step wall/CPU probe (ADR-0010 (c) 4e-2b fix1) ------------------------------
    //
    // `CopyStepTimer` (the production step timer) arms this only from the
    // benchmarks. It is per-thread: the benches run on the test thread, which
    // is also the pumping thread. No production build compiles this module.

    /// One copy step's sampled wall and thread-CPU time, in microseconds.
    #[derive(Clone, Copy, Debug)]
    pub(crate) struct StepSample {
        pub wall_us: u64,
        pub cpu_us: Option<u64>,
    }

    thread_local! {
        static STEP_PROBE: RefCell<Option<Vec<StepSample>>> = const { RefCell::new(None) };
    }

    /// True while a benchmark is collecting step samples.
    pub(crate) fn step_probe_active() -> bool {
        STEP_PROBE.with(|p| p.borrow().is_some())
    }

    /// Begin collecting step samples on this thread (drops any previous run).
    pub(crate) fn step_probe_start() {
        STEP_PROBE.with(|p| *p.borrow_mut() = Some(Vec::new()));
    }

    /// Stop collecting and return the samples taken since `step_probe_start`.
    pub(crate) fn step_probe_take() -> Vec<StepSample> {
        STEP_PROBE.with(|p| p.borrow_mut().take().unwrap_or_default())
    }

    /// Fold one step of `wall` time (and CPU time when the OS provides it) into
    /// the probe. Called from `CopyStepTimer::drop`.
    pub(crate) fn record_step_sample(wall: Duration, cpu: Option<u128>) {
        if !step_probe_active() {
            return;
        }
        let wall_us = u64::try_from(wall.as_nanos()).unwrap_or(u64::MAX) / 1_000;
        let cpu_us = cpu.map(|ns| u64::try_from(ns).unwrap_or(u64::MAX) / 1_000);
        STEP_PROBE.with(|p| {
            if let Some(samples) = p.borrow_mut().as_mut() {
                samples.push(StepSample { wall_us, cpu_us });
            }
        });
    }

    /// This thread's accumulated CPU time, in nanoseconds, via
    /// `CLOCK_THREAD_CPUTIME_ID` on Linux. On other platforms (and under Miri)
    /// it returns `None`, and the bench reports wall time only.
    #[cfg(all(not(miri), target_os = "linux"))]
    pub(crate) fn thread_cpu_ns() -> Option<u128> {
        #[repr(C)]
        struct Timespec {
            tv_sec: i64,
            tv_nsec: i64,
        }
        // Declared directly: encodings has no `libc` dependency and the brief
        // forbids a new crates.io dependency. `clock_gettime` is in libc(7).
        unsafe extern "C" {
            fn clock_gettime(clockid: i32, tp: *mut Timespec) -> i32;
        }
        const CLOCK_THREAD_CPUTIME_ID: i32 = 3;
        let mut ts = Timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        // SAFETY: `ts` is a valid, writable `timespec` for the duration of the call.
        let rc = unsafe { clock_gettime(CLOCK_THREAD_CPUTIME_ID, &mut ts) };
        if rc != 0 {
            return None;
        }
        Some((ts.tv_sec as u128) * 1_000_000_000 + (ts.tv_nsec as u128))
    }

    #[cfg(not(all(not(miri), target_os = "linux")))]
    pub(crate) fn thread_cpu_ns() -> Option<u128> {
        None
    }

    // --- u64 entries (key == value) -----------------------------------------------------

    fn u64_key(entry: *const c_void) -> *const c_void {
        entry
    }
    fn u64_hash(key: *const c_void) -> u64 {
        unsafe {
            super::super::hashtable_gen_hash_function(std::slice::from_raw_parts(
                key as *const u8,
                8,
            ))
        }
    }
    fn u64_cmp(a: *const c_void, b: *const c_void) -> i32 {
        unsafe { (*(a as *const u64) != *(b as *const u64)) as i32 }
    }
    fn u64_free(entry: *mut c_void) {
        unsafe { drop(Box::from_raw(entry as *mut u64)) };
    }
    fn u64_type() -> HashtableType {
        HashtableType {
            entry_get_key: Some(u64_key),
            hash_function: Some(u64_hash),
            key_compare: Some(u64_cmp),
            entry_destructor: Some(u64_free),
            snapshot_item_len: Some(U64Item::item_len),
            snapshot_copy_range: Some(U64Item::copy_range),
            ..HashtableType::default()
        }
    }
    fn mk(v: u64) -> *mut c_void {
        Box::into_raw(Box::new(v)) as *mut c_void
    }
    fn key_of(v: u64) -> (*mut u64, *const c_void) {
        let b = Box::into_raw(Box::new(v));
        (b, b as *const c_void)
    }

    /// Move a raw table pointer to a test thread without an int-to-pointer
    /// cast (`-Zmiri-strict-provenance` rejects those). Tests only: the owner
    /// keeps the pointee live and the wrapper is `Copy` so both sides can use
    /// the same provenance.
    #[derive(Clone, Copy)]
    struct SendPtr(*mut Hashtable);
    // SAFETY: test-only; the owning test keeps the table alive and joins the
    // thread before it frees or reuses the table.
    unsafe impl Send for SendPtr {}
    impl SendPtr {
        fn get(self) -> *mut Hashtable {
            self.0
        }
    }

    fn new_u64_ht(ty: *mut HashtableType) -> *mut Hashtable {
        // NOTE: `ty` must outlive the table; tests hold it on the stack. Pass
        // `&raw mut ty`: a fresh `&mut ty` for a second table is a Unique
        // retag that invalidates the pointer the first table stored (Stacked
        // Borrows UB in red_abort_run_clears, ci 867d48c).
        unsafe { hashtable_create(ty) }
    }

    // --- hash entries (field/value/expiry, §2.6 items) ----------------------------------

    fn h_key(entry: *const c_void) -> *const c_void {
        unsafe { entry::entry_get_field(entry as *const Entry) as *const c_void }
    }
    fn h_hash(key: *const c_void) -> u64 {
        unsafe {
            let s = key as *const u8;
            super::super::hashtable_gen_hash_function(std::slice::from_raw_parts(
                s,
                entry::sds_len(s),
            ))
        }
    }
    fn h_cmp(a: *const c_void, b: *const c_void) -> i32 {
        unsafe {
            let (a, b) = (a as *const u8, b as *const u8);
            let (la, lb) = (entry::sds_len(a), entry::sds_len(b));
            if la != lb {
                return 1;
            }
            let (sa, sb) = (
                std::slice::from_raw_parts(a, la),
                std::slice::from_raw_parts(b, lb),
            );
            (sa != sb) as i32
        }
    }
    fn h_free(entry: *mut c_void) {
        unsafe { entry_free(entry as *mut Entry) };
    }
    /// Test pin seed: table usage plus the sum of `entry_mem_usage` (the
    /// hash `snapshot_alloc_bytes` analogue, no metadata counter needed).
    fn h_alloc_bytes(ht: *const Hashtable) -> usize {
        unsafe {
            let ht = ht as *mut Hashtable;
            let mut total = hashtable_mem_usage(ht);
            let mut it = HashtableIterator::zeroed();
            let it_p = &mut it as *mut HashtableIterator;
            hashtable_init_iterator(it_p, ht, 0);
            let mut e: *const c_void = std::ptr::null();
            while hashtable_next(it_p, Some(&mut e)) {
                total += entry::entry_mem_usage(e as *const Entry);
            }
            hashtable_cleanup_iterator(it_p);
            total
        }
    }

    /// Test per-entry usage: the hash `snapshot_entry_usage` analogue.
    fn h_entry_usage(e: *const c_void) -> usize {
        unsafe { entry::entry_mem_usage(e as *const Entry) }
    }

    fn h_type() -> HashtableType {
        HashtableType {
            entry_get_key: Some(h_key),
            hash_function: Some(h_hash),
            key_compare: Some(h_cmp),
            entry_destructor: Some(h_free),
            snapshot_item_len: Some(super::HashItem::item_len),
            snapshot_copy_range: Some(super::HashItem::copy_range),
            snapshot_alloc_bytes: Some(h_alloc_bytes),
            snapshot_entry_usage: Some(h_entry_usage),
            ..HashtableType::default()
        }
    }

    /// A process-wide immutable `HashtableType` for tests that ADOPT a table
    /// (L2). Those tables can outlive the test's stack: the TLS `Registry`
    /// releases them through the type's function pointers at thread exit, so a
    /// stack `h_type()` is a use-after-scope (the old debug SIGSEGV). A
    /// `Box::leak` keeps it alive but trips Miri's leak checker; a `static`
    /// `OnceLock` lives in static storage (no heap) and is shared read-only.
    fn shared_h_type() -> *mut HashtableType {
        static TY: std::sync::OnceLock<HashtableType> = std::sync::OnceLock::new();
        TY.get_or_init(h_type) as *const HashtableType as *mut HashtableType
    }

    /// Transient lookup key for hash-entry tables (a bare field sds).
    struct TmpKey(*mut u8);
    fn tmp_key(field: &[u8]) -> TmpKey {
        TmpKey(entry::sds_newlen_tmp(field))
    }
    impl Drop for TmpKey {
        fn drop(&mut self) {
            unsafe { entry::sds_free_tmp(self.0) };
        }
    }

    /// Insert-or-replace through the funnel (the keyspace `HashWrite::set` shape).
    unsafe fn h_set(tm: &mut TableMut<'_>, field: &[u8], value: &[u8], expiry: Mstime) {
        unsafe {
            let k = tmp_key(field);
            match hashtable_find_position_for_insert(tm, k.0 as *mut c_void, Intent::Replace) {
                Target::Vacant(pos) => {
                    let e = entry_create(field, value, expiry).into_raw();
                    hashtable_insert_at_position(tm, e as *mut c_void, &pos);
                }
                Target::PresentMut(em) => {
                    let old = em.as_ptr();
                    let rebuilt = entry::entry_update(em, Some(value), expiry);
                    hashtable_replace_reallocated_entry(tm, old, rebuilt).unwrap_or_else(|r| {
                        entry_free(r.into_raw());
                        panic!("replace failed");
                    });
                }
                Target::Present(_) => unreachable!("Replace never returns Present"),
            }
        }
    }

    unsafe fn h_del(tm: &mut TableMut<'_>, field: &[u8]) -> bool {
        unsafe {
            let k = tmp_key(field);
            hashtable_delete(tm, k.0 as *const c_void)
        }
    }

    // --- clone driving ------------------------------------------------------------------

    fn head(len: usize, wx: bool) -> CloneHead {
        CloneHead {
            type_byte: b'H',
            len,
            with_expiry: wx,
        }
    }

    /// Attach `ht`; the head freezes the current size.
    unsafe fn attach_ht(ht: *mut Hashtable, wx: bool) -> Arc<super::CloneInbox> {
        unsafe {
            let n = hashtable_size(ht);
            attach(ht, next_run_id(), head(n, wx))
        }
    }

    /// Pump until no clone is open (cap 10k iterations).
    fn pump_until_drained() {
        for _ in 0..10_000 {
            if open_count() == 0 {
                return;
            }
            pump(Instant::now() + Duration::from_millis(50));
        }
        panic!("pump did not drain");
    }

    /// Pump one copy step at a time (`Instant::now()`) until a partial is
    /// open, leaving it after a single ≤ 64 KiB advance. M4 makes a generous
    /// pump keep stepping to completion, so tests that inspect an open
    /// partial drive the pump per step instead.
    fn pump_until_partial(ht: *mut Hashtable) {
        for _ in 0..100_000 {
            if test_partial(ht).is_some() {
                return;
            }
            pump(Instant::now());
        }
        panic!("pump never opened a partial");
    }

    /// Like `pump_until_partial`, but ensure the partial has advanced past
    /// `off = 0` (4c-B B2 check-before opens a partial at `off = 0` when the
    /// step already copied small entries, so one extra one-step pump fills
    /// the first `PARTIAL_STEP_MAX` window). Asserts the exact bound.
    fn pump_until_partial_mid(ht: *mut Hashtable) {
        pump_until_partial(ht);
        if test_partial(ht).is_some_and(|p| p.3 == 0) {
            pump(Instant::now());
        }
        let part = test_partial(ht).expect("pump must open the partial");
        assert_eq!(
            part.3,
            super::PARTIAL_STEP_MAX,
            "one advance must fill the per-step window"
        );
    }

    /// Pump one step at a time until a fresh (`off == 0`) partial sits on
    /// chain position `(depth, pos)` (4c-B B2: a partial opened by
    /// `continue_after` after a previous huge completes).
    fn pump_until_partial_at_off0(ht: *mut Hashtable, depth: usize, pos: usize) {
        for _ in 0..100_000 {
            if test_partial(ht).is_some_and(|p| (p.1, p.2) == (depth, pos) && p.3 == 0) {
                return;
            }
            pump(Instant::now());
        }
        panic!("pump never opened an off-0 partial at ({depth}, {pos})");
    }

    /// Pump until no clone is open, playing the writer: drain each inbox
    /// after every pump and return the decoded records index-matched to
    /// `inboxes`. A single item at or above `CLONE_AHEAD` (a completed 1 MiB
    /// partial) otherwise pins the pump's backpressure check forever, since
    /// nothing in a test drains the inbox mid-pump.
    type HashRecord = (Vec<u8>, Vec<u8>, Option<i64>);

    fn pump_until_drained_collect(inboxes: &[&Arc<super::CloneInbox>]) -> Vec<Vec<HashRecord>> {
        let mut out: Vec<Vec<HashRecord>> = inboxes.iter().map(|_| Vec::new()).collect();
        for _ in 0..10_000 {
            if open_count() == 0 {
                for (dst, ib) in out.iter_mut().zip(inboxes.iter()) {
                    dst.extend(drain_hash(ib));
                }
                return out;
            }
            pump(Instant::now() + Duration::from_millis(50));
            for (dst, ib) in out.iter_mut().zip(inboxes.iter()) {
                dst.extend(drain_hash(ib));
            }
        }
        panic!("pump did not drain");
    }

    /// Decode one §2.6 hash item; returns (consumed, field, value, expiry?).
    fn decode_hash_item(data: &[u8], wx: bool) -> (usize, Vec<u8>, Vec<u8>, Option<i64>) {
        fn varint(d: &[u8]) -> (usize, usize) {
            let mut v = 0usize;
            let mut s = 0u32;
            for (i, &b) in d.iter().enumerate() {
                v |= ((b & 0x7f) as usize) << s;
                s += 7;
                if b & 0x80 == 0 {
                    return (i + 1, v);
                }
            }
            panic!("truncated varint");
        }
        let (n1, flen) = varint(data);
        let fstart = n1;
        let field = data[fstart..fstart + flen].to_vec();
        let (n2, vlen) = varint(&data[fstart + flen..]);
        let vstart = fstart + flen + n2;
        let value = data[vstart..vstart + vlen].to_vec();
        let mut at = vstart + vlen;
        let exp = if wx {
            let mut b = [0u8; 8];
            b.copy_from_slice(&data[at..at + 8]);
            at += 8;
            Some(i64::from_le_bytes(b))
        } else {
            None
        };
        (at, field, value, exp)
    }

    /// Drain an inbox of `Bytes` items into decoded hash items.
    fn drain_hash(inbox: &super::CloneInbox) -> Vec<(Vec<u8>, Vec<u8>, Option<i64>)> {
        let wx = inbox.head().with_expiry;
        let mut out = Vec::new();
        let mut total_n = 0u32;
        while let Some(item) = inbox.pop() {
            let (data, n) = (item.data(), item.count());
            total_n += n;
            let mut at = 0;
            let mut got = 0u32;
            while at < data.len() {
                let (used, f, v, e) = decode_hash_item(&data[at..], wx);
                at += used;
                got += 1;
                out.push((f, v, e));
            }
            assert_eq!(got, n, "item_boundary: chunk count must match");
            assert_eq!(at, data.len(), "item_boundary: chunk must be byte-exact");
        }
        assert_eq!(total_n as usize, out.len());
        out
    }

    /// Drain an inbox of u64 items.
    fn drain_u64(inbox: &super::CloneInbox) -> Vec<u64> {
        let mut out = Vec::new();
        while let Some(item) = inbox.pop() {
            let (data, n) = (item.data(), item.count());
            assert_eq!(data.len() % 8, 0);
            assert_eq!(n as usize, data.len() / 8);
            for c in data.chunks(8) {
                let mut b = [0u8; 8];
                b.copy_from_slice(c);
                out.push(u64::from_le_bytes(b));
            }
        }
        out
    }

    // --- Appendix A 1b REDs ----------------------------------------------------------------

    /// `touch_without_copy`: every funnel write must emit the pre-image.
    /// Guard: the capture mints (`touch`) before any mutation.
    #[test]
    fn red_touch_without_copy() {
        unsafe {
            let mut ty = h_type();
            let ht = hashtable_create(&raw mut ty);
            let mut tm = TableMut::__mint(ht);
            for i in 0..30u8 {
                h_set(&mut tm, &format!("k{i}").into_bytes(), b"v0", EXPIRY_NONE);
            }
            let inbox = attach_ht(ht, false);
            // Change every value through the Replace funnel path.
            for i in 0..30u8 {
                h_set(&mut tm, &format!("k{i}").into_bytes(), b"v1", EXPIRY_NONE);
            }
            // Delete some through the pop funnel path.
            for i in 0..10u8 {
                assert!(h_del(&mut tm, &format!("k{i}").into_bytes()));
            }
            pump_until_drained();
            assert_eq!(open_count(), 0);
            let mut got = drain_hash(&inbox);
            got.sort();
            let mut want: Vec<(Vec<u8>, Vec<u8>, Option<i64>)> = (0..30u8)
                .map(|i| (format!("k{i}").into_bytes(), b"v0".to_vec(), None))
                .collect();
            want.sort();
            assert_eq!(got, want, "every write emitted its pre-image");
            // The live table holds the post-image.
            for i in 0..30u8 {
                let k = tmp_key(&format!("k{i}").into_bytes());
                let mut found: *const c_void = std::ptr::null();
                if i < 10 {
                    assert!(!hashtable_find(ht, k.0 as *const c_void, Some(&mut found)));
                } else {
                    assert!(hashtable_find(ht, k.0 as *const c_void, Some(&mut found)));
                    assert_eq!(entry::entry_get_value_bytes(found as *const Entry), b"v1");
                }
            }
            assert_eq!(inbox.run_bytes(), 0, "per-run charges discharged");
            hashtable_release(ht);
        }
    }

    /// `skip_captured_check`: a second write to the same slot must not duplicate.
    /// Guard: the captured-bit early return in `touch`.
    #[test]
    fn red_skip_captured_check() {
        unsafe {
            let mut ty = u64_type();
            let ht = new_u64_ht(&raw mut ty);
            for v in 0..30u64 {
                assert!(hashtable_add(ht, mk(v)));
            }
            let inbox = attach_ht(ht, false);
            let mut tm = TableMut::__mint(ht);
            for _ in 0..3 {
                for v in 0..30u64 {
                    let (_b, k) = key_of(v);
                    match hashtable_find_position_for_insert(
                        &mut tm,
                        k as *mut c_void,
                        Intent::Replace,
                    ) {
                        Target::PresentMut(em) => {
                            let old = em.as_ptr();
                            let rebuilt = OwnedEntry::__from_raw(old as *mut Entry);
                            hashtable_replace_reallocated_entry(&mut tm, old, rebuilt).ok();
                        }
                        _ => panic!("missing"),
                    }
                    drop(Box::from_raw(_b));
                }
            }
            pump_until_drained();
            let mut got = drain_u64(&inbox);
            got.sort_unstable();
            let want: Vec<u64> = (0..30).collect();
            assert_eq!(got, want, "no duplicate emission on re-touch");
            hashtable_release(ht);
        }
    }

    /// `copy_after_store`: the record must hold the pre-image, not the post-image.
    /// Guard: the mint-before-store ordering at the funnel seams.
    #[test]
    fn red_copy_after_store() {
        unsafe {
            let mut ty = h_type();
            let ht = hashtable_create(&raw mut ty);
            let mut tm = TableMut::__mint(ht);
            h_set(&mut tm, b"f1", b"old-value", EXPIRY_NONE);
            h_set(&mut tm, b"f2", b"v2", EXPIRY_NONE);
            let inbox = attach_ht(ht, false);
            // Overwrite after attach: the clone must carry "old-value".
            let mut tm = TableMut::__mint(ht);
            h_set(&mut tm, b"f1", b"new-value", EXPIRY_NONE);
            pump_until_drained();
            let mut got = drain_hash(&inbox);
            got.sort();
            assert_eq!(
                got,
                vec![
                    (b"f1".to_vec(), b"old-value".to_vec(), None),
                    (b"f2".to_vec(), b"v2".to_vec(), None),
                ]
            );
            // And the live table holds the post-image.
            let k = tmp_key(b"f1");
            let mut found: *const c_void = std::ptr::null();
            assert!(hashtable_find(ht, k.0 as *const c_void, Some(&mut found)));
            assert_eq!(
                entry::entry_get_value_bytes(found as *const Entry),
                b"new-value"
            );
            hashtable_release(ht);
        }
    }

    /// `item_boundary`: chunks concatenate whole items with an exact count.
    /// Guard: the `pending_n` counting in `flush_pending`.
    #[test]
    fn red_item_boundary() {
        unsafe {
            let mut ty = h_type();
            let ht = hashtable_create(&raw mut ty);
            let mut tm = TableMut::__mint(ht);
            for i in 0..20u8 {
                h_set(
                    &mut tm,
                    &format!("field-{i}").into_bytes(),
                    b"value",
                    EXPIRY_NONE,
                );
            }
            let inbox = attach_ht(ht, false);
            pump_until_drained();
            // `drain_hash` asserts per-chunk count and byte-exactness.
            let got = drain_hash(&inbox);
            assert_eq!(got.len(), 20);
            assert_eq!(inbox.head().len, 20);
            hashtable_release(ht);
        }
    }

    /// `placeholder_after_bytes`: the head freezes at attach; later writes do
    /// not move it. Documentation/API pin (N8), not a removable-guard RED:
    /// the head is a by-value `Copy` snapshot and no write path holds a
    /// mutable alias to it, so there is no single guard whose removal makes
    /// `head().len` move — the frozen contract itself is what this pins for
    /// the step-2a writer check (which compares the record against this
    /// frozen total).
    #[test]
    fn red_placeholder_after_bytes() {
        unsafe {
            let mut ty = u64_type();
            let ht = new_u64_ht(&raw mut ty);
            for v in 0..10u64 {
                assert!(hashtable_add(ht, mk(v)));
            }
            let inbox = attach_ht(ht, false);
            assert_eq!(inbox.head().len, 10);
            // Post-attach inserts must not move the head.
            let mut tm = TableMut::__mint(ht);
            for v in 10..15u64 {
                let e = mk(v);
                match hashtable_find_position_for_insert(&mut tm, e, Intent::Probe) {
                    Target::Vacant(pos) => {
                        hashtable_insert_at_position(&mut tm, e, &pos);
                    }
                    _ => panic!("unexpected hit"),
                }
            }
            assert_eq!(inbox.head().len, 10, "head frozen at attach");
            pump_until_drained();
            let mut got = drain_u64(&inbox);
            got.sort_unstable();
            let want: Vec<u64> = (0..10).collect();
            assert_eq!(got, want, "only attach-time entries emitted");
            assert_eq!(inbox.head().len, 10);
            hashtable_release(ht);
        }
    }

    /// Drive incremental rehash steps with reads until settled (or `steps` cap).
    /// u64-keyed tables only: the probe key is a `Box<u64>`.
    unsafe fn settle_rehash(ht: *mut Hashtable) {
        unsafe {
            let mut tm = TableMut::__mint(ht);
            for _ in 0..10_000 {
                if !is_rehashing(ht) {
                    break;
                }
                // Any write steps the rehash; probe a missing key.
                let (_b, k) = key_of(u64::MAX - 1);
                let _ =
                    hashtable_find_position_for_insert(&mut tm, k as *mut c_void, Intent::Probe);
                drop(Box::from_raw(_b));
            }
            assert!(!is_rehashing(ht), "rehash did not settle");
        }
    }

    /// Hash-entry tables only: same as [`settle_rehash`], but the probe key is
    /// a transient sds. Probing a hash table with a u64 key is UB (`h_hash`
    /// reads the sds header; Miri flags the `offset(-1)`), so the two domains
    /// need separate settlers.
    unsafe fn settle_rehash_h(ht: *mut Hashtable) {
        unsafe {
            let mut tm = TableMut::__mint(ht);
            let probe = tmp_key(b"__settle_rehash_probe__");
            for _ in 0..10_000 {
                if !is_rehashing(ht) {
                    break;
                }
                let _ = hashtable_find_position_for_insert(
                    &mut tm,
                    probe.0 as *mut c_void,
                    Intent::Probe,
                );
            }
            assert!(!is_rehashing(ht), "rehash did not settle");
        }
    }

    /// `rehash_source_untouched`: entries moved by an expand step are emitted
    /// once, from the source capture. Guard: the source mint in the expand step.
    #[test]
    fn red_rehash_source_untouched() {
        unsafe {
            let mut ty = u64_type();
            let ht = new_u64_ht(&raw mut ty);
            let v = grow_big_then_rehashing(ht);
            let want: Vec<u64> = (0..v).collect();
            let inbox = attach_ht(ht, false);
            settle_rehash(ht);
            pump_until_drained();
            let mut got = drain_u64(&inbox);
            got.sort_unstable();
            assert_eq!(got, want);
            assert_eq!(open_count(), 0);
            hashtable_release(ht);
        }
    }

    /// `rehash_dest_untouched`: an attach with a live destination table must
    /// capture the destination's pre-move content, not the arrivals.
    /// Guard: the destination mint inside the insert path.
    #[test]
    fn red_rehash_dest_untouched() {
        unsafe {
            let mut ty = u64_type();
            let ht = new_u64_ht(&raw mut ty);
            let v = grow_big_then_rehashing(ht);
            let want: Vec<u64> = (0..v).collect();
            let inbox = attach_ht(ht, false);
            // Step once: moves the first source root into the destination.
            let mut tm = TableMut::__mint(ht);
            let (_b, k) = key_of(u64::MAX - 2);
            let _ = hashtable_find_position_for_insert(&mut tm, k as *mut c_void, Intent::Probe);
            drop(Box::from_raw(_b));
            settle_rehash(ht);
            pump_until_drained();
            let mut got = drain_u64(&inbox);
            got.sort_unstable();
            assert_eq!(got, want, "moved entries emitted exactly once");
            hashtable_release(ht);
        }
    }

    /// `completed_root_free_bypass`: the completion free goes through the
    /// retire choke point, never a direct block free.
    /// Guard: `free_root_block` as the single retire hook (plus the retired
    /// mark it sets). The source is sparse (1024 roots, 20 entries), so
    /// 1000+ freed roots are uncaptured: guard-removed, the pump re-reads
    /// the freed block and fails natively on the stale-base assert. Under
    /// Miri the assert is compiled out (N9), so the same guard-removed build
    /// demonstrates the true heap-use-after-free instead — see the fix-2
    /// evidence log.
    #[test]
    fn red_completed_root_free_bypass() {
        unsafe {
            hashtable_set_resize_policy(ResizePolicy::Allow);
            let mut ty = u64_type();
            let ht = new_u64_ht(&raw mut ty);
            // Sparse mid-shrink (dense 1024-root source, 20 survivors):
            // completion frees the source with 1000+ uncaptured empty roots.
            let (inbox, want) = attach_mid_shrink(ht);
            // No overfill: settle the pure shrink. The completion free must
            // go through `retire`.
            test_resume_rehash(ht);
            hashtable_set_resize_policy(ResizePolicy::Avoid);
            settle_rehash(ht);
            pump_until_drained();
            assert_eq!(open_count(), 0);
            let mut got = drain_u64(&inbox);
            got.sort_unstable();
            assert_eq!(got, want);
            hashtable_set_resize_policy(ResizePolicy::Allow);
            hashtable_release(ht);
        }
    }

    /// `block_by_index`: after a table swap the touch must follow the base
    /// pointer, never the table index. Guard: the base-pointer scan in `touch`.
    /// The swap is a deterministic abort-shrink (M2 counter). The detector is
    /// rewrites of pre-attach keys onto still-uncaptured slots: an
    /// index-based touch resolves to the stale block, so the record loses
    /// entries (or, in debug, the root assertion fires).
    #[test]
    fn red_block_by_index() {
        unsafe {
            hashtable_set_resize_policy(ResizePolicy::Allow);
            let mut ty = u64_type();
            let ht = new_u64_ht(&raw mut ty);
            let (inbox, want) = attach_mid_shrink(ht);
            let before = test_abort_shrink_swaps();
            overfill_until_abort(ht);
            assert!(
                test_abort_shrink_swaps() > before,
                "abort-shrink must swap the tables"
            );
            test_resume_rehash(ht);
            // Rewrite every pre-attach key through the funnel: the post-swap
            // touches must resolve by base to the moved blocks.
            let mut tm = TableMut::__mint(ht);
            for x in 0..20u64 {
                let (_b, k) = key_of(x);
                match hashtable_find_position_for_insert(&mut tm, k as *mut c_void, Intent::Replace)
                {
                    Target::PresentMut(em) => {
                        let old = em.as_ptr();
                        let rebuilt = OwnedEntry::__from_raw(old as *mut Entry);
                        hashtable_replace_reallocated_entry(&mut tm, old, rebuilt).ok();
                    }
                    _ => panic!("missing {x}"),
                }
                drop(Box::from_raw(_b));
            }
            hashtable_set_resize_policy(ResizePolicy::Avoid);
            settle_rehash(ht);
            pump_until_drained();
            let mut got = drain_u64(&inbox);
            got.sort_unstable();
            assert_eq!(got, want, "post-swap writes resolve by base");
            hashtable_set_resize_policy(ResizePolicy::Allow);
            hashtable_release(ht);
        }
    }

    /// Fill past the small early rehashes, then grow until a rehash starts.
    /// Returns the next free value; the table is mid-rehash on a large block.
    unsafe fn grow_big_then_rehashing(ht: *mut Hashtable) -> u64 {
        unsafe {
            let mut v = 0u64;
            for _ in 0..500 {
                assert!(hashtable_add(ht, mk(v)));
                v += 1;
            }
            grow_until_rehashing(ht, v)
        }
    }

    /// Insert until the table is mid-rehash; returns the next free value.
    unsafe fn grow_until_rehashing(ht: *mut Hashtable, mut v: u64) -> u64 {
        unsafe {
            for _ in 0..100_000 {
                if is_rehashing(ht) {
                    return v;
                }
                assert!(hashtable_add(ht, mk(v)));
                v += 1;
            }
            panic!("expand never started");
        }
    }

    /// `abort_shrink_low_dest`: attach mid-shrink, abort the shrink (swap),
    /// then write low destination slots. Guard: base-pointer matching.
    /// Steps are paused at shrink start so no completion can race the
    /// overfill; the abort fires once the live count crosses 500% of the
    /// destination capacity (N10: not on the first insert — the M2/N1 swap
    /// counter asserts the swap itself).
    #[test]
    fn red_abort_shrink_low_dest() {
        unsafe {
            hashtable_set_resize_policy(ResizePolicy::Allow);
            let mut ty = u64_type();
            let ht = new_u64_ht(&raw mut ty);
            let (inbox, want) = attach_mid_shrink(ht);
            let before = test_abort_shrink_swaps();
            overfill_until_abort(ht);
            assert!(
                test_abort_shrink_swaps() > before,
                "abort-shrink must swap the tables"
            );
            test_resume_rehash(ht);
            hashtable_set_resize_policy(ResizePolicy::Avoid);
            settle_rehash(ht);
            pump_until_drained();
            assert_eq!(open_count(), 0);
            let mut got = drain_u64(&inbox);
            got.sort_unstable();
            assert_eq!(
                got, want,
                "attach-time entries exactly once across the swap"
            );
            hashtable_set_resize_policy(ResizePolicy::Allow);
            hashtable_release(ht);
        }
    }

    /// `shrink_moved_chain`: chains moved by a pure shrink step are emitted
    /// once (M2/M3). Guard: the shrink source mint after the empty-visit
    /// loop (L-b). This is deliberately NOT an abort test: it settles the
    /// pure shrink to completion with no overfill, so no swap can re-mint.
    /// Steps run normally after attach (no pause); only a handful of
    /// inserts run, far below the abort threshold.
    #[test]
    fn red_shrink_moved_chain() {
        unsafe {
            hashtable_set_resize_policy(ResizePolicy::Allow);
            let mut ty = u64_type();
            let ht = new_u64_ht(&raw mut ty);
            let (inbox, want) = attach_mid_shrink(ht);
            // Step the shrink with real writes (each moves a chain, minting
            // sources), then settle the pure shrink to completion.
            stepped_inserts(ht, 200_000, 5);
            hashtable_set_resize_policy(ResizePolicy::Avoid);
            settle_rehash(ht);
            pump_until_drained();
            let mut got = drain_u64(&inbox);
            got.sort_unstable();
            assert_eq!(got, want, "shrink-moved entries emitted once");
            hashtable_set_resize_policy(ResizePolicy::Allow);
            hashtable_release(ht);
        }
    }

    /// `abort_shrink_moved_chain` (Appendix A, N2): the shrink moves chains
    /// after attach, and THEN the shrink aborts (swap); the record still
    /// holds the attach-time pre-image exactly once. Guard: base-pointer
    /// matching across the moved-then-swapped blocks (an index-based touch
    /// resolves to the stale block and the record breaks) plus the L-b
    /// shrink source mint, which carries the moved chains across the swap.
    /// MEDIUM-1: the test first steps single inserts until a survivor is
    /// observed physically resident in tables[1] (asserted), so the abort
    /// provably interrupts a shrink that already moved a chain; removing
    /// L-b then loses the moved chain and the test FAILS. The swap counter
    /// asserts the abort itself.
    #[test]
    fn red_abort_shrink_moved_chain() {
        unsafe {
            hashtable_set_resize_policy(ResizePolicy::Allow);
            let mut ty = u64_type();
            let ht = new_u64_ht(&raw mut ty);
            let (inbox, want) = attach_mid_shrink(ht);
            // MEDIUM-1: step single inserts until a survivor is observed
            // physically resident in tables[1] (each write steps the
            // shrink, minting its source via L-b). The sparse source
            // guarantees empty visits are skipped along the way; the
            // assert proves the abort below interrupts a shrink that has
            // already moved a chain, instead of assuming a fixed count
            // moved one. No abort may fire during these steps.
            test_resume_rehash(ht);
            let step_swaps = test_abort_shrink_swaps();
            let mut tm = TableMut::__mint(ht);
            let mut moved = false;
            for i in 0..2000u64 {
                let e = mk(200_000 + i);
                match hashtable_find_position_for_insert(&mut tm, e, Intent::Probe) {
                    Target::Vacant(pos) => {
                        hashtable_insert_at_position(&mut tm, e, &pos);
                    }
                    _ => panic!("unexpected hit"),
                }
                if dest_has_survivor(ht, &want) {
                    moved = true;
                    break;
                }
            }
            assert!(
                moved,
                "shrink must move a survivor into tables[1] before the abort"
            );
            assert_eq!(
                test_abort_shrink_swaps(),
                step_swaps,
                "no abort may fire while stepping to the first moved chain"
            );
            test_pause_rehash(ht);
            let before = test_abort_shrink_swaps();
            overfill_until_abort(ht);
            assert!(
                test_abort_shrink_swaps() > before,
                "abort-shrink must swap the tables"
            );
            test_resume_rehash(ht);
            hashtable_set_resize_policy(ResizePolicy::Avoid);
            settle_rehash(ht);
            pump_until_drained();
            assert_eq!(open_count(), 0);
            let mut got = drain_u64(&inbox);
            got.sort_unstable();
            assert_eq!(got, want, "moved-then-aborted entries exactly once");
            hashtable_set_resize_policy(ResizePolicy::Allow);
            hashtable_release(ht);
        }
    }

    /// L-b pin: the shrink source mints per root AFTER the empty-visit loop.
    /// Guard: the source mint placed after the loop in
    /// `rehash_step_shrink` (minting the actual moved root). Guard-removed
    /// (mint moved back before the loop), the mint names the empty start
    /// root and captures it instead of the moved root.
    #[test]
    fn red_shrink_mint_after_empty_loop() {
        unsafe {
            hashtable_set_resize_policy(ResizePolicy::Allow);
            let mut ty = u64_type();
            let ht = new_u64_ht(&raw mut ty);
            let (inbox, want) = attach_mid_shrink(ht);
            assert_eq!(test_rehash_idx(ht), Some(0), "shrink paused at start");
            let occ = |root: usize| {
                let b = (*ht).view_table_base(0).add(root);
                (*b).presence() != 0 || (*b).chained()
            };
            // Advance to the first empty root, one insert per step. Steps
            // from occupied roots mint the moved root in both variants, so
            // the record stays exact either way.
            test_resume_rehash(ht);
            let mut tm = TableMut::__mint(ht);
            for _ in 0..100 {
                let idx = test_rehash_idx(ht).unwrap();
                if !occ(idx) {
                    break;
                }
                let e = mk(300_000 + idx as u64);
                match hashtable_find_position_for_insert(&mut tm, e, Intent::Probe) {
                    Target::Vacant(pos) => {
                        hashtable_insert_at_position(&mut tm, e, &pos);
                    }
                    _ => panic!("unexpected hit"),
                }
            }
            let start = test_rehash_idx(ht).unwrap();
            assert!(!occ(start), "cursor must park on an empty root");
            // First occupied root at or after the cursor: the chain this
            // step will move.
            let n0 = table_n(ht);
            let mut moved = start;
            while moved < n0 && !occ(moved) {
                moved += 1;
            }
            assert!(moved < n0, "a later chain must exist");
            // The L-b step: one insert. The empty-visit loop finalizes the
            // empties, then the actual moved root is minted — the start root
            // stays uncaptured.
            let e = mk(400_000);
            match hashtable_find_position_for_insert(&mut tm, e, Intent::Probe) {
                Target::Vacant(pos) => {
                    hashtable_insert_at_position(&mut tm, e, &pos);
                }
                _ => panic!("unexpected hit"),
            }
            assert_eq!(
                test_bit(ht, 0, start),
                Some(false),
                "the empty start root is never captured"
            );
            if moved - start <= 10 {
                assert_eq!(
                    test_bit(ht, 0, moved),
                    Some(true),
                    "the moved root is captured"
                );
            }
            hashtable_set_resize_policy(ResizePolicy::Avoid);
            settle_rehash(ht);
            pump_until_drained();
            assert_eq!(open_count(), 0);
            let mut got = drain_u64(&inbox);
            got.sort_unstable();
            assert_eq!(got, want, "shrink-moved entries emitted exactly once");
            hashtable_set_resize_policy(ResizePolicy::Allow);
            hashtable_release(ht);
        }
    }

    /// `midrehash_attach_seals_without_completion`: the seal predicate ranges
    /// over attach slots only, so a run seals even if the rehash never
    /// completes. Guard: the slot-ranged predicate (no rehash dependence).
    #[test]
    fn red_midrehash_attach_seals_without_completion() {
        unsafe {
            let mut ty = u64_type();
            let ht = new_u64_ht(&raw mut ty);
            let mut v = 0u64;
            for i in 0..50u64 {
                assert!(hashtable_add(ht, mk(i)));
                v = i + 1;
            }
            v = grow_until_rehashing(ht, v);
            assert!(is_rehashing(ht));
            let inbox = attach_ht(ht, false);
            let want_len = v as usize;
            assert_eq!(inbox.head().len, want_len);
            // Never step the rehash again: only mutation touches + pumps.
            let mut tm = TableMut::__mint(ht);
            for d in 0..10u64 {
                let (_b, k) = key_of(d);
                assert!(hashtable_delete(&mut tm, k));
                drop(Box::from_raw(_b));
            }
            pump_until_drained();
            assert!(
                !is_rehashing(ht) || open_count() == 0,
                "seal must not wait for completion"
            );
            assert_eq!(open_count(), 0);
            let mut got = drain_u64(&inbox);
            got.sort_unstable();
            let want: Vec<u64> = (0..v).collect();
            assert_eq!(got, want);
            assert!(is_rehashing(ht), "rehash genuinely never completed");
            // Release of a still-rehashing marked table aborts the clone.
            hashtable_release(ht);
            assert_eq!(open_count(), 0);
        }
    }

    /// `policy_without_hold`: an open clone forces `Avoid` on this thread.
    /// Guard: the registry 0→1 hold in `attach` (released at seal).
    /// N5: the test pumps to completion before sealing — sealing an
    /// incomplete clone is a debug-assert violation, not a path the policy
    /// RED may take.
    #[test]
    fn red_policy_without_hold() {
        unsafe {
            use super::super::{ResizePolicy, hashtable_set_resize_policy};
            hashtable_set_resize_policy(ResizePolicy::Allow);
            assert_eq!(super::test_effective_policy(), ResizePolicy::Allow);
            let mut ty = u64_type();
            let ht = new_u64_ht(&raw mut ty);
            for v in 0..10u64 {
                assert!(hashtable_add(ht, mk(v)));
            }
            let inbox = attach_ht(ht, false);
            assert_eq!(
                super::test_effective_policy(),
                ResizePolicy::Avoid,
                "open clone must hold Avoid"
            );
            drop(inbox);
            pump_until_drained();
            assert_eq!(open_count(), 0, "pump seals the complete clone");
            seal(ht);
            assert_eq!(super::test_effective_policy(), ResizePolicy::Allow);
            hashtable_set_resize_policy(ResizePolicy::Allow);
            hashtable_release(ht);
        }
    }

    /// `drop_without_abort`: a clone whose owner thread exits without seal
    /// must abort its inbox (TLS registry drop → unsealed → abort).
    /// Guard: the abort in `CloneState::drop` via `Registry::drop`.
    #[test]
    fn red_drop_without_abort() {
        let mut ty = u64_type();
        let ht: *mut Hashtable = unsafe {
            let ht = new_u64_ht(&raw mut ty);
            for v in 0..10u64 {
                assert!(hashtable_add(ht, mk(v)));
            }
            ht
        };
        let ht_p = SendPtr(ht);
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let ht = ht_p.get();
            unsafe {
                let inbox = attach_ht(ht, false);
                tx.send(Arc::clone(&inbox)).unwrap();
                // Exit with the clone still open: no seal, no abort.
            }
        })
        .join()
        .unwrap();
        let inbox = rx.recv().unwrap();
        assert!(inbox.is_aborted(), "unsealed drop must abort the inbox");
        // The orphan mark releases cleanly on this thread.
        unsafe {
            hashtable_release(ht);
        }
        assert_eq!(open_count(), 0);
    }

    /// `drop_aborts_sealed`: dropping a sealed clone must NOT abort it.
    /// Guard: the `is_sealed` check in `CloneState::drop`.
    #[test]
    fn red_drop_aborts_sealed() {
        unsafe {
            let mut ty = u64_type();
            let ht = new_u64_ht(&raw mut ty);
            for v in 0..10u64 {
                assert!(hashtable_add(ht, mk(v)));
            }
            let inbox = attach_ht(ht, false);
            pump_until_drained();
            assert!(inbox.is_sealed());
            assert!(!inbox.is_aborted());
            // The registry state was dropped at seal; the inbox stays drained.
            let got = drain_u64(&inbox);
            assert_eq!(got.len(), 10);
            assert!(!inbox.is_aborted(), "sealed inbox must never read aborted");
            hashtable_release(ht);
        }
    }

    /// `two_thread_registries`: a foreign release fails; an orphan release
    /// frees. Guard: the `MARKED` consult + orphan clear in release.
    #[test]
    fn red_two_thread_registries() {
        // Foreign owner live: release on another thread panics.
        let mut ty = u64_type();
        let ht: *mut Hashtable = unsafe {
            let ht = new_u64_ht(&raw mut ty);
            for v in 0..10u64 {
                assert!(hashtable_add(ht, mk(v)));
            }
            ht
        };
        let _inbox = unsafe { attach_ht(ht, false) };
        let ht_p = SendPtr(ht);
        let foreign = std::thread::spawn(move || {
            let ht = ht_p.get();
            unsafe { hashtable_release(ht) };
        })
        .join();
        assert!(foreign.is_err(), "foreign release must fail immediately");
        // Main thread still owns it: release adopts it, and the reclaim walk
        // frees it (step 1d).
        unsafe {
            hashtable_release(ht);
        }
        pump_until_drained();
        assert_eq!(open_count(), 0);

        // Orphan: owner thread exits (TLS drops MARKED, keeps the marker),
        // then another thread releases and frees normally.
        let ht2: *mut Hashtable = unsafe {
            let ht = new_u64_ht(&raw mut ty);
            for v in 0..10u64 {
                assert!(hashtable_add(ht, mk(v)));
            }
            ht
        };
        let ht2_p = SendPtr(ht2);
        std::thread::spawn(move || {
            let ht = ht2_p.get();
            unsafe {
                let _inbox = attach_ht(ht, false);
                // Thread exits with the clone open: TLS cleanup removes the
                // cold-path entry and aborts the inbox, leaving the orphan
                // mark for the releaser.
            }
        })
        .join()
        .unwrap();
        unsafe {
            // Must not panic: orphan mark clears and frees.
            hashtable_release(ht2);
        }
        assert_eq!(open_count(), 0);
    }

    /// `count_check_off`: the seal-time total must equal the frozen head.
    /// Guard: the count discipline behind `pending_n` (2a checks it).
    #[test]
    fn red_count_check_off() {
        unsafe {
            let mut ty = u64_type();
            let ht = new_u64_ht(&raw mut ty);
            for v in 0..25u64 {
                assert!(hashtable_add(ht, mk(v)));
            }
            let inbox = attach_ht(ht, false);
            // Post-attach insert: not part of the count.
            let mut tm = TableMut::__mint(ht);
            let e = mk(100);
            match hashtable_find_position_for_insert(&mut tm, e, Intent::Probe) {
                Target::Vacant(pos) => hashtable_insert_at_position(&mut tm, e, &pos),
                _ => panic!("hit"),
            }
            pump_until_drained();
            let got = drain_u64(&inbox);
            assert_eq!(got.len(), inbox.head().len, "seal-time total equals head");
            // A tampered head would trip the 2a writer check: off-by-one is
            // detectable against the frozen total.
            assert_ne!(got.len(), head(24, false).len, "off-by-one is detectable");
            hashtable_release(ht);
        }
    }

    /// `pending_nonhead_bound`: the pump flushes every open clone's pending,
    /// not just the head's (M3). Guard: the flush-all loop in `pump`.
    #[test]
    fn red_pending_nonhead_bound() {
        unsafe {
            let mut ty = u64_type();
            let ht1 = new_u64_ht(&raw mut ty);
            let ht2 = new_u64_ht(&raw mut ty);
            for v in 0..10u64 {
                assert!(hashtable_add(ht1, mk(v)));
                assert!(hashtable_add(ht2, mk(1000 + v)));
            }
            let inbox1 = attach_ht(ht1, false);
            let inbox2 = attach_ht(ht2, false);
            // Touch only the NON-head clone (ht2): its pending must still
            // reach its own inbox after a pump.
            let mut tm = TableMut::__mint(ht2);
            let (_b, k) = key_of(1000);
            match hashtable_find_position_for_insert(&mut tm, k as *mut c_void, Intent::Replace) {
                Target::PresentMut(em) => {
                    let old = em.as_ptr();
                    let rebuilt = OwnedEntry::__from_raw(old as *mut Entry);
                    hashtable_replace_reallocated_entry(&mut tm, old, rebuilt).ok();
                }
                _ => panic!("missing"),
            }
            drop(Box::from_raw(_b));
            pump(Instant::now() + Duration::from_millis(50));
            assert!(
                inbox2.queued() > 0 || open_count() == 0,
                "non-head pending must flush to its own inbox"
            );
            pump_until_drained();
            let mut got = drain_u64(&inbox2);
            got.sort_unstable();
            let want: Vec<u64> = (1000..1010).collect();
            assert_eq!(got, want);
            let mut got1 = drain_u64(&inbox1);
            got1.sort_unstable();
            let want1: Vec<u64> = (0..10).collect();
            assert_eq!(got1, want1);
            hashtable_release(ht1);
            hashtable_release(ht2);
        }
    }

    /// `defrag_while_marked` (kept in 1b): both defrag sites refuse marked
    /// tables. Guard: the `view == 0` refusal.
    #[test]
    fn red_defrag_while_marked() {
        unsafe {
            use std::alloc::Layout;
            // A relocating mover: copies one 64-byte bucket and returns the
            // copy. Sound only for single-bucket blocks (tiny roots, children).
            fn mover(p: *mut c_void) -> *mut c_void {
                unsafe {
                    let q = std::alloc::alloc(Layout::from_size_align(64, 8).unwrap());
                    assert!(!q.is_null());
                    std::ptr::copy_nonoverlapping(p as *const u8, q, 64);
                    q as *mut c_void
                }
            }
            // Roots: a 5-entry table has a single-bucket root block.
            let mut ty = u64_type();
            let ht = new_u64_ht(&raw mut ty);
            for v in 0..5u64 {
                assert!(hashtable_add(ht, mk(v)));
            }
            let inbox = attach_ht(ht, false);
            let r = super::super::hashtable_defrag_tables(ht, mover);
            assert!(r.is_null(), "marked defrag moves nothing");
            // Children: the scan-defrag path must also leave links unmoved.
            // A 50-entry table chains; its children are single buckets.
            let ht2 = new_u64_ht(&raw mut ty);
            for v in 0..50u64 {
                assert!(hashtable_add(ht2, mk(v)));
            }
            let inbox2 = attach_ht(ht2, false);
            fn emit(_priv: *mut c_void, _e: *const c_void) {}
            let mut cursor = 0;
            for _ in 0..64 {
                cursor = super::super::hashtable_scan_defrag(
                    ht2,
                    cursor,
                    emit,
                    std::ptr::null_mut(),
                    Some(mover),
                    0,
                );
                if cursor == 0 {
                    break;
                }
            }
            // Both records are still exact afterwards.
            pump_until_drained();
            let mut got = drain_u64(&inbox);
            got.sort_unstable();
            assert_eq!(got, (0..5u64).collect::<Vec<u64>>());
            let mut got2 = drain_u64(&inbox2);
            got2.sort_unstable();
            assert_eq!(got2, (0..50u64).collect::<Vec<u64>>());
            hashtable_release(ht);
            hashtable_release(ht2);
        }
    }

    /// `abort_run` clears every clone of the run: inboxes abort, markers
    /// clear, no wait. Guard: the per-run sweep in `abort_run`.
    #[test]
    fn red_abort_run_clears() {
        unsafe {
            let mut ty = u64_type();
            let ht1 = new_u64_ht(&raw mut ty);
            let ht2 = new_u64_ht(&raw mut ty);
            for v in 0..10u64 {
                assert!(hashtable_add(ht1, mk(v)));
                assert!(hashtable_add(ht2, mk(100 + v)));
            }
            let run = next_run_id();
            let n1 = hashtable_size(ht1);
            let n2 = hashtable_size(ht2);
            let inbox1 = attach(ht1, run, head(n1, false));
            let inbox2 = attach(ht2, run, head(n2, false));
            assert_eq!(open_count(), 2);
            // Touch one chain so there is pending to discard.
            let mut tm = TableMut::__mint(ht1);
            let (_b, k) = key_of(0);
            match hashtable_find_position_for_insert(&mut tm, k as *mut c_void, Intent::Replace) {
                Target::PresentMut(em) => {
                    let old = em.as_ptr();
                    let rebuilt = OwnedEntry::__from_raw(old as *mut Entry);
                    hashtable_replace_reallocated_entry(&mut tm, old, rebuilt).ok();
                }
                _ => panic!("missing"),
            }
            drop(Box::from_raw(_b));
            abort_run(run);
            assert_eq!(open_count(), 0);
            assert!(inbox1.is_aborted() && inbox2.is_aborted());
            assert_eq!(inbox1.run_bytes(), 0, "charges discharged");
            assert_eq!(inbox2.run_bytes(), 0, "charges discharged");
            hashtable_release(ht1);
            hashtable_release(ht2);
        }
    }

    /// Invariant #13 (Opus §D): `abort_all` aborts every clone on the thread
    /// whatever its run, and is idempotent — a second call after the registry
    /// is empty is a no-op (no panic, no counter movement). Guards the
    /// empty-victim early return plus the per-thread sweep.
    #[test]
    fn abort_all_is_idempotent() {
        unsafe {
            let mut ty = u64_type();
            let ht1 = new_u64_ht(&raw mut ty);
            let ht2 = new_u64_ht(&raw mut ty);
            for v in 0..10u64 {
                assert!(hashtable_add(ht1, mk(v)));
                assert!(hashtable_add(ht2, mk(100 + v)));
            }
            let run1 = new_run();
            let run2 = new_run();
            let inbox1 = attach_in(ht1, &run1, LEGACY_OWNER, head(10, false));
            let inbox2 = attach_in(ht2, &run2, LEGACY_OWNER, head(10, false));
            // Copy one entry in EACH run so both have a non-zero pending
            // charge for the abort to discharge (a vacuous run2=0 discharge
            // would not prove anything).
            for (ht, k) in [(ht1, 0u64), (ht2, 100u64)] {
                let mut tm = TableMut::__mint(ht);
                let (_b, k) = key_of(k);
                match hashtable_find_position_for_insert(&mut tm, k as *mut c_void, Intent::Replace)
                {
                    Target::PresentMut(em) => {
                        let old = em.as_ptr();
                        let rebuilt = OwnedEntry::__from_raw(old as *mut Entry);
                        hashtable_replace_reallocated_entry(&mut tm, old, rebuilt).ok();
                    }
                    _ => panic!("missing"),
                }
                drop(Box::from_raw(_b));
            }
            assert!(run1.bytes() > 0, "run 1 carries a pending charge");
            assert!(run2.bytes() > 0, "run 2 carries a pending charge");
            assert_eq!(open_count(), 2);
            abort_all();
            assert_eq!(open_count(), 0, "abort_all aborts every clone");
            assert!(inbox1.is_aborted() && inbox2.is_aborted());
            assert_eq!(run1.bytes(), 0, "run 1 charges discharged");
            assert_eq!(run2.bytes(), 0, "run 2 charges discharged");
            // Idempotent: a second abort visits no clone and is a no-op.
            abort_all();
            assert_eq!(open_count(), 0);
            assert_eq!(run1.bytes(), 0);
            assert_eq!(run2.bytes(), 0);
            hashtable_release(ht1);
            hashtable_release(ht2);
        }
    }

    /// Invariant #13 (Opus §D): `abort_run` with a stale (unattached) run id is
    /// a no-op — it must not touch another run's clones. Guard: the run filter
    /// in `abort_impl`; with the filter removed the live clone dies too.
    #[test]
    fn abort_run_stale_id_is_a_noop() {
        unsafe {
            let mut ty = u64_type();
            let ht = new_u64_ht(&raw mut ty);
            for v in 0..10u64 {
                assert!(hashtable_add(ht, mk(v)));
            }
            let run = new_run();
            let inbox = attach_in(ht, &run, LEGACY_OWNER, head(10, false));
            assert_eq!(open_count(), 1);
            let stale = new_run();
            abort_run(stale.id());
            assert_eq!(open_count(), 1, "a stale id aborts nothing");
            assert!(!inbox.is_aborted(), "the live clone is untouched");
            assert_eq!(super::run_open(run.id()), 1);
            abort_run(run.id());
            assert_eq!(open_count(), 0, "the live id still aborts");
            assert!(inbox.is_aborted());
            hashtable_release(ht);
        }
    }

    /// Invariant #13 (Opus §D): after the thread-local registry is torn down,
    /// `abort_all` and `open_count` are still safe (no `with` panic; abort is
    /// a no-op). Runs on a spawned thread so the real TLS destructor order
    /// applies: `AFTER` is initialized before `VIEWS`, so `VIEWS` drops first
    /// and `After::drop` calls the APIs with no registry.
    #[test]
    fn abort_all_is_teardown_safe() {
        use std::cell::Cell;

        static RAN: AtomicBool = AtomicBool::new(false);
        static VIEWS_GONE: AtomicBool = AtomicBool::new(false);
        static OPEN: AtomicUsize = AtomicUsize::new(usize::MAX);
        thread_local! {
            static AFTER: After = const { After {
                ht: Cell::new(std::ptr::null_mut()),
                ty: Cell::new(std::ptr::null_mut()),
            } };
        }
        struct After {
            ht: Cell<*mut Hashtable>,
            ty: Cell<*mut HashtableType>,
        }
        impl Drop for After {
            fn drop(&mut self) {
                // `VIEWS` must already be gone here (the test's premise, checked
                // below): both calls must stay safe without a registry.
                VIEWS_GONE.store(super::VIEWS.try_with(|_| ()).is_err(), Ordering::SeqCst);
                abort_all();
                OPEN.store(open_count(), Ordering::SeqCst);
                let ht = self.ht.replace(std::ptr::null_mut());
                if !ht.is_null() {
                    // SAFETY: `Registry::drop` already aborted the clone and
                    // removed the table from `MARKED`; its marker byte stays
                    // set, so this is the orphan release path.
                    // The boxed type outlives the release below.
                    unsafe { hashtable_release(ht) };
                }
                let ty = self.ty.replace(std::ptr::null_mut());
                if !ty.is_null() {
                    // SAFETY: this thread allocated the box and the table
                    // (released above) was its last user.
                    unsafe { drop(Box::from_raw(ty)) };
                }
                RAN.store(true, Ordering::SeqCst);
            }
        }
        std::thread::spawn(|| unsafe {
            // Initialize AFTER first and VIEWS second (via attach): destructors
            // run in reverse, so the registry is torn down before AFTER.
            AFTER.with(|_| ());
            let ty = Box::into_raw(Box::new(h_type()));
            let ht = hashtable_create(ty);
            let mut tm = TableMut::__mint(ht);
            h_set(&mut tm, b"f", b"v", EXPIRY_NONE);
            let _inbox = attach_ht(ht, false);
            assert_eq!(open_count(), 1);
            AFTER.with(|a| {
                a.ht.set(ht);
                a.ty.set(ty);
            });
        })
        .join()
        .expect("teardown thread");
        assert!(RAN.load(Ordering::SeqCst), "the teardown destructor ran");
        assert!(
            VIEWS_GONE.load(Ordering::SeqCst),
            "premise: VIEWS was torn down before After::drop ran"
        );
        assert_eq!(
            OPEN.load(Ordering::SeqCst),
            0,
            "open_count is 0 after VIEWS teardown"
        );
    }

    /// `run_bytes_shared`: every clone of a run shares one counter (M1, §2.1).
    /// Guard: the per-run `RUN_BYTES` map consulted by `attach`.
    #[test]
    fn red_run_bytes_shared() {
        unsafe {
            let mut ty = u64_type();
            let ht1 = new_u64_ht(&raw mut ty);
            let ht2 = new_u64_ht(&raw mut ty);
            for v in 0..10u64 {
                assert!(hashtable_add(ht1, mk(v)));
                assert!(hashtable_add(ht2, mk(100 + v)));
            }
            let run = next_run_id();
            let inbox1 = attach(ht1, run, head(10, false));
            let inbox2 = attach(ht2, run, head(10, false));
            // Touch only ht1: the charge must be visible from ht2's inbox.
            let mut tm = TableMut::__mint(ht1);
            let (_b, k) = key_of(0);
            match hashtable_find_position_for_insert(&mut tm, k as *mut c_void, Intent::Replace) {
                Target::PresentMut(em) => {
                    let old = em.as_ptr();
                    let rebuilt = OwnedEntry::__from_raw(old as *mut Entry);
                    hashtable_replace_reallocated_entry(&mut tm, old, rebuilt).ok();
                }
                _ => panic!("missing"),
            }
            drop(Box::from_raw(_b));
            assert!(inbox1.run_bytes() > 0, "touching clone charges the run");
            assert_eq!(
                inbox1.run_bytes(),
                inbox2.run_bytes(),
                "both clones of one run share the counter"
            );
            pump_until_drained();
            let mut got1 = drain_u64(&inbox1);
            got1.sort_unstable();
            assert_eq!(got1, (0..10).collect::<Vec<u64>>());
            let mut got2 = drain_u64(&inbox2);
            got2.sort_unstable();
            assert_eq!(got2, (100..110).collect::<Vec<u64>>());
            assert_eq!(inbox1.run_bytes(), 0, "drained run discharges");
            hashtable_release(ht1);
            hashtable_release(ht2);
        }
    }

    /// `run_bytes_teardown_removes`: the per-run map entry is removed once
    /// the run's last clone leaves — on seal, on abort, and when the owner
    /// thread exits with the clone still open (N3). Guard: the
    /// drain-then-remove in `Registry::drop` plus the seal/abort release.
    /// Each case mints a fresh run, so parallel tests cannot interfere.
    #[test]
    fn red_run_bytes_teardown_removes() {
        // Seal path: the last seal drops the entry.
        unsafe {
            let mut ty = u64_type();
            let ht = new_u64_ht(&raw mut ty);
            for v in 0..10u64 {
                assert!(hashtable_add(ht, mk(v)));
            }
            let run = next_run_id();
            let inbox = attach(ht, run, head(10, false));
            assert!(super::test_run_bytes_contains(run));
            pump_until_drained();
            assert!(inbox.is_sealed());
            assert!(
                !super::test_run_bytes_contains(run),
                "seal must drop the run entry"
            );
            hashtable_release(ht);
        }
        // Abort path: aborting the run's only clone drops the entry.
        unsafe {
            let mut ty = u64_type();
            let ht = new_u64_ht(&raw mut ty);
            for v in 0..10u64 {
                assert!(hashtable_add(ht, mk(v)));
            }
            let run = next_run_id();
            let inbox = attach(ht, run, head(10, false));
            assert!(super::test_run_bytes_contains(run));
            abort_run(run);
            assert!(inbox.is_aborted());
            assert!(
                !super::test_run_bytes_contains(run),
                "abort must drop the run entry"
            );
            hashtable_release(ht);
        }
        // Thread-teardown path: the owner thread exits with the clone open.
        // TLS cleanup drains the registry and must drop the entry too.
        // N9/Miri: `ty` (whose vtable `ht.rtype` borrows) must outlive the
        // spawned thread — dropping it first is a dangling-`rtype` read
        // that only Miri catches.
        let run = next_run_id();
        let mut ty = u64_type();
        let ht_p = SendPtr(unsafe {
            let ht = new_u64_ht(&raw mut ty);
            for v in 0..10u64 {
                assert!(hashtable_add(ht, mk(v)));
            }
            ht
        });
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let ht = ht_p.get();
            unsafe {
                let inbox = attach(ht, run, head(10, false));
                tx.send(Arc::clone(&inbox)).unwrap();
                // Exit with the clone still open: no seal, no abort.
            }
        })
        .join()
        .unwrap();
        let inbox = rx.recv().unwrap();
        assert!(inbox.is_aborted(), "unsealed drop must abort the inbox");
        assert!(
            !super::test_run_bytes_contains(run),
            "thread teardown must drop the run entry"
        );
        unsafe {
            hashtable_release(ht_p.get());
        }
        assert_eq!(open_count(), 0);
    }

    /// Emptying a marked table fails immediately (no pre-image destruction).
    /// Guard: the `view == 0` assert in `hashtable_empty`.
    #[test]
    fn red_empty_marked_fails() {
        unsafe {
            let mut ty = u64_type();
            let ht = new_u64_ht(&raw mut ty);
            assert!(hashtable_add(ht, mk(1)));
            let _inbox = attach_ht(ht, false);
            // `catch_unwind` (not `should_panic`) so the table is released
            // on both paths: Miri-leak-clean with identical RED semantics.
            let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                super::super::hashtable_empty(ht, None);
            }));
            assert!(res.is_err(), "emptying a marked table must panic");
            let msg = res.unwrap_err();
            let s = msg
                .downcast_ref::<String>()
                .map(String::as_str)
                .or_else(|| msg.downcast_ref::<&str>().copied())
                .unwrap_or("");
            assert!(s.contains("marked table"), "panic must name the guard");
            // Step 1d: release on a marked table adopts it; drive the reclaim
            // walk so the pinned table (and its `ty` vtable) is gone before
            // this stack frame returns.
            hashtable_release(ht);
            pump_until_drained();
        }
    }

    /// Set-member items (`varint mlen | member`) round-trip through the view.
    /// Guard: the `SetItem` vtable wiring.
    #[test]
    fn red_set_item_roundtrip() {
        unsafe {
            fn s_key(entry: *const c_void) -> *const c_void {
                entry
            }
            fn s_hash(key: *const c_void) -> u64 {
                let s = key as *const u8;
                unsafe {
                    super::super::hashtable_gen_hash_function(std::slice::from_raw_parts(
                        s,
                        entry::sds_len(s),
                    ))
                }
            }
            fn s_cmp(a: *const c_void, b: *const c_void) -> i32 {
                let (a, b) = (a as *const u8, b as *const u8);
                unsafe {
                    let (la, lb) = (entry::sds_len(a), entry::sds_len(b));
                    if la != lb {
                        return 1;
                    }
                    let (sa, sb) = (
                        std::slice::from_raw_parts(a, la),
                        std::slice::from_raw_parts(b, lb),
                    );
                    (sa != sb) as i32
                }
            }
            fn s_free(entry: *mut c_void) {
                unsafe { entry::sds_free_tmp(entry as *mut u8) };
            }
            let mut ty = HashtableType {
                entry_get_key: Some(s_key),
                hash_function: Some(s_hash),
                key_compare: Some(s_cmp),
                entry_destructor: Some(s_free),
                snapshot_item_len: Some(SetItem::item_len),
                snapshot_copy_range: Some(SetItem::copy_range),
                ..HashtableType::default()
            };
            let ht = hashtable_create(&raw mut ty);
            let members: Vec<Vec<u8>> =
                vec![b"alpha".to_vec(), b"beta".to_vec(), vec![b'x'; 70000]];
            let mut tm = TableMut::__mint(ht);
            for m in &members {
                let s = entry::sds_newlen_tmp(m);
                match hashtable_find_position_for_insert(&mut tm, s as *mut c_void, Intent::Probe) {
                    Target::Vacant(pos) => {
                        hashtable_insert_at_position(&mut tm, s as *mut c_void, &pos);
                    }
                    _ => panic!("dup"),
                }
            }
            let inbox = attach(
                ht,
                next_run_id(),
                CloneHead {
                    type_byte: b'S',
                    len: 3,
                    with_expiry: false,
                },
            );
            // Overwrite one member after attach (delete + re-add).
            pump_until_drained();
            let mut got: Vec<Vec<u8>> = Vec::new();
            while let Some(item) = inbox.pop() {
                let (data, n) = (item.data(), item.count());
                let mut c = 0u32;
                super::for_each_set_item(data, |member| {
                    got.push(member.to_vec());
                    c += 1;
                });
                assert_eq!(c, n);
            }
            got.sort();
            let mut want = members.clone();
            want.sort();
            assert_eq!(got, want);
            hashtable_release(ht);
        }
    }

    /// The `for_each_*_item` decoders consume exactly what `HashItem` /
    /// `SetItem` encode (the writer's 2a decoders live beside the encoders).
    ///
    /// With `with_expiry` the decoder always returns `Some(ms)`; a field with
    /// no expiry encodes the sentinel `EXPIRY_NONE` (`-1`, expire.h) and is
    /// therefore decoded as `Some(EXPIRY_NONE)`, never `None`. That is what
    /// `rdb_dump` writes unconditionally, so both the expiring and the
    /// non-expiring cases are pinned here.
    #[test]
    fn decoders_round_trip_encoder() {
        unsafe {
            let e = entry_create(b"field", b"value", 12345).into_raw();
            let mut buf = Vec::new();
            super::HashItem::copy_range(e as *mut c_void, true, 0, usize::MAX, &mut buf);
            entry_free(e);
            let no_expiry = entry_create(b"field2", b"value2", EXPIRY_NONE).into_raw();
            super::HashItem::copy_range(no_expiry as *mut c_void, true, 0, usize::MAX, &mut buf);
            entry_free(no_expiry);
            let mut got = Vec::new();
            super::for_each_hash_item(&buf, true, |f, v, x| got.push((f.to_vec(), v.to_vec(), x)));
            assert_eq!(
                got,
                vec![
                    (b"field".to_vec(), b"value".to_vec(), Some(12345)),
                    (b"field2".to_vec(), b"value2".to_vec(), Some(EXPIRY_NONE)),
                ]
            );

            let s = entry::sds_newlen_tmp(b"member");
            let mut sbuf = Vec::new();
            super::SetItem::copy_range(s as *mut c_void, false, 0, usize::MAX, &mut sbuf);
            entry::sds_free_tmp(s);
            let mut members = Vec::new();
            super::for_each_set_item(&sbuf, |m| members.push(m.to_vec()));
            assert_eq!(members, vec![b"member".to_vec()]);
        }
    }

    /// `pop_wait`/`take_items`/the abort reason (the writer's 2a-ii API).
    #[test]
    fn inbox_pop_wait_take_items_and_abort_reason() {
        let run = next_run_id();
        let bytes = super::run_bytes_for(run);
        let inbox = super::CloneInbox::new(head(2, false), &bytes, None);
        let c = super::Charge::new(3, &bytes);
        inbox.push(super::Item::bytes(vec![1, 2, 3], 1, c));
        match inbox.pop_wait(Duration::ZERO) {
            super::Pop::Item(item) => assert_eq!(item.data(), &[1, 2, 3]),
            _ => panic!("expected the queued item"),
        }
        assert!(matches!(inbox.pop_wait(Duration::ZERO), super::Pop::Empty));

        let c = super::Charge::new(3, &bytes);
        inbox.push(super::Item::bytes(vec![4, 5, 6], 1, c));
        let taken = inbox.take_items();
        assert_eq!(taken.len(), 1);
        assert_eq!(taken[0].data(), &[4, 5, 6]);
        assert_eq!(inbox.queued(), 0);

        inbox.seal();
        assert!(matches!(inbox.pop_wait(Duration::ZERO), super::Pop::Sealed));
        inbox.abort_with("retire with partial");
        assert!(matches!(
            inbox.pop_wait(Duration::ZERO),
            super::Pop::Aborted("retire with partial")
        ));
        assert_eq!(inbox.reason(), Some("retire with partial"));
    }

    #[cfg(test)]
    pub(crate) fn test_clone_charged(ht: *mut Hashtable) -> Option<(usize, usize)> {
        super::VIEWS.with(|r| {
            r.borrow()
                .by_table
                .get(&(ht as usize))
                .map(|st| (st.test_pending_charged(), st.test_bits_charged()))
        })
    }

    /// The run id of an open clone (L3 abort-path test hook).
    #[cfg(test)]
    pub(crate) fn test_run_of(ht: *mut Hashtable) -> Option<super::RunId> {
        super::VIEWS.with(|r| r.borrow().by_table.get(&(ht as usize)).map(|st| st.run))
    }

    /// Open clone's `remaining` seal budget (M5 test hook).
    #[cfg(test)]
    pub(crate) fn test_remaining(ht: *mut Hashtable) -> Option<usize> {
        super::VIEWS.with(|r| {
            r.borrow()
                .by_table
                .get(&(ht as usize))
                .map(|st| st.remaining)
        })
    }

    // MEDIUM-2 probe: single-slot bit tests on this thread since the last
    // reset (test-only counter inside `AttachBlock::bit`). Thread-local, so
    // parallel tests never pollute each other's counts. The scan test uses
    // it to prove word-skipping deterministically (zero probes over
    // all-ones words).
    #[cfg(test)]
    thread_local! {
        static BIT_PROBES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

    // R1 probe: bytes copied by `touch_slot` on this thread since the last
    // reset. Thread-local so parallel tests never pollute each other.
    #[cfg(test)]
    thread_local! {
        static TOUCH_COPY_BYTES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

    /// Record bytes copied by one `touch_slot` call (R1 test probe).
    #[cfg(test)]
    pub(super) fn test_touch_copy(n: usize) {
        TOUCH_COPY_BYTES.with(|c| c.set(c.get() + n));
    }

    #[cfg(test)]
    pub(crate) fn test_touch_copy_reset() {
        TOUCH_COPY_BYTES.with(|c| c.set(0));
    }

    #[cfg(test)]
    pub(crate) fn test_touch_copy_bytes() -> usize {
        TOUCH_COPY_BYTES.with(|c| c.get())
    }

    /// ADR-0010 (c) 4b: make the next synchronous captures artificially slow,
    /// so a test can force `snapshot_l1_stalls` without a huge fixture.
    #[cfg(test)]
    pub(super) fn test_set_l1_stall_us(us: u64) {
        super::TEST_L1_STALL_US.with(|c| c.set(us));
    }

    /// Delay hook called by `touch_slot` inside its measured region.
    #[cfg(test)]
    pub(super) fn test_l1_stall_delay() {
        let us = super::TEST_L1_STALL_US.with(|c| c.get());
        if us > 0 {
            std::thread::sleep(std::time::Duration::from_micros(us));
        }
    }

    // R1 probe: `pending.len()` at the moment a same-slot touch completes a
    // partial. The completed buffer must be pushed whole (no second copy),
    // so this stays at the pre-touch value; the old pending-extend shape
    // jumps by the entry length.
    #[cfg(test)]
    thread_local! {
        static TOUCH_PENDING_AT_COMPLETION: std::cell::Cell<Option<usize>> =
            const { std::cell::Cell::new(None) };
    }

    #[cfg(test)]
    pub(super) fn test_touch_pending_at_completion(n: usize) {
        TOUCH_PENDING_AT_COMPLETION.with(|c| c.set(Some(n)));
    }

    #[cfg(test)]
    pub(crate) fn test_touch_pending_reset() {
        TOUCH_PENDING_AT_COMPLETION.with(|c| c.set(None));
    }

    #[cfg(test)]
    pub(crate) fn test_touch_pending() -> Option<usize> {
        TOUCH_PENDING_AT_COMPLETION.with(|c| c.get())
    }

    // M4 probe: per-`advance_partial` counters. `steps` counts copy steps,
    // `total` sums their copied bytes, `max` is the largest single step.
    #[cfg(test)]
    thread_local! {
        static PARTIAL_STEPS: std::cell::Cell<(usize, usize, usize)> =
            const { std::cell::Cell::new((0, 0, 0)) };
    }

    #[cfg(test)]
    pub(super) fn test_partial_step(wrote: usize) {
        PARTIAL_STEPS.with(|c| {
            let (steps, total, max) = c.get();
            c.set((steps + 1, total + wrote, max.max(wrote)));
        });
    }

    #[cfg(test)]
    pub(crate) fn test_partial_steps_reset() {
        PARTIAL_STEPS.with(|c| c.set((0, 0, 0)));
    }

    /// `(steps, total advanced bytes, largest step)` since the last reset.
    #[cfg(test)]
    pub(crate) fn test_partial_steps() -> (usize, usize, usize) {
        PARTIAL_STEPS.with(|c| c.get())
    }

    /// R3 coverage: per-case counters for a same-slot touch that resumed an
    /// open partial and for completed `advance_partial` steps. Thread-local,
    /// reset per proptest case; other tests never pollute the proptest
    /// thread's totals.
    #[derive(Clone, Copy)]
    pub(crate) struct PartialCoverage {
        pub touch_resumes: usize,
        pub completions: usize,
        /// L3: `hashtable_release` on an open clone actually adopted.
        pub adopts: usize,
        /// 1d-ii M-c: reclaim resumed an already-open partial.
        pub reclaim_partial_advances: usize,
        /// 4c fix round 1 item 8: partials opened on an entry below
        /// `PARTIAL_MIN_LEN` (the check-before shape). Cumulative over the run.
        pub small_partial_opens: usize,
        pub cases: usize,
        pub cases_with_touch_resume: usize,
        pub cases_with_completion: usize,
        pub cases_with_adopt: usize,
        pub cases_with_reclaim_partial: usize,
    }

    #[cfg(test)]
    thread_local! {
        static PARTIAL_COVERAGE: std::cell::Cell<PartialCoverage> =
            const { std::cell::Cell::new(PartialCoverage {
                touch_resumes: 0,
                completions: 0,
                adopts: 0,
                reclaim_partial_advances: 0,
                small_partial_opens: 0,
                cases: 0,
                cases_with_touch_resume: 0,
                cases_with_completion: 0,
                cases_with_adopt: 0,
                cases_with_reclaim_partial: 0,
            }) };
    }

    #[cfg(test)]
    pub(super) fn test_cover_touch_resume() {
        PARTIAL_COVERAGE.with(|c| {
            let mut v = c.get();
            v.touch_resumes += 1;
            c.set(v);
        });
    }

    #[cfg(test)]
    pub(super) fn test_cover_partial_complete() {
        PARTIAL_COVERAGE.with(|c| {
            let mut v = c.get();
            v.completions += 1;
            c.set(v);
        });
    }

    #[cfg(test)]
    pub(super) fn test_cover_adopt() {
        PARTIAL_COVERAGE.with(|c| {
            let mut v = c.get();
            v.adopts += 1;
            c.set(v);
        });
    }

    #[cfg(test)]
    pub(super) fn test_cover_reclaim_partial() {
        PARTIAL_COVERAGE.with(|c| {
            let mut v = c.get();
            v.reclaim_partial_advances += 1;
            c.set(v);
        });
    }

    /// 4c fix round 1 item 8: a partial opened on an entry below
    /// `PARTIAL_MIN_LEN` (only reachable through the check-before).
    #[cfg(test)]
    pub(super) fn test_cover_small_partial_open() {
        PARTIAL_COVERAGE.with(|c| {
            let mut v = c.get();
            v.small_partial_opens += 1;
            c.set(v);
        });
    }

    #[cfg(test)]
    pub(crate) fn test_cover_case_completions() -> usize {
        PARTIAL_COVERAGE.with(|c| c.get().completions)
    }

    #[cfg(test)]
    pub(crate) fn test_cover_reset_case() {
        PARTIAL_COVERAGE.with(|c| {
            let mut v = c.get();
            v.touch_resumes = 0;
            v.completions = 0;
            v.adopts = 0;
            v.reclaim_partial_advances = 0;
            c.set(v);
        });
    }

    /// Fold the current case into the totals and return the snapshot.
    #[cfg(test)]
    pub(crate) fn test_cover_end_case() -> PartialCoverage {
        PARTIAL_COVERAGE.with(|c| {
            let mut v = c.get();
            v.cases += 1;
            if v.touch_resumes > 0 {
                v.cases_with_touch_resume += 1;
            }
            if v.completions > 0 {
                v.cases_with_completion += 1;
            }
            if v.adopts > 0 {
                v.cases_with_adopt += 1;
            }
            if v.reclaim_partial_advances > 0 {
                v.cases_with_reclaim_partial += 1;
            }
            let out = v;
            v.touch_resumes = 0;
            v.completions = 0;
            v.adopts = 0;
            v.reclaim_partial_advances = 0;
            c.set(v);
            out
        })
    }

    // M-a probe: inner root steps since the last reset (copy or drain work,
    // not calls). A pump with a past deadline must do exactly one step for
    // the first pinned clone and none for the rest.
    #[cfg(test)]
    thread_local! {
        static RECLAIM_STEPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

    #[cfg(test)]
    pub(super) fn test_cover_reclaim_step() {
        RECLAIM_STEPS.with(|c| c.set(c.get() + 1));
    }

    #[cfg(test)]
    pub(crate) fn test_reclaim_steps_reset() {
        RECLAIM_STEPS.with(|c| c.set(0));
    }

    #[cfg(test)]
    pub(crate) fn test_reclaim_steps() -> usize {
        RECLAIM_STEPS.with(|c| c.get())
    }

    // 4c fix round 1 (A7) probe: wall time of the pump's pinned reclaim pass.
    #[cfg(test)]
    thread_local! {
        static RECLAIM_NS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    }

    #[cfg(test)]
    pub(super) fn test_reclaim_ns(d: Duration) {
        RECLAIM_NS.with(|c| c.set(u64::try_from(d.as_nanos()).unwrap_or(u64::MAX)));
    }

    #[cfg(test)]
    pub(crate) fn test_reclaim_ns_take() -> u64 {
        RECLAIM_NS.with(|c| c.replace(0))
    }

    // 4c-A pump-tail probe: `(by_table lookups in steps 2 and 4, tail wall
    // time)` for the last pump call. `take` clears it so a test sees exactly
    // the call it drove.
    #[cfg(test)]
    thread_local! {
        static PUMP_TAIL: std::cell::Cell<Option<(usize, Duration)>> =
            const { std::cell::Cell::new(None) };
    }

    #[cfg(test)]
    pub(super) fn test_pump_tail(lookups: usize, tail: Duration) {
        PUMP_TAIL.with(|c| c.set(Some((lookups, tail))));
    }

    #[cfg(test)]
    pub(crate) fn test_pump_tail_take() -> Option<(usize, Duration)> {
        PUMP_TAIL.with(|c| c.take())
    }

    // 4c fix round 1 item 3 probe: `run_release_if_drained` calls since the
    // last reset. The O(1) path probes exactly one `open_by_run` entry per
    // call; a restored O(open) scan is caught by the N = 16 000 vs N = 16
    // timing assertion in `pump_tail_release_acceptance` (4c fix3 F4).
    #[cfg(test)]
    thread_local! {
        static RUN_RELEASE_SCANS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

    #[cfg(test)]
    pub(super) fn test_run_release_scans_add(n: usize) {
        RUN_RELEASE_SCANS.with(|c| c.set(c.get() + n));
    }

    #[cfg(test)]
    pub(crate) fn test_run_release_scans_reset() {
        RUN_RELEASE_SCANS.with(|c| c.set(0));
    }

    #[cfg(test)]
    pub(crate) fn test_run_release_scans() -> usize {
        RUN_RELEASE_SCANS.with(|c| c.get())
    }

    // 4c fix3 F4: nanoseconds spent inside `run_release_if_drained` since the
    // last reset. The whole pump tail legitimately carries an O(open) prefix
    // memmove in `remove_from_open` (≤ 128 KB at 16k clones), so the O(1) vs
    // O(open) release scan is timed here, not through the whole-tail figure.
    #[cfg(test)]
    thread_local! {
        static RUN_RELEASE_NS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    }

    #[cfg(test)]
    pub(super) fn test_release_ns_add(ns: u64) {
        RUN_RELEASE_NS.with(|c| c.set(c.get().saturating_add(ns)));
    }

    #[cfg(test)]
    pub(crate) fn test_release_ns_reset() {
        RUN_RELEASE_NS.with(|c| c.set(0));
    }

    #[cfg(test)]
    pub(crate) fn test_release_ns() -> u64 {
        RUN_RELEASE_NS.with(|c| c.get())
    }

    // 4c-B FQ-2(a) probe: the high-water `pending.len()` since the last reset.
    #[cfg(test)]
    thread_local! {
        static PENDING_HIGH_WATER: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

    #[cfg(test)]
    pub(super) fn test_pending_high_water(len: usize) {
        PENDING_HIGH_WATER.with(|c| c.set(c.get().max(len)));
    }

    #[cfg(test)]
    pub(crate) fn test_pending_high_water_reset() {
        PENDING_HIGH_WATER.with(|c| c.set(0));
    }

    #[cfg(test)]
    pub(crate) fn test_pending_high_water_value() -> usize {
        PENDING_HIGH_WATER.with(|c| c.get())
    }

    // 4c-B B2 probe: bytes copied by each copy step since the last reset
    // (one entry per step, in order). `test_step_bytes` is called from
    // `copy_step` and from each reclaim loop iteration that copies.
    #[cfg(test)]
    thread_local! {
        static STEP_BYTES: std::cell::RefCell<Vec<usize>> =
            const { std::cell::RefCell::new(Vec::new()) };
    }

    #[cfg(test)]
    pub(super) fn test_step_bytes(copied: usize) {
        STEP_BYTES.with(|v| v.borrow_mut().push(copied));
    }

    #[cfg(test)]
    pub(crate) fn test_step_bytes_reset() {
        STEP_BYTES.with(|v| v.borrow_mut().clear());
    }

    /// `(copy steps that copied bytes, total copied bytes, largest step)` since
    /// the last reset. Zero-byte steps (`Drained`, `Yielded`) are not copy
    /// steps and are excluded from the count (4c fix round 1 item 9).
    #[cfg(test)]
    pub(crate) fn test_step_bytes_stats() -> (usize, usize, usize) {
        STEP_BYTES.with(|v| {
            let v = v.borrow();
            (
                v.iter().filter(|&&b| b > 0).count(),
                v.iter().copied().sum(),
                v.iter().copied().max().unwrap_or(0),
            )
        })
    }

    // 4c-A O1 probe: copy steps taken by pass 2 (the head remainder).
    #[cfg(test)]
    thread_local! {
        static HEAD_REMAINDER_STEPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

    #[cfg(test)]
    pub(super) fn test_head_remainder_step() {
        HEAD_REMAINDER_STEPS.with(|c| c.set(c.get() + 1));
    }

    #[cfg(test)]
    pub(crate) fn test_head_remainder_steps_reset() {
        HEAD_REMAINDER_STEPS.with(|c| c.set(0));
    }

    #[cfg(test)]
    pub(crate) fn test_head_remainder_steps() -> usize {
        HEAD_REMAINDER_STEPS.with(|c| c.get())
    }

    #[cfg(test)]
    pub(super) fn test_bit_probe() {
        BIT_PROBES.with(|c| c.set(c.get() + 1));
    }

    /// Reset the MEDIUM-2 probe counter.
    #[cfg(test)]
    pub(crate) fn test_bit_probes_reset() {
        BIT_PROBES.with(|c| c.set(0));
    }

    /// Read the MEDIUM-2 probe counter.
    #[cfg(test)]
    pub(crate) fn test_bit_probes() -> usize {
        BIT_PROBES.with(|c| c.get())
    }

    /// Drive one cursor scan on `ht`'s clone (MEDIUM-2 test hook). Returns
    /// the parked slot, or `None` on drain/deadline-yield; the cursor hook
    /// below distinguishes the two.
    #[cfg(test)]
    pub(crate) fn test_find_next_slot(
        ht: *mut Hashtable,
        deadline: std::time::Instant,
    ) -> Option<(usize, usize)> {
        super::VIEWS.with(|r| {
            let mut reg = r.borrow_mut();
            let st = reg.by_table.get_mut(&(ht as usize))?;
            super::find_next_slot(st, deadline)
        })
    }

    /// The clone's copy cursor (MEDIUM-2 test hook).
    #[cfg(test)]
    pub(crate) fn test_cursor(ht: *mut Hashtable) -> Option<(usize, usize)> {
        super::VIEWS.with(|r| r.borrow().by_table.get(&(ht as usize)).map(|st| st.cursor))
    }
    /// Attach geometry of block `pos`: `(start, n)` (MEDIUM-2 test hook).
    #[cfg(test)]
    pub(crate) fn test_block_span(ht: *mut Hashtable, pos: usize) -> Option<(usize, usize)> {
        super::VIEWS.with(|r| {
            r.borrow().by_table.get(&(ht as usize)).and_then(|st| {
                st.blocks
                    .get(pos)
                    .and_then(|b| b.as_ref().map(|blk| (blk.start, blk.n)))
            })
        })
    }

    /// Whether the cold-path MARKED map still lists `ht` (proptest hook:
    /// seal/abort/release must remove the entry).
    #[cfg(test)]
    pub(crate) fn test_marked_contains(ht: *mut Hashtable) -> bool {
        super::MARKED
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains_key(&(ht as usize))
    }

    /// Whether the table's marker byte is set (R2/M8 release-path hook).
    #[cfg(test)]
    pub(crate) unsafe fn test_view_marked(ht: *mut Hashtable) -> bool {
        unsafe { Hashtable::view_is_marked(ht) }
    }

    /// Run the thread-local `Registry::drop` body in place (L4/L7 test hook):
    /// replacing the registry drops it with the same drain/abort/marker
    /// cleanup as thread teardown, without spawning a thread. The marker byte
    /// is left set, exactly as `Drop` leaves it.
    #[cfg(test)]
    pub(crate) fn test_drop_registry() {
        super::VIEWS.with(|r| {
            let mut reg = r.borrow_mut();
            *reg = super::Registry::new();
        });
    }

    /// Inbox item metadata `(payload len, item count, charged bytes)`, in
    /// queue order, without popping (R1 test hook).
    #[cfg(test)]
    pub(crate) fn test_inbox_items(inbox: &Arc<super::CloneInbox>) -> Vec<(usize, u32, usize)> {
        inbox
            .state
            .lock()
            .unwrap()
            .items
            .iter()
            .map(|it| (it.data().len(), it.count(), it.charge_bytes()))
            .collect()
    }

    /// Captured bit of attach slot `(blk_pos, root)` (L-b pin hook).
    #[cfg(test)]
    pub(crate) fn test_bit(ht: *mut Hashtable, blk_pos: usize, root: usize) -> Option<bool> {
        super::VIEWS.with(|r| {
            r.borrow().by_table.get(&(ht as usize)).and_then(|st| {
                st.blocks.get(blk_pos).and_then(|b| {
                    b.as_ref().and_then(|blk| {
                        if blk.retired || root < blk.start || root >= blk.n {
                            None
                        } else {
                            Some(blk.bit(root))
                        }
                    })
                })
            })
        })
    }

    /// Current shrink/expand cursor (`None` when not rehashing). L-b pin
    /// hook: proves the empty-visit loop advanced past empty roots.
    #[cfg(test)]
    pub(crate) fn test_rehash_idx(ht: *mut Hashtable) -> Option<usize> {
        unsafe { super::super::is_rehashing(ht).then(|| (*ht).view_rehash_start()) }
    }

    /// Open partial: `(slot, depth, pos, off, charged bytes)` (1c test hook).
    /// `None` when no partial is open.
    #[allow(clippy::type_complexity)]
    #[cfg(test)]
    pub(crate) fn test_partial(
        ht: *mut Hashtable,
    ) -> Option<((usize, usize), usize, usize, usize, usize)> {
        super::VIEWS.with(|r| {
            r.borrow().by_table.get(&(ht as usize)).and_then(|st| {
                st.partial
                    .as_ref()
                    .map(|p| (p.slot, p.depth, p.pos, p.off, p._c.bytes()))
            })
        })
    }

    /// Field name of the entry held by the open partial (R3 op hook). Uses
    /// the same base-pointer table resolution as `advance_partial`, so it is
    /// correct across an abort-shrink table swap.
    #[cfg(test)]
    pub(crate) unsafe fn test_partial_field(ht: *mut Hashtable) -> Option<Vec<u8>> {
        unsafe {
            super::VIEWS.with(|r| {
                let reg = r.borrow();
                let st = reg.by_table.get(&(ht as usize))?;
                let p = st.partial.as_ref()?;
                let blk = st.blocks[p.slot.0].as_ref()?;
                let table = if (*st.table).view_table_base(0) == blk.base {
                    0
                } else {
                    1
                };
                let base = (*st.table).view_table_base(table);
                let e = super::walk_to(base, p.slot.1, p.depth, p.pos)?;
                Some(entry::entry_get_field_bytes(e as *const Entry).to_vec())
            })
        }
    }

    /// Pin bytes still outstanding on the clone's `Charge` (1d hook).
    #[cfg(test)]
    pub(crate) fn test_pin_bytes(ht: *mut Hashtable) -> Option<usize> {
        super::VIEWS.with(|r| {
            r.borrow()
                .by_table
                .get(&(ht as usize))
                .and_then(|st| st.pin.as_ref().map(|c| c.bytes()))
        })
    }

    /// `(pinned, reclaim cursor)` of the open clone (1d hook).
    #[cfg(test)]
    pub(crate) fn test_reclaim_state(ht: *mut Hashtable) -> Option<(bool, Option<(usize, usize)>)> {
        super::VIEWS.with(|r| {
            r.borrow()
                .by_table
                .get(&(ht as usize))
                .map(|st| (st.pinned, st.reclaim))
        })
    }

    /// Bytes queued in the open clone's inbox (4c fix round 1 A8 hook: proves
    /// which pinned clone a reclaim step actually stepped).
    #[cfg(test)]
    pub(crate) fn test_inbox_queued(ht: *mut Hashtable) -> usize {
        super::VIEWS.with(|r| {
            r.borrow()
                .by_table
                .get(&(ht as usize))
                .map_or(0, |st| st.inbox.queued_bytes())
        })
    }

    // 1d bio capture: collect the view's free jobs on this thread instead of
    // running them, so a test can inspect the pin handoff deterministically.
    thread_local! {
        static BIO_JOBS: std::cell::RefCell<Vec<super::BioJob>> =
            const { std::cell::RefCell::new(Vec::new()) };
    }

    fn capture_entries(job: super::EntriesFree) {
        BIO_JOBS.with(|v| v.borrow_mut().push(super::BioJob::Entries(job)));
    }

    fn capture_table(job: super::TableFree) {
        BIO_JOBS.with(|v| v.borrow_mut().push(super::BioJob::Table(job)));
    }

    /// Installs the capture hooks for the test's lifetime.
    struct BioCapture;

    impl BioCapture {
        fn install() -> BioCapture {
            super::set_test_bio_hooks(Some(capture_entries), Some(capture_table));
            BioCapture
        }
    }

    impl Drop for BioCapture {
        fn drop(&mut self) {
            super::set_test_bio_hooks(None, None);
        }
    }

    fn take_bio_jobs() -> Vec<super::BioJob> {
        BIO_JOBS.with(|v| std::mem::take(&mut *v.borrow_mut()))
    }

    /// Run captured jobs as the bio thread would.
    fn run_jobs(jobs: Vec<super::BioJob>) {
        for job in jobs {
            // SAFETY: each job exclusively owns its entries/table.
            unsafe {
                match job {
                    super::BioJob::Entries(e) => super::free_entries_inline(e),
                    super::BioJob::Table(t) => super::free_table_inline(t),
                }
            }
        }
    }

    /// Run the captured jobs as the bio thread would.
    fn run_bio_jobs() {
        run_jobs(take_bio_jobs());
    }

    /// The remaining pin charge carried by the captured table job (`None` when
    /// no table job was queued).
    fn table_job_charge(jobs: &[super::BioJob]) -> Option<usize> {
        jobs.iter().find_map(|j| match j {
            super::BioJob::Table(t) => Some(t.charge.bytes()),
            super::BioJob::Entries(_) => None,
        })
    }

    // --- 1c partial tests (Appendix A + §9 scripts) ------------------------------------

    /// Deterministic big value: every byte is `seed`, so a cross-entry mix-up
    /// fails loudly instead of passing silently.
    fn bigval(seed: u8, len: usize) -> Vec<u8> {
        vec![seed; len]
    }

    /// Current root count of table 0 (single-block tables in these tests).
    unsafe fn table_n(ht: *mut Hashtable) -> usize {
        unsafe { super::super::num_buckets((*ht).view_table_exp(0)) }
    }

    /// Field name hashing to `want` under the table's current mask. The table
    /// must not be rehashing (single block). Deterministic: the hash is
    /// stable, so the first hit is fixed.
    unsafe fn field_for_root(ht: *mut Hashtable, want: usize, tag: &str) -> Vec<u8> {
        unsafe {
            assert!(!is_rehashing(ht));
            let n = table_n(ht);
            for i in 0u32.. {
                let f = format!("{tag}-{i:06}");
                let k = tmp_key(f.as_bytes());
                let h = h_hash(k.0 as *mut c_void);
                if (h as usize) & (n - 1) == want {
                    return f.into_bytes();
                }
            }
            unreachable!();
        }
    }

    /// Insert through the funnel (pre-attach plain path needs no mint).
    unsafe fn raw_h_set(ht: *mut Hashtable, field: &[u8], value: &[u8]) {
        unsafe {
            let mut tm = TableMut::__mint(ht);
            h_set(&mut tm, field, value, EXPIRY_NONE);
        }
    }

    /// Assert the record equals `want` (order-free), the clone is sealed and
    /// discharged, and `check_live` sees the expected post-image.
    fn drain_and_check(
        inbox: &Arc<super::CloneInbox>,
        want: &[(Vec<u8>, Vec<u8>)],
        check_live: impl Fn(),
    ) {
        pump_until_drained();
        assert_eq!(open_count(), 0);
        assert!(inbox.is_sealed());
        let mut got = drain_hash(inbox);
        got.sort();
        let mut want: Vec<(Vec<u8>, Vec<u8>, Option<i64>)> = want
            .iter()
            .map(|(f, v)| (f.clone(), v.clone(), None))
            .collect();
        want.sort();
        assert_eq!(got, want, "record must equal the frozen pre-image");
        check_live();
        assert_eq!(inbox.run_bytes(), 0, "per-run charges discharged");
    }

    /// Locate `field` in the live table: `(table, root, depth, pos)`.
    unsafe fn test_entry_pos(
        ht: *mut Hashtable,
        field: &[u8],
    ) -> Option<(usize, usize, usize, usize)> {
        unsafe {
            for t in 0..2 {
                let base = (*ht).view_table_base(t);
                if base.is_null() {
                    continue;
                }
                let exp = (*ht).view_table_exp(t);
                if exp < 0 {
                    continue;
                }
                let n = super::super::num_buckets(exp);
                for root in 0..n {
                    let mut b = base.add(root);
                    let mut depth = 0;
                    while !b.is_null() {
                        let npos = (*b).num_positions();
                        for pos in 0..npos {
                            if (*b).filled(pos) {
                                let e = (*b).entry(pos) as *const Entry;
                                if entry::entry_get_field_bytes(e) == field {
                                    return Some((t, root, depth, pos));
                                }
                            }
                        }
                        b = (*b).child();
                        depth += 1;
                    }
                }
            }
            None
        }
    }

    /// Same-slot table: slot 0 holds `[small_a, huge_b, small_c]` in walk
    /// order (single bucket, no rehash). Returns the table and the frozen
    /// pre-image. The walk-order assumption is self-checked by the caller
    /// through `test_partial`. Works with any root count (all three collide
    /// to root 0).
    #[allow(clippy::type_complexity)]
    unsafe fn same_slot_table(
        ty: *mut HashtableType,
        b_seed: u8,
    ) -> (
        *mut Hashtable,
        Vec<u8>,
        Vec<u8>,
        Vec<u8>,
        Vec<(Vec<u8>, Vec<u8>)>,
    ) {
        unsafe {
            hashtable_set_resize_policy(ResizePolicy::Allow);
            let ht = hashtable_create(ty);
            // The probe stays resident: with no delete there is never a
            // hole-fill, so positions stay in insertion order (first-free).
            raw_h_set(ht, b"probe", b"p");
            let a = field_for_root(ht, 0, "a");
            let b = field_for_root(ht, 0, "b");
            let c = field_for_root(ht, 0, "c");
            raw_h_set(ht, &a, b"va");
            raw_h_set(ht, &b, &bigval(b_seed, 300 * 1024));
            raw_h_set(ht, &c, b"vc");
            // Adjacency is the real requirement: `a` immediately before `b`,
            // `c` immediately after, on one chain (depth 0).
            let pa = test_entry_pos(ht, &a).unwrap();
            let pb = test_entry_pos(ht, &b).unwrap();
            let pc = test_entry_pos(ht, &c).unwrap();
            assert_eq!((pa.0, pa.1, pa.2), (pb.0, pb.1, pb.2));
            assert_eq!((pb.0, pb.1, pb.2), (pc.0, pc.1, pc.2));
            assert_eq!(pa.2, 0, "single-bucket chain");
            assert_eq!((pa.3 + 1, pb.3 + 1), (pb.3, pc.3), "insertion order");
            let frozen = vec![
                (b"probe".to_vec(), b"p".to_vec()),
                (a.clone(), b"va".to_vec()),
                (b.clone(), bigval(b_seed, 300 * 1024)),
                (c.clone(), b"vc".to_vec()),
            ];
            (ht, a, b, c, frozen)
        }
    }

    /// `partial_restart_on_touch` (Appendix A, same-slot lemma step 4): a
    /// same-slot touch resumes from the partial cursor `(depth, pos, off)`
    /// instead of restarting at the chain start. Guard: the `from` resume in
    /// `touch_slot` (the `(d, p) < (fd, fp)` skip). Guard-removed (skip
    /// deleted), the prefix before the partial is emitted twice and the
    /// record breaks.
    #[test]
    fn partial_restart_on_touch() {
        unsafe {
            let mut ty = h_type();
            let (ht, a, b, c, frozen) = same_slot_table(&raw mut ty, 0xB0);
            let inbox = attach_ht(ht, false);
            // One copy step: copies `probe` + `a`, opens the partial on
            // `b`; the check-before (4c-B B2) opens it at `off = 0`, then one
            // more step advances it by the 64 KiB window.
            pump_until_partial_mid(ht);
            let bpos = test_entry_pos(ht, &b).unwrap();
            assert_eq!(bpos.2, 0, "single-bucket chain");
            let part = test_partial(ht).expect("one pump must open the partial");
            assert_eq!(part.0, (0, bpos.1), "huge entry's slot");
            assert_eq!((part.1, part.2), (bpos.2, bpos.3));
            assert_eq!(part.3, super::PARTIAL_STEP_MAX);
            // Interrupt AT the partial entry: replace its value. The touch
            // must complete `b` from `off` with the OLD bytes.
            {
                let mut tm = TableMut::__mint(ht);
                h_set(&mut tm, &b, &bigval(0xBB, 300 * 1024), EXPIRY_NONE);
            }
            assert_eq!(test_partial(ht), None, "touch captures its own slot");
            drain_and_check(&inbox, &frozen, || {
                // Live post-image: `a` and `c` unchanged, `b` replaced.
                for (f, want) in [
                    (a.clone(), b"va".to_vec()),
                    (b.clone(), bigval(0xBB, 300 * 1024)),
                    (c.clone(), b"vc".to_vec()),
                ] {
                    let k = tmp_key(&f);
                    let mut found: *const c_void = std::ptr::null();
                    assert!(hashtable_find(ht, k.0 as *const c_void, Some(&mut found)));
                    assert_eq!(
                        entry::entry_get_value_bytes(found as *const Entry).to_vec(),
                        want
                    );
                }
            });
            hashtable_set_resize_policy(ResizePolicy::Allow);
            hashtable_release(ht);
        }
    }

    /// R1: a same-slot touch that completes a partial pushes the whole
    /// completed buffer as one item (like `advance_partial`), not a second
    /// copy through `pending`. The huge entry is last in the chain, so the
    /// touch copies only its remaining suffix; the record is byte-exact.
    #[test]
    fn partial_touch_pushes_completed_item() {
        unsafe {
            let mut ty = h_type();
            hashtable_set_resize_policy(ResizePolicy::Allow);
            let ht = hashtable_create(&raw mut ty);
            raw_h_set(ht, b"probe", b"p");
            let a = field_for_root(ht, 0, "r1-a");
            let b = field_for_root(ht, 0, "r1-b");
            raw_h_set(ht, &a, b"va");
            let big = bigval(0x7E, 1536 * 1024);
            raw_h_set(ht, &b, &big);
            let pb = test_entry_pos(ht, &b).unwrap();
            assert_eq!(pb.2, 0, "single-bucket chain");
            let frozen = vec![
                (b"probe".to_vec(), b"p".to_vec()),
                (a.clone(), b"va".to_vec()),
                (b.clone(), big.clone()),
            ];
            let inbox = attach_ht(ht, false);
            // The check-before opens the partial on `b` at off 0 (after the
            // small `a`); one more step fills the 64 KiB window.
            pump_until_partial_mid(ht);
            let part = test_partial(ht).expect("one pump must open the partial");
            assert_eq!(part.0, (0, pb.1));
            assert_eq!((part.1, part.2), (pb.2, pb.3));
            let off = part.3;
            assert_eq!(off, super::PARTIAL_STEP_MAX);
            let run_before = inbox.run_bytes();
            test_touch_pending_reset();
            let items_charge_before: usize =
                test_inbox_items(&inbox).iter().map(|(_, _, c)| *c).sum();
            assert_eq!(
                run_before,
                items_charge_before + part.4,
                "before: items plus the open partial's charge"
            );
            test_touch_copy_reset();
            {
                let mut tm = TableMut::__mint(ht);
                h_set(&mut tm, &b, &bigval(0x7F, 1024 * 1024), EXPIRY_NONE);
            }
            assert_eq!(test_partial(ht), None, "touch captures its own slot");
            let items = test_inbox_items(&inbox);
            let huge: Vec<(usize, u32, usize)> = items
                .iter()
                .copied()
                .filter(|(len, n, _)| *n == 1 && *len >= 1024 * 1024)
                .collect();
            assert_eq!(huge.len(), 1, "the completed partial is exactly one item");
            let (total, n, charge) = huge[0];
            assert_eq!(n, 1);
            assert_eq!(charge, total, "the item carries exactly one charge");
            assert_eq!(
                test_touch_pending(),
                Some(0),
                "the completed partial must not be copied into pending"
            );
            assert_eq!(
                test_touch_copy_bytes(),
                total - off,
                "the touch copies only the remaining suffix"
            );
            let items_charge_after: usize = items.iter().map(|(_, _, c)| *c).sum();
            assert_eq!(
                items_charge_after,
                items_charge_before + total,
                "the partial moves into one item, with no second copy"
            );
            let (pending_c, bits_c) = test_clone_charged(ht).unwrap();
            assert_eq!(pending_c, 0, "no duplicate bytes left in pending");
            assert_eq!(
                inbox.run_bytes(),
                items_charge_after + bits_c,
                "the only extra charge is the capture bitmap"
            );
            drain_and_check(&inbox, &frozen, || {
                let k = tmp_key(&b);
                let mut found: *const c_void = std::ptr::null();
                assert!(hashtable_find(ht, k.0 as *const c_void, Some(&mut found)));
                assert_eq!(
                    entry::entry_get_value_bytes(found as *const Entry).to_vec(),
                    bigval(0x7F, 1024 * 1024)
                );
            });
            hashtable_set_resize_policy(ResizePolicy::Allow);
            hashtable_release(ht);
        }
    }

    /// 4c-B B3 RED `touch_huge_entry_is_own_exact_item`: a touch-captured
    /// entry ≥ 64 KiB is its own exact-size `n == 1` item, never routed
    /// through `pending`. Mutation: route the huge entry through `pending`
    /// (the pre-B3 code), which drives the pending high water over 64 KiB and
    /// emits a multi-entry item.
    #[test]
    fn touch_huge_entry_is_own_exact_item() {
        unsafe {
            hashtable_set_resize_policy(ResizePolicy::Avoid);
            let mut ty = h_type();
            let ht = hashtable_create(&raw mut ty);
            raw_h_set(ht, b"probe", b"p");
            let s1 = field_for_root(ht, 0, "own-s1");
            let h = field_for_root(ht, 0, "own-h");
            let s2 = field_for_root(ht, 0, "own-s2");
            let v1 = b"small-one".to_vec();
            // Miri scales the 1 MiB entry to 256 KiB (still ≥ PARTIAL_MIN_LEN,
            // so it stays a touch-captured own item).
            let huge_len = if cfg!(miri) { 256 * 1024 } else { 1024 * 1024 };
            let huge = bigval(0x81, huge_len);
            let v2 = b"small-two".to_vec();
            raw_h_set(ht, &s1, &v1);
            raw_h_set(ht, &h, &huge);
            raw_h_set(ht, &s2, &v2);
            let frozen = vec![
                (b"probe".to_vec(), b"p".to_vec()),
                (s1.clone(), v1),
                (h.clone(), huge.clone()),
                (s2.clone(), v2),
            ];
            let inbox = attach_ht(ht, false);
            // No pump: the huge entry is NOT a partial when the touch runs.
            assert_eq!(
                test_partial(ht),
                None,
                "the huge entry must not be a partial"
            );
            test_pending_high_water_reset();
            {
                let mut tm = TableMut::__mint(ht);
                h_set(&mut tm, &s1, b"small-one-new", EXPIRY_NONE);
            }
            assert_eq!(
                test_partial(ht),
                None,
                "the touch must not open a partial on the huge entry"
            );
            let items = test_inbox_items(&inbox);
            let huge_items: Vec<(usize, u32, usize)> = items
                .iter()
                .copied()
                .filter(|(len, n, _)| *n == 1 && *len >= huge.len())
                .collect();
            assert_eq!(
                huge_items.len(),
                1,
                "the huge touch-captured entry is exactly one item"
            );
            let (len, n, charge) = huge_items[0];
            assert_eq!(n, 1);
            assert!(
                len >= huge.len() && len <= huge.len() + 1024,
                "item length is the encoded huge entry (got {len})"
            );
            assert_eq!(charge, len, "the item carries exactly its buffer capacity");
            assert!(
                test_pending_high_water_value() < super::PENDING_ITEM_MAX,
                "the huge entry never enters pending (high water {})",
                test_pending_high_water_value()
            );
            drain_and_check(&inbox, &frozen, || {
                let k = tmp_key(&s1);
                let mut found: *const c_void = std::ptr::null();
                assert!(hashtable_find(ht, k.0 as *const c_void, Some(&mut found)));
                assert_eq!(
                    entry::entry_get_value_bytes(found as *const Entry),
                    b"small-one-new"
                );
            });
            hashtable_set_resize_policy(ResizePolicy::Allow);
            hashtable_release(ht);
        }
    }

    /// L4/L7: dropping a clone that still has an open partial discharges the
    /// partial's `Charge` (the `Registry::drop` path at thread teardown).
    #[test]
    fn drop_clone_with_partial_discharges() {
        unsafe {
            let mut ty = h_type();
            hashtable_set_resize_policy(ResizePolicy::Allow);
            let ht = hashtable_create(&raw mut ty);
            raw_h_set(ht, b"huge", &bigval(0xDD, 300 * 1024));
            let inbox = attach_ht(ht, false);
            pump_until_partial(ht);
            assert!(test_partial(ht).is_some(), "partial must be open");
            assert!(inbox.run_bytes() > 0, "the partial is charged");
            // Run the registry-teardown drop body in place.
            test_drop_registry();
            assert_eq!(open_count(), 0);
            assert!(inbox.is_aborted(), "Drop must abort the unsealed inbox");
            assert_eq!(inbox.run_bytes(), 0, "Drop discharges the partial charge");
            assert!(!test_marked_contains(ht), "Drop removes the MARKED entry");
            // The marker is left set for the orphan release path.
            assert!(test_view_marked(ht));
            hashtable_release(ht);
            hashtable_set_resize_policy(ResizePolicy::Allow);
        }
    }

    /// `partial_skip_on_touch` (Appendix A): once a slot is captured, a second
    /// touch to the same slot is skipped via the captured-bit check — even
    /// when the first touch completed a partial there. Guard: the bit
    /// early-return in `touch_cold`. Guard-removed, the second touch
    /// re-copies the whole chain and the record duplicates it.
    #[test]
    fn partial_skip_on_touch() {
        unsafe {
            let mut ty = h_type();
            let (ht, _a, b, c, frozen) = same_slot_table(&raw mut ty, 0xB1);
            let inbox = attach_ht(ht, false);
            pump_until_partial(ht);
            assert!(test_partial(ht).is_some());
            // First touch captures the slot (completes the partial).
            {
                let mut tm = TableMut::__mint(ht);
                h_set(&mut tm, &b, &bigval(0xBB, 300 * 1024), EXPIRY_NONE);
            }
            assert_eq!(test_partial(ht), None);
            // Second touch to the same slot must be a no-op.
            {
                let mut tm = TableMut::__mint(ht);
                h_set(&mut tm, &c, b"vc2", EXPIRY_NONE);
            }
            assert_eq!(test_partial(ht), None);
            drain_and_check(&inbox, &frozen, || {
                let k = tmp_key(&c);
                let mut found: *const c_void = std::ptr::null();
                assert!(hashtable_find(ht, k.0 as *const c_void, Some(&mut found)));
                assert_eq!(entry::entry_get_value_bytes(found as *const Entry), b"vc2");
            });
            hashtable_set_resize_policy(ResizePolicy::Allow);
            hashtable_release(ht);
        }
    }

    /// `partial_sibling_touch` (Appendix A, cross-chain lemma N1 step 5): a
    /// touch on a sibling slot neither reads nor modifies the open partial.
    /// Guard: the `partial.slot == slot` filter on `from` (plus clear-only-
    /// own in `touch_slot`). Guard-removed (filter dropped), the sibling
    /// touch completes the foreign partial with the wrong chain's bytes and
    /// the record breaks.
    #[test]
    fn partial_sibling_touch() {
        unsafe {
            let mut ty = h_type();
            hashtable_set_resize_policy(ResizePolicy::Allow);
            let ht = hashtable_create(&raw mut ty);
            // Allocate a multi-root block directly (no probe entry): an empty
            // table expands and completes at once, so slots 0 and 1 exist as
            // one block and slot 0's first entry can be the huge.
            assert!(hashtable_expand(ht, 16), "explicit expand must start");
            hashtable_set_resize_policy(ResizePolicy::Avoid);
            settle_rehash_h(ht);
            hashtable_set_resize_policy(ResizePolicy::Allow);
            assert!(table_n(ht) >= 2);
            assert!(!is_rehashing(ht));
            // Slot 0: huge + small; slot 1: huge + small. The huge is first
            // in each slot (position 0) so the sibling chain always holds an
            // entry at the partial's `(depth, pos)` — the precondition that
            // keeps the guard-removed RED non-tautological.
            let a0 = field_for_root(ht, 0, "sib-a0");
            let b0 = field_for_root(ht, 0, "sib-b0");
            let a1 = field_for_root(ht, 1, "sib-a1");
            let b1 = field_for_root(ht, 1, "sib-b1");
            raw_h_set(ht, &b0, &bigval(0xC0, 300 * 1024));
            raw_h_set(ht, &a0, b"v0");
            raw_h_set(ht, &b1, &bigval(0xC1, 300 * 1024));
            raw_h_set(ht, &a1, b"v1");
            let frozen = vec![
                (a0.clone(), b"v0".to_vec()),
                (b0.clone(), bigval(0xC0, 300 * 1024)),
                (a1.clone(), b"v1".to_vec()),
                (b1.clone(), bigval(0xC1, 300 * 1024)),
            ];
            let inbox = attach_ht(ht, false);
            // One copy step opens the partial on slot 0 (`b0` begun).
            pump_until_partial(ht);
            let b0pos = test_entry_pos(ht, &b0).unwrap();
            assert_eq!(b0pos.2, 0, "single-bucket chain");
            let before = test_partial(ht).expect("one pump must open the partial");
            assert_eq!(before.0, (0, b0pos.1), "partial must sit on slot 0");
            assert_eq!((before.1, before.2), (b0pos.2, b0pos.3));
            assert_eq!(before.3, super::PARTIAL_STEP_MAX);
            // MEDIUM-2: the sibling chain must genuinely hold an entry at the
            // partial's `(depth, pos)`. Without this precondition a guard-
            // removed sibling touch could walk past the end of slot 1 without
            // completing the foreign partial, and the RED would silently pass
            // when the hash layout moves `b1` to another position.
            let sib = test_entry_pos(ht, &b1).unwrap();
            assert_eq!(
                (sib.1, sib.2, sib.3),
                (1, before.1, before.2),
                "sibling chain must hold an entry at the partial's (depth, pos)"
            );
            // Sibling touch: replace the small entry on slot 1. Slot 1 is
            // captured (its huge entry copied whole — accepted L1 stall) and
            // the slot-0 partial is untouched.
            {
                let mut tm = TableMut::__mint(ht);
                h_set(&mut tm, &a1, b"v1-new", EXPIRY_NONE);
            }
            assert_eq!(
                test_partial(ht),
                Some(before),
                "sibling touch must not read or modify the partial"
            );
            assert_eq!(
                test_remaining(ht).unwrap(),
                3,
                "slot 0 plus the two empty slots stay open"
            );
            drain_and_check(&inbox, &frozen, || {
                let k = tmp_key(&a1);
                let mut found: *const c_void = std::ptr::null();
                assert!(hashtable_find(ht, k.0 as *const c_void, Some(&mut found)));
                assert_eq!(
                    entry::entry_get_value_bytes(found as *const Entry),
                    b"v1-new"
                );
            });
            hashtable_set_resize_policy(ResizePolicy::Allow);
            hashtable_release(ht);
        }
    }

    /// `retire_with_partial` (Appendix A, M8): retiring a block with a
    /// partial on it is a hard error. Debug builds panic with "retire with
    /// partial"; release builds abort the run, record the reason and return
    /// without panicking (the snapshot failure is 2a's). An empty block holds
    /// no entries, so this cannot happen. Guard: the partial-on-block check
    /// in `retire`. Guard-removed, retire falls through to the emptiness
    /// assert (wrong message on a non-empty block) and the M8 path is gone.
    #[test]
    fn retire_with_partial() {
        unsafe {
            let mut ty = h_type();
            hashtable_set_resize_policy(ResizePolicy::Allow);
            let ht = hashtable_create(&raw mut ty);
            raw_h_set(ht, b"k", b"v");
            raw_h_set(ht, b"h", &bigval(0xD0, 300 * 1024));
            let run = next_run_id();
            let inbox = attach(ht, run, head(2, false));
            pump_until_partial_mid(ht);
            let part = test_partial(ht).expect("one pump must open the partial");
            assert_eq!(part.3, super::PARTIAL_STEP_MAX);
            if cfg!(debug_assertions) {
                // Debug: the M8 check asserts.
                let err = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    super::retire(ht, 0);
                }))
                .expect_err("retire with a partial on the block must fail");
                let msg = err
                    .downcast_ref::<String>()
                    .cloned()
                    .or_else(|| err.downcast_ref::<&str>().map(|s| s.to_string()))
                    .unwrap_or_default();
                assert!(
                    msg.contains("retire with partial"),
                    "must fail with the M8 message, got: {msg}"
                );
                abort_run(run);
            } else {
                // Release: abort and return, no panic. The clone is gone, the
                // view unmarked, and the snapshot is failed by the aborted
                // inbox (2a maps it to the failure message).
                super::retire(ht, 0);
                assert!(inbox.is_aborted(), "release retire must abort the run");
                assert!(
                    !test_view_marked(ht),
                    "release retire must unmark the table"
                );
            }
            // Both builds end with the run dead and no open clone.
            assert!(inbox.is_aborted());
            assert_eq!(test_partial(ht), None);
            assert_eq!(open_count(), 0);
            assert!(!test_marked_contains(ht));
            // Queued items are discarded first (2a `discard_queued` shape),
            // so the per-run charges reach 0.
            while inbox.pop().is_some() {}
            assert_eq!(inbox.run_bytes(), 0);
            hashtable_release(ht);
            hashtable_set_resize_policy(ResizePolicy::Allow);
        }
    }

    /// §9 script: a partial interrupted by a same-slot touch at every cursor
    /// position (`off` mid-entry vs freshly opened), with the target before,
    /// at and after the partial entry — plus a delete at the entry. Every
    /// case must emit the frozen pre-image exactly once (1c copies Replace
    /// and Delete targets; there is no steal yet).
    #[test]
    fn partial_touch_positions() {
        #[derive(Clone, Copy)]
        enum Target {
            Before,
            At,
            After,
        }
        for two_huges in [false, true] {
            for target in [Target::Before, Target::At, Target::After] {
                unsafe {
                    let mut ty = h_type();
                    hashtable_set_resize_policy(ResizePolicy::Allow);
                    let ht = hashtable_create(&raw mut ty);
                    raw_h_set(ht, b"probe", b"p");
                    let a = field_for_root(ht, 0, "pos-a");
                    let b = field_for_root(ht, 0, "pos-b");
                    let c = field_for_root(ht, 0, "pos-c");
                    let (d, e) = if two_huges {
                        let d = field_for_root(ht, 0, "pos-d");
                        let e = field_for_root(ht, 0, "pos-e");
                        raw_h_set(ht, &a, b"va");
                        raw_h_set(ht, &b, &bigval(0xE0, 300 * 1024));
                        raw_h_set(ht, &d, &bigval(0xE1, 300 * 1024));
                        raw_h_set(ht, &e, b"ve");
                        (Some(d), Some(e))
                    } else {
                        raw_h_set(ht, &a, b"va");
                        raw_h_set(ht, &b, &bigval(0xE0, 300 * 1024));
                        raw_h_set(ht, &c, b"vc");
                        (None, None)
                    };
                    // Insertion order is walk order (no holes); the huge
                    // entries sort accordingly.
                    let pa = test_entry_pos(ht, &a).unwrap();
                    let pb = test_entry_pos(ht, &b).unwrap();
                    let (slot, tgt_field, tgt_pos) = match (two_huges, target) {
                        (false, Target::Before) => (pa.1, a.clone(), pa.3),
                        (false, Target::At) => (pb.1, b.clone(), pb.3),
                        (false, Target::After) => {
                            let pc = test_entry_pos(ht, &c).unwrap();
                            (pc.1, c.clone(), pc.3)
                        }
                        (true, Target::Before) => (pa.1, a.clone(), pa.3),
                        (true, Target::At) => {
                            let pd = test_entry_pos(ht, d.as_ref().unwrap()).unwrap();
                            (pd.1, d.clone().unwrap(), pd.3)
                        }
                        (true, Target::After) => {
                            let pe = test_entry_pos(ht, e.as_ref().unwrap()).unwrap();
                            (pe.1, e.clone().unwrap(), pe.3)
                        }
                    };
                    assert_eq!(pa.1, pb.1, "one slot, case {two_huges:?}");
                    assert_eq!(slot, pb.1);
                    let _ = tgt_pos;
                    let frozen: Vec<(Vec<u8>, Vec<u8>)> = if two_huges {
                        vec![
                            (b"probe".to_vec(), b"p".to_vec()),
                            (a.clone(), b"va".to_vec()),
                            (b.clone(), bigval(0xE0, 300 * 1024)),
                            (d.clone().unwrap(), bigval(0xE1, 300 * 1024)),
                            (e.clone().unwrap(), b"ve".to_vec()),
                        ]
                    } else {
                        vec![
                            (b"probe".to_vec(), b"p".to_vec()),
                            (a.clone(), b"va".to_vec()),
                            (b.clone(), bigval(0xE0, 300 * 1024)),
                            (c.clone(), b"vc".to_vec()),
                        ]
                    };
                    let inbox = attach_ht(ht, false);
                    pump_until_partial(ht);
                    if two_huges {
                        // The check-before opens the first huge at off 0;
                        // step until it completes and `continue_after` opens
                        // the second huge at off 0.
                        let pd = test_entry_pos(ht, d.as_ref().unwrap()).unwrap();
                        pump_until_partial_at_off0(ht, pd.2, pd.3);
                        let part = test_partial(ht).expect("second huge must be open");
                        assert_eq!(part.3, 0, "freshly opened partial");
                        assert_eq!(part.0, (0, slot));
                    } else {
                        pump_until_partial_mid(ht);
                        let part = test_partial(ht).expect("huge must be open");
                        assert_eq!(part.0, (0, slot));
                        assert_eq!(part.3, super::PARTIAL_STEP_MAX);
                    }
                    {
                        let mut tm = TableMut::__mint(ht);
                        h_set(&mut tm, &tgt_field, b"v-new", EXPIRY_NONE);
                    }
                    drain_and_check(&inbox, &frozen, || {
                        // Live: only the target changed (small write).
                        let k = tmp_key(&tgt_field);
                        let mut found: *const c_void = std::ptr::null();
                        assert!(hashtable_find(ht, k.0 as *const c_void, Some(&mut found)));
                        assert_eq!(
                            entry::entry_get_value_bytes(found as *const Entry),
                            b"v-new"
                        );
                    });
                    hashtable_set_resize_policy(ResizePolicy::Allow);
                    hashtable_release(ht);
                }
            }
        }
        // Delete at the partial entry (single-huge shape): the target is
        // copied pre-unlink (no steal in 1c), so the record still holds it.
        unsafe {
            let mut ty = h_type();
            let (ht, a, b, c, frozen) = same_slot_table(&raw mut ty, 0xE2);
            let inbox = attach_ht(ht, false);
            pump_until_partial(ht);
            assert!(test_partial(ht).is_some());
            {
                let mut tm = TableMut::__mint(ht);
                assert!(h_del(&mut tm, &b));
            }
            assert_eq!(test_partial(ht), None, "touch captures its own slot");
            drain_and_check(&inbox, &frozen, || {
                for (f, present) in [(&a, true), (&b, false), (&c, true)] {
                    let k = tmp_key(f);
                    let mut found: *const c_void = std::ptr::null();
                    assert_eq!(
                        hashtable_find(ht, k.0 as *const c_void, Some(&mut found)),
                        present,
                        "live post-image for {f:?}"
                    );
                }
            });
            hashtable_set_resize_policy(ResizePolicy::Allow);
            hashtable_release(ht);
        }
    }

    /// MEDIUM-1 (§9 "every cursor position"): a partial at `depth > 0`.
    /// Eight fields collide on root 0. Six smalls fill the root, the 7th
    /// (huge `b`) fills the last slot, and the 8th (`huge c`) converts the
    /// bucket to chained: `b` moves into the child bucket and `c` lands
    /// beside it (`depth == 1`); `d` follows. The walk is therefore
    /// `six smalls (depth 0), b (1,0), c (1,1), d (1,2)`.
    ///
    /// Interrupted by a same-slot touch at `off == 0` (a fresh partial opened
    /// by `continue_after` after `b` completes) and mid-entry (the first
    /// pump's 64 KiB step), with the target before, at and after the huge.
    /// The record must equal the frozen pre-image byte for byte, and the
    /// partial depth must be >= 1 so a layout change fails loudly instead of
    /// silently reverting to the depth-0 coverage the other scripts give.
    #[test]
    fn partial_depth_child_bucket() {
        #[derive(Clone, Copy)]
        enum Target {
            Before,
            At,
            After,
        }
        #[derive(Clone, Copy)]
        enum Off {
            Mid,
            Fresh,
        }
        for off in [Off::Mid, Off::Fresh] {
            for target in [Target::Before, Target::At, Target::After] {
                unsafe {
                    let mut ty = h_type();
                    // AVOID keeps all eight colliding fields on the one root
                    // (HARD fill 500%); Allow would expand at the 8th.
                    hashtable_set_resize_policy(ResizePolicy::Avoid);
                    let ht = hashtable_create(&raw mut ty);
                    // Allocate the root block (empty tables have no block).
                    raw_h_set(ht, b"probe", b"p");
                    let smalls: Vec<Vec<u8>> = (0..5)
                        .map(|i| field_for_root(ht, 0, &format!("dep-s{i}")))
                        .collect();
                    for f in &smalls {
                        raw_h_set(ht, f, b"vs");
                    }
                    let b = field_for_root(ht, 0, "dep-b");
                    let c = field_for_root(ht, 0, "dep-c");
                    let d = field_for_root(ht, 0, "dep-d");
                    raw_h_set(ht, &b, &bigval(0xF1, 300 * 1024));
                    raw_h_set(ht, &c, &bigval(0xF2, 300 * 1024));
                    raw_h_set(ht, &d, b"vd");
                    let pb = test_entry_pos(ht, &b).unwrap();
                    let pc = test_entry_pos(ht, &c).unwrap();
                    let pd = test_entry_pos(ht, &d).unwrap();
                    assert_eq!(
                        (pb.0, pb.1, pc.0, pc.1, pd.0, pd.1),
                        (0, 0, 0, 0, 0, 0),
                        "all fields share root 0"
                    );
                    assert_eq!(
                        (pb.2, pc.2, pd.2),
                        (1, 1, 1),
                        "the huges and the trailing small sit in the child bucket"
                    );
                    assert_eq!((pb.3, pc.3, pd.3), (0, 1, 2), "child positions: b, c, d");
                    let mut frozen: Vec<(Vec<u8>, Vec<u8>)> =
                        smalls.iter().map(|f| (f.clone(), b"vs".to_vec())).collect();
                    frozen.push((b"probe".to_vec(), b"p".to_vec()));
                    frozen.push((b.clone(), bigval(0xF1, 300 * 1024)));
                    frozen.push((c.clone(), bigval(0xF2, 300 * 1024)));
                    frozen.push((d.clone(), b"vd".to_vec()));
                    let inbox = attach_ht(ht, false);
                    match off {
                        Off::Mid => pump_until_partial_mid(ht),
                        Off::Fresh => {
                            // The smalls precede `b`, so the check-before
                            // opens `b` at off 0; advance through it until
                            // `continue_after` opens `c` at off 0.
                            pump_until_partial(ht);
                            pump_until_partial_at_off0(ht, pc.2, pc.3);
                        }
                    }
                    let part = test_partial(ht).expect("a partial must be open");
                    assert_eq!(part.0, (0, 0), "single attach block, root 0");
                    assert!(
                        part.1 >= 1,
                        "partial must be at depth >= 1 (got {})",
                        part.1
                    );
                    match off {
                        Off::Mid => {
                            assert_eq!((part.1, part.2), (pb.2, pb.3));
                            assert_eq!(part.3, super::PARTIAL_STEP_MAX);
                        }
                        Off::Fresh => {
                            assert_eq!((part.1, part.2), (pc.2, pc.3));
                            assert_eq!(part.3, 0, "freshly opened partial");
                        }
                    }
                    let tgt = match (off, target) {
                        (Off::Mid, Target::Before) => &smalls[0],
                        (Off::Mid, Target::At) => &b,
                        (Off::Mid, Target::After) => &c,
                        (Off::Fresh, Target::Before) => &b,
                        (Off::Fresh, Target::At) => &c,
                        (Off::Fresh, Target::After) => &d,
                    };
                    {
                        let mut tm = TableMut::__mint(ht);
                        h_set(&mut tm, tgt, b"v-new", EXPIRY_NONE);
                    }
                    drain_and_check(&inbox, &frozen, || {
                        let k = tmp_key(tgt);
                        let mut found: *const c_void = std::ptr::null();
                        assert!(hashtable_find(ht, k.0 as *const c_void, Some(&mut found)));
                        assert_eq!(
                            entry::entry_get_value_bytes(found as *const Entry),
                            b"v-new"
                        );
                    });
                    hashtable_set_resize_policy(ResizePolicy::Allow);
                    hashtable_release(ht);
                }
            }
        }
    }

    /// MEDIUM-1, sibling-rehash half: the huge entry sits in a child bucket
    /// of a high B0 root, and sibling rehash steps (minting far-away source
    /// and destination chains) must leave the depth-1 partial untouched. As
    /// in `partial_sibling_rehash`, the root is planted pre-expand so the
    /// sibling steps never reach it.
    #[test]
    fn partial_depth_child_sibling_rehash() {
        unsafe {
            let mut ty = h_type();
            hashtable_set_resize_policy(ResizePolicy::Allow);
            let ht = hashtable_create(&raw mut ty);
            let smalls: u64 = if cfg!(miri) { 512 } else { 4000 };
            for v in 0..smalls {
                let f = format!("f{v:05}");
                raw_h_set(ht, f.as_bytes(), b"v");
            }
            hashtable_set_resize_policy(ResizePolicy::Avoid);
            settle_rehash_h(ht);
            assert!(!is_rehashing(ht));
            let n0 = table_n(ht);
            let min_n0 = if cfg!(miri) { 64 } else { 1024 };
            assert!(n0 >= min_n0, "need a large settled B0 (got {n0})");
            // Six colliding smalls fill the root; the huge (7th) fills the
            // last slot and the trailing small (8th) converts to chained,
            // moving the huge into the child bucket.
            let root = n0 - 1;
            let colliders: Vec<Vec<u8>> = (0..6)
                .map(|i| field_for_root(ht, root, &format!("sib-child-{i}")))
                .collect();
            for f in &colliders {
                raw_h_set(ht, f, b"v");
            }
            let huge = field_for_root(ht, root, "sib-child-huge");
            let after = field_for_root(ht, root, "sib-child-after");
            raw_h_set(ht, &huge, &bigval(0xF3, 300 * 1024));
            raw_h_set(ht, &after, b"v");
            let hp = test_entry_pos(ht, &huge).unwrap();
            assert_eq!((hp.1, hp.2), (root, 1), "huge must sit in the child");
            let mut frozen: Vec<(Vec<u8>, Vec<u8>)> = (0..smalls)
                .map(|v| (format!("f{v:05}").into_bytes(), b"v".to_vec()))
                .collect();
            for f in &colliders {
                frozen.push((f.clone(), b"v".to_vec()));
            }
            frozen.push((huge.clone(), bigval(0xF3, 300 * 1024)));
            frozen.push((after.clone(), b"v".to_vec()));
            hashtable_set_resize_policy(ResizePolicy::Allow);
            let expand_to = if cfg!(miri) { 1024 } else { 65536 };
            if !is_rehashing(ht) {
                assert!(hashtable_expand(ht, expand_to), "expand must start");
            }
            for i in 0..10u64 {
                let f = format!("g{i:05}");
                raw_h_set(ht, f.as_bytes(), b"v");
                frozen.push((f.into_bytes(), b"v".to_vec()));
            }
            assert!(is_rehashing(ht), "rehash must still run at attach");
            let inbox = attach_ht(ht, false);
            let (start0, _) = test_block_span(ht, 0).unwrap();
            assert!(start0 + 100 < n0 - 1, "margin for the sibling steps");
            // The six colliding smalls precede the huge on the same chain, so
            // the check-before opens the partial at off 0; one more step fills
            // the 64 KiB window.
            pump_until_partial_mid(ht);
            let hpos = test_entry_pos(ht, &huge).unwrap();
            let before = test_partial(ht).expect("pump must open the child partial");
            assert!(before.1 >= 1, "partial must be at depth >= 1");
            assert_eq!(before.0, (0, hpos.1));
            assert_eq!((before.1, before.2), (hpos.2, hpos.3));
            assert_eq!(before.3, super::PARTIAL_STEP_MAX);
            for i in 0..20u64 {
                let f = format!("t{i:05}");
                raw_h_set(ht, f.as_bytes(), b"v");
            }
            assert_eq!(
                test_partial(ht),
                Some(before),
                "sibling rehash steps must not read or modify the depth-1 partial"
            );
            pump_until_drained();
            assert_eq!(open_count(), 0);
            let mut got = drain_hash(&inbox);
            got.sort();
            let mut want: Vec<(Vec<u8>, Vec<u8>, Option<i64>)> = frozen
                .iter()
                .map(|(f, v)| (f.clone(), v.clone(), None))
                .collect();
            want.sort();
            assert_eq!(got, want, "record equals the frozen pre-image");
            assert_eq!(inbox.run_bytes(), 0);
            assert_eq!(
                hashtable_size(ht),
                smalls as usize + 8 + 30,
                "smalls + colliders + huges + 30 stepped inserts"
            );
            hashtable_set_resize_policy(ResizePolicy::Avoid);
            settle_rehash_h(ht);
            hashtable_set_resize_policy(ResizePolicy::Allow);
            hashtable_release(ht);
        }
    }

    /// §9 script: a partial interrupted by a sibling rehash step. The huge
    /// entry sits on a high B0 root (planted pre-expand, so it never moves:
    /// rehash sources ascend from `start` and destinations land on B1); the
    /// steps mint only sibling chains and must leave the partial intact.
    #[test]
    fn partial_sibling_rehash() {
        unsafe {
            let mut ty = h_type();
            hashtable_set_resize_policy(ResizePolicy::Allow);
            let ht = hashtable_create(&raw mut ty);
            // Fill to a large B0, settle, then plant the huge entry on the
            // last root (read after the settle fixes the geometry). Under
            // Miri the walk is ~50x slower, so keep enough roots to stay
            // high-index while fitting one 30 s pump head budget.
            let smalls: u64 = if cfg!(miri) { 512 } else { 4000 };
            for v in 0..smalls {
                let f = format!("f{v:05}");
                raw_h_set(ht, f.as_bytes(), b"v");
            }
            hashtable_set_resize_policy(ResizePolicy::Avoid);
            settle_rehash_h(ht);
            assert!(!is_rehashing(ht));
            let n0 = table_n(ht);
            let min_n0 = if cfg!(miri) { 64 } else { 1024 };
            assert!(n0 >= min_n0, "need a large settled B0 (got {n0})");
            let huge = field_for_root(ht, n0 - 1, "sib-rehash-h");
            raw_h_set(ht, &huge, &bigval(0xF0, 300 * 1024));
            let mut frozen: Vec<(Vec<u8>, Vec<u8>)> = (0..smalls)
                .map(|v| (format!("f{v:05}").into_bytes(), b"v".to_vec()))
                .collect();
            frozen.push((huge.clone(), bigval(0xF0, 300 * 1024)));
            // Fresh expand + a few steps: the attach lands mid-rehash with a
            // low `start`, far below the huge root. Miri scales the expand so
            // the drain is not tens of thousands of interpreter steps.
            hashtable_set_resize_policy(ResizePolicy::Allow);
            let expand_to = if cfg!(miri) { 1024 } else { 65536 };
            if !is_rehashing(ht) {
                assert!(hashtable_expand(ht, expand_to), "expand must start");
            }
            for i in 0..10u64 {
                let f = format!("g{i:05}");
                raw_h_set(ht, f.as_bytes(), b"v");
                frozen.push((f.into_bytes(), b"v".to_vec()));
            }
            assert!(is_rehashing(ht), "rehash must still run at attach");
            let inbox = attach_ht(ht, false);
            let (start0, _) = test_block_span(ht, 0).unwrap();
            assert!(start0 + 100 < n0 - 1, "margin for the sibling steps");
            // Step until the huge high-index slot is reached: the walk is in
            // slot order, and each `Instant::now()` pump takes one copy step
            // (deterministic, no wall-clock loop). Under Miri a small entry
            // may precede the huge on the same chain, so the check-before opens
            // the partial at off 0; `_mid` advances it one window.
            pump_until_partial_mid(ht);
            let hpos = test_entry_pos(ht, &huge).unwrap();
            assert_eq!(hpos.2, 0, "single-bucket chain");
            let before = test_partial(ht).expect("pump must open the partial on huge");
            assert_eq!(before.0, (0, hpos.1));
            assert_eq!((before.1, before.2), (hpos.2, hpos.3));
            assert_eq!(before.3, super::PARTIAL_STEP_MAX);
            // Twenty sibling inserts: each steps the rehash (minting a B0
            // source and a B1 destination far from the huge root) and lands
            // on B1. The partial must be untouched.
            for i in 0..20u64 {
                let f = format!("t{i:05}");
                raw_h_set(ht, f.as_bytes(), b"v");
            }
            assert_eq!(
                test_partial(ht),
                Some(before),
                "sibling rehash steps must not read or modify the partial"
            );
            pump_until_drained();
            assert_eq!(open_count(), 0);
            let mut got = drain_hash(&inbox);
            got.sort();
            let mut want: Vec<(Vec<u8>, Vec<u8>, Option<i64>)> = frozen
                .iter()
                .map(|(f, v)| (f.clone(), v.clone(), None))
                .collect();
            want.sort();
            assert_eq!(got, want, "record equals the frozen pre-image");
            assert_eq!(inbox.run_bytes(), 0);
            // Live post-image: everything present, huge intact.
            assert_eq!(
                hashtable_size(ht),
                smalls as usize + 1 + 30,
                "smalls + huge + 30 stepped inserts"
            );
            let k = tmp_key(&huge);
            let mut found: *const c_void = std::ptr::null();
            assert!(hashtable_find(ht, k.0 as *const c_void, Some(&mut found)));
            assert_eq!(
                entry::entry_get_value_bytes(found as *const Entry).to_vec(),
                bigval(0xF0, 300 * 1024)
            );
            hashtable_set_resize_policy(ResizePolicy::Avoid);
            settle_rehash_h(ht);
            hashtable_set_resize_policy(ResizePolicy::Allow);
            hashtable_release(ht);
        }
    }

    /// §9 script: a partial interrupted by a sibling HEXPIRE (expiry-only
    /// change through the `find_mut`/`EntryMut` mint). The touch captures the
    /// sibling slot with the new expiry excluded from the record (pre-image
    /// carries the old one) and leaves the partial intact.
    #[test]
    fn partial_sibling_expire() {
        unsafe {
            let mut ty = h_type();
            hashtable_set_resize_policy(ResizePolicy::Allow);
            let ht = hashtable_create(&raw mut ty);
            raw_h_set(ht, b"probe", b"p");
            if table_n(ht) < 2 {
                assert!(hashtable_expand(ht, 16), "explicit expand must start");
                hashtable_set_resize_policy(ResizePolicy::Avoid);
                settle_rehash_h(ht);
                hashtable_set_resize_policy(ResizePolicy::Allow);
            }
            assert!(!is_rehashing(ht));
            let a0 = field_for_root(ht, 0, "exp-a0");
            let b0 = field_for_root(ht, 0, "exp-b0");
            let a1 = field_for_root(ht, 1, "exp-a1");
            let b1 = field_for_root(ht, 1, "exp-b1");
            raw_h_set(ht, &a0, b"v0");
            raw_h_set(ht, &b0, &bigval(0xC2, 300 * 1024));
            raw_h_set(ht, &a1, b"v1");
            raw_h_set(ht, &b1, &bigval(0xC3, 300 * 1024));
            // Attach with expiry in the items (HEXPIRE coverage needs it).
            let inbox = attach_ht(ht, true);
            // `a0` precedes the first huge on its chain, so the check-before
            // opens the partial at off 0; one more step fills the window.
            pump_until_partial_mid(ht);
            let before = test_partial(ht).expect("one pump must open the partial");
            assert_eq!(before.3, super::PARTIAL_STEP_MAX);
            // Sibling HEXPIRE: expiry-only mint on slot 1.
            {
                let mut tm = TableMut::__mint(ht);
                assert!(h_set_expire(&mut tm, &a1, 9_999_999_999));
            }
            assert_eq!(
                test_partial(ht),
                Some(before),
                "sibling HEXPIRE must not read or modify the partial"
            );
            pump_until_drained();
            assert_eq!(open_count(), 0);
            assert!(inbox.is_sealed());
            // The record carries the OLD expiry (pre-image); the live table
            // carries the new one.
            let mut got = drain_hash(&inbox);
            got.sort();
            let mut want = vec![
                (b"probe".to_vec(), b"p".to_vec(), Some(EXPIRY_NONE)),
                (a0.clone(), b"v0".to_vec(), Some(EXPIRY_NONE)),
                (b0.clone(), bigval(0xC2, 300 * 1024), Some(EXPIRY_NONE)),
                (a1.clone(), b"v1".to_vec(), Some(EXPIRY_NONE)),
                (b1.clone(), bigval(0xC3, 300 * 1024), Some(EXPIRY_NONE)),
            ];
            want.sort();
            assert_eq!(got, want, "record equals the pre-image incl. expiry");
            let k = tmp_key(&a1);
            let mut found: *const c_void = std::ptr::null();
            assert!(hashtable_find(ht, k.0 as *const c_void, Some(&mut found)));
            assert_eq!(
                entry::entry_get_expiry(found as *const Entry),
                9_999_999_999
            );
            assert_eq!(inbox.run_bytes(), 0);
            hashtable_set_resize_policy(ResizePolicy::Allow);
            hashtable_release(ht);
        }
    }

    /// MEDIUM-3: `retire`'s unset-slot count is a popcount over the bitmap
    /// words, O((n - start)/64), not a bit-at-a-time loop. `start` and `n`
    /// are deliberately not 64-aligned and the bits are random; the tail
    /// word carries garbage above `span` to prove the tail mask. Compared
    /// against the bit-at-a-time count, plus the never-allocated (all
    /// captured) case.
    #[test]
    fn retire_unset_count_wordwise() {
        let start = 13usize;
        let span = 197usize; // three full words plus five bits
        let n = start + span;
        let words = span.div_ceil(64);
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        for _ in 0..32 {
            let v: Vec<u64> = (0..words).map(|_| next()).collect();
            let blk = super::AttachBlock {
                base: std::ptr::null(),
                n,
                start,
                bits: Some(v.clone().into_boxed_slice()),
                retired: false,
                bits_c: None,
            };
            let want = (0..span)
                .filter(|&i| v[i / 64] & (1 << (i % 64)) == 0)
                .count();
            assert_eq!(super::unset_slots(&blk), want, "random bitmap");
        }
        let none = super::AttachBlock {
            base: std::ptr::null(),
            n,
            start,
            bits: None,
            retired: false,
            bits_c: None,
        };
        assert_eq!(
            super::unset_slots(&none),
            span,
            "a never-allocated bitmap is all captured"
        );
        let all = super::AttachBlock {
            base: std::ptr::null(),
            n,
            start,
            bits: Some(vec![u64::MAX; words].into_boxed_slice()),
            retired: false,
            bits_c: None,
        };
        assert_eq!(super::unset_slots(&all), 0, "all bits set");
    }

    /// LOW-5: `copy_range_of` is generic over segment boundaries; every
    /// partial test used `off` 0 or 64 KiB inside a *value*. This exercises
    /// windows that start inside a >= 64 KiB *field* and cross into the next
    /// segment (varint, field, varint, value), including zero-length and
    /// past-the-end windows.
    #[test]
    fn copy_range_of_crosses_segments() {
        let field = vec![0xA5u8; 70 * 1024];
        let value = vec![0x5Au8; 80 * 1024];
        let segs: [&[u8]; 4] = [b"\x08", &field, b"\x01", &value];
        let all: Vec<u8> = segs.concat();
        let total = all.len();
        let offs = [
            0usize,
            1,
            field.len() - 1,
            1 + field.len() / 2,
            1 + field.len() - 9,
            1 + field.len(),
            2 + field.len(),
            9 + field.len() + value.len() / 2,
            total - 1,
            total,
            total + 5,
        ];
        let maxes = [0usize, 1, 2, 63, 64, 100, 64 * 1024, total, total + 7];
        for &off in &offs {
            for &max in &maxes {
                let mut out = Vec::new();
                let got = super::copy_range_of(&segs, off, max, &mut out);
                let start = off.min(total);
                let end = off.saturating_add(max).min(total);
                let want = &all[start..end];
                assert_eq!(out, want, "off {off}, max {max}");
                assert_eq!(got, want.len(), "off {off}, max {max}");
            }
        }
        // Explicitly across the field -> value boundary.
        let off = 1 + field.len() - 3;
        let mut out = Vec::new();
        super::copy_range_of(&segs, off, 100, &mut out);
        assert_eq!(out, &all[off..off + 100]);
    }

    /// §9 script: `retire` of an attach block with high-index empty 0-bit
    /// slots. A sparse delete-driven shrink (high `start`, mostly empty high
    /// slots) completes the rehash without any pump: `free_root_block` runs
    /// `retire`, which folds the untouched high slots out of the seal budget
    /// without allocating or reading. The seal stays reachable and exact.
    #[test]
    fn retire_high_empty_slots() {
        unsafe {
            let mut ty = h_type();
            hashtable_set_resize_policy(ResizePolicy::Allow);
            let ht = hashtable_create(&raw mut ty);
            // Miri runs ~1000x slower; scale the fill down while keeping a
            // large B0 (n0 >= 4096) and a high rehash start (start0 > 1000).
            // The explicit presize is what keeps n0 >= 4096 with few entries
            // (7 entries per bucket, so a natural fill would need 16000).
            // Never `#[ignore]` this test (gate infrastructure, 1d-ii item 8).
            let dense: u64 = if cfg!(miri) { 3000 } else { 16000 };
            let fresh: u64 = 300;
            if cfg!(miri) {
                assert!(hashtable_expand(ht, 16000), "presize the Miri B0");
            }
            // Dense fill for a large B0, then delete down to a sparse 100.
            // Steps stay paused throughout the deletes: the shrink starts but
            // cannot advance, so it provably cannot complete early.
            for v in 0..dense {
                let f = format!("r{v:05}");
                raw_h_set(ht, f.as_bytes(), b"v");
            }
            hashtable_set_resize_policy(ResizePolicy::Avoid);
            settle_rehash_h(ht);
            assert!(!is_rehashing(ht));
            test_pause_rehash(ht);
            {
                let mut tm = TableMut::__mint(ht);
                for v in 100..dense {
                    let f = format!("r{v:05}");
                    assert!(h_del(&mut tm, f.as_bytes()));
                }
            }
            // Resume and step the shrink with fresh inserts (writes step the
            // rehash): the attach lands mid-shrink with a high `start`.
            test_resume_rehash(ht);
            hashtable_set_resize_policy(ResizePolicy::Allow);
            for i in 0..fresh {
                let f = format!("s{i:05}");
                raw_h_set(ht, f.as_bytes(), b"v");
            }
            assert!(is_rehashing(ht), "shrink must still run at attach");
            let inbox = attach_ht(ht, false);
            let (start0, n0) = test_block_span(ht, 0).unwrap();
            assert!(n0 >= 4096, "need a large B0 (got {n0})");
            assert!(start0 > 1000, "high start (got {start0} of {n0})");
            let mut frozen: Vec<(Vec<u8>, Vec<u8>)> = (0..100u64)
                .map(|v| (format!("r{v:05}").into_bytes(), b"v".to_vec()))
                .collect();
            for i in 0..fresh {
                frozen.push((format!("s{i:05}").into_bytes(), b"v".to_vec()));
            }
            // Complete the shrink with no pump in between: the B0 free runs
            // `retire` over high-index empty 0-bits.
            hashtable_set_resize_policy(ResizePolicy::Avoid);
            settle_rehash_h(ht);
            assert!(test_has_retired(ht), "completion retires the block");
            hashtable_set_resize_policy(ResizePolicy::Allow);
            drain_and_check(&inbox, &frozen, || {
                assert_eq!(hashtable_size(ht), 100 + fresh as usize);
            });
            hashtable_release(ht);
        }
    }

    /// 4c-B B2 RED `chain_step_bytes_bounded`: a single root chain of entries
    /// just below the step bound. The check-before in `copy_slot_at` keeps
    /// every copy step ≤ `STEP_BYTES_BOUND`, so the ~4.2 MB chain takes ≥ 35
    /// one-step pumps. Mutations that must fail: no check-before in
    /// `copy_slot_at` (one step copies the whole chain).
    #[test]
    fn chain_step_bytes_bounded() {
        unsafe {
            let (n, vlen) = if cfg!(miri) {
                // > 65 535 B total so removing check-before copies the whole
                // chain in one step and exceeds STEP_BYTES_BOUND.
                (8usize, 10 * 1024)
            } else {
                (70usize, 60 * 1024)
            };
            hashtable_set_resize_policy(ResizePolicy::Avoid);
            let mut ty = h_type();
            let ht = hashtable_create(&raw mut ty);
            raw_h_set(ht, b"probe", b"p");
            for i in 0..n {
                let f = field_for_root(ht, 0, &format!("chain-{i:03}"));
                raw_h_set(ht, &f, &bigval((i % 251) as u8, vlen));
            }
            let inbox = attach_ht(ht, false);
            test_step_bytes_reset();
            let mut pumps = 0usize;
            while open_count() > 0 {
                pump(Instant::now());
                // Play the writer so CLONE_AHEAD never binds: this test is
                // about the per-step byte bound, not back-pressure.
                while inbox.pop().is_some() {}
                pumps += 1;
                assert!(pumps < 100_000, "chain never drained");
            }
            let (steps, _total, max) = test_step_bytes_stats();
            assert!(
                max <= super::STEP_BYTES_BOUND,
                "every copy step must copy ≤ STEP_BYTES_BOUND bytes (got {max})"
            );
            let want_steps = if cfg!(miri) { 2 } else { 35 };
            assert!(
                steps >= want_steps,
                "the chain must span ≥ {want_steps} copy steps (got {steps})"
            );
            assert!(inbox.is_sealed());
            hashtable_set_resize_policy(ResizePolicy::Allow);
            hashtable_release(ht);
        }
    }

    /// 4c-B B2 RED `chain_after_partial_step_bytes_bounded`: a huge entry
    /// first, then entries below the partial threshold. When the huge partial
    /// completes, `continue_after`'s check-before (against the bytes already
    /// copied in this step) must open a fresh partial instead of copying the
    /// smalls. Mutations that must fail: no check-before in `continue_after`;
    /// `advance_partial` adding `wrote` after (not before) `continue_after`.
    #[test]
    fn chain_after_partial_step_bytes_bounded() {
        unsafe {
            let (huge, small, m) = if cfg!(miri) {
                // ≥ 7 × 10 KiB after the huge, so a missing `wrote` in
                // `continue_after` copies > 65 535 B in one step.
                (80 * 1024usize, 10 * 1024usize, 7usize)
            } else {
                (300 * 1024usize, 60 * 1024usize, 4usize)
            };
            hashtable_set_resize_policy(ResizePolicy::Allow);
            let mut ty = h_type();
            let ht = hashtable_create(&raw mut ty);
            // Allocate the root block with no probe so the huge entry is the
            // chain head.
            assert!(hashtable_expand(ht, 16), "explicit expand must start");
            hashtable_set_resize_policy(ResizePolicy::Avoid);
            settle_rehash_h(ht);
            assert!(!is_rehashing(ht));
            let h = field_for_root(ht, 0, "cap-huge");
            raw_h_set(ht, &h, &bigval(0x61, huge));
            for i in 0..m {
                let f = field_for_root(ht, 0, &format!("cap-small-{i:02}"));
                raw_h_set(ht, &f, &bigval((0x70 + i) as u8, small));
            }
            let inbox = attach_ht(ht, false);
            test_step_bytes_reset();
            let mut pumps = 0usize;
            while open_count() > 0 {
                pump(Instant::now());
                while inbox.pop().is_some() {}
                pumps += 1;
                assert!(pumps < 100_000, "chain never drained");
            }
            let (steps, _total, max) = test_step_bytes_stats();
            assert!(
                max <= super::STEP_BYTES_BOUND,
                "every copy step must copy ≤ STEP_BYTES_BOUND bytes (got {max})"
            );
            let want_steps = 4;
            assert!(
                steps >= want_steps,
                "the partial chain must span ≥ {want_steps} copy steps (got {steps})"
            );
            assert!(inbox.is_sealed());
            hashtable_set_resize_policy(ResizePolicy::Allow);
            hashtable_release(ht);
        }
    }

    /// 4c fix round 1 item 8: build a single-root chain `a, b` where the
    /// check-before opens a partial on the sub-64 KiB `b` (shape (i)). Returns
    /// `(table, a, va, b, vb)`; the caller owns the table.
    unsafe fn small_partial_chain() -> (*mut Hashtable, Vec<u8>, Vec<u8>, Vec<u8>, Vec<u8>) {
        unsafe {
            struct Guard;
            impl Drop for Guard {
                fn drop(&mut self) {
                    hashtable_set_resize_policy(ResizePolicy::Allow);
                }
            }
            hashtable_set_resize_policy(ResizePolicy::Forbid);
            let _g = Guard;
            let ty = shared_h_type();
            let ht = hashtable_create(ty);
            assert!(hashtable_expand(ht, 16), "presize");
            settle_rehash_h(ht);
            raw_h_set(ht, b"probe", b"p");
            let a = field_for_root(ht, 0, "small-a");
            let b = field_for_root(ht, 0, "small-b");
            // Native: 40 + 40 KiB crosses the 64 KiB step bound after `a`.
            // Miri: 10 + 40 KiB crosses the 16 KiB check-before bound.
            let (la, lb) = if cfg!(miri) {
                (10 * 1024, 40 * 1024)
            } else {
                (40 * 1024, 40 * 1024)
            };
            let va = bigval(0x71, la);
            let vb = bigval(0x72, lb);
            raw_h_set(ht, &a, &va);
            raw_h_set(ht, &b, &vb);
            (ht, a, va, b, vb)
        }
    }

    /// 4c fix round 1 item 8: `partial_small_entry_touch_resume`. A same-slot
    /// touch completes the off-0 partial opened on a sub-64 KiB entry; the
    /// record is byte-exact and the charges are balanced.
    #[test]
    fn partial_small_entry_touch_resume() {
        unsafe {
            let (ht, a, va, b, vb) = small_partial_chain();
            let pb = test_entry_pos(ht, &b).unwrap();
            let frozen = vec![
                (b"probe".to_vec(), b"p".to_vec()),
                (a, va),
                (b.clone(), vb.clone()),
            ];
            let inbox = attach_ht(ht, false);
            pump(Instant::now());
            let part = test_partial(ht).expect("check-before must open a small partial");
            assert_eq!((part.1, part.2), (pb.2, pb.3), "partial on `b`");
            assert_eq!(part.3, 0, "the check-before opens at off 0");
            let new_b = bigval(0x73, vb.len());
            {
                let mut tm = TableMut::__mint(ht);
                h_set(&mut tm, &b, &new_b, EXPIRY_NONE);
            }
            assert_eq!(test_partial(ht), None, "the touch resumes and completes");
            drain_and_check(&inbox, &frozen, || {
                let k = tmp_key(&b);
                let mut found: *const c_void = std::ptr::null();
                assert!(hashtable_find(ht, k.0 as *const c_void, Some(&mut found)));
                assert_eq!(
                    entry::entry_get_value_bytes(found as *const Entry).to_vec(),
                    new_b
                );
            });
            hashtable_release(ht);
        }
    }

    /// 4c fix round 1 item 8: `partial_small_entry_reclaim`. Adopt the table
    /// with the small-entry partial open; the reclaim walk resumes it. Under
    /// Miri the partial is advanced first so its shape is (ii) (`off > 0` on
    /// an entry below `PARTIAL_MIN_LEN`).
    #[test]
    fn partial_small_entry_reclaim() {
        unsafe {
            let (ht, a, va, b, vb) = small_partial_chain();
            let frozen = vec![(b"probe".to_vec(), b"p".to_vec()), (a, va), (b, vb)];
            let inbox = attach_ht(ht, false);
            pump(Instant::now());
            assert!(test_partial(ht).is_some(), "a small partial is open");
            if cfg!(miri) {
                pump(Instant::now());
                assert!(
                    test_partial(ht).is_some_and(|p| p.3 > 0),
                    "shape (ii): off > 0 on a sub-64 KiB partial"
                );
            }
            // Adopt: the reclaim walk owns the record from here.
            hashtable_release(ht);
            // The table is freed at seal, so the live check is empty.
            drain_and_check(&inbox, &frozen, || {});
        }
    }

    /// 4c fix round 1 item 8: `partial_small_entry_abort`. `abort_run` with
    /// the small-entry partial open drops the buffer and its `Charge`.
    #[test]
    fn partial_small_entry_abort() {
        unsafe {
            let (ht, _a, _va, _b, _vb) = small_partial_chain();
            let inbox = attach_ht(ht, false);
            pump(Instant::now());
            assert!(test_partial(ht).is_some(), "a small partial is open");
            if cfg!(miri) {
                pump(Instant::now());
                assert!(
                    test_partial(ht).is_some_and(|p| p.3 > 0),
                    "shape (ii): off > 0 before the abort"
                );
            }
            abort_all();
            assert!(inbox.is_aborted(), "the abort drains the inbox");
            assert_eq!(inbox.run_bytes(), 0, "the partial's charge is discharged");
            hashtable_release(ht);
        }
    }

    /// 4c-B B2 RED `partial_on_small_entry_resumes_from_touch`: the
    /// check-before opens a partial on a sub-64 KiB entry (`off = 0`); a
    /// same-slot touch must resume that off-0 partial and complete it as one
    /// item, byte-exact. Mutation: the touch path does not resume an off-0
    /// partial.
    #[test]
    fn partial_on_small_entry_resumes_from_touch() {
        unsafe {
            let len = if cfg!(miri) { 10 * 1024 } else { 40 * 1024 };
            hashtable_set_resize_policy(ResizePolicy::Avoid);
            let mut ty = h_type();
            let ht = hashtable_create(&raw mut ty);
            raw_h_set(ht, b"probe", b"p");
            let a = field_for_root(ht, 0, "small-a");
            let b = field_for_root(ht, 0, "small-b");
            let va = bigval(0x51, len);
            let vb = bigval(0x52, len);
            raw_h_set(ht, &a, &va);
            raw_h_set(ht, &b, &vb);
            let pb = test_entry_pos(ht, &b).unwrap();
            let frozen = vec![
                (b"probe".to_vec(), b"p".to_vec()),
                (a.clone(), va.clone()),
                (b.clone(), vb.clone()),
            ];
            let inbox = attach_ht(ht, false);
            pump(Instant::now());
            let part = test_partial(ht).expect("check-before must open a small partial");
            assert_eq!(
                (part.1, part.2),
                (pb.2, pb.3),
                "partial on the second entry"
            );
            assert_eq!(part.3, 0, "the check-before opens the partial at off 0");
            // Same-slot touch completes the off-0 partial from its buffer.
            {
                let mut tm = TableMut::__mint(ht);
                h_set(&mut tm, &b, &bigval(0x53, len), EXPIRY_NONE);
            }
            assert_eq!(
                test_partial(ht),
                None,
                "touch must resume and complete the off-0 partial"
            );
            drain_and_check(&inbox, &frozen, || {
                let k = tmp_key(&b);
                let mut found: *const c_void = std::ptr::null();
                assert!(hashtable_find(ht, k.0 as *const c_void, Some(&mut found)));
                assert_eq!(
                    entry::entry_get_value_bytes(found as *const Entry).to_vec(),
                    bigval(0x53, len)
                );
            });
            hashtable_set_resize_policy(ResizePolicy::Allow);
            hashtable_release(ht);
        }
    }

    /// §9 script + M4: a partial on a 16 MB field. One pump with a generous
    /// budget keeps taking copy steps past the first 64 KiB, while every
    /// individual copy step stays ≤ 64 KiB; the dump equals the pre-image
    /// byte for byte. Skipped under Miri (16 MB through the interpreter is
    /// far too slow; covered natively).
    #[test]
    fn partial_16mb_step_bound() {
        if cfg!(miri) {
            return;
        }
        unsafe {
            let mut ty = h_type();
            hashtable_set_resize_policy(ResizePolicy::Allow);
            let ht = hashtable_create(&raw mut ty);
            let big = bigval(0xAB, 16 * 1024 * 1024);
            raw_h_set(ht, b"big", &big);
            raw_h_set(ht, b"s", b"tiny");
            let inbox = attach_ht(ht, false);
            // One pump with a generous budget: M4 says the pump keeps taking
            // copy steps (advancing the partial) until its deadline or the
            // CLONE_AHEAD gate, not one step per pump.
            test_partial_steps_reset();
            pump(Instant::now() + Duration::from_millis(500));
            let (steps, total, max) = test_partial_steps();
            assert!(steps >= 2, "one pump must take multiple copy steps");
            assert!(
                total > super::PARTIAL_STEP_MAX,
                "one pump must advance the partial by more than 64 KiB (got {total})"
            );
            assert!(
                max <= super::PARTIAL_STEP_MAX,
                "each copy step must stay ≤ 64 KiB (got {max})"
            );
            assert_eq!(
                max,
                super::PARTIAL_STEP_MAX,
                "each intermediate step fills the per-step window"
            );
            pump_until_drained();
            assert_eq!(open_count(), 0);
            assert!(inbox.is_sealed());
            let got = drain_hash(&inbox);
            assert_eq!(got.len(), 2);
            for (f, v, e) in got {
                if f == b"big" {
                    assert_eq!(v, big, "16 MB field byte-exact");
                    assert_eq!(e, None);
                } else {
                    assert_eq!((f, v), (b"s".to_vec(), b"tiny".to_vec()));
                }
            }
            assert_eq!(inbox.run_bytes(), 0);
            hashtable_set_resize_policy(ResizePolicy::Allow);
            hashtable_release(ht);
        }
    }

    /// `retire_without_bitmap`: retire sets the mark without allocating bits
    /// (M4) and folds the block out of the O(1) seal budget (M5). Guard: the
    /// `retired = true` assignment plus the `remaining` fold in `retire`.
    #[test]
    fn red_retire_without_bitmap() {
        unsafe {
            let mut ty = u64_type();
            let ht = new_u64_ht(&raw mut ty);
            // Allocate the root block, then empty the table so block 0
            // satisfies the retire emptiness check.
            for v in 0..5u64 {
                assert!(hashtable_add(ht, mk(v)));
            }
            let mut tm = TableMut::__mint(ht);
            for v in 0..5u64 {
                let (_b, k) = key_of(v);
                assert!(hashtable_delete(&mut tm, k));
                drop(Box::from_raw(_b));
            }
            settle_rehash(ht);
            let inbox = attach_ht(ht, false);
            let n = test_remaining(ht).unwrap();
            assert!(n > 0, "attach opens a positive seal budget");
            assert_eq!(test_clone_charged(ht), Some((0, 0)));
            super::retire(ht, 0);
            assert!(test_has_retired(ht));
            assert_eq!(
                test_clone_charged(ht),
                Some((0, 0)),
                "retire allocates no bitmap"
            );
            assert_eq!(test_remaining(ht), Some(0));
            pump_until_drained();
            assert_eq!(open_count(), 0, "seal reachable on the retired budget");
            assert!(inbox.is_sealed());
            hashtable_release(ht);
        }
    }

    /// 4c-A retire-Fold RED (fix round 1, A4): a retire that completes a
    /// NON-head clone must be sealed by the owner's next pump. The head is a
    /// large table that cannot drain in the small pump, so the only way B is
    /// sealed is the site-4 mark in `retire`'s Fold arm. Mutation: drop that
    /// mark (B stays open).
    #[test]
    fn red_retire_fold_marks_nonhead() {
        unsafe {
            let owner = new_owner();
            // Head A: far more work than a 200 µs pump, so it stays open.
            let mut ty_a = u64_type();
            let ht_a = new_u64_ht(&raw mut ty_a);
            // Miri: far fewer entries (the interpreter makes 100k adds slow);
            // 5k still exceeds one ≤ 64 KiB copy step.
            let head_n: u64 = if cfg!(miri) { 5_000 } else { 100_000 };
            for v in 0..head_n {
                assert!(hashtable_add(ht_a, mk(v)));
            }
            let _ia = attach_ht_owner(ht_a, false, owner);
            // B: a table whose only block is emptied and then retired, which
            // folds it complete. The retire mark is the only dirty source.
            let mut ty_b = u64_type();
            let ht_b = new_u64_ht(&raw mut ty_b);
            for v in 0..5u64 {
                assert!(hashtable_add(ht_b, mk(v)));
            }
            {
                let mut tm = TableMut::__mint(ht_b);
                for v in 0..5u64 {
                    let (_b, k) = key_of(v);
                    assert!(hashtable_delete(&mut tm, k));
                    drop(Box::from_raw(_b));
                }
            }
            settle_rehash(ht_b);
            let _ib = attach_ht_owner(ht_b, false, owner);
            assert!(test_remaining(ht_b).unwrap() > 0, "B has a seal budget");
            super::retire(ht_b, 0);
            assert_eq!(test_remaining(ht_b), Some(0), "the retire folds B");
            assert!(test_has_retired(ht_b));
            // One small pump: A stays open, and the retire mark must seal B.
            let _ = view_pump(
                owner,
                Instant::now() + Duration::from_micros(200),
                PumpSource::Tick,
            );
            assert_eq!(open_count_for(owner), 1, "only head A remains open");
            assert!(
                test_remaining(ht_b).is_none(),
                "the retire-completed non-head clone is sealed (site 4)"
            );
            abort_all();
            hashtable_release(ht_a);
            hashtable_release(ht_b);
        }
    }

    /// Whether the attach record for `ht` has a retired block (retire pin).
    #[cfg(test)]
    pub(crate) fn test_has_retired(ht: *mut Hashtable) -> bool {
        super::VIEWS.with(|r| {
            r.borrow().by_table.get(&(ht as usize)).is_some_and(|st| {
                st.blocks
                    .iter()
                    .any(|b| matches!(b, Some(blk) if blk.retired))
            })
        })
    }

    /// Attach-block base of slot `pos` (ABA test hook: records the freed
    /// address so the test can verify the allocator really reused it).
    #[cfg(test)]
    pub(crate) fn test_block_base(ht: *mut Hashtable, pos: usize) -> Option<usize> {
        super::VIEWS.with(|r| {
            r.borrow().by_table.get(&(ht as usize)).and_then(|st| {
                st.blocks
                    .get(pos)
                    .and_then(|b| b.as_ref().map(|blk| blk.base as usize))
            })
        })
    }

    /// Grow dense, shrink delete-driven, attach mid-shrink (M2/N10). Deletions
    /// alone can only start a shrink rehash, so any rehash here is
    /// shrink-direction. Steps are paused the moment the shrink starts (no
    /// clone is open yet and none may run before the overfill), so the
    /// destination stays tiny while the source stays dense. The abort is NOT
    /// immediate: it fires only once the live count crosses 500% of the
    /// destination capacity (≈ 9k inserts for this shape), so
    /// `overfill_until_abort` loops fresh inserts until the swap counter
    /// fires. Pausing makes that count race-free (no completion can sneak
    /// in), not single-step. Returns the inbox and the attach-time want.
    unsafe fn attach_mid_shrink(ht: *mut Hashtable) -> (Arc<super::CloneInbox>, Vec<u64>) {
        unsafe {
            for i in 0..4000u64 {
                assert!(hashtable_add(ht, mk(i)));
            }
            // Settle any growth expand first (writes only step under Avoid),
            // so the rehash below is genuinely shrink-direction.
            hashtable_set_resize_policy(ResizePolicy::Avoid);
            settle_rehash(ht);
            hashtable_set_resize_policy(ResizePolicy::Allow);
            let mut tm = TableMut::__mint(ht);
            let mut paused = false;
            for d in 20..4000u64 {
                let (_b, k) = key_of(d);
                assert!(hashtable_delete(&mut tm, k));
                drop(Box::from_raw(_b));
                if !paused && is_rehashing(ht) {
                    // Freeze the shrink at index 0: with a clone open every
                    // write would step it, racing completion. Pausing
                    // simulates the production interleaving where another
                    // thread grows the table while the executor's clone is
                    // open; the abort path itself stays production code.
                    test_pause_rehash(ht);
                    paused = true;
                }
            }
            assert!(paused, "shrink rehash must be in progress");
            let want: Vec<u64> = (0..20).collect();
            let inbox = attach_ht(ht, false);
            assert_eq!(inbox.head().len, want.len());
            (inbox, want)
        }
    }

    /// Insert fresh keys until `abort_shrink_if_needed` swaps the tables
    /// (M2). Steps are paused (see `attach_mid_shrink`), so the threshold
    /// crossing is a pure function of the insert count: no race with
    /// completion. The swap is asserted via the `test_abort_shrink_swaps`
    /// counter seam, not inferred from a later completion. Leaves steps
    /// paused; the caller resumes.
    unsafe fn overfill_until_abort(ht: *mut Hashtable) {
        unsafe {
            let before = test_abort_shrink_swaps();
            let mut tm = TableMut::__mint(ht);
            let mut inserted = 0u64;
            loop {
                let e = mk(100_000 + inserted);
                match hashtable_find_position_for_insert(&mut tm, e, Intent::Probe) {
                    Target::Vacant(pos) => {
                        hashtable_insert_at_position(&mut tm, e, &pos);
                    }
                    _ => panic!("unexpected hit"),
                }
                inserted += 1;
                if test_abort_shrink_swaps() > before {
                    break;
                }
                assert!(inserted < 30_000, "abort-shrink never fired");
            }
        }
    }

    /// Hash of a hash-entry field under the table's hash function (the same
    /// value `hashtable_find_position_for_insert` computes from the sds key).
    fn hash_field(field: &[u8]) -> u64 {
        let k = tmp_key(field);
        h_hash(k.0 as *const c_void)
    }

    unsafe fn table_n_at(ht: *mut Hashtable, t: usize) -> usize {
        unsafe { super::super::num_buckets((*ht).view_table_exp(t)) }
    }

    /// M1 shape: grow a hash table densely, shrink it by deletes, pause the
    /// shrink at index 0, and attach. One huge field is a survivor, so it is
    /// in B0 (the source block). Returns the inbox and the frozen pre-image.
    unsafe fn attach_mid_shrink_hash(
        ht: *mut Hashtable,
    ) -> (Arc<super::CloneInbox>, Vec<HashRecord>) {
        unsafe {
            let mut model: std::collections::BTreeMap<Vec<u8>, (Vec<u8>, Mstime)> =
                std::collections::BTreeMap::new();
            let huge = b"m1-huge".to_vec();
            let huge_v = bigval(0x6D, 512 * 1024);
            let mut tm = TableMut::__mint(ht);
            h_set(&mut tm, &huge, &huge_v, EXPIRY_NONE);
            model.insert(huge.clone(), (huge_v, EXPIRY_NONE));
            for i in 0..4000u32 {
                let f = format!("m1-s-{i:05}").into_bytes();
                h_set(&mut tm, &f, b"v", EXPIRY_NONE);
                model.insert(f, (b"v".to_vec(), EXPIRY_NONE));
            }
            // Settle the growth expands, then shrink by deletes and pause the
            // moment the shrink starts (rehash index 0, nothing moved yet).
            hashtable_set_resize_policy(ResizePolicy::Avoid);
            settle_rehash_h(ht);
            hashtable_set_resize_policy(ResizePolicy::Allow);
            let keep = 24usize;
            let mut tm = TableMut::__mint(ht);
            let mut paused = false;
            let mut deleted = 0usize;
            for i in 0..4000u32 {
                if deleted + keep >= 4001 {
                    break;
                }
                let f = format!("m1-s-{i:05}").into_bytes();
                if h_del(&mut tm, &f) {
                    deleted += 1;
                    model.remove(&f);
                }
                if !paused && is_rehashing(ht) {
                    test_pause_rehash(ht);
                    paused = true;
                }
            }
            assert!(paused, "shrink rehash must be in progress");
            assert_eq!(model.len(), keep, "survivors kept");
            assert!(
                !is_rehashing(ht) || (*ht).view_rehash_start() == 0,
                "shrink paused at rehash index 0, before any move"
            );
            let frozen: Vec<HashRecord> = model
                .iter()
                .map(|(f, (v, _))| (f.clone(), v.clone(), None))
                .collect();
            let inbox = attach_ht(ht, false);
            assert_eq!(inbox.head().len, keep);
            (inbox, frozen)
        }
    }

    /// M1 overfill: insert fresh fields into the destination table until
    /// `abort_shrink_if_needed` swaps, choosing every field so it never
    /// captures destination root 0 (which reclaim visits first) and, after
    /// the swap, never touches the open partial's source root. Returns the
    /// number of inserts.
    unsafe fn overfill_avoiding(
        ht: *mut Hashtable,
        dest_mask: u64,
        old_mask: u64,
        partial_root: usize,
    ) -> u64 {
        unsafe {
            let before = test_abort_shrink_swaps();
            let mut tm = TableMut::__mint(ht);
            let mut i = 0u64;
            loop {
                let f = loop {
                    let cand = format!("m1-ov-{i:010}").into_bytes();
                    i += 1;
                    let h = hash_field(&cand);
                    if h & dest_mask == 0 {
                        continue;
                    }
                    if h & old_mask == partial_root as u64 {
                        continue;
                    }
                    break cand;
                };
                let k = tmp_key(&f);
                let e = entry_create(&f, b"v", EXPIRY_NONE).into_raw();
                match hashtable_find_position_for_insert(&mut tm, k.0 as *mut c_void, Intent::Probe)
                {
                    Target::Vacant(pos) => {
                        hashtable_insert_at_position(&mut tm, e as *mut c_void, &pos)
                    }
                    _ => {
                        entry_free(e);
                        panic!("unexpected hit for a fresh overfill field")
                    }
                }
                if test_abort_shrink_swaps() > before {
                    return i;
                }
                assert!(i < 100_000, "abort-shrink never fired");
            }
        }
    }

    /// Resume stepping and run `n` fresh-key inserts (each write steps the
    /// shrink while a clone is open). Leaves steps resumed; the caller
    /// settles or pauses afterwards.
    unsafe fn stepped_inserts(ht: *mut Hashtable, base: u64, n: u64) {
        unsafe {
            test_resume_rehash(ht);
            let mut tm = TableMut::__mint(ht);
            for i in 0..n {
                let e = mk(base + i);
                match hashtable_find_position_for_insert(&mut tm, e, Intent::Probe) {
                    Target::Vacant(pos) => {
                        hashtable_insert_at_position(&mut tm, e, &pos);
                    }
                    _ => panic!("unexpected hit"),
                }
            }
        }
    }

    /// True when any `want` value is physically present in destination
    /// table 1 (MEDIUM-1: proves a shrink step really moved a survivor chain
    /// before the abort, instead of assuming a fixed insert count moved one).
    /// Fresh post-attach keys (>= 100_000) never match `want` (0..20).
    unsafe fn dest_has_survivor(ht: *mut Hashtable, want: &[u64]) -> bool {
        unsafe {
            let base = (*ht).view_table_base(1);
            if base.is_null() {
                return false;
            }
            let exp = (*ht).view_table_exp(1);
            if exp < 0 {
                return false;
            }
            let n = super::super::num_buckets(exp);
            for root in 0..n {
                let mut b = base.add(root);
                while !b.is_null() {
                    let br = &*b;
                    for pos in 0..br.num_positions() {
                        if br.filled(pos) {
                            let v = *(br.entry(pos) as *const u64);
                            if want.contains(&v) {
                                return true;
                            }
                        }
                    }
                    b = br.child() as *const super::super::Bucket;
                }
            }
            false
        }
    }

    /// Charges cover pending and bitmap bytes while a clone is open.
    #[test]
    fn red_charges_cover_pending_and_bits() {
        unsafe {
            let mut ty = u64_type();
            let ht = new_u64_ht(&raw mut ty);
            for v in 0..10u64 {
                assert!(hashtable_add(ht, mk(v)));
            }
            let inbox = attach_ht(ht, false);
            assert_eq!(test_clone_charged(ht), Some((0, 0)));
            let mut tm = TableMut::__mint(ht);
            let (_b, k) = key_of(3);
            match hashtable_find_position_for_insert(&mut tm, k as *mut c_void, Intent::Replace) {
                Target::PresentMut(em) => {
                    let old = em.as_ptr();
                    let rebuilt = OwnedEntry::__from_raw(old as *mut Entry);
                    hashtable_replace_reallocated_entry(&mut tm, old, rebuilt).ok();
                }
                _ => panic!("missing"),
            }
            drop(Box::from_raw(_b));
            let (pending_c, bits_c) = test_clone_charged(ht).unwrap();
            assert!(
                pending_c > 0 && bits_c > 0,
                "pending {pending_c} bits {bits_c}"
            );
            pump_until_drained();
            assert!(inbox.run_bytes() > 0, "queued items stay charged");
            let got = drain_u64(&inbox);
            assert_eq!(got.len(), 10);
            assert_eq!(inbox.run_bytes(), 0, "drained items discharge");
            hashtable_release(ht);
        }
    }

    /// `copy_step_charges_pending`: pump-copied bytes are charged as they
    /// land in `pending`, not only at flush (N4). Guard: the `touch`-style
    /// `recharge_pending` in `copy_step`. Drives raw copy steps (no pump-end
    /// flush) and asserts the pending charge covers the buffer.
    #[test]
    fn red_copy_step_charges_pending() {
        unsafe {
            let mut ty = u64_type();
            let ht = new_u64_ht(&raw mut ty);
            for v in 0..10u64 {
                assert!(hashtable_add(ht, mk(v)));
            }
            let inbox = attach_ht(ht, false);
            assert_eq!(test_clone_charged(ht), Some((0, 0)));
            let mut charged = false;
            super::with_registry(|reg| {
                let st = reg.by_table.get_mut(&(ht as usize)).unwrap();
                // Site 5: a test that drives raw copy steps marks the clone so
                // the dirty-set invariants still hold.
                super::mark_dirty(&mut reg.dirty, st, ht as usize);
                for _ in 0..64 {
                    let more = !matches!(
                        super::copy_step(
                            st,
                            std::time::Instant::now() + std::time::Duration::from_secs(60),
                            &mut None,
                        ),
                        super::CopyOut::Drained
                    );
                    if st.test_pending_charged() > 0 {
                        charged = true;
                        break;
                    }
                    if !more {
                        break;
                    }
                }
            });
            assert!(
                charged,
                "pump-copied bytes must be charged before the flush"
            );
            pump_until_drained();
            let mut got = drain_u64(&inbox);
            got.sort_unstable();
            assert_eq!(got, (0..10).collect::<Vec<u64>>());
            hashtable_release(ht);
        }
    }

    /// Mint `(table, root)` directly (MEDIUM-2 helper): names an attach slot
    /// without inserting, so the test can capture empty slots.
    unsafe fn touch_root(ht: *mut Hashtable, table: usize, root: usize) {
        unsafe {
            let head = (*ht).view_table_base(table).add(root) as *mut _;
            let _c = ChainMut::raw(ht, table, head, root, 0);
        }
    }

    /// MEDIUM-2: the `copy_step` scan parks at `blk.start` (not 0), skips
    /// all-ones bitmap words 64 slots at a time, and checks the deadline
    /// every [`super::SCAN_DEADLINE_K`] slots. Guard: the `find_next_slot`
    /// scan (start jump, word skip, amortised deadline check).
    #[test]
    fn copy_step_scan_skips_and_yields() {
        unsafe {
            // --- Case A: high-`start` park. Grow, expand, step the rehash,
            // then attach mid-rehash: slots below `start` are excluded (H1).
            hashtable_set_resize_policy(ResizePolicy::Allow);
            let mut ty = u64_type();
            let ht = new_u64_ht(&raw mut ty);
            for v in 0..4000u64 {
                assert!(hashtable_add(ht, mk(v)));
            }
            // The fill's own rehash has settled by now; start a fresh expand
            // (B0 holds ~4k roots) and advance it a few steps with bare adds
            // (writes step the rehash under Allow). Ten steps cannot complete
            // a ~4k-root source, so the attach below lands mid-rehash with a
            // high `start`.
            if !is_rehashing(ht) {
                assert!(hashtable_expand(ht, 16384), "expand must start");
            }
            for i in 0..10u64 {
                assert!(hashtable_add(ht, mk(600_000 + i)));
            }
            assert!(is_rehashing(ht), "rehash must still run at attach");
            let inbox = attach_ht(ht, false);
            test_bit_probes_reset();
            let start = match test_find_next_slot(ht, Instant::now() + Duration::from_secs(60)) {
                Some((0, s)) => s,
                other => panic!("expected a B0 park, got {other:?}"),
            };
            assert!(start > 0, "attach must land mid-rehash (start {start})");
            // No bitmap exists yet: the jump needs no single-slot probe.
            assert_eq!(test_bit_probes(), 0);
            assert_eq!(test_cursor(ht), Some((0, start)));
            pump_until_drained();
            assert_eq!(open_count(), 0);
            let mut got = drain_u64(&inbox);
            got.sort_unstable();
            assert_eq!(got, (0..4000).chain(600_000..600_010).collect::<Vec<u64>>());
            assert_eq!(inbox.run_bytes(), 0);
            hashtable_release(ht);
            hashtable_set_resize_policy(ResizePolicy::Allow);

            // --- Cases B+C: all-ones blocks. Fresh table, explicit expand to
            // a 4096-root destination, attach before any step, then capture
            // every slot (empty ones included) through direct mints.
            let mut ty = u64_type();
            let ht = new_u64_ht(&raw mut ty);
            for v in 0..10u64 {
                assert!(hashtable_add(ht, mk(v)));
            }
            assert!(hashtable_expand(ht, 16384), "expand must start");
            assert!(is_rehashing(ht));
            let inbox = attach_ht(ht, false);
            let (start0, n0) = test_block_span(ht, 0).unwrap();
            let (start1, n1) = test_block_span(ht, 1).unwrap();
            assert!(
                n1 - start1 >= super::SCAN_DEADLINE_K + 64,
                "span must clear K"
            );
            for root in start0..n0 {
                touch_root(ht, 0, root);
            }
            for root in start1..n1 {
                touch_root(ht, 1, root);
            }
            assert_eq!(test_remaining(ht), Some(0), "every slot captured");
            // Case B: the scan crosses two all-ones blocks and parks past
            // the end. B0's short word is not all-ones, so its set bits are
            // single-stepped (one probe each); every B1 word is skipped 64
            // at a time with zero further probes.
            test_bit_probes_reset();
            assert_eq!(
                test_find_next_slot(ht, Instant::now() + Duration::from_secs(60)),
                None
            );
            assert_eq!(test_bit_probes(), n0 - start0);
            assert_eq!(test_cursor(ht), Some((2, 0)));
            // Case C: an expired deadline parks the cursor exactly one K
            // past the block start (16 all-ones words x 64), then resumes.
            // Fresh clone: rewind by re-attaching is impossible (view != 0),
            // so rebuild the table instead.
            pump_until_drained();
            assert!(inbox.is_sealed());
            hashtable_release(ht);

            let mut ty = u64_type();
            let ht = new_u64_ht(&raw mut ty);
            for v in 0..10u64 {
                assert!(hashtable_add(ht, mk(v)));
            }
            assert!(hashtable_expand(ht, 16384), "expand must start");
            let inbox = attach_ht(ht, false);
            let (start0, n0) = test_block_span(ht, 0).unwrap();
            let (start1, n1) = test_block_span(ht, 1).unwrap();
            for root in start0..n0 {
                touch_root(ht, 0, root);
            }
            for root in start1..n1 {
                touch_root(ht, 1, root);
            }
            let b0_probes = n0 - start0;
            test_bit_probes_reset();
            let past = Instant::now() - Duration::from_secs(1);
            assert_eq!(test_find_next_slot(ht, past), None);
            // B0 single-steps its few set bits (one probe each: its word is
            // not all-ones), then B1 word-skips exactly K slots before the
            // first check observes the expired deadline.
            assert_eq!(test_bit_probes(), b0_probes);
            assert_eq!(test_cursor(ht), Some((1, start1 + super::SCAN_DEADLINE_K)));
            // A fresh budget resumes from the park and drains without a
            // single further probe.
            test_bit_probes_reset();
            assert_eq!(
                test_find_next_slot(ht, Instant::now() + Duration::from_secs(60)),
                None
            );
            assert_eq!(test_bit_probes(), 0);
            assert_eq!(test_cursor(ht), Some((2, 0)));
            pump_until_drained();
            assert_eq!(open_count(), 0);
            let mut got = drain_u64(&inbox);
            got.sort_unstable();
            assert_eq!(got, (0..10).collect::<Vec<u64>>());
            assert_eq!(inbox.run_bytes(), 0);
            hashtable_set_resize_policy(ResizePolicy::Allow);
            hashtable_release(ht);
        }
    }

    /// `block_reuse_aba`: a freed attach block's address may be reused by a
    /// later allocation; the retired mark keeps a stale base match from
    /// reading it. Guard: the retired flag set by `retire` plus the skip in
    /// `touch`/pump. This test forces the reuse instead of hoping for it: a
    /// sparse 4-root source completes (retiring its 256 B block with most
    /// bits unset), then an explicit expand to exactly 4 roots hands the
    /// same address back (same-thread LIFO; verified, retried on mismatch),
    /// and post-reuse writes must still resolve past the stale block.
    /// Guard-removed (stale skip), the destination mints match the stale
    /// block and the record breaks natively.
    #[test]
    fn red_block_reuse_aba() {
        unsafe {
            hashtable_set_resize_policy(ResizePolicy::Allow);
            // Up to ATTEMPTS attempts: each rebuilds the scenario and verifies
            // the allocator really handed the freed address back.
            const ATTEMPTS: u32 = 10;
            for _attempt in 0..ATTEMPTS {
                let mut ty = u64_type();
                let ht = new_u64_ht(&raw mut ty);
                for i in 0..15u64 {
                    assert!(hashtable_add(ht, mk(i)));
                }
                // Settle the growth expand first (writes only step under
                // Avoid), so the rehash the deletes start is genuinely
                // shrink-direction; otherwise `is_rehashing` below can fire
                // on the tail of the expand and the table never shrinks.
                hashtable_set_resize_policy(ResizePolicy::Avoid);
                settle_rehash(ht);
                hashtable_set_resize_policy(ResizePolicy::Allow);
                // Shrink to a sparse 4-root source (keys 0, 1 survive, so at
                // least two roots stay bit-unset), then attach mid-shrink.
                let mut tm = TableMut::__mint(ht);
                // Freeze the shrink at index 0 the moment it starts, as
                // `attach_mid_shrink` does: otherwise the remaining deletes
                // step it and it may complete before the attach, making the
                // "mid-shrink" premise (and the `is_rehashing` assert) racy.
                let mut paused = false;
                for d in 2..15u64 {
                    let (_b, k) = key_of(d);
                    assert!(hashtable_delete(&mut tm, k));
                    drop(Box::from_raw(_b));
                    if !paused && is_rehashing(ht) {
                        test_pause_rehash(ht);
                        paused = true;
                    }
                }
                assert!(
                    paused && is_rehashing(ht),
                    "shrink rehash must be in progress"
                );
                let inbox = attach_ht(ht, false);
                let freed = test_block_base(ht, 0).unwrap();
                // Complete (moves 2 chains, retires the 256 B source block
                // with most bits unset) and free it.
                test_resume_rehash(ht);
                hashtable_set_resize_policy(ResizePolicy::Avoid);
                settle_rehash(ht);
                assert!(test_has_retired(ht), "completion retires the block");
                // Explicit expand to exactly 4 roots (256 B, the
                // `next_bucket_exp` factor sizes 16 at 4 buckets): same size
                // class as the freed source block.
                assert!(hashtable_expand(ht, 16), "explicit expand must start");
                let reused = (*ht).view_table_base(1) as usize;
                if reused != freed {
                    // Allocator did not hand the address back (another thread
                    // may have taken the bin); release and retry. The clone is
                    // still open, so drain it first: releasing a marked table
                    // adopts it, and a clone left in the registry until TLS
                    // teardown would outlive this attempt's stack `ty` (UB in
                    // Miri under both aliasing models).
                    hashtable_set_resize_policy(ResizePolicy::Allow);
                    pump_until_drained();
                    hashtable_release(ht);
                    continue;
                }
                // Forced ABA is live: the retired block's base is a current
                // table again. Post-reuse writes must resolve past it.
                let mut tm = TableMut::__mint(ht);
                for i in 0..10u64 {
                    let e = mk(50_000 + i);
                    match hashtable_find_position_for_insert(&mut tm, e, Intent::Probe) {
                        Target::Vacant(pos) => {
                            hashtable_insert_at_position(&mut tm, e, &pos);
                        }
                        _ => panic!("unexpected hit"),
                    }
                }
                for x in 0..2u64 {
                    let (_b, k) = key_of(x);
                    match hashtable_find_position_for_insert(
                        &mut tm,
                        k as *mut c_void,
                        Intent::Replace,
                    ) {
                        Target::PresentMut(em) => {
                            let old = em.as_ptr();
                            let rebuilt = OwnedEntry::__from_raw(old as *mut Entry);
                            hashtable_replace_reallocated_entry(&mut tm, old, rebuilt).ok();
                        }
                        _ => panic!("missing {x}"),
                    }
                    drop(Box::from_raw(_b));
                }
                settle_rehash(ht);
                pump_until_drained();
                assert_eq!(open_count(), 0);
                let mut got = drain_u64(&inbox);
                got.sort_unstable();
                assert_eq!(
                    got,
                    vec![0u64, 1],
                    "no duplicate or lost entries across the reuse"
                );
                hashtable_set_resize_policy(ResizePolicy::Allow);
                hashtable_release(ht);
                return;
            }
            // N8, allocator-robust: reuse is opportunistic, so if the freed
            // address never comes back (a non-reusing allocator, or a busy
            // neighbour thread taking the bin), SKIP loudly instead of
            // failing the suite.
            eprintln!(
                "red_block_reuse_aba: SKIP — allocator did not reuse the freed block in {ATTEMPTS} attempts"
            );
        }
    }

    /// The retire mark itself: completion must flag the freed block retired.
    /// Guard: `blk.retired = true` in `retire`.
    #[test]
    fn red_retire_mark_set() {
        unsafe {
            let mut ty = u64_type();
            let ht = new_u64_ht(&raw mut ty);
            let _ = grow_big_then_rehashing(ht);
            let _inbox = attach_ht(ht, false);
            assert!(!test_has_retired(ht));
            settle_rehash(ht);
            assert!(test_has_retired(ht));
            pump_until_drained();
            hashtable_release(ht);
        }
    }

    /// Set an expiry through the validating probe (the HEXPIRE/PERSIST shape).
    unsafe fn h_set_expire(tm: &mut TableMut<'_>, field: &[u8], expiry: Mstime) -> bool {
        unsafe {
            let k = tmp_key(field);
            match hashtable_find_mut(tm, k.0 as *const c_void) {
                None => false,
                Some(em) => {
                    let old = em.as_ptr();
                    let rebuilt = entry::entry_set_expiry(em, expiry);
                    hashtable_replace_reallocated_entry(tm, old, rebuilt).unwrap_or_else(|r| {
                        entry_free(r.into_raw());
                        panic!("replace failed");
                    });
                    true
                }
            }
        }
    }

    /// Delete through pop + release (the Removed path).
    unsafe fn h_pop(tm: &mut TableMut<'_>, field: &[u8]) -> bool {
        unsafe {
            let k = tmp_key(field);
            match hashtable_pop(tm, k.0 as *const c_void) {
                None => false,
                Some(removed) => {
                    removed.release();
                    true
                }
            }
        }
    }

    // --- 1d adopt / reclaim / pin tests --------------------------------------------------

    /// A table type whose hash is constant, so entries form one long child
    /// chain (exercises the 64 B child debit and the child-bucket drain).
    fn zero_hash(_key: *const c_void) -> u64 {
        0
    }

    unsafe fn chain_ht(ty: *mut HashtableType, n: usize) -> *mut Hashtable {
        unsafe {
            (*ty).hash_function = Some(zero_hash);
            let ht = hashtable_create(ty);
            let mut tm = TableMut::__mint(ht);
            for i in 0..n {
                h_set(&mut tm, format!("c{i:04}").as_bytes(), b"v", EXPIRY_NONE);
            }
            ht
        }
    }

    /// Build a small hash, attach it, adopt it via the marked-release path,
    /// and return `(table, inbox, frozen)` with the reclaim walk not yet run.
    unsafe fn adopt_now(
        ty: *mut HashtableType,
    ) -> (*mut Hashtable, Arc<super::CloneInbox>, Vec<HashRecord>) {
        unsafe {
            let ht = hashtable_create(ty);
            let mut tm = TableMut::__mint(ht);
            for i in 0..12u32 {
                h_set(
                    &mut tm,
                    format!("f{i:02}").as_bytes(),
                    b"value",
                    EXPIRY_NONE,
                );
            }
            let mut frozen: Vec<HashRecord> = (0..12u32)
                .map(|i| (format!("f{i:02}").into_bytes(), b"value".to_vec(), None))
                .collect();
            frozen.sort();
            let inbox = attach_ht(ht, false);
            hashtable_release(ht);
            (ht, inbox, frozen)
        }
    }

    /// Attach with an explicit owner (MED-1 tests).
    unsafe fn attach_ht_owner(
        ht: *mut Hashtable,
        wx: bool,
        owner: super::Owner,
    ) -> Arc<super::CloneInbox> {
        unsafe {
            let n = hashtable_size(ht);
            attach_in(ht, &new_run(), owner, head(n, wx))
        }
    }

    /// 4c fix round 1 (A9) site-5 helper: drive one raw copy step after
    /// marking the clone dirty, so a test that pokes clone state still keeps
    /// D2/D3 (the owner filter on the flush is exercised again).
    #[cfg(test)]
    unsafe fn copy_step_marked(ht: *mut Hashtable, deadline: Instant) -> super::CopyOut {
        unsafe {
            super::with_registry(|reg| {
                let key = ht as usize;
                let st = reg.by_table.get_mut(&key).expect("clone open");
                super::mark_dirty(&mut reg.dirty, st, key);
                super::copy_step(st, deadline, &mut None)
            })
        }
    }

    /// A hash table with `n` small fields spread over 16 roots, so one copy
    /// step cannot drain (and seal) it.
    unsafe fn small_h_table(ty: *mut HashtableType, n: usize) -> *mut Hashtable {
        unsafe {
            let ht = hashtable_create(ty);
            assert!(hashtable_expand(ht, 16), "presize the owner-scoping table");
            settle_rehash_h(ht);
            let mut tm = TableMut::__mint(ht);
            for i in 0..n {
                h_set(
                    &mut tm,
                    format!("s{i:02}").as_bytes(),
                    b"value",
                    EXPIRY_NONE,
                );
            }
            ht
        }
    }

    /// MED-1 / T9: `pump(owner)` touches only that owner's clones in ALL FOUR
    /// passes. One assertion per pass; dropping the owner filter in any single
    /// pass makes exactly that assertion fail.
    ///
    /// Guards: the `st.owner == owner` filters in (1) head selection, (2) the
    /// pinned reclaim loop, (3) the pending flush loop and (4) the seal scan
    /// of `pump`.
    #[test]
    fn pump_scoped_to_owner() {
        unsafe {
            let owner_a = new_owner();
            let owner_b = new_owner();

            // (1) Head pass: B is the thread-wide head (attached first), but
            // pump(A) must select A's clone, not B's.
            {
                let mut ty = h_type();
                let ht_a = small_h_table(&raw mut ty, 6);
                let ht_b = small_h_table(&raw mut ty, 6);
                let _ib = attach_ht_owner(ht_b, false, owner_b);
                let _ia = attach_ht_owner(ht_a, false, owner_a);
                assert_eq!(open_count_for(owner_a), 1, "A's clone is open");
                assert_eq!(open_count_for(owner_b), 1, "B's clone is open");
                assert!(!super::debug_table_copy_started(ht_a), "A not started yet");
                assert!(!super::debug_table_copy_started(ht_b), "B not started yet");
                view_pump(owner_a, Instant::now(), PumpSource::Tick);
                assert!(
                    super::debug_table_copy_started(ht_a),
                    "head pass: pump(A) copies A's clone"
                );
                assert!(
                    !super::debug_table_copy_started(ht_b),
                    "head pass: pump(A) must not copy B's clone"
                );
                abort_all();
                hashtable_release(ht_a);
                hashtable_release(ht_b);
            }

            // (2) Pinned reclaim: both tables are adopted (pinned). Pump(A) with
            // an already-expired deadline takes exactly one root step for its
            // FIRST owned pinned clone (M-a liveness) and touches nothing else.
            // B is attached first, so it is the thread-wide first pinned clone:
            // the owner filter must skip it WITHOUT consuming the liveness step,
            // so A (the second pinned clone) still gets its one step. With the
            // filter removed, B takes the step and A is skipped at the deadline.
            {
                // L2: a static type (this scope adopts tables; a stack type
                // that died before the TLS Registry::drop released them through
                // it was the old debug-SIGSEGV cause, not a production bug).
                let ty = shared_h_type();
                let ht_a = small_h_table(ty, 6);
                let ht_b = small_h_table(ty, 6);
                let _ib = attach_ht_owner(ht_b, false, owner_b);
                hashtable_release(ht_b);
                let _ia = attach_ht_owner(ht_a, false, owner_a);
                hashtable_release(ht_a);
                assert_eq!(
                    test_reclaim_state(ht_b).and_then(|s| s.1),
                    Some((0, 0)),
                    "B (thread-first) is pinned and not reclaimed yet"
                );
                // Capture root 0 of both clones through the production copy
                // step (the writer already walked it) so the one reclaim step
                // below is a DRAIN, which advances the cursor past (0, 0). A
                // fresh clone's first reclaim step is a copy and leaves the
                // cursor at (0, 0), making "advanced" indistinguishable from
                // "untouched". This runs no pump.
                for ht in [ht_a, ht_b] {
                    copy_step_marked(ht, Instant::now());
                }
                test_reclaim_steps_reset();
                view_pump(owner_a, Instant::now(), PumpSource::Tick);
                let steps = test_reclaim_steps();
                // L5: compute the observed state first, then abort, then assert.
                // A failing RED must leave through abort_all (the normal
                // teardown), not panic while a pinned clone is still in the
                // registry (see the L2 note on the old stack-allocated type).
                let state_a = test_reclaim_state(ht_a);
                let state_b = test_reclaim_state(ht_b);
                abort_all();
                assert_eq!(
                    steps, 1,
                    "an expired-deadline pump takes one step for the first owned pinned clone"
                );
                let (pinned_a, reclaim_a) = state_a.expect("A's clone is still open");
                assert!(pinned_a, "A's clone is pinned");
                let r = reclaim_a.expect("A's reclaim cursor is set");
                assert_ne!(r, (0, 0), "pinned reclaim: pump(A) advances A's clone");
                assert!(
                    r.0 < 2,
                    "pinned reclaim: A's reclaim is partial, not complete (cursor {r:?})"
                );
                let (pinned_b, reclaim_b) = state_b.expect("B's clone is still open");
                assert!(pinned_b, "B's clone is pinned");
                assert_eq!(
                    reclaim_b,
                    Some((0, 0)),
                    "pinned reclaim: pump(A) must not advance B's clone"
                );
            }

            // (3) Pending flush: B has a copied-but-unflushed pending buffer.
            // pump(A) flushes A and must leave B's buffer alone.
            {
                let mut ty = h_type();
                let ht_a = small_h_table(&raw mut ty, 6);
                let ht_b = small_h_table(&raw mut ty, 6);
                let ia = attach_ht_owner(ht_a, false, owner_a);
                let ib = attach_ht_owner(ht_b, false, owner_b);
                // Fill B's pending buffer through the production copy step,
                // without running a pump (which would flush it). The helper
                // marks B dirty (site 5), so the owner filter on the flush is
                // actually exercised by the pump below.
                copy_step_marked(ht_b, Instant::now());
                assert_eq!(ib.queued(), 0, "copy_step leaves items pending");
                view_pump(owner_a, Instant::now(), PumpSource::Tick);
                assert!(
                    ia.queued() > 0,
                    "pending flush: pump(A) flushes A's pending buffer"
                );
                assert_eq!(
                    ib.queued(),
                    0,
                    "pending flush: pump(A) must not flush B's pending buffer"
                );
                abort_all();
                hashtable_release(ht_a);
                hashtable_release(ht_b);
            }

            // (4) Seal: A is complete naturally; B is made complete without
            // sealing (no blocks left, nothing to scan). pump(A) seals A and
            // must leave B open.
            {
                let mut ty = h_type();
                let ht_a = hashtable_create(&raw mut ty);
                let ht_b = hashtable_create(&raw mut ty);
                let _ia = attach_ht_owner(ht_a, false, owner_a);
                let _ib = attach_ht_owner(ht_b, false, owner_b);
                // B: a completed clone waiting to be sealed. Clearing the
                // blocks keeps `debug_scan_remaining` == `remaining` (0).
                super::with_registry(|reg| {
                    let st = reg.by_table.get_mut(&(ht_b as usize)).expect("B open");
                    st.blocks = [None, None];
                    st.cursor = (2, 0);
                    st.remaining = 0;
                    // 4c-A: a test that pokes state directly marks via the
                    // helper so D3 (complete => dirty) still holds.
                    super::mark_dirty(&mut reg.dirty, st, ht_b as usize);
                    assert!(st.is_complete(), "precondition: B is complete");
                });
                view_pump(
                    owner_a,
                    Instant::now() + Duration::from_millis(50),
                    PumpSource::Tick,
                );
                assert_eq!(
                    open_count_for(owner_a),
                    0,
                    "seal pass: pump(A) seals A's complete clone"
                );
                assert_eq!(
                    open_count_for(owner_b),
                    1,
                    "seal pass: pump(A) must not seal B's complete clone"
                );
                abort_all();
                hashtable_release(ht_a);
                hashtable_release(ht_b);
            }
        }
    }

    /// 4c-A: a single-root hash table (one bucket, no rehash) with two tiny
    /// entries, built under `ResizePolicy::Forbid` so the inserts cannot grow
    /// it. One `touch` on root 0 therefore captures the whole clone.
    unsafe fn single_root_h_table(ty: *mut HashtableType) -> *mut Hashtable {
        struct Guard;
        impl Drop for Guard {
            fn drop(&mut self) {
                hashtable_set_resize_policy(ResizePolicy::Allow);
            }
        }
        unsafe {
            hashtable_set_resize_policy(ResizePolicy::Forbid);
            let _g = Guard;
            let ht = hashtable_create(ty);
            assert!(hashtable_expand(ht, 1), "one bucket");
            let mut tm = TableMut::__mint(ht);
            h_set(&mut tm, b"a", b"1", EXPIRY_NONE);
            h_set(&mut tm, b"b", b"2", EXPIRY_NONE);
            assert_eq!(table_n(ht), 1, "single root");
            assert!(!is_rehashing(ht), "no rehash");
            ht
        }
    }

    /// 4c-B helper: a table whose root 0 holds exactly `n` tiny entries.
    unsafe fn single_root_chain(ty: *mut HashtableType, n: usize, value: &[u8]) -> *mut Hashtable {
        struct Guard;
        impl Drop for Guard {
            fn drop(&mut self) {
                hashtable_set_resize_policy(ResizePolicy::Allow);
            }
        }
        unsafe {
            hashtable_set_resize_policy(ResizePolicy::Forbid);
            let _g = Guard;
            let ht = hashtable_create(ty);
            assert!(hashtable_expand(ht, 16), "presize");
            settle_rehash_h(ht);
            let roots = table_n(ht);
            assert!(roots >= 2);
            let mut i = 0u32;
            let mut placed = 0usize;
            while placed < n {
                let f = format!("e-{i:06}");
                let k = tmp_key(f.as_bytes());
                if (h_hash(k.0 as *mut c_void) as usize) & (roots - 1) == 0 {
                    raw_h_set(ht, f.as_bytes(), value);
                    placed += 1;
                }
                i += 1;
            }
            ht
        }
    }

    /// 4c-B RED `partial_step_max_is_64_kib`: natively a copy step is 64 KiB
    /// (16 KiB under Miri). Tests use the const, so reverting it fails here.
    #[test]
    fn partial_step_max_is_64_kib() {
        let want = if cfg!(miri) { 16 * 1024 } else { 64 * 1024 };
        assert_eq!(super::PARTIAL_STEP_MAX, want);
    }

    /// 4c-B RED `snapshot_metrics_record_l1_capture_entries` (F3). The counter
    /// is the max over the run of the entries one command captured, including
    /// targets; nested commands sum; a depth-0 capture publishes immediately.
    ///
    /// Mutations that must FAIL: (i) remove the `l1_command_end` fetch_max; (ii)
    /// remove the depth-0 publish; (iii) count once per `touch_slot`, not per
    /// entry; (iv) remove it from `reset_snapshot_metrics`.
    #[test]
    fn snapshot_metrics_record_l1_capture_entries() {
        unsafe {
            let ty = shared_h_type();
            reset_snapshot_metrics();
            // Command 1: a chain of 7 entries.
            let ht = single_root_chain(ty, 7, b"x");
            let _i = attach_ht(ht, false);
            l1_command_begin();
            super::touch(ht, 0, 0);
            l1_command_end();
            assert_eq!(
                snapshot_metrics().l1_capture_max_entries,
                7,
                "a command that captures a 7-entry chain records 7"
            );
            // Command 2: fewer entries, NO reset. Max semantics: a store (not
            // `fetch_max`) would drop the value to 3 (4c fix round 1 item 14).
            let ht2 = single_root_chain(ty, 3, b"x");
            let _i2 = attach_ht(ht2, false);
            l1_command_begin();
            super::touch(ht2, 0, 0);
            l1_command_end();
            assert_eq!(
                snapshot_metrics().l1_capture_max_entries,
                7,
                "a smaller command must not lower the max (no reset)"
            );
            // Command 3: a larger chain raises the max to 9.
            let big1 = single_root_chain(ty, 9, b"x");
            let _b1 = attach_ht(big1, false);
            l1_command_begin();
            super::touch(big1, 0, 0);
            l1_command_end();
            assert_eq!(snapshot_metrics().l1_capture_max_entries, 9);
            // Nested (EXEC): the outer command sees the sum 6 + 7 = 13.
            let a = single_root_chain(ty, 6, b"x");
            let _ai = attach_ht(a, false);
            let b = single_root_chain(ty, 7, b"x");
            let _bi = attach_ht(b, false);
            l1_command_begin();
            super::touch(a, 0, 0);
            l1_command_begin();
            super::touch(b, 0, 0);
            l1_command_end();
            l1_command_end();
            assert_eq!(
                snapshot_metrics().l1_capture_max_entries,
                13,
                "nested captures sum into the outer command"
            );
            // Depth 0 (active expiry): no command to close, publish per capture.
            let c = single_root_chain(ty, 15, b"x");
            let _ci = attach_ht(c, false);
            super::touch(c, 0, 0);
            assert_eq!(
                snapshot_metrics().l1_capture_max_entries,
                15,
                "a depth-0 capture publishes its entries immediately"
            );
            abort_all();
            for t in [ht, ht2, big1, a, b, c] {
                hashtable_release(t);
            }
        }
    }

    /// 4c-B RED `pending_high_water_bounded` (FQ-2(a)): a touch of a 70 × 60 KiB
    /// chain flushes `pending` at PENDING_ITEM_MAX inside the loop, so the
    /// high water stays `< PENDING_ITEM_MAX + PARTIAL_MIN_LEN`. Mutation: remove
    /// the three mid-loop flushes (high water ≈ 4.2 MB).
    #[test]
    fn pending_high_water_bounded() {
        unsafe {
            let ty = shared_h_type();
            reset_snapshot_metrics();
            let value = vec![b'v'; 60 * 1024];
            // Miri scales the chain down (4.2 MB through the interpreter is
            // too slow); the bound is still exercised because two 60 KiB
            // entries cross PENDING_ITEM_MAX.
            let n = if cfg!(miri) { 12 } else { 70 };
            let ht = single_root_chain(ty, n, &value);
            let inbox = attach_ht(ht, false);
            test_pending_high_water_reset();
            super::touch(ht, 0, 0);
            let hw = test_pending_high_water_value();
            assert!(
                hw < super::PENDING_ITEM_MAX + super::PARTIAL_MIN_LEN,
                "pending high water {hw} must stay < PENDING_ITEM_MAX + PARTIAL_MIN_LEN"
            );
            let mut items = 0usize;
            while inbox.pop().is_some() {
                items += 1;
            }
            let min_items = if cfg!(miri) { 4 } else { 35 };
            assert!(
                items >= min_items,
                "mid-loop flushes produce at least {min_items} items, got {items}"
            );
            abort_all();
            hashtable_release(ht);
        }
    }

    /// 4c-A RED `pump_tail_visits_only_dirty_clones` (FQ-1). The pump's tail
    /// (pinned lookups + dirty pass) visits only clones stepped, touched,
    /// retired or adopted since the owner's last pump, never all open clones.
    ///
    /// Native N = 16 000; Miri N = 64. Mutations that must FAIL it:
    /// (i) restore the O(open) flush/seal loops (`tail_lookups == N`);
    /// (ii) drop the `touch_cold` mark (the three touched clones stay open);
    /// (iii) drop the `retire` Fold mark (covered by the retire tests);
    /// (iv) walk `open` in the pinned pass (`tail_lookups == N`).
    #[test]
    fn pump_tail_visits_only_dirty_clones() {
        unsafe {
            let owner = new_owner();
            let n: usize = if cfg!(miri) { 64 } else { 16_000 };
            // Static type: two clones are adopted below, and a stack type that
            // dies before the TLS Registry would make a panic unwind free a
            // pinned table through a dangling `rtype`.
            let ty = shared_h_type();
            let mut tables: Vec<*mut Hashtable> = Vec::with_capacity(n);
            for _ in 0..n {
                let ht = single_root_h_table(ty);
                let _ib = attach_ht_owner(ht, false, owner);
                tables.push(ht);
            }
            assert_eq!(open_count_for(owner), n);
            let window = || Instant::now() + Duration::from_micros(200);
            // 4c fix round 1 item 3: every clone has a distinct run, so the old
            // O(open) `run_release_if_drained` scan would examine N entries on
            // each seal. The O(1) `open_by_run` path probes exactly one entry
            // per sealed run. Reset, then the first pump seals one clone.
            test_run_release_scans_reset();
            // First pump: only the head is stepped, so the dirty pass visits 1.
            let _ = test_pump_tail_take();
            let _ = view_pump(owner, window(), PumpSource::Tick);
            let (lookups, _tail) = test_pump_tail_take().expect("tail hook");
            assert_eq!(lookups, 1, "only the head is visited (never O(open))");
            assert_eq!(
                test_run_release_scans(),
                1,
                "the release check inspected one registry entry per sealed run"
            );
            assert_eq!(
                open_count_for(owner),
                n - 1,
                "the single-root head drained and sealed"
            );
            // Touch three non-head clones (one write each). Each is complete
            // after its touch, so this pump must seal all three plus the head.
            for ht in &tables[2..5] {
                super::touch(*ht, 0, 0);
            }
            let _ = test_pump_tail_take();
            let _ = view_pump(owner, window(), PumpSource::Tick);
            let (lookups, _tail) = test_pump_tail_take().expect("tail hook");
            assert_eq!(lookups, 1 + 3, "head + three touched clones");
            assert_eq!(
                test_run_release_scans(),
                1 + 4,
                "one inspected entry per sealed run, never a by_table scan"
            );
            assert_eq!(
                open_count_for(owner),
                n - 1 - 4,
                "head + three touched clones sealed (D1/D2/D3)"
            );
            // Adopt two clones in REVERSE attach order (6 then 5). The pinned
            // set is keyed `(seq, key)`, so it must still iterate in attach
            // order (5 then 6), and the first reclaim step must go to 5.
            assert!(super::adopt(tables[6]), "adopt 6 first");
            assert!(super::adopt(tables[5]), "adopt 5 second");
            let order: Vec<usize> =
                super::with_registry(|reg| reg.pinned.iter().map(|&(_, k)| k).collect());
            assert_eq!(
                order,
                vec![tables[5] as usize, tables[6] as usize],
                "pinned order is attach order, not adopt order"
            );
            // Expired deadline: exactly one reclaim step (M-a), for the FIRST
            // pinned clone in attach order (5). Its dirty-pass flush leaves a
            // queued item; 6 is not stepped and stays empty. The tail makes 2
            // pinned lookups (the second is skipped after the deadline) plus 1
            // dirty lookup (the first pinned clone, marked before its step).
            let steps0 = test_reclaim_steps();
            let _ = test_pump_tail_take();
            let _ = view_pump(owner, Instant::now(), PumpSource::Tick);
            let (lookups, _tail) = test_pump_tail_take().expect("tail hook");
            assert_eq!(
                test_reclaim_steps() - steps0,
                1,
                "exactly one reclaim step for the first pinned clone"
            );
            assert!(
                test_inbox_queued(tables[5]) > 0,
                "the attach-first pinned clone (5) was stepped"
            );
            assert_eq!(
                test_inbox_queued(tables[6]),
                0,
                "the second pinned clone (6) was not stepped after the deadline"
            );
            assert_eq!(lookups, 2 + 1, "2 pinned lookups + 1 dirty (first pin)");
            // Ample budget: both pinned clones are stepped to completion, so
            // each now has a flushed item. Native only: under Miri the main
            // host-time budget pump already completes/seals them.
            #[cfg(not(miri))]
            {
                let steps0 = test_reclaim_steps();
                let _ = view_pump(
                    owner,
                    Instant::now() + Duration::from_millis(50),
                    PumpSource::Tick,
                );
                assert!(
                    test_reclaim_steps() - steps0 >= 2,
                    "both pinned clones stepped with ample budget"
                );
            }
            // They may complete and seal during the ample pump; the expired
            // pass above already proved which clone the first step went to.
            abort_all();
            // Tables 5 and 6 were adopted: the clone owns them, so `abort_all`
            // hands their remainder to bio. Releasing them here would double
            // free.
            for (i, ht) in tables.into_iter().enumerate() {
                if i != 5 && i != 6 {
                    hashtable_release(ht);
                }
            }
        }
    }

    /// 4c fix round 1 item 15: empty attach (D3 site 0). A non-empty head plus
    /// an empty non-head clone. The empty clone is complete at attach, so the
    /// site-0 mark must put it in the dirty pass; one expired-deadline pump
    /// seals it while the head is only stepped and stays open. Dropping the
    /// attach mark (`empty_attach = false`) leaves the empty clone open, so the
    /// RED fails.
    #[test]
    fn red_empty_attach_is_sealed_by_expired_pump() {
        unsafe {
            let owner = new_owner();
            let ty = shared_h_type();
            // Non-empty multi-root head: one expired pump steps it but cannot
            // complete it, so it masks nothing.
            let head = small_h_table(ty, 6);
            let _ih = attach_ht_owner(head, false, owner);
            // Empty non-head clone: `remaining == 0`, all blocks None.
            let empty = hashtable_create(ty);
            let _ie = attach_ht_owner(empty, false, owner);
            assert_eq!(open_count_for(owner), 2, "head + empty clone open");
            assert!(
                test_reclaim_state(empty).is_some(),
                "precondition: the empty clone is open"
            );
            let _ = test_pump_tail_take();
            view_pump(owner, Instant::now(), PumpSource::Tick);
            let (lookups, _tail) = test_pump_tail_take().expect("tail hook");
            // Step 4 visits the head (marked by the head pass) and the empty
            // clone (site-0 mark).
            assert!(
                lookups >= 2,
                "the dirty pass visits the head and the empty clone (got {lookups})"
            );
            let empty_state = test_reclaim_state(empty);
            assert!(
                test_reclaim_state(head).is_some(),
                "the non-empty head is only stepped, still open"
            );
            assert_eq!(
                open_count_for(owner),
                1,
                "the expired pump seals the empty attach (site 0)"
            );
            assert!(
                empty_state.is_none(),
                "the empty clone left the registry (sealed), not merely marked"
            );
            abort_all();
            hashtable_release(head);
            hashtable_release(empty);
        }
    }

    /// 4c fix3 F4: the median pump tail and the median time inside
    /// `run_release_if_drained` for `n` single-root clones over 200 pumps.
    /// Each pump with an open head seals exactly one clone and runs the release
    /// check once; only those samples count (an empty registry has no tail).
    #[cfg(not(miri))]
    unsafe fn tail_medians_for(ty: *mut HashtableType, n: usize) -> (Duration, Duration) {
        let owner = new_owner();
        let mut tables: Vec<*mut Hashtable> = Vec::with_capacity(n);
        for _ in 0..n {
            // SAFETY: fresh test table of the shared static type; the clone is
            // attached in this owner and aborted/released before the test ends.
            let ht = unsafe { single_root_h_table(ty) };
            let _ib = unsafe { attach_ht_owner(ht, false, owner) };
            tables.push(ht);
        }
        let mut tails: Vec<Duration> = Vec::with_capacity(200);
        let mut releases: Vec<Duration> = Vec::with_capacity(200);
        for _ in 0..200 {
            let _ = test_pump_tail_take();
            test_release_ns_reset();
            let scans0 = test_run_release_scans();
            // SAFETY: no keyspace write handle is live; `owner` identifies the
            // store whose clones this pump advances (the test is serial).
            let _ = unsafe {
                view_pump(
                    owner,
                    Instant::now() + Duration::from_micros(500),
                    PumpSource::Tick,
                )
            };
            if test_run_release_scans() == scans0 {
                continue;
            }
            if let Some((_, tail)) = test_pump_tail_take() {
                tails.push(tail);
            }
            releases.push(Duration::from_nanos(test_release_ns()));
        }
        abort_all();
        for ht in tables {
            // SAFETY: the clone attached to `ht` was aborted just above and
            // was never adopted, so the test still owns the table.
            unsafe { hashtable_release(ht) };
        }
        tails.sort();
        releases.sort();
        (tails[tails.len() / 2], releases[releases.len() / 2])
    }

    /// 4c-A release acceptance (reported, not a RED): the tail stays in the
    /// tens of µs with 16 000 open clones. Laptop timing, so `#[ignore]`.
    ///
    /// 4c fix3 F4: `run_release_if_drained` must be O(1), not O(open). The
    /// whole pump tail legitimately carries the O(open) prefix memmove in
    /// `remove_from_open` (≤ 128 KB at 16k clones), so the assertion times the
    /// release check itself: its median at N = 16 000 is within 3x of the
    /// median at N = 16. A restored `by_table.values().any(..)` scan in the
    /// shared branch (the M2 mutation) scans 16 000 entries per seal and blows
    /// the ratio, while the O(1) `open_by_run` lookup does not.
    #[test]
    #[cfg(not(miri))]
    #[cfg_attr(debug_assertions, ignore = "release acceptance, reported")]
    fn pump_tail_release_acceptance() {
        unsafe {
            let ty = shared_h_type();
            let (small_tail, small_release) = tail_medians_for(ty, 16);
            let (large_tail, large_release) = tail_medians_for(ty, 16_000);
            eprintln!(
                "pump_tail release acceptance: tail N=16 {small_tail:?}, N=16000 {large_tail:?}; \
                 release check N=16 {small_release:?}, N=16000 {large_release:?}, ratio {:.2}",
                large_release.as_secs_f64() / small_release.as_secs_f64()
            );
            assert!(
                large_tail <= small_tail.saturating_mul(3),
                "the pump tail is O(open): median N=16000 {large_tail:?} exceeds 3x \
                 N=16 {small_tail:?}"
            );
            assert!(
                large_release <= small_release.saturating_mul(3),
                "the release check is O(open): median N=16000 {large_release:?} exceeds 3x \
                 N=16 {small_release:?}"
            );
        }
    }

    /// 4c fix round 1 item 3: the one-run variant (production shape: one run
    /// per save). `run_release_if_drained`'s `open_by_run` lookup finds the run
    /// live on every seal but the last. Reported, not a RED.
    #[test]
    #[cfg(not(miri))]
    #[cfg_attr(debug_assertions, ignore = "release acceptance, reported")]
    fn pump_tail_release_acceptance_one_run() {
        unsafe {
            let owner = new_owner();
            let run = new_run();
            let n = 16_000usize;
            let ty = shared_h_type();
            let mut tables: Vec<*mut Hashtable> = Vec::with_capacity(n);
            for _ in 0..n {
                let ht = single_root_h_table(ty);
                let hd = head(hashtable_size(ht), false);
                let _ib = attach_in(ht, &run, owner, hd);
                tables.push(ht);
            }
            let mut tails: Vec<Duration> = Vec::with_capacity(200);
            for _ in 0..200 {
                let _ = test_pump_tail_take();
                let _ = view_pump(
                    owner,
                    Instant::now() + Duration::from_micros(500),
                    PumpSource::Tick,
                );
                if let Some((_, tail)) = test_pump_tail_take() {
                    tails.push(tail);
                }
            }
            tails.sort();
            let med = tails[tails.len() / 2];
            let p90 = tails[tails.len() * 9 / 10];
            let max = *tails.last().expect("samples");
            eprintln!(
                "pump_tail one-run acceptance: median {med:?}, p90 {p90:?}, max {max:?} over {} pumps",
                tails.len()
            );
            abort_all();
            for ht in tables {
                hashtable_release(ht);
            }
        }
    }

    /// 4c fix round 1 item 3: the touch variant (report-only). Each pump
    /// touches a NON-head clone, so the seal batch exercises
    /// `remove_from_open`'s `retain` fallback rather than the prefix drain.
    #[test]
    #[cfg(not(miri))]
    #[cfg_attr(debug_assertions, ignore = "release acceptance, reported")]
    fn pump_tail_release_acceptance_touch() {
        unsafe {
            let owner = new_owner();
            let n = 16_000usize;
            let ty = shared_h_type();
            let mut tables: Vec<*mut Hashtable> = Vec::with_capacity(n);
            for _ in 0..n {
                let ht = single_root_h_table(ty);
                let _ib = attach_ht_owner(ht, false, owner);
                tables.push(ht);
            }
            let mut tails: Vec<Duration> = Vec::with_capacity(200);
            for i in 0..200 {
                // The head is tables[i]; touch a non-head (tables[i+1]).
                if let Some(ht) = tables.get(i + 1) {
                    super::touch(*ht, 0, 0);
                }
                let _ = test_pump_tail_take();
                let _ = view_pump(
                    owner,
                    Instant::now() + Duration::from_micros(500),
                    PumpSource::Tick,
                );
                if let Some((_, tail)) = test_pump_tail_take() {
                    tails.push(tail);
                }
            }
            tails.sort();
            let med = tails[tails.len() / 2];
            let p90 = tails[tails.len() * 9 / 10];
            let max = *tails.last().expect("samples");
            eprintln!(
                "pump_tail touch acceptance: median {med:?}, p90 {p90:?}, max {max:?} over {} pumps",
                tails.len()
            );
            abort_all();
            for ht in tables {
                hashtable_release(ht);
            }
        }
    }

    /// 4c-A O1 RED `cap_bound_pump_uses_full_budget`: a clone with far more
    /// work than the half budget means pass 1 ends `Deadline` and pass 2 runs
    /// the head again to the full deadline. Mutation (i) delete pass 2 makes
    /// `test_head_remainder_steps() == 0`. The 100k u64 entries are 800 KB, so
    /// CLONE_AHEAD cannot bind in one 500 µs pump.
    #[test]
    fn cap_bound_pump_uses_full_budget() {
        unsafe {
            let mut ty = u64_type();
            let ht = hashtable_create(&raw mut ty);
            // Miri scales both the dataset and the budget: 100k adds and a
            // 500 µs host budget are both far outside the interpreter's reach.
            let n: u64 = if cfg!(miri) { 20_000 } else { 100_000 };
            let budget = if cfg!(miri) {
                Duration::from_millis(2_000)
            } else {
                Duration::from_micros(500)
            };
            for v in 0..n {
                assert!(super::super::hashtable_add(ht, mk(v)));
            }
            let _ib = attach_ht(ht, false);
            test_head_remainder_steps_reset();
            let t0 = Instant::now();
            let elapsed = pump(t0 + budget);
            assert_eq!(open_count(), 1, "the clone cannot drain in one pump");
            assert!(
                test_head_remainder_steps() >= 1,
                "pass 2 (the head remainder) copies at least once"
            );
            #[cfg(not(miri))]
            assert!(
                elapsed >= Duration::from_micros(400),
                "the pump uses ~the full 500 µs budget, got {elapsed:?}"
            );
            #[cfg(miri)]
            let _ = elapsed;
            abort_all();
            hashtable_release(ht);
        }
    }

    /// 4c-A O1 RED `head_remainder_respects_clone_ahead`: pass 1 ends
    /// `Deadline` just below the gate and pass 2 reaches `Gated`. The gate is
    /// counted once per call (FQ-5), and at least one remainder step runs.
    ///
    /// Mutations that must FAIL: pass 2 ignores the gate (many remainder steps,
    /// no `Gated`); both passes counted (ahead_gated == 2).
    #[test]
    fn head_remainder_respects_clone_ahead() {
        unsafe {
            let mut ty = h_type();
            let ht = hashtable_create(&raw mut ty);
            // FORBID keeps the table at 4 buckets so every field placed below
            // stays in root 0; the guard restores Allow before the attach.
            {
                struct Guard;
                impl Drop for Guard {
                    fn drop(&mut self) {
                        hashtable_set_resize_policy(ResizePolicy::Allow);
                    }
                }
                hashtable_set_resize_policy(ResizePolicy::Forbid);
                let _pg = Guard;
                assert!(hashtable_expand(ht, 16), "presize");
                settle_rehash_h(ht);
                let n = table_n(ht);
                assert!(n >= 2, "more than one root, so the clone stays open");
                // Build a > 1 MiB chain in root 0. Miri uses 8 KiB entries so
                // the gate fills in ~64 steps instead of ~1700 one-pump steps.
                let (value_len, placed_target): (usize, usize) = if cfg!(miri) {
                    (8 * 1024, 700)
                } else {
                    (512, 8000)
                };
                let value = vec![b'v'; value_len];
                let mut i = 0u32;
                let mut placed = 0usize;
                while placed < placed_target {
                    let f = format!("g-{i:06}");
                    let k = tmp_key(f.as_bytes());
                    if (h_hash(k.0 as *mut c_void) as usize) & (n - 1) == 0 {
                        raw_h_set(ht, f.as_bytes(), &value);
                        placed += 1;
                    }
                    i += 1;
                }
            }
            let inbox = attach_ht(ht, false);
            // Fill to two steps below the gate with one expired-deadline step
            // per pump (each step is exactly one PARTIAL_STEP_MAX window).
            let target = super::CLONE_AHEAD - 3 * super::PARTIAL_STEP_MAX;
            for _ in 0..10_000 {
                if inbox.queued_bytes() >= target {
                    break;
                }
                let _ = pump(Instant::now());
            }
            assert!(
                inbox.queued_bytes() < super::CLONE_AHEAD,
                "the inbox starts below the gate"
            );
            assert_eq!(open_count(), 1, "the clone stays open");
            // One pump with a 20 ms budget and a 12 ms forced first step: pass
            // 1 (10 ms) ends Deadline after that first step, leaving time for
            // pass 2, which copies a few steps and then hits the gate. The long
            // durations absorb host preemption of the CPU spin.
            struct SpinGuard;
            impl Drop for SpinGuard {
                fn drop(&mut self) {
                    super::set_copy_step_spin_us(0);
                }
            }
            // Miri's interpreter makes a step take ~100 ms of wall time, so use
            // a multi-second spin/budget there: the spin must pass the 3 s half
            // budget but finish before the 6 s deadline.
            let (spin_us, budget_ms): (u64, u64) = if cfg!(miri) {
                (3_000_000, 6_000)
            } else {
                (12_000, 20)
            };
            super::set_copy_step_spin_us(spin_us);
            let _sg = SpinGuard;
            let before = test_head_remainder_steps();
            let gated0 = snapshot_metrics().pump_ahead_gated;
            let t0 = Instant::now();
            let _ = pump(t0 + Duration::from_millis(budget_ms));
            let elapsed = t0.elapsed();
            let remainder_steps = test_head_remainder_steps() - before;
            assert!(
                remainder_steps >= 1,
                "pass 2 runs at least one remainder step (got {remainder_steps})"
            );
            assert!(
                remainder_steps <= 10,
                "pass 2 reaches the gate quickly (got {remainder_steps} steps)"
            );
            assert_eq!(
                snapshot_metrics().pump_ahead_gated - gated0,
                1,
                "the gate is counted exactly once per call (FQ-5)"
            );
            assert!(
                inbox.queued_bytes() < super::CLONE_AHEAD + super::STEP_BYTES_BOUND,
                "the inbox stops at the gate plus one step's bytes (got {})",
                inbox.queued_bytes()
            );
            assert!(
                elapsed < Duration::from_millis(if cfg!(miri) { 15_000 } else { 60 }),
                "the pump ends near its deadline, not after a long run (got {elapsed:?})"
            );
            abort_all();
            hashtable_release(ht);
        }
    }

    /// 4c-A O1 RED `reclaim_keeps_first_step_with_pinned`: the pinned pass runs
    /// before the head remainder, so the pinned clones get real reclaim work
    /// even when the head still has work. Mutation: put pass 2 before the
    /// pinned pass; pass 2 then runs to the deadline and only the first pinned
    /// clone's single step happens (reclaim time collapses).
    #[test]
    fn reclaim_keeps_first_step_with_pinned() {
        unsafe {
            let owner = new_owner();
            let mut ty = u64_type();
            let head_ht = hashtable_create(&raw mut ty);
            // Miri builds far fewer entries: 100k hashtable_add calls through
            // the interpreter dominate the shard budget.
            let head_n: u64 = if cfg!(miri) { 2_000 } else { 100_000 };
            for v in 0..head_n {
                assert!(super::super::hashtable_add(head_ht, mk(v)));
            }
            let _ih = attach_ht_owner(head_ht, false, owner);
            let mut hty = h_type();
            // Real work for the reclaim walk, not a 6-entry table: the pass
            // must consume a real share of the 2 ms budget.
            let pin_n = if cfg!(miri) { 6 } else { 20_000 };
            let pin_a = small_h_table(&raw mut hty, pin_n);
            let pin_b = small_h_table(&raw mut hty, pin_n);
            let _ia = attach_ht_owner(pin_a, false, owner);
            hashtable_release(pin_a);
            let _ib = attach_ht_owner(pin_b, false, owner);
            hashtable_release(pin_b);
            test_reclaim_steps_reset();
            let _ = test_reclaim_ns_take();
            // Miri's interpreter is far too slow for a 2 ms budget to hold two
            // reclaim steps; use a host-time budget large enough there.
            let budget = if cfg!(miri) {
                Duration::from_millis(300)
            } else {
                Duration::from_millis(2)
            };
            let _ = view_pump(owner, Instant::now() + budget, PumpSource::Tick);
            // Observe, then tear down, then assert (L5): a failing RED must
            // leave through abort_all, not panic with pinned clones open.
            let reclaim_ns = test_reclaim_ns_take();
            let steps = test_reclaim_steps();
            let head_open = test_remaining(head_ht).is_some();
            abort_all();
            if head_open {
                hashtable_release(head_ht);
            }
            assert!(
                steps >= 2,
                "the pinned reclaim pass runs before the head remainder, got {steps} steps"
            );
            // L3 drain rate: the pinned pass must keep at least 0.4x the
            // budget. A pass 2 placed before it consumes the budget and the
            // reclaim pass collapses to one step.
            #[cfg(not(miri))]
            assert!(
                reclaim_ns >= (budget.as_nanos() as u64) * 2 / 5,
                "pinned reclaim time {reclaim_ns} ns < 0.4 x {budget:?}"
            );
            #[cfg(miri)]
            let _ = reclaim_ns;
        }
    }

    /// L1/L5: a **partly** reclaimed pinned clone of the correct owner, then
    /// `abort_all`, frees the already-drained roots exactly once (no
    /// double-free). The old version pumped a 200 ms budget, which drained and
    /// sealed A inside the pump, so the abort never saw a partially reclaimed
    /// clone and `assert_ne!(.., Some((0, 0)))` passed on `None` (vacuous).
    /// Now the pump takes exactly one root step with an expired deadline and
    /// the clone is asserted still open and partial before the abort.
    ///
    /// L2: a static `HashtableType`. A stack-allocated type that dies before
    /// the TLS `Registry::drop` releases these adopted tables through it was the
    /// debug SIGSEGV seen in the first 3-i RED; there is no production bug, and
    /// a static type in tests that adopt removes it (and stays leak-free under
    /// Miri, unlike `Box::leak`).
    #[test]
    fn reclaim_owner_then_abort_frees_once() {
        unsafe {
            let owner_a = new_owner();
            let owner_b = new_owner();
            let ty = shared_h_type();
            let ht_a = small_h_table(ty, 6);
            let ht_b = small_h_table(ty, 6);
            let _ia = attach_ht_owner(ht_a, false, owner_a);
            hashtable_release(ht_a);
            let _ib = attach_ht_owner(ht_b, false, owner_b);
            hashtable_release(ht_b);
            assert_eq!(
                test_reclaim_state(ht_a).and_then(|s| s.1),
                Some((0, 0)),
                "precondition: A is pinned and not reclaimed"
            );
            assert_eq!(
                test_reclaim_state(ht_b).and_then(|s| s.1),
                Some((0, 0)),
                "precondition: B is pinned and not reclaimed"
            );
            // Capture A's root 0 through the production copy step (as the
            // writer would have) so the one reclaim step below DRAINS it and
            // advances the cursor past (0, 0); a fresh clone's first step is a
            // copy and leaves the cursor at (0, 0).
            copy_step_marked(ht_a, Instant::now());
            test_reclaim_steps_reset();
            view_pump(owner_a, Instant::now(), PumpSource::Tick);
            let steps = test_reclaim_steps();
            // Observe everything before the abort, then assert (a guard-removed
            // run must still tear down through the normal abort path).
            let state_a = test_reclaim_state(ht_a);
            let state_b = test_reclaim_state(ht_b);
            abort_all();
            assert_eq!(
                steps, 1,
                "the expired-deadline pump takes exactly one reclaim step"
            );
            let (pinned_a, reclaim_a) = state_a.expect("A's clone is still open");
            assert!(pinned_a, "A's clone is pinned");
            let r = reclaim_a.expect("A's reclaim cursor is set after one step");
            assert_ne!(r, (0, 0), "A's own pump advanced its reclaim cursor");
            assert!(
                r.0 < 2,
                "A's reclaim is partial, not complete (cursor {r:?})"
            );
            let (pinned_b, reclaim_b) = state_b.expect("B's clone is still open");
            assert!(pinned_b, "B's clone is pinned");
            assert_eq!(reclaim_b, Some((0, 0)), "B was not touched");
            assert_eq!(open_count(), 0, "abort_all closes every remaining clone");
            // No manual release: both tables were adopted, so abort owns them.
        }
    }

    /// `reclaim_frees_uncaptured`: every 0-bit attach slot is copied before
    /// it is drained. Guard: the `copy_now` branch in `reclaim_step`.
    #[test]
    fn red_reclaim_frees_uncaptured() {
        unsafe {
            let mut ty = h_type();
            let (ht, inbox, mut frozen) = adopt_now(&raw mut ty);
            let state = test_reclaim_state(ht).expect("clone open");
            assert!(state.0, "release adopted the table");
            assert_eq!(state.1, Some((0, 0)), "reclaim starts at root 0");
            let mut got = pump_until_drained_collect(&[&inbox]).remove(0);
            got.sort();
            frozen.sort();
            assert_eq!(got, frozen, "reclaim emits the whole pre-image");
            assert!(inbox.is_sealed());
            assert_eq!(inbox.run_bytes(), 0);
        }
    }

    /// `reclaim_without_counters`: the drain debits `used` and
    /// `child_buckets`. Guard: those debits in `BucketMut::drain`.
    #[test]
    fn red_reclaim_without_counters() {
        unsafe {
            let _cap = BioCapture::install();
            let mut ty = h_type();
            let ht = chain_ht(&raw mut ty, 24);
            let _inbox = attach_ht(ht, false);
            assert!(
                hashtable_chained_buckets(ht, 0) + hashtable_chained_buckets(ht, 1) > 0,
                "precondition: the constant hash built a child chain"
            );
            hashtable_release(ht);
            pump_until_drained();
            // The table job is captured, so the drained table is still live.
            assert_eq!(hashtable_size(ht), 0, "drain debits every entry");
            assert_eq!(
                hashtable_chained_buckets(ht, 0) + hashtable_chained_buckets(ht, 1),
                0,
                "drain frees and debits every child bucket"
            );
            run_bio_jobs();
        }
    }

    /// `adopt_skips_iter_invalidation`: adopt detaches live safe iterators.
    /// Guard: the `invalidate_all_safe_iterators` call in `adopt`.
    #[test]
    fn red_adopt_skips_iter_invalidation() {
        unsafe {
            let mut ty = h_type();
            let ht = hashtable_create(&raw mut ty);
            let mut tm = TableMut::__mint(ht);
            for i in 0..10u32 {
                h_set(&mut tm, format!("i{i:02}").as_bytes(), b"v", EXPIRY_NONE);
            }
            let _inbox = attach_ht(ht, false);
            let mut it = HashtableIterator::zeroed();
            let it_p = &mut it as *mut HashtableIterator;
            hashtable_init_iterator(it_p, ht, HASHTABLE_ITER_SAFE);
            let mut e: *const c_void = std::ptr::null();
            assert!(hashtable_next(it_p, Some(&mut e)));
            hashtable_release(ht);
            let detached = it.inner.hashtable.is_null();
            // Safe either way: the table is still live (adopted, not drained).
            hashtable_cleanup_iterator(it_p);
            pump_until_drained();
            assert!(detached, "adopt must invalidate a live safe iterator");
        }
    }

    /// `pinned_partial_one_item`: a completed partial is pushed whole (R1
    /// shape), not merged into `pending`. Guard: the push in
    /// `advance_partial`.
    #[test]
    fn red_pinned_partial_one_item() {
        unsafe {
            let _cap = BioCapture::install();
            let mut ty = h_type();
            let ht = hashtable_create(&raw mut ty);
            // Establish one root, then a small before the huge in that root so
            // a merge into `pending` yields one item with n == 2.
            raw_h_set(ht, b"dummy", b"d");
            let small = field_for_root(ht, 0, "small");
            let huge = field_for_root(ht, 0, "huge");
            raw_h_set(ht, &small, b"s");
            raw_h_set(ht, &huge, &bigval(0x5A, 512 * 1024));
            let inbox = attach_ht(ht, false);
            hashtable_release(ht);
            pump_until_drained();
            let items = test_inbox_items(&inbox);
            assert!(
                items
                    .iter()
                    .any(|(len, n, _)| *n == 1 && *len >= 512 * 1024),
                "the completed partial is one whole item, not merged into pending: {items:?}"
            );
            run_bio_jobs();
            // Pop the emitted items so their charges discharge.
            while inbox.pop().is_some() {}
            assert_eq!(inbox.run_bytes(), 0);
        }
    }

    /// `pin_reaches_zero`: the pin shrinks per freed entry and 64 B per child,
    /// and the remainder is discharged by the table handoff.
    /// Guard: the pin shrink in `queue_entries` / `reclaim_drain_root`.
    ///
    /// L4: the final `run_bytes() == 0` is a corollary — the `Charge` drops
    /// with the final table release anyway, so it also passes with the shrink
    /// removed. The REAL guard for this RED is the preceding
    /// `remaining == hashtable_mem_usage(ht)` assertion: removing `pin.shrink`
    /// leaves `remaining` equal to the full seeded pin and fails there.
    #[test]
    fn red_pin_reaches_zero() {
        unsafe {
            let _cap = BioCapture::install();
            let mut ty = h_type();
            let ht = chain_ht(&raw mut ty, 24);
            let inbox = attach_ht(ht, false);
            hashtable_release(ht);
            let initial = test_pin_bytes(ht).expect("pin seeded at adopt");
            assert!(initial > 0);
            pump_until_drained();
            let jobs = take_bio_jobs();
            let remaining = table_job_charge(&jobs).expect("pinned remainder handed to bio");
            // After the walk: both root blocks + header/metadata remain (the
            // drained children/entries are gone).
            assert_eq!(
                remaining,
                hashtable_mem_usage(ht),
                "pin shrinks by exactly the freed entries and 64 B per child"
            );
            assert!(remaining < initial, "the pin actually shrank");
            while inbox.pop().is_some() {}
            run_jobs(jobs);
            assert_eq!(inbox.run_bytes(), 0, "pin reaches exactly 0");
        }
    }

    /// FU-1C-RUNBYTES (A6): `attach_in` binds the run's own `bytes` and `pin`
    /// counters. Attach alone does not pin; each marked release adopts and
    /// seeds a pin charge that is a subset of `bytes`. This test attaches
    /// **two** tables into one `Run` (so `bytes` covers both) and pins both,
    /// then checks the non-trivial `unwritten = bytes - pin` relationship
    /// (strictly less than `bytes` while a pin exists). After the reclaim
    /// walks, the queued items and the table handoffs discharge, and both
    /// counters reach 0.
    ///
    /// ADR-0010 (c) 4b: `snapshot_clone_bytes_peak` and
    /// `snapshot_clone_pin_bytes_peak` are updated by `Charge::new` and
    /// `Charge::new_pin`. Guard-removed, both stay 0.
    #[test]
    fn snapshot_metrics_record_clone_and_pin_peaks() {
        unsafe {
            let _cap = BioCapture::install();
            reset_snapshot_metrics();
            let mut ty = h_type();
            let ht = hashtable_create(&raw mut ty);
            let mut tm = TableMut::__mint(ht);
            for i in 0..12u32 {
                h_set(
                    &mut tm,
                    format!("f{i:02}").as_bytes(),
                    b"value",
                    EXPIRY_NONE,
                );
            }
            // A Run-attached clone has the pin counter that `new_pin` records.
            let run = new_run();
            let inbox = attach_in(ht, &run, LEGACY_OWNER, head(12, false));
            // Marked release adopts: the pin charge is minted here.
            hashtable_release(ht);
            let m = snapshot_metrics();
            assert!(
                m.clone_pin_bytes_peak > 0,
                "adopt seeds the pin charge, so the pin peak must be set"
            );
            assert!(
                m.clone_bytes_peak >= m.clone_pin_bytes_peak,
                "the pin is part of the charged clone bytes"
            );
            // The adopted clone owns the table; its reclaim/seal hands the
            // entries and the table remainder to bio. Drain the writer side and
            // run the captured jobs so the test frees everything it created.
            pump_until_drained();
            let jobs = take_bio_jobs();
            while inbox.pop().is_some() {}
            run_jobs(jobs);
            assert_eq!(inbox.run_bytes(), 0, "the pin charge is discharged");
        }
    }

    /// ADR-0010 (c) 4e-2i G4: the attach burst records the attached value bytes
    /// and the bucket total (both live tables of a rehashing table). Guard-
    /// removed, both stay 0.
    #[test]
    fn snapshot_attach_totals_record_bytes_and_buckets() {
        unsafe {
            reset_snapshot_metrics();
            let mut ty = h_type();
            let ht = hashtable_create(&raw mut ty);
            let mut tm = TableMut::__mint(ht);
            for i in 0..64u32 {
                h_set(
                    &mut tm,
                    format!("f{i:03}").as_bytes(),
                    &[b'v'; 96],
                    EXPIRY_NONE,
                );
            }
            // Force a live rehash so the attach counts both tables in full.
            test_pause_rehash(ht);
            hashtable_expand(ht, 1024);
            assert!(is_rehashing(ht), "the table must be rehashing at attach");
            let expected_bytes = h_alloc_bytes(ht);
            let expected_buckets = (hashtable_mem_usage(ht) - std::mem::size_of::<Hashtable>())
                / super::super::HASHTABLE_BUCKET_SIZE;
            let inbox = attach_ht(ht, false);
            assert_eq!(
                attached_bytes_total(),
                expected_bytes,
                "the attach accounts the table's alloc bytes"
            );
            assert_eq!(
                attached_buckets_total(),
                expected_buckets,
                "both tables of a rehashing table count"
            );
            assert_eq!(
                attached_entries_total(),
                64,
                "the attach records the table's live entry count once"
            );
            assert_eq!(attached_clone_count(), 1);
            pump_until_drained();
            while inbox.pop().is_some() {}
            test_resume_rehash(ht);
            hashtable_release(ht);
        }
    }

    /// ADR-0010 (c) 4e-2i G4: `snapshot_clones_touched` counts each clone once,
    /// on its first capture. Guard-removed, it stays 0.
    #[test]
    fn snapshot_clones_touched_counts_each_clone_once() {
        unsafe {
            reset_snapshot_metrics();
            let mut ty_a = h_type();
            let ht_a = hashtable_create(&raw mut ty_a);
            let mut tm_a = TableMut::__mint(ht_a);
            for i in 0..8u32 {
                h_set(&mut tm_a, format!("a{i}").as_bytes(), b"value", EXPIRY_NONE);
            }
            let mut ty_b = h_type();
            let ht_b = hashtable_create(&raw mut ty_b);
            let mut tm_b = TableMut::__mint(ht_b);
            for i in 0..8u32 {
                h_set(&mut tm_b, format!("b{i}").as_bytes(), b"value", EXPIRY_NONE);
            }
            let inbox_a = attach_ht(ht_a, false);
            let inbox_b = attach_ht(ht_b, false);
            assert_eq!(
                snapshot_metrics().clones_touched,
                0,
                "attaching captures nothing"
            );
            pump_until_drained();
            assert_eq!(
                snapshot_metrics().clones_touched,
                2,
                "both captured clones are counted"
            );
            // A further pump must not count them again.
            pump(Instant::now() + Duration::from_millis(5));
            assert_eq!(snapshot_metrics().clones_touched, 2);
            while inbox_a.pop().is_some() {}
            while inbox_b.pop().is_some() {}
            hashtable_release(ht_a);
            hashtable_release(ht_b);
        }
    }

    /// ADR-0010 (c) 4e-2i fix1b: the required G4 counter test (gate-spec
    /// v8.3 `cells.G4.counter_test`). The writer is stalled (the inbox is never
    /// drained) and one attached table of N entries is copied idly under
    /// CLONE_AHEAD, so the copy completes:
    ///
    /// - `snapshot_clone_entries_copied == N == snapshot_last_attached_entries`;
    /// - the sum of `Item::count()` over the popped items == N;
    /// - `snapshot_clone_bytes_peak > 0` and `<= snapshot_last_attached_bytes + l2`;
    /// - the test prints `sum(item.data().len()) / N`, the CI-measured copy
    ///   charge per entry, for the 8 B + 8 B and 8 B + 100 B shapes.
    ///
    /// REDs (fix1b): each counter mutated two ways, plus a mutant that captures
    /// every slot twice, each fails this test.
    #[test]
    fn snapshot_entry_counters_are_exact() {
        unsafe {
            const N: usize = 4096;
            for value_len in [8usize, 100] {
                reset_snapshot_metrics();
                let mut ty = h_type();
                let ht = hashtable_create(&raw mut ty);
                let mut tm = TableMut::__mint(ht);
                let value = vec![b'v'; value_len];
                for i in 0..N {
                    h_set(&mut tm, format!("{i:08}").as_bytes(), &value, EXPIRY_NONE);
                }
                // The head freezes the live size, so the attach reads exactly N.
                let inbox = attach_ht(ht, false);
                let attached = attached_bytes_total();
                let attached_entries = attached_entries_total();
                let buckets = attached_buckets_total();
                assert_eq!(
                    attached_entries, N,
                    "the attach records N live entries (8 B + {value_len} B)"
                );
                assert!(attached > 0, "the attach records the table's bytes");
                // Writer stalled: never pop until the idle copy has completed.
                for _ in 0..100_000 {
                    if open_count() == 0 {
                        break;
                    }
                    pump(Instant::now() + Duration::from_millis(10));
                }
                assert_eq!(
                    open_count(),
                    0,
                    "the idle copy completes under CLONE_AHEAD (8 B + {value_len} B)"
                );
                let m = snapshot_metrics();
                // The exact entries copied and the item-count invariant.
                let mut sum_items = 0u64;
                let mut sum_item_len = 0usize;
                while let Some(item) = inbox.pop() {
                    sum_items += u64::from(item.count());
                    sum_item_len += item.data().len();
                }
                let l2 =
                    2 * 1024 * 1024 + m.clones_touched as usize * 64 * 1024 + buckets.div_ceil(8);
                assert_eq!(
                    m.clone_entries_copied, N as u64,
                    "every attached entry is copied exactly once (8 B + {value_len} B)"
                );
                assert_eq!(
                    sum_items, N as u64,
                    "the popped items carry N entries (8 B + {value_len} B)"
                );
                assert!(
                    m.clone_bytes_peak > 0,
                    "the stalled full copy must charge the clone bytes (peak 0)"
                );
                assert!(
                    m.clone_bytes_peak <= attached + l2,
                    "peak {} exceeds attached {attached} + l2 {l2} (8 B + {value_len} B)",
                    m.clone_bytes_peak
                );
                println!(
                    "G4 counter_test: 8 B + {value_len} B, N={N}, attached={attached} bytes, \
                     copy charge per entry = {} bytes",
                    sum_item_len / N
                );
                hashtable_release(ht);
            }
        }
    }

    /// ADR-0010 (c) 4c-B B10: the G4 entry counter stays exact under the new
    /// item shapes (`cells.G4.entries_copied_pass`). A write-free save plus
    /// touches over a table mixing a touched huge entry (its own item), a
    /// ``pump small-entry partial'' chain (check-before opens a partial on a
    /// sub-64 KiB entry), a plain touched chain and a pump huge partial.
    /// `snapshot_clone_entries_copied == snapshot_last_attached_entries == N`.
    /// Mutation: the own item pushed with `n = 0`.
    #[test]
    fn clone_entries_copied_counts_own_items_and_small_partials() {
        unsafe {
            reset_snapshot_metrics();
            hashtable_set_resize_policy(ResizePolicy::Allow);
            let mut ty = h_type();
            let ht = hashtable_create(&raw mut ty);
            assert!(hashtable_expand(ht, 16), "explicit expand must start");
            hashtable_set_resize_policy(ResizePolicy::Avoid);
            settle_rehash_h(ht);
            assert!(!is_rehashing(ht));
            let n_roots = table_n(ht);
            assert!(n_roots >= 4);
            // Root 0: entries (< PARTIAL_MIN_LEN) → small-entry partials under
            // the check-before. 20 already cross the 64 KiB bound; 40 is the
            // native shape (Miri scales the root down).
            let small_root_n: usize = if cfg!(miri) { 20 } else { 40 };
            for i in 0..small_root_n {
                let f = field_for_root(ht, 0, &format!("small-part-{i:02}"));
                raw_h_set(ht, &f, &bigval((0x30 + i) as u8, 4 * 1024));
            }
            // Root 1: small, huge (touch-captured own item), small.
            let touch_a = field_for_root(ht, 1, "touch-a");
            let touch_h = field_for_root(ht, 1, "touch-h");
            let touch_b = field_for_root(ht, 1, "touch-b");
            raw_h_set(ht, &touch_a, b"ta");
            raw_h_set(ht, &touch_h, &bigval(0x41, 200 * 1024));
            raw_h_set(ht, &touch_b, b"tb");
            // Root 2: a plain touched chain of small entries.
            let plain: Vec<Vec<u8>> = (0..5)
                .map(|i| field_for_root(ht, 2, &format!("plain-{i:02}")))
                .collect();
            for f in &plain {
                raw_h_set(ht, f, b"p");
            }
            // Root 3: one huge entry copied by the pump as a partial.
            let pump_h = field_for_root(ht, 3, "pump-h");
            raw_h_set(ht, &pump_h, &bigval(0x43, 200 * 1024));
            let n = small_root_n + 3 + 5 + 1;
            let inbox = attach_ht(ht, false);
            assert_eq!(
                attached_entries_total(),
                n,
                "the attach records every live entry"
            );
            // Touch root 1 (small before the huge) and root 2: both captures
            // happen synchronously; the pump never revisits the captured slots.
            {
                let mut tm = TableMut::__mint(ht);
                h_set(&mut tm, &touch_a, b"ta-new", EXPIRY_NONE);
                h_set(&mut tm, &plain[0], b"p-new", EXPIRY_NONE);
            }
            pump_until_drained();
            assert_eq!(open_count(), 0, "the clone drains");
            let m = snapshot_metrics();
            assert_eq!(
                m.clone_entries_copied, n as u64,
                "every entry is copied exactly once across own items, small partials and plain chains"
            );
            assert_eq!(
                m.clone_entries_copied,
                attached_entries_total() as u64,
                "G4 entries_copied_pass: the copied count equals the attached count"
            );
            // Every popped item's entry count also sums to N.
            let mut sum_items = 0u64;
            while let Some(item) = inbox.pop() {
                sum_items += u64::from(item.count());
            }
            assert_eq!(sum_items, n as u64, "the popped items carry N entries");
            hashtable_set_resize_policy(ResizePolicy::Allow);
            hashtable_release(ht);
        }
    }

    /// ADR-0010 (c) 4b: a synchronous (L1) capture records its payload bytes,
    /// its duration, and a > 2 ms stall. Guard-removed, `l1_stalls`,
    /// `l1_stall_max_us` and `l1_capture_max_bytes` stay 0.
    #[test]
    fn snapshot_metrics_record_l1_capture_bytes_and_stalls() {
        unsafe {
            reset_snapshot_metrics();
            let mut ty = h_type();
            let ht = hashtable_create(&raw mut ty);
            let mut tm = TableMut::__mint(ht);
            for i in 0..4u32 {
                h_set(
                    &mut tm,
                    format!("f{i}").as_bytes(),
                    &[b'x'; 128],
                    EXPIRY_NONE,
                );
            }
            let _inbox = attach_ht(ht, false);
            // Force a 3 ms capture: the delay is inside `touch_slot`'s measured
            // region, so this is the same update site as a real slow capture.
            test_set_l1_stall_us(3_000);
            l1_command_begin();
            h_set(&mut tm, b"f0", b"new", EXPIRY_NONE);
            l1_command_end();
            test_set_l1_stall_us(0);
            let m = snapshot_metrics();
            assert!(m.l1_stalls >= 1, "a 3 ms capture is a stall");
            assert!(m.l1_stall_max_us >= 3_000, "the stall length is recorded");
            assert!(
                m.l1_capture_max_bytes > 0,
                "the command's captured payload is recorded"
            );
            pump_until_drained();
            hashtable_release(ht);
        }
    }

    /// ADR-0010 (c) 4b: `snapshot_pump_us`, `_pump_call_max_us`,
    /// `_copy_step_max_us` and `_pump_ahead_gated` are updated by the pump and
    /// the CLONE_AHEAD gate. Guard-removed, each stays 0.
    #[test]
    fn snapshot_metrics_record_pump_copy_and_ahead_gate() {
        unsafe {
            reset_snapshot_metrics();
            let mut ty = h_type();
            let ht = hashtable_create(&raw mut ty);
            let mut tm = TableMut::__mint(ht);
            for i in 0..64u32 {
                h_set(
                    &mut tm,
                    format!("f{i:03}").as_bytes(),
                    &[b'x'; 32 * 1024],
                    EXPIRY_NONE,
                );
            }
            let inbox = attach_ht(ht, false);
            // No writer drains the inbox: once queued+pending crosses
            // CLONE_AHEAD the next head pass must be gate-ended.
            for _ in 0..200 {
                pump(Instant::now() + Duration::from_millis(2));
                if snapshot_metrics().pump_ahead_gated > 0 || open_count() == 0 {
                    break;
                }
            }
            let m = snapshot_metrics();
            assert!(m.pump_total_ns > 0, "pump time is accumulated");
            assert!(m.pump_calls > 0, "pump calls are counted");
            assert!(m.pump_call_max_us > 0, "the pump call maximum is recorded");
            assert!(m.copy_step_max_us > 0, "the copy step maximum is recorded");
            assert!(
                m.pump_ahead_gated > 0,
                "a head pass ended at the CLONE_AHEAD gate"
            );
            pump_until_drained_collect(&[&inbox]);
            hashtable_release(ht);
        }
    }

    /// ADR-0010 (c) 4b fix1b: `snapshot_pump_calls`/`_pump_ahead_gated` count
    /// only event-loop-tick pumps made with an open clone; executor wait-loop
    /// pumps go to `snapshot_pump_wait_calls`. Guard-removed, the split is lost
    /// or a no-clone tick is miscounted.
    ///
    /// This is the view-level test (fix2 LOW renamed it so it no longer shares
    /// its name with the server-level test of the same counters).
    #[test]
    fn view_pump_calls_are_tick_only_and_wait_calls_separate() {
        unsafe {
            reset_snapshot_metrics();
            // A tick with nothing to pump is not a counted pump call.
            pump(Instant::now() + Duration::from_millis(2));
            assert_eq!(
                snapshot_metrics().pump_calls,
                0,
                "a tick pump with no open clone is not a counted pump call"
            );
            let mut ty = h_type();
            let ht = hashtable_create(&raw mut ty);
            let mut tm = TableMut::__mint(ht);
            for i in 0..16u32 {
                h_set(
                    &mut tm,
                    format!("f{i}").as_bytes(),
                    &[b'x'; 64],
                    EXPIRY_NONE,
                );
            }
            let inbox = attach_ht(ht, false);
            pump(Instant::now() + Duration::from_millis(2));
            let after_tick = snapshot_metrics();
            assert!(
                after_tick.pump_calls > 0,
                "a tick pump with an open clone counts"
            );
            assert_eq!(after_tick.pump_wait_calls, 0, "no wait pump yet");
            pump_wait(Instant::now() + Duration::from_millis(2));
            let after_wait = snapshot_metrics();
            assert_eq!(
                after_wait.pump_calls, after_tick.pump_calls,
                "a wait-loop pump is not a tick pump call"
            );
            assert!(
                after_wait.pump_wait_calls > 0,
                "the wait-loop pump is counted separately"
            );
            pump_until_drained_collect(&[&inbox]);
            hashtable_release(ht);
        }
    }

    /// ADR-0010 (c) 4c-B B5: `fold_unpreempted` ignores a call that was
    /// involuntarily switched out. Mutation: ignore `nivcsw`.
    #[test]
    fn fold_unpreempted_excludes_involuntary_calls() {
        assert_eq!(
            super::fold_unpreempted(0, 5000, 0),
            5000,
            "first clean call"
        );
        assert_eq!(
            super::fold_unpreempted(7000, 3000, 0),
            7000,
            "a smaller clean call keeps the running max"
        );
        assert_eq!(
            super::fold_unpreempted(7000, 9000, 1),
            7000,
            "an involuntarily-preempted call contributes nothing"
        );
    }

    /// Per-test guard: clear the global test delay so a panic cannot leak a
    /// 3 ms step into the next test in the same process.
    #[cfg(all(target_os = "linux", not(miri), target_pointer_width = "64"))]
    struct DelayGuard;
    #[cfg(all(target_os = "linux", not(miri), target_pointer_width = "64"))]
    impl Drop for DelayGuard {
        fn drop(&mut self) {
            super::set_copy_step_sleep_us(0);
        }
    }

    /// ADR-0010 (c) 4c-B B5 RED `copy_step_max_latch_records_the_max_setting_call`:
    /// the latch belongs to pump A (the forced 3 ms step), and a later pump B
    /// with normal small steps leaves it unchanged. Mutations: latch every
    /// call; never latch.
    #[cfg(all(target_os = "linux", not(miri), target_pointer_width = "64"))]
    #[test]
    fn copy_step_max_latch_records_the_max_setting_call() {
        unsafe {
            let _g = DelayGuard;
            reset_snapshot_metrics();
            let mut ty = u64_type();
            let ht = new_u64_ht(&raw mut ty);
            for v in 0..2000u64 {
                assert!(hashtable_add(ht, mk(v)));
            }
            let _inbox = attach_ht(ht, false);
            // Pump A: one expired-deadline copy step, forced to 3 ms.
            super::set_copy_step_sleep_us(3000);
            pump(Instant::now());
            let a = snapshot_metrics();
            assert!(
                a.copy_step_max_us >= 3000,
                "the forced step is the copy-step max (got {})",
                a.copy_step_max_us
            );
            assert!(
                a.copy_step_max_pump_wall_us >= 3000,
                "the latch records pump A's wall (got {})",
                a.copy_step_max_pump_wall_us
            );
            // Pump B: normal small steps must not overwrite the latch.
            super::set_copy_step_sleep_us(0);
            pump(Instant::now());
            pump(Instant::now());
            let b = snapshot_metrics();
            assert!(
                b.copy_step_max_pump_wall_us >= 3000,
                "the latch still belongs to pump A (got {})",
                b.copy_step_max_pump_wall_us
            );
            // 4c fix round 1 item 12: all four deltas must still be pump A's,
            // not just the wall value.
            assert_eq!(
                b.copy_step_max_pump_cpu_us, a.copy_step_max_pump_cpu_us,
                "pump B must not overwrite pump A's latched CPU delta"
            );
            assert_eq!(
                b.copy_step_max_pump_nvcsw, a.copy_step_max_pump_nvcsw,
                "pump B must not overwrite pump A's latched nvcsw delta"
            );
            assert_eq!(
                b.copy_step_max_pump_nivcsw, a.copy_step_max_pump_nivcsw,
                "pump B must not overwrite pump A's latched nivcsw delta"
            );
            abort_all();
            hashtable_release(ht);
        }
    }

    /// ADR-0010 (c) 4c-B B5 RED `copy_step_max_latch_spin_is_on_cpu`: a 3 ms
    /// busy spin stays on CPU, makes no voluntary or involuntary switch, and
    /// feeds the unpreempted maximum. Preempted attempts do not count. FQ-8
    /// allows 10 fresh attempts; this box shares its 4 cores with another
    /// worker (load > 4), so the bound is 50 and a genuinely clean spin is
    /// still required. Mutations: wall and cpu swapped; cpu read from
    /// `CLOCK_MONOTONIC`.
    #[cfg(all(target_os = "linux", not(miri), target_pointer_width = "64"))]
    #[test]
    fn copy_step_max_latch_spin_is_on_cpu() {
        unsafe {
            let _g = DelayGuard;
            // 4c fix round 1 item 12: named cap; the test prints the attempts.
            const SPIN_ATTEMPTS: usize = 50;
            let mut ty = u64_type();
            let ht = new_u64_ht(&raw mut ty);
            for v in 0..2000u64 {
                assert!(hashtable_add(ht, mk(v)));
            }
            let _inbox = attach_ht(ht, false);
            let mut latched = None;
            let mut used = 0usize;
            for attempt in 0..SPIN_ATTEMPTS {
                used = attempt + 1;
                reset_snapshot_metrics();
                super::set_copy_step_spin_us(3000);
                // Give the thread a fresh CFS slice before the 3 ms spin; the
                // voluntary switch is outside the pump's bracket.
                std::thread::sleep(Duration::from_millis(1));
                pump(Instant::now());
                let m = snapshot_metrics();
                if m.copy_step_max_us >= 3000 && m.copy_step_max_pump_nivcsw == 0 {
                    latched = Some(m);
                    break;
                }
            }
            eprintln!("spin latch: clean on attempt {used} of {SPIN_ATTEMPTS} (cap)");
            let m = latched.expect("50 fresh spin attempts must see nivcsw == 0");
            assert_eq!(
                m.copy_step_max_pump_nvcsw, 0,
                "the spin made no voluntary switch"
            );
            assert!(
                m.copy_step_max_pump_cpu_us.saturating_add(100)
                    >= m.copy_step_max_pump_wall_us.saturating_mul(9) / 10,
                "cpu {} vs wall {} (the spin is on CPU)",
                m.copy_step_max_pump_cpu_us,
                m.copy_step_max_pump_wall_us
            );
            assert!(
                m.copy_step_max_unpreempted_us >= 3000,
                "the clean spin feeds the unpreempted max (got {})",
                m.copy_step_max_unpreempted_us
            );
            abort_all();
            hashtable_release(ht);
        }
    }

    /// ADR-0010 (c) 4c-B B5 RED `copy_step_max_latch_sleep_is_voluntary`: a
    /// 3 ms sleep makes a voluntary switch and spends most of its wall off
    /// CPU. Mutation: `nvcsw` and `nivcsw` swapped.
    #[cfg(all(target_os = "linux", not(miri), target_pointer_width = "64"))]
    #[test]
    fn copy_step_max_latch_sleep_is_voluntary() {
        unsafe {
            let _g = DelayGuard;
            reset_snapshot_metrics();
            let mut ty = u64_type();
            let ht = new_u64_ht(&raw mut ty);
            for v in 0..2000u64 {
                assert!(hashtable_add(ht, mk(v)));
            }
            let _inbox = attach_ht(ht, false);
            super::set_copy_step_sleep_us(3000);
            pump(Instant::now());
            let m = snapshot_metrics();
            assert!(m.copy_step_max_us >= 3000, "the forced sleep set the max");
            assert!(
                m.copy_step_max_pump_nvcsw >= 1,
                "the sleep makes a voluntary switch (got {})",
                m.copy_step_max_pump_nvcsw
            );
            assert!(
                m.copy_step_max_pump_wall_us
                    .saturating_sub(m.copy_step_max_pump_cpu_us)
                    >= 2500,
                "wall {} minus cpu {} must be the sleep",
                m.copy_step_max_pump_wall_us,
                m.copy_step_max_pump_cpu_us
            );
            abort_all();
            hashtable_release(ht);
        }
    }

    /// ADR-0010 (c) 4c-B B5 RED `latch_fields_reset_with_run_counters`: every
    /// latch field is reset with the per-run counters. Mutation: omitted from
    /// the reset.
    #[test]
    fn latch_fields_reset_with_run_counters() {
        #[cfg(all(target_os = "linux", not(miri), target_pointer_width = "64"))]
        unsafe {
            let _g = DelayGuard;
            reset_snapshot_metrics();
            let mut ty = u64_type();
            let ht = new_u64_ht(&raw mut ty);
            for v in 0..1000u64 {
                assert!(hashtable_add(ht, mk(v)));
            }
            let _inbox = attach_ht(ht, false);
            super::set_copy_step_sleep_us(3000);
            pump(Instant::now());
            assert!(
                snapshot_metrics().copy_step_max_pump_wall_us > 0,
                "the latch is non-zero before the reset"
            );
            abort_all();
            hashtable_release(ht);
        }
        reset_snapshot_metrics();
        let m = snapshot_metrics();
        assert_eq!(m.copy_step_max_pump_wall_us, 0, "wall resets");
        assert_eq!(m.copy_step_max_pump_cpu_us, 0, "cpu resets");
        assert_eq!(m.copy_step_max_pump_nvcsw, 0, "nvcsw resets");
        assert_eq!(m.copy_step_max_pump_nivcsw, 0, "nivcsw resets");
        assert_eq!(m.copy_step_max_unpreempted_us, 0, "unpreempted resets");
    }

    /// ADR-0010 (c) 4c-B B5 acceptance (release only): the latch bracket costs
    /// at most 5 µs per pump call, median of 1001 brackets. Measured in
    /// nanoseconds (4c fix3): truncating each sample to whole microseconds
    /// rounded a real sub-µs distribution up and made the bound load-sensitive.
    /// The test runs in the serial `latch-bracket` nextest group with
    /// `threads-required` claiming the global pool (`.config/nextest.toml`) so
    /// another test cannot inflate the median; the median, not the minimum, is
    /// the claimed property.
    #[cfg(all(target_os = "linux", not(miri), target_pointer_width = "64"))]
    #[test]
    #[cfg_attr(debug_assertions, ignore)]
    fn latch_bracket_costs_at_most_5us() {
        let mut samples = Vec::with_capacity(1001);
        for _ in 0..1001 {
            let t = Instant::now();
            let b = super::PreemptBracket::start();
            b.finish();
            samples.push(u64::try_from(t.elapsed().as_nanos()).unwrap_or(u64::MAX));
        }
        samples.sort_unstable();
        let median = samples[samples.len() / 2];
        eprintln!(
            "latch bracket: median {median} ns (min {}, max {})",
            samples[0],
            samples[samples.len() - 1]
        );
        assert!(
            median <= 5_000,
            "median bracket cost {median} ns exceeds 5000 ns"
        );
    }

    /// ADR-0010 (c) 4c-B B5: off Linux (and under Miri) the five latch fields
    /// are present and read 0.
    #[cfg(not(target_os = "linux"))]
    #[test]
    fn latch_fields_read_zero_off_linux() {
        let m = snapshot_metrics();
        assert_eq!(m.copy_step_max_pump_wall_us, 0);
        assert_eq!(m.copy_step_max_pump_cpu_us, 0);
        assert_eq!(m.copy_step_max_pump_nvcsw, 0);
        assert_eq!(m.copy_step_max_pump_nivcsw, 0);
        assert_eq!(m.copy_step_max_unpreempted_us, 0);
    }

    /// ADR-0010 (c) 4b fix1b: `snapshot_pump_ahead_gated` counts only tick
    /// calls. A wait-loop pump that stops at the CLONE_AHEAD gate must not feed
    /// the tick numerator (numerator and denominator count the same set).
    #[test]
    fn snapshot_pump_ahead_gated_is_tick_only() {
        unsafe {
            reset_snapshot_metrics();
            let mut ty = h_type();
            let ht = hashtable_create(&raw mut ty);
            let mut tm = TableMut::__mint(ht);
            for i in 0..64u32 {
                h_set(
                    &mut tm,
                    format!("f{i:03}").as_bytes(),
                    &[b'x'; 32 * 1024],
                    EXPIRY_NONE,
                );
            }
            let inbox = attach_ht(ht, false);
            // No writer drains the inbox: the queued+pending bytes reach
            // CLONE_AHEAD and every later pump stops at the gate. Wait pumps
            // reach the same gate but must not count it.
            for _ in 0..200 {
                pump_wait(Instant::now() + Duration::from_millis(2));
                if open_count() == 0 {
                    break;
                }
            }
            assert!(
                snapshot_metrics().pump_wait_calls > 0,
                "wait pumps ran against the open clone"
            );
            assert_eq!(
                snapshot_metrics().pump_ahead_gated,
                0,
                "a wait-loop pump never feeds the tick ahead-gated counter"
            );
            assert!(
                open_count() > 0,
                "precondition: the clone is still open at the gate"
            );
            pump(Instant::now() + Duration::from_millis(2));
            assert!(
                snapshot_metrics().pump_ahead_gated > 0,
                "a tick pump at the gate counts"
            );
            pump_until_drained_collect(&[&inbox]);
            hashtable_release(ht);
        }
    }

    /// ADR-0010 (c) 4b: `Charge::new` (the non-pin copy charge) sets the
    /// run-wide clone-bytes peak on its own. Guard-removed, the peak stays 0
    /// even though the pump copied data.
    #[test]
    fn snapshot_clone_bytes_peak_from_copy() {
        unsafe {
            reset_snapshot_metrics();
            let mut ty = h_type();
            let ht = hashtable_create(&raw mut ty);
            let mut tm = TableMut::__mint(ht);
            for i in 0..8u32 {
                h_set(
                    &mut tm,
                    format!("f{i}").as_bytes(),
                    &[b'x'; 128],
                    EXPIRY_NONE,
                );
            }
            let inbox = attach_ht(ht, false);
            // A real copy step mints the pending `Charge::new`.
            pump(Instant::now() + Duration::from_millis(5));
            let m = snapshot_metrics();
            assert!(
                m.clone_bytes_peak > 0,
                "a copied clone records the charged-bytes peak"
            );
            assert_eq!(
                m.clone_pin_bytes_peak, 0,
                "no adopt happened, so there is no pin peak"
            );
            pump_until_drained_collect(&[&inbox]);
            hashtable_release(ht);
        }
    }

    /// ADR-0010 (c) 4b H2 / ADR §3.5: the stall counters are per command. One
    /// command with several sub-2 ms captures totalling > 2 ms is exactly one
    /// stall. Per-capture counting (the old shape) would report several.
    #[test]
    fn snapshot_l1_stalls_are_per_command_not_per_capture() {
        unsafe {
            reset_snapshot_metrics();
            let mut ty = h_type();
            let ht = hashtable_create(&raw mut ty);
            let mut tm = TableMut::__mint(ht);
            for i in 0..64u32 {
                h_set(
                    &mut tm,
                    format!("f{i:02}").as_bytes(),
                    &[b'x'; 128],
                    EXPIRY_NONE,
                );
            }
            let _inbox = attach_ht(ht, false);
            // Many real captures, each ~0.6 ms, inside ONE command: the total
            // is far over 2 ms while no single capture is.
            test_set_l1_stall_us(600);
            l1_command_begin();
            for i in 0..64u32 {
                h_set(&mut tm, format!("f{i:02}").as_bytes(), b"new", EXPIRY_NONE);
            }
            l1_command_end();
            test_set_l1_stall_us(0);
            let m = snapshot_metrics();
            assert_eq!(
                m.l1_stalls, 1,
                "several sub-2 ms captures in one > 2 ms command are one stall"
            );
            assert!(
                m.l1_stall_max_us >= 2_000,
                "the command's accumulated time is the maximum"
            );
            assert!(
                m.l1_capture_max_bytes > 0,
                "the command's captured payload is recorded once"
            );
            pump_until_drained();
            hashtable_release(ht);
        }
    }

    /// ADR-0010 (c) 4b H2: a capture at depth 0 (active expire, outside any
    /// command) has no command to close, so it publishes its bytes and time
    /// per capture.
    #[test]
    fn snapshot_l1_depth_zero_capture_publishes_per_capture() {
        unsafe {
            reset_snapshot_metrics();
            let mut ty = h_type();
            let ht = hashtable_create(&raw mut ty);
            let mut tm = TableMut::__mint(ht);
            for i in 0..4u32 {
                h_set(
                    &mut tm,
                    format!("f{i}").as_bytes(),
                    &[b'x'; 128],
                    EXPIRY_NONE,
                );
            }
            let _inbox = attach_ht(ht, false);
            // No `l1_command_begin`: this is the depth-0 (active-expire) shape.
            test_set_l1_stall_us(2_500);
            h_set(&mut tm, b"f0", b"new", EXPIRY_NONE);
            test_set_l1_stall_us(0);
            let m = snapshot_metrics();
            assert!(m.l1_stalls >= 1, "a depth-0 capture over 2 ms is a stall");
            assert!(
                m.l1_stall_max_us >= 2_500,
                "its time is published without a command end"
            );
            assert!(
                m.l1_capture_max_bytes > 0,
                "its bytes are published without a command end"
            );
            pump_until_drained();
            hashtable_release(ht);
        }
    }

    /// ADR-0010 (c) 4b H3: the pinned-reclaim loop iterations feed
    /// `snapshot_copy_step_max_us`, not only the command-path copy steps.
    #[test]
    fn snapshot_copy_step_max_covers_pinned_reclaim() {
        unsafe {
            let _cap = BioCapture::install();
            reset_snapshot_metrics();
            // L2: a static type, because this test adopts.
            let ty = shared_h_type();
            let ht = hashtable_create(ty);
            let mut tm = TableMut::__mint(ht);
            for i in 0..256u32 {
                h_set(
                    &mut tm,
                    format!("f{i:03}").as_bytes(),
                    &[b'x'; 512],
                    EXPIRY_NONE,
                );
            }
            let inbox = attach_ht(ht, false);
            // Marked release adopts (pins); every later step is a reclaim.
            hashtable_release(ht);
            pump_until_drained();
            let m = snapshot_metrics();
            assert!(
                m.copy_step_max_us > 0,
                "a pinned-reclaim iteration is timed into the copy-step maximum"
            );
            // The adopted clone owns the table: drain the writer side and run
            // the captured bio jobs (entries + table remainder) it produced.
            let jobs = take_bio_jobs();
            while inbox.pop().is_some() {}
            run_jobs(jobs);
        }
    }

    /// ADR-0010 (c) 4b: the per-iteration accumulators are fed by the REAL
    /// capture and pump paths (no write-only test hook).
    #[test]
    fn snapshot_iter_accumulators_count_real_pump_and_capture() {
        unsafe {
            reset_snapshot_metrics();
            let mut ty = h_type();
            let ht = hashtable_create(&raw mut ty);
            let mut tm = TableMut::__mint(ht);
            for i in 0..16u32 {
                h_set(
                    &mut tm,
                    format!("f{i:02}").as_bytes(),
                    &[b'x'; 128],
                    EXPIRY_NONE,
                );
            }
            let inbox = attach_ht(ht, false);
            // A real capture inside a command. Drain any leftover first, then
            // take the L1 half BEFORE the pump: the capture feeds `ITER_L1_NS`
            // and the pump must still be 0 (fix2 M-C). Removing the
            // `ITER_L1_NS` add alone leaves `l1 == 0` here and fails.
            let _ = take_iter_snapshot_activity();
            l1_command_begin();
            h_set(&mut tm, b"f00", b"new", EXPIRY_NONE);
            l1_command_end();
            let (l1_before, pump_before) = take_iter_snapshot_activity();
            assert!(
                l1_before > 0,
                "the real capture time reaches the iteration L1 accumulator"
            );
            assert_eq!(
                pump_before, 0,
                "no pump has run yet, so the pump half is still 0"
            );
            // A real pump.
            pump(Instant::now() + Duration::from_millis(2));
            let (_l1_after, pump_after) = take_iter_snapshot_activity();
            assert!(
                pump_after > 0,
                "the real pump time reaches the iteration pump accumulator"
            );
            assert!(
                take_iter_snapshot_activity_ns() == 0,
                "the drain empties the accumulators"
            );
            pump_until_drained_collect(&[&inbox]);
            hashtable_release(ht);
        }
    }

    /// FU-1C-RUNBYTES (A6): `attach_in` binds the run's own `bytes` and `pin`
    /// counters. Attach alone does not pin; each marked release adopts and
    /// seeds a pin charge that is a subset of `bytes`. This test attaches
    /// **two** tables into one `Run` (so `bytes` covers both) and pins both,
    /// then checks the non-trivial `unwritten = bytes - pin` relationship
    /// (strictly less than `bytes` while a pin exists). After the reclaim
    /// walks, the queued items and the table handoffs discharge, and both
    /// counters reach 0.
    ///
    /// Guards: `Charge::new_pin`'s `pin.fetch_add` (with it removed the pin
    /// stays 0), and the pin decrements in `Charge::shrink`/`Drop` (with them
    /// removed the pin stays above 0 after the drain).
    #[test]
    fn run_pin_unwritten_and_balance() {
        unsafe {
            let _cap = BioCapture::install();
            let mut ty = h_type();
            let mut ty2 = h_type();
            let ht = hashtable_create(&raw mut ty);
            let ht2 = hashtable_create(&raw mut ty2);
            let mut tm = TableMut::__mint(ht);
            for i in 0..12u32 {
                h_set(
                    &mut tm,
                    format!("f{i:02}").as_bytes(),
                    b"value",
                    EXPIRY_NONE,
                );
            }
            let mut tm2 = TableMut::__mint(ht2);
            for i in 0..5u32 {
                h_set(
                    &mut tm2,
                    format!("g{i:02}").as_bytes(),
                    b"other",
                    EXPIRY_NONE,
                );
            }
            let run = new_run();
            let inbox = attach_in(ht, &run, LEGACY_OWNER, head(12, false));
            let inbox2 = attach_in(ht2, &run, LEGACY_OWNER, head(5, false));
            assert_eq!(run.pin(), 0, "attach alone does not pin");
            assert_eq!(run.unwritten(), run.bytes(), "nothing is pinned yet");
            // Two marks in ONE run: both releases seed the same run counters.
            hashtable_release(ht);
            hashtable_release(ht2);
            let pin = run.pin();
            let bytes = run.bytes();
            assert!(pin > 0, "each marked release adopts and seeds the pin");
            assert!(bytes >= pin, "the pin is part of the run-wide bytes");
            assert!(
                run.unwritten() < run.bytes(),
                "the pinned share is still in bytes, so unwritten is strictly less"
            );
            assert_eq!(
                run.unwritten(),
                run.bytes() - run.pin(),
                "unwritten is the unwritten (non-pinned) share"
            );
            pump_until_drained();
            assert_eq!(open_count(), 0, "both clones seal");
            let jobs = take_bio_jobs();
            let got = drain_hash(&inbox);
            let got2 = drain_hash(&inbox2);
            assert_eq!(got.len(), 12, "every field of the first pre-image");
            assert_eq!(got2.len(), 5, "every field of the second pre-image");
            run_jobs(jobs);
            assert_eq!(run.bytes(), 0, "bytes cover both attaches and balance");
            assert_eq!(run.pin(), 0, "pin balances after the drain");
        }
    }

    /// `reclaim_huge_entry_step_bound` (ADR §2.4 copy step, §6.3, G10, 1d):
    /// a 16 MB entry under reclaim is copied through partials and freed to bio
    /// alone. Every individual COPY STEP stays ≤ `PARTIAL_STEP_MAX` bytes, and
    /// one pump advances the partial by more than one step (M4). Native-only:
    /// 16 MB through the interpreter is far too slow for Miri.
    ///
    /// Guard: the `(total - off).min(PARTIAL_STEP_MAX)` window in
    /// `advance_partial`. Removing the `min` makes one step copy the whole
    /// entry, so `max` exceeds the bound and the test fails.
    #[cfg_attr(miri, ignore)]
    #[test]
    fn reclaim_huge_entry_step_bound() {
        unsafe {
            let _cap = BioCapture::install();
            let mut ty = h_type();
            let ht = hashtable_create(&raw mut ty);
            let big = bigval(0xA7, 16 * 1024 * 1024);
            raw_h_set(ht, b"big", &big);
            raw_h_set(ht, b"s", b"tiny");
            let inbox = attach_ht(ht, false);
            hashtable_release(ht);
            // One generous pump: the reclaim walk keeps taking copy steps until
            // the whole entry is copied and every root is drained.
            test_partial_steps_reset();
            pump(Instant::now() + Duration::from_secs(20));
            assert_eq!(open_count(), 0, "the reclaim step drains in one pump");
            let (steps, total, max) = test_partial_steps();
            assert!(
                max <= super::PARTIAL_STEP_MAX,
                "every reclaim copy step copies ≤ 64 KiB of one entry (got {max})"
            );
            assert!(steps >= 2, "the 16 MB entry spans multiple copy steps");
            assert!(
                total > super::PARTIAL_STEP_MAX,
                "the reclaim walk advances the partial by more than one step ({total})"
            );
            assert_eq!(
                max,
                super::PARTIAL_STEP_MAX,
                "an intermediate reclaim step fills the per-step window"
            );
            let jobs = take_bio_jobs();
            assert!(
                jobs.iter().any(|j| matches!(j, super::BioJob::Entries(_))),
                "the reclaimed entries are handed to bio, not freed on the executor"
            );
            let mut got = drain_hash(&inbox);
            got.sort();
            let mut want = vec![
                (b"big".to_vec(), big, None),
                (b"s".to_vec(), b"tiny".to_vec(), None),
            ];
            want.sort();
            assert_eq!(got, want, "the frozen record is byte-exact");
            run_jobs(jobs);
            assert_eq!(inbox.run_bytes(), 0, "the pin reaches exactly 0");
        }
    }

    /// `free_before_unmark` (ADR §3.1(4), §5.1, 1d): a pinned table handed to
    /// bio is already unmarked, so the bio-side `hashtable_release` takes the
    /// plain path (a still-marked table would be classified `Foreign` and
    /// abort the process).
    ///
    /// Guard: the `view_unmark()` before the `TableFree` handoff in
    /// `seal_one_locked` (and `CloneState::drop`). With it removed, the
    /// captured table is still marked and the assertion fails.
    #[test]
    fn red_free_before_unmark() {
        unsafe {
            let _cap = BioCapture::install();
            let mut ty = h_type();
            let (_ht, inbox, mut frozen) = adopt_now(&raw mut ty);
            let mut got = pump_until_drained_collect(&[&inbox]).remove(0);
            got.sort();
            frozen.sort();
            assert_eq!(got, frozen);
            let jobs = take_bio_jobs();
            let table = jobs.iter().find_map(|j| match j {
                super::BioJob::Table(t) => Some(t.table),
                super::BioJob::Entries(_) => None,
            });
            let table = table.expect("the drained remainder is a table bio job");
            assert!(
                !test_view_marked(table),
                "the table must be unmarked before it is handed to bio"
            );
            while inbox.pop().is_some() {}
            run_jobs(jobs);
            assert_eq!(inbox.run_bytes(), 0);
        }
    }

    /// L3 (report-fix2-1d-ii, carried into 2a-i): the abort path also frees a
    /// pinned table **after** unmarking it. Adopt, pump once so the reclaim
    /// walk has started, then abort: the `TableFree` the abort hands to bio
    /// must carry an unmarked table (a marked one would be classified
    /// `Foreign` on bio and abort the process).
    ///
    /// Guard: the `view_unmark()` in `CloneState::drop` (or in `abort_impl`).
    #[test]
    fn red_abort_free_before_unmark() {
        unsafe {
            let _cap = BioCapture::install();
            let mut ty = h_type();
            let (ht, inbox, _frozen) = adopt_now(&raw mut ty);
            let run = test_run_of(ht).expect("clone open");
            // One reclaim step, so the pin and a partially reclaimed table
            // are live when the abort runs.
            pump(Instant::now());
            abort_run(run);
            assert_eq!(open_count(), 0, "abort closes the clone");
            let jobs = take_bio_jobs();
            let table = jobs.iter().find_map(|j| match j {
                super::BioJob::Table(t) => Some(t.table),
                super::BioJob::Entries(_) => None,
            });
            let table = table.expect("the aborted pinned remainder is a table bio job");
            assert!(
                !test_view_marked(table),
                "the aborted table must be unmarked before it is handed to bio"
            );
            run_jobs(jobs);
            while inbox.pop().is_some() {}
            assert_eq!(inbox.run_bytes(), 0, "the abort discharges the whole pin");
        }
    }

    /// R2-a: the release-build `retire` hard error records "retire with
    /// partial" on the inbox and writes nothing to stderr (the old
    /// `eprintln!` could panic inside a rehash free).
    ///
    /// Runs only in release builds (the hard-error arm is compiled out of
    /// debug). A child process is used so the test can prove the process's
    /// stderr stays silent.
    #[cfg(not(debug_assertions))]
    #[test]
    fn red_abort_reason_surfaces() {
        if std::env::var_os("ADR10_ABORT_REASON_CHILD").is_some() {
            unsafe {
                let mut ty = h_type();
                let ht = hashtable_create(&raw mut ty);
                {
                    let mut tm = TableMut::__mint(ht);
                    h_set(&mut tm, b"a", b"v", EXPIRY_NONE);
                    h_set(&mut tm, b"b", b"v", EXPIRY_NONE);
                    assert!(h_del(&mut tm, b"a"));
                    assert!(h_del(&mut tm, b"b"));
                }
                let inbox = attach_ht(ht, false);
                // Inject a partial on attach block 0 so `retire` takes the M8
                // hard-error path (an empty block would otherwise satisfy the
                // emptiness assert).
                super::VIEWS.with(|r| {
                    let mut reg = r.borrow_mut();
                    let st = reg.by_table.get_mut(&(ht as usize)).unwrap();
                    st.partial = Some(super::Partial {
                        slot: (0, 0),
                        depth: 0,
                        pos: 0,
                        off: 0,
                        buf: Vec::new(),
                        _c: super::Charge::new(0, &st.clone_bytes),
                    });
                });
                super::retire(ht, 0);
                println!("REASON={}", inbox.reason().unwrap_or("<none>"));
                assert!(inbox.is_aborted());
                hashtable_release(ht);
            }
            return;
        }
        let exe = std::env::current_exe().expect("test executable");
        let out = std::process::Command::new(exe)
            .args([
                "--exact",
                "hashtable::view::tests::red_abort_reason_surfaces",
                "--nocapture",
            ])
            .env("ADR10_ABORT_REASON_CHILD", "1")
            .output()
            .expect("run the child test");
        let stdout = String::from_utf8_lossy(&out.stdout);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stdout.contains("REASON=retire with partial"),
            "reason must surface: stdout={stdout} stderr={stderr}"
        );
        assert!(
            !stderr.contains("retire with partial"),
            "the abort must not write to stderr: {stderr}"
        );
    }

    /// M-a (ADR §2.4 pump step 3, G10): a pump with many pinned clones and an
    /// already-passed deadline performs EXACTLY ONE inner root step — the
    /// liveness guarantee for the first pinned clone — not one per clone.
    /// Steps, not calls: the probe now runs inside the reclaim loop.
    ///
    /// Guards: (1) the deadline check before every *further* pinned clone in
    /// `pump`, and (2) the post-step deadline checks in `reclaim_step_inner`.
    /// Removing (1) lets all N clones step (N > 1); removing (2) lets the
    /// first clone walk many roots (> 1).
    #[test]
    fn red_reclaim_deadline_across_pinned_clones() {
        unsafe {
            let _cap = BioCapture::install();
            let mut ty = h_type();
            let n = if cfg!(miri) { 3 } else { 8 };
            let mut tabs = Vec::new();
            for _ in 0..n {
                let (ht, inbox, _frozen) = adopt_now(&raw mut ty);
                assert_eq!(
                    test_reclaim_state(ht).expect("clone open").1,
                    Some((0, 0)),
                    "adopt starts the walk at root 0"
                );
                tabs.push((ht, inbox));
            }
            test_reclaim_steps_reset();
            pump(Instant::now());
            let steps = test_reclaim_steps();
            // Clean up before asserting: a guard-removed run must still leave
            // no pinned clone (and no table) for the test harness.
            pump_until_drained();
            for (_ht, inbox) in &tabs {
                while inbox.pop().is_some() {}
            }
            run_bio_jobs();
            for (_ht, inbox) in &tabs {
                assert_eq!(inbox.run_bytes(), 0, "every pin discharges");
            }
            assert_eq!(
                steps, 1,
                "exactly one root step past the deadline (got {steps} for {n} pinned clones)"
            );
        }
    }

    /// R3: small entries batch across roots within one `reclaim_step` call.
    /// Guard: the per-root flush in `reclaim_drain_root` (or, equivalently,
    /// advancing the batch only at `ENTRIES_PER_JOB` and at call end).
    ///
    /// One pinned clone, so each `pump` call runs exactly one `reclaim_step`.
    /// The exact bound asserted is
    /// `Entries jobs <= ceil(n / ENTRIES_PER_JOB) + pump_calls`, where
    /// `pump_calls == reclaim_step calls`. Entries >= 64 KiB are excluded from
    /// this test, so each job is a small-entry batch.
    #[test]
    fn reclaim_batches_small_entries_across_roots() {
        unsafe {
            let _cap = BioCapture::install();
            let mut ty = h_type();
            let ht = hashtable_create(&raw mut ty);
            // 2000 small entries span many roots (bucket width 8), so the old
            // per-root batching made one job per root. Miri is slower: keep
            // the shape and the bound, with a smaller n.
            let n: usize = if cfg!(miri) { 256 } else { 2000 };
            let mut tm = TableMut::__mint(ht);
            for i in 0..n {
                h_set(&mut tm, format!("b{i:05}").as_bytes(), b"v", EXPIRY_NONE);
            }
            let inbox = attach_ht(ht, false);
            hashtable_release(ht);
            let deadline = if cfg!(miri) {
                Duration::from_secs(600)
            } else {
                Duration::from_secs(5)
            };
            let mut pump_calls = 0usize;
            for _ in 0..10_000 {
                if open_count() == 0 {
                    break;
                }
                pump(Instant::now() + deadline);
                pump_calls += 1;
            }
            assert_eq!(open_count(), 0, "the reclaim walk drains");
            let jobs = take_bio_jobs();
            let entries_jobs = jobs
                .iter()
                .filter(|j| matches!(j, super::BioJob::Entries(_)))
                .count();
            let bound = n.div_ceil(super::ENTRIES_PER_JOB) + pump_calls;
            assert!(
                entries_jobs <= bound,
                "small entries batch across roots: {entries_jobs} Entries jobs for {n} entries in {pump_calls} reclaim_step calls (bound {bound})"
            );
            let delivered: usize = jobs
                .iter()
                .filter_map(|j| match j {
                    super::BioJob::Entries(e) => Some(e.ptrs.len()),
                    super::BioJob::Table(_) => None,
                })
                .sum();
            assert_eq!(delivered, n, "every small entry is queued exactly once");
            while inbox.pop().is_some() {}
            run_jobs(jobs);
            assert_eq!(inbox.run_bytes(), 0, "pin reaches exactly 0");
        }
    }

    /// M5/M1: the pointer Vec of an `EntriesFree` job stays charged while it
    /// is in flight. A `u64` table has no `snapshot_entry_usage`, so the
    /// payload charge is 0 and the job's whole charge is the Vec capacity —
    /// exactly the amount the old `Charge::new(bytes, ...)` omitted.
    ///
    /// Guard: charging `ptrs.capacity() * size_of::<*mut c_void>()` in
    /// `queue_entries`. Without it the job charge is 0 here.
    #[test]
    fn in_flight_pointer_vec_is_charged() {
        unsafe {
            let _cap = BioCapture::install();
            let mut ty = u64_type();
            let ht = new_u64_ht(&raw mut ty);
            for v in 0..64u64 {
                assert!(hashtable_add(ht, mk(v)));
            }
            let inbox = attach_ht(ht, false);
            hashtable_release(ht);
            for _ in 0..10_000 {
                if open_count() == 0 {
                    break;
                }
                pump(Instant::now() + Duration::from_millis(50));
            }
            assert_eq!(open_count(), 0, "the reclaim walk drains");
            let jobs = take_bio_jobs();
            let mut ptr_bytes = 0usize;
            for job in &jobs {
                if let super::BioJob::Entries(e) = job {
                    let cap = e.ptrs.capacity() * std::mem::size_of::<*mut c_void>();
                    assert_eq!(
                        e.charge.bytes(),
                        cap,
                        "an in-flight pointer Vec is charged its capacity"
                    );
                    ptr_bytes += cap;
                }
            }
            assert!(ptr_bytes > 0, "the test produced a small-entry batch");
            while inbox.pop().is_some() {}
            run_jobs(jobs);
            assert_eq!(inbox.run_bytes(), 0, "the pin reaches exactly 0");
        }
    }

    /// C2: the 4096-per-job cap bounds the batch even across many roots in a
    /// single `reclaim_step`. Native-only: Miri is too slow for 9000 entries.
    /// Guard: the in-loop `>= ENTRIES_PER_JOB` flush in `reclaim_drain_root`.
    ///
    /// One pinned clone and one `pump`, so this is exactly one `reclaim_step`
    /// with a generous deadline. `ceil(9000 / 4096) == 3` small jobs.
    #[cfg_attr(miri, ignore)]
    #[test]
    fn reclaim_caps_small_jobs_per_step() {
        unsafe {
            let _cap = BioCapture::install();
            let mut ty = h_type();
            let ht = hashtable_create(&raw mut ty);
            let n: usize = 9000;
            let mut tm = TableMut::__mint(ht);
            for i in 0..n {
                h_set(&mut tm, format!("c{i:05}").as_bytes(), b"v", EXPIRY_NONE);
            }
            let inbox = attach_ht(ht, false);
            hashtable_release(ht);
            pump(Instant::now() + Duration::from_secs(60));
            assert_eq!(open_count(), 0, "the single reclaim step drains");
            let jobs = take_bio_jobs();
            let small: Vec<&super::EntriesFree> = jobs
                .iter()
                .filter_map(|j| match j {
                    super::BioJob::Entries(e) => Some(e),
                    super::BioJob::Table(_) => None,
                })
                .collect();
            let mut seen = std::collections::HashSet::new();
            let mut delivered = 0usize;
            for e in &small {
                assert!(
                    e.ptrs.len() <= super::ENTRIES_PER_JOB,
                    "one job holds at most ENTRIES_PER_JOB pointers: {}",
                    e.ptrs.len()
                );
                delivered += e.ptrs.len();
                for &p in &e.ptrs {
                    assert!(seen.insert(p as usize), "each pointer is queued once");
                }
            }
            assert_eq!(
                small.len(),
                n.div_ceil(super::ENTRIES_PER_JOB),
                "the single step emits ceil(n / ENTRIES_PER_JOB) small jobs"
            );
            assert_eq!(delivered, n, "every small entry is queued exactly once");
            while inbox.pop().is_some() {}
            run_jobs(jobs);
            assert_eq!(inbox.run_bytes(), 0, "pin reaches exactly 0");
        }
    }

    /// §9: adopt + reclaim, then the final release runs inline (no bio hook).
    #[test]
    fn adopt_reclaim_then_release() {
        unsafe {
            super::set_test_bio_hooks(None, None);
            let mut ty = h_type();
            let (ht, inbox, mut frozen) = adopt_now(&raw mut ty);
            let mut got = pump_until_drained_collect(&[&inbox]).remove(0);
            got.sort();
            frozen.sort();
            assert_eq!(got, frozen);
            assert_eq!(open_count(), 0);
            // The table is freed inline; only the cold-path map is safe to
            // query (no dereference).
            assert!(
                !test_marked_contains(ht),
                "final release cleared the marker"
            );
            assert_eq!(inbox.run_bytes(), 0);
        }
    }

    /// §9: adopt + reclaim, then the remainder goes to bio with its charge.
    #[test]
    fn adopt_reclaim_then_bio() {
        unsafe {
            let _cap = BioCapture::install();
            let mut ty = h_type();
            let (_ht, inbox, mut frozen) = adopt_now(&raw mut ty);
            let mut got = pump_until_drained_collect(&[&inbox]).remove(0);
            got.sort();
            frozen.sort();
            assert_eq!(got, frozen);
            let jobs = take_bio_jobs();
            assert!(
                table_job_charge(&jobs).is_some(),
                "the drained remainder is a table bio job"
            );
            assert!(
                inbox.run_bytes() > 0,
                "the table charge is still outstanding"
            );
            while inbox.pop().is_some() {}
            run_jobs(jobs);
            assert_eq!(inbox.run_bytes(), 0, "bio discharge reaches 0");
        }
    }

    /// §11 item 1: adopt while the head clone has an open partial; the reclaim
    /// walk resumes it first.
    #[test]
    fn adopt_with_open_partial_resumes() {
        unsafe {
            let mut ty = h_type();
            let ht = hashtable_create(&raw mut ty);
            raw_h_set(ht, b"probe", b"p");
            let huge = field_for_root(ht, 0, "adh");
            raw_h_set(ht, &huge, &bigval(0x33, 512 * 1024));
            let inbox = attach_ht(ht, false);
            // The check-before opens the partial on `huge` at off 0 (the
            // probe was copied in the same step); advance one step.
            pump_until_partial(ht);
            pump(Instant::now());
            let part = test_partial(ht).expect("partial open before adopt");
            assert!(part.3 > 0, "the partial has already advanced");
            hashtable_release(ht);
            let (pinned, reclaim) = test_reclaim_state(ht).expect("clone open");
            assert!(pinned && reclaim.is_some());
            pump_until_drained();
            assert!(inbox.is_sealed());
            let got = drain_hash(&inbox);
            assert_eq!(got.len(), 2, "probe + huge");
            assert!(
                got.iter()
                    .any(|(f, v, _)| f == &huge && v.len() == 512 * 1024)
            );
            assert_eq!(inbox.run_bytes(), 0);
        }
    }

    /// M1 RED: attach mid-shrink, open a partial on B0 (a huge survivor),
    /// abort-shrink so B0 becomes table 1, adopt, and reclaim. Reclaim visits
    /// table 0 (the old destination) first; its still-0-bit root reaches the
    /// `copy_now` branch while the partial lives on the other block. Guard:
    /// the false `partial.slot == (bp, root)` assertion removed from
    /// `reclaim_step` (the partial must be advanced regardless of the current
    /// root). Pre-fix this panics in debug; post-fix the record is byte-exact
    /// and the pin reaches 0.
    ///
    /// L-6 (1d-ii): by DeepSeek's derivation release builds were already
    /// exact, so this is a regression guard, not an exactly-once RED (the
    /// same pattern as 1c L4). It still fails pre-fix at the removed
    /// debug_assert, which is what the RED harness exercises.
    #[test]
    fn red_reclaim_partial_across_abort_shrink() {
        unsafe {
            let _cap = BioCapture::install();
            hashtable_set_resize_policy(ResizePolicy::Allow);
            let mut ty = h_type();
            let ht = hashtable_create(&raw mut ty);
            let (inbox, mut frozen) = attach_mid_shrink_hash(ht);
            pump_until_partial(ht);
            let part = test_partial(ht).expect("partial open before the abort");
            assert_eq!(part.0.0, 0, "the partial is on B0 (block 0)");
            assert!(part.3 > 0, "the partial has advanced");
            let dest_n = table_n_at(ht, 1);
            let old_n = table_n_at(ht, 0);
            assert!(is_rehashing(ht), "still mid-shrink before overfill");
            // Avoid destination root 0 (reclaim visits it first) so the
            // post-swap table 0 still has an uncaptured attach slot, and
            // avoid the partial's source root so the trigger insert's touch
            // cannot complete the partial.
            let partial_root = part.0.1;
            overfill_avoiding(ht, (dest_n - 1) as u64, (old_n - 1) as u64, partial_root);
            assert!(
                test_partial(ht).is_some(),
                "the partial stayed open across the swap"
            );
            // M-c precondition: the abort-shrink really swapped the tables, so
            // the partial's block is now reached as table 1 and reclaim visits
            // the old destination as table 0. Without this the test could pass
            // vacuously after a layout change.
            assert_eq!(
                test_block_base(ht, 0),
                Some((*ht).view_table_base(1) as usize),
                "abort-shrink moved the attach block to table 1"
            );
            // Adopt on this (owner) thread; the reclaim walk now sees table 0
            // = old destination, table 1 = old source (the partial's block).
            hashtable_release(ht);
            let (pinned, _) = test_reclaim_state(ht).expect("clone open after release");
            assert!(pinned, "release adopted the pinned table");
            let mut got = pump_until_drained_collect(&[&inbox]).remove(0);
            got.sort();
            frozen.sort();
            assert_eq!(got, frozen, "the frozen record is byte-for-byte exact");
            assert!(inbox.is_sealed());
            // The captured entry/table jobs still hold their charges here;
            // run them as bio does, then the pin/discharge is exactly 0.
            run_bio_jobs();
            assert_eq!(inbox.run_bytes(), 0, "the pin reaches exactly 0");
            hashtable_set_resize_policy(ResizePolicy::Allow);
        }
    }

    /// M2: the bio hooks are process-global. A thread that never called
    /// `ensure_started` (here: a spawned thread with the test-only per-thread
    /// override cleared) still routes adopt/reclaim frees through the real
    /// process-global hooks, not the inline fallback.
    #[test]
    fn bio_hooks_are_process_global() {
        static ENTRIES_ROUTED: AtomicUsize = AtomicUsize::new(0);
        static TABLE_ROUTED: AtomicUsize = AtomicUsize::new(0);
        fn routed_entries(job: super::EntriesFree) {
            ENTRIES_ROUTED.fetch_add(1, Ordering::Relaxed);
            // SAFETY: the job exclusively owns its pointers.
            unsafe { super::free_entries_inline(job) };
        }
        fn routed_table(job: super::TableFree) {
            TABLE_ROUTED.fetch_add(1, Ordering::Relaxed);
            // SAFETY: the job exclusively owns its table.
            unsafe { super::free_table_inline(job) };
        }
        fn other_entries(job: super::EntriesFree) {
            // Never expected to run: the first install wins.
            unsafe { super::free_entries_inline(job) };
        }
        {
            // SAFETY: the routed hooks own each job exclusively and free it
            // inline on the calling thread; no concurrent frees are involved.
            unsafe { super::set_bio_free_hooks(Some(routed_entries), Some(routed_table)) }
                .expect("first process-global hook install");
            // L4/R1: any second install is reported in release too. The first
            // set stays in force; the proof is behavioural, below, when the
            // adopting thread's frees route through `routed_*`.
            let conflict =
                unsafe { super::set_bio_free_hooks(Some(other_entries), Some(routed_table)) };
            assert!(
                conflict.is_err(),
                "a second hook install must be detected, not ignored"
            );
            let before = (
                ENTRIES_ROUTED.load(Ordering::Relaxed),
                TABLE_ROUTED.load(Ordering::Relaxed),
            );
            std::thread::spawn(|| unsafe {
                // This thread never calls ensure_started or install_view_bio_hooks.
                super::clear_test_bio_override();
                let mut ty = h_type();
                let ht = hashtable_create(&raw mut ty);
                let mut tm = TableMut::__mint(ht);
                for i in 0..8u32 {
                    h_set(&mut tm, format!("m2-{i:02}").as_bytes(), b"v", EXPIRY_NONE);
                }
                let _inbox = attach_ht(ht, false);
                hashtable_release(ht);
                pump_until_drained();
            })
            .join()
            .expect("adopting thread");
            // SAFETY: `None, None` is a no-op (first install wins); this only
            // documents the test's intent to leave the global hooks alone.
            unsafe { super::set_bio_free_hooks(None, None) }.expect("None, None is a no-op");
            assert!(
                ENTRIES_ROUTED.load(Ordering::Relaxed) > before.0,
                "entry frees routed through the process-global hook"
            );
            assert!(
                TABLE_ROUTED.load(Ordering::Relaxed) > before.1,
                "the table remainder routed through the process-global hook"
            );
        }
    }

    /// L7: thread-teardown `Registry::drop` with a pinned clone and an open
    /// partial discharges everything.
    #[test]
    fn pinned_drop_with_open_partial_discharges() {
        unsafe {
            super::set_test_bio_hooks(None, None);
            let mut ty = h_type();
            let ht = hashtable_create(&raw mut ty);
            raw_h_set(ht, b"probe", b"p");
            let huge = field_for_root(ht, 0, "pdp");
            raw_h_set(ht, &huge, &bigval(0x44, 512 * 1024));
            let inbox = attach_ht(ht, false);
            pump_until_partial(ht);
            assert!(test_partial(ht).is_some());
            hashtable_release(ht);
            assert!(test_reclaim_state(ht).is_some_and(|(p, _)| p));
            test_drop_registry();
            while inbox.pop().is_some() {}
            assert_eq!(inbox.run_bytes(), 0, "teardown discharges the pin");
            assert!(!test_marked_contains(ht));
        }
    }

    // --- Exactly-once proptest (the content oracle, §9.3) ---------------------------------

    use proptest::prelude::*;

    #[derive(Debug, Clone)]
    enum Op {
        Set {
            f: Vec<u8>,
            v: Vec<u8>,
            e: Mstime,
            second: bool,
        },
        Del {
            f: Vec<u8>,
            second: bool,
        },
        Expire {
            f: Vec<u8>,
            e: Mstime,
            second: bool,
        },
        Pop {
            f: Vec<u8>,
            second: bool,
        },
        Pump,
        /// Pump with an already-passed deadline (§9.3, 1c): partials stay
        /// open across tiny-budget pumps and are interrupted by later ops.
        PumpTiny,
        /// R3: drain both inboxes (writer model), so a large completed item
        /// no longer keeps the CLONE_AHEAD gate closed for the rest of the
        /// ops.
        Drain,
        /// MEDIUM-3: delete a scan run (first `n` keys in model order).
        ScanDelete {
            n: usize,
        },
        /// MEDIUM-3: delete a strided bulk sample (up to `n` keys).
        BulkDelete {
            n: usize,
        },
        /// MEDIUM-3: insert `n` fresh fields (may expand/rehash mid-clone).
        Overfill {
            base: u64,
            n: usize,
        },
        /// MEDIUM-3: attach a second table to the same run (once; later
        /// occurrences are no-ops, and none fire after an abort).
        AttachSecond,
        /// MEDIUM-3: abort the run (materialised at most once per case).
        AbortRun,
        /// MEDIUM-3: release the second table while marked (no-op when none).
        ReleaseSecond,
        /// Step 1d: release the main table mid-run. If the clone is still
        /// open this first tries to expose an open partial (1d-ii M-c), then
        /// adopts it; the reclaim walk finishes the record.
        Release,
    }

    fn arb_field() -> impl Strategy<Value = Vec<u8>> {
        prop::collection::vec(b'a'..=b'f', 1..6)
    }

    /// C2: splitmix64 mixing, used to fill Miri-profile values from one seed
    /// so proptest need not build a per-byte value tree.
    #[cfg(miri)]
    fn splitmix64(mut z: u64) -> u64 {
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// C2: `n` bytes from `seed`, at most 16 splitmix64 words (`n <= 128`).
    #[cfg(miri)]
    fn splitmix_bytes(seed: u64, n: usize) -> Vec<u8> {
        let mut v = Vec::with_capacity(n);
        let mut i = 0u64;
        while v.len() < n {
            let state = seed.wrapping_add(i.wrapping_mul(0x9E37_79B9_7F4A_7C15));
            let bytes = splitmix64(state).to_le_bytes();
            let take = (n - v.len()).min(8);
            v.extend_from_slice(&bytes[..take]);
            i += 1;
        }
        v
    }

    /// C2: Miri large values are one memset plus an 8-byte distinct seed
    /// header, not `vec(any::<u8>())` (per-byte value trees are what made
    /// Miri unusably slow). The odd fill byte keeps the length non-trivial;
    /// the header keeps every value distinct.
    #[cfg(miri)]
    fn seeded_large(seed: u64, n: usize) -> Vec<u8> {
        let mut v = vec![(seed >> 56) as u8 | 1; n];
        v[..8].copy_from_slice(&seed.to_le_bytes());
        v
    }

    /// Small values (no partial). Under Miri a seed plus a length, filled by
    /// splitmix64, so no per-byte proptest trees.
    #[cfg(miri)]
    fn arb_small_value() -> impl Strategy<Value = Vec<u8>> {
        (any::<u64>(), 0..128usize).prop_map(|(seed, n)| splitmix_bytes(seed, n))
    }

    #[cfg(not(miri))]
    fn arb_small_value() -> impl Strategy<Value = Vec<u8>> {
        prop::collection::vec(any::<u8>(), 0..128)
    }

    /// 1c large values: ≥ 64 KiB, so every one opens a partial on first
    /// copy (§2.4). Native uses 64 KiB to 1 MiB at ~1% weight; under Miri the
    /// "large" size shrinks to 64-72 KiB so partials still form cheaply
    /// (R3), built by one memset plus a seed header (C2).
    #[cfg(miri)]
    fn arb_large_value() -> impl Strategy<Value = Vec<u8>> {
        (any::<u64>(), 65536usize..=72 * 1024).prop_map(|(x, n)| seeded_large(x, n))
    }

    #[cfg(not(miri))]
    fn arb_large_value() -> impl Strategy<Value = Vec<u8>> {
        prop::collection::vec(any::<u8>(), 65536..=1048576)
    }

    /// Init-time huge values (R3). Native uses ≥ 512 KiB so a partial spans
    /// several 64 KiB copy steps and stays open across ops; Miri uses
    /// 64-72 KiB seeded values (C2), so the originals are cheap (with several
    /// huges sharing a chain, `continue_after` still leaves a fresh partial
    /// open).
    #[cfg(miri)]
    fn arb_init_large_value() -> impl Strategy<Value = Vec<u8>> {
        (any::<u64>(), 65536usize..=72 * 1024).prop_map(|(x, n)| seeded_large(x, n))
    }

    #[cfg(not(miri))]
    fn arb_init_large_value() -> impl Strategy<Value = Vec<u8>> {
        prop::collection::vec(any::<u8>(), 512 * 1024..=1024 * 1024)
    }

    /// 4c fix round 1 item 8: the oracle mid-size class. Natively 20-60 KiB,
    /// under Miri 4-15 KiB, at a low weight: below `PARTIAL_MIN_LEN`, so it
    /// only opens a partial through the check-before (an accumulated step).
    #[cfg(miri)]
    fn arb_mid_value() -> impl Strategy<Value = Vec<u8>> {
        (any::<u64>(), 4 * 1024usize..=15 * 1024).prop_map(|(x, n)| seeded_large(x, n))
    }

    #[cfg(not(miri))]
    fn arb_mid_value() -> impl Strategy<Value = Vec<u8>> {
        prop::collection::vec(any::<u8>(), 20 * 1024..=60 * 1024)
    }

    /// Large-value weight in per-mille (Miri profile: 0). Read per case so
    /// the PC 500-op Miri run can lower it through the environment.
    fn large_per_mille() -> u32 {
        std::env::var("VIEW_PROPTEST_LARGE_PER_MILLE")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(10)
            .min(1000)
    }

    fn arb_value() -> impl Strategy<Value = Vec<u8>> {
        let pm = large_per_mille();
        // 4c fix round 1 item 8: a low-weight mid-size class, so a step that
        // already copied bytes can open a partial on a sub-64 KiB entry.
        let mid = 20u32;
        if pm == 0 {
            prop_oneof![(1000 - mid) => arb_small_value(), mid => arb_mid_value()].boxed()
        } else if pm >= 1000 - mid {
            prop_oneof![(1000 - mid) => arb_large_value(), mid => arb_mid_value()].boxed()
        } else {
            prop_oneof![
                (1000 - pm - mid) => arb_small_value(),
                pm => arb_large_value(),
                mid => arb_mid_value(),
            ]
            .boxed()
        }
    }

    /// MEDIUM-3 bulk-shape generator: typical small storms, bulk-tiny storms
    /// (200-500 small fields), and a huge-heavy shape (2-6 large fields plus
    /// smalls, so partials and same-slot touches are near-guaranteed).
    ///
    /// C2: the bulk-tiny shape is 200-500 fields natively but 30-60 under
    /// Miri, so a case no longer builds hundreds of small value trees; it
    /// still forms multi-entry chains and overfill rehashes.
    #[cfg(miri)]
    const BULK_TINY: std::ops::RangeInclusive<usize> = 30..=60;
    #[cfg(not(miri))]
    const BULK_TINY: std::ops::RangeInclusive<usize> = 200..=500;

    /// R3: the large-value knob reaches the initial shape too. The Miri
    /// profile may set 0 per-mille to shrink post-attach Set values; the
    /// huge-heavy init shape stays (3/9), and `arb_large_value` is 64-72 KiB
    /// under Miri, so partials form cheaply.
    fn arb_init() -> impl Strategy<Value = Vec<(Vec<u8>, Vec<u8>, Mstime)>> {
        let huge_w = if large_per_mille() == 0 { 6 } else { 7 };
        prop_oneof![
            2 => prop::collection::vec((arb_field(), arb_small_value(), arb_expiry()), 0..40),
            1 => prop::collection::vec((arb_field(), arb_small_value(), arb_expiry()), BULK_TINY),
            // 4c fix round 1 item 8: a mid-size chain shape. Several sub-64 KiB
            // entries in one table accumulate over a step, so the check-before
            // opens partials on entries below PARTIAL_MIN_LEN.
            2 => prop::collection::vec(
                (arb_field(), arb_mid_value(), arb_expiry()),
                if cfg!(miri) { 12..24 } else { 24..48 },
            ),
            huge_w => (
                prop::collection::vec((arb_field(), arb_init_large_value(), arb_expiry()), 2..7),
                prop::collection::vec((arb_field(), arb_small_value(), arb_expiry()), 0..12),
            )
                // Huge fields first, so the first tiny pumps open partials
                // early and they are interrupted by later ops.
                .prop_map(|(huge, small)| [huge, small].concat()),
        ]
    }

    fn arb_expiry() -> impl Strategy<Value = Mstime> {
        prop_oneof![9 => Just(EXPIRY_NONE), 1 => Just(9_999_999_999i64),]
    }

    fn arb_op() -> impl Strategy<Value = Op> {
        prop_oneof![
            4 => (arb_field(), arb_value(), arb_expiry(), any::<bool>())
                .prop_map(|(f, v, e, second)| Op::Set { f, v, e, second }),
            2 => (arb_field(), any::<bool>()).prop_map(|(f, second)| Op::Del { f, second }),
            1 => (arb_field(), arb_expiry(), any::<bool>())
                .prop_map(|(f, e, second)| Op::Expire { f, e, second }),
            1 => (arb_field(), any::<bool>()).prop_map(|(f, second)| Op::Pop { f, second }),
            1 => Just(Op::Pump),
            8 => Just(Op::PumpTiny),
            2 => Just(Op::Drain),
            1 => (1..8usize).prop_map(|n| Op::ScanDelete { n }),
            1 => (1..8usize).prop_map(|n| Op::BulkDelete { n }),
            1 => (any::<u64>(), 20..150usize).prop_map(|(base, n)| Op::Overfill { base, n }),
            1 => Just(Op::AttachSecond),
            1 => Just(Op::ReleaseSecond),
            1 => Just(Op::Release),
        ]
    }

    fn proptest_config() -> ProptestConfig {
        let cases = std::env::var("VIEW_PROPTEST_CASES")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(32);
        // No failure-persistence file: it calls `getcwd`, which Miri denies
        // under isolation.
        #[cfg(miri)]
        {
            // C2: scalar RNG under Miri. The default ChaCha SSE2 path is
            // emulated intrinsic by intrinsic and dominates the run time.
            ProptestConfig {
                cases,
                failure_persistence: None,
                rng_algorithm: proptest::test_runner::RngAlgorithm::XorShift,
                ..ProptestConfig::default()
            }
        }
        #[cfg(not(miri))]
        {
            ProptestConfig {
                cases,
                failure_persistence: None,
                ..ProptestConfig::default()
            }
        }
    }

    /// Max ops per proptest case (L5: the 500-op Miri run sets 500).
    fn proptest_max_ops() -> usize {
        std::env::var("VIEW_PROPTEST_MAX_OPS")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(300)
    }

    /// C1: the huge-case prelude, a pure function of the attach shape and
    /// the copy order. Always pump the first open partial to completion
    /// (`advance_partial`), then touch the next open partial (a same-slot
    /// resume at `off > 0`). A huge shape holds at least two huges, so the
    /// second half always finds a fresh partial. Returns which halves fired.
    #[cfg(test)]
    unsafe fn run_huge_prelude(
        ht: *mut Hashtable,
        tm: &mut TableMut<'_>,
        model: &mut std::collections::BTreeMap<Vec<u8>, (Vec<u8>, Mstime)>,
    ) -> (bool, bool) {
        unsafe {
            let before = test_cover_case_completions();
            for _ in 0..10_000 {
                if open_count() == 0 || test_cover_case_completions() > before {
                    break;
                }
                pump(Instant::now());
            }
            let completed = test_cover_case_completions() > before;
            let mut touched = false;
            for _ in 0..10_000 {
                if open_count() == 0 {
                    break;
                }
                if let Some(f) = test_partial_field(ht) {
                    let v = b"pre".to_vec();
                    h_set(tm, &f, &v, EXPIRY_NONE);
                    model.insert(f, (v, EXPIRY_NONE));
                    touched = true;
                    break;
                }
                pump(Instant::now());
            }
            (completed, touched)
        }
    }

    /// C1: the prelude choice does not depend on run order. Build the same
    /// huge shape twice and measure it once before and once after an
    /// identical filler shape. The old per-thread alternator gave the two
    /// measured runs different preludes; this test fails on that code.
    #[test]
    fn huge_prelude_choice_is_a_pure_function_of_the_input() {
        unsafe fn huge_prelude_table(ty: *mut HashtableType, seed: u8) -> *mut Hashtable {
            unsafe {
                hashtable_set_resize_policy(ResizePolicy::Allow);
                let ht = hashtable_create(ty);
                raw_h_set(ht, b"probe", b"p");
                let f1 = field_for_root(ht, 0, "pre-h1");
                let f2 = field_for_root(ht, 0, "pre-h2");
                let len = super::PARTIAL_MIN_LEN.max(super::PARTIAL_STEP_MAX + 1);
                raw_h_set(ht, &f1, &bigval(seed, len));
                raw_h_set(ht, &f2, &bigval(seed.wrapping_add(1), len));
                ht
            }
        }
        unsafe fn measure(seed: u8) -> (bool, bool) {
            unsafe {
                let mut ty = h_type();
                let ht = huge_prelude_table(&raw mut ty, seed);
                let inbox = attach_ht(ht, false);
                let mut tm = TableMut::__mint(ht);
                let mut model = std::collections::BTreeMap::new();
                let out = run_huge_prelude(ht, &mut tm, &mut model);
                pump_until_drained_collect(&[&inbox]);
                assert_eq!(open_count(), 0);
                hashtable_set_resize_policy(ResizePolicy::Allow);
                hashtable_release(ht);
                out
            }
        }
        unsafe {
            // Same measured shape (0x40), different run orders: filler first
            // vs filler last. Both must make the same two choices.
            let measured_after = measure(0x40);
            let _filler_after = measure(0x41);
            let _filler_before = measure(0x51);
            let measured_before = measure(0x40);
            assert_eq!(
                measured_after, measured_before,
                "the prelude choice must not depend on how many huge cases ran before"
            );
            assert!(
                measured_after.0 && measured_after.1,
                "a huge case must both advance-complete and touch-resume (got {measured_after:?})"
            );
        }
    }

    /// Second clone of the same run (MEDIUM-3 AttachSecond/ReleaseSecond).
    struct Second<'t> {
        ht: *mut Hashtable,
        tm: TableMut<'t>,
        model: std::collections::BTreeMap<Vec<u8>, (Vec<u8>, Mstime)>,
        inbox: Arc<super::CloneInbox>,
        frozen: Vec<(Vec<u8>, Vec<u8>, Mstime)>,
        live: bool,
    }

    proptest! {
        #![proptest_config(proptest_config())]
        /// Every attach-time entry is emitted exactly once, as its pre-image;
        /// the live tables equal the post-image models; all counters return.
        /// MEDIUM-3 + 1c: scan/bulk deletes, overfill, a second attach, abort
        /// and release, bulk shapes, 64 KiB-1 MiB fields and tiny-budget
        /// pumps. The abort fires at most once per case (materialised below).
        #[test]
        fn proptest_exactly_once(
            init in arb_init(),
            mut ops in prop::collection::vec(arb_op(), 0..proptest_max_ops()),
            abort_at in prop_oneof![3 => Just(None), 1 => (0..512usize).prop_map(Some)],
            policy_avoid in any::<bool>(),
            reclaim_fixture in any::<bool>(),
        ) {
            unsafe {
                use super::super::{ResizePolicy, hashtable_set_resize_policy};
                hashtable_set_resize_policy(if policy_avoid { ResizePolicy::Avoid } else { ResizePolicy::Allow });
                if let Some(i) = abort_at {
                    ops.insert(i.min(ops.len()), Op::AbortRun);
                }
                // R3: aim a deterministic quarter of the field ops at fields
                // that exist at attach, so a touch lands on a root whose
                // partial may be open (and on the huge fields themselves).
                if !init.is_empty() {
                    for (i, op) in ops.iter_mut().enumerate() {
                        if i % 4 == 0 {
                            let f = init[(i * 7 + 3) % init.len()].0.clone();
                            match op {
                                Op::Set { f: dst, .. }
                                | Op::Del { f: dst, .. }
                                | Op::Expire { f: dst, .. }
                                | Op::Pop { f: dst, .. } => *dst = f,
                                _ => {}
                            }
                        }
                    }
                }
                let run = next_run_id();
                let mut ty = h_type();
                let ht = hashtable_create(&raw mut ty);
                let mut ty2 = h_type();
                let mut fty = h_type();
                // R3 coverage: per-case counters, folded into the running
                // totals at the end of the run. Reset before the M-c fixture,
                // which runs its reclaim walk during setup.
                test_cover_reset_case();
                // 1d-ii M-c: half the cases reclaim a table whose partial was
                // open at adopt. The fixture is attached (and therefore head)
                // before the main table, pumped to a partial, adopted, and
                // drained, so the reclaim walk resumes the partial without
                // disturbing the main case.
                if reclaim_fixture {
                    let fht = hashtable_create(&raw mut fty);
                    let flen = if cfg!(miri) { 72 * 1024 } else { 300 * 1024 };
                    raw_h_set(fht, b"m-c-fixture", &bigval(0xF1, flen));
                    let finbox = attach(fht, run, head(1, false));
                    for _ in 0..10_000 {
                        if test_partial(fht).is_some() {
                            break;
                        }
                        pump(Instant::now());
                    }
                    hashtable_release(fht);
                    pump_until_drained();
                    drop(finbox);
                    prop_assert_eq!(open_count(), 0);
                }
                let mut model: std::collections::BTreeMap<Vec<u8>, (Vec<u8>, Mstime)> =
                    std::collections::BTreeMap::new();
                {
                    let mut tm = TableMut::__mint(ht);
                    for (f, v, e) in &init {
                        h_set(&mut tm, f, v, *e);
                        model.insert(f.clone(), (v.clone(), *e));
                    }
                }
                // Frozen oracle: the attach-time pre-image.
                let frozen: Vec<(Vec<u8>, Vec<u8>, Mstime)> = model
                    .iter()
                    .map(|(f, (v, e))| (f.clone(), v.clone(), *e))
                    .collect();
                let inbox = attach(ht, run, head(model.len(), true));
                prop_assert_eq!(inbox.head().len, frozen.len());
                let mut tm = TableMut::__mint(ht);
                let mut second: Option<Second> = None;
                let mut aborted = false;
                // Step 1d: once `Op::Release` adopts the main table it is
                // unreachable, so main-targeted ops are skipped.
                let mut main_live = true;
                // Exercise the touch-resume path deterministically when the
                // attach shape can form a partial, before the random ops can
                // delete the huge fields or seal the clone.
                if init
                    .iter()
                    .any(|(_, v, _)| v.len() >= super::PARTIAL_MIN_LEN)
                {
                    // C1: every huge case runs the same prelude (complete the
                    // first partial, then touch the next one), independent of
                    // how many cases ran before. The huge shape has at least
                    // two huges.
                    run_huge_prelude(ht, &mut tm, &mut model);
                }
                let mut early_main: Vec<HashRecord> = Vec::new();
                let mut early_second: Vec<HashRecord> = Vec::new();
                let second_live = |second: &Option<Second>| {
                    second.as_ref().is_some_and(|s| s.live)
                };
                for op in &ops {
                    match op {
                        Op::Set { f, v, e, second: s2 } => {
                            if *s2 && second_live(&second) {
                                let s = second.as_mut().unwrap();
                                h_set(&mut s.tm, f, v, *e);
                                s.model.insert(f.clone(), (v.clone(), *e));
                            } else if main_live {
                                h_set(&mut tm, f, v, *e);
                                model.insert(f.clone(), (v.clone(), *e));
                            }
                        }
                        Op::Del { f, second: s2 } => {
                            if *s2 && second_live(&second) {
                                let s = second.as_mut().unwrap();
                                if h_del(&mut s.tm, f) {
                                    s.model.remove(f);
                                }
                            } else if main_live && h_del(&mut tm, f) {
                                model.remove(f);
                            }
                        }
                        Op::Expire { f, e, second: s2 } => {
                            if *s2 && second_live(&second) {
                                let s = second.as_mut().unwrap();
                                if h_set_expire(&mut s.tm, f, *e)
                                    && let Some(slot) = s.model.get_mut(f)
                                {
                                    slot.1 = *e;
                                }
                            } else if main_live
                                && h_set_expire(&mut tm, f, *e)
                                && let Some(slot) = model.get_mut(f)
                            {
                                slot.1 = *e;
                            }
                        }
                        Op::Pop { f, second: s2 } => {
                            if *s2 && second_live(&second) {
                                let s = second.as_mut().unwrap();
                                if h_pop(&mut s.tm, f) {
                                    s.model.remove(f);
                                }
                            } else if main_live && h_pop(&mut tm, f) {
                                model.remove(f);
                            }
                        }
                        Op::Pump => {
                            pump(Instant::now() + Duration::from_millis(5));
                        }
                        Op::PumpTiny => {
                            pump(Instant::now());
                        }
                        Op::Drain => {
                            // Writer model: pop and decode both inboxes so a
                            // completed item no longer holds CLONE_AHEAD shut.
                            early_main.extend(drain_hash(&inbox));
                            if let Some(s) = second.as_ref()
                                && s.live
                            {
                                early_second.extend(drain_hash(&s.inbox));
                            }
                        }
                        Op::ScanDelete { n } => {
                            if !main_live {
                                continue;
                            }
                            let victims: Vec<Vec<u8>> =
                                model.keys().take(*n).cloned().collect();
                            for f in victims {
                                if h_del(&mut tm, &f) {
                                    model.remove(&f);
                                }
                            }
                        }
                        Op::BulkDelete { n } => {
                            if !main_live {
                                continue;
                            }
                            let victims: Vec<Vec<u8>> =
                                model.keys().step_by(2).take(*n).cloned().collect();
                            for f in victims {
                                if h_del(&mut tm, &f) {
                                    model.remove(&f);
                                }
                            }
                        }
                        Op::Overfill { base, n } => {
                            if !main_live {
                                continue;
                            }
                            for i in 0..*n {
                                let f = format!("ov-{base:016x}-{i:03}").into_bytes();
                                h_set(&mut tm, &f, b"v", EXPIRY_NONE);
                                model.insert(f, (b"v".to_vec(), EXPIRY_NONE));
                            }
                        }
                        Op::AttachSecond => {
                            if aborted || second.is_some() {
                                continue;
                            }
                            let ht2 =
                                hashtable_create(&raw mut ty2);
                            let mut m2 = std::collections::BTreeMap::new();
                            {
                                let mut tm = TableMut::__mint(ht2);
                                for i in 0..20 {
                                    let f = format!("s2-{i:02}").into_bytes();
                                    h_set(&mut tm, &f, b"w", EXPIRY_NONE);
                                    m2.insert(f, (b"w".to_vec(), EXPIRY_NONE));
                                }
                            }
                            let frozen2: Vec<(Vec<u8>, Vec<u8>, Mstime)> = m2
                                .iter()
                                .map(|(f, (v, e))| (f.clone(), v.clone(), *e))
                                .collect();
                            let inbox2 = attach(ht2, run, head(m2.len(), true));
                            prop_assert_eq!(inbox2.head().len, frozen2.len());
                            second = Some(Second {
                                ht: ht2,
                                tm: TableMut::__mint(ht2),
                                model: m2,
                                inbox: inbox2,
                                frozen: frozen2,
                                live: true,
                            });
                        }
                        Op::AbortRun => {
                            if !aborted {
                                aborted = true;
                                abort_run(run);
                            }
                        }
                        Op::ReleaseSecond => {
                            if second.as_mut().is_some_and(|s| s.live) {
                                // Marked release while the clone is open
                                // (§3.1(4), 1d): adopt it; the reclaim walk
                                // finishes the record and frees the table.
                                let s = second.as_mut().unwrap();
                                s.live = false;
                                hashtable_release(s.ht);
                            }
                        }
                        Op::Release => {
                            if main_live {
                                // 1d-ii M-c: try to expose an open partial
                                // first, so the adopt resumes it in reclaim.
                                for _ in 0..10_000 {
                                    if test_partial(ht).is_some()
                                        || test_reclaim_state(ht).is_none()
                                    {
                                        break;
                                    }
                                    pump(Instant::now());
                                }
                                main_live = false;
                                hashtable_release(ht);
                            }
                        }
                    }
                }
                // The witness mints hold no live handles across the drain
                // (every op's handles drop inside the op). Drain as we pump,
                // as the writer does: a completed 1 MiB partial alone can
                // reach `CLONE_AHEAD` and would otherwise wedge the pump.
                let inboxes: Vec<&Arc<super::CloneInbox>> = {
                    let mut v = vec![&inbox];
                    if let Some(s) = second.as_ref() {
                        v.push(&s.inbox);
                    }
                    v
                };
                let mut collected = pump_until_drained_collect(&inboxes);
                let mut main_got = early_main;
                main_got.extend(collected.remove(0));
                let mut second_got = if second.is_some() {
                    let mut v = early_second;
                    v.extend(collected.remove(0));
                    Some(v)
                } else {
                    None
                };
                // R3 coverage floor, measured after the whole run (including
                // the writer-style drain): at least 25% of cases must exercise
                // a touch-resume of an open partial and a completed
                // `advance_partial`, or 1c can silently lose coverage.
                let cov = test_cover_end_case();
                let want_cases = proptest_config().cases as usize;
                if cov.cases == want_cases {
                    eprintln!(
                        "1c coverage: touch-resume {}/{}, advance completion {}/{}, adopt {}/{}, reclaim-partial {}/{}, small-partial-opens {}",
                        cov.cases_with_touch_resume,
                        cov.cases,
                        cov.cases_with_completion,
                        cov.cases,
                        cov.cases_with_adopt,
                        cov.cases,
                        cov.cases_with_reclaim_partial,
                        cov.cases,
                        cov.small_partial_opens
                    );
                }
                // C2: below 16 cases the floors are binomially fragile, and
                // the Miri gate must fail on UB, not on a coverage flake.
                if cov.cases == want_cases && cov.cases >= 16 {
                    prop_assert!(
                        cov.cases_with_touch_resume * 4 >= cov.cases,
                        "touch-resume coverage {} of {} cases is below 25%",
                        cov.cases_with_touch_resume,
                        cov.cases
                    );
                    prop_assert!(
                        cov.cases_with_completion * 4 >= cov.cases,
                        "advance_partial completion coverage {} of {} cases is below 25%",
                        cov.cases_with_completion,
                        cov.cases
                    );
                    // L3: `Op::Release` must actually adopt in at least 10%
                    // of cases; otherwise the proptest can pass while never
                    // exercising adopt/reclaim (an already sealed/aborted
                    // clone frees normally).
                    prop_assert!(
                        cov.cases_with_adopt * 10 >= cov.cases,
                        "adopt coverage {} of {} cases is below 10%",
                        cov.cases_with_adopt,
                        cov.cases
                    );
                    // 1d-ii M-c: reclaim must resume an already-open partial
                    // in at least 10% of cases (the M1 cross-slot path).
                    prop_assert!(
                        cov.cases_with_reclaim_partial * 10 >= cov.cases,
                        "reclaim-partial coverage {} of {} cases is below 10%",
                        cov.cases_with_reclaim_partial,
                        cov.cases
                    );
                    // 4c fix round 1 item 8: the mid-size class must actually
                    // open a partial below PARTIAL_MIN_LEN natively; removing
                    // the check-before drives this to 0.
                    #[cfg(not(miri))]
                    prop_assert!(
                        cov.small_partial_opens >= 1,
                        "no sub-PARTIAL_MIN_LEN partial opened (check-before lost)"
                    );
                }
                prop_assert_eq!(open_count(), 0);
                // 1. Records equal the frozen pre-images (order-free). A
                // sealed inbox always holds the complete record — even when
                // the run aborted afterwards (the clone sealed first). An
                // aborted-while-open inbox is dead instead.
                if inbox.is_sealed() {
                    let mut got = std::mem::take(&mut main_got);
                    got.sort();
                    let mut want: Vec<(Vec<u8>, Vec<u8>, Option<Mstime>)> = frozen
                        .iter()
                        .map(|(f, v, e)| (f.clone(), v.clone(), Some(*e)))
                        .collect();
                    want.sort();
                    prop_assert_eq!(got, want);
                } else {
                    prop_assert!(inbox.is_aborted());
                }
                // 2. The live table equals the post-image model (unless
                // `Op::Release` adopted it; then the record assertion above
                // is the oracle and the table is already gone).
                if main_live {
                    prop_assert_eq!(hashtable_size(ht), model.len());
                    for (f, (v, e)) in &model {
                        let k = tmp_key(f);
                        let mut found: *const c_void = std::ptr::null();
                        prop_assert!(hashtable_find(ht, k.0 as *const c_void, Some(&mut found)));
                        let entry = found as *const Entry;
                        prop_assert_eq!(&entry::entry_get_value_bytes(entry).to_vec(), v);
                        prop_assert_eq!(entry::entry_get_expiry(entry), *e);
                    }
                }
                if let Some(s) = second.as_ref() {
                    if s.live {
                        if s.inbox.is_sealed() {
                            let mut got2 = second_got.take().expect("collected second record");
                            got2.sort();
                            let mut want2: Vec<(Vec<u8>, Vec<u8>, Option<Mstime>)> =
                                s.frozen
                                    .iter()
                                    .map(|(f, v, e)| (f.clone(), v.clone(), Some(*e)))
                                    .collect();
                            want2.sort();
                            prop_assert_eq!(got2, want2);
                        } else {
                            prop_assert!(s.inbox.is_aborted());
                        }
                        prop_assert_eq!(hashtable_size(s.ht), s.model.len());
                        for (f, (v, e)) in &s.model {
                            let k = tmp_key(f);
                            let mut found: *const c_void = std::ptr::null();
                            prop_assert!(hashtable_find(
                                s.ht,
                                k.0 as *const c_void,
                                Some(&mut found)
                            ));
                            let entry = found as *const Entry;
                            prop_assert_eq!(&entry::entry_get_value_bytes(entry).to_vec(), v);
                            prop_assert_eq!(entry::entry_get_expiry(entry), *e);
                        }
                    } else {
                        // Released mid-case: the inbox is sealed (released
                        // after a pump sealed it) or aborted (released while
                        // open). A sealed release still holds the complete
                        // record.
                        prop_assert!(s.inbox.is_sealed() || s.inbox.is_aborted());
                        if s.inbox.is_sealed() {
                            let mut got2 = second_got.take().expect("collected second record");
                            got2.sort();
                            let mut want2: Vec<(Vec<u8>, Vec<u8>, Option<Mstime>)> =
                                s.frozen
                                    .iter()
                                    .map(|(f, v, e)| (f.clone(), v.clone(), Some(*e)))
                                    .collect();
                            want2.sort();
                            prop_assert_eq!(got2, want2);
                        }
                    }
                }
                // 3. All clone charges are discharged (per-run counters hit
                // 0, which is exactly the alloc-acct SnapshotBuffer balance
                // for this run: every Charge discharges both together).
                // Queued items are discarded first (2a `discard_queued`
                // shape), so aborted inboxes reach 0 too.
                while inbox.pop().is_some() {}
                prop_assert_eq!(inbox.run_bytes(), 0);
                if let Some(s) = second.as_ref() {
                    while s.inbox.pop().is_some() {}
                    prop_assert_eq!(s.inbox.run_bytes(), 0);
                }
                // The registry and the cold-path MARKED map hold none of
                // this case's tables. L5: once a table has been released and
                // freed, the allocator may reuse its address for another
                // table (e.g. `AttachSecond`), so only a still-live table's
                // mark is meaningful.
                if main_live {
                    prop_assert!(!test_marked_contains(ht));
                }
                if second.as_ref().is_some_and(|s| s.live) {
                    prop_assert!(!test_marked_contains(second.as_ref().unwrap().ht));
                }
                hashtable_set_resize_policy(ResizePolicy::Allow);
                if main_live {
                    hashtable_release(ht);
                }
                if second.as_ref().is_some_and(|s| s.live) {
                    hashtable_release(second.as_ref().unwrap().ht);
                }
                prop_assert_eq!(open_count(), 0);
            }
        }
    }

    // -----------------------------------------------------------------------------------
    // ADR-0010 (c) step 4e-2b fix1: in-process gate benches (G2b, G10-step).
    //
    // `#[test] #[ignore]` entries run in release by `scripts/adr10-4e2b.sh`. Every
    // threshold that the gate-spec defines is read from the spec file passed with
    // `--spec` (`ADR10_SPEC`); the path is required. G10 evaluates exactly the YAML
    // `formulas.g10_invariant` and `cells.G10.ceiling_trigger`; G2b measures every
    // ladder/sweep point and emits the raw per-rep points, because the rig computes
    // `n_max`, `sigma_max_mb`, `e_max_mib` and the gating at import (v8.1).
    //
    // No production behaviour is touched: the only seams are the existing `cfg(test)`
    // ones and the `CopyStepTimer` probe.
    // -----------------------------------------------------------------------------------

    use super::super::{
        hashtable_buckets, hashtable_gen_hash_function, hashtable_longest_bucket_chain,
        hashtable_rehash_microseconds, hashtable_set_hash_function_seed,
    };
    use super::PolicyHold;
    use std::collections::BTreeMap;

    const ADR10_SEED: [u8; 16] = [
        0x10, 0x2b, 0x4e, 0x2b, 0x00, 0x0b, 0xad, 0x10, 0x4e, 0x2b, 0xca, 0xfe, 0xba, 0xbe, 0x0b,
        0x01,
    ];

    // --- environment and the gate-spec reader -------------------------------------------

    fn bn_env(name: &str) -> Option<String> {
        std::env::var(name).ok().filter(|s| !s.is_empty())
    }

    fn bn_env_f64(name: &str) -> Option<f64> {
        bn_env(name).map(|s| s.parse().expect("numeric env value"))
    }

    fn bn_env_usize(name: &str) -> Option<usize> {
        bn_env(name).map(|s| s.parse().expect("integer env value"))
    }

    fn bn_flag(name: &str) -> bool {
        matches!(
            bn_env(name).as_deref(),
            Some("1") | Some("true") | Some("yes")
        )
    }

    fn bn_scalar(raw: &str) -> String {
        let v = match raw.find(" #") {
            Some(i) => &raw[..i],
            None => raw,
        };
        let v = v.trim();
        let v = v
            .strip_prefix('\'')
            .and_then(|s| s.strip_suffix('\''))
            .unwrap_or(v);
        let v = v
            .strip_prefix('"')
            .and_then(|s| s.strip_suffix('"'))
            .unwrap_or(v);
        v.trim().to_string()
    }

    /// Minimal block-YAML reader: everything before the first `:` is a key, the
    /// indentation defines nesting, and a non-empty value is recorded at the dotted
    /// path. Block-list entries (`- value`) are recorded as `<path>.<index>` so the
    /// benches can read every ladder from the spec. Inline maps are ignored; only
    /// simple scalars are read. This is enough for the numeric gate-spec keys the
    /// benches need, without a YAML crate.
    fn bn_spec(path: &str) -> BTreeMap<String, String> {
        let text =
            std::fs::read_to_string(path).unwrap_or_else(|e| panic!("read gate spec {path}: {e}"));
        let mut map = BTreeMap::new();
        let mut stack: Vec<(usize, String)> = Vec::new();
        let mut list_counters: BTreeMap<String, usize> = BTreeMap::new();
        for line in text.lines() {
            let trimmed = line.trim_start();
            if trimmed.is_empty() || trimmed.starts_with('#') {
                continue;
            }
            let indent = line.len() - trimmed.len();
            if let Some(item) = trimmed.strip_prefix("- ") {
                // A block-list item belongs to the most recent `key:` (empty rest)
                // on the stack. It is not an indentation event, so do not pop.
                let mut full = String::new();
                for (_, k) in &stack {
                    full.push_str(k);
                    full.push('.');
                }
                let parent = full.trim_end_matches('.').to_string();
                if parent.is_empty() {
                    // A Markdown bullet outside the YAML blocks, not a spec list.
                    continue;
                }
                let n = list_counters.entry(parent.clone()).or_insert(0);
                map.insert(format!("{parent}.{n}"), bn_scalar(item));
                *n += 1;
                continue;
            }
            while let Some((i, _)) = stack.last() {
                if *i >= indent {
                    stack.pop();
                } else {
                    break;
                }
            }
            let Some((key, rest)) = trimmed.split_once(':') else {
                continue;
            };
            let key = key.trim();
            let rest = rest.trim();
            if rest.is_empty() {
                stack.push((indent, key.to_string()));
            } else {
                let mut full = String::new();
                for (_, k) in &stack {
                    full.push_str(k);
                    full.push('.');
                }
                full.push_str(key);
                map.insert(full, bn_scalar(rest));
            }
        }
        map
    }

    fn bn_spec_get<'a>(spec: &'a BTreeMap<String, String>, key: &str) -> &'a str {
        spec.get(key)
            .map(String::as_str)
            .unwrap_or_else(|| panic!("gate spec is missing {key}"))
    }

    fn bn_spec_u64(spec: &BTreeMap<String, String>, key: &str) -> u64 {
        bn_spec_get(spec, key)
            .parse()
            .unwrap_or_else(|_| panic!("gate spec {key} is not an integer"))
    }

    fn bn_spec_f64(spec: &BTreeMap<String, String>, key: &str) -> f64 {
        bn_spec_get(spec, key)
            .parse()
            .unwrap_or_else(|_| panic!("gate spec {key} is not a number"))
    }

    fn bn_spec_required() -> BTreeMap<String, String> {
        let path = bn_env("ADR10_SPEC")
            .expect("--spec / ADR10_SPEC is required (the gate spec is never guessed)");
        bn_spec(&path)
    }

    /// Every ladder the benches measure is read from the gate spec (ruling 5), never
    /// from a constant. A missing/empty list is a hard error.
    fn bn_spec_usize_list(spec: &BTreeMap<String, String>, key: &str) -> Vec<usize> {
        let mut out = Vec::new();
        let mut i = 0usize;
        while let Some(v) = spec.get(&format!("{key}.{i}")) {
            out.push(
                v.parse()
                    .unwrap_or_else(|_| panic!("gate spec {key}.{i} is not an integer")),
            );
            i += 1;
        }
        assert!(!out.is_empty(), "gate spec {key} is an empty list");
        out
    }

    fn bn_spec_bool_list(spec: &BTreeMap<String, String>, key: &str) -> Vec<bool> {
        let mut out = Vec::new();
        let mut i = 0usize;
        while let Some(v) = spec.get(&format!("{key}.{i}")) {
            out.push(match v.as_str() {
                "true" => true,
                "false" => false,
                other => panic!("gate spec {key}.{i} is not a bool: {other}"),
            });
            i += 1;
        }
        assert!(!out.is_empty(), "gate spec {key} is an empty list");
        out
    }

    /// An inline YAML integer list such as `chain_lengths: [8, 17, 34]`. The block
    /// reader keeps the whole bracketed scalar at the key, so it is split here.
    fn bn_spec_usize_inline(spec: &BTreeMap<String, String>, key: &str) -> Vec<usize> {
        let raw = bn_spec_get(spec, key).trim();
        let inner = raw
            .strip_prefix('[')
            .and_then(|s| s.strip_suffix(']'))
            .unwrap_or(raw);
        let out: Vec<usize> = inner
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| {
                s.parse()
                    .unwrap_or_else(|_| panic!("gate spec {key} has a non-integer: {s}"))
            })
            .collect();
        assert!(!out.is_empty(), "gate spec {key} is an empty list");
        out
    }

    /// The G2b method constants the gate spec v8.4 moved out of the code. Every one
    /// is read by name; none is defaulted, so a missing key is a hard error. The
    /// `--gate-spec`/`ADR10_SPEC` path is already required by `bn_spec_required`.
    struct BnFitRules {
        kappa_max: f64,
        chain_lengths: Vec<usize>,
        chain_length_tolerance_pct: f64,
        t_e_rel_se_max_pct: f64,
        cold_fault_fraction_min: f64,
        warm_fault_fraction_max: f64,
    }

    fn bn_fit_rules(spec: &BTreeMap<String, String>) -> BnFitRules {
        BnFitRules {
            kappa_max: bn_spec_f64(spec, "cells.G2b.fit_validity.kappa_max"),
            chain_lengths: bn_spec_usize_inline(spec, "cells.G2b.fit_validity.chain_lengths"),
            chain_length_tolerance_pct: bn_spec_f64(
                spec,
                "cells.G2b.fit_validity.chain_length_tolerance_pct",
            ),
            t_e_rel_se_max_pct: bn_spec_f64(spec, "cells.G2b.fit_validity.t_e_rel_se_max_pct"),
            cold_fault_fraction_min: bn_spec_f64(
                spec,
                "cells.G2b.sweep_axes.huge.freshness.cold_fault_fraction_min",
            ),
            warm_fault_fraction_max: bn_spec_f64(
                spec,
                "cells.G2b.sweep_axes.huge.freshness.warm_fault_fraction_max",
            ),
        }
    }

    /// The LLC size from `/sys` (Linux) or `ADR10_G2B_LLC_BYTES`.
    fn bn_llc_bytes() -> (u64, String) {
        if let Some(v) = bn_env_usize("ADR10_G2B_LLC_BYTES") {
            return (v as u64, "env".to_string());
        }
        let raw = std::fs::read_to_string("/sys/devices/system/cpu/cpu0/cache/index3/size")
            .expect("G2b needs ADR10_G2B_LLC_BYTES when index3/size is unreadable");
        let raw = raw.trim();
        let bytes = if let Some(k) = raw.strip_suffix('K') {
            k.parse::<u64>().expect("LLC K value") * 1024
        } else if let Some(m) = raw.strip_suffix('M') {
            m.parse::<u64>().expect("LLC M value") * 1024 * 1024
        } else {
            raw.parse::<u64>().expect("LLC bytes")
        };
        (
            bytes,
            "/sys/devices/system/cpu/cpu0/cache/index3/size".to_string(),
        )
    }

    fn bn_mem_available() -> Option<u64> {
        let info = std::fs::read_to_string("/proc/meminfo").ok()?;
        let kb = info.lines().find_map(|s| {
            s.strip_prefix("MemAvailable:")?
                .split_whitespace()
                .next()?
                .parse::<u64>()
                .ok()
        })?;
        Some(kb * 1024)
    }

    fn bn_refuse_low_memory(context: &str, need: u64) {
        if let Some(avail) = bn_mem_available()
            && avail < need + 300 * 1024 * 1024
        {
            panic!(
                "{context}: needs {need} B plus headroom, MemAvailable {avail} B is below the bench floor"
            );
        }
    }

    // --- deterministic fixtures ---------------------------------------------------------

    fn bn_splitmix(state: &mut u64) -> u64 {
        *state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = *state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn bn_base36_7(mut i: usize, out: &mut [u8], tag: u8) {
        debug_assert_eq!(out.len(), 8);
        out[0] = tag;
        for pos in (1..8).rev() {
            let d = (i % 36) as u8;
            out[pos] = if d < 10 { b'0' + d } else { b'a' + d - 10 };
            i /= 36;
        }
        assert_eq!(i, 0, "field/member index exceeds the seven base36 digits");
    }

    fn bn_fill_bytes(out: &mut [u8], tag: u8, i: usize) {
        let mut state = (i as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ u64::from(tag) << 56;
        for chunk in out.chunks_mut(8) {
            let word = bn_splitmix(&mut state).to_le_bytes();
            let n = chunk.len().min(8);
            chunk[..n].copy_from_slice(&word[..n]);
        }
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum BnShape {
        TinyHash,
        TinySet,
        Hash100b,
        Set100b,
        Bytes64k,
    }

    impl BnShape {
        fn is_set(self) -> bool {
            matches!(self, BnShape::TinySet | BnShape::Set100b)
        }
        fn member_bytes(self) -> usize {
            match self {
                BnShape::TinyHash | BnShape::Hash100b | BnShape::Bytes64k => 8,
                BnShape::TinySet => 8,
                BnShape::Set100b => 100,
            }
        }
        fn value_bytes(self) -> usize {
            match self {
                BnShape::TinyHash => 8,
                BnShape::TinySet => 0,
                BnShape::Hash100b => 100,
                BnShape::Set100b => 0,
                BnShape::Bytes64k => 64 * 1024,
            }
        }
        fn entry_bytes(self) -> usize {
            self.member_bytes() + self.value_bytes()
        }
        fn name(self) -> &'static str {
            match self {
                BnShape::TinyHash => "tiny-field hash",
                BnShape::TinySet => "tiny-member set",
                BnShape::Hash100b => "100B hash",
                BnShape::Set100b => "100B set",
                BnShape::Bytes64k => "64KiB-entry hash",
            }
        }
    }

    fn bn_key_into(shape: BnShape, i: usize, out: &mut [u8]) {
        match shape {
            BnShape::TinyHash | BnShape::Hash100b | BnShape::Bytes64k => bn_base36_7(i, out, b'f'),
            BnShape::TinySet => bn_base36_7(i, out, b'm'),
            BnShape::Set100b => {
                assert_eq!(out.len(), 100);
                bn_base36_7(i, &mut out[..8], b'm');
                bn_fill_bytes(&mut out[8..], b'm', i);
            }
        }
    }

    fn bn_key(shape: BnShape, i: usize) -> Vec<u8> {
        let mut key = vec![0u8; shape.member_bytes()];
        bn_key_into(shape, i, &mut key);
        key
    }

    fn bn_value_into(shape: BnShape, i: usize, out: &mut [u8]) {
        let len = shape.value_bytes();
        assert_eq!(out.len(), len);
        if len != 0 {
            bn_fill_bytes(out, b'v', i);
        }
    }

    fn bn_set_type() -> HashtableType {
        fn s_key(entry: *const c_void) -> *const c_void {
            entry
        }
        fn s_hash(key: *const c_void) -> u64 {
            unsafe {
                let s = key as *const u8;
                super::super::hashtable_gen_hash_function(std::slice::from_raw_parts(
                    s,
                    entry::sds_len(s),
                ))
            }
        }
        fn s_cmp(a: *const c_void, b: *const c_void) -> i32 {
            unsafe {
                let (a, b) = (a as *const u8, b as *const u8);
                let (la, lb) = (entry::sds_len(a), entry::sds_len(b));
                if la != lb {
                    return 1;
                }
                let (sa, sb) = (
                    std::slice::from_raw_parts(a, la),
                    std::slice::from_raw_parts(b, lb),
                );
                (sa != sb) as i32
            }
        }
        fn s_free(entry: *mut c_void) {
            unsafe { entry::sds_free_tmp(entry as *mut u8) };
        }
        HashtableType {
            entry_get_key: Some(s_key),
            hash_function: Some(s_hash),
            key_compare: Some(s_cmp),
            entry_destructor: Some(s_free),
            snapshot_item_len: Some(SetItem::item_len),
            snapshot_copy_range: Some(SetItem::copy_range),
            ..HashtableType::default()
        }
    }

    fn bn_type(shape: BnShape) -> HashtableType {
        if shape.is_set() {
            bn_set_type()
        } else {
            h_type()
        }
    }

    unsafe fn bn_insert(shape: BnShape, tm: &mut TableMut<'_>, key: &[u8], value: &[u8]) {
        unsafe {
            if shape.is_set() {
                let s = entry::sds_newlen_tmp(key);
                match hashtable_find_position_for_insert(tm, s as *mut c_void, Intent::Probe) {
                    Target::Vacant(pos) => {
                        hashtable_insert_at_position(tm, s as *mut c_void, &pos);
                    }
                    _ => {
                        entry::sds_free_tmp(s);
                        panic!("bench: duplicate set member");
                    }
                }
            } else {
                h_set(tm, key, value, entry::EXPIRY_NONE);
            }
        }
    }

    unsafe fn bn_srem(shape: BnShape, tm: &mut TableMut<'_>, member: &[u8]) -> bool {
        debug_assert!(shape.is_set());
        unsafe {
            let s = entry::sds_newlen_tmp(member);
            let removed = hashtable_delete(tm, s as *const c_void);
            entry::sds_free_tmp(s);
            removed
        }
    }

    /// Pre-size an empty table to exactly `buckets` (a power of two) and finish the
    /// expansion rehash. `buckets == 1` needs no pre-size (the first insert makes it).
    unsafe fn bn_expand_to(ht: *mut Hashtable, buckets: usize) {
        if buckets == 1 {
            return;
        }
        let s = ((buckets * 32 / 5).saturating_sub(1)).max(1);
        unsafe {
            assert!(hashtable_expand(ht, s), "bench: explicit expand");
            hashtable_rehash_microseconds(ht, u64::MAX);
            assert_eq!(
                hashtable_buckets(ht),
                buckets,
                "bench: pre-sized bucket count"
            );
            assert!(!is_rehashing(ht), "bench: the pre-size rehash settles");
        }
    }

    fn bn_next_pow2(n: usize) -> usize {
        if n <= 1 {
            return 1;
        }
        let mut p = 1usize;
        while p < n {
            p *= 2;
        }
        p
    }

    unsafe fn bn_key_of(shape: BnShape, entry: *const c_void) -> *const u8 {
        unsafe {
            if shape.is_set() {
                entry as *const u8
            } else {
                entry::entry_get_field(entry as *const Entry)
            }
        }
    }

    /// Build a settled table with `per_bucket * buckets` entries and return the
    /// per-root-bucket entry counts and one representative field/member per bucket.
    unsafe fn bn_build_fixed(
        shape: BnShape,
        buckets: usize,
        per_bucket: usize,
    ) -> (Box<HashtableType>, *mut Hashtable, Vec<usize>, Vec<Vec<u8>>) {
        let mut ty = Box::new(bn_type(shape));
        let ht = unsafe { hashtable_create(&mut *ty) };
        unsafe {
            hashtable_set_resize_policy(ResizePolicy::Allow);
            let mut tm = TableMut::__mint(ht);
            let mut key = vec![0u8; shape.member_bytes()];
            let mut value = vec![0u8; shape.value_bytes()];
            bn_key_into(shape, 0, &mut key);
            bn_value_into(shape, 0, &mut value);
            bn_insert(shape, &mut tm, &key, &value);
        }
        unsafe { bn_expand_to(ht, buckets) };
        let entries = per_bucket * buckets;
        {
            let _hold = PolicyHold::acquire();
            unsafe {
                let mut tm = TableMut::__mint(ht);
                let mut key = vec![0u8; shape.member_bytes()];
                let mut value = vec![0u8; shape.value_bytes()];
                for i in 1..entries {
                    bn_key_into(shape, i, &mut key);
                    bn_value_into(shape, i, &mut value);
                    bn_insert(shape, &mut tm, &key, &value);
                }
            }
        }
        unsafe {
            assert!(!is_rehashing(ht), "bench: 486% fill does not expand");
            assert_eq!(hashtable_buckets(ht), buckets);
            assert_eq!(hashtable_size(ht), entries);
        }
        let mut counts = vec![0usize; buckets];
        let mut first: Vec<Option<Vec<u8>>> = vec![None; buckets];
        let mask = (buckets - 1) as u64;
        unsafe {
            let mut it = HashtableIterator::zeroed();
            let it_p = &mut it as *mut HashtableIterator;
            hashtable_init_iterator(it_p, ht, 0);
            let mut e: *const c_void = std::ptr::null();
            while hashtable_next(it_p, Some(&mut e)) {
                let k = bn_key_of(shape, e);
                let len = entry::sds_len(k);
                let bytes = std::slice::from_raw_parts(k, len);
                let bucket = (hashtable_gen_hash_function(bytes) & mask) as usize;
                counts[bucket] += 1;
                if first[bucket].is_none() {
                    first[bucket] = Some(bytes.to_vec());
                }
            }
            hashtable_cleanup_iterator(it_p);
        }
        let first = first
            .into_iter()
            .map(|k| k.unwrap_or_default())
            .collect::<Vec<Vec<u8>>>();
        let _longest = unsafe { hashtable_longest_bucket_chain(ht) };
        (ty, ht, counts, first)
    }

    /// The bucket indices that hold at least one entry. A low fill (L = 8) leaves a
    /// few Poisson-empty buckets, so the sweeps pick only populated ones.
    fn bn_populated(counts: &[usize]) -> Vec<usize> {
        counts
            .iter()
            .enumerate()
            .filter_map(|(b, &c)| (c > 0).then_some(b))
            .collect()
    }

    /// `k` distinct candidates, freshly shuffled from a seeded RNG each call.
    fn bn_pick_buckets(rng: &mut u64, candidates: &[usize], k: usize) -> Vec<usize> {
        assert!(
            k <= candidates.len(),
            "bench: K exceeds the populated buckets"
        );
        let mut idx = candidates.to_vec();
        for i in 0..k {
            let j = i + (bn_splitmix(rng) as usize % (idx.len() - i));
            idx.swap(i, j);
        }
        idx.truncate(k);
        idx
    }

    /// One command that writes one field/member into each chosen chain; returns the
    /// command's captured bytes, capture time (us) and wall time.
    ///
    /// Each command gets a **fresh** snapshot run (attach) so the capture bits are
    /// clear and every chosen chain is copied again (Opus Q3: re-attach between
    /// reps). The clone is aborted rather than pumped: the bench measures the
    /// command's synchronous capture, and pumping an 8x-LLC table per rep would
    /// copy the whole table for no measurement gain.
    unsafe fn bn_touch_buckets(
        shape: BnShape,
        ht: *mut Hashtable,
        chosen: &[usize],
        first: &[Vec<u8>],
        value: &[u8],
    ) -> (u64, u64, Duration) {
        unsafe {
            let _inbox = attach_ht(ht, false);
            let (bytes, us, wall) = {
                let mut tm = TableMut::__mint(ht);
                reset_snapshot_metrics();
                l1_command_begin();
                let start = Instant::now();
                for &b in chosen {
                    if shape.is_set() {
                        assert!(
                            bn_srem(shape, &mut tm, &first[b]),
                            "bench: the chosen set member exists"
                        );
                    } else {
                        h_set(&mut tm, &first[b], value, entry::EXPIRY_NONE);
                    }
                }
                let wall = start.elapsed();
                l1_command_end();
                let m = snapshot_metrics();
                (m.l1_capture_max_bytes, m.l1_stall_max_us, wall)
            };
            abort_all();
            (bytes, us, wall)
        }
    }

    /// Restore the members a set command removed (outside the measured command).
    unsafe fn bn_readd_buckets(
        shape: BnShape,
        ht: *mut Hashtable,
        chosen: &[usize],
        first: &[Vec<u8>],
    ) {
        if !shape.is_set() {
            return;
        }
        unsafe {
            let mut tm = TableMut::__mint(ht);
            for &b in chosen {
                bn_insert(shape, &mut tm, &first[b], &[]);
            }
        }
    }

    /// Drain a clone as the writer does (pop the inbox) without releasing the table,
    /// so a fixed table can be attached again for the next rep.
    fn bn_drain_clone(inbox: &Arc<super::CloneInbox>) {
        let mut guard = 0u32;
        while open_count() > 0 {
            pump(Instant::now() + Duration::from_millis(5));
            while inbox.pop().is_some() {}
            guard += 1;
            assert!(guard < 10_000_000, "bench: clone did not seal");
        }
        assert_eq!(open_count(), 0, "bench: clone sealed");
    }

    fn bn_median(mut v: Vec<f64>) -> f64 {
        if v.is_empty() {
            return 0.0;
        }
        v.sort_by(|a, b| a.partial_cmp(b).unwrap());
        v[v.len() / 2]
    }

    fn bn_p999(values: &[u64]) -> u64 {
        if values.is_empty() {
            return 0;
        }
        let mut v = values.to_vec();
        v.sort_unstable();
        let idx = ((v.len() as f64) * 0.999).ceil() as usize;
        v[idx.saturating_sub(1).min(v.len() - 1)]
    }

    fn bn_opt(v: Option<f64>) -> String {
        match v {
            Some(x) if x.is_finite() => format!("{x:.6}"),
            _ => "null".to_string(),
        }
    }

    // --- least squares ------------------------------------------------------------------

    /// OLS for `y = a + t_c*K + t_e*N`; returns `(a, t_c, t_e)` and R².
    fn bn_ols3(points: &[(f64, f64, f64)]) -> Option<([f64; 3], f64)> {
        if points.len() < 3 {
            return None;
        }
        let mut m = [[0.0f64; 4]; 3];
        for &(k, n, y) in points {
            let x = [1.0, k, n];
            for i in 0..3 {
                for j in 0..3 {
                    m[i][j] += x[i] * x[j];
                }
                m[i][3] += x[i] * y;
            }
        }
        for col in 0..3 {
            let mut piv = col;
            for r in (col + 1)..3 {
                if m[r][col].abs() > m[piv][col].abs() {
                    piv = r;
                }
            }
            if m[piv][col].abs() < 1e-12 {
                return None;
            }
            m.swap(col, piv);
            let d = m[col][col];
            for v in &mut m[col][col..] {
                *v /= d;
            }
            for r in 0..3 {
                if r != col {
                    let f = m[r][col];
                    let pivot = m[col];
                    for (dst, p) in m[r][col..].iter_mut().zip(pivot[col..].iter()) {
                        *dst -= f * *p;
                    }
                }
            }
        }
        let coeff = [m[0][3], m[1][3], m[2][3]];
        let ybar = points.iter().map(|p| p.2).sum::<f64>() / points.len() as f64;
        let ss_tot: f64 = points.iter().map(|p| (p.2 - ybar).powi(2)).sum();
        let ss_res: f64 = points
            .iter()
            .map(|p| {
                let (k, n, y) = *p;
                let pred = coeff[0] + coeff[1] * k + coeff[2] * n;
                (y - pred).powi(2)
            })
            .sum();
        let r2 = if ss_tot == 0.0 {
            1.0
        } else {
            1.0 - ss_res / ss_tot
        };
        Some((coeff, r2))
    }

    /// Invert a 3x3 matrix by Gauss-Jordan with partial pivoting. `None` when the
    /// design is rank-deficient.
    fn bn_inv3(mut a: [[f64; 3]; 3]) -> Option<[[f64; 3]; 3]> {
        let mut inv = [[0.0f64; 3]; 3];
        for (i, row) in inv.iter_mut().enumerate() {
            row[i] = 1.0;
        }
        for col in 0..3 {
            let mut piv = col;
            for r in (col + 1)..3 {
                if a[r][col].abs() > a[piv][col].abs() {
                    piv = r;
                }
            }
            if a[piv][col].abs() < 1e-12 {
                return None;
            }
            a.swap(col, piv);
            inv.swap(col, piv);
            let d = a[col][col];
            for v in &mut a[col] {
                *v /= d;
            }
            for v in &mut inv[col] {
                *v /= d;
            }
            for r in 0..3 {
                if r == col {
                    continue;
                }
                let f = a[r][col];
                for c in 0..3 {
                    a[r][c] -= f * a[col][c];
                    inv[r][c] -= f * inv[col][c];
                }
            }
        }
        Some(inv)
    }

    /// OLS for `y = a + t_c*K + t_e*N`, returning `(coeff, r2, coeff_se)`. The
    /// standard error is `sqrt(SS_res/(n-3) * (X'X)^-1_ii)`; it is published for
    /// `t_c` and `t_e` so the rig can see how loosely the rate is identified.
    fn bn_ols3_full(points: &[(f64, f64, f64)]) -> Option<([f64; 3], f64, [f64; 3])> {
        if points.len() < 4 {
            return None;
        }
        let mut xtx = [[0.0f64; 3]; 3];
        let mut xty = [0.0f64; 3];
        for &(k, n, y) in points {
            let x = [1.0, k, n];
            for i in 0..3 {
                for j in 0..3 {
                    xtx[i][j] += x[i] * x[j];
                }
                xty[i] += x[i] * y;
            }
        }
        let inv = bn_inv3(xtx)?;
        let mut coeff = [0.0f64; 3];
        for i in 0..3 {
            for j in 0..3 {
                coeff[i] += inv[i][j] * xty[j];
            }
        }
        let ybar = points.iter().map(|p| p.2).sum::<f64>() / points.len() as f64;
        let ss_tot: f64 = points.iter().map(|p| (p.2 - ybar).powi(2)).sum();
        let ss_res: f64 = points
            .iter()
            .map(|p| {
                let (k, n, y) = *p;
                (y - (coeff[0] + coeff[1] * k + coeff[2] * n)).powi(2)
            })
            .sum();
        let r2 = if ss_tot == 0.0 {
            1.0
        } else {
            1.0 - ss_res / ss_tot
        };
        let dof = points.len() as f64 - 3.0;
        let var = if dof > 0.0 { ss_res / dof } else { f64::NAN };
        let se = [
            (var * inv[0][0]).sqrt(),
            (var * inv[1][1]).sqrt(),
            (var * inv[2][2]).sqrt(),
        ];
        Some((coeff, r2, se))
    }

    /// `n_source` (gate-spec v8.4): the fit uses the MEASURED N, and the nominal
    /// N is `K*L`. Returns `(N_for_fit, nominal_N, measured/nominal)` so the raw
    /// JSON can report the ratio per point.
    fn bn_n_source(measured_n: f64, l: usize, k: usize) -> (f64, f64, f64) {
        let nominal_n = (l * k) as f64;
        let ratio = if nominal_n > 0.0 {
            measured_n / nominal_n
        } else {
            f64::NAN
        };
        (measured_n, nominal_n, ratio)
    }

    /// VIF of each non-intercept column of `[1, K, N]`. With two centred
    /// regressors both VIFs are `1/(1-r^2)` where `r` is their correlation.
    fn bn_vif(points: &[(f64, f64, f64)]) -> Option<[f64; 2]> {
        if points.len() < 3 {
            return None;
        }
        let n = points.len() as f64;
        let kbar = points.iter().map(|p| p.0).sum::<f64>() / n;
        let nbar = points.iter().map(|p| p.1).sum::<f64>() / n;
        let mut skk = 0.0;
        let mut snn = 0.0;
        let mut skn = 0.0;
        for p in points {
            let dk = p.0 - kbar;
            let dn = p.1 - nbar;
            skk += dk * dk;
            snn += dn * dn;
            skn += dk * dn;
        }
        if skk <= 0.0 || snn <= 0.0 {
            return None;
        }
        let r = skn / (skk.sqrt() * snn.sqrt());
        let denom = 1.0 - r * r;
        if denom <= 0.0 || !denom.is_finite() {
            return Some([f64::INFINITY, f64::INFINITY]);
        }
        Some([1.0 / denom, 1.0 / denom])
    }

    /// Per-axis half-slope ratio (v8.1): split at the median of `axis`, fit the full
    /// model on each half, compare the `coeff` coefficient.
    fn bn_half_slope_ratio(points: &[(f64, f64, f64)], axis: usize, coeff: usize) -> Option<f64> {
        let mut vals: Vec<f64> = points
            .iter()
            .map(|p| if axis == 0 { p.0 } else { p.1 })
            .collect();
        vals.sort_by(|a, b| a.partial_cmp(b).unwrap());
        let median = vals[vals.len() / 2];
        let (mut lo, mut hi) = (Vec::new(), Vec::new());
        for p in points {
            let v = if axis == 0 { p.0 } else { p.1 };
            if v <= median {
                lo.push(*p);
            } else {
                hi.push(*p);
            }
        }
        if lo.len() < 3 || hi.len() < 3 {
            return None;
        }
        let (a, _) = bn_ols3(&lo)?;
        let (b, _) = bn_ols3(&hi)?;
        let (slo, shi) = (a[coeff], b[coeff]);
        let (mn, mx) = if slo < shi { (slo, shi) } else { (shi, slo) };
        if mn <= 0.0 || !mx.is_finite() {
            return None;
        }
        Some(mx / mn)
    }

    /// Eigenvalues of a symmetric 3x3 matrix (trigonometric closed form). Used for the
    /// scaled condition number of the `[1, K, N]` design matrix.
    fn bn_eig3_sym(a: [[f64; 3]; 3]) -> [f64; 3] {
        let p1 = a[0][1] * a[0][1] + a[0][2] * a[0][2] + a[1][2] * a[1][2];
        if p1 <= 1e-30 {
            return [a[0][0], a[1][1], a[2][2]];
        }
        let q = (a[0][0] + a[1][1] + a[2][2]) / 3.0;
        let p2 = (a[0][0] - q).powi(2) + (a[1][1] - q).powi(2) + (a[2][2] - q).powi(2) + 2.0 * p1;
        let p = (p2 / 6.0).sqrt();
        if p <= 0.0 || !p.is_finite() {
            return [q, q, q];
        }
        let b = [
            [(a[0][0] - q) / p, a[0][1] / p, a[0][2] / p],
            [a[1][0] / p, (a[1][1] - q) / p, a[1][2] / p],
            [a[2][0] / p, a[2][1] / p, (a[2][2] - q) / p],
        ];
        let det = b[0][0] * (b[1][1] * b[2][2] - b[1][2] * b[2][1])
            - b[0][1] * (b[1][0] * b[2][2] - b[1][2] * b[2][0])
            + b[0][2] * (b[1][0] * b[2][1] - b[1][1] * b[2][0]);
        let r = (det / 2.0).clamp(-1.0, 1.0);
        let phi = r.acos() / 3.0;
        let e1 = q + 2.0 * p * phi.cos();
        let e3 = q + 2.0 * p * (phi + 2.0 * std::f64::consts::PI / 3.0).cos();
        let e2 = 3.0 * q - e1 - e3;
        [e1, e2, e3]
    }

    /// Standardised condition number of the `[1, K, N]` design matrix (Fable batch
    /// 2026-11-26 §4.1). The intercept column is kept and scaled to unit norm; each
    /// other column is centred (its mean removed) and then scaled to unit L2 norm.
    /// Centring matters: un-centred K and N are positive with large means, so they
    /// are nearly parallel to the intercept and κ exceeds 1e3 from scale alone; a
    /// rank-deficient design (the pre-fix fixed-fill sweep, where N = L*K) still
    /// gives infinity.
    fn bn_condition_number(points: &[(f64, f64, f64)]) -> Option<f64> {
        if points.len() < 3 {
            return None;
        }
        let n = points.len() as f64;
        let kbar = points.iter().map(|p| p.0).sum::<f64>() / n;
        let nbar = points.iter().map(|p| p.1).sum::<f64>() / n;
        let nk = points
            .iter()
            .map(|p| (p.0 - kbar).powi(2))
            .sum::<f64>()
            .sqrt();
        let nn = points
            .iter()
            .map(|p| (p.1 - nbar).powi(2))
            .sum::<f64>()
            .sqrt();
        if nk <= 0.0 || nn <= 0.0 {
            return None;
        }
        let norm0 = n.sqrt();
        let mut g = [[0.0f64; 3]; 3];
        for &(k, nv, _) in points {
            let x = [1.0 / norm0, (k - kbar) / nk, (nv - nbar) / nn];
            for i in 0..3 {
                for j in 0..3 {
                    g[i][j] += x[i] * x[j];
                }
            }
        }
        let ev = bn_eig3_sym(g);
        let mut lo = f64::INFINITY;
        let mut hi = 0.0f64;
        for v in ev {
            if v > hi {
                hi = v;
            }
            if v < lo {
                lo = v;
            }
        }
        if !lo.is_finite() || lo <= 0.0 || !hi.is_finite() {
            return Some(f64::INFINITY);
        }
        Some((hi / lo).sqrt())
    }

    /// Fable batch 2026-11-26 §4.3: a built table's measured mean chain length
    /// (its entries / its populated buckets) must lie within `tol_pct` of the
    /// target L, otherwise the design's N = L*K premise has silently collapsed.
    fn bn_chain_length_verified(measured: f64, target: usize, tol_pct: f64) -> bool {
        let tol = tol_pct / 100.0;
        let lo = (1.0 - tol) * target as f64;
        let hi = (1.0 + tol) * target as f64;
        measured.is_finite() && measured >= lo && measured <= hi
    }

    /// Per-point guard (Opus 4e-2b §B1): for K >= 16 the measured mean chain
    /// length must be within `tol_pct` of the design's K*L entries. Below K = 16
    /// the capture is too small for a 10 % bound to be meaningful, so it is skipped.
    fn bn_point_chain_verified(mean_n: f64, k: usize, l: usize, tol_pct: f64) -> bool {
        if k < 16 {
            return true;
        }
        let target = (k * l) as f64;
        mean_n.is_finite() && target > 0.0 && ((mean_n - target).abs() / target) <= tol_pct / 100.0
    }

    // The G2b ladders this bench is written for (gate-spec v8.3). The run functions
    // check the ladder they read from the spec against these, and
    // `g2b_ladders_match_the_gate_spec` reads the spec file independently and checks
    // it against the same values. This replaces the old self-comparing asserts.
    const G2B_HUGE_MIB: &[usize] = &[4, 8, 16];
    const G2B_BYTE_MB: &[usize] = &[2, 4, 8, 16];
    const G2B_SIGMA_MIB: &[usize] = &[16, 8, 4];
    const G2B_DIRECT_K: &[usize] = &[1, 10, 100, 1000];
    const G2B_DIRECT_MID: &[bool] = &[false, true];

    /// The rate-fit validity decision for `time = a + t_c*K + t_e*N` (Fable batch
    /// 2026-11-26 §4). Extracted so the three addendum rules have deterministic
    /// unit-test REDs.
    #[allow(clippy::too_many_arguments)]
    fn bn_rate_reason(
        a: Option<f64>,
        t_c: Option<f64>,
        t_e: Option<f64>,
        r2: Option<f64>,
        cond: Option<f64>,
        chains_ok: bool,
        per_l_ok: bool,
        r2_min: f64,
        intercept_min: f64,
        kappa_max: f64,
        t_e_rel_se_pct: Option<f64>,
        t_e_rel_se_max_pct: f64,
    ) -> &'static str {
        if a.is_none() {
            "rank_deficient"
        } else if !chains_ok {
            // §4.3: the real chain lengths collapsed, so N = L*K is not the design.
            "chain_length_unverified"
        } else if cond.is_none_or(|c| c > kappa_max) {
            "ill_conditioned"
        } else if t_c.unwrap_or(0.0) < 0.0 || t_e.unwrap_or(0.0) < 0.0 {
            // §4.2: a negative per-key/per-entry rate is not physical.
            "negative_rate"
        } else if t_e_rel_se_pct.is_some_and(|p| p > t_e_rel_se_max_pct) {
            // v8.4: t_e is too loosely identified to feed a published bound.
            "t_e_se"
        } else if r2.unwrap_or(0.0) < r2_min {
            "low_r2"
        } else if a.unwrap_or(f64::NEG_INFINITY) <= intercept_min {
            "negative_intercept"
        } else if !per_l_ok {
            // The v8.1 half-slope check is applied per chain length L (the global
            // K/N split is unstable once N = L*K by design).
            "half_slope_per_L"
        } else {
            "ok"
        }
    }

    #[test]
    fn g2b_rate_validity_rules() {
        // §4.1: the standardised (centred, unit-norm) design keeps κ below 1e3 even
        // though K and N have different raw scales and nonzero means; an un-centred
        // design would exceed the threshold from scale alone.
        let mut design = Vec::new();
        for &l in &[8.0f64, 17.0, 34.0] {
            for &k in &[1.0f64, 64.0, 1024.0] {
                design.push((k, l * k, 1.0 + 0.001 * k + 0.00001 * (l * k)));
            }
        }
        let cond = bn_condition_number(&design).expect("condition number");
        assert!(
            cond < 1e3,
            "standardised condition number must stay below 1e3, got {cond}"
        );
        // §4.3: the measured mean chain length must lie within 10% of the target L.
        assert!(bn_chain_length_verified(8.0027, 8, 10.0));
        assert!(bn_chain_length_verified(17.0, 17, 10.0));
        assert!(bn_chain_length_verified(34.0, 34, 10.0));
        assert!(
            !bn_chain_length_verified(12.0, 8, 10.0),
            "12 is outside 10% of 8"
        );
        // §4.2: a negative t_c or t_e invalidates the fit; §4.3: an unverified chain
        // length invalidates it before any rate is published.
        let reason = |t_c: f64, t_e: f64, chains_ok: bool| {
            bn_rate_reason(
                Some(1.0),
                Some(t_c),
                Some(t_e),
                Some(0.99),
                Some(4.0),
                chains_ok,
                true,
                0.98,
                -0.5,
                1000.0,
                None,
                15.0,
            )
        };
        assert_eq!(reason(0.5, 0.0001, true), "ok");
        assert_eq!(
            reason(-0.5, 0.0001, true),
            "negative_rate",
            "a negative t_c must invalidate the fit"
        );
        assert_eq!(
            reason(0.5, -0.0001, true),
            "negative_rate",
            "a negative t_e must invalidate the fit"
        );
        assert_eq!(
            reason(0.5, 0.0001, false),
            "chain_length_unverified",
            "an unverified chain length must invalidate the fit"
        );
    }

    #[test]
    fn g2b_page_size_follows_thp() {
        // The sysfs line brackets the selected policy.
        assert_eq!(
            bn_page_size_for_thp(bn_thp_selected("always [madvise] never\n")),
            BN_PAGE_SIZE_4K
        );
        assert_eq!(
            bn_page_size_for_thp(bn_thp_selected("[always] madvise never\n")),
            BN_PAGE_SIZE_2M,
            "THP=always must use 2 MiB pages"
        );
        assert_eq!(
            bn_page_size_for_thp(bn_thp_selected("always madvise [never]\n")),
            BN_PAGE_SIZE_4K
        );
        assert_eq!(
            bn_page_size_for_thp(bn_thp_selected("[always] madvise [never]\n")),
            BN_PAGE_SIZE_2M
        );
    }

    #[test]
    fn g2b_point_chain_verified() {
        // K >= 16: the measured mean N must be within 10 % of K*L.
        assert!(bn_point_chain_verified(16.0 * 8.0, 16, 8, 10.0));
        assert!(bn_point_chain_verified((16.0 * 8.0) * 1.09, 16, 8, 10.0));
        assert!(
            !bn_point_chain_verified((16.0 * 8.0) * 1.11, 16, 8, 10.0),
            "a mean N 11% off K*L must be unverified"
        );
        assert!(!bn_point_chain_verified((16.0 * 8.0) * 0.89, 16, 8, 10.0)); // K < 16 is not gated.
        assert!(bn_point_chain_verified(999.0, 15, 8, 10.0));
    }

    #[test]
    fn g2b_method_constants_from_spec() {
        // Every v8.4 method constant is read from its named key. The synthetic map
        // deliberately holds values that differ from the old in-code defaults, so a
        // hard-coded constant fails here.
        let mut spec = BTreeMap::new();
        spec.insert(
            "cells.G2b.fit_validity.kappa_max".to_string(),
            "7".to_string(),
        );
        spec.insert(
            "cells.G2b.fit_validity.chain_lengths".to_string(),
            "[3, 5, 7]".to_string(),
        );
        spec.insert(
            "cells.G2b.fit_validity.chain_length_tolerance_pct".to_string(),
            "3".to_string(),
        );
        spec.insert(
            "cells.G2b.fit_validity.t_e_rel_se_max_pct".to_string(),
            "9".to_string(),
        );
        spec.insert(
            "cells.G2b.sweep_axes.huge.freshness.cold_fault_fraction_min".to_string(),
            "0.5".to_string(),
        );
        spec.insert(
            "cells.G2b.sweep_axes.huge.freshness.warm_fault_fraction_max".to_string(),
            "0.4".to_string(),
        );
        let rules = bn_fit_rules(&spec);
        assert_eq!(rules.kappa_max, 7.0, "kappa_max must come from the spec");
        assert_eq!(rules.chain_lengths, vec![3, 5, 7]);
        assert_eq!(rules.chain_length_tolerance_pct, 3.0);
        assert_eq!(rules.t_e_rel_se_max_pct, 9.0);
        assert_eq!(rules.cold_fault_fraction_min, 0.5);
        assert_eq!(rules.warm_fault_fraction_max, 0.4);
    }

    #[test]
    fn g2b_fit_uses_measured_n() {
        // n_source: the fit's N is the measured N, not K*L; the nominal and the
        // measured/nominal ratio are reported beside it.
        let (fit_n, nominal_n, ratio) = bn_n_source(120.0, 8, 16);
        assert_eq!(fit_n, 120.0, "the fit uses the measured N");
        assert_eq!(nominal_n, 128.0, "nominal N = K*L");
        assert!((ratio - 120.0 / 128.0).abs() < 1e-12);
    }

    #[test]
    fn g2b_t_e_rel_se_rule() {
        let reason = |t_e_rel_se_pct: f64| {
            bn_rate_reason(
                Some(1.0),
                Some(0.5),
                Some(0.0001),
                Some(0.99),
                Some(4.0),
                true,
                true,
                0.98,
                -0.5,
                1000.0,
                Some(t_e_rel_se_pct),
                15.0,
            )
        };
        assert_eq!(reason(5.0), "ok");
        assert_eq!(reason(15.0), "ok", "exactly the maximum is allowed");
        assert_eq!(
            reason(16.0),
            "t_e_se",
            "100*se(t_e)/t_e above the max invalidates the fit"
        );
    }

    #[test]
    fn g2b_top_level_rates_gate() {
        // top_level_rates: a top-level value is published only when every shape's
        // fit is valid; otherwise the first invalid shape names the reason.
        assert!(bn_shape_invalid_reason(&[("h", true), ("s", true)]).is_none());
        assert_eq!(
            bn_shape_invalid_reason(&[("h", false), ("s", true)]).as_deref(),
            Some("shape_invalid:h"),
            "an invalid shape must block the top-level rate"
        );
        assert_eq!(
            bn_shape_invalid_reason(&[("h", true), ("s", false)]).as_deref(),
            Some("shape_invalid:s"),
            "an invalid shape must block the top-level rate"
        );
    }

    #[test]
    fn g2b_warm_median_null() {
        // The legacy warm_median_ms is null whenever the warm object is null.
        assert_eq!(
            bn_warm_median(false, 12.5),
            None,
            "an invalid warm must null warm_median_ms"
        );
        assert_eq!(bn_warm_median(true, 12.5), Some(12.5));
    }

    #[test]
    fn g2b_byte_sweep_faults_serialized() {
        // The byte sweep's per-rep fault delta must reach the JSON.
        let point = bn_byte_point_json(2.0, 3, 7, 1.5, 0.25, Some(4097));
        assert!(
            point.contains("\"minor_faults\":4097.000000"),
            "the byte-sweep point must serialise its fault delta: {point}"
        );
        assert!(point.contains("\"target_mb\":2.0"));
    }

    #[test]
    fn g2b_coefficient_standard_errors() {
        // An exact plane has zero residual variance, so every SE is zero.
        let mut exact = Vec::new();
        for &l in &[8.0f64, 17.0, 34.0] {
            for &k in &[1.0f64, 4.0, 16.0, 64.0] {
                exact.push((k, l * k, 1.0 + 0.5 * k + 0.001 * (l * k)));
            }
        }
        let (_, r2, se) = bn_ols3_full(&exact).expect("exact fit");
        assert!((r2 - 1.0).abs() < 1e-12, "the exact plane has R² = 1");
        assert!(
            se.iter().all(|s| *s < 1e-9),
            "exact fit has zero SE: {se:?}"
        );

        // One perturbed point gives a positive residual variance and SEs.
        let mut noisy = exact.clone();
        noisy[5].2 += 0.25;
        let (_, r2n, sen) = bn_ols3_full(&noisy).expect("noisy fit");
        assert!(r2n < 1.0, "the perturbed plane has R² < 1");
        assert!(
            sen[1] > 0.0 && sen[1].is_finite(),
            "t_c SE is positive and finite: {sen:?}"
        );
        assert!(
            sen[2] > 0.0 && sen[2].is_finite(),
            "t_e SE is positive and finite: {sen:?}"
        );
    }

    #[test]
    fn g2b_warm_freshness_publication() {
        // A host that cannot count faults never publishes warm as valid.
        assert_eq!(
            bn_warm_publication(None, 2.0),
            (false, "freshness_unverified"),
            "an unverified warm capture must not be published as valid"
        );
        // A measured, actually warm capture is valid.
        assert_eq!(
            bn_warm_publication(Some(&[0.0, 0.0, 1.0]), 2.0),
            (true, "ok")
        );
        // A measured capture that faulted its pages is not warm; never publish it.
        assert_eq!(
            bn_warm_publication(Some(&[0.0, 1025.0]), 51.2),
            (false, "warm_not_fresh")
        );
    }

    fn bn_test_spec_path() -> Option<String> {
        if let Some(p) = bn_env("ADR10_SPEC") {
            return Some(p);
        }
        let p = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../../artifacts/adr-0010/c/step4/gate-spec.md");
        p.exists().then(|| p.to_string_lossy().into_owned())
    }

    #[test]
    fn g2b_ladders_match_the_gate_spec() {
        let Some(path) = bn_test_spec_path() else {
            eprintln!(
                "g2b_ladders_match_the_gate_spec: no gate spec (set ADR10_SPEC or run in the \
                 rig checkout); skipped"
            );
            return;
        };
        let spec = bn_spec(&path);
        assert_eq!(
            bn_spec_usize_list(&spec, "cells.G2b.sweep_axes.huge.mib"),
            G2B_HUGE_MIB,
            "the gate spec's huge ladder is the bench's huge ladder"
        );
        assert_eq!(
            bn_spec_usize_list(&spec, "cells.G2b.sweep_axes.bytes.mb"),
            G2B_BYTE_MB,
            "the gate spec's byte ladder is the bench's byte ladder"
        );
        assert_eq!(
            bn_spec_usize_list(&spec, "cells.G2b.two_chain.sigma_mib"),
            G2B_SIGMA_MIB,
            "the gate spec's two_chain ladder is the bench's sigma ladder"
        );
        assert_eq!(
            bn_spec_usize_list(&spec, "cells.G2b.direct_checks.k_fields"),
            G2B_DIRECT_K,
            "the gate spec's direct k levels are the bench's k levels"
        );
        assert_eq!(
            bn_spec_bool_list(&spec, "cells.G2b.direct_checks.mid_rehash"),
            G2B_DIRECT_MID,
            "the gate spec's mid-rehash levels are the bench's levels"
        );
    }

    /// Half-slope ratio of a two-parameter `y = a + s*x` fit, split at the median of
    /// `axis`. Used per chain-length table (within one L the model reduces to a line in
    /// K, because N = L*K).
    fn bn_half_slope_linear(points: &[(f64, f64, f64)], axis: usize) -> Option<f64> {
        if points.len() < 4 {
            return None;
        }
        let x = |p: &(f64, f64, f64)| if axis == 0 { p.0 } else { p.1 };
        let mut vals: Vec<f64> = points.iter().map(x).collect();
        vals.sort_by(|a, b| a.partial_cmp(b).unwrap());
        let median = vals[(vals.len() - 1) / 2];
        let (mut lo, mut hi) = (Vec::new(), Vec::new());
        for p in points {
            let pair = (x(p), p.2);
            if x(p) <= median {
                lo.push(pair);
            } else {
                hi.push(pair);
            }
        }
        if lo.len() < 2 || hi.len() < 2 {
            return None;
        }
        let (slo, _, _) = bn_linear(&lo)?;
        let (shi, _, _) = bn_linear(&hi)?;
        if slo <= 0.0 || shi <= 0.0 || !slo.is_finite() || !shi.is_finite() {
            return None;
        }
        Some(slo.max(shi) / slo.min(shi))
    }

    fn bn_linear(points: &[(f64, f64)]) -> Option<(f64, f64, f64)> {
        if points.len() < 2 {
            return None;
        }
        let n = points.len() as f64;
        let sx: f64 = points.iter().map(|p| p.0).sum();
        let sy: f64 = points.iter().map(|p| p.1).sum();
        let sxx: f64 = points.iter().map(|p| p.0 * p.0).sum();
        let sxy: f64 = points.iter().map(|p| p.0 * p.1).sum();
        let denom = n * sxx - sx * sx;
        if denom.abs() < 1e-12 {
            return None;
        }
        let slope = (n * sxy - sx * sy) / denom;
        let intercept = (sy - slope * sx) / n;
        let ybar = sy / n;
        let ss_tot: f64 = points.iter().map(|p| (p.1 - ybar).powi(2)).sum();
        let ss_res: f64 = points
            .iter()
            .map(|p| (p.1 - (slope * p.0 + intercept)).powi(2))
            .sum();
        let r2 = if ss_tot == 0.0 {
            1.0
        } else {
            1.0 - ss_res / ss_tot
        };
        Some((slope, intercept, r2))
    }

    // --- G2b: rates ---------------------------------------------------------------------

    struct BnRateFit {
        json: String,
        a_ms: Option<f64>,
        t_c_ms: Option<f64>,
        t_e_ms: Option<f64>,
        valid: bool,
        reason: String,
        n_lo: f64,
        n_hi: f64,
    }

    fn bn_parse_list(name: &str, default: &str) -> Vec<usize> {
        bn_env(name)
            .unwrap_or_else(|| default.to_string())
            .split(',')
            .map(|s| s.trim().parse().expect("integer list value"))
            .collect()
    }

    /// G2b rate table for one chain length `l`: a settled table of `l * buckets`
    /// entries whose bucket count is chosen so the table payload is >= 8x LLC and
    /// comparable across the three L values (ruling 2).
    fn bn_rate_buckets(target_bytes: u64, entry_bytes: u64, l: usize) -> usize {
        let need_entries = target_bytes.div_ceil(entry_bytes.max(1)).max(1);
        let per = (need_entries as usize).div_ceil(l).max(1);
        bn_next_pow2(per).max(64)
    }

    /// The 2-D (K, L) rate method: the chain lengths L from
    /// `cells.G2b.fit_validity.chain_lengths`, each table at least the spec LLC
    /// factor with comparable bytes, K swept on every table. The fit of
    /// time = a + t_c*K + t_e*N runs on the per-(K, L) measured-N medians; the
    /// scaled condition number of [1, K, N] must be at most `kappa_max`.
    fn bn_run_rate_shape(
        shape: BnShape,
        spec: &BTreeMap<String, String>,
        llc_bytes: u64,
        reps: usize,
    ) -> BnRateFit {
        let rules = bn_fit_rules(spec);
        let chain_lengths = rules.chain_lengths.clone();
        let allocator_mode = bn_section_cold();
        let factor = bn_spec_f64(spec, "cells.G2b.fit_validity.table_llc_factor_min");
        let target_bytes = (factor as u64).saturating_mul(llc_bytes);
        let entry_bytes = shape.entry_bytes().max(1) as u64;
        let levels = bn_parse_list("ADR10_G2B_K_LEVELS", "1,4,16,64,256,1024");

        let mut raw_points = Vec::new();
        let mut fit_points_json = Vec::new();
        let mut tables_json = Vec::new();
        let mut cells: Vec<(f64, f64, f64, f64)> = Vec::new(); // (L, K, measured N, median ms)
        let mut by_l: BTreeMap<usize, Vec<(f64, f64, f64)>> = BTreeMap::new();
        let mut chains_ok = true;
        let mut point_chains_ok = true;
        let mut n_lo = f64::INFINITY;
        let mut n_hi = 0.0f64;

        for &l in &chain_lengths {
            let buckets = bn_rate_buckets(target_bytes, entry_bytes, l);
            let entries = (l as u64).saturating_mul(buckets as u64);
            let payload = entries.saturating_mul(entry_bytes);
            assert!(
                payload >= target_bytes,
                "g2b: the L={l} table payload {payload} B is below the {factor}x LLC floor {target_bytes} B"
            );
            let approx = entries.saturating_mul(entry_bytes + 64);
            bn_refuse_low_memory("g2b rate table", approx);
            let (_ty, ht, counts, first) = unsafe { bn_build_fixed(shape, buckets, l) };
            let populated = bn_populated(&counts);
            assert!(
                !populated.is_empty(),
                "g2b: the L={l} table has no populated bucket"
            );
            let mut value = vec![0u8; shape.value_bytes()];
            bn_value_into(shape, 0, &mut value);
            // §4.3: the measured mean chain length is the table's entries over its
            // populated buckets; it must stay within the spec tolerance of L.
            let measured_mean_chain = entries as f64 / populated.len() as f64;
            let chain_ok =
                bn_chain_length_verified(measured_mean_chain, l, rules.chain_length_tolerance_pct);
            chains_ok &= chain_ok;
            tables_json.push(format!(
                "{{\"L\":{l},\"buckets\":{buckets},\"populated_buckets\":{},\"entries\":{},\"entry_bytes\":{entry_bytes},\"payload_bytes\":{payload},\"measured_mean_chain_length\":{measured_mean_chain:.6},\"chain_length_target\":{l},\"chain_length_verified\":{chain_ok}}}",
                populated.len(),
                l * buckets
            ));
            let mut used_ks = Vec::new();
            for &k in &levels {
                if k == 0 || k > populated.len() {
                    continue;
                }
                used_ks.push(k);
                let mut ns = Vec::new();
                let mut mss = Vec::new();
                for rep in 0..reps {
                    let mut r = 0x0ad1_0002_0000_0000u64
                        ^ ((l as u64) << 40)
                        ^ ((k as u64) << 20)
                        ^ rep as u64;
                    let chosen = bn_pick_buckets(&mut r, &populated, k);
                    let n: usize = chosen.iter().map(|&b| counts[b]).sum();
                    let (bytes, us, wall) =
                        unsafe { bn_touch_buckets(shape, ht, &chosen, &first, &value) };
                    assert!(bytes > 0, "g2b: the capture copied the crafted chain(s)");
                    assert!(us > 0, "g2b: the L1 capture is timed");
                    assert!(!wall.is_zero(), "g2b: the command ran");
                    unsafe { bn_readd_buckets(shape, ht, &chosen, &first) };
                    let ms = us as f64 / 1000.0;
                    n_lo = n_lo.min(n as f64);
                    n_hi = n_hi.max(n as f64);
                    ns.push(n as f64);
                    mss.push(ms);
                    raw_points.push(format!(
                        "{{\"rep\":{rep},\"L\":{l},\"K\":{k},\"N\":{n},\"capture_mb\":{:.6},\"capture_ms\":{ms:.6},\"command_wall_ms\":{:.6}}}",
                        bytes as f64 / (1024.0 * 1024.0),
                        wall.as_secs_f64() * 1000.0
                    ));
                }
                // Opus 4e-2b §B1: for K >= 16 the measured mean N must be within
                // the spec tolerance of the design's K*L, or the chain length
                // collapsed.
                let mean_n = ns.iter().sum::<f64>() / ns.len().max(1) as f64;
                let point_ok =
                    bn_point_chain_verified(mean_n, k, l, rules.chain_length_tolerance_pct);
                point_chains_ok &= point_ok;
                let median_n = bn_median(ns);
                let median_ms = bn_median(mss);
                // v8.4 n_source: the fit uses the MEASURED N; nominal N = K*L and
                // the measured/nominal ratio are reported per point.
                let (fit_n, nominal_n, measured_over_nominal) = bn_n_source(median_n, l, k);
                cells.push((l as f64, k as f64, fit_n, median_ms));
                by_l.entry(l)
                    .or_default()
                    .push((k as f64, fit_n, median_ms));
                fit_points_json.push(format!(
                    "{{\"L\":{l},\"K\":{k},\"N_measured\":{fit_n:.6},\"N_nominal\":{nominal_n:.6},\"measured_over_nominal\":{measured_over_nominal:.6},\"median_ms\":{median_ms:.6}}}"
                ));
            }
            assert!(
                !used_ks.is_empty(),
                "g2b: the L={l} table has no usable K level"
            );
            unsafe { hashtable_release(ht) };
        }

        chains_ok &= point_chains_ok;

        let fit_points: Vec<(f64, f64, f64)> = cells.iter().map(|c| (c.1, c.2, c.3)).collect();
        let fit = bn_ols3_full(&fit_points);
        let r2_min = bn_spec_f64(spec, "cells.G2b.fit_validity.r2_min");
        let intercept_min = bn_spec_f64(spec, "cells.G2b.fit_validity.intercept_min_ms");
        let ratio_max = bn_spec_f64(spec, "cells.G2b.fit_validity.half_slope_ratio_max");
        let (a, t_c, t_e, r2, se) = match fit {
            Some((coeff, r2, se)) => (
                Some(coeff[0]),
                Some(coeff[1]),
                Some(coeff[2]),
                Some(r2),
                Some(se),
            ),
            None => (None, None, None, None, None),
        };
        let a_se = se.map(|s| s[0]);
        let t_c_se = se.map(|s| s[1]);
        let t_e_se = se.map(|s| s[2]);
        // v8.4 t_e_rel_se_rule: 100*se(t_e)/t_e, defined only for a positive t_e.
        let t_e_rel_se_pct = match (t_e, t_e_se) {
            (Some(te), Some(sep)) if te > 0.0 && sep.is_finite() => Some(100.0 * sep / te),
            _ => None,
        };
        let vif = bn_vif(&fit_points);
        let cond = bn_condition_number(&fit_points);
        let hs_k = bn_half_slope_ratio(&fit_points, 0, 1);
        let hs_n = bn_half_slope_ratio(&fit_points, 1, 2);
        let per_l: Vec<(usize, Option<f64>)> = by_l
            .iter()
            .map(|(&l, pts)| (l, bn_half_slope_linear(pts, 0)))
            .collect();
        let per_l_ok = per_l
            .iter()
            .all(|(_, r)| matches!(r, Some(x) if *x <= ratio_max));
        let reason = bn_rate_reason(
            a,
            t_c,
            t_e,
            r2,
            cond,
            chains_ok,
            per_l_ok,
            r2_min,
            intercept_min,
            rules.kappa_max,
            t_e_rel_se_pct,
            rules.t_e_rel_se_max_pct,
        );
        let valid = reason == "ok";
        let per_l_json = per_l
            .iter()
            .map(|(l, r)| format!("{{\"L\":{l},\"half_slope_ratio_K\":{}}}", bn_opt(*r)))
            .collect::<Vec<_>>()
            .join(",");
        let json = format!(
            "{{\"shape\":\"{}\",\"method\":\"2d_K_L\",\"table_llc_factor\":{factor:.3},\"allocator_mode\":\"{allocator_mode}\",\"tables\":[{}],\"fit_points\":[{}],\"points\":[{}],\"fit\":{{\"n_source\":\"measured\",\"a_ms\":{},\"t_c_ms\":{},\"t_e_ms\":{},\"a_se_ms\":{},\"t_c_se_ms\":{},\"t_e_se_ms\":{},\"vif_K\":{},\"vif_N\":{},\"t_e_rel_se_pct\":{},\"t_e_rel_se_max_pct\":{},\"r2\":{},\"condition_number\":{},\"condition_number_def\":\"standardised_centred_unit_norm_[1,K,N]\",\"kappa_max\":{},\"chain_length_verified\":{chains_ok},\"point_chains_verified\":{point_chains_ok},\"half_slope_ratio_K\":{},\"half_slope_ratio_N\":{},\"half_slope_ratio_K_by_L\":[{}],\"valid\":{valid},\"reason\":\"{}\"}}}}",
            shape.name(),
            tables_json.join(","),
            fit_points_json.join(","),
            raw_points.join(","),
            bn_opt(a),
            bn_opt(t_c),
            bn_opt(t_e),
            bn_opt(a_se),
            bn_opt(t_c_se),
            bn_opt(t_e_se),
            bn_opt(vif.map(|v| v[0])),
            bn_opt(vif.map(|v| v[1])),
            bn_opt(t_e_rel_se_pct),
            rules.t_e_rel_se_max_pct,
            bn_opt(r2),
            bn_opt(cond),
            rules.kappa_max,
            bn_opt(hs_k),
            bn_opt(hs_n),
            per_l_json,
            bn_json_escape(reason),
        );
        BnRateFit {
            json,
            a_ms: a,
            t_c_ms: t_c,
            t_e_ms: t_e,
            valid,
            reason: reason.to_string(),
            n_lo: if n_lo.is_finite() { n_lo } else { 0.0 },
            n_hi,
        }
    }

    // --- G2b: 100B validation -----------------------------------------------------------

    fn bn_run_validation(
        shape: BnShape,
        spec: &BTreeMap<String, String>,
        llc_bytes: u64,
        rate: &BnRateFit,
        reps: usize,
    ) -> String {
        let allocator_mode = bn_section_cold();
        let factor = bn_spec_f64(spec, "cells.G2b.fit_validity.table_llc_factor_min");
        let target_bytes = (factor as u64).saturating_mul(llc_bytes);
        let entry_bytes = shape.entry_bytes().max(1) as u64;
        let buckets = bn_rate_buckets(target_bytes, entry_bytes, 34);
        let (_ty, ht, counts, first) = unsafe { bn_build_fixed(shape, buckets, 34) };
        let populated = bn_populated(&counts);
        let mut value = vec![0u8; shape.value_bytes()];
        bn_value_into(shape, 0, &mut value);
        let k = 16usize.min(populated.len());
        let mut measured = Vec::new();
        let mut json_points = Vec::new();
        let rng = 0x0ad1_0003_0000_0000u64 ^ (shape as u64);
        let mut last_n = 0usize;
        for rep in 0..reps {
            let mut r = rng ^ rep as u64;
            let chosen = bn_pick_buckets(&mut r, &populated, k);
            let n: usize = chosen.iter().map(|&b| counts[b]).sum();
            last_n = n;
            let (bytes, us, _wall) =
                unsafe { bn_touch_buckets(shape, ht, &chosen, &first, &value) };
            unsafe { bn_readd_buckets(shape, ht, &chosen, &first) };
            let ms = us as f64 / 1000.0;
            measured.push(ms);
            json_points.push(format!(
                "{{\"rep\":{rep},\"K\":{k},\"N\":{n},\"capture_mb\":{:.6},\"capture_ms\":{ms:.6}}}",
                bytes as f64 / (1024.0 * 1024.0)
            ));
        }
        unsafe { hashtable_release(ht) };
        let measured_med = bn_median(measured);
        // Ruling 2: the 100 B validation is always predicted, even when the parent
        // rate fit is invalid; the fit coefficients still exist unless the design is
        // rank-deficient (the 2-D design makes that not happen).
        let predicted = match (rate.a_ms, rate.t_c_ms, rate.t_e_ms) {
            (Some(a), Some(tc), Some(te)) => Some(a + tc * k as f64 + te * last_n as f64),
            _ => None,
        };
        let tolerance = bn_spec_f64(spec, "cells.G2b.sweep_axes.validation.tolerance_pct");
        let within = predicted.map(|p| {
            if p <= 0.0 {
                false
            } else {
                ((measured_med - p).abs() / p) * 100.0 <= tolerance
            }
        });
        assert!(
            predicted.is_some(),
            "g2b: the 100 B validation must be predicted (predicted_ms is never null)"
        );
        format!(
            "{{\"shape\":\"{}\",\"K\":{k},\"N\":{last_n},\"allocator_mode\":\"{allocator_mode}\",\"points\":[{}],\"measured_median_ms\":{measured_med:.6},\"predicted_ms\":{},\"fit_valid\":{},\"tolerance_pct\":{tolerance:.3},\"within_tolerance\":{}}}",
            shape.name(),
            json_points.join(","),
            bn_opt(predicted),
            rate.valid,
            match within {
                Some(true) => "true".to_string(),
                Some(false) => "false".to_string(),
                None => "null".to_string(),
            }
        )
    }

    // --- G2b: 64 KiB byte sweep ---------------------------------------------------------

    struct BnByteFit {
        json: String,
        t_b: Option<f64>,
        valid: bool,
        reason: String,
    }

    fn bn_run_byte_sweep(
        spec: &BTreeMap<String, String>,
        reps: usize,
        spec_targets: &[usize],
    ) -> BnByteFit {
        let entry_kib = bn_spec_u64(spec, "cells.G2b.sweep_axes.bytes.entry_kib") as usize;
        assert_eq!(
            entry_kib, 64,
            "g2b: the byte sweep shape supports the spec's 64 KiB entry only"
        );
        let targets: Vec<f64> = spec_targets.iter().map(|&t| t as f64).collect();
        assert_eq!(
            spec_targets, G2B_BYTE_MB,
            "g2b: byte targets follow the gate spec"
        );
        let rules = bn_fit_rules(spec);
        let (page_size, _thp) = bn_page_size_used();
        let allocator_mode = bn_section_cold();
        let shape = BnShape::Bytes64k;
        let buckets = 32usize;
        let entry = shape.entry_bytes() as f64;
        let need = (34 * buckets) as u64 * (shape.entry_bytes() as u64);
        bn_refuse_low_memory("g2b byte table", need + 300 * 1024 * 1024);
        let (_ty, ht, counts, first) = unsafe { bn_build_fixed(shape, buckets, 34) };
        let populated = bn_populated(&counts);
        let mut value = vec![0u8; shape.value_bytes()];
        bn_value_into(shape, 0, &mut value);
        let mean_chain_mb = counts.iter().map(|&c| c as f64).sum::<f64>() / buckets as f64 * entry
            / (1024.0 * 1024.0);
        let mut raw: Vec<(f64, f64)> = Vec::new();
        let mut med_points: Vec<(f64, f64)> = Vec::new();
        let mut json_points = Vec::new();
        let mut cold_checks: Vec<(f64, u64)> = Vec::new();
        let rng = 0x0ad1_0004_0000_0000u64;
        for &target in &targets {
            let k = ((target / mean_chain_mb).round() as usize).clamp(1, populated.len());
            let mut mbs = Vec::new();
            let mut mss = Vec::new();
            for rep in 0..reps {
                let mut r = rng ^ ((target as u64) << 24) ^ rep as u64;
                let chosen = bn_pick_buckets(&mut r, &populated, k);
                let bytes: usize = chosen
                    .iter()
                    .map(|&b| counts[b] * shape.entry_bytes())
                    .sum();
                bn_section_cold();
                let faults_before = bn_minor_faults();
                let (_b2, us, _wall) =
                    unsafe { bn_touch_buckets(shape, ht, &chosen, &first, &value) };
                let faults_after = bn_minor_faults();
                let fault_delta = faults_before
                    .zip(faults_after)
                    .map(|(b, a)| a.saturating_sub(b));
                if let Some(faults) = fault_delta {
                    cold_checks.push((faults as f64, bytes as u64));
                }
                let ms = us as f64 / 1000.0;
                let mb = bytes as f64 / (1024.0 * 1024.0);
                raw.push((mb, ms));
                mbs.push(mb);
                mss.push(ms);
                json_points.push(bn_byte_point_json(target, rep, k, mb, ms, fault_delta));
            }
            med_points.push((bn_median(mbs), bn_median(mss)));
        }
        unsafe { hashtable_release(ht) };
        for &(faults, bytes) in &cold_checks {
            assert!(
                bn_cold_fresh(faults, bytes, page_size, rules.cold_fault_fraction_min),
                "g2b byte sweep: every rep must fault its fresh pages (minor faults {faults} for {bytes} B, page size {page_size}, min fraction {})",
                rules.cold_fault_fraction_min
            );
        }
        let freshness_verified = !cold_checks.is_empty();
        let fit = bn_linear(&med_points);
        let r2_min = bn_spec_f64(spec, "cells.G2b.fit_validity.r2_min");
        let intercept_min = bn_spec_f64(spec, "cells.G2b.fit_validity.intercept_min_ms");
        let ratio_max = bn_spec_f64(spec, "cells.G2b.fit_validity.half_slope_ratio_max");
        let (slope, intercept, r2) = match fit {
            Some((s, i, r2)) => (Some(s), Some(i), Some(r2)),
            None => (None, None, None),
        };
        let raw3: Vec<(f64, f64, f64)> = raw.iter().map(|&(b, y)| (b, 0.0, y)).collect();
        let hs = bn_half_slope_linear(&raw3, 0);
        let reason = if slope.is_none() {
            "rank_deficient"
        } else if r2.unwrap_or(0.0) < r2_min {
            "low_r2"
        } else if intercept.unwrap_or(f64::NEG_INFINITY) <= intercept_min {
            "negative_intercept"
        } else if !matches!(hs, Some(x) if x <= ratio_max) {
            "half_slope"
        } else {
            "ok"
        };
        let valid = reason == "ok";
        let json = format!(
            "{{\"entry_kib\":{entry_kib},\"targets_mb\":[{}],\"allocator_mode\":\"{allocator_mode}\",\"freshness_verified\":{freshness_verified},\"points\":[{}],\"fit\":{{\"a_ms\":{},\"t_b_ms_per_mb\":{},\"r2\":{},\"half_slope_ratio_B\":{},\"valid\":{valid},\"reason\":\"{}\"}}}}",
            spec_targets
                .iter()
                .map(|t| t.to_string())
                .collect::<Vec<_>>()
                .join(","),
            json_points.join(","),
            bn_opt(intercept),
            bn_opt(slope),
            bn_opt(r2),
            bn_opt(hs),
            bn_json_escape(reason),
        );
        BnByteFit {
            json,
            t_b: slope,
            valid,
            reason: reason.to_string(),
        }
    }

    // --- G2b: single-entry captures -----------------------------------------------------

    // --- host page size and freshness (gate-spec common.host_fresh_copy_probe) ---------

    const BN_PAGE_SIZE_4K: u64 = 4096;
    const BN_PAGE_SIZE_2M: u64 = 2 * 1024 * 1024;

    /// The selected THP policy from a `/sys/kernel/mm/transparent_hugepage/enabled`
    /// line such as `always [madvise] never`. The bracketed token is the current
    /// policy; an unparseable line is returned trimmed so it never matches `always`.
    fn bn_thp_selected(raw: &str) -> &str {
        for tok in raw.split_whitespace() {
            if let Some(inner) = tok.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
                return inner;
            }
        }
        raw.trim()
    }

    /// The spec rule: 2 MiB pages when THP is `always`, else 4 KiB.
    fn bn_page_size_for_thp(selected: &str) -> u64 {
        if selected == "always" {
            BN_PAGE_SIZE_2M
        } else {
            BN_PAGE_SIZE_4K
        }
    }

    #[cfg(not(miri))]
    fn bn_host_thp() -> Option<String> {
        std::fs::read_to_string("/sys/kernel/mm/transparent_hugepage/enabled")
            .ok()
            .map(|raw| bn_thp_selected(&raw).to_string())
    }

    #[cfg(miri)]
    fn bn_host_thp() -> Option<String> {
        None
    }

    /// `(page_size, thp)` for this host. Non-Linux hosts (including Windows) have no
    /// sysfs entry and always use 4 KiB, as the spec requires.
    fn bn_page_size_used() -> (u64, Option<String>) {
        match bn_host_thp() {
            Some(state) => (bn_page_size_for_thp(&state), Some(state)),
            None => (BN_PAGE_SIZE_4K, None),
        }
    }

    /// A cold rep faulted at least `min_fraction x s/page_size` pages (v8.4
    /// `cold_fault_fraction_min`).
    fn bn_cold_fresh(fault_delta: f64, bytes: u64, page_size: u64, min_fraction: f64) -> bool {
        if page_size == 0 {
            return false;
        }
        let pages = bytes as f64 / page_size as f64;
        fault_delta.is_finite() && fault_delta >= min_fraction * pages
    }

    /// A warm rep may fault at most `max_fraction` of the pages (v8.4
    /// `warm_fault_fraction_max`; at least two, for noise).
    fn bn_warm_max_faults(bytes: u64, page_size: u64, max_fraction: f64) -> f64 {
        if page_size == 0 {
            return 2.0;
        }
        let pages = bytes as f64 / page_size as f64;
        (max_fraction * pages).max(2.0)
    }

    /// The legacy `warm_median_ms` is present only when the warm object is valid;
    /// otherwise it is null, so a consumer that ignores the object cannot read a
    /// number that the object says is invalid.
    fn bn_warm_median(warm_valid: bool, median: f64) -> Option<f64> {
        warm_valid.then_some(median)
    }

    /// The byte sweep's per-rep point, including the fault delta that proves the
    /// capture was cold (the review's traceability note).
    fn bn_byte_point_json(
        target_mb: f64,
        rep: usize,
        k: usize,
        capture_mb: f64,
        capture_ms: f64,
        faults: Option<u64>,
    ) -> String {
        format!(
            "{{\"target_mb\":{target_mb:.1},\"rep\":{rep},\"K\":{k},\"capture_mb\":{capture_mb:.6},\"capture_ms\":{capture_ms:.6},\"minor_faults\":{}}}",
            bn_opt(faults.map(|f| f as f64))
        )
    }

    /// Publication rule for a warm capture: never publish an unverified warm as
    /// valid. `None` means the host could not count faults (e.g. the Windows FFI
    /// failed), so warm is `{value: null, valid: false, reason: "freshness_unverified"}`.
    fn bn_warm_publication(faults: Option<&[f64]>, max_allowed: f64) -> (bool, &'static str) {
        match faults {
            None => (false, "freshness_unverified"),
            Some(fs)
                if !fs.is_empty() && fs.iter().cloned().fold(0.0_f64, f64::max) <= max_allowed =>
            {
                (true, "ok")
            }
            Some(_) => (false, "warm_not_fresh"),
        }
    }

    /// glibc `mallopt`, used only by the bench to make the cold path allocate fresh
    /// mmap-backed memory and the warm path reuse freed heap pages (ruling 3). On
    /// other platforms it is a no-op and the fault assertion is skipped.
    #[cfg(all(not(miri), target_os = "linux", target_env = "gnu"))]
    fn bn_mallopt(param: i32, value: i32) {
        // encodings has no `libc` dependency; declare the symbol directly.
        unsafe extern "C" {
            fn mallopt(param: i32, value: i32) -> i32;
        }
        let _ = unsafe { mallopt(param, value) };
    }

    #[cfg(not(all(not(miri), target_os = "linux", target_env = "gnu")))]
    fn bn_mallopt(_param: i32, _value: i32) {}

    /// glibc `malloc_trim(0)`: release free heap chunks back to the OS. Without it,
    /// `mallopt(M_MMAP_THRESHOLD, ...)` alone cannot make a later same-size
    /// allocation fresh: glibc first reuses an existing free heap chunk, so a
    /// "cold" capture would silently run on warm pages (observed for two_chain).
    #[cfg(all(not(miri), target_os = "linux", target_env = "gnu"))]
    fn bn_malloc_trim() {
        unsafe extern "C" {
            fn malloc_trim(pad: usize) -> i32;
        }
        let _ = unsafe { malloc_trim(0) };
    }

    #[cfg(not(all(not(miri), target_os = "linux", target_env = "gnu")))]
    fn bn_malloc_trim() {}

    // glibc constants: M_TRIM_THRESHOLD = -1, M_MMAP_THRESHOLD = -3.
    // glibc's built-in defaults; restored after the huge section so the bench's
    // process-global allocator state never leaks into a later section.
    const BN_MMAP_THRESHOLD_DEFAULT: i32 = 128 * 1024;
    const BN_TRIM_THRESHOLD_DEFAULT: i32 = 128 * 1024;

    fn bn_alloc_cold() {
        // Every allocation >= 64 KiB is a fresh mmap; disabling the dynamic
        // threshold keeps it that way across reps.
        bn_mallopt(-3, 64 * 1024);
    }

    fn bn_alloc_warm() {
        // Large blocks come from the heap and freed pages are retained, so the next
        // same-size capture can reuse the pages the discarded one touched.
        bn_mallopt(-3, 64 * 1024 * 1024);
        bn_mallopt(-1, 256 * 1024 * 1024);
    }

    /// Restore glibc's default mmap/trim thresholds. Called after the huge section.
    fn bn_alloc_default() {
        bn_mallopt(-3, BN_MMAP_THRESHOLD_DEFAULT);
        bn_mallopt(-1, BN_TRIM_THRESHOLD_DEFAULT);
        bn_malloc_trim();
    }

    /// Whether `bn_alloc_cold`/`bn_alloc_warm` actually control the allocator.
    fn bn_mallopt_available() -> bool {
        cfg!(all(not(miri), target_os = "linux", target_env = "gnu"))
    }

    /// Every section sets its allocator mode explicitly and records the mode it
    /// actually got (ruling 3). On hosts without glibc `mallopt` the mode is a
    /// request, so it is labelled accordingly.
    fn bn_section_cold() -> &'static str {
        bn_alloc_cold();
        // Releasing the free heap chunks is what actually makes the next large
        // allocation a fresh mmap; the threshold alone would reuse them.
        bn_malloc_trim();
        if bn_mallopt_available() {
            "cold"
        } else {
            "cold_uncontrolled"
        }
    }

    /// This thread's cumulative minor-fault count on Linux via
    /// `getrusage(RUSAGE_THREAD)` (per-thread, unlike `/proc/self/stat` which is the
    /// process leader). `None` elsewhere (the warm/cold assertion is Linux-only).
    /// It reuses the 4c latch's `preempt::Rusage` so the crate has one
    /// `getrusage` signature (`clashing_extern_declarations`); `ru_minflt` is
    /// `longs[4]` (maxrss, ixrss, idrss, isrss, minflt, ...).
    #[cfg(all(not(miri), target_os = "linux", target_pointer_width = "64"))]
    fn bn_minor_faults() -> Option<u64> {
        use super::preempt::{RUSAGE_THREAD, Rusage, Timeval};
        // Declared directly: encodings has no `libc` dependency.
        unsafe extern "C" {
            fn getrusage(who: i32, usage: *mut Rusage) -> i32;
        }
        const N_MINFLT: usize = 4;
        let mut usage = Rusage {
            ru_utime: Timeval::default(),
            ru_stime: Timeval::default(),
            longs: [0; 14],
        };
        // SAFETY: `usage` is a valid, writable `struct rusage` (64-bit layout,
        // cross-checked against `libc` in the keyspace tests).
        let rc = unsafe { getrusage(RUSAGE_THREAD, &mut usage) };
        (rc == 0).then_some(usage.longs[N_MINFLT].max(0) as u64)
    }

    /// Windows: the bench thread is single-threaded during the capture, so the
    /// process-wide `PageFaultCount` is the capture's fault count (gate-spec
    /// `common.host_fresh_copy_probe.freshness`).
    #[cfg(all(not(miri), target_os = "windows"))]
    fn bn_minor_faults() -> Option<u64> {
        use windows_sys::Win32::System::ProcessStatus::{
            GetProcessMemoryInfo, PROCESS_MEMORY_COUNTERS,
        };
        use windows_sys::Win32::System::Threading::GetCurrentProcess;
        let mut counters = PROCESS_MEMORY_COUNTERS {
            cb: std::mem::size_of::<PROCESS_MEMORY_COUNTERS>() as u32,
            ..Default::default()
        };
        // SAFETY: `counters` is a valid, writable PROCESS_MEMORY_COUNTERS whose
        // `cb` is its own size.
        let ok = unsafe { GetProcessMemoryInfo(GetCurrentProcess(), &mut counters, counters.cb) };
        (ok != 0).then_some(counters.PageFaultCount as u64)
    }

    #[cfg(not(all(
        not(miri),
        any(
            all(target_os = "linux", target_pointer_width = "64"),
            target_os = "windows"
        )
    )))]
    fn bn_minor_faults() -> Option<u64> {
        None
    }

    /// One single-entry capture. Returns `(captured_bytes, capture_ms,
    /// minor_fault_delta)`; the fault delta is measured around the command, where the
    /// destination buffer is first touched.
    fn bn_capture_huge(source: &[u8]) -> (u64, f64, Option<u64>) {
        unsafe {
            let mut ty = Box::new(h_type());
            let ht = hashtable_create(&mut *ty);
            hashtable_set_resize_policy(ResizePolicy::Allow);
            {
                let mut tm = TableMut::__mint(ht);
                for i in 0..40u32 {
                    h_set(
                        &mut tm,
                        format!("f{i:03}").as_bytes(),
                        &[b'x'; 64],
                        entry::EXPIRY_NONE,
                    );
                }
                h_set(&mut tm, b"huge", source, entry::EXPIRY_NONE);
            }
            let inbox = attach_ht(ht, false);
            let mut tm = TableMut::__mint(ht);
            let faults_before = bn_minor_faults();
            reset_snapshot_metrics();
            l1_command_begin();
            assert!(h_del(&mut tm, b"huge"), "g2b huge: the entry exists");
            l1_command_end();
            let faults_after = bn_minor_faults();
            let m = snapshot_metrics();
            assert!(
                m.l1_capture_max_bytes > 0,
                "g2b huge: the capture copied the entry"
            );
            bn_drain_clone(&inbox);
            hashtable_release(ht);
            let delta = faults_before
                .zip(faults_after)
                .map(|(b, a)| a.saturating_sub(b));
            (
                m.l1_capture_max_bytes,
                m.l1_stall_max_us as f64 / 1000.0,
                delta,
            )
        }
    }

    struct BnHugeFit {
        json: String,
        t_b_huge: Option<f64>,
        valid: bool,
        reason: String,
        thp: Option<String>,
        page_size_used: u64,
    }

    /// Cold = a fresh mmap-backed destination per capture. Warm = the same process,
    /// after one discarded capture of the same size whose buffer was dropped, so the
    /// allocator holds the freed (already-touched) pages. The minor-fault delta must
    /// show the difference: warm at or below `warm_fault_fraction_max` and cold at
    /// or above `cold_fault_fraction_min` times s/page_size, where page_size follows
    /// the gate-spec THP rule (2 MiB when THP is `always`).
    fn bn_run_huge(
        spec: &BTreeMap<String, String>,
        reps: usize,
        spec_sizes: &[usize],
    ) -> BnHugeFit {
        let rules = bn_fit_rules(spec);
        let sizes = spec_sizes.to_vec();
        assert_eq!(
            sizes, G2B_HUGE_MIB,
            "g2b: huge sizes follow the gate spec (never a hard-coded ladder)"
        );
        let (page_size, thp) = bn_page_size_used();
        let max_mib = sizes
            .iter()
            .copied()
            .max()
            .expect("gate spec huge ladder is non-empty");
        let mut order = sizes.clone();
        order.sort_unstable();

        struct Sz {
            mib: usize,
            cold: Vec<f64>,
            warm: Vec<f64>,
            cold_faults: Vec<f64>,
            warm_faults: Vec<f64>,
            cold_json: Vec<String>,
            warm_json: Vec<String>,
        }
        let mut szs: Vec<Sz> = order
            .iter()
            .map(|&mib| Sz {
                mib,
                cold: Vec::new(),
                warm: Vec::new(),
                cold_faults: Vec::new(),
                warm_faults: Vec::new(),
                cold_json: Vec::new(),
                warm_json: Vec::new(),
            })
            .collect();
        let mut all_captured = true;

        // Start from glibc's defaults; each phase then sets its mode explicitly.
        bn_alloc_default();

        // Phase 1: every cold capture, before any warm capture leaves a large free
        // chunk in the heap. Cold mode makes each destination a fresh mmap.
        bn_alloc_cold();
        for (idx, &mib) in order.iter().enumerate() {
            let source = vec![b'h'; mib * 1024 * 1024];
            bn_refuse_low_memory(
                "g2b huge entry",
                (2 * source.len()) as u64 + 300 * 1024 * 1024,
            );
            for rep in 0..reps {
                let (cb, cms, cf) = bn_capture_huge(&source);
                all_captured = all_captured && cb > 0;
                szs[idx].cold.push(cms);
                if let Some(f) = cf {
                    szs[idx].cold_faults.push(f as f64);
                }
                szs[idx].cold_json.push(format!(
                    "{{\"rep\":{rep},\"capture_mb\":{:.6},\"capture_ms\":{cms:.6},\"minor_faults\":{}}}",
                    cb as f64 / (1024.0 * 1024.0),
                    bn_opt(cf.map(|f| f as f64))
                ));
            }
        }

        // Phase 2: warm. One discarded capture of the same size touches the pages and
        // drops its buffer; the measured capture then reuses them.
        bn_alloc_warm();
        for (idx, &mib) in order.iter().enumerate() {
            let source = vec![b'h'; mib * 1024 * 1024];
            for rep in 0..reps {
                let (db, _dms, _df) = bn_capture_huge(&source);
                assert!(db > 0, "g2b huge: the discarded capture copied the entry");
                let (wb, wms, wf) = bn_capture_huge(&source);
                all_captured = all_captured && wb > 0;
                szs[idx].warm.push(wms);
                if let Some(f) = wf {
                    szs[idx].warm_faults.push(f as f64);
                }
                szs[idx].warm_json.push(format!(
                    "{{\"rep\":{rep},\"capture_mb\":{:.6},\"capture_ms\":{wms:.6},\"minor_faults\":{}}}",
                    wb as f64 / (1024.0 * 1024.0),
                    bn_opt(wf.map(|f| f as f64))
                ));
            }
        }

        // Do not leave the huge section's thresholds in the process-global allocator
        // for the rate/byte/two_chain sections (ruling 3).
        bn_alloc_default();

        let mut size_json = Vec::new();
        let mut t_b_huge = None;
        for sz in &szs {
            let mib = sz.mib;
            let bytes = (mib * 1024 * 1024) as u64;
            let cold_max = sz.cold.iter().cloned().fold(0.0f64, f64::max);
            let warm_med = bn_median(sz.warm.clone());
            let pages = bytes as f64 / page_size as f64;
            let cold_fault_med =
                (!sz.cold_faults.is_empty()).then(|| bn_median(sz.cold_faults.clone()));
            let warm_fault_med =
                (!sz.warm_faults.is_empty()).then(|| bn_median(sz.warm_faults.clone()));
            let cold_min = sz.cold_faults.iter().cloned().fold(f64::INFINITY, f64::min);
            let warm_max = sz.warm_faults.iter().cloned().fold(0.0f64, f64::max);
            let freshness_verified = !sz.cold_faults.is_empty();
            // Every cold rep must fault its fresh pages, when this host can count.
            if freshness_verified {
                assert!(
                    bn_cold_fresh(cold_min, bytes, page_size, rules.cold_fault_fraction_min),
                    "g2b huge {mib} MiB: every cold capture must fault its fresh pages (min minor faults {cold_min} < {})",
                    rules.cold_fault_fraction_min * pages
                );
            }
            let warm_allowed = bn_warm_max_faults(bytes, page_size, rules.warm_fault_fraction_max);
            let warm_faults = (!sz.warm_faults.is_empty()).then_some(sz.warm_faults.as_slice());
            let (warm_valid, warm_reason) = bn_warm_publication(warm_faults, warm_allowed);
            // Only glibc `mallopt` can force the warm path; elsewhere the heap may
            // return the pages to the OS, so warm is measured and published but not
            // asserted. Never publish an unverified warm as valid.
            if bn_mallopt_available() && warm_faults.is_some() {
                assert!(
                    warm_max <= warm_allowed,
                    "g2b huge {mib} MiB: the warm capture must reuse the freed pages (max minor faults {warm_max} > {warm_allowed})"
                );
            }
            let warm_value = if warm_valid {
                bn_opt(Some(warm_med))
            } else {
                "null".to_string()
            };
            if mib == max_mib {
                t_b_huge = Some(cold_max / mib as f64);
            }
            size_json.push(format!(
                "{{\"mib\":{mib},\"cold_max_ms\":{cold_max:.6},\"warm_median_ms\":{},\"warm\":{{\"value\":{warm_value},\"valid\":{warm_valid},\"reason\":\"{warm_reason}\"}},\"freshness_verified\":{freshness_verified},\"page_size_used\":{page_size},\"cold_minor_faults_median\":{},\"warm_minor_faults_median\":{},\"cold_minor_faults_min\":{},\"warm_minor_faults_max\":{},\"expected_pages\":{pages:.0},\"cold_points\":[{}],\"warm_points\":[{}]}}",
                bn_opt(bn_warm_median(warm_valid, warm_med)),
                bn_opt(cold_fault_med),
                bn_opt(warm_fault_med),
                if sz.cold_faults.is_empty() { "null".to_string() } else { format!("{cold_min:.6}") },
                if sz.warm_faults.is_empty() { "null".to_string() } else { format!("{warm_max:.6}") },
                sz.cold_json.join(","),
                sz.warm_json.join(",")
            ));
        }
        let valid = all_captured && t_b_huge.is_some_and(|t| t > 0.0);
        let reason = if valid { "ok" } else { "no_capture" };
        let thp_json = match &thp {
            Some(s) => format!("\"{}\"", bn_json_escape(s)),
            None => "null".to_string(),
        };
        let json = format!(
            "{{\"sizes\":[{}],\"t_b_huge_ms_per_mib\":{},\"valid\":{valid},\"reason\":\"{}\",\"allocator_mode\":\"cold_then_warm\",\"thp\":{thp_json},\"page_size_used\":{page_size}}}",
            size_json.join(","),
            bn_opt(t_b_huge),
            bn_json_escape(reason)
        );
        BnHugeFit {
            json,
            t_b_huge,
            valid,
            reason: reason.to_string(),
            thp,
            page_size_used: page_size,
        }
    }

    // --- G2b: direct k checks -----------------------------------------------------------

    struct BnDirect {
        json: String,
        n_values: Vec<f64>,
    }

    fn bn_run_direct(
        _spec: &BTreeMap<String, String>,
        reps: usize,
        spec_k: &[usize],
        spec_mid: &[bool],
    ) -> BnDirect {
        let shape = BnShape::TinyHash;
        let buckets = 2048usize;
        let allocator_mode = bn_section_cold();
        let k_fields = spec_k.to_vec();
        let mid_rehash = spec_mid.to_vec();
        assert_eq!(
            k_fields, G2B_DIRECT_K,
            "g2b: direct k levels follow the gate spec"
        );
        assert_eq!(
            mid_rehash, G2B_DIRECT_MID,
            "g2b: direct mid-rehash levels follow the gate spec"
        );
        let mut out = Vec::new();
        let mut n_values = Vec::new();
        for &k in &k_fields {
            for &mid in &mid_rehash {
                for rep in 0..reps {
                    let (_ty, ht, counts, _first) = unsafe { bn_build_fixed(shape, buckets, 34) };
                    // Craft `k` new fields, one per bucket 0..k.
                    let mut keys: Vec<Option<Vec<u8>>> = vec![None; k];
                    let mask = (buckets - 1) as u64;
                    let mut i = 1usize << 32;
                    let mut key = vec![0u8; shape.member_bytes()];
                    while keys.iter().any(|x| x.is_none()) {
                        bn_key_into(shape, i, &mut key);
                        let b = (hashtable_gen_hash_function(&key) & mask) as usize;
                        if b < k && keys[b].is_none() {
                            keys[b] = Some(key.clone());
                        }
                        i += 1;
                    }
                    let keys: Vec<Vec<u8>> = keys.into_iter().map(|x| x.unwrap()).collect();
                    let _pre_n: usize = keys
                        .iter()
                        .map(|kk| {
                            let b = (hashtable_gen_hash_function(kk) & mask) as usize;
                            counts[b]
                        })
                        .sum();
                    if mid {
                        unsafe {
                            test_pause_rehash(ht);
                            let target = hashtable_size(ht) + 1;
                            assert!(
                                hashtable_expand(ht, target),
                                "bench: direct-check mid-rehash expansion"
                            );
                        }
                    }
                    let inbox = unsafe { attach_ht(ht, false) };
                    if mid {
                        unsafe { test_resume_rehash(ht) };
                    }
                    let mut value = vec![0u8; shape.value_bytes()];
                    bn_value_into(shape, 0, &mut value);
                    let (bytes, us, _wall) = unsafe {
                        let mut tm = TableMut::__mint(ht);
                        reset_snapshot_metrics();
                        l1_command_begin();
                        for kk in &keys {
                            bn_insert(shape, &mut tm, kk, &value);
                        }
                        l1_command_end();
                        let m = snapshot_metrics();
                        (m.l1_capture_max_bytes, m.l1_stall_max_us, 0u64)
                    };
                    bn_drain_clone(&inbox);
                    unsafe { hashtable_release(ht) };
                    let n = bytes / shape.entry_bytes() as u64;
                    n_values.push(n as f64);
                    out.push(format!(
                        "{{\"k\":{k},\"mid_rehash\":{mid},\"rep\":{rep},\"K\":{k},\"N\":{n},\"allocator_mode\":\"{allocator_mode}\",\"capture_mb\":{:.6},\"capture_ms\":{:.6}}}",
                        bytes as f64 / (1024.0 * 1024.0),
                        us as f64 / 1000.0
                    ));
                }
            }
        }
        BnDirect {
            json: format!("[{}]", out.join(",")),
            n_values,
        }
    }

    // --- G2b: two-chain ladder ----------------------------------------------------------

    /// Encoded hash item length: `varint(flen) | field | varint(vlen) | value`
    /// (no expiry). Used so the two-chain assertion checks the real captured bytes.
    fn bn_hash_item_bytes(field_len: usize, value_len: usize) -> usize {
        super::varint_len(field_len) + field_len + super::varint_len(value_len) + value_len
    }

    /// The spec workload (ruling 1): one two-field HSET in two distinct chains, each
    /// target field one entry of Sigma/2 bytes (the 8-byte field name is included in
    /// the entry size), and each chain also holds `OTHER_PER_CHAIN` small 8-byte
    /// entries that the capture walks and that are listed in the JSON. No mid-rehash:
    /// the captured entry count is exactly 2 + 2*OTHER_PER_CHAIN.
    fn bn_run_two_chain(
        spec: &BTreeMap<String, String>,
        fork_min: f64,
        reps: usize,
        spec_sigmas: &[usize],
    ) -> String {
        const OTHER_PER_CHAIN: usize = 8;
        const OTHER_ENTRY_BYTES: u64 = 8;
        const BUCKETS: usize = 16;
        let slack = bn_spec_f64(spec, "cells.G2b.fork_slack_ms");
        let bar = fork_min + slack;
        let cold_fraction = bn_spec_f64(
            spec,
            "cells.G2b.sweep_axes.huge.freshness.cold_fault_fraction_min",
        );
        let shape = BnShape::TinyHash;
        let sigmas = spec_sigmas.to_vec();
        assert_eq!(
            sigmas, G2B_SIGMA_MIB,
            "g2b: two_chain sigma ladder follows the gate spec (never a hard-coded ladder)"
        );
        let (page_size, _thp) = bn_page_size_used();
        let allocator_mode = bn_section_cold();
        let captured_entry_count = 2 + 2 * OTHER_PER_CHAIN;
        let other_entries_json = format!(
            "[{{\"chain\":0,\"count\":{OTHER_PER_CHAIN},\"entry_bytes\":{OTHER_ENTRY_BYTES}}},{{\"chain\":1,\"count\":{OTHER_PER_CHAIN},\"entry_bytes\":{OTHER_ENTRY_BYTES}}}]"
        );
        let mut out = Vec::new();
        for &sigma in &sigmas {
            let sigma_bytes = (sigma * 1024 * 1024) as u64;
            // The spec workload: each of the two target field VALUES is Sigma/2
            // bytes (over-the-wire HSTRLEN == Sigma/2). The captured pre-image item
            // adds the field name and the two varint prefixes; the JSON lists them.
            let big_value = (sigma_bytes / 2) as usize;
            assert_eq!(
                big_value as u64,
                sigma_bytes / 2,
                "two_chain: each target value must be Sigma/2 bytes"
            );
            let small_value = vec![b'w'; OTHER_ENTRY_BYTES as usize];
            let big_item = bn_hash_item_bytes(8, big_value);
            let small_item = bn_hash_item_bytes(8, OTHER_ENTRY_BYTES as usize);
            let expected_bytes = (2 * big_item + 2 * OTHER_PER_CHAIN * small_item) as u64;
            let mut points = Vec::new();
            let mut all_pass = true;
            let mut cold_faults = Vec::new();
            for rep in 0..reps {
                bn_refuse_low_memory("g2b two-chain", 2 * sigma_bytes + 300 * 1024 * 1024);
                let mut ty = Box::new(bn_type(shape));
                let ht = unsafe { hashtable_create(&mut *ty) };
                hashtable_set_resize_policy(ResizePolicy::Allow);
                unsafe { bn_expand_to(ht, BUCKETS) };
                // Find one big field and OTHER small fields in each of buckets 0 and 1.
                let mut big_keys: [Option<Vec<u8>>; 2] = [None, None];
                let mut small_keys: [Vec<Vec<u8>>; 2] = [Vec::new(), Vec::new()];
                {
                    let mask = (BUCKETS - 1) as u64;
                    let mut i = 1usize << 32;
                    while big_keys.iter().any(|x| x.is_none())
                        || small_keys[0].len() < OTHER_PER_CHAIN
                        || small_keys[1].len() < OTHER_PER_CHAIN
                    {
                        let key = bn_key(shape, i);
                        let b = (hashtable_gen_hash_function(&key) & mask) as usize;
                        if b < 2 {
                            if big_keys[b].is_none() {
                                big_keys[b] = Some(key);
                            } else if small_keys[b].len() < OTHER_PER_CHAIN {
                                small_keys[b].push(key);
                            }
                        }
                        i += 1;
                        assert!(i < 1usize << 40, "bench: two-chain search exhausted");
                    }
                }
                let big_keys: [Vec<u8>; 2] = big_keys.map(|k| k.expect("two-chain big key"));
                let old_big = vec![b'x'; big_value];
                {
                    let _hold = PolicyHold::acquire();
                    unsafe {
                        let mut tm = TableMut::__mint(ht);
                        for b in 0..2 {
                            bn_insert(shape, &mut tm, &big_keys[b], &old_big);
                            for key in &small_keys[b] {
                                bn_insert(shape, &mut tm, key, &small_value);
                            }
                        }
                        assert_eq!(
                            hashtable_size(ht),
                            2 + 2 * OTHER_PER_CHAIN,
                            "two-chain: exactly two big entries plus the listed small entries"
                        );
                        assert_eq!(hashtable_buckets(ht), BUCKETS);
                    }
                }
                // The capture buffer (`Partial::buf`) is preallocated at attach, so
                // the fault delta must start before `attach_ht`, not at the command.
                // Re-assert cold mode here: glibc's dynamic mmap threshold can rise
                // again while the table is built, so set it immediately before the
                // capture (the huge section does the same per rep).
                bn_section_cold();
                let new_big = vec![b'y'; big_value];
                let faults_before = bn_minor_faults();
                let inbox = unsafe { attach_ht(ht, false) };
                let (bytes, us, _wall) = unsafe {
                    let mut tm = TableMut::__mint(ht);
                    reset_snapshot_metrics();
                    l1_command_begin();
                    // One command: a two-field HSET, Sigma/2 entry bytes each.
                    h_set(&mut tm, &big_keys[0], &new_big, entry::EXPIRY_NONE);
                    h_set(&mut tm, &big_keys[1], &new_big, entry::EXPIRY_NONE);
                    l1_command_end();
                    let m = snapshot_metrics();
                    (m.l1_capture_max_bytes, m.l1_stall_max_us, 0u64)
                };
                let faults_after = bn_minor_faults();
                if let Some((b, a)) = faults_before.zip(faults_after) {
                    cold_faults.push(a.saturating_sub(b) as f64);
                }
                let rep_faults = faults_before
                    .zip(faults_after)
                    .map(|(b, a)| a.saturating_sub(b));
                assert_eq!(
                    bytes,
                    expected_bytes,
                    "two_chain: the capture must be the two Sigma/2 entries plus the {} listed 8-byte chain entries (got {bytes} B, expected {expected_bytes} B)",
                    2 * OTHER_PER_CHAIN
                );
                bn_drain_clone(&inbox);
                unsafe { hashtable_release(ht) };
                let ms = us as f64 / 1000.0;
                let pass = ms <= bar;
                all_pass &= pass;
                points.push(format!(
                    "{{\"rep\":{rep},\"capture_mb\":{:.6},\"capture_ms\":{ms:.6},\"minor_faults\":{},\"captured_entry_count\":{captured_entry_count},\"bar_ms\":{bar:.6},\"pass\":{pass}}}",
                    bytes as f64 / (1024.0 * 1024.0),
                    bn_opt(rep_faults.map(|f| f as f64))
                ));
            }
            if !cold_faults.is_empty() {
                let cold_min = cold_faults.iter().cloned().fold(f64::INFINITY, f64::min);
                // At least one full Sigma/2 entry is a fresh mmap per rep. (The
                // clone destination may be recycled between the command's two
                // fields, so the full 2*Sigma/2 capture need not all fault; a
                // warmed rep still faults ~0 and fails this check.)
                let fresh_bytes = big_value as u64;
                assert!(
                    bn_cold_fresh(cold_min, fresh_bytes, page_size, cold_fraction),
                    "g2b two_chain {sigma} MiB: every rep must fault its fresh pages (min minor faults {cold_min} < {})",
                    cold_fraction * (fresh_bytes as f64 / page_size as f64)
                );
            }
            out.push(format!(
                "{{\"sigma_mib\":{sigma},\"big_field_bytes\":8,\"big_value_bytes\":{big_value},\"big_item_bytes\":{big_item},\"two_fields\":2,\"other_entries_per_chain\":{OTHER_PER_CHAIN},\"other_entry_value_bytes\":{OTHER_ENTRY_BYTES},\"other_entry_item_bytes\":{small_item},\"captured_entry_count\":{captured_entry_count},\"expected_capture_bytes\":{expected_bytes},\"source_chain_bytes\":{sigma_bytes},\"other_entries\":{other_entries_json},\"bar_ms\":{bar:.6},\"allocator_mode\":\"{allocator_mode}\",\"freshness_verified\":{},\"all_pass_informational\":{all_pass},\"points\":[{}]}}",
                !cold_faults.is_empty(),
                points.join(",")
            ));
        }
        format!("[{}]", out.join(","))
    }

    /// top_level_rates (gate-spec v8.4): a top-level value and every bound derived
    /// from it are published only when every shape's fit is valid. The first
    /// invalid shape supplies `shape_invalid:<shape>`.
    fn bn_shape_invalid_reason(shapes: &[(&str, bool)]) -> Option<String> {
        shapes
            .iter()
            .find(|(_, valid)| !valid)
            .map(|(name, _)| format!("shape_invalid:{name}"))
    }

    /// A published rate/bound (ruling 4): `{value, valid, reason}`. An invalid fit or
    /// a missing value is `value: null` with a reason, never a number.
    fn bn_published_obj(value: Option<f64>, valid: bool, reason: &str) -> String {
        if valid
            && let Some(v) = value
            && v.is_finite()
        {
            return format!("{{\"value\":{v:.6},\"valid\":true,\"reason\":\"ok\"}}");
        }
        format!(
            "{{\"value\":null,\"valid\":false,\"reason\":\"{}\"}}",
            bn_json_escape(reason)
        )
    }

    /// A published bound: it inherits its fit's validity and is nulled when outside the
    /// measured range of its axis (`outside_measured_range`). Returns the JSON object
    /// and the value actually published, so the bench can assert the range rule.
    fn bn_bound(
        value: Option<f64>,
        fit_valid: bool,
        fit_reason: &str,
        lo: f64,
        hi: f64,
    ) -> (String, Option<f64>) {
        if !fit_valid || value.is_none() {
            let reason = if fit_valid { "unavailable" } else { fit_reason };
            return (bn_published_obj(None, false, reason), None);
        }
        let v = value.expect("checked above");
        if !v.is_finite() || v < lo || v > hi {
            return (
                bn_published_obj(None, false, "outside_measured_range"),
                None,
            );
        }
        (bn_published_obj(Some(v), true, "ok"), Some(v))
    }

    /// G2b: rates, byte sweep, single-entry captures, direct checks and the two-chain
    /// ladder. Every size, ladder and k level is read from the gate spec (ruling 5).
    /// Required env: `ADR10_SPEC`, `ADR10_G2B_VALKEY_FORK_MIN_MS` and
    /// `ADR10_G2B_FORK_MIN_SOURCE`. Optional: `ADR10_G2B_LLC_BYTES`,
    /// `ADR10_G2B_K_LEVELS`, `ADR10_G2B_SMOKE`, `ADR10_G2B_STRICT`, `ADR10_OUT`.
    #[test]
    #[ignore = "ADR-0010 (c) 4e-2b fix2 G2b bench; run explicitly in release"]
    fn g2b_capture_bench() {
        let spec = bn_spec_required();
        let fork_min = bn_env_f64("ADR10_G2B_VALKEY_FORK_MIN_MS")
            .expect("g2b requires --valkey-fork-min-ms (ADR10_G2B_VALKEY_FORK_MIN_MS)");
        assert!(fork_min > 0.0, "the fork minimum is positive");
        let fork_min_source = bn_env("ADR10_G2B_FORK_MIN_SOURCE")
            .expect("g2b requires --valkey-fork-min-source (provenance is mandatory)");
        let smoke = bn_flag("ADR10_G2B_SMOKE");
        let strict = bn_flag("ADR10_G2B_STRICT");
        let slack = bn_spec_f64(&spec, "cells.G2b.fork_slack_ms");
        let reps = bn_spec_u64(&spec, "cells.G2b.fit_validity.reps_min") as usize;
        let reps_min = bn_spec_u64(&spec, "cells.G2b.fit_validity.reps_min") as usize;
        assert!(
            reps >= reps_min && reps >= 5,
            "g2b: every rate fit, capture and two_chain size needs >= 5 reps"
        );
        let (llc_bytes, llc_source) = bn_llc_bytes();
        hashtable_set_hash_function_seed(&ADR10_SEED);
        hashtable_set_resize_policy(ResizePolicy::Allow);
        // Every ladder comes from the spec; the run functions assert they use it.
        let huge_sizes = bn_spec_usize_list(&spec, "cells.G2b.sweep_axes.huge.mib");
        let byte_targets = bn_spec_usize_list(&spec, "cells.G2b.sweep_axes.bytes.mb");
        let two_chain_sigmas = bn_spec_usize_list(&spec, "cells.G2b.two_chain.sigma_mib");
        let direct_k = bn_spec_usize_list(&spec, "cells.G2b.direct_checks.k_fields");
        let direct_mid = bn_spec_bool_list(&spec, "cells.G2b.direct_checks.mid_rehash");

        // Single-entry captures first: the heap is still free of the large chunks the
        // rate/byte tables would leave behind, so the cold path really is cold.
        let huge = bn_run_huge(&spec, reps, &huge_sizes);
        let hash_rate = bn_run_rate_shape(BnShape::TinyHash, &spec, llc_bytes, reps);
        let set_rate = bn_run_rate_shape(BnShape::TinySet, &spec, llc_bytes, reps);
        if strict {
            // The method must be identifiable even when laptop noise fails the
            // fit-validity thresholds: the 2-D design is rank-deficient exactly when
            // the scaled condition number is infinite (the pre-fix fixed-fill sweep).
            for f in [&hash_rate, &set_rate] {
                assert!(
                    f.reason != "rank_deficient" && f.reason != "ill_conditioned",
                    "G2b: the rate design is not identifiable (rank / condition number)"
                );
            }
        }
        let val_hash = bn_run_validation(BnShape::Hash100b, &spec, llc_bytes, &hash_rate, reps);
        let val_set = bn_run_validation(BnShape::Set100b, &spec, llc_bytes, &set_rate, reps);
        let byte_fit = bn_run_byte_sweep(&spec, reps, &byte_targets);
        let direct = bn_run_direct(&spec, reps, &direct_k, &direct_mid);
        let two_chain_json = bn_run_two_chain(&spec, fork_min, reps, &two_chain_sigmas);

        if strict {
            assert_ne!(
                byte_fit.reason, "rank_deficient",
                "G2b: the t_b design is rank-deficient"
            );
            assert!(
                huge.valid,
                "G2b: the single-entry captures are valid ({})",
                huge.reason
            );
        }

        // v8.4 top_level_rates: a top-level rate and every bound derived from it is
        // published only when EVERY shape's fit is valid; otherwise the first
        // invalid shape supplies `shape_invalid:<shape>`. Per-shape values stay in
        // `rates[]` regardless.
        let top_invalid = bn_shape_invalid_reason(&[
            (BnShape::TinyHash.name(), hash_rate.valid),
            (BnShape::TinySet.name(), set_rate.valid),
        ]);
        let top_valid = top_invalid.is_none();
        let top_reason = top_invalid.as_deref().unwrap_or("ok");
        // Conservative top-level rate: the valid fit with the larger t_e.
        let mut chosen = &hash_rate;
        if top_valid && set_rate.t_e_ms.unwrap_or(f64::MIN) > hash_rate.t_e_ms.unwrap_or(f64::MIN) {
            chosen = &set_rate;
        }
        let budget = fork_min + slack;

        let t_c_obj = bn_published_obj(chosen.t_c_ms, top_valid, top_reason);
        let t_e_obj = bn_published_obj(chosen.t_e_ms, top_valid, top_reason);
        let t_b_obj = bn_published_obj(byte_fit.t_b, byte_fit.valid, &byte_fit.reason);
        let t_b_huge_obj = bn_published_obj(huge.t_b_huge, huge.valid, &huge.reason);

        // Measured N range: both rate shapes' sweeps plus the direct checks.
        let mut n_lo = hash_rate.n_lo.min(set_rate.n_lo);
        let mut n_hi = hash_rate.n_hi.max(set_rate.n_hi);
        for &n in &direct.n_values {
            n_lo = n_lo.min(n);
            n_hi = n_hi.max(n);
        }
        let sigma_lo = *two_chain_sigmas.iter().min().expect("spec ladder") as f64;
        let sigma_hi = *two_chain_sigmas.iter().max().expect("spec ladder") as f64;
        let e_lo = *huge_sizes.iter().min().expect("spec ladder") as f64;
        let e_hi = *huge_sizes.iter().max().expect("spec ladder") as f64;

        let n_max_raw = top_valid
            .then(|| chosen.t_e_ms.filter(|t| *t > 0.0).map(|t| budget / t))
            .flatten();
        let sigma_max_raw = byte_fit
            .valid
            .then(|| byte_fit.t_b.filter(|t| *t > 0.0).map(|t| budget / t))
            .flatten();
        let e_max_raw = huge
            .valid
            .then(|| huge.t_b_huge.filter(|t| *t > 0.0).map(|t| slack / t))
            .flatten();
        let (n_max_obj, n_max_pub) = bn_bound(n_max_raw, top_valid, top_reason, n_lo, n_hi);
        let (sigma_max_obj, sigma_max_pub) = bn_bound(
            sigma_max_raw,
            byte_fit.valid,
            &byte_fit.reason,
            sigma_lo,
            sigma_hi,
        );
        let (e_max_obj, e_max_pub) = bn_bound(e_max_raw, huge.valid, &huge.reason, e_lo, e_hi);

        // The range rule is a method invariant, not just formatting: a published bound
        // that is outside its measured axis is a bug (finding 4).
        if let Some(v) = n_max_pub {
            assert!(
                v >= n_lo && v <= n_hi,
                "G2b: n_max {v} published outside the measured N range [{n_lo}, {n_hi}]"
            );
        }
        if let Some(v) = sigma_max_pub {
            assert!(
                v >= sigma_lo && v <= sigma_hi,
                "G2b: sigma_max_mb {v} published outside the measured sigma range [{sigma_lo}, {sigma_hi}]"
            );
        }
        if let Some(v) = e_max_pub {
            assert!(
                v >= e_lo && v <= e_hi,
                "G2b: e_max_mib {v} published outside the measured capture range [{e_lo}, {e_hi}]"
            );
        }

        let pvm = format!("[{val_hash},{val_set}]");
        let thp_json = match &huge.thp {
            Some(s) => format!("\"{}\"", bn_json_escape(s)),
            None => "null".to_string(),
        };
        let out = format!(
            "{{\"schema\":\"ferrokv.adr0010.4e2b.g2b.v2\",\"method\":\"2d_K_L_rates\",\"method_change\":\"K is swept on each chain length L from cells.G2b.fit_validity.chain_lengths (N=L*K would be collinear at one fixed fill); the fit uses the measured N with nominal N=K*L and measured/nominal reported per point; the standardised condition number of [1,K,N] (intercept kept, other columns centred and unit-norm) must be <= cells.G2b.fit_validity.kappa_max; t_c<0 or t_e<0 is negative_rate; 100*se(t_e)/t_e above cells.G2b.fit_validity.t_e_rel_se_max_pct is t_e_se; a table whose measured mean chain length or a K>=16 point whose mean N is outside cells.G2b.fit_validity.chain_length_tolerance_pct is chain_length_unverified; top-level rates and n_max are published only when every shape fit is valid (cells.G2b.top_level_rates)\",\"fork_min_ms\":{fork_min:.6},\"fork_min_source\":\"{}\",\"smoke\":{smoke},\"fork_slack_ms\":{slack:.6},\"reps\":{reps},\"llc_bytes\":{llc_bytes},\"llc_source\":\"{}\",\"thp\":{thp_json},\"page_size_used\":{},\"t_c_ms\":{},\"t_e_ms\":{},\"t_b_ms_per_mb\":{},\"t_b_huge_ms_per_mib\":{},\"n_max\":{},\"sigma_max_mb\":{},\"e_max_mib\":{},\"n_range\":{{\"lo\":{n_lo:.3},\"hi\":{n_hi:.3}}},\"sigma_range_mib\":{{\"lo\":{sigma_lo:.3},\"hi\":{sigma_hi:.3}}},\"huge_range_mib\":{{\"lo\":{e_lo:.3},\"hi\":{e_hi:.3}}},\"bounds_informational\":true,\"rates\":[{},{}],\"validation_100b\":{},\"predicted_vs_measured\":{},\"byte_sweep\":{},\"huge\":{},\"direct_checks\":{},\"two_chain\":{}}}",
            bn_json_escape(&fork_min_source),
            bn_json_escape(&llc_source),
            huge.page_size_used,
            t_c_obj,
            t_e_obj,
            t_b_obj,
            t_b_huge_obj,
            n_max_obj,
            sigma_max_obj,
            e_max_obj,
            hash_rate.json,
            set_rate.json,
            pvm,
            pvm,
            byte_fit.json,
            huge.json,
            direct.json,
            two_chain_json,
        );
        println!("ADR10_G2B {out}");
        if let Some(path) = bn_env("ADR10_OUT") {
            std::fs::write(&path, format!("{out}\n")).expect("write g2b json");
        }
    }

    fn bn_json_escape(s: &str) -> String {
        s.replace('\\', "\\\\").replace('"', "\\\"")
    }

    // --- G10 step -----------------------------------------------------------------------

    fn bn_pump_budget(inbox: &Arc<super::CloneInbox>, budget_us: u64, wait: bool) {
        let mut guard = 0u32;
        while open_count() > 0 {
            let deadline = Instant::now() + Duration::from_micros(budget_us);
            if wait {
                pump_wait(deadline);
            } else {
                pump(deadline);
            }
            while inbox.pop().is_some() {}
            guard += 1;
            assert!(guard < 10_000_000, "bench: pump did not seal");
        }
    }

    struct G10Run {
        metrics: super::SnapshotMetrics,
        samples: Vec<StepSample>,
    }

    /// One G10 run: copy path (`copy == true`) or the adopted pinned-reclaim path.
    fn bn_g10_run(copy: bool, huge: &[u8], budget_us: u64, wait: bool) -> G10Run {
        unsafe {
            if copy {
                let mut ty = Box::new(h_type());
                let ht = hashtable_create(&mut *ty);
                hashtable_set_resize_policy(ResizePolicy::Allow);
                {
                    let mut tm = TableMut::__mint(ht);
                    for i in 0..40u32 {
                        h_set(
                            &mut tm,
                            format!("f{i:03}").as_bytes(),
                            &[b'x'; 64],
                            entry::EXPIRY_NONE,
                        );
                    }
                    h_set(&mut tm, b"huge", huge, entry::EXPIRY_NONE);
                }
                let inbox = attach_ht(ht, false);
                reset_snapshot_metrics();
                step_probe_start();
                bn_pump_budget(&inbox, budget_us, wait);
                let samples = step_probe_take();
                let metrics = snapshot_metrics();
                hashtable_release(ht);
                G10Run { metrics, samples }
            } else {
                let _cap = BioCapture::install();
                let ty = shared_h_type();
                let ht = hashtable_create(ty);
                hashtable_set_resize_policy(ResizePolicy::Allow);
                {
                    let mut tm = TableMut::__mint(ht);
                    for i in 0..40u32 {
                        h_set(
                            &mut tm,
                            format!("g{i:03}").as_bytes(),
                            &[b'y'; 64],
                            entry::EXPIRY_NONE,
                        );
                    }
                    h_set(&mut tm, b"huge", huge, entry::EXPIRY_NONE);
                }
                let inbox = attach_ht(ht, false);
                hashtable_release(ht);
                reset_snapshot_metrics();
                step_probe_start();
                bn_pump_budget(&inbox, budget_us, wait);
                let samples = step_probe_take();
                let metrics = snapshot_metrics();
                let jobs = take_bio_jobs();
                while inbox.pop().is_some() {}
                run_jobs(jobs);
                G10Run { metrics, samples }
            }
        }
    }

    fn bn_step_summary(samples: &[StepSample]) -> String {
        let walls: Vec<u64> = samples.iter().map(|s| s.wall_us).collect();
        let cpus: Vec<u64> = samples.iter().filter_map(|s| s.cpu_us).collect();
        let off: Vec<u64> = samples
            .iter()
            .filter_map(|s| s.cpu_us.map(|c| s.wall_us.saturating_sub(c)))
            .collect();
        if cpus.is_empty() {
            format!(
                "{{\"steps\":{},\"wall_max_us\":{},\"wall_p999_us\":{},\"cpu_available\":false}}",
                walls.len(),
                walls.iter().copied().max().unwrap_or(0),
                bn_p999(&walls)
            )
        } else {
            format!(
                "{{\"steps\":{},\"wall_max_us\":{},\"wall_p999_us\":{},\"cpu_max_us\":{},\"cpu_p999_us\":{},\"off_cpu_max_us\":{},\"off_cpu_p999_us\":{},\"cpu_available\":true}}",
                walls.len(),
                walls.iter().copied().max().unwrap_or(0),
                bn_p999(&walls),
                cpus.iter().copied().max().unwrap_or(0),
                bn_p999(&cpus),
                off.iter().copied().max().unwrap_or(0),
                bn_p999(&off)
            )
        }
    }

    /// G10-step: copy and reclaim paths under the four production pump budgets, with
    /// `g10_invariant_pass` and `ceiling_trigger_pass` evaluated exactly as the YAML
    /// defines them, plus the per-step wall/CPU max and p99.9 over `reps` (>= 3).
    #[test]
    #[ignore = "ADR-0010 (c) 4e-2b fix1 G10 step bench; run explicitly in release"]
    fn g10_step_bench() {
        let spec = bn_spec_required();
        let ceiling = bn_spec_u64(&spec, "cells.G10.ceiling_us");
        let trigger = bn_spec_u64(&spec, "cells.G10.copy_step_ceiling_trigger_us");
        let invariant_max = bn_spec_u64(&spec, "cells.G10.invariant_max_us");
        let floor = bn_spec_u64(&spec, "cells.G10.ceiling_min_us_for_red");
        let regimes = [
            (
                "ceiling",
                bn_spec_u64(&spec, "cells.G2b.pump_regimes_for_g10_step.ceiling_us"),
                false,
            ),
            (
                "cap",
                bn_spec_u64(&spec, "cells.G2b.pump_regimes_for_g10_step.cap_us"),
                false,
            ),
            (
                "idle",
                bn_spec_u64(&spec, "cells.G2b.pump_regimes_for_g10_step.idle_us"),
                false,
            ),
            (
                "wait",
                bn_spec_u64(&spec, "cells.G2b.pump_regimes_for_g10_step.wait_us"),
                true,
            ),
        ];
        // The wire-op ladder is the spec's; the step bench defaults to its largest
        // size (a single huge entry) instead of a hard-coded constant.
        let wire_sizes = bn_spec_usize_list(&spec, "cells.G10.wire_ops.sizes_mib");
        let default_mib = *wire_sizes.iter().max().expect("wire ladder");
        let mib = bn_env_usize("ADR10_G10_MIB").unwrap_or(default_mib);
        assert!((1..=64).contains(&mib), "G10 step entry is 1..64 MiB");
        let reps = bn_env_usize("ADR10_G10_REPS").unwrap_or(3).max(3);
        let strict = bn_flag("ADR10_G10_STRICT");
        let huge = vec![b'k'; mib * 1024 * 1024];

        let mut regime_json = Vec::new();
        let mut all_invariant = true;
        let mut all_trigger_pass = true;
        for (name, budget, wait) in regimes {
            let mut path_json = Vec::new();
            for copy in [true, false] {
                let mut copy_step_max = 0u64;
                let mut pump_call_max = 0u64;
                let mut samples = Vec::new();
                for _ in 0..reps {
                    let run = bn_g10_run(copy, &huge, budget, wait);
                    assert!(
                        !run.samples.is_empty(),
                        "G10: the probe recorded no copy step"
                    );
                    assert!(
                        run.metrics.pump_call_max_us >= run.metrics.copy_step_max_us,
                        "G10: a pump call must contain its max step"
                    );
                    copy_step_max = copy_step_max.max(run.metrics.copy_step_max_us);
                    pump_call_max = pump_call_max.max(run.metrics.pump_call_max_us);
                    samples.extend(run.samples);
                }
                // formulas.g10_invariant: pump <= ceiling + step AND ceiling + step <= max.
                let invariant = pump_call_max <= ceiling + copy_step_max
                    && ceiling + copy_step_max <= invariant_max;
                // cells.G10.ceiling_trigger: a step over the trigger fails G10 for the run.
                let trigger_pass = copy_step_max <= trigger;
                // formulas.g10_ceiling_rule: lower the ceiling, never raise; floor check.
                let after = ceiling.min(invariant_max.saturating_sub(copy_step_max));
                all_invariant &= invariant;
                all_trigger_pass &= trigger_pass;
                path_json.push(format!(
                    "{{\"copy_step_max_us\":{copy_step_max},\"pump_call_max_us\":{pump_call_max},\"g10_invariant_pass\":{invariant},\"ceiling_trigger_pass\":{trigger_pass},\"ceiling_after_rule_us\":{after},\"ceiling_below_floor\":{},\"step\":{}}}",
                    after < floor,
                    bn_step_summary(&samples)
                ));
            }
            regime_json.push(format!(
                "{{\"regime\":\"{name}\",\"budget_us\":{budget},\"source\":\"{}\",\"copy\":{},\"reclaim\":{}}}",
                if wait { "wait" } else { "tick" },
                path_json[0],
                path_json[1]
            ));
        }
        let out = format!(
            "{{\"schema\":\"ferrokv.adr0010.4e2b.g10.v2\",\"huge_mib\":{mib},\"reps\":{reps},\"ceiling_us\":{ceiling},\"copy_step_ceiling_trigger_us\":{trigger},\"invariant_max_us\":{invariant_max},\"ceiling_floor_us\":{floor},\"regimes\":[{}],\"g10_invariant_pass_all\":{all_invariant},\"ceiling_trigger_pass_all\":{all_trigger_pass}}}",
            regime_json.join(",")
        );
        println!("ADR10_G10 {out}");
        if let Some(path) = bn_env("ADR10_OUT") {
            std::fs::write(&path, format!("{out}\n")).expect("write g10 json");
        }
        if strict {
            assert!(all_invariant, "G10: g10_invariant_pass is false ({out})");
            assert!(
                all_trigger_pass,
                "G10: ceiling_trigger_pass is false ({out})"
            );
        }
    }
}
