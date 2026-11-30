// Copyright (c) 2006-2020, Redis Ltd. All rights reserved.
// Copyright (c) 2024-present, Valkey contributors. All rights reserved.
#![forbid(unsafe_code)]

use bigdecimal::{BigDecimal, RoundingMode};
use num_bigint::BigInt;
mod aof;
mod blocked;
mod client_list;
mod command_flags;
mod command_table;
mod commands;
mod config;
mod digest;
mod expiry;
#[cfg(feature = "gate-negative-hooks")]
mod gate_negative;
mod hash_cmds;
mod info;
mod list_cmds;
mod network;
mod notify;
mod propagation;
mod protocol;
mod rdb_load;
mod sds_model;
mod set_cmds;
mod sha1;
mod snapshot;
mod watch;

use command_flags::{CMD_MAY_REPLICATE, CMD_WRITE};
use command_table::{CommandInfo, CommandName, lookup_routed};
use keyspace::KvStore;
use keyspace::{Encoding, SdsState, StrKind};
use mio::net::{TcpListener, TcpStream};
use mio::{Events, Interest, Poll, Token};
use protocol::{
    arity, array, array_nullable, bulk, err, integer, null, null_array, scan_reply, simple, syntax,
    unknown_command, wrong,
};
use resp::{Command, Decoder};
use rustc_apfloat::ieee::X87DoubleExtended;
use rustc_apfloat::{Category, Float, Round};
use sds_model::Sds;
use std::collections::HashMap;
use std::io;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const DB_COUNT: usize = 16;
const PROTO_MAX_BULK_LEN: usize = 512 * 1024 * 1024;

/// Buckets of `snapshot_iter_hist`: 0 µs plus powers of two up to 2^32 µs.
const SNAPSHOT_ITER_HIST_BUCKETS: usize = 33;

/// Histogram bucket for one iteration duration: 0 for exactly 0 µs, and
/// `ilog2(us) + 1` otherwise (so bucket `b > 0` spans `[2^(b-1), 2^b)`).
fn snapshot_iter_bucket(us: u64) -> usize {
    if us == 0 {
        0
    } else {
        ((us.ilog2() as usize) + 1).min(SNAPSHOT_ITER_HIST_BUCKETS - 1)
    }
}

/// Representative lower bound of a histogram bucket, used for the median.
fn snapshot_iter_bucket_lower_us(bucket: usize) -> u64 {
    if bucket == 0 { 0 } else { 1u64 << (bucket - 1) }
}

/// Valkey's 100 ms instantaneous-metric window (`STATS_METRIC_SAMPLES`, server.c).
const INST_METRIC_SAMPLES: usize = 16;

/// A port of Valkey's `inst_metric` entry (server.c:trackInstantaneousMetric):
/// a ring of 16 window averages plus the previous (value, base) pair.
#[derive(Clone, Copy)]
struct InstMetric {
    samples: [u64; INST_METRIC_SAMPLES],
    idx: usize,
    last_base: u64,
    last_value: u64,
}

impl InstMetric {
    const fn new() -> Self {
        Self {
            samples: [0; INST_METRIC_SAMPLES],
            idx: 0,
            last_base: 0,
            last_value: 0,
        }
    }

    /// Add one window sample, then advance the ring (`trackInstantaneousMetric`).
    fn track(&mut self, value: u64, base: u64, factor: u64) {
        if self.last_base > 0 {
            let delta_base = base.saturating_sub(self.last_base);
            let delta_value = value.saturating_sub(self.last_value);
            let avg = if delta_base > 0 {
                delta_value
                    .saturating_mul(factor)
                    .checked_div(delta_base)
                    .unwrap_or(0)
            } else {
                0
            };
            self.samples[self.idx] = avg;
            self.idx = (self.idx + 1) % INST_METRIC_SAMPLES;
        }
        self.last_base = base;
        self.last_value = value;
    }

    /// The mean of all samples (`getInstantaneousMetric`).
    fn average(&self) -> u64 {
        self.samples.iter().sum::<u64>() / INST_METRIC_SAMPLES as u64
    }
}
struct Client {
    socket: Option<TcpStream>,
    decoder: Decoder,
    db: u32,
    output: Vec<u8>,
    written: usize,
    held: Vec<(usize, u64)>,
    id: u64,
    name: Option<Vec<u8>>,
    // Unix seconds, like `c->ctime` and `c->last_interaction`.
    connected_at: i64,
    last_interaction: i64,
    resp: u8,
    lib_name: Option<Vec<u8>>,
    lib_ver: Option<Vec<u8>>,
    commands_processed: u64,
    // Full name of the last command looked up (`c->lastcmd->fullname`), empty for none.
    last_command: &'static str,
    replica: bool,
    close_after_reply: bool,
    transaction: Option<Vec<Command>>,
    transaction_dirty: bool,
    // MULTI allocates the client's multi state once; it then stays (with a zero count).
    multi_state: bool,
    /// Accumulated command flags of the queued MULTI commands
    /// (port of valkey-9.1.2 multi.c:queueMultiCommand `mstate.cmd_flags`).
    mstate_flags: u32,
    // The peer is a loopback address, decided once at accept (connIsLocal); false with no socket.
    is_local: bool,
    /// Blocking-operation state of the client (`c->bstate` and the blocked flags).
    blocking: blocked::ClientBlocking,
}
struct SavedStats {
    total_commands: u64,
    total_error_replies: u64,
    prev_err_count: u64,
    hits: u64,
    misses: u64,
    expired_keys: u64,
    expired_fields: u64,
    expire_cycle_cpu_milliseconds: u64,
    stats: HashMap<&'static str, CommandStats, command_table::NameBuildHasher>,
    error_stats: HashMap<Vec<u8>, u64>,
}
#[derive(Default)]
struct CommandStats {
    calls: u64,
    usec: u64,
    rejected: u64,
    failed: u64,
}
struct Server {
    store: KvStore,
    clients: HashMap<usize, Client>,
    next_token: usize,
    next_id: u64,
    total_connections_received: u64,
    port: u16,
    started_at: Instant,
    total_commands: u64,
    total_error_replies: u64,
    prev_err_count: u64,
    hits: u64,
    misses: u64,
    expired_keys: u64,
    expired_fields: u64,
    expire_cycle_cpu_milliseconds: u64,
    stats: HashMap<&'static str, CommandStats, command_table::NameBuildHasher>,
    error_stats: HashMap<Vec<u8>, u64>,
    propagated: Vec<Vec<Vec<u8>>>,
    capture_propagation: bool,
    /// Upper bound on clients with `replica` set (decremented when such a client closes).
    replica_count: usize,
    propagation_db: u32,
    last_propagated_db: Option<u32>,
    pending_propagation: Vec<(u32, Vec<Vec<u8>>)>,
    execution_depth: usize,
    force_transaction: bool,
    now_ms: i64,
    now_us: i64,
    fsynced_offset: u64,
    shutdown: bool,
    random_counter: u64,
    last_slow_expire: Instant,
    last_fast_expire: Instant,
    expire_db_cursor: usize,
    /// Which job runs first in the next `expire_cycle` (port of valkey-9.1.2
    /// expire.c:431-505: KEYS and FIELDS alternate priority).
    expire_fields_first: bool,
    rehash_db_cursor: usize,
    expire_cursors: [usize; DB_COUNT],
    /// Per-DB scan positions into the volatile-key index (port of
    /// valkey-9.1.2 `db->expiry[FIELDS].cursor`): the FIELDS job resumes
    /// where the previous cycle stopped instead of re-sampling a prefix.
    expire_fields_cursors: [usize; DB_COUNT],
    expire_stale_ratio: f64,
    expire_time_limit_exit: bool,
    active_expire_enabled: bool,
    /// `DEBUG set-skip-checksum-validation`: RDB and RESTORE payload CRC64 checks are skipped.
    skip_checksum_validation: bool,
    config: HashMap<Vec<u8>, Vec<u8>>,
    fixture_types: HashMap<(u32, Vec<u8>), &'static str>,
    aof: Option<aof::Aof>,
    loading: bool,
    /// A shutdown signal was pending when the startup load finished. Valkey
    /// forces `SHUTDOWN_NOSAVE` for a signal during loading
    /// (server.c:prepareForShutdown); the load itself is synchronous here, so
    /// the fact is recorded at the end of the load and consumed by the event
    /// loop.
    signal_during_load: bool,
    snapshot: Option<snapshot::SnapshotRun>,
    /// Test-only: a clone of the last ended attached run's counters, kept after
    /// `snapshot` is taken so a test can assert the final `bytes == 0 && pin == 0`
    /// balance directly on the `Run`, not through a vacuous `None` read.
    #[cfg(test)]
    snapshot_last_run_counters: Option<keyspace::RunCounters>,
    /// ADR-0010 (c) 2b/3-iv: production clone attach is ON in both builds. The
    /// wait-loop pumps keep an attached clone live from every executor state, so
    /// no deadlocking path is reachable. `snapshot-clone-attach no` is the
    /// operator rollback.
    clone_attach: bool,
    /// ADR-0010 (c) step 4e-2h: the `gate-negative-hooks` DEBUG surface. Only
    /// compiled under the non-default cargo feature; every field is zero/empty
    /// in a production build, which never sees the feature.
    #[cfg(feature = "gate-negative-hooks")]
    gate_negative: gate_negative::Hooks,
    /// Test-only: override the thread-build writer's hard buffer cap so a test
    /// can reach the C5 over-cap shapes without a 512 MiB record. Never set in
    /// production builds.
    #[cfg(test)]
    #[cfg_attr(not(feature = "snapshot-thread"), allow(dead_code))]
    snapshot_test_hard_cap: Option<usize>,
    /// Test-only (3-iv M4): lower the thread build's retire limit so the C5
    /// fixtures park on the same `wait_below_limit` path with a KiB record.
    #[cfg(test)]
    #[cfg_attr(not(feature = "snapshot-thread"), allow(dead_code))]
    snapshot_test_retire_limit: Option<usize>,
    /// Test-only (B1): skip the per-tick clone pump so an attached clone cannot
    /// seal, making a tail test's "an open clone exists" precondition
    /// deterministic. The traversal still runs; releasing the hold lets the
    /// next tick pump and seal. Never set in production builds.
    #[cfg(test)]
    #[cfg_attr(not(feature = "snapshot-thread"), allow(dead_code))]
    snapshot_test_hold_clone_pump: bool,
    snapshot_dir: std::path::PathBuf,
    /// `--snapshot-writer-cpu`: CPU for the RDB writer thread (`snapshot-writer`).
    snapshot_writer_cpu: Option<usize>,
    /// `--snapshot-reader-cpu`: CPU for the traversal thread (`snapshot-traversal`, thread
    /// build only); defaults to the writer CPU.
    #[cfg_attr(not(feature = "snapshot-thread"), allow(dead_code))]
    snapshot_reader_cpu: Option<usize>,
    snapshot_slice_us: u64,
    snapshot_min_duty_pct: u64,
    /// ADR §2.5(a) (M9): the per-tick pump budget cap. The pump runs
    /// `max(snapshot-slice-us, duty deficit)` µs, never more than this.
    snapshot_pump_cap_us: u64,
    /// ADR §2.5(a) Q1(b) (4c-A O3): the hard ceiling on the head-remainder
    /// budget, `max(slice, min(deficit, max(cap, min(ceiling, k*T_last))))`
    /// with `k = pct/(100-pct)`. A ceiling below the cap is inert (`max(cap,
    /// ·)` wins); `pct = 100` makes `k*T` saturate so the ceiling binds.
    snapshot_pump_max_us: u64,
    snapshot_backpressure_skipped_ticks: u64,
    snapshot_hardcap_blocked_ticks: u64,
    /// Test-only (2b deficit-budget test): the µs pump budget the last tick
    /// granted. Observing it directly is deterministic; the realised duty also
    /// depends on copy-step granularity and the writer.
    #[cfg(test)]
    pub(crate) snapshot_last_pump_budget_us: u64,
    snapshot_writer_bytes_done: u64,
    /// FerroKV-specific counters of the last (or running) BGSAVE traversal, reset when a
    /// BGSAVE starts: synchronous records, limit waits, longest wait in us, retired peak bytes.
    snapshot_counters: [u64; 5],
    // --- ADR-0010 (c) step 4b: snapshot observability ---
    /// Server-side `start_bgsave` cost of the last start, in microseconds.
    /// Not reset at start; it is overwritten when the next start completes.
    snapshot_last_start_us: u64,
    /// Time spent attaching clones at the last start, in microseconds.
    /// A "last" field: it is overwritten on a successful start only, so a
    /// failed start leaves the previous run's coherent last set.
    snapshot_last_attach_us: u64,
    /// Clones attached by the last start (0 with `snapshot-clone-attach no`).
    /// A "last" field: overwritten on a successful start only.
    snapshot_last_clones_attached: u64,
    /// Accounted bytes of every table attached by the last start (G4
    /// `snapshot_last_attached_bytes`, ADR-0010 (c) 4e-2i). The sum of each
    /// attached table's `snapshot_alloc_bytes` at the attach burst; the same
    /// `hashtable_mem_usage + entries_bytes` accounting the adopt pin charges
    /// to `snapshot_clone_bytes`. A "last" field: overwritten on a successful
    /// start only (0 when nothing attached).
    snapshot_last_attached_bytes: u64,
    /// Bucket total (both tables of a rehashing table) of every table attached
    /// by the last start (G4 `snapshot_last_attached_buckets`). A "last" field:
    /// overwritten on a successful start only.
    snapshot_last_attached_buckets: u64,
    /// Live entry count of every table attached by the last start (G4
    /// `snapshot_last_attached_entries`, ADR-0010 (c) 4e-2i fix1b). Each table
    /// contributes its O(1) used-count at the attach burst (both live tables of
    /// a rehashing table, each entry once). A "last" field: overwritten on a
    /// successful start only, so a failed start keeps the previous value and
    /// CONFIG RESETSTAT leaves it alone.
    snapshot_last_attached_entries: u64,
    /// Elapsed microseconds from `run.started` to the first tick that saw the
    /// run's open-clone count reach 0, after at least one clone attached (0
    /// when none attached). Per-run; latched once.
    snapshot_clone_done_us: u64,
    /// `snapshot_pump_us` at the instant `snapshot_clone_done_us` was latched
    /// (both from the same latch), in microseconds. Per-run reset. The G15
    /// duty numerator (ADR-0010 (c) 4b fix1b).
    snapshot_pump_us_at_clone_done: u64,
    /// Elapsed microseconds from `run.started` to traversal completion
    /// (default build; 0 in the thread build, whose traversal runs on the
    /// reader thread). Per-run reset. The G15(d) mixed-share denominator
    /// (ADR-0010 (c) 4b fix1b).
    snapshot_traversal_done_us: u64,
    /// Whether `snapshot_clone_done_us` has been latched for this run.
    snapshot_clone_done_set: bool,
    /// Wall time of the current run, or of the last run once it ended.
    /// Live while a run is active; frozen at its end.
    snapshot_last_run_elapsed_us: u64,
    /// Traversal time of the current run, or of the last run once it ended,
    /// in microseconds (default build; the thread build also adds its tick
    /// pump time here). Live while active; frozen at the end.
    snapshot_last_traversal_us: u64,
    /// Largest per-iteration sum of (pump + L1 capture) in the current or
    /// last run. Per-run: reset at BGSAVE start.
    snapshot_iter_pump_capture_max_us: u64,
    /// Per-run event-loop iteration duration histogram over the save window:
    /// bucket 0 is exactly 0 µs and bucket `b > 0` is `[2^(b-1), 2^b)` µs.
    /// Reset at BGSAVE start.
    snapshot_iter_hist: [u64; SNAPSHOT_ITER_HIST_BUCKETS],
    /// Largest event-loop iteration during the current/last run. Per-run.
    snapshot_eventloop_iter_max_us: u64,
    /// Event-loop iterations over 10 ms during the current/last run. Per-run.
    snapshot_eventloop_iters_over_10ms: u64,
    /// The previous event-loop iteration's duration, in microseconds. This is
    /// the plain `T_last` value 4c consumes; 4b only measures and exposes it.
    /// It stays pump-inclusive (Valkey-faithful).
    eventloop_last_iter_us: u64,
    /// Pump-exclusive `T_last` (ADR-0010 (c) 4b fix1b): the previous iteration's
    /// duration minus that iteration's pump time. This is the O3 budget input
    /// (`reds.long_iteration_tick_reaches_floor.T_last_definition`), not an
    /// INFO-Valkey field.
    snapshot_t_last_work_us: u64,
    // --- Valkey event-loop duration metrics (server.c, latency.c) ---
    /// `eventloop_cycles`: completed event-loop iterations.
    eventloop_cycles: u64,
    /// `eventloop_duration_sum`: cumulative iteration duration, microseconds.
    eventloop_duration_sum_us: u64,
    /// `eventloop_duration_cmd_sum`: cumulative top-level command time, microseconds.
    eventloop_duration_cmd_sum_us: u64,
    /// `eventloop_iter_max_us`: longest iteration since start (not reset).
    eventloop_iter_max_us: u64,
    /// `eventloop_iters_over_10ms`: iterations over 10 ms since start.
    eventloop_iters_over_10ms: u64,
    /// Valkey `STATS_METRIC_EL_CYCLE` (cycles per second over 100 ms windows).
    inst_eventloop_cycles: InstMetric,
    /// Valkey `STATS_METRIC_EL_DURATION` (average iteration usec per window).
    inst_eventloop_duration: InstMetric,
    rdb_last_save_time: i64,
    rdb_last_bgsave_ok: bool,
    rdb_last_bgsave_time_sec: i64,
    /// Detail of the last failed BGSAVE for the fix2 async-failure test (`None` after a
    /// successful save): mirrors the warning logged like Valkey's failed child.
    pub(crate) rdb_last_bgsave_error: Option<String>,
    rdb_saves: u64,
    rdb_changes_since_last_save: u64,
    /// Keys loaded and expired by the last RDB load (`rdb_last_load_keys_*`).
    rdb_last_load: rdb_load::LoadStats,
    /// `server.notify_keyspace_events`, parsed from `notify-keyspace-events`.
    notify_flags: u32,
    /// The client now executing is a local connection (`connIsLocal`), for protected actions.
    caller_local: bool,
    /// Messages `pubsubPublishMessage` would deliver, kept only while `capture_published`
    /// is set (tests): there is no pub/sub subsystem to deliver them to yet.
    published: Vec<(Vec<u8>, Vec<u8>)>,
    capture_published: bool,
    /// `signalModifiedKey` calls. WATCH and client tracking, its two consumers, are not
    /// implemented yet.
    modified_key_signals: u64,
    /// The keys with blocked clients, the ready-keys list and the timeout table (blocked.c).
    blocked: blocked::BlockedState,
}
fn main() -> io::Result<()> {
    network::run()
}

fn eq(a: &[u8], b: &[u8]) -> bool {
    a.eq_ignore_ascii_case(b)
}
fn i64v(x: &[u8]) -> Option<i64> {
    std::str::from_utf8(x).ok()?.parse().ok()
}
/// C `atoi`: leading white space, an optional sign, then digits; anything else gives 0.
fn atoi(x: &[u8]) -> i32 {
    let mut i = 0;
    while i < x.len() && (x[i] == b' ' || (9..=13).contains(&x[i])) {
        i += 1;
    }
    let neg = x.get(i) == Some(&b'-');
    if matches!(x.get(i), Some(b'-' | b'+')) {
        i += 1;
    }
    let mut v: i64 = 0;
    while i < x.len() && x[i].is_ascii_digit() {
        v = (v * 10 + i64::from(x[i] - b'0')).min(i64::from(u32::MAX));
        i += 1;
    }
    (if neg { -v } else { v }) as i32
}
fn string2ll(x: &[u8]) -> Option<i64> {
    if x.is_empty() || x.len() >= 21 {
        return None;
    }
    if x.len() == 1 && x[0].is_ascii_digit() {
        return Some(i64::from(x[0] - b'0'));
    }
    let digits = if x[0] == b'-' { &x[1..] } else { x };
    if digits.is_empty()
        || !(b'1'..=b'9').contains(&digits[0])
        || !digits.iter().all(u8::is_ascii_digit)
    {
        return None;
    }
    std::str::from_utf8(x).ok()?.parse().ok()
}
// port of valkey-9.1.2 util.c:string2ull
fn string2ull(x: &[u8]) -> Option<u64> {
    if let Some(n) = string2ll(x) {
        return u64::try_from(n).ok();
    }
    // strtoull(): leading whitespace, an optional sign, decimal digits, nothing after them.
    let text = &x[..x.iter().position(|b| *b == 0).unwrap_or(x.len())];
    if text.is_empty() {
        return None;
    }
    let mut i = 0;
    while i < text.len() && matches!(text[i], b' ' | b'\t' | b'\n' | 0x0b | 0x0c | b'\r') {
        i += 1;
    }
    let negative = match text.get(i) {
        Some(b'-') => {
            i += 1;
            true
        }
        Some(b'+') => {
            i += 1;
            false
        }
        _ => false,
    };
    let digits = &text[i..];
    if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let magnitude: u64 = std::str::from_utf8(digits).ok()?.parse().ok()?;
    Some(if negative {
        magnitude.wrapping_neg()
    } else {
        magnitude
    })
}
fn u64v(x: &[u8]) -> Option<u64> {
    std::str::from_utf8(x).ok()?.parse().ok()
}
fn jemalloc_size_class(size: usize) -> usize {
    keyspace::size_class(size)
}
fn parse_valkey_long_double(input: &[u8]) -> Option<X87DoubleExtended> {
    if input.is_empty() || input.len() >= 5 * 1024 || input[0].is_ascii_whitespace() {
        return None;
    }
    let text = std::str::from_utf8(input).ok()?;
    let unsigned = text.strip_prefix(['+', '-']).unwrap_or(text);
    if unsigned.eq_ignore_ascii_case("inf") || unsigned.eq_ignore_ascii_case("infinity") {
        let literal = if text.starts_with('-') { "-inf" } else { "inf" };
        return literal.parse().ok();
    }
    if unsigned.eq_ignore_ascii_case("nan") {
        return None;
    }
    if unsigned.starts_with("0x") || unsigned.starts_with("0X") {
        let sign = if text.starts_with('-') { "-" } else { "" };
        let hex = &unsigned[2..];
        let (mantissa, exponent) = hex.split_once(['p', 'P']).map_or((hex, 0i32), |(m, e)| {
            (m, e.parse::<i32>().unwrap_or(i32::MAX))
        });
        if exponent == i32::MAX {
            return None;
        }
        let mut pieces = mantissa.split('.');
        let integer = pieces.next()?;
        let fraction = pieces.next().unwrap_or("");
        if pieces.next().is_some()
            || (integer.is_empty() && fraction.is_empty())
            || !integer
                .bytes()
                .chain(fraction.bytes())
                .all(|b| b.is_ascii_hexdigit())
        {
            return None;
        }
        let digits = format!("{integer}{fraction}");
        let mut significand = BigInt::parse_bytes(digits.as_bytes(), 16)?;
        let nonzero_hex = significand != BigInt::from(0);
        let power2 = exponent.checked_sub(i32::try_from(fraction.len()).ok()?.checked_mul(4)?)?;
        if !(-20_000..=20_000).contains(&power2) {
            return None;
        }
        let decimal = if power2 >= 0 {
            significand <<= power2 as usize;
            significand.to_string()
        } else {
            let scale = (-power2) as u32;
            significand *= BigInt::from(5u8).pow(scale);
            BigDecimal::new(significand, i64::from(scale)).to_string()
        };
        let value = format!("{sign}{decimal}")
            .parse::<X87DoubleExtended>()
            .ok()?;
        if matches!(value.category(), Category::Infinity | Category::NaN)
            || (nonzero_hex && value.category() == Category::Zero)
        {
            return None;
        }
        return Some(value);
    }
    let bytes = unsigned.as_bytes();
    let mut index = 0;
    let mut digits = 0usize;
    while bytes.get(index).is_some_and(u8::is_ascii_digit) {
        index += 1;
        digits += 1;
    }
    if bytes.get(index) == Some(&b'.') {
        index += 1;
        while bytes.get(index).is_some_and(u8::is_ascii_digit) {
            index += 1;
            digits += 1;
        }
    }
    if digits == 0 {
        return None;
    }
    if matches!(bytes.get(index), Some(b'e' | b'E')) {
        index += 1;
        if matches!(bytes.get(index), Some(b'+' | b'-')) {
            index += 1;
        }
        let exponent_start = index;
        while bytes.get(index).is_some_and(u8::is_ascii_digit) {
            index += 1;
        }
        if index == exponent_start {
            return None;
        }
    }
    if index != bytes.len() {
        return None;
    }
    let value = text.parse::<X87DoubleExtended>().ok()?;
    if value.category() == Category::Infinity {
        return None;
    }
    let nonzero = bytes.iter().any(|b| matches!(b, b'1'..=b'9'));
    if nonzero && value.category() == Category::Zero {
        return None;
    }
    Some(value)
}
fn unix_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(i64::MAX as u128) as i64
}
fn unix_us() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros()
        .min(i64::MAX as u128) as i64
}

/// Monotonic microseconds since process start. The instantaneous event-loop
/// metrics use this, as Valkey's `trackInstantaneousMetric` uses its monotonic
/// clock (a wall-clock jump must not corrupt a window).
fn monotonic_us() -> u64 {
    static START: std::sync::LazyLock<Instant> = std::sync::LazyLock::new(Instant::now);
    START.elapsed().as_micros().min(u64::MAX as u128) as u64
}

fn trim_float_zeros(mut value: String) -> String {
    if let Some(decimal) = value.find('.') {
        while value.ends_with('0') {
            value.pop();
        }
        if value.len() == decimal + 1 {
            value.pop();
        }
    }
    if value == "-0" {
        "0".to_string()
    } else {
        value
    }
}

fn format_long_double(value: X87DoubleExtended) -> String {
    let bits = value.to_bits();
    let exponent = ((bits >> 64) & 0x7fff) as i32;
    let significand = bits as u64;
    let binary_scale = (if exponent == 0 {
        -16382
    } else {
        exponent - 16383
    }) - 63;
    if significand == 0 || binary_scale < -127 {
        return "0".to_string();
    }
    let exact = if binary_scale >= 0 {
        BigDecimal::from(num_bigint::BigInt::from(significand) << binary_scale as usize)
    } else {
        let scale = -binary_scale;
        let coefficient =
            num_bigint::BigInt::from(significand) * num_bigint::BigInt::from(5u8).pow(scale as u32);
        BigDecimal::new(coefficient, i64::from(scale))
    };
    let exact = if bits & (1 << 79) != 0 { -exact } else { exact };
    let rounded = exact
        .with_scale_round(17, RoundingMode::HalfEven)
        .normalized();
    trim_float_zeros(rounded.to_plain_string())
}

// port of valkey-9.1.2 rdb.c:rdbLoadLzfStringObject (the decompression is encodings::lzf)
/// Decompresses `input` to exactly `expected` bytes, or `None`. The claimed length is bounded
/// by the largest possible LZF expansion (88:1) and by the protocol limit before anything is
/// allocated, and the allocation itself is fallible.
fn lzf_decompress(input: &[u8], expected: usize) -> Option<Vec<u8>> {
    if expected > PROTO_MAX_BULK_LEN || expected > input.len().checked_mul(90)?.saturating_add(1) {
        return None;
    }
    if expected == 0 {
        return Some(Vec::new());
    }
    let mut output = Vec::new();
    output.try_reserve_exact(expected).ok()?;
    output.resize(expected, 0);
    match encodings::lzf::decompress(input, &mut output) {
        Ok(written) if written == expected => Some(output),
        _ => None,
    }
}

/// The footer every DUMP payload ends with: the RDB version (2 bytes, little endian) and the
/// CRC64 of everything before it.
// port of valkey-9.1.2 cluster.c:createDumpPayload
fn finish_dump_payload(mut payload: Vec<u8>) -> Vec<u8> {
    payload.extend_from_slice(&80u16.to_le_bytes());
    let checksum = keyspace::snapshot_stream::crc64(0, &payload);
    payload.extend_from_slice(&checksum.to_le_bytes());
    payload
}

fn rdb_string_payload(value: &[u8]) -> Vec<u8> {
    let mut payload = vec![0]; // RDB_TYPE_STRING.
    keyspace::snapshot_stream::rdb_raw_string_dump(&mut payload, value, true);
    finish_dump_payload(payload)
}

fn rdb_load_string(data: &[u8]) -> Option<Vec<u8>> {
    if data.first().copied()? != 0 {
        return None;
    }
    let first = *data.get(1)?;
    let encoding = first >> 6;
    let mut pos = 2;
    if encoding == 3 && first & 0x3f == 3 {
        let compressed_len = rdb_read_length(data, &mut pos)?;
        let original_len = rdb_read_length(data, &mut pos)?;
        let end = pos.checked_add(compressed_len)?;
        if end > data.len() {
            return None;
        }
        return lzf_decompress(&data[pos..end], original_len);
    }
    if encoding == 3 {
        let kind = first & 0x3f;
        let value = match kind {
            0 => i64::from(*data.get(pos)? as i8),
            1 => {
                let bytes: [u8; 2] = data.get(pos..pos + 2)?.try_into().ok()?;
                pos += 2;
                i64::from(i16::from_le_bytes(bytes))
            }
            2 => {
                let bytes: [u8; 4] = data.get(pos..pos + 4)?.try_into().ok()?;
                pos += 4;
                i64::from(i32::from_le_bytes(bytes))
            }
            _ => return None,
        };
        if kind == 0 {
            pos += 1;
        }
        return (pos <= data.len()).then(|| value.to_string().into_bytes());
    }
    let length = match encoding {
        0 => usize::from(first & 0x3f),
        1 => {
            let next = *data.get(pos)?;
            pos += 1;
            (usize::from(first & 0x3f) << 8) | usize::from(next)
        }
        2 if first == 0x80 => {
            let bytes: [u8; 4] = data.get(pos..pos + 4)?.try_into().ok()?;
            pos += 4;
            usize::try_from(u32::from_be_bytes(bytes)).ok()?
        }
        2 if first == 0x81 => {
            let bytes: [u8; 8] = data.get(pos..pos + 8)?.try_into().ok()?;
            pos += 8;
            usize::try_from(u64::from_be_bytes(bytes)).ok()?
        }
        _ => return None,
    };
    let end = pos.checked_add(length)?;
    (end <= data.len()).then(|| data[pos..end].to_vec())
}

fn rdb_read_length(data: &[u8], pos: &mut usize) -> Option<usize> {
    let first = *data.get(*pos)?;
    *pos += 1;
    match first >> 6 {
        0 => Some(usize::from(first & 0x3f)),
        1 => {
            let next = *data.get(*pos)?;
            *pos += 1;
            Some((usize::from(first & 0x3f) << 8) | usize::from(next))
        }
        2 if first == 0x80 => {
            let bytes: [u8; 4] = data.get(*pos..*pos + 4)?.try_into().ok()?;
            *pos += 4;
            usize::try_from(u32::from_be_bytes(bytes)).ok()
        }
        2 if first == 0x81 => {
            let bytes: [u8; 8] = data.get(*pos..*pos + 8)?.try_into().ok()?;
            *pos += 8;
            usize::try_from(u64::from_be_bytes(bytes)).ok()
        }
        _ => None,
    }
}

fn glob(p: &[u8], v: &[u8]) -> bool {
    fn class_matches(pattern: &[u8], value: u8) -> Option<(usize, bool)> {
        let close = pattern.iter().position(|byte| *byte == b']')?;
        let mut index = usize::from(pattern.first().is_some_and(|byte| *byte == b'['));
        let mut negate = false;
        if index < close && (pattern[index] == b'^' || pattern[index] == b'!') {
            negate = true;
            index += 1;
        }
        let mut matched = false;
        while index < close {
            if index + 2 < close && pattern[index + 1] == b'-' {
                matched |= value >= pattern[index] && value <= pattern[index + 2];
                index += 3;
            } else {
                matched |= value == pattern[index];
                index += 1;
            }
        }
        Some((close + 1, matched != negate))
    }

    let (mut pi, mut vi, mut nesting) = (0, 0, 0usize);
    let (mut star_pattern, mut star_value) = (None, 0);
    while vi < v.len() {
        if pi < p.len() && p[pi] == b'*' {
            nesting += 1;
            if nesting > 1000 {
                return false;
            }
            while pi < p.len() && p[pi] == b'*' {
                pi += 1;
            }
            if pi == p.len() {
                return true;
            }
            star_pattern = Some(pi);
            star_value = vi;
            continue;
        }

        let (matched, next_pi) = if pi == p.len() {
            (false, pi)
        } else {
            match p[pi] {
                b'?' => (true, pi + 1),
                b'\\' if pi + 1 < p.len() => (p[pi + 1] == v[vi], pi + 2),
                b'\\' => (v[vi] == b'\\', pi + 1),
                b'[' => class_matches(&p[pi..], v[vi])
                    .map_or((v[vi] == b'[', pi + 1), |(next, yes)| (yes, pi + next)),
                byte => (byte == v[vi], pi + 1),
            }
        };
        if matched {
            pi = next_pi;
            vi += 1;
        } else if let Some(pattern_after_star) = star_pattern {
            star_value += 1;
            if star_value > v.len() {
                return false;
            }
            vi = star_value;
            pi = pattern_after_star;
        } else {
            return false;
        }
    }
    p[pi..].iter().all(|byte| *byte == b'*')
}
#[cfg(test)]
fn encode_list(items: &[Vec<u8>]) -> Vec<u8> {
    let mut out = b"\0FKTYPE:list\0".to_vec();
    for item in items {
        out.extend_from_slice(&(item.len() as u64).to_le_bytes());
        out.extend_from_slice(item)
    }
    out
}
#[cfg(test)]
mod tests {
    use super::*;

    fn args(parts: &[&[u8]]) -> Vec<Vec<u8>> {
        parts.iter().map(|part| part.to_vec()).collect()
    }

    #[test]
    fn decrby_minimum_reports_overflow_before_reading_the_value() {
        let mut server = Server::new();
        server
            .store
            .db(0)
            .unwrap()
            .set(b"counter", b"not-an-int", None);

        assert_eq!(
            server.incr(
                0,
                &args(&[b"DECRBY", b"counter", b"-9223372036854775808"]),
                "decrby"
            ),
            err(b"ERR decrement would overflow")
        );
    }

    #[test]
    fn incrby_uses_valkey_strict_integer_string_parsing() {
        let mut server = Server::new();
        server.now_ms = unix_ms();
        server.store.db(0).unwrap().set(b"counter", b"01", None);

        assert_eq!(
            server.incr(0, &args(&[b"INCRBY", b"counter", b"1"]), "incrby"),
            err(b"ERR value is not an integer or out of range")
        );
    }

    #[test]
    fn expire_gt_and_lt_treat_persistent_ttl_as_infinite() {
        let mut server = Server::new();
        server.now_ms = unix_ms();
        server.store.db(0).unwrap().set(b"gt", b"v", None);
        server.store.db(0).unwrap().set(b"lt", b"v", None);
        let deadline = (server.now_ms / 1000 + 60).to_string();

        assert_eq!(
            server.expire(
                0,
                &args(&[b"EXPIRE", b"gt", deadline.as_bytes(), b"GT"]),
                "expire"
            ),
            integer(0)
        );
        assert_eq!(
            server.expire(
                0,
                &args(&[b"EXPIRE", b"lt", deadline.as_bytes(), b"LT"]),
                "expire"
            ),
            integer(1)
        );
    }

    #[test]
    fn bgsave_writes_one_rdb_with_multiple_databases() {
        let mut server = Server::new();
        let dir = std::env::temp_dir().join(format!("ferrokv-rdb-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        server.snapshot_dir = dir.clone();
        server.store.db(0).unwrap().set(b"a", b"one", None);
        server.store.db(2).unwrap().set(b"b", b"two", None);
        server.start_bgsave().unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        while std::time::Instant::now() < deadline {
            server.snapshot_tick(false);
            if server.snapshot.is_none() {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        assert!(server.snapshot.is_none());
        assert!(server.rdb_last_bgsave_ok);
        assert_eq!(server.rdb_saves, 1);
        let bytes = std::fs::read(dir.join("dump.rdb")).unwrap();
        assert!(bytes.starts_with(b"VALKEY080"));
        assert!(bytes.windows(5).any(|w| w == [0xfe, 2, 0xfb, 1, 0]));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(feature = "snapshot-thread")]
    #[test]
    fn bgsave_thread_keeps_prewrite_string_in_rdb() {
        let mut server = Server::new();
        let dir = std::env::temp_dir().join(format!("ferrokv-rdb-thread-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        server.snapshot_dir = dir.clone();
        let old = b"snapshot-before-write";
        let new = b"snapshot-after-write";
        server.store.db(0).unwrap().set(b"key", old, None);
        server.start_bgsave().unwrap();
        server.store.db(0).unwrap().set(b"key", new, None);
        let deadline = Instant::now() + Duration::from_secs(30);
        while server.snapshot.is_some() && Instant::now() < deadline {
            server.snapshot_tick(false);
            std::thread::yield_now();
        }
        assert!(server.snapshot.is_none() && server.rdb_last_bgsave_ok);
        let bytes = std::fs::read(dir.join("dump.rdb")).unwrap();
        assert!(bytes.windows(old.len()).any(|part| part == old));
        assert!(!bytes.windows(new.len()).any(|part| part == new));
        let checksum = u64::from_le_bytes(bytes[bytes.len() - 8..].try_into().unwrap());
        assert_eq!(
            keyspace::snapshot_stream::crc64(0, &bytes[..bytes.len() - 8]),
            checksum
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(not(feature = "snapshot-thread"))]
    #[test]
    fn bgsave_slice_deadline_binds_not_a_bucket_cap() {
        let mut server = Server::new();
        let dir = std::env::temp_dir().join(format!("ferrokv-rdb-slice-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        server.snapshot_dir = dir.clone();
        server.snapshot_slice_us = 5_000_000;
        for i in 0..5000u32 {
            server
                .store
                .db(0)
                .unwrap()
                .set(format!("k{i}").as_bytes(), b"v", None);
        }
        server.start_bgsave().unwrap();
        server.snapshot_tick(false);
        assert!(
            server
                .snapshot
                .as_ref()
                .is_none_or(|run| run.traversal_done),
            "one tick with a huge deadline must traverse the whole keyspace"
        );
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        while std::time::Instant::now() < deadline {
            server.snapshot_tick(true);
            if server.snapshot.is_none() {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        assert!(server.snapshot.is_none() && server.rdb_last_bgsave_ok);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn bgsave_storm_over_sets_keeps_prewrite_digest() {
        // A BGSAVE storm over all three set encodings: the dump must hold the
        // pre-image (clone path for small sets, record-before-write for the
        // large hashtable set), so a fresh load digests exactly like the
        // dataset did when the save started. Only pre-existing keys are
        // written mid-save; creating keys mid-save is excluded (a new key may
        // legitimately land on either side of the scan cursor).
        let mut server = Server::new();
        let dir = std::env::temp_dir().join(format!("ferrokv-set-storm-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        server.snapshot_dir = dir.clone();
        // Many small keys (multi-tick traversal at the default 20 us slice)
        // plus one large hashtable set (record-before-write) and one intset
        // and one listpack key for the clone path.
        for i in 0..500u32 {
            server.set_add(
                0,
                &args(&[b"SADD", format!("small{i}").as_bytes(), b"a", b"b"]),
                "sadd",
            );
        }
        for i in 0..50u32 {
            server.set_add(
                0,
                &args(&[b"SADD", b"intset", format!("{i}").as_bytes()]),
                "sadd",
            );
        }
        for c in b'a'..=b'z' {
            server.set_add(0, &args(&[b"SADD", b"listpack", &[c]]), "sadd");
        }
        for i in 0..2000u32 {
            server.set_add(
                0,
                &args(&[b"SADD", b"big", format!("m{i:05}").as_bytes()]),
                "sadd",
            );
        }
        let before = server.dataset_digest().unwrap();
        server.start_bgsave().unwrap();
        // Storm, part 1: write before the first tick, while the save is
        // active but nothing is visited yet. Every write below must take the
        // pre-image path (clone for the small sets, record-before-write for
        // the big hashtable set), whatever the build.
        for i in 0..100u32 {
            let tag = format!("pre{i:03}");
            server.set_add(0, &args(&[b"SADD", b"intset", tag.as_bytes()]), "sadd");
            server.set_add(0, &args(&[b"SADD", b"listpack", tag.as_bytes()]), "sadd");
            server.set_add(0, &args(&[b"SADD", b"big", tag.as_bytes()]), "sadd");
        }
        // Storm, part 2: tick the saver and keep writing while it is active,
        // for a bounded number of rounds, then tick (yielding) until it
        // finishes. The bound is the 60 s deadline, not a round count: after
        // the traversal ends, the writer thread still writes and fsyncs the
        // dump (190-320 ms on a real disk), so a round cap ran out while the
        // save was legitimately finishing (ci 37286bf on /mnt/d; Opus 2a-i).
        const STORM_ROUNDS: u32 = 200;
        let mut round = 0u32;
        let mut storm_writes = 0u32;
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        while server.snapshot.is_some() {
            assert!(std::time::Instant::now() < deadline, "BGSAVE storm stuck");
            server.snapshot_tick(false);
            if round < STORM_ROUNDS && server.snapshot.is_some() {
                let tag = format!("storm{round:04}");
                server.set_add(0, &args(&[b"SADD", b"intset", tag.as_bytes()]), "sadd");
                server.set_add(0, &args(&[b"SADD", b"listpack", tag.as_bytes()]), "sadd");
                server.set_add(0, &args(&[b"SADD", b"big", tag.as_bytes()]), "sadd");
                storm_writes += 1;
            }
            round += 1;
            if round >= STORM_ROUNDS {
                std::thread::yield_now();
            }
        }
        assert!(server.rdb_last_bgsave_ok);
        assert!(storm_writes > 0, "the storm must overlap an active save");
        let bytes = std::fs::read(dir.join("dump.rdb")).unwrap();
        let mut fresh = Server::new();
        fresh
            .load_rdb(&bytes[..], rdb_load::LoadOptions::default())
            .unwrap();
        assert_eq!(
            fresh.dataset_digest().unwrap(),
            before,
            "the storm dump must digest like the pre-image"
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn snapshot_floor_is_time_based_and_defaults_to_five_percent() {
        assert!(snapshot::floor_due(4, 100, 5));
        assert!(!snapshot::floor_due(5, 100, 5));
        assert!(!snapshot::floor_due(0, 100, 0));
        let mut server = Server::new();
        assert_eq!(server.snapshot_min_duty_pct, 5);
        assert_eq!(
            server.config.get(b"snapshot-min-duty-pct".as_slice()),
            Some(&b"5".to_vec())
        );
        let reply = server.config_set(&[
            b"CONFIG".to_vec(),
            b"SET".to_vec(),
            b"snapshot-min-duty-pct".to_vec(),
            b"7".to_vec(),
        ]);
        assert_eq!(reply, b"+OK\r\n".to_vec());
        assert_eq!(server.snapshot_min_duty_pct, 7);
    }

    #[test]
    fn info_reports_snapshot_scheduler_counters() {
        let server = Server::new();
        let info = server.info_persistence();
        assert!(info.contains("snapshot_backpressure_skipped_ticks:0\r\n"));
        assert!(info.contains("snapshot_writer_bytes:0\r\n"));
        for field in [
            "snapshot_sync_records:0\r\n",
            "snapshot_limit_waits:0\r\n",
            "snapshot_limit_wait_max_us:0\r\n",
            "snapshot_retired_peak_bytes:0\r\n",
            "snapshot_uncharged_retired_peak_bytes:0\r\n",
            "snapshot_orphan_bytes:0\r\n",
            "snapshot_orphan_bytes_peak:0\r\n",
        ] {
            assert!(
                info.contains(field),
                "{field} missing from INFO persistence"
            );
        }
    }

    #[test]
    fn info_reports_snapshot_hardcap_blocked_ticks_exactly_once() {
        let info = Server::new().info_persistence();
        let n = info.matches("snapshot_hardcap_blocked_ticks:").count();
        assert_eq!(
            n, 1,
            "snapshot_hardcap_blocked_ticks must appear exactly once, got {n} in {info}"
        );
    }

    #[test]
    fn info_reports_snapshot_uncharged_retired_peak_bytes() {
        let info = Server::new().info_persistence();
        assert!(
            info.contains("snapshot_uncharged_retired_peak_bytes:0\r\n"),
            "{info}"
        );
    }

    /// ADR-0010 (c) step 4b: every new INFO field is present exactly once on a
    /// fresh server (the persistence section). Guard-removed, the field is
    /// missing.
    #[test]
    fn info_reports_new_snapshot_observability_fields() {
        // The INFO format string is positional: set distinct sentinels on the
        // adjacent "last" fields so a shifted argument fails the value
        // assertions below, not just the presence scan.
        let mut server = Server::new();
        server.snapshot_last_clones_attached = 0x1111;
        server.snapshot_last_attached_bytes = 0x2222;
        server.snapshot_last_attached_buckets = 0x3333;
        server.snapshot_last_attached_entries = 0x4444;
        let info = server.info_persistence();
        for field in [
            "snapshot_clone_bytes_peak",
            "snapshot_clone_pin_bytes_peak",
            "snapshot_retired_bytes_peak",
            "snapshot_l1_stalls",
            "snapshot_l1_stall_max_us",
            "snapshot_l1_capture_max_bytes",
            "snapshot_l1_capture_max_entries",
            "snapshot_pump_us",
            "snapshot_pump_calls",
            "snapshot_pump_wait_calls",
            "snapshot_run_elapsed_us",
            "snapshot_clone_done_us",
            "snapshot_pump_us_at_clone_done",
            "snapshot_traversal_us",
            "snapshot_traversal_done_us",
            "snapshot_copy_step_max_us",
            "snapshot_copy_step_max_pump_wall_us",
            "snapshot_copy_step_max_pump_cpu_us",
            "snapshot_copy_step_max_pump_nvcsw",
            "snapshot_copy_step_max_pump_nivcsw",
            "snapshot_copy_step_max_unpreempted_us",
            "snapshot_pump_call_max_us",
            "snapshot_pump_ahead_gated",
            "snapshot_iter_pump_capture_max_us",
            "snapshot_iter_hist",
            "snapshot_iter_median_us",
            "snapshot_last_start_us",
            "snapshot_last_attach_us",
            "snapshot_last_clones_attached",
            "snapshot_last_attached_bytes",
            "snapshot_last_attached_buckets",
            "snapshot_last_attached_entries",
            "snapshot_clones_touched",
            "snapshot_clone_entries_copied",
            "snapshot_hard_expand_kills",
            "snapshot_hard_expand_kill_fill_pct",
            "snapshot_eventloop_iter_max_us",
            "snapshot_eventloop_iters_over_10ms",
            "eventloop_last_iter_us",
            "snapshot_t_last_work_us",
        ] {
            let needle = format!("{field}:");
            assert_eq!(
                info.matches(&needle).count(),
                1,
                "{field} must appear exactly once in INFO persistence"
            );
        }
        // Positional value checks around the new key: each neighbouring "last"
        // field must carry its own sentinel.
        for (key, value) in [
            (
                "snapshot_last_clones_attached",
                server.snapshot_last_clones_attached,
            ),
            (
                "snapshot_last_attached_bytes",
                server.snapshot_last_attached_bytes,
            ),
            (
                "snapshot_last_attached_buckets",
                server.snapshot_last_attached_buckets,
            ),
            (
                "snapshot_last_attached_entries",
                server.snapshot_last_attached_entries,
            ),
        ] {
            let needle = format!("{key}:{value}\r\n");
            assert!(
                info.contains(&needle),
                "{key} does not carry its own value ({needle}) in {info}"
            );
        }
        // The two per-run counters come from the view; assert each reports its
        // own metric, not the other's.
        let metrics = keyspace::snapshot_metrics();
        for (key, value) in [
            ("snapshot_clones_touched", metrics.clones_touched),
            (
                "snapshot_clone_entries_copied",
                metrics.clone_entries_copied,
            ),
            (
                "snapshot_copy_step_max_pump_wall_us",
                metrics.copy_step_max_pump_wall_us,
            ),
            (
                "snapshot_copy_step_max_pump_cpu_us",
                metrics.copy_step_max_pump_cpu_us,
            ),
            (
                "snapshot_copy_step_max_pump_nvcsw",
                metrics.copy_step_max_pump_nvcsw,
            ),
            (
                "snapshot_copy_step_max_pump_nivcsw",
                metrics.copy_step_max_pump_nivcsw,
            ),
            (
                "snapshot_copy_step_max_unpreempted_us",
                metrics.copy_step_max_unpreempted_us,
            ),
        ] {
            let needle = format!("{key}:{value}\r\n");
            assert!(
                info.contains(&needle),
                "{key} does not carry its own value ({needle}) in {info}"
            );
        }
        let memory = Server::new().info(false, &args(&[b"INFO", b"memory"]));
        assert!(
            String::from_utf8_lossy(&memory).contains("db_large_index_bytes:"),
            "db_large_index_bytes is in the memory section"
        );
        // `latest_fork_usec` stays 0: FerroKV does not fork.
        let stats = Server::new().info(false, &args(&[b"INFO", b"stats"]));
        let stats = String::from_utf8_lossy(&stats);
        assert!(stats.contains("latest_fork_usec:0\r\n"), "{stats}");
        // The two FerroKV-only T_last values are reported beside the other
        // snapshot fields, not in Valkey's Stats section (whose key set stays
        // identical to Valkey's).
        assert!(!stats.contains("eventloop_last_iter_us:"), "{stats}");
        assert!(!stats.contains("snapshot_t_last_work_us:"), "{stats}");
        assert!(
            info.contains("eventloop_last_iter_us:0\r\n"),
            "T_last is exposed in INFO persistence: {info}"
        );
        assert!(
            info.contains("snapshot_t_last_work_us:0\r\n"),
            "the pump-exclusive T_last is exposed in INFO persistence: {info}"
        );
    }

    /// Port of Valkey's event-loop duration metrics (`server.c`): the four
    /// formerly hardcoded-1 fields are real, including the 16-window
    /// instantaneous means.
    #[test]
    fn eventloop_metrics_are_real_not_hardcoded() {
        let mut server = Server::new();
        server.update_eventloop_metrics(500);
        server.update_eventloop_metrics(500);
        server.record_command_duration(7);
        let mut now = 1_000_000u64;
        for _ in 0..17 {
            server.update_eventloop_metrics(500);
            server.update_eventloop_metrics(500);
            now += 100_000;
            server.sample_instantaneous_metrics_at(now);
        }
        let reply = server.info(false, &args(&[b"INFO", b"stats"]));
        let text = String::from_utf8_lossy(&reply);
        // 2 updates + 17 * 2 = 36 iterations of 500 us each.
        assert!(
            text.contains("eventloop_cycles:36\r\n"),
            "eventloop_cycles is real: {text}"
        );
        assert!(
            text.contains("eventloop_duration_sum:18000\r\n"),
            "eventloop_duration_sum is in microseconds: {text}"
        );
        assert!(
            text.contains("eventloop_duration_cmd_sum:7\r\n"),
            "eventloop_duration_cmd_sum is real: {text}"
        );
        // Each window: +2 cycles and +1000 us over 100 ms.
        assert!(
            text.contains("instantaneous_eventloop_cycles_per_sec:20\r\n"),
            "cycles/sec mean: {text}"
        );
        assert!(
            text.contains("instantaneous_eventloop_duration_usec:500\r\n"),
            "duration mean: {text}"
        );
    }

    /// `Cpus_allowed_list` of every thread of this process whose name starts with `prefix`
    /// (comm is cut at 15 bytes), read from /proc/self/task. Other tests may run snapshot
    /// threads in parallel, so callers look for the wanted value among all of them.
    #[cfg(all(target_os = "linux", feature = "snapshot-thread"))]
    fn thread_cpus(prefix: &str) -> Vec<String> {
        let mut found = Vec::new();
        for task in std::fs::read_dir("/proc/self/task").unwrap().flatten() {
            let comm = std::fs::read_to_string(task.path().join("comm")).unwrap_or_default();
            if comm.trim().starts_with(prefix)
                && let Ok(status) = std::fs::read_to_string(task.path().join("status"))
                && let Some(list) = status
                    .lines()
                    .find_map(|l| l.strip_prefix("Cpus_allowed_list:"))
            {
                found.push(list.trim().to_string());
            }
        }
        found
    }

    #[cfg(all(target_os = "linux", feature = "snapshot-thread"))]
    fn wait_for_thread_cpus(prefix: &str, want: &str) -> bool {
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            if thread_cpus(prefix).iter().any(|list| list == want) {
                return true;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        false
    }

    /// `--snapshot-writer-cpu` pins the writer thread and, alone, the reader too;
    /// `--snapshot-reader-cpu` pins the reader separately. Checked through /proc.
    #[cfg(all(target_os = "linux", feature = "snapshot-thread"))]
    #[test]
    fn snapshot_cpu_options_pin_writer_and_reader_threads() {
        let allowed: Vec<usize> = std::fs::read_to_string("/proc/self/status")
            .unwrap()
            .lines()
            .find_map(|l| l.strip_prefix("Cpus_allowed_list:"))
            .unwrap()
            .split(',')
            .flat_map(|part| {
                let (a, b) = part
                    .trim()
                    .split_once('-')
                    .unwrap_or((part.trim(), part.trim()));
                a.parse::<usize>().unwrap()..=b.parse::<usize>().unwrap()
            })
            .collect();
        let (writer_cpu, reader_cpu) = (allowed[0], *allowed.last().unwrap());
        for (writer, reader, want_writer, want_reader) in [
            (Some(writer_cpu), None, writer_cpu, writer_cpu),
            (Some(writer_cpu), Some(reader_cpu), writer_cpu, reader_cpu),
        ] {
            let mut server = Server::new();
            let dir = std::env::temp_dir().join(format!(
                "ferrokv-rdb-pin-{}-{}",
                std::process::id(),
                reader.is_some()
            ));
            std::fs::create_dir_all(&dir).unwrap();
            server.snapshot_dir = dir.clone();
            server.snapshot_writer_cpu = writer;
            server.snapshot_reader_cpu = reader;
            server.store.db(0).unwrap().set(b"a", b"one", None);
            server.start_bgsave().unwrap();
            // Both threads are alive until the snapshot is ticked to its end.
            assert!(
                wait_for_thread_cpus("snapshot-writer", &want_writer.to_string()),
                "no snapshot-writer thread pinned to CPU {want_writer}"
            );
            assert!(
                wait_for_thread_cpus("snapshot-trav", &want_reader.to_string()),
                "no snapshot-traversal thread pinned to CPU {want_reader}"
            );
            finish_bgsave(&mut server);
            assert!(server.rdb_last_bgsave_ok);
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[cfg(feature = "snapshot-thread")]
    fn info_field(server: &Server, name: &str) -> u64 {
        let info = server.info_persistence();
        let prefix = format!("{name}:");
        info.lines()
            .find_map(|line| line.strip_prefix(prefix.as_str()))
            .unwrap_or_else(|| panic!("{name} missing"))
            .trim()
            .parse()
            .unwrap()
    }

    #[cfg(feature = "snapshot-thread")]
    fn finish_bgsave(server: &mut Server) {
        let deadline = Instant::now() + Duration::from_secs(60);
        while server.snapshot.is_some() && Instant::now() < deadline {
            server.snapshot_tick(false);
            std::thread::yield_now();
        }
        assert!(server.snapshot.is_none(), "BGSAVE did not finish");
    }

    /// A 9 MiB value replaced right after BGSAVE starts is retired over the 8 MiB limit,
    /// so the executor records it itself (scheme C) and waits for the reader. The counters
    /// show that, and the next BGSAVE start resets them.
    #[cfg(feature = "snapshot-thread")]
    #[test]
    fn info_reports_snapshot_traversal_counters_and_resets_them_at_bgsave_start() {
        let mut server = Server::new();
        let dir = std::env::temp_dir().join(format!("ferrokv-rdb-counters-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        server.snapshot_dir = dir.clone();
        let big = vec![b'x'; 9 * 1024 * 1024];
        let mut seen = false;
        // The reader may win the race to the key; retry until the executor does once.
        for _ in 0..50 {
            server.store.db(0).unwrap().set(b"big", &big, None);
            server.start_bgsave().unwrap();
            // An EXPIRE replaces the entry, which is charged against the limit, so it records
            // the pre-image itself; the overwrite then retires the recorded entry. (An
            // overwrite alone is not charged: ADR-0007 section 3.)
            server
                .store
                .db(0)
                .unwrap()
                .set_expire(b"big", Some(9_000_000_000_000));
            server.store.db(0).unwrap().set(b"big", b"small", None);
            finish_bgsave(&mut server);
            // Both counters must come from the same run: the reader can free the retired
            // entry before the executor reaches the limit wait, so a run with a synchronous
            // record may have no wait.
            if info_field(&server, "snapshot_sync_records") > 0
                && info_field(&server, "snapshot_limit_waits") >= 1
            {
                seen = true;
                break;
            }
        }
        assert!(
            seen,
            "no run had both a synchronous record and a limit wait"
        );
        assert!(info_field(&server, "snapshot_limit_waits") >= 1);
        assert!(info_field(&server, "snapshot_retired_peak_bytes") >= 9 * 1024 * 1024);
        // Not reset at the end of the run, but reset when the next BGSAVE starts.
        server.start_bgsave().unwrap();
        for field in [
            "snapshot_sync_records",
            "snapshot_limit_waits",
            "snapshot_limit_wait_max_us",
            "snapshot_retired_peak_bytes",
            "snapshot_uncharged_retired_peak_bytes",
        ] {
            assert_eq!(info_field(&server, field), 0, "{field} not reset");
        }
        finish_bgsave(&mut server);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn dump_emits_rdb_string_with_version_and_crc64_trailer() {
        let mut server = Server::new();
        server.store.db(0).unwrap().set(b"key", b"v", None);
        let mut payload = vec![0, 1, b'v', 80, 0];
        let checksum = keyspace::snapshot_stream::crc64(0, &payload);
        payload.extend_from_slice(&checksum.to_le_bytes());

        assert_eq!(server.dump(0, &args(&[b"DUMP", b"key"])), bulk(&payload));
    }

    #[test]
    fn dump_compresses_repetitive_rdb_strings_and_restore_decodes_them() {
        let mut s = Server::new();
        let value = vec![b'x'; 512];
        s.store.db(0).unwrap().set_raw(b"k", &value, None);
        let response = s.dump(0, &args(&[b"DUMP", b"k"]));
        let len_end = response.iter().position(|byte| *byte == b'\r').unwrap();
        let len: usize = std::str::from_utf8(&response[1..len_end])
            .unwrap()
            .parse()
            .unwrap();
        let dump = response[len_end + 2..len_end + 2 + len].to_vec();
        assert_eq!(dump[1], 0xc3, "RDB LZF encoding marker");
        let mut pos = 2;
        let compressed_len = rdb_read_length(&dump, &mut pos).unwrap();
        let original_len = rdb_read_length(&dump, &mut pos).unwrap();
        assert_eq!(
            lzf_decompress(&dump[pos..pos + compressed_len], original_len),
            Some(value.clone()),
            "LZF compressed bytes should round-trip: {dump:02x?}"
        );
        assert_eq!(
            s.restore(0, &args(&[b"RESTORE", b"copy", b"0", &dump])),
            b"+OK\r\n"
        );
        assert_eq!(s.store.db(0).unwrap().get(b"copy"), Some(value));
    }

    #[test]
    fn lzf_rejects_declared_output_above_protocol_bulk_limit() {
        assert_eq!(lzf_decompress(&[0, b'a'], 1usize << 62), None);
    }

    #[test]
    fn memory_doctor_reports_empty_instance_text() {
        let mut s = Server::new();
        assert_eq!(
            s.memory(0, &args(&[b"MEMORY", b"DOCTOR"])),
            bulk(b"Hi Sam, this instance is empty or is using very little memory, my issues detector can't be used in these conditions. Please, leave for your mission on Earth and fill it with some data. The new Sam and I will be back to our programming as soon as I finished rebooting.\n")
        );
    }

    #[test]
    fn restore_rejects_bad_dump_checksum_with_valkey_error() {
        let mut server = Server::new();
        assert_eq!(
            server.restore(0, &args(&[b"RESTORE", b"key", b"0", b"garbage"])),
            err(b"ERR DUMP payload version or checksum are wrong")
        );
    }

    #[test]
    fn restore_loads_its_dump_payload_as_a_string() {
        let mut server = Server::new();
        server.now_ms = unix_ms();
        server
            .store
            .db(0)
            .unwrap()
            .set(b"source", b"restored", None);
        let payload = match server.dump(0, &args(&[b"DUMP", b"source"])) {
            frame if frame.starts_with(b"$") => {
                let line_end = frame.windows(2).position(|w| w == b"\r\n").unwrap();
                frame[line_end + 2..frame.len() - 2].to_vec()
            }
            _ => panic!("DUMP returned an unexpected frame"),
        };

        assert_eq!(
            server.restore(0, &args(&[b"RESTORE", b"destination", b"0", &payload])),
            simple(b"OK")
        );
        assert_eq!(
            server.get(0, &args(&[b"GET", b"destination"])),
            bulk(b"restored")
        );
    }

    #[test]
    fn restore_preserves_absttl_option_case_in_replication() {
        let mut server = Server::new();
        let payload = rdb_string_payload(b"value");
        server.restore(
            0,
            &args(&[b"RESTORE", b"key", b"1000", &payload, b"absttl"]),
        );
        assert_eq!(server.propagated.last().unwrap()[4], b"absttl");
    }

    #[test]
    fn copy_same_key_reports_error_even_when_source_is_missing() {
        let mut server = Server::new();

        assert_eq!(
            server.copy(0, &args(&[b"COPY", b"missing", b"missing"])),
            err(b"ERR source and destination objects are the same")
        );
    }

    #[test]
    fn fixture_counts_deduplicate_set_members_and_hash_fields() {
        let mut server = Server::new();

        assert_eq!(
            server.set_add(0, &args(&[b"SADD", b"members", b"a", b"a", b"a"]), "sadd"),
            integer(1)
        );
        assert_eq!(
            server.hash_set(
                0,
                &args(&[b"HSET", b"fields", b"a", b"1", b"a", b"2", b"b", b"3"]),
                "hset"
            ),
            integer(2)
        );
        assert_eq!(
            server.set_add(0, &args(&[b"SADD", b"members", b"a"]), "sadd"),
            integer(0)
        );
        assert_eq!(
            server.hash_set(0, &args(&[b"HSET", b"fields", b"a", b"updated"]), "hset"),
            integer(0)
        );
    }

    #[test]
    fn collection_writes_preserve_ttl_and_validate_argument_counts() {
        let mut server = Server::new();
        server.now_ms = 10_000;
        server.opaque(0, &args(&[b"RPUSH", b"items", b"a"]), "rpush");
        server
            .store
            .db(0)
            .unwrap()
            .set_expire(b"items", Some(20_000));

        assert_eq!(
            server.opaque(0, &args(&[b"RPUSH", b"items", b"b"]), "rpush"),
            integer(2)
        );
        assert_eq!(server.store.db(0).unwrap().expire(b"items"), Some(20_000));
        assert_eq!(server.typ(0, &args(&[b"TYPE", b"items"])), simple(b"list"));

        assert_eq!(
            server.opaque(0, &args(&[b"LPUSH", b"items"]), "lpush"),
            arity("lpush")
        );
        assert_eq!(
            server.hash_set(0, &args(&[b"HSET", b"hash", b"field"]), "hset"),
            arity("hset")
        );
        assert_eq!(
            server.set_add(0, &args(&[b"SADD", b"set"]), "sadd"),
            arity("sadd")
        );
    }

    #[test]
    fn rpop_zero_count_does_not_delete_an_existing_list() {
        let mut server = Server::new();
        server.opaque(0, &args(&[b"RPUSH", b"items", b"a"]), "rpush");
        assert_eq!(
            server.opaque(0, &args(&[b"RPOP", b"items", b"0"]), "rpop"),
            array(&[])
        );
        assert_eq!(server.typ(0, &args(&[b"TYPE", b"items"])), simple(b"list"));
        assert_eq!(
            server.opaque(0, &args(&[b"LRANGE", b"items", b"0", b"-1"]), "lrange"),
            array(&[b"a".to_vec()])
        );
    }

    #[test]
    fn fixtures_preserve_wrongtype_and_list_pop_counts() {
        let mut server = Server::new();
        assert_eq!(
            server.opaque(0, &args(&[b"LPUSH", b"items", b"a", b"b"]), "lpush"),
            integer(2)
        );
        assert_eq!(
            server.opaque(0, &args(&[b"RPOP", b"items"]), "rpop"),
            bulk(b"a")
        );
        assert_eq!(
            server.opaque(0, &args(&[b"RPOP", b"items"]), "rpop"),
            bulk(b"b")
        );
        assert_eq!(
            server.opaque(0, &args(&[b"RPOP", b"items"]), "rpop"),
            null()
        );

        server.set_add(0, &args(&[b"SADD", b"members", b"a"]), "sadd");
        assert_eq!(
            server.opaque(0, &args(&[b"LPUSH", b"members", b"x"]), "lpush"),
            wrong()
        );
        server.hash_set(0, &args(&[b"HSET", b"fields", b"a", b"1"]), "hset");
        assert_eq!(
            server.set_add(0, &args(&[b"SADD", b"fields", b"x"]), "sadd"),
            wrong()
        );
    }

    #[test]
    fn fixture_type_metadata_does_not_confuse_string_contents() {
        let mut server = Server::new();
        server
            .store
            .db(0)
            .unwrap()
            .set(b"user", b"\0FKTYPE:list", None);

        assert_eq!(server.typ(0, &args(&[b"TYPE", b"user"])), simple(b"string"));
        assert_eq!(
            server.get(0, &args(&[b"GET", b"user"])),
            bulk(b"\0FKTYPE:list")
        );
    }

    #[test]
    fn flushall_clears_fixture_type_metadata() {
        let mut server = Server::new();
        server.opaque(0, &args(&[b"LPUSH", b"items", b"x"]), "lpush");

        server.flush(0, "flushall", &args(&[b"FLUSHALL"]));
        server.store.db(0).unwrap().set(b"items", b"0", None);

        assert_eq!(
            server.setbit(0, &args(&[b"SETBIT", b"items", b"0", b"1"])),
            integer(0)
        );
    }

    #[test]
    fn jemalloc_size_class_uses_valkey_default_boundaries() {
        for (requested, class) in [
            (1, 8),
            (8, 8),
            (9, 16),
            (17, 24),
            (20, 24),
            (33, 40),
            (49, 56),
            (57, 64),
            (65, 80),
            (129, 160),
        ] {
            assert_eq!(jemalloc_size_class(requested), class, "request {requested}");
        }
    }

    #[test]
    fn getex_past_positive_absolute_deadline_returns_value_and_deletes_key() {
        let mut server = Server::new();
        server.now_ms = unix_ms();
        server.store.db(0).unwrap().set(b"k", b"value", None);
        let past = (server.now_ms / 1000 - 100).to_string();

        assert_eq!(
            server.getex(0, &args(&[b"GETEX", b"k", b"EXAT", past.as_bytes()])),
            bulk(b"value")
        );
        assert_eq!(server.store.db(0).unwrap().get(b"k"), None);
    }

    #[test]
    fn config_get_set_preserves_registered_parameter_values() {
        let mut server = Server::new();

        assert_eq!(
            server.config(&args(&[
                b"CONFIG",
                b"SET",
                b"list-max-listpack-size",
                b"-1"
            ])),
            simple(b"OK")
        );
        assert_eq!(
            server.config[&b"list-max-listpack-size"[..]],
            b"-1".to_vec()
        );
    }

    #[test]
    fn incrbyfloat_preserves_fractional_precision_at_i64_boundary() {
        let mut server = Server::new();
        server.now_ms = unix_ms();
        server
            .store
            .db(0)
            .unwrap()
            .set(b"counter", b"9223372036854775807", None);

        assert_eq!(
            server.incrfloat(0, &args(&[b"INCRBYFLOAT", b"counter", b"-0.5"])),
            bulk(b"9223372036854775806.5")
        );
    }

    #[test]
    fn incrbyfloat_rounds_unrepresentable_fraction_to_long_double_precision() {
        let mut server = Server::new();
        server.now_ms = unix_ms();
        server
            .store
            .db(0)
            .unwrap()
            .set(b"counter", b"9223372036854775807", None);

        assert_eq!(
            server.incrfloat(0, &args(&[b"INCRBYFLOAT", b"counter", b"-1.25"])),
            bulk(b"9223372036854775806")
        );
    }

    #[test]
    fn incrbyfloat_formats_shortest_decimal_that_roundtrips() {
        let mut server = Server::new();
        server.now_ms = unix_ms();
        server.store.db(0).unwrap().set(b"counter", b"0.1", None);

        assert_eq!(
            server.incrfloat(0, &args(&[b"INCRBYFLOAT", b"counter", b"0.2"])),
            bulk(b"0.3")
        );
    }

    #[test]
    fn incrbyfloat_uses_valkey_17_significant_digit_format() {
        let mut server = Server::new();
        server.now_ms = unix_ms();
        server
            .store
            .db(0)
            .unwrap()
            .set(b"counter", b"1.4223372036854775807", None);

        assert_eq!(
            server.incrfloat(0, &args(&[b"INCRBYFLOAT", b"counter", b"0"])),
            bulk(b"1.42233720368547758")
        );
    }

    #[test]
    fn incrbyfloat_preserves_extended_precision_for_large_integral_results() {
        let mut server = Server::new();
        server.now_ms = unix_ms();
        server.store.db(0).unwrap().set(b"counter", b"1", None);

        let reply = server.incrfloat(0, &args(&[b"INCRBYFLOAT", b"counter", b"1e400"]));

        assert_eq!(reply.len(), 409);
        assert!(
            reply.starts_with(b"$401\r\n100000000000000000002818806839"),
            "{reply:?}"
        );
    }

    #[test]
    fn incrbyfloat_matches_valkey_non_finite_operand_errors() {
        let mut server = Server::new();
        server.now_ms = unix_ms();

        assert_eq!(
            server.incrfloat(0, &args(&[b"INCRBYFLOAT", b"counter", b"+inf"])),
            err(b"ERR increment would produce NaN or Infinity")
        );
        assert_eq!(
            server.incrfloat(0, &args(&[b"INCRBYFLOAT", b"counter", b"nan"])),
            err(b"ERR value is not a valid float")
        );
    }

    #[test]
    fn incrbyfloat_uses_strtold_argument_grammar() {
        let mut server = Server::new();
        server.now_ms = unix_ms();
        assert_eq!(
            server.incrfloat(0, &args(&[b"INCRBYFLOAT", b"hex", b"0x1p3"])),
            bulk(b"8")
        );
        for bad in [b"1e".as_slice(), b"1e+", b"1e-50000", &[b'1'; 5120]] {
            assert_eq!(
                server.incrfloat(0, &args(&[b"INCRBYFLOAT", b"bad", bad])),
                err(b"ERR value is not a valid float"),
                "{bad:?}"
            );
        }
    }
}
