//! Closed-loop, open-loop and HSCAN runners.
//!
//! - Closed loop: `clients` connections, each with a pipeline depth, chasing
//!   each other as fast as the server allows. Latency is measured from the
//!   batch write to each reply and binned by the *send* time.
//! - Open loop: a fixed aggregate rate. Each request has a scheduled due time;
//!   latency is `completion - due`, so a stalled server cannot hide queueing
//!   behind a completion-relative timer (no coordinated omission). Requests
//!   are binned by due time and every request due inside the measurement
//!   window is recorded, including those completed after the window ends.
//! - HSCAN: one cursor-following `HSCAN <key> <cursor> MATCH z* COUNT c` loop
//!   (`cells.G15.L_T_definition`).
//!
//! Both modes aggregate per-window histograms through a shared map, so the
//! memory cost is one histogram per window plus one per thread, not one per
//! thread per window. Zero-count windows are emitted so the rig sees a
//! contiguous window series.
//!
//! Every measured request also becomes a 16-byte record (see `records`). After
//! the stop file, the driver-written segments file is read, expected-missing
//! replies are resolved, and the same `records::classify` call produces the
//! online segment statistics that `loadgen aggregate` reproduces offline.

use crate::anchor::Anchor;
use crate::hist::Histogram;
use crate::hscan;
use crate::json::{self, Json};
use crate::records::{
    self, CODE_ERROR_REPLY, CODE_HSET_ADDED, CODE_NIL, CODE_OK, CODE_UNEXPECTED, CODE_WRONG,
    FLAG_NEW_KEY, FLAG_REPLY_ERROR, FLAG_WRITE, FirstWriteReport, RequestRecord, SegmentStats,
    SegmentsFile,
};
use crate::resp::{Conn, Reply};
use crate::spec::{Cmd, Spec, hash_field, hash_write_value, set_member};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Lower the timer slack to 1 us (`PR_SET_TIMERSLACK`) so an open-loop sleep
/// wakes at its due time instead of up to 50 us late. Linux only.
#[cfg(target_os = "linux")]
fn lower_timer_slack() {
    use std::os::raw::c_ulong;
    const PR_SET_TIMERSLACK: i32 = 29;
    unsafe extern "C" {
        // `arg2` is an unsigned long in the C prototype (PR_SET_TIMERSLACK
        // reads it as a nanosecond value); `c_ulong` is the ABI-correct type.
        fn prctl(option: i32, arg2: c_ulong, ...) -> i32;
    }
    // SAFETY: PR_SET_TIMERSLACK takes the nanosecond slack as an unsigned
    // long in arg2; the variadic arguments are omitted and the call has no
    // pointer or memory effects. A negative return means the kernel ignored
    // the hint, which is not fatal for the load generator.
    let rc = unsafe { prctl(PR_SET_TIMERSLACK, 1 as c_ulong) };
    let _ = rc;
}

#[cfg(not(target_os = "linux"))]
fn lower_timer_slack() {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    Closed,
    Open,
    Hscan,
}

impl Mode {
    pub fn as_str(self) -> &'static str {
        match self {
            Mode::Closed => "closed",
            Mode::Open => "open",
            Mode::Hscan => "hscan",
        }
    }

    pub fn is_closed_loop(self) -> bool {
        matches!(self, Mode::Closed | Mode::Hscan)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopReason {
    /// The driver wrote the stop file.
    StopFile,
    /// The configured safety duration elapsed.
    Duration,
    /// A transport error (or a closed connection) ended the run early.
    Error,
}

impl StopReason {
    pub fn as_str(self) -> &'static str {
        match self {
            StopReason::StopFile => "stop_file",
            StopReason::Duration => "duration",
            StopReason::Error => "error",
        }
    }
}

#[derive(Debug, Clone)]
pub struct RunConfig {
    pub addr: String,
    pub mode: Mode,
    pub clients: usize,
    pub pipeline: usize,
    /// Aggregate requests per second; open loop only.
    pub rate: f64,
    pub duration: Duration,
    pub warmup: Duration,
    pub seed: u64,
    pub window: Duration,
    /// Wait for this file before connecting; an optional JSON `{"rate": r}`
    /// overrides the open-loop rate (rig-design §2.1 item 1).
    pub start_file: Option<PathBuf>,
    /// Stop issuing requests when this file appears.
    pub stop_file: Option<PathBuf>,
    /// Driver-written `{segments, first_write_after_ns, ...}` file, read at
    /// the stop (rig-design §2.1 item 3).
    pub segments_file: Option<PathBuf>,
    /// After writing the records and summary, hold until this file appears
    /// (rig-design §2.1 item 4).
    pub exit_file: Option<PathBuf>,
    /// Per-request 16-byte record log (rig-design §2.1 item 5).
    pub records_file: Option<PathBuf>,
    /// Report a request as late when its send lag (`send - max(due, previous
    /// completion)`) exceeds this value (v6 G3 `late_threshold_us`).
    pub late_threshold: Duration,
    /// `--over-threshold-us` if the segments file does not carry one.
    pub over_threshold: Option<Duration>,
    /// `HSCAN ... COUNT c` for `Mode::Hscan`.
    pub hscan_count: Option<usize>,
    /// HSCAN key; defaults to the workload spec's first key.
    pub hscan_key: Option<Vec<u8>>,
    /// L8: percentage of ops that are `HSET <prefix><rep>:<i> f v`.
    pub new_keys_pct: Option<f64>,
    /// L8: the new-key prefix (e.g. `adr10:l8:`).
    pub new_key_prefix: Option<String>,
    /// L8: the rep number embedded in each new key.
    pub rep: u64,
}

#[derive(Debug, Clone)]
pub struct WindowStats {
    pub count: u64,
    pub p50_ms: f64,
    pub p99_ms: f64,
    pub p999_ms: f64,
    pub max_ms: f64,
}

impl WindowStats {
    fn from_hist(h: &Histogram) -> Self {
        Self {
            count: h.len(),
            p50_ms: h.percentile_ms(50.0),
            p99_ms: h.percentile_ms(99.0),
            p999_ms: h.percentile_ms(99.9),
            max_ms: h.max_ms(),
        }
    }

    fn empty() -> Self {
        Self {
            count: 0,
            p50_ms: 0.0,
            p99_ms: 0.0,
            p999_ms: 0.0,
            max_ms: 0.0,
        }
    }
}

#[derive(Debug, Clone)]
pub struct Summary {
    pub mode: Mode,
    pub clients: usize,
    pub pipeline: usize,
    pub rate: Option<f64>,
    pub seed: u64,
    pub duration_s: f64,
    pub elapsed_s: f64,
    pub requests: u64,
    /// Total errors: `reply_errors + transport_errors`.
    pub errors: u64,
    pub reply_errors: u64,
    pub transport_errors: u64,
    pub expected_missing: u64,
    pub late_requests: u64,
    pub throughput_ops_s: f64,
    pub window_ms: f64,
    /// Wall-clock anchor of `start`, Unix milliseconds (report-only).
    pub start_unix_ms: u128,
    /// CLOCK_MONOTONIC nanoseconds at `start` (rig-design §2.0).
    pub anchor_mono_ns: u64,
    /// CLOCK_MONOTONIC nanoseconds when the start file appeared (== anchor).
    pub start_file_ns: u64,
    /// CLOCK_MONOTONIC nanoseconds at the end of the warm-up.
    pub measure_start_ns: u64,
    /// CLOCK_MONOTONIC nanoseconds when issuing stopped.
    pub stop_ns: u64,
    pub boot_id: Option<String>,
    pub stop_reason: StopReason,
    pub overall: WindowStats,
    /// Send lag: `send - max(due, previous completion on the connection)`
    /// (open loop only; empty in closed loop).
    pub send_lag: WindowStats,
    /// The old due-based lag: `send - due` (open loop only).
    pub due_lag: WindowStats,
    /// `(window start in ms, stats)` for every window in the measurement
    /// span, including zero-count windows.
    pub windows: Vec<(f64, WindowStats)>,
    pub error_samples: Vec<String>,
    pub records_path: Option<String>,
    pub records_sha256: Option<String>,
    pub segments: Option<Vec<SegmentStats>>,
    pub first_write: Option<FirstWriteReport>,
    pub hscan_count: Option<usize>,
}

impl Summary {
    pub fn to_json(&self) -> String {
        let mut out = String::new();
        out.push('{');
        out.push_str(&format!("\"mode\":\"{}\",", self.mode.as_str()));
        out.push_str(&format!("\"clients\":{},", self.clients));
        out.push_str(&format!("\"pipeline\":{},", self.pipeline));
        match self.rate {
            Some(r) => out.push_str(&format!("\"rate\":{r:.6},")),
            None => out.push_str("\"rate\":null,"),
        }
        out.push_str(&format!("\"seed\":{},", self.seed));
        out.push_str(&format!("\"duration_s\":{:.6},", self.duration_s));
        out.push_str(&format!("\"elapsed_s\":{:.6},", self.elapsed_s));
        out.push_str(&format!("\"requests\":{},", self.requests));
        out.push_str(&format!("\"errors\":{},", self.errors));
        out.push_str(&format!("\"reply_errors\":{},", self.reply_errors));
        out.push_str(&format!("\"transport_errors\":{},", self.transport_errors));
        out.push_str(&format!("\"expected_missing\":{},", self.expected_missing));
        out.push_str(&format!("\"late_requests\":{},", self.late_requests));
        out.push_str(&format!(
            "\"throughput_ops_s\":{:.3},",
            self.throughput_ops_s
        ));
        out.push_str(&format!("\"window_ms\":{:.3},", self.window_ms));
        out.push_str(&format!("\"start_unix_ms\":{},", self.start_unix_ms));
        out.push_str(&format!("\"anchor_mono_ns\":{},", self.anchor_mono_ns));
        out.push_str(&format!("\"start_file_ns\":{},", self.start_file_ns));
        out.push_str(&format!("\"measure_start_ns\":{},", self.measure_start_ns));
        out.push_str(&format!("\"stop_ns\":{},", self.stop_ns));
        match &self.boot_id {
            Some(boot) => out.push_str(&format!("\"boot_id\":{},", json::escape(boot))),
            None => out.push_str("\"boot_id\":null,"),
        }
        out.push_str(&format!(
            "\"stop_reason\":\"{}\",",
            self.stop_reason.as_str()
        ));
        match &self.records_path {
            Some(path) => out.push_str(&format!("\"records_path\":{},", json::escape(path))),
            None => out.push_str("\"records_path\":null,"),
        }
        match &self.records_sha256 {
            Some(sha) => out.push_str(&format!("\"records_sha256\":{},", json::escape(sha))),
            None => out.push_str("\"records_sha256\":null,"),
        }
        out.push_str("\"overall\":");
        write_stats(&mut out, &self.overall);
        out.push_str(",\"send_lag\":");
        write_stats(&mut out, &self.send_lag);
        out.push_str(",\"due_lag\":");
        write_stats(&mut out, &self.due_lag);
        out.push_str(",\"windows\":[");
        for (i, (start_ms, stats)) in self.windows.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            out.push_str(&format!(
                "{{\"t_ms\":{start_ms:.3},\"count\":{},",
                stats.count
            ));
            out.push_str(&format!("\"p50_ms\":{:.6},", stats.p50_ms));
            out.push_str(&format!("\"p99_ms\":{:.6},", stats.p99_ms));
            out.push_str(&format!("\"p999_ms\":{:.6},", stats.p999_ms));
            out.push_str(&format!("\"max_ms\":{:.6}}}", stats.max_ms));
        }
        out.push_str("],\"error_samples\":[");
        for (i, e) in self.error_samples.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            out.push_str(&json::escape(e));
        }
        out.push_str("],\"segments\":");
        match &self.segments {
            Some(stats) => records::write_segments(&mut out, stats),
            None => out.push_str("null"),
        }
        out.push_str(",\"first_write\":");
        records::write_first_write(&mut out, self.first_write.as_ref());
        out.push_str(",\"hscan_count\":");
        match self.hscan_count {
            Some(count) => out.push_str(&count.to_string()),
            None => out.push_str("null"),
        }
        out.push('}');
        out
    }
}

fn write_stats(out: &mut String, stats: &WindowStats) {
    out.push_str(&format!("{{\"count\":{},", stats.count));
    out.push_str(&format!("\"p50_ms\":{:.6},", stats.p50_ms));
    out.push_str(&format!("\"p99_ms\":{:.6},", stats.p99_ms));
    out.push_str(&format!("\"p999_ms\":{:.6},", stats.p999_ms));
    out.push_str(&format!("\"max_ms\":{:.6}}}", stats.max_ms));
}

/// Stop-file polling: at most one `stat` per 10 ms across all threads.
struct StopState {
    path: Option<PathBuf>,
    last_ns: AtomicU64,
    cached: AtomicBool,
}

impl StopState {
    fn new(path: Option<PathBuf>) -> Self {
        Self {
            path,
            last_ns: AtomicU64::new(0),
            cached: AtomicBool::new(false),
        }
    }

    fn requested(&self, start: Instant) -> bool {
        if self.path.is_none() {
            return false;
        }
        let now = start.elapsed().as_nanos() as u64;
        let last = self.last_ns.load(Ordering::Relaxed);
        if now.saturating_sub(last) < 10_000_000 {
            return self.cached.load(Ordering::Relaxed);
        }
        if self
            .last_ns
            .compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
        {
            let exists = self.path.as_ref().is_some_and(|path| path.exists());
            self.cached.store(exists, Ordering::Relaxed);
            exists
        } else {
            self.cached.load(Ordering::Relaxed)
        }
    }
}

#[derive(Debug, Clone)]
struct NewKeys {
    pct_basis: u64,
    prefix: String,
    rep: u64,
}

struct NewKeyGen<'a> {
    pct_basis: u64,
    prefix: &'a str,
    rep: u64,
    counter: &'a AtomicU64,
}

struct Ctx {
    addr: String,
    spec: Spec,
    clients: usize,
    rate: f64,
    seed: u64,
    start: Instant,
    measure_start_ns: u128,
    end_ns: u128,
    window_ns: u128,
    late_threshold_ns: u128,
    stop: StopState,
    hscan_count: usize,
    hscan_key: Vec<u8>,
    new_keys: Option<NewKeys>,
    new_key_counter: AtomicU64,
}

struct RawRecord {
    offset_ns: u64,
    latency_ns: u64,
    key_index: u32,
    flags: u8,
    code: u8,
    detail: Option<String>,
}

struct ThreadOut {
    requests: u64,
    transport_errors: u64,
    late_requests: u64,
    last_ns: u128,
    send_lag: Histogram,
    due_lag: Histogram,
    records: Vec<RawRecord>,
    samples: Vec<String>,
    detail_count: u8,
}

impl ThreadOut {
    fn new() -> Self {
        Self {
            requests: 0,
            transport_errors: 0,
            late_requests: 0,
            last_ns: 0,
            send_lag: Histogram::new(),
            due_lag: Histogram::new(),
            records: Vec::new(),
            samples: Vec::new(),
            detail_count: 0,
        }
    }

    fn failed(message: String) -> Self {
        let mut out = Self::new();
        out.transport_errors = 1;
        out.samples.push(message);
        out
    }

    fn transport_error(&mut self, message: String) {
        self.transport_errors += 1;
        if self.samples.len() < 8 {
            self.samples.push(message);
        }
    }
}

struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed | 1)
    }

    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn below(&mut self, n: u64) -> u64 {
        if n == 0 { 0 } else { self.next_u64() % n }
    }

    fn pick_op(&mut self, spec: &Spec) -> Cmd {
        let total: u64 = spec.ops.iter().map(|o| o.weight).sum();
        let mut pick = self.below(total);
        for op in &spec.ops {
            if pick < op.weight {
                return op.cmd;
            }
            pick -= op.weight;
        }
        spec.ops.last().expect("spec has at least one op").cmd
    }
}

struct Built {
    key_index: u32,
    flags: u8,
    commands: Vec<(Cmd, Vec<Vec<u8>>)>,
}

fn build_request(spec: &Spec, rng: &mut Rng, new_keys: Option<&NewKeyGen<'_>>) -> Built {
    if let Some(new_keys) = new_keys
        && rng.below(1_000_000) < new_keys.pct_basis
    {
        let index = new_keys.counter.fetch_add(1, Ordering::Relaxed);
        let key = format!("{}{}:{}", new_keys.prefix, new_keys.rep, index).into_bytes();
        return Built {
            key_index: 0,
            flags: FLAG_WRITE | FLAG_NEW_KEY,
            commands: vec![(
                Cmd::HsetNew,
                vec![b"HSET".to_vec(), key, b"f".to_vec(), b"v".to_vec()],
            )],
        };
    }

    let cmd = rng.pick_op(spec);
    let key_index = rng.below(spec.keys.len() as u64) as u32;
    let key = spec.keys[key_index as usize].clone();
    // The load generator addresses indices < N only. For a staggered layout
    // keys 0..k_hi-1 also hold entry N, which no command here ever touches.
    let index = rng.below(spec.entries_per_key);
    let flags = if cmd.is_write() { FLAG_WRITE } else { 0 };
    let commands = match cmd {
        Cmd::Hget => vec![(Cmd::Hget, vec![b"HGET".to_vec(), key, hash_field(index)])],
        Cmd::Hset => vec![(
            Cmd::Hset,
            vec![
                b"HSET".to_vec(),
                key,
                hash_field(index),
                hash_write_value(spec.seed, spec.shape, index),
            ],
        )],
        Cmd::HsetNew => vec![(
            Cmd::HsetNew,
            vec![
                b"HSET".to_vec(),
                key,
                hash_field(index),
                hash_write_value(spec.seed, spec.shape, index),
            ],
        )],
        Cmd::Sismember => vec![(
            Cmd::Sismember,
            vec![
                b"SISMEMBER".to_vec(),
                key,
                set_member(spec.seed, spec.shape, index),
            ],
        )],
        Cmd::Sadd => vec![(
            Cmd::Sadd,
            vec![
                b"SADD".to_vec(),
                key,
                set_member(spec.seed, spec.shape, index),
            ],
        )],
        Cmd::SaddAdded => vec![(
            Cmd::SaddAdded,
            vec![
                b"SADD".to_vec(),
                key,
                set_member(spec.seed, spec.shape, index),
            ],
        )],
        Cmd::Srem => vec![(
            Cmd::Srem,
            vec![
                b"SREM".to_vec(),
                key,
                set_member(spec.seed, spec.shape, index),
            ],
        )],
        Cmd::SetRewrite => vec![
            (
                Cmd::Srem,
                vec![
                    b"SREM".to_vec(),
                    key.clone(),
                    set_member(spec.seed, spec.shape, index),
                ],
            ),
            (
                Cmd::SaddAdded,
                vec![
                    b"SADD".to_vec(),
                    key,
                    set_member(spec.seed, spec.shape, index),
                ],
            ),
        ],
    };
    Built {
        key_index,
        flags,
        commands,
    }
}

#[cfg(test)]
fn build_command(spec: &Spec, rng: &mut Rng) -> Vec<Vec<u8>> {
    build_request(spec, rng, None).commands.remove(0).1
}

/// Validate the reply against the pre-registered workload semantics and return
/// a reply-outcome code plus an optional sample. A nil HGET (missing field) or
/// the wrong integer is an error, not a success.
fn classify_reply(spec: &Spec, cmd: Cmd, reply: &Reply) -> (u8, Option<String>) {
    let error_reply = |reply: &Reply| -> Option<(u8, Option<String>)> {
        match reply {
            Reply::Error(bytes) => Some((
                CODE_ERROR_REPLY,
                Some(String::from_utf8_lossy(bytes).into_owned()),
            )),
            _ => None,
        }
    };
    if let Some(error) = error_reply(reply) {
        return error;
    }
    match cmd {
        Cmd::Hget => {
            let want = spec.hget_value_bytes;
            match reply {
                Reply::Bulk(Some(bytes)) if bytes.len() == want => (CODE_OK, None),
                Reply::Bulk(Some(bytes)) => (
                    CODE_WRONG,
                    Some(format!(
                        "HGET wrong value length: got {}, want {want}",
                        bytes.len()
                    )),
                ),
                Reply::Bulk(None) => (CODE_NIL, Some("HGET nil (missing field)".to_string())),
                other => (
                    CODE_UNEXPECTED,
                    Some(format!("HGET unexpected reply {other:?}")),
                ),
            }
        }
        Cmd::Hset => match reply {
            Reply::Integer(0) => (CODE_OK, None),
            Reply::Integer(n) => (
                CODE_HSET_ADDED,
                Some(format!("HSET added {n} fields (expected an overwrite)")),
            ),
            other => (
                CODE_UNEXPECTED,
                Some(format!("HSET unexpected reply {other:?}")),
            ),
        },
        Cmd::HsetNew => match reply {
            Reply::Integer(1) => (CODE_OK, None),
            Reply::Integer(n) => (
                CODE_WRONG,
                Some(format!(
                    "new-key HSET added {n} fields (expected :1 for a never-used key)"
                )),
            ),
            other => (
                CODE_UNEXPECTED,
                Some(format!("new-key HSET unexpected reply {other:?}")),
            ),
        },
        Cmd::Sismember => match reply {
            Reply::Integer(1) => (CODE_OK, None),
            Reply::Integer(n) => (
                CODE_WRONG,
                Some(format!("SISMEMBER returned {n} (member missing)")),
            ),
            other => (
                CODE_UNEXPECTED,
                Some(format!("SISMEMBER unexpected reply {other:?}")),
            ),
        },
        Cmd::Sadd => match reply {
            Reply::Integer(0) => (CODE_OK, None),
            Reply::Integer(n) => (
                CODE_WRONG,
                Some(format!(
                    "SADD added {n} members (set grew / member missing)"
                )),
            ),
            other => (
                CODE_UNEXPECTED,
                Some(format!("SADD unexpected reply {other:?}")),
            ),
        },
        Cmd::SaddAdded => match reply {
            Reply::Integer(1) => (CODE_OK, None),
            Reply::Integer(n) => (
                CODE_WRONG,
                Some(format!(
                    "SADD after SREM returned {n} (expected :1 for the removed member)"
                )),
            ),
            other => (
                CODE_UNEXPECTED,
                Some(format!("SADD unexpected reply {other:?}")),
            ),
        },
        Cmd::Srem => match reply {
            Reply::Integer(1) => (CODE_OK, None),
            Reply::Integer(n) => (
                CODE_WRONG,
                Some(format!("SREM returned {n} (member missing)")),
            ),
            other => (
                CODE_UNEXPECTED,
                Some(format!("SREM unexpected reply {other:?}")),
            ),
        },
        Cmd::SetRewrite => (CODE_UNEXPECTED, Some("SREM+SADD is expanded".to_string())),
    }
}

fn describe_code(code: u8) -> String {
    match code {
        CODE_NIL => "HGET nil (missing field)".to_string(),
        CODE_HSET_ADDED => "HSET added fields (expected an overwrite)".to_string(),
        CODE_WRONG => "wrong reply content".to_string(),
        CODE_ERROR_REPLY => "server error reply".to_string(),
        CODE_UNEXPECTED => "unexpected reply".to_string(),
        _ => "unknown reply code".to_string(),
    }
}

fn push_raw(
    out: &mut ThreadOut,
    offset_ns: u128,
    latency_ns: u128,
    key_index: u32,
    flags: u8,
    code: u8,
    detail: Option<String>,
) {
    let detail = if code != CODE_OK && out.detail_count < 8 {
        out.detail_count += 1;
        detail
    } else {
        None
    };
    out.records.push(RawRecord {
        offset_ns: offset_ns.min(u64::MAX as u128) as u64,
        latency_ns: latency_ns.min(u64::MAX as u128) as u64,
        key_index: key_index & records::KEY_INDEX_MASK,
        flags,
        code,
        detail,
    });
}

fn flush_window(
    shared: &Mutex<BTreeMap<u64, Histogram>>,
    window: Option<u64>,
    current: &mut Histogram,
) {
    if let Some(w) = window
        && !current.is_empty()
    {
        let mut map = shared.lock().expect("histogram map poisoned");
        map.entry(w).or_default().merge(current);
    }
    current.reset();
}

/// Block until `path` exists. The driver writes it after the bracket and
/// control are ready; a dead driver kills the loadgen through the spawn shim.
fn wait_for_file(path: &Path) {
    while !path.exists() {
        thread::sleep(Duration::from_millis(2));
    }
}

/// After the summary and records are written, hold the process (sleeping)
/// until the driver writes the exit file (rig-design §2.1 item 4).
pub fn wait_for_exit(path: &Path) {
    while !path.exists() {
        thread::sleep(Duration::from_millis(10));
    }
}

fn read_start_rate(path: &Path) -> Result<Option<f64>, String> {
    let text =
        std::fs::read_to_string(path).map_err(|e| format!("read {}: {e}", path.display()))?;
    if text.trim().is_empty() {
        return Ok(None);
    }
    let doc = json::parse(&text).map_err(|e| format!("{}: {e}", path.display()))?;
    match doc.get("rate") {
        None | Some(Json::Null) => Ok(None),
        Some(value) => match value.as_f64() {
            Some(rate) if rate.is_finite() && rate > 0.0 => Ok(Some(rate)),
            _ => Err(format!(
                "{}: rate must be a positive number",
                path.display()
            )),
        },
    }
}

pub fn run(config: &RunConfig, spec: &Spec) -> Result<Summary, String> {
    if config.clients == 0 {
        return Err("clients must be >= 1".to_string());
    }
    if config.duration.is_zero() {
        return Err("duration must be > 0".to_string());
    }
    if config.window.is_zero() {
        return Err("window must be > 0".to_string());
    }
    if config.pipeline == 0 {
        return Err("pipeline must be >= 1".to_string());
    }
    if config.mode == Mode::Open && !(config.rate.is_finite() && config.rate > 0.0) {
        return Err("open loop needs a positive --rate".to_string());
    }
    if config.mode == Mode::Hscan && !config.hscan_count.is_some_and(|count| count > 0) {
        return Err("HSCAN mode needs --hscan-count > 0".to_string());
    }
    if spec.keys.is_empty() {
        return Err("spec has no keys".to_string());
    }
    spec.verify_test_vectors()?;

    let new_keys = match config.new_keys_pct {
        None => None,
        Some(pct) => {
            if !(pct.is_finite() && (0.0..=100.0).contains(&pct)) {
                return Err("--new-keys-pct must be in [0, 100]".to_string());
            }
            let prefix = config.new_key_prefix.clone().ok_or_else(|| {
                "--new-key-prefix is required when --new-keys-pct > 0".to_string()
            })?;
            Some(NewKeys {
                pct_basis: (pct / 100.0 * 1_000_000.0).round() as u64,
                prefix,
                rep: config.rep,
            })
        }
    };

    if let Some(start_file) = &config.start_file {
        wait_for_file(start_file);
    }
    let mut rate = config.rate;
    if config.mode == Mode::Open
        && let Some(start_file) = &config.start_file
        && let Some(override_rate) = read_start_rate(start_file)?
    {
        rate = override_rate;
    }

    let anchor = Anchor::take();
    let start = anchor.instant;
    let start_unix_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0);
    let measure_start_ns = config.warmup.as_nanos();
    let end_ns = measure_start_ns + config.duration.as_nanos();
    let hscan_key = config
        .hscan_key
        .clone()
        .unwrap_or_else(|| spec.keys[0].clone());
    let ctx = Arc::new(Ctx {
        addr: config.addr.clone(),
        spec: spec.clone(),
        clients: config.clients,
        rate,
        seed: config.seed,
        start,
        measure_start_ns,
        end_ns,
        window_ns: config.window.as_nanos().max(1),
        late_threshold_ns: config.late_threshold.as_nanos(),
        stop: StopState::new(config.stop_file.clone()),
        hscan_count: config.hscan_count.unwrap_or(0),
        hscan_key,
        new_keys,
        new_key_counter: AtomicU64::new(0),
    });
    let shared = Arc::new(Mutex::new(BTreeMap::new()));

    let mut handles = Vec::with_capacity(config.clients);
    for index in 0..config.clients {
        let ctx = Arc::clone(&ctx);
        let shared = Arc::clone(&shared);
        let mode = config.mode;
        let pipeline = config.pipeline;
        handles.push(thread::spawn(move || match mode {
            Mode::Closed => closed_thread(&ctx, &shared, index, pipeline),
            Mode::Open => open_thread(&ctx, &shared, index),
            Mode::Hscan => hscan_thread(&ctx, &shared, index),
        }));
    }

    let mut outs = Vec::with_capacity(handles.len());
    for handle in handles {
        match handle.join() {
            Ok(out) => outs.push(out),
            Err(_) => outs.push(ThreadOut::failed("loadgen thread panicked".to_string())),
        }
    }
    let stop_offset_ns = start.elapsed().as_nanos().min(u64::MAX as u128) as u64;

    let requests: u64 = outs.iter().map(|o| o.requests).sum();
    let transport_errors: u64 = outs.iter().map(|o| o.transport_errors).sum();
    let late_requests: u64 = outs.iter().map(|o| o.late_requests).sum();
    let mut send_lag = Histogram::new();
    let mut due_lag = Histogram::new();
    let mut error_samples = Vec::new();
    let mut raw_records = Vec::new();
    for out in &mut outs {
        send_lag.merge(&out.send_lag);
        due_lag.merge(&out.due_lag);
        for sample in &out.samples {
            if error_samples.len() < 8 {
                error_samples.push(sample.clone());
            }
        }
        raw_records.append(&mut out.records);
    }
    let last_ns = outs.iter().map(|o| o.last_ns).max().unwrap_or(0);
    let elapsed_ns = last_ns.saturating_sub(measure_start_ns);
    let elapsed_s = if elapsed_ns > 0 {
        elapsed_ns as f64 / 1e9
    } else {
        config.duration.as_secs_f64()
    };

    let map = Arc::try_unwrap(shared)
        .map_err(|_| "histogram map still shared".to_string())?
        .into_inner()
        .map_err(|_| "histogram map poisoned".to_string())?;

    let mut overall = Histogram::new();
    for hist in map.values() {
        overall.merge(hist);
    }
    // Emit a contiguous window series, including zero-count windows.
    let window_ns = config.window.as_nanos().max(1);
    let total_windows = config.duration.as_nanos().div_ceil(window_ns).max(1) as u64;
    let mut windows = Vec::with_capacity(total_windows as usize);
    for w in 0..total_windows {
        let stats = map
            .get(&w)
            .map(WindowStats::from_hist)
            .unwrap_or_else(WindowStats::empty);
        windows.push((w as f64 * config.window.as_secs_f64() * 1000.0, stats));
    }

    let mut segments_file = match &config.segments_file {
        Some(path) => Some(SegmentsFile::read(path)?),
        None => None,
    };
    if let (Some(segments), Some(threshold)) = (&mut segments_file, config.over_threshold)
        && segments.over_threshold_ns.is_none()
    {
        segments.over_threshold_ns = Some(threshold.as_nanos().min(u64::MAX as u128) as u64);
    }
    let expected_missing_abs = segments_file
        .as_ref()
        .and_then(|segments| segments.expected_missing_after_ns);

    // Resolve the deferred reply codes into flags now that the segments file
    // (and therefore expected_missing_after_ns) is known.
    let mut records_out: Vec<RequestRecord> = Vec::with_capacity(raw_records.len());
    let mut reply_errors = 0u64;
    let mut expected_missing = 0u64;
    let mut reply_samples = Vec::new();
    for raw in raw_records {
        let absolute_ns = anchor.absolute_ns(raw.offset_ns);
        let expect_missing = expected_missing_abs.is_some_and(|after| absolute_ns >= after);
        let suppress = expect_missing && matches!(raw.code, CODE_NIL | CODE_HSET_ADDED);
        let is_error = match raw.code {
            CODE_OK => false,
            CODE_NIL | CODE_HSET_ADDED => !suppress,
            _ => true,
        };
        let mut flags = raw.flags;
        if suppress {
            flags |= records::FLAG_EXPECTED_MISSING;
            expected_missing += 1;
        }
        if is_error {
            flags |= FLAG_REPLY_ERROR;
            reply_errors += 1;
            if reply_samples.len() < 8 {
                reply_samples.push(raw.detail.unwrap_or_else(|| describe_code(raw.code)));
            }
        }
        records_out.push(RequestRecord {
            offset_ns: raw.offset_ns,
            latency_us: (raw.latency_ns / 1_000).min(u32::MAX as u64) as u32,
            key_index: raw.key_index & records::KEY_INDEX_MASK,
            flags,
        });
    }
    for sample in reply_samples {
        if error_samples.len() < 8 {
            error_samples.push(sample);
        }
    }

    let (records_path, records_sha256) = match &config.records_file {
        Some(path) => {
            let sha = records::write_records(path, &records_out)?;
            (Some(path.display().to_string()), Some(sha))
        }
        None => (None, None),
    };

    let aggregate = segments_file.as_ref().map(|segments| {
        records::classify(
            &records_out,
            segments,
            anchor.mono_ns,
            config.mode.is_closed_loop(),
        )
    });
    let (segments, first_write) = match aggregate {
        Some(aggregate) => (Some(aggregate.segments), aggregate.first_write),
        None => (None, None),
    };

    let stop_reason = if config.stop_file.as_ref().is_some_and(|path| path.exists()) {
        StopReason::StopFile
    } else if start.elapsed().as_nanos() >= end_ns {
        StopReason::Duration
    } else {
        StopReason::Error
    };

    Ok(Summary {
        mode: config.mode,
        clients: config.clients,
        pipeline: if config.mode == Mode::Closed {
            config.pipeline
        } else {
            1
        },
        rate: if config.mode == Mode::Open {
            Some(rate)
        } else {
            None
        },
        seed: config.seed,
        duration_s: config.duration.as_secs_f64(),
        elapsed_s,
        requests,
        errors: reply_errors + transport_errors,
        reply_errors,
        transport_errors,
        expected_missing,
        late_requests,
        throughput_ops_s: if elapsed_s > 0.0 {
            requests as f64 / elapsed_s
        } else {
            0.0
        },
        window_ms: config.window.as_secs_f64() * 1000.0,
        start_unix_ms,
        anchor_mono_ns: anchor.mono_ns,
        start_file_ns: anchor.mono_ns,
        measure_start_ns: anchor
            .mono_ns
            .saturating_add(u64::try_from(measure_start_ns).unwrap_or(u64::MAX)),
        stop_ns: anchor.mono_ns.saturating_add(stop_offset_ns),
        boot_id: anchor.boot_id.clone(),
        stop_reason,
        overall: WindowStats::from_hist(&overall),
        send_lag: WindowStats::from_hist(&send_lag),
        due_lag: WindowStats::from_hist(&due_lag),
        windows,
        error_samples,
        records_path,
        records_sha256,
        segments,
        first_write,
        hscan_count: if config.mode == Mode::Hscan {
            config.hscan_count
        } else {
            None
        },
    })
}

fn closed_thread(
    ctx: &Ctx,
    shared: &Mutex<BTreeMap<u64, Histogram>>,
    index: usize,
    pipeline: usize,
) -> ThreadOut {
    let mut out = ThreadOut::new();
    let mut conn = match Conn::connect(&ctx.addr) {
        Ok(c) => c,
        Err(e) => return ThreadOut::failed(format!("connect {}: {e}", ctx.addr)),
    };
    let mut rng = Rng::new(
        ctx.seed
            .wrapping_add((index as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15)),
    );
    let new_keys = ctx.new_keys.as_ref().map(|new_keys| NewKeyGen {
        pct_basis: new_keys.pct_basis,
        prefix: &new_keys.prefix,
        rep: new_keys.rep,
        counter: &ctx.new_key_counter,
    });
    let mut current = Histogram::new();
    let mut window: Option<u64> = None;

    loop {
        if ctx.start.elapsed().as_nanos() >= ctx.end_ns || ctx.stop.requested(ctx.start) {
            break;
        }
        let mut batch = Vec::with_capacity(pipeline);
        let mut bytes = Vec::new();
        for _ in 0..pipeline {
            let built = build_request(&ctx.spec, &mut rng, new_keys.as_ref());
            for (_, args) in &built.commands {
                bytes.extend_from_slice(&crate::resp::encode_command(
                    args.iter().map(|a| a.as_slice()),
                ));
            }
            batch.push(built);
        }
        let sent_ns = ctx.start.elapsed().as_nanos();
        if let Err(e) = conn.send_raw(&bytes) {
            out.transport_error(format!("write: {e}"));
            break;
        }
        // A closed-loop request sent after the measurement end is excluded
        // from both the window series and the request count (consistently).
        let measured = sent_ns >= ctx.measure_start_ns && sent_ns < ctx.end_ns;
        if measured {
            let w = ((sent_ns - ctx.measure_start_ns) / ctx.window_ns) as u64;
            if window != Some(w) {
                flush_window(shared, window, &mut current);
                window = Some(w);
            }
        }
        let mut batch_failed = false;
        for built in &batch {
            for (cmd, _) in &built.commands {
                let reply = match conn.read() {
                    Ok(r) => r,
                    Err(e) => {
                        out.transport_error(format!("read: {e}"));
                        batch_failed = true;
                        break;
                    }
                };
                let done_ns = ctx.start.elapsed().as_nanos();
                let latency_ns = done_ns.saturating_sub(sent_ns);
                let (code, detail) = classify_reply(&ctx.spec, *cmd, &reply);
                if measured {
                    current.record(latency_ns as u64);
                    push_raw(
                        &mut out,
                        sent_ns,
                        latency_ns,
                        built.key_index,
                        built.flags,
                        code,
                        detail,
                    );
                    out.requests += 1;
                    out.last_ns = out.last_ns.max(done_ns);
                }
            }
            if batch_failed {
                break;
            }
        }
        if batch_failed {
            break;
        }
    }
    flush_window(shared, window, &mut current);
    out
}

fn open_thread(ctx: &Ctx, shared: &Mutex<BTreeMap<u64, Histogram>>, index: usize) -> ThreadOut {
    let mut out = ThreadOut::new();
    lower_timer_slack();
    let mut conn = match Conn::connect(&ctx.addr) {
        Ok(c) => c,
        Err(e) => return ThreadOut::failed(format!("connect {}: {e}", ctx.addr)),
    };
    let mut rng = Rng::new(
        ctx.seed
            .wrapping_add((index as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15)),
    );
    let new_keys = ctx.new_keys.as_ref().map(|new_keys| NewKeyGen {
        pct_basis: new_keys.pct_basis,
        prefix: &new_keys.prefix,
        rep: new_keys.rep,
        counter: &ctx.new_key_counter,
    });
    let period_ns = 1e9 / ctx.rate;
    let stride = ctx.clients as u64;
    let mut sequence = index as u64;
    let mut current = Histogram::new();
    let mut window: Option<u64> = None;
    let mut previous_done_ns = 0u128;
    // Keep the tail tight without burning a second core: spin only for the
    // last 20 us before a due time, sleep for the rest.
    const SPIN_WINDOW_NS: u128 = 20_000;

    loop {
        let due_ns = (sequence as f64 * period_ns) as u128;
        if due_ns >= ctx.end_ns {
            break;
        }
        loop {
            if ctx.stop.requested(ctx.start) {
                flush_window(shared, window, &mut current);
                return out;
            }
            let now = ctx.start.elapsed().as_nanos();
            if now >= due_ns {
                break;
            }
            let remaining = due_ns - now;
            if remaining > SPIN_WINDOW_NS {
                thread::sleep(Duration::from_nanos(
                    (remaining - SPIN_WINDOW_NS / 2) as u64,
                ));
            } else {
                std::hint::spin_loop();
            }
        }
        let built = build_request(&ctx.spec, &mut rng, new_keys.as_ref());
        let mut bytes = Vec::new();
        for (_, args) in &built.commands {
            bytes.extend_from_slice(&crate::resp::encode_command(
                args.iter().map(|a| a.as_slice()),
            ));
        }
        let sent_ns = ctx.start.elapsed().as_nanos();
        let measured = due_ns >= ctx.measure_start_ns;
        if measured {
            // New send lag: `send - max(due, previous completion)`; the old
            // due-based lag is kept beside it as `due_lag`.
            let send_lag = sent_ns.saturating_sub(due_ns.max(previous_done_ns));
            let due_lag = sent_ns.saturating_sub(due_ns);
            out.send_lag.record(send_lag as u64);
            out.due_lag.record(due_lag as u64);
            // v6 G3: `late_requests` is the loadgen's own schedule slip, so
            // it is based on send_lag (send - max(due, previous completion)),
            // never on the due-based lag that also reflects server stalls.
            if send_lag > ctx.late_threshold_ns {
                out.late_requests += 1;
            }
        }
        if let Err(e) = conn.send_raw(&bytes) {
            out.transport_error(format!("write: {e}"));
            break;
        }
        let mut failed = false;
        for (cmd, _) in &built.commands {
            let reply = match conn.read() {
                Ok(r) => r,
                Err(e) => {
                    out.transport_error(format!("read: {e}"));
                    failed = true;
                    break;
                }
            };
            let done_ns = ctx.start.elapsed().as_nanos();
            let latency_ns = done_ns.saturating_sub(due_ns);
            let (code, detail) = classify_reply(&ctx.spec, *cmd, &reply);
            if measured {
                let w = ((due_ns - ctx.measure_start_ns) / ctx.window_ns) as u64;
                if window != Some(w) {
                    flush_window(shared, window, &mut current);
                    window = Some(w);
                }
                // Latency from the *scheduled* due time: a stalled server
                // cannot hide queueing behind a completion-relative timer.
                current.record(latency_ns as u64);
                push_raw(
                    &mut out,
                    due_ns,
                    latency_ns,
                    built.key_index,
                    built.flags,
                    code,
                    detail,
                );
                out.requests += 1;
                out.last_ns = out.last_ns.max(done_ns);
            }
            previous_done_ns = done_ns;
        }
        if failed {
            break;
        }
        sequence += stride;
    }
    flush_window(shared, window, &mut current);
    out
}

fn hscan_thread(ctx: &Ctx, shared: &Mutex<BTreeMap<u64, Histogram>>, _index: usize) -> ThreadOut {
    let mut out = ThreadOut::new();
    let mut conn = match Conn::connect(&ctx.addr) {
        Ok(c) => c,
        Err(e) => return ThreadOut::failed(format!("connect {}: {e}", ctx.addr)),
    };
    let mut cursor = b"0".to_vec();
    let mut current = Histogram::new();
    let mut window: Option<u64> = None;

    loop {
        if ctx.start.elapsed().as_nanos() >= ctx.end_ns || ctx.stop.requested(ctx.start) {
            break;
        }
        let args = hscan::command(&ctx.hscan_key, &cursor, ctx.hscan_count);
        let bytes = crate::resp::encode_command(args.iter().map(|a| a.as_slice()));
        let sent_ns = ctx.start.elapsed().as_nanos();
        if let Err(e) = conn.send_raw(&bytes) {
            out.transport_error(format!("write: {e}"));
            break;
        }
        let measured = sent_ns >= ctx.measure_start_ns && sent_ns < ctx.end_ns;
        if measured {
            let w = ((sent_ns - ctx.measure_start_ns) / ctx.window_ns) as u64;
            if window != Some(w) {
                flush_window(shared, window, &mut current);
                window = Some(w);
            }
        }
        let reply = match conn.read() {
            Ok(reply) => reply,
            Err(e) => {
                out.transport_error(format!("read: {e}"));
                break;
            }
        };
        let done_ns = ctx.start.elapsed().as_nanos();
        let latency_ns = done_ns.saturating_sub(sent_ns);
        let (code, detail, next_cursor) = match hscan::validate(&reply) {
            Ok(next) => (CODE_OK, None, next),
            Err(error) => (error.code, error.detail, cursor.clone()),
        };
        if measured {
            current.record(latency_ns as u64);
            push_raw(&mut out, sent_ns, latency_ns, 0, 0, code, detail);
            out.requests += 1;
            out.last_ns = out.last_ns.max(done_ns);
        }
        if code == CODE_OK {
            cursor = next_cursor;
        }
    }
    flush_window(shared, window, &mut current);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rng_is_deterministic_and_non_zero() {
        let mut a = Rng::new(42);
        let mut b = Rng::new(42);
        for _ in 0..100 {
            assert_eq!(a.next_u64(), b.next_u64());
        }
        assert_ne!(Rng::new(0).next_u64(), 0);
    }

    #[test]
    fn command_mix_matches_the_spec() {
        let spec = Spec::parse(
            r#"{"type":"hash","keys":["k"],"entries_per_key":10,"hget_value_bytes":8,
                "ops":[{"cmd":"HGET","weight":9},{"cmd":"HSET","weight":1}]}"#,
        )
        .unwrap();
        let mut rng = Rng::new(7);
        let mut reads = 0;
        let mut writes = 0;
        for _ in 0..10_000 {
            let cmd = build_command(&spec, &mut rng);
            if cmd[0] == b"HGET" {
                reads += 1;
                assert_eq!(cmd.len(), 3);
            } else {
                writes += 1;
                assert_eq!(cmd.len(), 4);
            }
        }
        assert!(
            reads > 8500 && writes > 500,
            "reads={reads} writes={writes}"
        );
    }

    #[test]
    fn set_write_expands_to_srem_then_sadd() {
        let spec = Spec::parse(
            r#"{"type":"set","keys":["k"],"entries_per_key":10,"hget_value_bytes":8,
                "ops":[{"cmd":"SETREWRITE","weight":1}]}"#,
        )
        .unwrap();
        let mut rng = Rng::new(7);
        let built = build_request(&spec, &mut rng, None);
        assert_eq!(built.flags, FLAG_WRITE);
        assert_eq!(built.commands.len(), 2);
        assert_eq!(built.commands[0].0, Cmd::Srem);
        assert_eq!(built.commands[1].0, Cmd::SaddAdded);
        assert_eq!(built.commands[0].1[0], b"SREM");
        assert_eq!(built.commands[1].1[0], b"SADD");
        // Same member for both halves.
        assert_eq!(built.commands[0].1[2], built.commands[1].1[2]);
    }

    #[test]
    fn new_keys_are_strictly_increasing_and_never_reused() {
        let spec = Spec::parse(
            r#"{"type":"hash","keys":["k"],"entries_per_key":10,"hget_value_bytes":8,"read_pct":90}"#,
        )
        .unwrap();
        let counter = AtomicU64::new(0);
        let new_keys = NewKeyGen {
            pct_basis: 1_000_000,
            prefix: "adr10:l8:",
            rep: 3,
            counter: &counter,
        };
        let mut rng = Rng::new(1);
        let mut seen = Vec::new();
        for _ in 0..50 {
            let built = build_request(&spec, &mut rng, Some(&new_keys));
            assert_eq!(built.flags, FLAG_WRITE | FLAG_NEW_KEY);
            let key = String::from_utf8(built.commands[0].1[1].clone()).unwrap();
            let index: u64 = key.rsplit(':').next().unwrap().parse().unwrap();
            if let Some(last) = seen.last() {
                assert!(index > *last, "keys are not strictly increasing");
            }
            seen.push(index);
        }
        assert_eq!(counter.load(Ordering::Relaxed), 50);
        assert_eq!(seen[0], 0);
    }

    #[test]
    fn rejects_invalid_configs() {
        let spec =
            Spec::parse(r#"{"type":"hash","keys":["k"],"entries_per_key":10,"hget_value_bytes":8,"read_pct":90}"#)
                .unwrap();
        let base = RunConfig {
            addr: "127.0.0.1:1".into(),
            mode: Mode::Closed,
            clients: 1,
            pipeline: 1,
            rate: 0.0,
            duration: Duration::from_millis(10),
            warmup: Duration::ZERO,
            seed: 1,
            window: Duration::from_millis(100),
            start_file: None,
            stop_file: None,
            segments_file: None,
            exit_file: None,
            records_file: None,
            late_threshold: Duration::from_millis(1),
            over_threshold: None,
            hscan_count: None,
            hscan_key: None,
            new_keys_pct: None,
            new_key_prefix: None,
            rep: 0,
        };
        let mut bad = base.clone();
        bad.clients = 0;
        assert!(run(&bad, &spec).is_err());
        let mut bad = base.clone();
        bad.mode = Mode::Open;
        assert!(run(&bad, &spec).is_err());
        let mut bad = base;
        bad.mode = Mode::Hscan;
        assert!(run(&bad, &spec).is_err());
    }
}
