//! Closed-loop and open-loop runners.
//!
//! - Closed loop: `clients` connections, each with a pipeline depth, chasing
//!   each other as fast as the server allows. Latency is measured from the
//!   batch write to each reply and binned by the *send* time.
//! - Open loop: a fixed aggregate rate. Each request has a scheduled due time;
//!   latency is `completion - due`, so a stalled server cannot hide queueing
//!   behind a completion-relative timer (no coordinated omission). Requests
//!   are binned by due time and every request due inside the measurement
//!   window is recorded, including those completed after the window ends.
//!
//! Both modes aggregate per-window histograms through a shared map, so the
//! memory cost is one histogram per window plus one per thread, not one per
//! thread per window. Zero-count windows are emitted so the rig sees a
//! contiguous window series.

use crate::hist::Histogram;
use crate::resp::{Conn, Reply};
use crate::spec::{Cmd, Spec, hash_field, hash_value, set_member};
use std::collections::BTreeMap;
use std::path::PathBuf;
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
}

impl Mode {
    pub fn as_str(self) -> &'static str {
        match self {
            Mode::Closed => "closed",
            Mode::Open => "open",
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
    pub stop_file: Option<PathBuf>,
    /// Report a request as late when its send lag (`send - max(due, previous
    /// completion)`) exceeds this value (v6 G3 `late_threshold_us`).
    pub late_threshold: Duration,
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
    pub errors: u64,
    pub late_requests: u64,
    pub throughput_ops_s: f64,
    pub window_ms: f64,
    /// Wall-clock anchor of `start`, Unix milliseconds.
    pub start_unix_ms: u128,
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
        out.push_str(&format!("\"late_requests\":{},", self.late_requests));
        out.push_str(&format!(
            "\"throughput_ops_s\":{:.3},",
            self.throughput_ops_s
        ));
        out.push_str(&format!("\"window_ms\":{:.3},", self.window_ms));
        out.push_str(&format!("\"start_unix_ms\":{},", self.start_unix_ms));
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
            out.push_str(&crate::json::escape(e));
        }
        out.push_str("]}");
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
}

struct ThreadOut {
    requests: u64,
    errors: u64,
    late_requests: u64,
    last_ns: u128,
    send_lag: Histogram,
    due_lag: Histogram,
    error_samples: Vec<String>,
}

impl ThreadOut {
    fn new() -> Self {
        Self {
            requests: 0,
            errors: 0,
            late_requests: 0,
            last_ns: 0,
            send_lag: Histogram::new(),
            due_lag: Histogram::new(),
            error_samples: Vec::new(),
        }
    }

    fn failed(message: String) -> Self {
        let mut out = Self::new();
        out.errors = 1;
        out.error_samples.push(message);
        out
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

fn build_request(spec: &Spec, rng: &mut Rng) -> (Cmd, Vec<Vec<u8>>) {
    let cmd = rng.pick_op(spec);
    let key = &spec.keys[rng.below(spec.keys.len() as u64) as usize];
    // The load generator addresses indices < N only. For a staggered layout
    // keys 0..k_hi-1 also hold entry N, which no command here ever touches.
    let index = rng.below(spec.entries_per_key);
    let args = match cmd {
        Cmd::Hget => vec![b"HGET".to_vec(), key.clone(), hash_field(index)],
        Cmd::Hset => vec![
            b"HSET".to_vec(),
            key.clone(),
            hash_field(index),
            hash_value(spec.seed, spec.shape, index),
        ],
        Cmd::Sismember => vec![
            b"SISMEMBER".to_vec(),
            key.clone(),
            set_member(spec.seed, spec.shape, index),
        ],
        Cmd::Sadd => vec![
            b"SADD".to_vec(),
            key.clone(),
            set_member(spec.seed, spec.shape, index),
        ],
    };
    (cmd, args)
}

#[cfg(test)]
fn build_command(spec: &Spec, rng: &mut Rng) -> Vec<Vec<u8>> {
    build_request(spec, rng).1
}

/// Validate the reply against the pre-registered workload semantics. A nil
/// HGET (missing field) or the wrong integer is an error, not a success.
fn reply_error(spec: &Spec, cmd: Cmd, reply: &Reply) -> Option<String> {
    match cmd {
        Cmd::Hget => {
            let want = spec.hget_value_bytes;
            match reply {
                Reply::Bulk(Some(bytes)) if bytes.len() == want => None,
                Reply::Bulk(Some(bytes)) => Some(format!(
                    "HGET wrong value length: got {}, want {want}",
                    bytes.len()
                )),
                Reply::Bulk(None) => Some("HGET nil (missing field)".to_string()),
                other => Some(format!("HGET unexpected reply {other:?}")),
            }
        }
        Cmd::Hset => match reply {
            Reply::Integer(0) => None,
            Reply::Integer(n) => Some(format!("HSET added {n} fields (expected an overwrite)")),
            other => Some(format!("HSET unexpected reply {other:?}")),
        },
        Cmd::Sismember => match reply {
            Reply::Integer(1) => None,
            Reply::Integer(n) => Some(format!("SISMEMBER returned {n} (member missing)")),
            other => Some(format!("SISMEMBER unexpected reply {other:?}")),
        },
        Cmd::Sadd => match reply {
            Reply::Integer(0) => None,
            Reply::Integer(n) => Some(format!("SADD added {n} members (set grew)")),
            other => Some(format!("SADD unexpected reply {other:?}")),
        },
    }
}

fn record_error(out: &mut ThreadOut, message: String) {
    out.errors += 1;
    if out.error_samples.len() < 8 {
        out.error_samples.push(message);
    }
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
    if spec.keys.is_empty() {
        return Err("spec has no keys".to_string());
    }
    spec.verify_test_vectors()?;

    let start = Instant::now();
    let start_unix_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0);
    let measure_start_ns = config.warmup.as_nanos();
    let end_ns = measure_start_ns + config.duration.as_nanos();
    let ctx = Arc::new(Ctx {
        addr: config.addr.clone(),
        spec: spec.clone(),
        clients: config.clients,
        rate: config.rate,
        seed: config.seed,
        start,
        measure_start_ns,
        end_ns,
        window_ns: config.window.as_nanos().max(1),
        late_threshold_ns: config.late_threshold.as_nanos(),
        stop: StopState::new(config.stop_file.clone()),
    });
    let shared = Arc::new(Mutex::new(BTreeMap::new()));

    let mut handles = Vec::with_capacity(config.clients);
    for index in 0..config.clients {
        let ctx = Arc::clone(&ctx);
        let shared = Arc::clone(&shared);
        let mode = config.mode;
        let pipeline = config.pipeline;
        handles.push(thread::spawn(move || {
            if mode == Mode::Closed {
                closed_thread(&ctx, &shared, index, pipeline)
            } else {
                open_thread(&ctx, &shared, index)
            }
        }));
    }

    let mut outs = Vec::with_capacity(handles.len());
    for handle in handles {
        match handle.join() {
            Ok(out) => outs.push(out),
            Err(_) => outs.push(ThreadOut::failed("loadgen thread panicked".to_string())),
        }
    }

    let requests: u64 = outs.iter().map(|o| o.requests).sum();
    let errors: u64 = outs.iter().map(|o| o.errors).sum();
    let late_requests: u64 = outs.iter().map(|o| o.late_requests).sum();
    let mut send_lag = Histogram::new();
    let mut due_lag = Histogram::new();
    let mut error_samples = Vec::new();
    for out in &outs {
        send_lag.merge(&out.send_lag);
        due_lag.merge(&out.due_lag);
        for e in &out.error_samples {
            if error_samples.len() < 8 {
                error_samples.push(e.clone());
            }
        }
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

    Ok(Summary {
        mode: config.mode,
        clients: config.clients,
        pipeline: if config.mode == Mode::Closed {
            config.pipeline
        } else {
            1
        },
        rate: if config.mode == Mode::Open {
            Some(config.rate)
        } else {
            None
        },
        seed: config.seed,
        duration_s: config.duration.as_secs_f64(),
        elapsed_s,
        requests,
        errors,
        late_requests,
        throughput_ops_s: if elapsed_s > 0.0 {
            requests as f64 / elapsed_s
        } else {
            0.0
        },
        window_ms: config.window.as_secs_f64() * 1000.0,
        start_unix_ms,
        overall: WindowStats::from_hist(&overall),
        send_lag: WindowStats::from_hist(&send_lag),
        due_lag: WindowStats::from_hist(&due_lag),
        windows,
        error_samples,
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
    let mut current = Histogram::new();
    let mut window: Option<u64> = None;

    loop {
        if ctx.start.elapsed().as_nanos() >= ctx.end_ns || ctx.stop.requested(ctx.start) {
            break;
        }
        let mut batch = Vec::with_capacity(pipeline);
        for _ in 0..pipeline {
            batch.push(build_request(&ctx.spec, &mut rng));
        }
        let mut bytes = Vec::new();
        for (_, args) in &batch {
            bytes.extend_from_slice(&crate::resp::encode_command(
                args.iter().map(|a| a.as_slice()),
            ));
        }
        let sent_ns = ctx.start.elapsed().as_nanos();
        if let Err(e) = conn.send_raw(&bytes) {
            record_error(&mut out, format!("write: {e}"));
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
        for (cmd, _) in &batch {
            let reply = match conn.read() {
                Ok(r) => r,
                Err(e) => {
                    record_error(&mut out, format!("read: {e}"));
                    batch_failed = true;
                    break;
                }
            };
            let done_ns = ctx.start.elapsed().as_nanos();
            if let Some(text) = reply.error_text() {
                record_error(&mut out, text);
            } else if let Some(text) = reply_error(&ctx.spec, *cmd, &reply) {
                record_error(&mut out, text);
            }
            if measured {
                current.record(done_ns.saturating_sub(sent_ns) as u64);
                out.requests += 1;
                out.last_ns = out.last_ns.max(done_ns);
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
        let (cmd, args) = build_request(&ctx.spec, &mut rng);
        let bytes = crate::resp::encode_command(args.iter().map(|a| a.as_slice()));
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
            record_error(&mut out, format!("write: {e}"));
            break;
        }
        let reply = match conn.read() {
            Ok(r) => r,
            Err(e) => {
                record_error(&mut out, format!("read: {e}"));
                break;
            }
        };
        let done_ns = ctx.start.elapsed().as_nanos();
        previous_done_ns = done_ns;
        if let Some(text) = reply.error_text() {
            record_error(&mut out, text);
        } else if let Some(text) = reply_error(&ctx.spec, cmd, &reply) {
            record_error(&mut out, text);
        }
        if measured {
            // Bin by the scheduled due time, not completion: a stall belongs
            // to the window whose requests it delayed.
            let w = ((due_ns - ctx.measure_start_ns) / ctx.window_ns) as u64;
            if window != Some(w) {
                flush_window(shared, window, &mut current);
                window = Some(w);
            }
            // Latency from the *scheduled* due time: a stalled server cannot
            // hide queueing behind a completion-relative timer.
            current.record(done_ns.saturating_sub(due_ns) as u64);
            out.requests += 1;
            out.last_ns = out.last_ns.max(done_ns);
        }
        sequence += stride;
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
            stop_file: None,
            late_threshold: Duration::from_millis(1),
        };
        let mut bad = base.clone();
        bad.clients = 0;
        assert!(run(&bad, &spec).is_err());
        let mut bad = base;
        bad.mode = Mode::Open;
        assert!(run(&bad, &spec).is_err());
    }
}
