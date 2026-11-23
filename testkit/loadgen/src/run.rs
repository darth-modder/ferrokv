//! Closed-loop and open-loop runners.
//!
//! - Closed loop: `clients` connections, each with a pipeline depth, chasing
//!   each other as fast as the server allows. Latency is measured from the
//!   batch write to each reply.
//! - Open loop: a fixed aggregate rate. Each request has a scheduled due time;
//!   latency is `completion - due`, so a stalled server cannot hide queueing
//!   behind a completion-relative timer (no coordinated omission).
//!
//! Both modes aggregate per-window histograms through a shared map, so the
//! memory cost is one histogram per window plus one per thread, not one per
//! thread per window.

use crate::hist::Histogram;
use crate::resp::Conn;
use crate::spec::{Cmd, Spec, entry_name};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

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
    pub throughput_ops_s: f64,
    pub window_ms: f64,
    pub overall: WindowStats,
    /// `(window start in ms, stats)`, only windows that saw a request.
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
        out.push_str(&format!(
            "\"throughput_ops_s\":{:.3},",
            self.throughput_ops_s
        ));
        out.push_str(&format!("\"window_ms\":{:.3},", self.window_ms));
        out.push_str("\"overall\":");
        write_stats(&mut out, &self.overall);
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
    stop_file: Option<PathBuf>,
}

struct ThreadOut {
    requests: u64,
    errors: u64,
    last_ns: u128,
    error_samples: Vec<String>,
}

impl ThreadOut {
    fn failed(message: String) -> Self {
        Self {
            requests: 0,
            errors: 1,
            last_ns: 0,
            error_samples: vec![message],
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

fn build_command(spec: &Spec, rng: &mut Rng, value: &[u8]) -> Vec<Vec<u8>> {
    let cmd = rng.pick_op(spec);
    let key = &spec.keys[rng.below(spec.keys.len() as u64) as usize];
    let index = rng.below(spec.entries_per_key);
    match cmd {
        Cmd::Hget => vec![
            b"HGET".to_vec(),
            key.clone(),
            entry_name(b'f', index, spec.field_bytes),
        ],
        Cmd::Hset => vec![
            b"HSET".to_vec(),
            key.clone(),
            entry_name(b'f', index, spec.field_bytes),
            value.to_vec(),
        ],
        Cmd::Sismember => vec![
            b"SISMEMBER".to_vec(),
            key.clone(),
            entry_name(b'm', index, spec.field_bytes),
        ],
        Cmd::Sadd => vec![
            b"SADD".to_vec(),
            key.clone(),
            entry_name(b'm', index, spec.field_bytes),
        ],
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

    let start = Instant::now();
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
        stop_file: config.stop_file.clone(),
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
    let mut error_samples = Vec::new();
    for out in &outs {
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
    let mut windows = Vec::with_capacity(map.len());
    for (window, hist) in &map {
        overall.merge(hist);
        windows.push((
            *window as f64 * config.window.as_secs_f64() * 1000.0,
            WindowStats::from_hist(hist),
        ));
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
        throughput_ops_s: if elapsed_s > 0.0 {
            requests as f64 / elapsed_s
        } else {
            0.0
        },
        window_ms: config.window.as_secs_f64() * 1000.0,
        overall: WindowStats::from_hist(&overall),
        windows,
        error_samples,
    })
}

fn stop_requested(ctx: &Ctx) -> bool {
    ctx.stop_file.as_ref().is_some_and(|path| path.exists())
}

fn closed_thread(
    ctx: &Ctx,
    shared: &Mutex<BTreeMap<u64, Histogram>>,
    index: usize,
    pipeline: usize,
) -> ThreadOut {
    let mut out = ThreadOut {
        requests: 0,
        errors: 0,
        last_ns: 0,
        error_samples: Vec::new(),
    };
    let mut conn = match Conn::connect(&ctx.addr) {
        Ok(c) => c,
        Err(e) => return ThreadOut::failed(format!("connect {}: {e}", ctx.addr)),
    };
    let mut rng = Rng::new(
        ctx.seed
            .wrapping_add((index as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15)),
    );
    let value = vec![b'w'; ctx.spec.value_bytes];
    let mut current = Histogram::new();
    let mut window: Option<u64> = None;

    loop {
        if ctx.start.elapsed().as_nanos() >= ctx.end_ns || stop_requested(ctx) {
            break;
        }
        let mut batch = Vec::new();
        for _ in 0..pipeline {
            let cmd = build_command(&ctx.spec, &mut rng, &value);
            batch.extend_from_slice(&crate::resp::encode_command(
                cmd.iter().map(|a| a.as_slice()),
            ));
        }
        let sent_ns = ctx.start.elapsed().as_nanos();
        if let Err(e) = conn.send_raw(&batch) {
            record_error(&mut out, format!("write: {e}"));
            break;
        }
        let mut batch_failed = false;
        for _ in 0..pipeline {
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
            }
            if done_ns >= ctx.measure_start_ns {
                let w = ((done_ns - ctx.measure_start_ns) / ctx.window_ns) as u64;
                if window != Some(w) {
                    flush_window(shared, window, &mut current);
                    window = Some(w);
                }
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
    let mut out = ThreadOut {
        requests: 0,
        errors: 0,
        last_ns: 0,
        error_samples: Vec::new(),
    };
    let mut conn = match Conn::connect(&ctx.addr) {
        Ok(c) => c,
        Err(e) => return ThreadOut::failed(format!("connect {}: {e}", ctx.addr)),
    };
    let mut rng = Rng::new(
        ctx.seed
            .wrapping_add((index as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15)),
    );
    let value = vec![b'w'; ctx.spec.value_bytes];
    let period_ns = 1e9 / ctx.rate;
    let stride = ctx.clients as u64;
    let mut sequence = index as u64;
    let mut current = Histogram::new();
    let mut window: Option<u64> = None;
    const SPIN_WINDOW_NS: u128 = 200_000;

    loop {
        if stop_requested(ctx) {
            break;
        }
        let due_ns = (sequence as f64 * period_ns) as u128;
        loop {
            let now = ctx.start.elapsed().as_nanos();
            if now >= ctx.end_ns {
                flush_window(shared, window, &mut current);
                return out;
            }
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
        let cmd = build_command(&ctx.spec, &mut rng, &value);
        let bytes = crate::resp::encode_command(cmd.iter().map(|a| a.as_slice()));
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
        if let Some(text) = reply.error_text() {
            record_error(&mut out, text);
        }
        if due_ns >= ctx.measure_start_ns {
            let w = ((done_ns.saturating_sub(ctx.measure_start_ns)) / ctx.window_ns) as u64;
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
            r#"{"type":"hash","keys":["k"],"entries_per_key":10,"field_bytes":8,"value_bytes":4,
                "ops":[{"cmd":"HGET","weight":9},{"cmd":"HSET","weight":1}]}"#,
        )
        .unwrap();
        let mut rng = Rng::new(7);
        let mut reads = 0;
        let mut writes = 0;
        for _ in 0..10_000 {
            let cmd = build_command(&spec, &mut rng, b"wwww");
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
        let spec = Spec::parse(r#"{"type":"hash","keys":["k"]}"#).unwrap();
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
        };
        let mut bad = base.clone();
        bad.clients = 0;
        assert!(run(&bad, &spec).is_err());
        let mut bad = base;
        bad.mode = Mode::Open;
        assert!(run(&bad, &spec).is_err());
    }
}
