//! `loadgen` command line front end.

use loadgen::{
    CalibrationOutcome, Mode, RunConfig, Spec, calibrate_hscan, check_attach, classify_file, run,
    wire,
};
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

const USAGE: &str = "\
usage: loadgen --spec FILE [options]
       loadgen --manifest FILE [options]
       loadgen --spec FILE --addr HOST:PORT --check-attach
       loadgen aggregate --records FILE --segments FILE --anchor-mono-ns N
                         --mode closed|open [--over-threshold-us US] [--out FILE]
       loadgen --addr HOST:PORT --hscan-calibrate-us TARGET
               --hscan-max-count N --hscan-calibrate-requests K --hscan-key KEY
               [--out FILE]
       loadgen --addr HOST:PORT --mode r8w-bgsave-op --r8w-key KEY
               --r8w-rep N --r8w-field-mib MIB [--seed N] [--out FILE]
       loadgen --addr HOST:PORT --r8w prep|op --r8w-key KEY --r8w-rep N
               --r8w-field-mib MIB [--seed N] [--out FILE]

  --spec FILE          workload spec (JSON)
  --manifest FILE      dataset manifest; runs its loadgen_spec and verifies
                       the manifest test vectors before the first request
  --addr HOST:PORT     server address (default 127.0.0.1:6379)
  --mode closed|open|hscan|r8w-bgsave-op
                       closed loop, fixed-rate open loop, the G15 L_T HSCAN
                       loop, or one BGSAVE followed immediately by the R8w op
  --clients N          connections (required; HSCAN requires 1)
  --pipeline N         commands per batch, closed loop only (required)
  --rate R             aggregate requests/second, open loop; alternatively the
                       start file's {\"rate\": R} supplies it
  --duration SEC       safety cap in seconds (required; the stop file is the
                       normal stop)
  --warmup SEC         warmup seconds (required)
  --seed N             RNG seed (required for a run)
  --window-ms MS       histogram window (required)
  --late-threshold-us US  send-lag above which a request is late (required)
  --require-no-errors  exit 3 when any request errored
  --start-file FILE    wait for FILE, then connect and warm up; an optional
                       JSON {\"rate\": R} supplies the open-loop rate
  --stop-file FILE     stop issuing requests when FILE appears
  --segments-file FILE driver-written {segments, first_write_after_ns,
                       expected_missing} file, read at the stop
  --exit-file FILE     hold the process until FILE appears (after output)
  --records FILE       per-request 16-byte record log (streamed)
  --out FILE           write the JSON output here instead of stdout; also
                       writes FILE.measure_start.json when warm-up ends
  --over-threshold-us US  over-threshold count (if the segments file omits it)
  --hscan-count C      HSCAN COUNT for --mode hscan
  --hscan-key KEY      HSCAN key (default: the spec's first key)
  --hscan-calibrate-us TARGET  calibrate the HSCAN COUNT to TARGET mean us
  --hscan-max-count N  calibration search upper bound (required with target)
  --hscan-calibrate-requests K  requests per calibration trial (required)
  --new-keys-pct PCT   L8: percent of ops on never-used keys (0 needs no prefix)
  --new-key-prefix P   L8: new key prefix, e.g. adr10:l8:
  --rep N              L8 / R8w rep number
  --r8w prep|op        run the R8w 2x8 MiB HSET payload stage
  --r8w-key KEY        R8w key
  --r8w-rep N          R8w rep number
  --r8w-field-mib MIB  R8w field size in MiB (the gate uses 8)
  --check-attach       run one dry BGSAVE and report
                       snapshot_last_clones_attached vs the key count K
  --attach-timeout SEC attach poll timeout (default 60)

 Exit codes: 0 = ran, 2 = bad usage, 1 = no requests or request errors
 (or, with --check-attach, a confirmed attach count mismatch), 3 = request
 errors with --require-no-errors. An unreachable calibration target is an error
 with a machine-readable \"unreachable\" JSON result.
";

fn parse_f64(text: &str, name: &str) -> Result<f64, String> {
    text.parse::<f64>()
        .map_err(|_| format!("{name} must be a number, got {text:?}"))
}

fn parse_u64(text: &str, name: &str) -> Result<u64, String> {
    text.parse::<u64>()
        .map_err(|_| format!("{name} must be an integer, got {text:?}"))
}

/// Read a spec from `--spec FILE` or the `loadgen_spec` object of `--manifest`.
fn load_spec(spec_path: Option<&PathBuf>, manifest_path: Option<&PathBuf>) -> Result<Spec, String> {
    match (spec_path, manifest_path) {
        (Some(path), _) => {
            let text = std::fs::read_to_string(path)
                .map_err(|e| format!("read {}: {e}", path.display()))?;
            Spec::parse(&text)
        }
        (None, Some(path)) => {
            let text = std::fs::read_to_string(path)
                .map_err(|e| format!("read {}: {e}", path.display()))?;
            let doc = loadgen::json::parse(&text)?;
            let inner = doc
                .get("loadgen_spec")
                .ok_or_else(|| format!("{} has no loadgen_spec object", path.display()))?;
            // The generator writes the manifest's test_vectors into the
            // loadgen_spec too, so `--manifest` verifies the same vectors the
            // manifest carries.
            Spec::from_json(inner)
        }
        (None, None) => Err(format!("--spec or --manifest is required\n{USAGE}")),
    }
}

fn write_json(out_path: Option<&PathBuf>, json: &str) -> Result<(), String> {
    match out_path {
        Some(path) => loadgen::write_atomic(path, json.as_bytes()),
        None => {
            println!("{json}");
            Ok(())
        }
    }
}

fn run_aggregate(args: &[String]) -> Result<u8, String> {
    let mut records: Option<PathBuf> = None;
    let mut segments: Option<PathBuf> = None;
    let mut anchor: Option<u64> = None;
    let mut mode = None;
    let mut over_threshold = None;
    let mut out_path = None;
    let mut i = 0;
    while i < args.len() {
        let arg = &args[i];
        let (name, inline) = match arg.split_once('=') {
            Some((n, v)) => (n, Some(v.to_string())),
            None => (arg.as_str(), None),
        };
        let value = |i: &mut usize| -> Result<String, String> {
            if let Some(v) = &inline {
                return Ok(v.clone());
            }
            *i += 1;
            args.get(*i)
                .cloned()
                .ok_or_else(|| format!("{name} needs a value"))
        };
        match name {
            "--records" => records = Some(PathBuf::from(value(&mut i)?)),
            "--segments" => segments = Some(PathBuf::from(value(&mut i)?)),
            "--anchor-mono-ns" => anchor = Some(parse_u64(&value(&mut i)?, name)?),
            "--mode" => {
                mode = Some(match value(&mut i)?.as_str() {
                    "closed" => Mode::Closed,
                    "open" => Mode::Open,
                    other => return Err(format!("--mode must be closed or open, got {other:?}")),
                })
            }
            "--over-threshold-us" => {
                let us = parse_f64(&value(&mut i)?, name)?;
                over_threshold = Some(Duration::from_secs_f64(us / 1_000_000.0));
            }
            "--out" => out_path = Some(PathBuf::from(value(&mut i)?)),
            other => return Err(format!("aggregate: unknown option {other:?}\n{USAGE}")),
        }
        i += 1;
    }
    let records = records.ok_or_else(|| "aggregate: --records is required".to_string())?;
    let segments = segments.ok_or_else(|| "aggregate: --segments is required".to_string())?;
    let anchor = anchor.ok_or_else(|| "aggregate: --anchor-mono-ns is required".to_string())?;
    let mode = mode.ok_or_else(|| "aggregate: --mode is required".to_string())?;
    let mut segments = loadgen::SegmentsFile::read(&segments)?;
    if let (Some(threshold), None) = (over_threshold, segments.over_threshold_ns) {
        segments.over_threshold_ns = Some(threshold.as_nanos().min(u64::MAX as u128) as u64);
    }
    let aggregate = classify_file(&records, &segments, anchor, mode.is_closed_loop())?;
    write_json(out_path.as_ref(), &aggregate.to_json())?;
    Ok(0)
}

#[allow(clippy::too_many_lines)]
fn parse_args(args: &[String]) -> Result<Option<u8>, String> {
    let mut config = RunConfig {
        addr: "127.0.0.1:6379".to_string(),
        mode: Mode::Closed,
        clients: 50,
        pipeline: 1,
        rate: 0.0,
        duration: Duration::from_secs(10),
        warmup: Duration::from_secs(1),
        seed: 1,
        window: Duration::from_millis(100),
        start_file: None,
        stop_file: None,
        segments_file: None,
        exit_file: None,
        records_file: None,
        out_file: None,
        late_threshold: Duration::ZERO,
        over_threshold: None,
        hscan_count: None,
        hscan_key: None,
        new_keys_pct: None,
        new_key_prefix: None,
        rep: 0,
    };
    let mut clients: Option<usize> = None;
    let mut pipeline: Option<usize> = None;
    let mut warmup: Option<Duration> = None;
    let mut duration: Option<Duration> = None;
    let mut seed: Option<u64> = None;
    let mut window: Option<Duration> = None;
    let mut late_threshold: Option<Duration> = None;
    let mut r8w_bgsave_op = false;
    let mut require_no_errors = false;
    let mut spec_path: Option<PathBuf> = None;
    let mut manifest_path: Option<PathBuf> = None;
    let mut out_path: Option<PathBuf> = None;
    let mut check_attach_mode = false;
    let mut attach_timeout = Duration::from_secs(60);
    let mut r8w_phase: Option<String> = None;
    let mut r8w_key: Option<Vec<u8>> = None;
    let mut r8w_rep: Option<u64> = None;
    let mut r8w_field_mib: Option<usize> = None;
    let mut calibrate_us: Option<f64> = None;
    let mut hscan_max_count: Option<usize> = None;
    let mut hscan_calibrate_requests: Option<u64> = None;
    let mut i = 0;
    while i < args.len() {
        let arg = &args[i];
        let (name, inline) = match arg.split_once('=') {
            Some((n, v)) => (n, Some(v.to_string())),
            None => (arg.as_str(), None),
        };
        let value = |i: &mut usize| -> Result<String, String> {
            if let Some(v) = &inline {
                return Ok(v.clone());
            }
            *i += 1;
            args.get(*i)
                .cloned()
                .ok_or_else(|| format!("{name} needs a value"))
        };
        match name {
            "--spec" => spec_path = Some(PathBuf::from(value(&mut i)?)),
            "--manifest" => manifest_path = Some(PathBuf::from(value(&mut i)?)),
            "--addr" => config.addr = value(&mut i)?,
            "--mode" => {
                config.mode = match value(&mut i)?.as_str() {
                    "closed" => Mode::Closed,
                    "open" => Mode::Open,
                    "hscan" => Mode::Hscan,
                    "r8w-bgsave-op" => {
                        r8w_bgsave_op = true;
                        Mode::Closed
                    }
                    other => {
                        return Err(format!(
                            "--mode must be closed, open, hscan or r8w-bgsave-op, got {other:?}"
                        ));
                    }
                }
            }
            "--clients" => clients = Some(parse_u64(&value(&mut i)?, "--clients")? as usize),
            "--pipeline" => {
                let n = parse_u64(&value(&mut i)?, "--pipeline")? as usize;
                pipeline = Some(n);
                config.pipeline = n;
            }
            "--rate" => config.rate = parse_f64(&value(&mut i)?, "--rate")?,
            "--duration" => {
                let value = Duration::from_secs_f64(parse_f64(&value(&mut i)?, "--duration")?);
                duration = Some(value);
                config.duration = value;
            }
            "--warmup" => {
                let value = Duration::from_secs_f64(parse_f64(&value(&mut i)?, "--warmup")?);
                warmup = Some(value);
                config.warmup = value;
            }
            "--seed" => {
                let value = parse_u64(&value(&mut i)?, "--seed")?;
                seed = Some(value);
                config.seed = value;
            }
            "--window-ms" => {
                let ms = parse_f64(&value(&mut i)?, "--window-ms")?;
                if !ms.is_finite() || ms <= 0.0 {
                    return Err("--window-ms must be > 0".to_string());
                }
                window = Some(Duration::from_secs_f64(ms / 1000.0));
            }
            "--late-threshold-us" => {
                let us = parse_f64(&value(&mut i)?, "--late-threshold-us")?;
                if !us.is_finite() || us < 0.0 {
                    return Err("--late-threshold-us must be >= 0".to_string());
                }
                late_threshold = Some(Duration::from_secs_f64(us / 1_000_000.0));
            }
            "--require-no-errors" => require_no_errors = true,
            "--start-file" => config.start_file = Some(PathBuf::from(value(&mut i)?)),
            "--stop-file" => config.stop_file = Some(PathBuf::from(value(&mut i)?)),
            "--segments-file" => config.segments_file = Some(PathBuf::from(value(&mut i)?)),
            "--exit-file" => config.exit_file = Some(PathBuf::from(value(&mut i)?)),
            "--records" => config.records_file = Some(PathBuf::from(value(&mut i)?)),
            "--over-threshold-us" => {
                let us = parse_f64(&value(&mut i)?, "--over-threshold-us")?;
                if !us.is_finite() || us < 0.0 {
                    return Err("--over-threshold-us must be >= 0".to_string());
                }
                config.over_threshold = Some(Duration::from_secs_f64(us / 1_000_000.0));
            }
            "--hscan-count" => {
                let count = parse_u64(&value(&mut i)?, "--hscan-count")? as usize;
                if count == 0 {
                    return Err("--hscan-count must be > 0".to_string());
                }
                config.hscan_count = Some(count);
            }
            "--hscan-key" => config.hscan_key = Some(value(&mut i)?.into_bytes()),
            "--hscan-calibrate-us" => {
                calibrate_us = Some(parse_f64(&value(&mut i)?, "--hscan-calibrate-us")?)
            }
            "--hscan-max-count" => {
                hscan_max_count = Some(parse_u64(&value(&mut i)?, "--hscan-max-count")? as usize)
            }
            "--hscan-calibrate-requests" => {
                hscan_calibrate_requests =
                    Some(parse_u64(&value(&mut i)?, "--hscan-calibrate-requests")?)
            }
            "--new-keys-pct" => {
                config.new_keys_pct = Some(parse_f64(&value(&mut i)?, "--new-keys-pct")?)
            }
            "--new-key-prefix" => config.new_key_prefix = Some(value(&mut i)?),
            "--rep" => config.rep = parse_u64(&value(&mut i)?, "--rep")?,
            "--r8w" => r8w_phase = Some(value(&mut i)?),
            "--r8w-key" => r8w_key = Some(value(&mut i)?.into_bytes()),
            "--r8w-rep" => r8w_rep = Some(parse_u64(&value(&mut i)?, "--r8w-rep")?),
            "--r8w-field-mib" => {
                r8w_field_mib = Some(parse_u64(&value(&mut i)?, "--r8w-field-mib")? as usize)
            }
            "--out" => out_path = Some(PathBuf::from(value(&mut i)?)),
            "--check-attach" => check_attach_mode = true,
            "--attach-timeout" => {
                let seconds = parse_f64(&value(&mut i)?, "--attach-timeout")?;
                if !seconds.is_finite() || seconds <= 0.0 {
                    return Err("--attach-timeout must be > 0".to_string());
                }
                attach_timeout = Duration::from_secs_f64(seconds);
            }
            "--help" | "-h" => {
                print!("{USAGE}");
                std::process::exit(0);
            }
            other => return Err(format!("unknown option {other:?}\n{USAGE}")),
        }
        i += 1;
    }

    // The R8w over-the-wire op: one connection issues BGSAVE, reads the reply,
    // then immediately issues the op and times it (review H3).
    if r8w_bgsave_op {
        let key =
            r8w_key.ok_or_else(|| "--r8w-key is required with --mode r8w-bgsave-op".to_string())?;
        let rep =
            r8w_rep.ok_or_else(|| "--r8w-rep is required with --mode r8w-bgsave-op".to_string())?;
        let field_mib = r8w_field_mib
            .ok_or_else(|| "--r8w-field-mib is required with --mode r8w-bgsave-op".to_string())?;
        let report =
            wire::execute_bgsave_op(&config.addr, &key, config.seed, rep, field_mib * wire::MIB)?;
        write_json(out_path.as_ref(), &report.to_json())?;
        return Ok(Some(0));
    }

    // The R8w prep/op stage does not need a workload spec.
    if let Some(phase) = r8w_phase {
        let overwrite = match phase.as_str() {
            "prep" => false,
            "op" => true,
            other => return Err(format!("--r8w must be prep or op, got {other:?}")),
        };
        let key = r8w_key.ok_or_else(|| "--r8w-key is required with --r8w".to_string())?;
        let rep = r8w_rep.ok_or_else(|| "--r8w-rep is required with --r8w".to_string())?;
        let field_mib =
            r8w_field_mib.ok_or_else(|| "--r8w-field-mib is required with --r8w".to_string())?;
        let report = wire::execute(
            &config.addr,
            &key,
            config.seed,
            rep,
            field_mib * wire::MIB,
            overwrite,
        )?;
        write_json(out_path.as_ref(), &report.to_json())?;
        return Ok(Some(0));
    }

    // HSCAN calibration is also independent of a workload run; the key is
    // either explicit or the spec's first key.
    if let Some(target_us) = calibrate_us {
        let key = match &config.hscan_key {
            Some(key) => key.clone(),
            None => {
                let spec = load_spec(spec_path.as_ref(), manifest_path.as_ref())?;
                spec.keys
                    .first()
                    .cloned()
                    .ok_or_else(|| "--hscan-key is required (the spec has no keys)".to_string())?
            }
        };
        let max_count =
            hscan_max_count.ok_or_else(|| "--hscan-max-count is required".to_string())?;
        let requests = hscan_calibrate_requests
            .ok_or_else(|| "--hscan-calibrate-requests is required".to_string())?;
        let calibration = calibrate_hscan(&config.addr, &key, target_us, max_count, requests)?;
        match calibration {
            CalibrationOutcome::Calibrated(calibration) => {
                write_json(out_path.as_ref(), &calibration.to_json())?;
                return Ok(Some(0));
            }
            CalibrationOutcome::Unreachable(result) => {
                write_json(out_path.as_ref(), &result.to_json())?;
                return Ok(Some(1));
            }
        }
    }

    if check_attach_mode {
        let spec = load_spec(spec_path.as_ref(), manifest_path.as_ref())?;
        // Refuse to run on a test-vector mismatch before any request or BGSAVE.
        spec.verify_test_vectors()?;
        let report = check_attach(&config.addr, spec.keys.len(), attach_timeout)?;
        let json = report.to_json();
        write_json(out_path.as_ref(), &json)?;
        // Unknown (counter absent) is not a pass: the attach acceptance must
        // be confirmed, so rc is non-zero until the engine reports it.
        match report.matched() {
            Some(true) => return Ok(Some(0)),
            _ => return Ok(Some(1)),
        }
    }

    // Gate-facing runs have no code defaults: every parameter is required
    // (review M6).
    match (
        clients,
        pipeline,
        warmup,
        duration,
        seed,
        window,
        late_threshold,
    ) {
        (Some(c), Some(p), Some(warm), Some(dur), Some(seed), Some(w), Some(t)) => {
            config.clients = c;
            config.pipeline = p;
            config.warmup = warm;
            config.duration = dur;
            config.seed = seed;
            config.window = w;
            config.late_threshold = t;
        }
        _ => {
            return Err(
                "--clients, --pipeline, --warmup, --duration, --seed, --window-ms and --late-threshold-us are required for a run"
                    .to_string(),
            );
        }
    }

    let spec = load_spec(spec_path.as_ref(), manifest_path.as_ref())?;
    spec.verify_test_vectors()?;

    config.out_file = out_path.clone();
    let summary = run(&config, &spec)?;
    let json = summary.to_json();
    write_json(out_path.as_ref(), &json)?;
    if let Some(exit_file) = &config.exit_file {
        loadgen::run::wait_for_exit(exit_file);
    }
    if summary.requests == 0 || summary.errors > 0 {
        eprintln!(
            "loadgen: requests={} errors={} (reply={}, transport={})",
            summary.requests, summary.errors, summary.reply_errors, summary.transport_errors
        );
        if require_no_errors && summary.errors > 0 {
            return Ok(Some(3));
        }
        return Ok(Some(1));
    }
    Ok(None)
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let result = if args.first().map(String::as_str) == Some("aggregate") {
        run_aggregate(&args[1..])
    } else {
        parse_args(&args).map(|code| code.unwrap_or(0))
    };
    match result {
        Ok(code) => ExitCode::from(code),
        Err(message) => {
            eprintln!("loadgen: {message}");
            ExitCode::from(2)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn argv() -> Vec<String> {
        [
            "--spec",
            "does-not-exist.json",
            "--clients",
            "1",
            "--pipeline",
            "1",
            "--warmup",
            "0",
            "--duration",
            "1",
            "--seed",
            "1",
            "--window-ms",
            "10",
            "--late-threshold-us",
            "1",
        ]
        .into_iter()
        .map(str::to_string)
        .collect()
    }

    #[test]
    fn a_run_has_no_parameter_defaults() {
        // Every gate-facing parameter is required (review M6): removing any
        // one is a usage error, not a silent default.
        for flag in [
            "--clients",
            "--pipeline",
            "--warmup",
            "--duration",
            "--seed",
            "--window-ms",
            "--late-threshold-us",
        ] {
            let args = argv();
            let position = args.iter().position(|arg| arg == flag).expect("flag");
            let mut without = args.clone();
            without.drain(position..=position + 1);
            let error = parse_args(&without).expect_err("missing required parameter");
            assert!(
                error.contains("are required for a run"),
                "removing {flag} did not report a required parameter: {error}"
            );
        }
    }
}
