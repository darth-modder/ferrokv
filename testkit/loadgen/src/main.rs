//! `loadgen` command line front end.

use loadgen::{Mode, RunConfig, Spec, check_attach, run};
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

const USAGE: &str = "\
usage: loadgen --spec FILE [options]
       loadgen --manifest FILE [options]
       loadgen --spec FILE --addr HOST:PORT --check-attach

  --spec FILE          workload spec (JSON)
  --manifest FILE      dataset manifest; runs its loadgen_spec and verifies
                       the manifest test vectors before the first request
  --addr HOST:PORT     server address (default 127.0.0.1:6379)
  --mode closed|open   closed loop (default) or fixed-rate open loop
  --clients N          connections (required; the gate's C is in the spec)
  --pipeline N         commands per batch, closed loop only (default 1)
  --rate R             aggregate requests/second, open loop only
  --duration SEC       measurement seconds (default 10)
  --warmup SEC         warmup seconds (default 1)
  --seed N             RNG seed (default 1)
  --window-ms MS       histogram window (required; the gate's window is in
                       the spec)
  --late-threshold-us US  send-lag above which a request is late (required)
  --require-no-errors  exit 3 when any request errored
  --stop-file FILE     stop when FILE appears
  --out FILE           write the JSON summary here instead of stdout
  --check-attach       run one dry BGSAVE and report
                       snapshot_last_clones_attached vs the key count K
  --attach-timeout SEC attach poll timeout (default 60)

 Exit codes: 0 = ran, 2 = bad usage, 1 = no requests or request errors
 (or, with --check-attach, a confirmed attach count mismatch), 3 = request
 errors with --require-no-errors.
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
        stop_file: None,
        late_threshold: Duration::ZERO,
    };
    let mut clients: Option<usize> = None;
    let mut window: Option<Duration> = None;
    let mut late_threshold: Option<Duration> = None;
    let mut require_no_errors = false;
    let mut spec_path: Option<PathBuf> = None;
    let mut manifest_path: Option<PathBuf> = None;
    let mut out_path: Option<PathBuf> = None;
    let mut check_attach_mode = false;
    let mut attach_timeout = Duration::from_secs(60);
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
                    other => return Err(format!("--mode must be closed or open, got {other:?}")),
                }
            }
            "--clients" => clients = Some(parse_u64(&value(&mut i)?, "--clients")? as usize),
            "--pipeline" => config.pipeline = parse_u64(&value(&mut i)?, "--pipeline")? as usize,
            "--rate" => config.rate = parse_f64(&value(&mut i)?, "--rate")?,
            "--duration" => {
                config.duration = Duration::from_secs_f64(parse_f64(&value(&mut i)?, "--duration")?)
            }
            "--warmup" => {
                config.warmup = Duration::from_secs_f64(parse_f64(&value(&mut i)?, "--warmup")?)
            }
            "--seed" => config.seed = parse_u64(&value(&mut i)?, "--seed")?,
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
            "--stop-file" => config.stop_file = Some(PathBuf::from(value(&mut i)?)),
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
    let spec = load_spec(spec_path.as_ref(), manifest_path.as_ref())?;
    // Refuse to run on a test-vector mismatch before any request or BGSAVE.
    spec.verify_test_vectors()?;

    if check_attach_mode {
        let report = check_attach(&config.addr, spec.keys.len(), attach_timeout)?;
        let json = report.to_json();
        match out_path {
            Some(path) => {
                std::fs::write(&path, &json)
                    .map_err(|e| format!("write {}: {e}", path.display()))?;
            }
            None => println!("{json}"),
        }
        // Unknown (counter absent) is not a pass: the attach acceptance must
        // be confirmed, so rc is non-zero until the engine reports it.
        match report.matched() {
            Some(true) => return Ok(Some(0)),
            _ => return Ok(Some(1)),
        }
    }

    match (clients, window, late_threshold) {
        (Some(c), Some(w), Some(t)) => {
            config.clients = c;
            config.window = w;
            config.late_threshold = t;
        }
        _ => {
            return Err(
                "--clients, --window-ms and --late-threshold-us are required for a run".to_string(),
            );
        }
    }

    let summary = run(&config, &spec)?;
    let json = summary.to_json();
    match out_path {
        Some(path) => {
            std::fs::write(&path, &json).map_err(|e| format!("write {}: {e}", path.display()))?;
        }
        None => println!("{json}"),
    }
    if summary.requests == 0 || summary.errors > 0 {
        eprintln!(
            "loadgen: requests={} errors={}",
            summary.requests, summary.errors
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
    match parse_args(&args) {
        Ok(code) => ExitCode::from(code.unwrap_or(0)),
        Err(message) => {
            eprintln!("loadgen: {message}");
            ExitCode::from(2)
        }
    }
}
