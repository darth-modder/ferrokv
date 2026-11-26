//! The G15 L_T load: a cursor-following `HSCAN ... MATCH z* COUNT c` loop and
//! its COUNT calibration (`cells.G15.L_T_definition`).
//!
//! `HSCAN` reads the live hash table without capturing or rehashing
//! (`HashRef::scan_page` takes `&self`), and `MATCH z*` matches no field
//! because dataset fields start with `f`. Every reply is therefore a cursor
//! plus an empty array; the next command uses the returned cursor, and a
//! returned `0` restarts the pass.
//!
//! The calibration finds the COUNT that gives the target mean latency by
//! bisection over integer COUNT values; no threshold or tolerance lives here.

use crate::records::{CODE_ERROR_REPLY, CODE_UNEXPECTED, CODE_WRONG};
use crate::resp::{Conn, Reply};
use std::time::Instant;

/// One rejected HSCAN reply: a reply-error code (see `records`) and, for a
/// RESP error reply, the server's text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HscanError {
    pub code: u8,
    pub detail: Option<String>,
}

/// Build `HSCAN <key> <cursor> MATCH z* COUNT c` as RESP arguments.
pub fn command(key: &[u8], cursor: &[u8], count: usize) -> Vec<Vec<u8>> {
    vec![
        b"HSCAN".to_vec(),
        key.to_vec(),
        cursor.to_vec(),
        b"MATCH".to_vec(),
        b"z*".to_vec(),
        b"COUNT".to_vec(),
        count.to_string().into_bytes(),
    ]
}

/// Validate an HSCAN reply and return the next cursor. The matched set must be
/// empty (`MATCH z*` cannot match a field starting with `f`).
pub fn validate(reply: &Reply) -> Result<Vec<u8>, HscanError> {
    match reply {
        Reply::Error(bytes) => Err(HscanError {
            code: CODE_ERROR_REPLY,
            detail: Some(String::from_utf8_lossy(bytes).into_owned()),
        }),
        Reply::Array(Some(items)) if items.len() == 2 => {
            let cursor = match &items[0] {
                Reply::Bulk(Some(cursor)) if !cursor.is_empty() => cursor.clone(),
                _ => {
                    return Err(HscanError {
                        code: CODE_UNEXPECTED,
                        detail: Some("HSCAN cursor is not a bulk string".to_string()),
                    });
                }
            };
            match &items[1] {
                Reply::Array(Some(matches)) if matches.is_empty() => Ok(cursor),
                Reply::Array(Some(_)) => Err(HscanError {
                    code: CODE_WRONG,
                    detail: Some("HSCAN MATCH z* returned fields".to_string()),
                }),
                _ => Err(HscanError {
                    code: CODE_UNEXPECTED,
                    detail: Some("HSCAN second reply element is not an array".to_string()),
                }),
            }
        }
        other => Err(HscanError {
            code: CODE_UNEXPECTED,
            detail: Some(format!("unexpected HSCAN reply {other:?}")),
        }),
    }
}

#[derive(Debug, Clone)]
pub struct CalibrationTrial {
    pub count: usize,
    pub mean_us: f64,
}

#[derive(Debug, Clone)]
pub struct Calibration {
    pub count: usize,
    pub mean_us: f64,
    pub target_us: f64,
    pub trials: Vec<CalibrationTrial>,
}

impl Calibration {
    pub fn to_json(&self) -> String {
        let mut out = String::new();
        out.push('{');
        out.push_str(&format!("\"count\":{},", self.count));
        out.push_str(&format!("\"mean_us\":{:.3},", self.mean_us));
        out.push_str(&format!("\"target_us\":{:.3},", self.target_us));
        out.push_str("\"trials\":[");
        for (index, trial) in self.trials.iter().enumerate() {
            if index > 0 {
                out.push(',');
            }
            out.push_str(&format!(
                "{{\"count\":{},\"mean_us\":{:.3}}}",
                trial.count, trial.mean_us
            ));
        }
        out.push_str("]}");
        out
    }
}

/// A target the COUNT search cannot reach. This is an error, never a clamp to
/// the search bound (review M5).
#[derive(Debug, Clone)]
pub struct Unreachable {
    /// `below_floor` (even COUNT=1 is slower than the target) or
    /// `above_ceiling` (even `max_count` is faster than the target).
    pub reason: &'static str,
    pub count: usize,
    pub mean_us: f64,
    pub target_us: f64,
    pub max_count: usize,
    pub trials: Vec<CalibrationTrial>,
}

impl Unreachable {
    pub fn to_json(&self) -> String {
        let mut out = String::new();
        out.push('{');
        out.push_str(&format!("\"unreachable\":\"{}\",", self.reason));
        out.push_str(&format!("\"count\":{},", self.count));
        out.push_str(&format!("\"mean_us\":{:.3},", self.mean_us));
        out.push_str(&format!("\"target_us\":{:.3},", self.target_us));
        out.push_str(&format!("\"max_count\":{},", self.max_count));
        out.push_str("\"trials\":[");
        for (index, trial) in self.trials.iter().enumerate() {
            if index > 0 {
                out.push(',');
            }
            out.push_str(&format!(
                "{{\"count\":{},\"mean_us\":{:.3}}}",
                trial.count, trial.mean_us
            ));
        }
        out.push_str("]}");
        out
    }
}

#[derive(Debug, Clone)]
pub enum CalibrationOutcome {
    Calibrated(Calibration),
    Unreachable(Unreachable),
}

fn measure(conn: &mut Conn, key: &[u8], count: usize, requests: u64) -> Result<f64, String> {
    let mut cursor = b"0".to_vec();
    let mut total_ns = 0u128;
    for _ in 0..requests {
        let args = command(key, &cursor, count);
        let started = Instant::now();
        let reply = conn
            .round_trip(&args.iter().map(|a| a.as_slice()).collect::<Vec<_>>())
            .map_err(|e| format!("HSCAN round trip: {e}"))?;
        total_ns += started.elapsed().as_nanos();
        cursor = validate(&reply).map_err(|e| {
            format!(
                "HSCAN reply: {}",
                e.detail.unwrap_or_else(|| format!("code {}", e.code))
            )
        })?;
    }
    Ok(total_ns as f64 / requests as f64 / 1_000.0)
}

/// Find the COUNT whose mean HSCAN latency is closest to `target_us` by
/// bisection between 1 and `max_count`. `requests` are measured per trial.
///
/// A target outside the reachable range is reported as [`Unreachable`], never
/// clamped to a bound (review M5).
pub fn calibrate(
    addr: &str,
    key: &[u8],
    target_us: f64,
    max_count: usize,
    requests: u64,
) -> Result<CalibrationOutcome, String> {
    if !(target_us.is_finite() && target_us > 0.0) {
        return Err("calibration target must be a positive number of microseconds".to_string());
    }
    if max_count == 0 {
        return Err("calibration max count must be >= 1".to_string());
    }
    if requests == 0 {
        return Err("calibration needs at least one request per trial".to_string());
    }

    let mut conn = Conn::connect(addr).map_err(|e| format!("connect {addr}: {e}"))?;
    let low_mean = measure(&mut conn, key, 1, requests)?;
    let mut trials = vec![CalibrationTrial {
        count: 1,
        mean_us: low_mean,
    }];
    if low_mean >= target_us {
        return Ok(CalibrationOutcome::Unreachable(Unreachable {
            reason: "below_floor",
            count: 1,
            mean_us: low_mean,
            target_us,
            max_count,
            trials,
        }));
    }
    let high_mean = measure(&mut conn, key, max_count, requests)?;
    trials.push(CalibrationTrial {
        count: max_count,
        mean_us: high_mean,
    });
    if high_mean <= target_us {
        return Ok(CalibrationOutcome::Unreachable(Unreachable {
            reason: "above_ceiling",
            count: max_count,
            mean_us: high_mean,
            target_us,
            max_count,
            trials,
        }));
    }

    let mut low = 1usize;
    let mut high = max_count;
    let mut low_mean = low_mean;
    let mut high_mean = high_mean;
    while low + 1 < high {
        let mid = low + (high - low) / 2;
        let mean = measure(&mut conn, key, mid, requests)?;
        trials.push(CalibrationTrial {
            count: mid,
            mean_us: mean,
        });
        if mean <= target_us {
            low = mid;
            low_mean = mean;
        } else {
            high = mid;
            high_mean = mean;
        }
    }
    let (count, mean_us) = if (low_mean - target_us).abs() <= (high_mean - target_us).abs() {
        (low, low_mean)
    } else {
        (high, high_mean)
    };
    Ok(CalibrationOutcome::Calibrated(Calibration {
        count,
        mean_us,
        target_us,
        trials,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufRead, BufReader, Write};
    use std::net::TcpListener;
    use std::sync::Mutex;
    use std::thread;

    // The calibration trials busy-wait to model a known per-COUNT cost; run
    // them one at a time so competing tests do not inflate the fixed overhead.
    static CALIBRATION_LOCK: Mutex<()> = Mutex::new(());

    fn spawn_hscan_server(
        base_us: u64,
        per_count_us: u64,
        cursors: u64,
    ) -> (String, thread::JoinHandle<u64>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let handle = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let read = stream.try_clone().unwrap();
            let mut reader = BufReader::new(read);
            let mut requests = 0u64;
            let mut cursor = 0u64;
            while let Ok(Some(args)) = read_command(&mut reader) {
                requests += 1;
                assert_eq!(args[0], b"HSCAN");
                assert_eq!(args[3], b"MATCH");
                assert_eq!(args[4], b"z*");
                assert_eq!(args[5], b"COUNT");
                let count: u64 = String::from_utf8_lossy(&args[6]).parse().unwrap();
                let target = std::time::Duration::from_micros(base_us + per_count_us * count);
                let started = std::time::Instant::now();
                while started.elapsed() < target {
                    std::hint::spin_loop();
                }
                cursor = (cursor + 1) % cursors;
                let next = if cursor == 0 {
                    b"0".to_vec()
                } else {
                    cursor.to_string().into_bytes()
                };
                let reply = format!(
                    "*2\r\n${}\r\n{}\r\n*0\r\n",
                    next.len(),
                    String::from_utf8_lossy(&next)
                );
                if stream.write_all(reply.as_bytes()).is_err() {
                    break;
                }
            }
            requests
        });
        (addr, handle)
    }

    fn read_command<R: BufRead>(r: &mut R) -> std::io::Result<Option<Vec<Vec<u8>>>> {
        let mut line = Vec::new();
        if r.read_until(b'\n', &mut line)? == 0 {
            return Ok(None);
        }
        let text = String::from_utf8_lossy(&line);
        let count: usize = text
            .trim_end()
            .strip_prefix('*')
            .and_then(|n| n.parse().ok())
            .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidData, "not an array"))?;
        let mut args = Vec::with_capacity(count);
        for _ in 0..count {
            let mut header = Vec::new();
            r.read_until(b'\n', &mut header)?;
            let len: usize = String::from_utf8_lossy(&header)
                .trim_end()
                .strip_prefix('$')
                .and_then(|n| n.parse().ok())
                .ok_or_else(|| {
                    std::io::Error::new(std::io::ErrorKind::InvalidData, "not a bulk")
                })?;
            let mut buf = vec![0u8; len + 2];
            r.read_exact(&mut buf)?;
            buf.truncate(len);
            args.push(buf);
        }
        Ok(Some(args))
    }

    #[test]
    fn parses_cursor_and_requires_empty_matches() {
        let good = Reply::Array(Some(vec![
            Reply::Bulk(Some(b"17".to_vec())),
            Reply::Array(Some(vec![])),
        ]));
        assert_eq!(validate(&good).unwrap(), b"17".to_vec());
        let error = Reply::Error(b"WRONGTYPE bad".to_vec());
        assert_eq!(validate(&error).unwrap_err().code, CODE_ERROR_REPLY);
        let non_empty = Reply::Array(Some(vec![
            Reply::Bulk(Some(b"0".to_vec())),
            Reply::Array(Some(vec![Reply::Bulk(Some(b"f0".to_vec()))])),
        ]));
        assert_eq!(validate(&non_empty).unwrap_err().code, CODE_WRONG);
    }

    #[test]
    fn calibration_converges_on_a_known_per_count_cost() {
        let _guard = CALIBRATION_LOCK.lock().unwrap();
        // mean ~= 100 us * c plus a fixed round-trip overhead; target 10 ms
        // -> c ~= 100.
        let (addr, server) = spawn_hscan_server(0, 100, 5);
        let calibration = calibrate(&addr, b"k", 10_000.0, 200, 2).unwrap();
        drop(server);
        let CalibrationOutcome::Calibrated(calibration) = calibration else {
            panic!("expected a calibrated COUNT, got {calibration:?}");
        };
        assert!((90..=100).contains(&calibration.count), "{calibration:?}");
        assert!(
            (calibration.mean_us - 10_000.0).abs() <= 1_500.0,
            "{calibration:?}"
        );
    }

    #[test]
    fn calibration_targets_outside_the_range_are_unreachable() {
        let _guard = CALIBRATION_LOCK.lock().unwrap();
        let (addr, server) = spawn_hscan_server(100, 10, 5);
        let below = calibrate(&addr, b"k", 1.0, 50, 1).unwrap();
        drop(server);
        match below {
            CalibrationOutcome::Unreachable(result) => {
                assert_eq!(result.reason, "below_floor");
                assert_eq!(result.count, 1);
            }
            other => panic!("a below-floor target must be unreachable, got {other:?}"),
        }
        let (addr, server) = spawn_hscan_server(100, 10, 5);
        let above = calibrate(&addr, b"k", 1_000_000.0, 50, 1).unwrap();
        drop(server);
        match above {
            CalibrationOutcome::Unreachable(result) => {
                assert_eq!(result.reason, "above_ceiling");
                assert_eq!(result.count, 50);
                assert!(
                    result
                        .to_json()
                        .contains("\"unreachable\":\"above_ceiling\"")
                );
            }
            other => panic!("an above-ceiling target must be unreachable, got {other:?}"),
        }
    }

    #[test]
    fn hscan_command_has_the_gate_shape() {
        let args = command(b"adr10:hash:one", b"42", 7);
        assert_eq!(args[0], b"HSCAN");
        assert_eq!(args[1], b"adr10:hash:one");
        assert_eq!(args[2], b"42");
        assert_eq!(args[3], b"MATCH");
        assert_eq!(args[4], b"z*");
        assert_eq!(args[5], b"COUNT");
        assert_eq!(args[6], b"7");
    }
}
