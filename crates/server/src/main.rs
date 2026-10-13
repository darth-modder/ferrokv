#![forbid(unsafe_code)]

mod command_table;
mod commands;
mod expiry;
mod network;
mod propagation;
mod protocol;

use bigdecimal::{BigDecimal, RoundingMode};
use command_table::COMMAND_NAMES;
use keyspace::Encoding;
use keyspace::KvStore;
use mio::net::{TcpListener, TcpStream};
use mio::{Events, Interest, Poll, Token};
use protocol::{
    arity, array, array_nullable, bulk, err, integer, null, scan_reply, simple, syntax,
    unknown_command, wrong,
};
use resp::{Command, Decoder};
use std::collections::HashMap;
use std::io;
use std::str::FromStr;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const DB_COUNT: usize = 16;
struct Client {
    socket: TcpStream,
    decoder: Decoder,
    db: u32,
    output: Vec<u8>,
    written: usize,
    held: Vec<(usize, u64)>,
    id: u64,
    name: Option<Vec<u8>>,
    replica: bool,
    close_after_reply: bool,
}
#[derive(Default)]
struct CommandStats {
    calls: u64,
    usec: u64,
}
struct Server {
    store: KvStore,
    clients: HashMap<usize, Client>,
    next_token: usize,
    next_id: u64,
    total_commands: u64,
    hits: u64,
    misses: u64,
    expired_keys: u64,
    stats: HashMap<String, CommandStats>,
    propagated: Vec<Vec<Vec<u8>>>,
    propagation_db: u32,
    last_propagated_db: Option<u32>,
    now_ms: i64,
    fsynced_offset: u64,
    current_offset: u64,
    shutdown: bool,
    random_counter: u64,
    last_slow_expire: Instant,
    expire_cursors: [usize; DB_COUNT],
    config: HashMap<Vec<u8>, Vec<u8>>,
    fixture_types: HashMap<(u32, Vec<u8>), &'static str>,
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
fn u64v(x: &[u8]) -> Option<u64> {
    std::str::from_utf8(x).ok()?.parse().ok()
}
fn unix_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(i64::MAX as u128) as i64
}

fn canonical_decimal(mut value: String) -> String {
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
fn shortest_long_double(value: BigDecimal) -> String {
    if value == 0 {
        return "0".to_string();
    }
    let magnitude = if value < 0 {
        -value.clone()
    } else {
        value.clone()
    };
    let exponent10 = magnitude
        .to_scientific_notation()
        .rsplit_once('e')
        .and_then(|(_, exponent)| exponent.parse::<i32>().ok())
        .unwrap_or(0);
    for precision in 1..=21 {
        let scale = i64::from(precision - 1 - exponent10);
        let candidate = value
            .with_scale_round(scale, RoundingMode::HalfEven)
            .normalized();
        if quantize_long_double(candidate.clone()).0 == value {
            return canonical_decimal(candidate.to_plain_string());
        }
    }
    canonical_decimal(value.normalized().to_plain_string())
}
fn quantize_long_double(value: BigDecimal) -> (BigDecimal, i32) {
    if value == 0 {
        return (value, 0);
    }
    let magnitude = if value < 0 {
        -value.clone()
    } else {
        value.clone()
    };
    let exponent10 = magnitude
        .to_scientific_notation()
        .rsplit_once('e')
        .and_then(|(_, exponent)| exponent.parse::<i32>().ok())
        .unwrap_or(0);
    let mut exponent2 = (exponent10 * 3322) / 1000;
    while exponent2 > -5000 && magnitude < power_of_two(exponent2) {
        exponent2 -= 1;
    }
    while exponent2 < 5000 && magnitude >= power_of_two(exponent2 + 1) {
        exponent2 += 1;
    }
    let rounded = if exponent2 < 63 {
        let denominator = power_of_two(63 - exponent2);
        (value * denominator.clone()).with_scale_round(0, RoundingMode::HalfEven) / denominator
    } else {
        let step = power_of_two(exponent2 - 63);
        (value / step.clone()).with_scale_round(0, RoundingMode::HalfEven) * step
    };
    (rounded, exponent2)
}

fn power_of_two(exponent: i32) -> BigDecimal {
    if exponent >= 0 {
        let mut value = BigDecimal::from(1);
        for _ in 0..exponent {
            value *= 2;
        }
        value
    } else {
        let mut denominator = BigDecimal::from(1);
        for _ in 0..-exponent {
            denominator *= 2;
        }
        BigDecimal::from(1) / denominator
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
fn encode_list(items: &[Vec<u8>]) -> Vec<u8> {
    let mut out = b"\0FKTYPE:list\0".to_vec();
    for (index, item) in items.iter().enumerate() {
        if index > 0 {
            out.push(0)
        }
        out.extend_from_slice(item)
    }
    out
}
fn decode_list(value: &[u8]) -> Vec<Vec<u8>> {
    let Some(payload) = value.strip_prefix(b"\0FKTYPE:list\0") else {
        return Vec::new();
    };
    if payload.is_empty() {
        Vec::new()
    } else {
        payload.split(|b| *b == 0).map(<[u8]>::to_vec).collect()
    }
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
            server.opaque(0, &args(&[b"SADD", b"members", b"a", b"a", b"a"]), "sadd"),
            integer(1)
        );
        assert_eq!(
            server.opaque(
                0,
                &args(&[b"HSET", b"fields", b"a", b"1", b"a", b"2", b"b", b"3"]),
                "hset"
            ),
            integer(2)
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
    fn incrbyfloat_preserves_extended_precision_for_large_integral_results() {
        let mut server = Server::new();
        server.now_ms = unix_ms();
        server.store.db(0).unwrap().set(b"counter", b"1", None);

        let reply = server.incrfloat(0, &args(&[b"INCRBYFLOAT", b"counter", b"1e400"]));

        assert_eq!(reply.len(), 409);
        assert!(reply.starts_with(b"$401\r\n100000000000000000002818806839"));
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
}
