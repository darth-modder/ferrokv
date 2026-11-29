//! R8w over-the-wire payloads (`cells.G2b.over_the_wire`).
//!
//! The rig adds two 8 MiB fields after load verification and, immediately
//! after the BGSAVE reply, overwrites both with one `HSET` on the probe
//! connection. `Hb(tag, k) = sha256(f"{seed}:{tag}:{k}").digest()` is 32 raw
//! bytes, so each payload is exactly `field_mib * 1 MiB`; binary digests are
//! incompressible, unlike hex text.
//!
//! `prep` asserts `HSTRLEN` for both fields (v7). The `r8w-bgsave-op` mode
//! sends `BGSAVE` and the op on ONE connection, so the op really is issued on
//! the probe connection immediately after the BGSAVE reply (review H3).

use crate::anchor::Anchor;
use crate::resp::{Conn, Reply};
use crate::sha256;
use std::time::Instant;

pub const MIB: usize = 1024 * 1024;

/// `concat(Hb(tag, k) for k = 0, 1, ...)`, truncated to exactly `nbytes`.
pub fn payload(seed: u64, tag: &str, nbytes: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(nbytes);
    let mut k = 0u64;
    while out.len() < nbytes {
        let text = format!("{seed}:{tag}:{k}");
        out.extend_from_slice(&sha256::digest(text.as_bytes()));
        k += 1;
    }
    out.truncate(nbytes);
    out
}

/// The two prep payloads for one rep, tagged `wire0:<rep>` / `wire1:<rep>`.
pub fn prep_fields(seed: u64, rep: u64, field_bytes: usize) -> Vec<(Vec<u8>, Vec<u8>)> {
    vec![
        (
            b"w0".to_vec(),
            payload(seed, &format!("wire0:{rep}"), field_bytes),
        ),
        (
            b"w1".to_vec(),
            payload(seed, &format!("wire1:{rep}"), field_bytes),
        ),
    ]
}

/// The two overwrite payloads for one rep, tagged `wireb0` / `wireb1`.
pub fn op_fields(seed: u64, _rep: u64, field_bytes: usize) -> Vec<(Vec<u8>, Vec<u8>)> {
    vec![
        (b"w0".to_vec(), payload(seed, "wireb0", field_bytes)),
        (b"w1".to_vec(), payload(seed, "wireb1", field_bytes)),
    ]
}

fn hset_args(key: &[u8], fields: &[(Vec<u8>, Vec<u8>)]) -> Vec<Vec<u8>> {
    let mut args = vec![b"HSET".to_vec(), key.to_vec()];
    for (field, value) in fields {
        args.push(field.clone());
        args.push(value.clone());
    }
    args
}

#[derive(Debug, Clone)]
pub struct WireReport {
    pub phase: &'static str,
    pub field_bytes: usize,
    pub fields: usize,
    pub payload_bytes: usize,
    pub reply: String,
    pub latency_ms: f64,
    /// The `HSTRLEN` values verified in `prep` (empty for `op`).
    pub field_lengths: Vec<usize>,
}

impl WireReport {
    pub fn to_json(&self) -> String {
        let lengths = self
            .field_lengths
            .iter()
            .map(usize::to_string)
            .collect::<Vec<_>>()
            .join(",");
        format!(
            "{{\"phase\":\"{}\",\"field_bytes\":{},\"fields\":{},\"payload_bytes\":{},\"reply\":\"{}\",\"latency_ms\":{:.6},\"field_lengths\":[{}]}}",
            self.phase,
            self.field_bytes,
            self.fields,
            self.payload_bytes,
            self.reply.replace('\\', "\\\\").replace('"', "\\\""),
            self.latency_ms,
            lengths
        )
    }
}

/// Run the prep (`overwrite = false`, expects `:2` and `HSTRLEN == field_bytes`
/// for both fields) or the op (`overwrite = true`, expects `:0`).
pub fn execute(
    addr: &str,
    key: &[u8],
    seed: u64,
    rep: u64,
    field_bytes: usize,
    overwrite: bool,
) -> Result<WireReport, String> {
    if field_bytes == 0 {
        return Err("wire field size must be > 0".to_string());
    }
    let fields = if overwrite {
        op_fields(seed, rep, field_bytes)
    } else {
        prep_fields(seed, rep, field_bytes)
    };
    let payload_bytes = fields.iter().map(|(_, value)| value.len()).sum();
    let args = hset_args(key, &fields);
    let mut conn = Conn::connect(addr).map_err(|e| format!("connect {addr}: {e}"))?;
    let started = Instant::now();
    let reply = conn
        .round_trip(&args.iter().map(|a| a.as_slice()).collect::<Vec<_>>())
        .map_err(|e| format!("HSET wire: {e}"))?;
    let latency_ms = started.elapsed().as_secs_f64() * 1000.0;
    let code = match reply {
        Reply::Integer(0) if overwrite => 0,
        Reply::Integer(2) if !overwrite => 2,
        Reply::Error(bytes) => {
            return Err(format!("HSET wire: {}", String::from_utf8_lossy(&bytes)));
        }
        other => {
            return Err(format!(
                "HSET wire: unexpected reply {other:?} (overwrite={overwrite})"
            ));
        }
    };
    // v7 `cells.G2b.over_the_wire.prep` asserts the field length explicitly.
    let mut field_lengths = Vec::new();
    if !overwrite {
        for (field, _) in &fields {
            let reply = conn
                .round_trip(&[b"HSTRLEN", key, field.as_slice()])
                .map_err(|e| format!("HSTRLEN wire: {e}"))?;
            let length = match reply {
                Reply::Integer(n) => n,
                Reply::Error(bytes) => {
                    return Err(format!("HSTRLEN wire: {}", String::from_utf8_lossy(&bytes)));
                }
                other => {
                    return Err(format!("HSTRLEN wire: unexpected reply {other:?}"));
                }
            };
            if length != field_bytes as i64 {
                return Err(format!(
                    "HSTRLEN wire: field {} is {length} B, expected {field_bytes} B",
                    String::from_utf8_lossy(field)
                ));
            }
            field_lengths.push(length as usize);
        }
    }
    Ok(WireReport {
        phase: if overwrite { "op" } else { "prep" },
        field_bytes,
        fields: fields.len(),
        payload_bytes,
        reply: format!(":{code}"),
        latency_ms,
        field_lengths,
    })
}

/// The `r8w-bgsave-op` result: one connection issues `BGSAVE`, reads its reply,
/// then immediately issues the op and times it (review H3).
#[derive(Debug, Clone)]
pub struct BgsaveOpReport {
    pub field_bytes: usize,
    pub fields: usize,
    pub payload_bytes: usize,
    pub anchor_mono_ns: u64,
    pub anchor_delta_ns: u64,
    pub bgsave_send_ns: u64,
    pub bgsave_reply_ns: u64,
    pub bgsave_reply: String,
    pub op_send_ns: u64,
    pub op_reply_ns: u64,
    pub op_reply: String,
    pub op_latency_ms: f64,
}

impl BgsaveOpReport {
    pub fn to_json(&self) -> String {
        format!(
            "{{\"mode\":\"r8w-bgsave-op\",\"field_bytes\":{},\"fields\":{},\"payload_bytes\":{},\"anchor_mono_ns\":{},\"anchor_delta_ns\":{},\"bgsave_send_ns\":{},\"bgsave_reply_ns\":{},\"bgsave_reply\":\"{}\",\"op_send_ns\":{},\"op_reply_ns\":{},\"op_reply\":\"{}\",\"op_latency_ms\":{:.6}}}",
            self.field_bytes,
            self.fields,
            self.payload_bytes,
            self.anchor_mono_ns,
            self.anchor_delta_ns,
            self.bgsave_send_ns,
            self.bgsave_reply_ns,
            escape(&self.bgsave_reply),
            self.op_send_ns,
            self.op_reply_ns,
            escape(&self.op_reply),
            self.op_latency_ms
        )
    }
}

fn escape(text: &str) -> String {
    text.replace('\\', "\\\\").replace('"', "\\\"")
}

/// `BGSAVE`, read the reply, then the op, all on one connection.
pub fn execute_bgsave_op(
    addr: &str,
    key: &[u8],
    seed: u64,
    rep: u64,
    field_bytes: usize,
) -> Result<BgsaveOpReport, String> {
    if field_bytes == 0 {
        return Err("wire field size must be > 0".to_string());
    }
    // Build the op before BGSAVE so nothing but the two wire writes runs
    // between the BGSAVE reply and the op.
    let fields = op_fields(seed, rep, field_bytes);
    let payload_bytes = fields.iter().map(|(_, value)| value.len()).sum();
    let args = hset_args(key, &fields);

    let mut conn = Conn::connect(addr).map_err(|e| format!("connect {addr}: {e}"))?;
    let anchor = Anchor::take()?;

    let bgsave_send_offset = anchor.offset_ns();
    let bgsave = conn
        .round_trip(&[b"BGSAVE"])
        .map_err(|e| format!("BGSAVE: {e}"))?;
    let bgsave_reply_offset = anchor.offset_ns();
    let bgsave_reply = match bgsave {
        Reply::Simple(bytes) => String::from_utf8_lossy(&bytes).into_owned(),
        Reply::Error(bytes) => {
            return Err(format!("BGSAVE: {}", String::from_utf8_lossy(&bytes)));
        }
        other => return Err(format!("BGSAVE: unexpected reply {other:?}")),
    };

    let op_send_offset = anchor.offset_ns();
    let reply = conn
        .round_trip(&args.iter().map(|a| a.as_slice()).collect::<Vec<_>>())
        .map_err(|e| format!("HSET wire op: {e}"))?;
    let op_reply_offset = anchor.offset_ns();
    let op_reply = match reply {
        Reply::Integer(0) => ":0".to_string(),
        Reply::Error(bytes) => {
            return Err(format!("HSET wire op: {}", String::from_utf8_lossy(&bytes)));
        }
        other => return Err(format!("HSET wire op: unexpected reply {other:?}")),
    };

    Ok(BgsaveOpReport {
        field_bytes,
        fields: fields.len(),
        payload_bytes,
        anchor_mono_ns: anchor.mono_ns,
        anchor_delta_ns: anchor.delta_ns,
        bgsave_send_ns: anchor.absolute_ns(bgsave_send_offset),
        bgsave_reply_ns: anchor.absolute_ns(bgsave_reply_offset),
        bgsave_reply,
        op_send_ns: anchor.absolute_ns(op_send_offset),
        op_reply_ns: anchor.absolute_ns(op_reply_offset),
        op_reply,
        op_latency_ms: (op_reply_offset.saturating_sub(op_send_offset)) as f64 / 1e6,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn payloads_are_exactly_eight_mib_of_binary_digests() {
        let nbytes = 8 * MIB;
        let prep = payload(1, "wire0:3", nbytes);
        let op = payload(1, "wireb0", nbytes);
        assert_eq!(prep.len(), nbytes);
        assert_eq!(op.len(), nbytes);
        assert_ne!(prep, op);
        // At least one non-printable byte proves this is not hex text.
        assert!(prep.iter().any(|b| !(0x20..=0x7e).contains(b)));
        // The first 32 bytes are exactly one binary digest.
        assert_eq!(&prep[..32], &sha256::digest(b"1:wire0:3:0"));
    }

    #[test]
    fn prep_and_op_field_sets_match_the_yaml() {
        let prep = prep_fields(1, 3, 1024);
        let op = op_fields(1, 3, 1024);
        assert_eq!(prep.len(), 2);
        assert_eq!(op.len(), 2);
        assert_eq!(prep[0].0, b"w0");
        assert_eq!(prep[1].0, b"w1");
        assert_eq!(op[0].0, b"w0");
        assert_eq!(op[1].0, b"w1");
        assert!(prep[0].1 != op[0].1);
        assert!(prep[1].1 != op[1].1);
    }
}
