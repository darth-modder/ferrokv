//! R8w over-the-wire payloads (`cells.G2b.over_the_wire`).
//!
//! The rig adds two 8 MiB fields after load verification and, immediately
//! after the BGSAVE reply, overwrites both with one `HSET` on the probe
//! connection. `Hb(tag, k) = sha256(f"{seed}:{tag}:{k}").digest()` is 32 raw
//! bytes, so each payload is exactly `field_mib * 1 MiB`; binary digests are
//! incompressible, unlike hex text.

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
}

impl WireReport {
    pub fn to_json(&self) -> String {
        format!(
            "{{\"phase\":\"{}\",\"field_bytes\":{},\"fields\":{},\"payload_bytes\":{},\"reply\":\"{}\",\"latency_ms\":{:.6}}}",
            self.phase,
            self.field_bytes,
            self.fields,
            self.payload_bytes,
            self.reply.replace('\\', "\\\\").replace('"', "\\\""),
            self.latency_ms
        )
    }
}

/// Run the prep (`overwrite = false`, expects `:2`) or the op
/// (`overwrite = true`, expects `:0`) and return what the server replied.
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
    Ok(WireReport {
        phase: if overwrite { "op" } else { "prep" },
        field_bytes,
        fields: fields.len(),
        payload_bytes,
        reply: format!(":{code}"),
        latency_ms,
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
