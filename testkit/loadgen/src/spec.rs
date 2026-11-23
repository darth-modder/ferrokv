//! The JSON workload spec consumed by the load generator.
//!
//! The dataset generator (`scripts/adr10_dataset.py`) writes a matching spec
//! beside each cached RDB, so the load generator addresses the same keys and
//! entry names the dataset was built with.
//!
//! ```json
//! {
//!   "type": "hash",
//!   "keys": ["adr10:hash:0"],
//!   "entries_per_key": 1000000,
//!   "field_bytes": 8,
//!   "value_bytes": 8,
//!   "read_pct": 90,
//!   "ops": [{"cmd": "HGET", "weight": 90}, {"cmd": "HSET", "weight": 10}]
//! }
//! ```
//!
//! `keys`, `entries_per_key`, `field_bytes` and `value_bytes` must match the
//! generated dataset. `ops` is optional; without it the mix is derived from
//! `type` and `read_pct`.

use crate::json::{self, Json};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Hash,
    Set,
}

impl Kind {
    pub fn as_str(self) -> &'static str {
        match self {
            Kind::Hash => "hash",
            Kind::Set => "set",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Cmd {
    Hget,
    Hset,
    Sismember,
    Sadd,
}

impl Cmd {
    pub fn from_name(name: &str) -> Option<Self> {
        match name.to_ascii_uppercase().as_str() {
            "HGET" => Some(Cmd::Hget),
            "HSET" => Some(Cmd::Hset),
            "SISMEMBER" => Some(Cmd::Sismember),
            "SADD" => Some(Cmd::Sadd),
            _ => None,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Cmd::Hget => "HGET",
            Cmd::Hset => "HSET",
            Cmd::Sismember => "SISMEMBER",
            Cmd::Sadd => "SADD",
        }
    }

    pub fn kind(self) -> Kind {
        match self {
            Cmd::Hget | Cmd::Hset => Kind::Hash,
            Cmd::Sismember | Cmd::Sadd => Kind::Set,
        }
    }

    pub fn is_write(self) -> bool {
        matches!(self, Cmd::Hset | Cmd::Sadd)
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Op {
    pub cmd: Cmd,
    pub weight: u64,
}

#[derive(Debug, Clone)]
pub struct Spec {
    pub kind: Kind,
    pub keys: Vec<Vec<u8>>,
    pub entries_per_key: u64,
    pub field_bytes: usize,
    pub value_bytes: usize,
    pub ops: Vec<Op>,
}

impl Spec {
    pub fn parse(text: &str) -> Result<Self, String> {
        let doc = json::parse(text)?;
        if !matches!(doc, Json::Obj(_)) {
            return Err("spec root must be a JSON object".to_string());
        }

        let fields = |name: &str, default: u64| -> Result<u64, String> {
            match doc.get(name) {
                None => Ok(default),
                Some(Json::Num(_)) => doc
                    .get(name)
                    .and_then(Json::as_u64)
                    .ok_or_else(|| format!("{name} must be a non-negative integer")),
                Some(_) => Err(format!("{name} must be a number")),
            }
        };

        let entries_per_key = fields("entries_per_key", 1_000_000)?;
        if entries_per_key == 0 {
            return Err("entries_per_key must be > 0".to_string());
        }
        let field_bytes = fields("field_bytes", 8)? as usize;
        if field_bytes == 0 {
            return Err("field_bytes must be > 0".to_string());
        }
        let value_bytes = fields("value_bytes", 8)? as usize;
        if value_bytes == 0 {
            return Err("value_bytes must be > 0".to_string());
        }

        let mut keys: Vec<Vec<u8>> = Vec::new();
        match doc.get("keys") {
            Some(Json::Arr(items)) => {
                for item in items {
                    let s = item
                        .as_str()
                        .ok_or_else(|| "keys[] entries must be strings".to_string())?;
                    if s.is_empty() {
                        return Err("keys[] entries must be non-empty".to_string());
                    }
                    keys.push(s.as_bytes().to_vec());
                }
            }
            Some(_) => return Err("keys must be an array of strings".to_string()),
            None => {}
        }
        if keys.is_empty() {
            let prefix = doc
                .get("key_prefix")
                .and_then(Json::as_str)
                .unwrap_or("adr10:key:");
            let count = fields("key_count", 1)?;
            if count == 0 {
                return Err("key_count must be > 0".to_string());
            }
            for i in 0..count {
                keys.push(format!("{prefix}{i}").into_bytes());
            }
        }

        let read_pct = match doc.get("read_pct") {
            Some(Json::Num(_)) => doc.get("read_pct").and_then(Json::as_f64).unwrap_or(90.0),
            Some(_) => return Err("read_pct must be a number".to_string()),
            None => 90.0,
        };
        if !(0.0..=100.0).contains(&read_pct) {
            return Err("read_pct must be in [0, 100]".to_string());
        }

        let declared_kind = match doc.get("type").and_then(Json::as_str) {
            None => None,
            Some("hash") => Some(Kind::Hash),
            Some("set") => Some(Kind::Set),
            Some(other) => return Err(format!("type must be \"hash\" or \"set\", got {other:?}")),
        };

        let ops = match doc.get("ops") {
            Some(Json::Arr(items)) => {
                let mut ops = Vec::with_capacity(items.len());
                for item in items {
                    if !matches!(item, Json::Obj(_)) {
                        return Err("ops[] entries must be objects".to_string());
                    }
                    let name = item
                        .get("cmd")
                        .and_then(Json::as_str)
                        .ok_or_else(|| "ops[].cmd must be a string".to_string())?;
                    let cmd = Cmd::from_name(name).ok_or_else(|| {
                        format!("unsupported op {name:?} (use HGET/HSET/SISMEMBER/SADD)")
                    })?;
                    let weight = match item.get("weight") {
                        None => 1,
                        Some(Json::Num(_)) => {
                            item.get("weight").and_then(Json::as_u64).unwrap_or(1)
                        }
                        Some(_) => return Err("ops[].weight must be a number".to_string()),
                    };
                    if weight == 0 {
                        continue;
                    }
                    ops.push(Op { cmd, weight });
                }
                if ops.is_empty() {
                    return Err("ops[] has no positive weight".to_string());
                }
                ops
            }
            Some(_) => return Err("ops must be an array".to_string()),
            None => {
                let kind = declared_kind.ok_or_else(|| "type or ops is required".to_string())?;
                let read = read_pct.round() as u64;
                let write = 100u64.saturating_sub(read);
                let mut ops = Vec::new();
                match kind {
                    Kind::Hash => {
                        if read > 0 {
                            ops.push(Op {
                                cmd: Cmd::Hget,
                                weight: read,
                            });
                        }
                        if write > 0 {
                            ops.push(Op {
                                cmd: Cmd::Hset,
                                weight: write,
                            });
                        }
                    }
                    Kind::Set => {
                        if read > 0 {
                            ops.push(Op {
                                cmd: Cmd::Sismember,
                                weight: read,
                            });
                        }
                        if write > 0 {
                            ops.push(Op {
                                cmd: Cmd::Sadd,
                                weight: write,
                            });
                        }
                    }
                }
                if ops.is_empty() {
                    return Err("read_pct produced an empty workload".to_string());
                }
                ops
            }
        };

        let kind = declared_kind.unwrap_or_else(|| ops[0].cmd.kind());
        for op in &ops {
            if op.cmd.kind() != kind {
                return Err(format!(
                    "op {} does not match dataset type {}",
                    op.cmd.name(),
                    kind.as_str()
                ));
            }
        }

        Ok(Spec {
            kind,
            keys,
            entries_per_key,
            field_bytes,
            value_bytes,
            ops,
        })
    }

    pub fn from_json(doc: &Json) -> Result<Self, String> {
        Self::parse(&json::to_string(doc))
    }

    pub fn total_weight(&self) -> u64 {
        self.ops.iter().map(|o| o.weight).sum()
    }
}

/// Base-36, lower-case digits.
pub fn base36(mut value: u64) -> String {
    if value == 0 {
        return "0".to_string();
    }
    const DIGITS: &[u8; 36] = b"0123456789abcdefghijklmnopqrstuvwxyz";
    let mut buf = [0u8; 13];
    let mut i = buf.len();
    while value > 0 {
        i -= 1;
        buf[i] = DIGITS[(value % 36) as usize];
        value /= 36;
    }
    String::from_utf8(buf[i..].to_vec()).expect("base36 is ASCII")
}

/// Build an entry name of exactly `size` bytes: `prefix` then the index in
/// zero-padded base 36. The caller must ensure `size >= 1`; indices too wide
/// for the size are truncated to their low digits.
pub fn entry_name(prefix: u8, index: u64, size: usize) -> Vec<u8> {
    let digits = base36(index);
    let mut out = Vec::with_capacity(size);
    if size == 0 {
        return out;
    }
    out.push(prefix);
    let width = size - 1;
    if width > 0 {
        let bytes = digits.as_bytes();
        if bytes.len() >= width {
            out.extend_from_slice(&bytes[bytes.len() - width..]);
        } else {
            out.extend(std::iter::repeat_n(b'0', width - bytes.len()));
            out.extend_from_slice(bytes);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn entry_names_have_the_requested_size_and_are_not_integers() {
        for &size in &[8usize, 100] {
            let name = entry_name(b'f', 12345, size);
            assert_eq!(name.len(), size);
            assert_eq!(name[0], b'f');
            assert!(
                std::str::from_utf8(&name[1..])
                    .unwrap()
                    .chars()
                    .any(|c| !c.is_ascii_digit())
            );
        }
        let small = entry_name(b'm', 1, 8);
        assert_eq!(small, b"m0000001");
    }

    #[test]
    fn derives_mix_from_type_and_read_pct() {
        let spec = Spec::parse(r#"{"type":"set","keys":["k"],"read_pct":90}"#).unwrap();
        assert_eq!(spec.kind, Kind::Set);
        assert_eq!(spec.total_weight(), 100);
        assert_eq!(spec.ops[0].cmd, Cmd::Sismember);
        assert_eq!(spec.ops[1].cmd, Cmd::Sadd);
    }

    #[test]
    fn parses_explicit_ops() {
        let spec = Spec::parse(
            r#"{"type":"hash","keys":["a","b"],"entries_per_key":10,
                "ops":[{"cmd":"HGET","weight":9},{"cmd":"HSET","weight":1}]}"#,
        )
        .unwrap();
        assert_eq!(spec.keys.len(), 2);
        assert_eq!(spec.entries_per_key, 10);
        assert_eq!(spec.ops[0].cmd, Cmd::Hget);
        assert_eq!(spec.ops[1].weight, 1);
    }

    #[test]
    fn rejects_bad_specs() {
        assert!(Spec::parse("{}").is_err());
        // No type and no ops cannot produce a workload.
        assert!(Spec::parse(r#"{"keys":["k"]}"#).is_err());
        assert!(Spec::parse(r#"{"type":"hash","keys":[],"key_count":0}"#).is_err());
        assert!(Spec::parse(r#"{"type":"hash","keys":["k"],"read_pct":200}"#).is_err());
        assert!(
            Spec::parse(r#"{"type":"set","keys":["k"],"ops":[{"cmd":"HGET","weight":1}]}"#)
                .is_err()
        );
        assert!(
            Spec::parse(r#"{"type":"hash","keys":["k"],"ops":[{"cmd":"DEL","weight":1}]}"#)
                .is_err()
        );
    }

    #[test]
    fn generates_keys_from_prefix() {
        let spec = Spec::parse(r#"{"type":"hash","key_prefix":"p:","key_count":3}"#).unwrap();
        assert_eq!(
            spec.keys,
            vec![b"p:0".to_vec(), b"p:1".to_vec(), b"p:2".to_vec()]
        );
    }

    #[test]
    fn base36_is_stable() {
        assert_eq!(base36(0), "0");
        assert_eq!(base36(35), "z");
        assert_eq!(base36(36), "10");
        assert_eq!(base36(1_000_000), "lfls");
    }
}
