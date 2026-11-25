//! Per-request records, the driver-written segments file, and offline
//! aggregation (rig-design §2.1 items 3 and 5).
//!
//! The records file is a flat binary sequence of 16-byte entries:
//!
//! ```text
//! offset: u64 LE   bin offset relative to the anchor (send for closed loop,
//!                  due time for the open loop)
//! latency: u32 LE  request latency in microseconds
//! key: u24 LE      dataset key index (0..0xFFFFFF)
//! flags: u8        WRITE | REPLY_ERROR | EXPECTED_MISSING | NEW_KEY
//! ```
//!
//! The same `classify` function is used by the live run and by
//! `loadgen aggregate`, so the offline segment statistics are identical to the
//! online ones by construction.

use crate::hist::Histogram;
use crate::json::{self, Json};
use crate::sha256;
use std::path::Path;

pub const ENTRY_BYTES: usize = 16;
pub const FLAG_WRITE: u8 = 1 << 0;
pub const FLAG_REPLY_ERROR: u8 = 1 << 1;
pub const FLAG_EXPECTED_MISSING: u8 = 1 << 2;
pub const FLAG_NEW_KEY: u8 = 1 << 3;
pub const KEY_INDEX_MASK: u32 = 0x00FF_FFFF;

/// Reply outcome codes, kept out of the record file; the live run resolves
/// them into flags once the segments file (and `expected_missing_after_ns`) is
/// known.
pub const CODE_OK: u8 = 0;
/// HGET returned nil (a missing field; suppressible after expected-missing).
pub const CODE_NIL: u8 = 1;
/// HSET added fields (an unexpected overwrite miss; suppressible when it is
/// the expected recreate after the key was deleted).
pub const CODE_HSET_ADDED: u8 = 2;
/// Wrong content or wrong integer.
pub const CODE_WRONG: u8 = 3;
/// A RESP error reply (WRONGTYPE, ...).
pub const CODE_ERROR_REPLY: u8 = 4;
/// Any other unexpected reply shape.
pub const CODE_UNEXPECTED: u8 = 5;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RequestRecord {
    pub offset_ns: u64,
    pub latency_us: u32,
    pub key_index: u32,
    pub flags: u8,
}

impl RequestRecord {
    pub fn encode(&self) -> [u8; ENTRY_BYTES] {
        let mut out = [0u8; ENTRY_BYTES];
        out[0..8].copy_from_slice(&self.offset_ns.to_le_bytes());
        out[8..12].copy_from_slice(&self.latency_us.to_le_bytes());
        let key = self.key_index & KEY_INDEX_MASK;
        out[12] = (key & 0xFF) as u8;
        out[13] = ((key >> 8) & 0xFF) as u8;
        out[14] = ((key >> 16) & 0xFF) as u8;
        out[15] = self.flags;
        out
    }

    pub fn decode(bytes: &[u8; ENTRY_BYTES]) -> Self {
        let offset_ns = u64::from_le_bytes(bytes[0..8].try_into().expect("8 bytes"));
        let latency_us = u32::from_le_bytes(bytes[8..12].try_into().expect("4 bytes"));
        let key = u32::from(bytes[12]) | (u32::from(bytes[13]) << 8) | (u32::from(bytes[14]) << 16);
        Self {
            offset_ns,
            latency_us,
            key_index: key,
            flags: bytes[15],
        }
    }

    pub fn is_write(&self) -> bool {
        self.flags & FLAG_WRITE != 0
    }

    pub fn is_new_key(&self) -> bool {
        self.flags & FLAG_NEW_KEY != 0
    }

    pub fn is_reply_error(&self) -> bool {
        self.flags & FLAG_REPLY_ERROR != 0
    }

    pub fn was_expected_missing(&self) -> bool {
        self.flags & FLAG_EXPECTED_MISSING != 0
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentSpec {
    pub name: String,
    pub start_ns: u64,
    pub end_ns: u64,
}

#[derive(Debug, Clone, Default)]
pub struct SegmentsFile {
    pub segments: Vec<SegmentSpec>,
    pub first_write_after_ns: Option<u64>,
    pub expected_missing_after_ns: Option<u64>,
    pub over_threshold_ns: Option<u64>,
}

impl SegmentsFile {
    pub fn parse(text: &str) -> Result<Self, String> {
        let doc = json::parse(text)?;
        if !matches!(doc, Json::Obj(_)) {
            return Err("segments root must be a JSON object".to_string());
        }
        let segment_doc = doc
            .get("segments")
            .ok_or_else(|| "segments file has no \"segments\" object".to_string())?;
        let Json::Obj(fields) = segment_doc else {
            return Err("segments must be an object".to_string());
        };
        let mut segments = Vec::with_capacity(fields.len());
        for (name, value) in fields {
            let Json::Arr(bounds) = value else {
                return Err(format!("segment {name:?} must be [start_ns, end_ns]"));
            };
            if bounds.len() != 2 {
                return Err(format!(
                    "segment {name:?} must have exactly two bounds, got {}",
                    bounds.len()
                ));
            }
            let start_ns = bounds[0]
                .as_u64()
                .ok_or_else(|| format!("segment {name:?} start_ns must be an integer"))?;
            let end_ns = bounds[1]
                .as_u64()
                .ok_or_else(|| format!("segment {name:?} end_ns must be an integer"))?;
            if end_ns < start_ns {
                return Err(format!(
                    "segment {name:?} ends before it starts ({start_ns}..{end_ns})"
                ));
            }
            segments.push(SegmentSpec {
                name: name.clone(),
                start_ns,
                end_ns,
            });
        }
        if segments.is_empty() {
            return Err("segments object is empty".to_string());
        }
        let optional_u64 = |key: &str| -> Result<Option<u64>, String> {
            match doc.get(key) {
                None | Some(Json::Null) => Ok(None),
                Some(value) => value
                    .as_u64()
                    .map(Some)
                    .ok_or_else(|| format!("{key} must be a non-negative integer")),
            }
        };
        Ok(Self {
            segments,
            first_write_after_ns: optional_u64("first_write_after_ns")?,
            expected_missing_after_ns: optional_u64("expected_missing_after_ns")?,
            over_threshold_ns: optional_u64("over_threshold_ns")?,
        })
    }

    pub fn read(path: &Path) -> Result<Self, String> {
        let text =
            std::fs::read_to_string(path).map_err(|e| format!("read {}: {e}", path.display()))?;
        Self::parse(&text)
    }

    pub fn segment(&self, name: &str) -> Option<&SegmentSpec> {
        self.segments.iter().find(|s| s.name == name)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct SegmentStats {
    pub name: String,
    pub start_ns: u64,
    pub end_ns: u64,
    pub count: u64,
    pub throughput_ops_s: f64,
    pub p50_ms: f64,
    pub p99_ms: f64,
    pub max_ms: f64,
    /// The G2 `max_window_rule`: a request belongs to the save segment iff
    /// reply >= start and send < end (closed loop), so in-flight requests
    /// delayed by the attach or the fork count against the save max. `None`
    /// for the open loop, whose bin offset is the due time, not the send time.
    pub max_overlap_ms: Option<f64>,
    pub over_threshold_count: Option<u64>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct FirstWrite {
    pub key_index: u32,
    pub send_ns: u64,
    pub latency_ms: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct FirstWriteReport {
    pub per_key: Vec<FirstWrite>,
    pub first_write_ms: Option<f64>,
}

#[derive(Debug, Clone)]
pub struct Aggregate {
    pub segments: Vec<SegmentStats>,
    pub first_write: Option<FirstWriteReport>,
    pub reply_errors: u64,
    pub expected_missing: u64,
}

impl Aggregate {
    pub fn to_json(&self) -> String {
        let mut out = String::new();
        out.push('{');
        out.push_str("\"segments\":");
        write_segments(&mut out, &self.segments);
        out.push_str(",\"first_write\":");
        write_first_write(&mut out, self.first_write.as_ref());
        out.push_str(&format!(",\"reply_errors\":{}", self.reply_errors));
        out.push_str(&format!(",\"expected_missing\":{}", self.expected_missing));
        out.push('}');
        out
    }
}

/// Classify records into the driver's segments and derive the first write per
/// key. Records carry offsets relative to `anchor_mono_ns`; the segments file
/// carries absolute CLOCK_MONOTONIC instants.
pub fn classify(
    records: &[RequestRecord],
    segments: &SegmentsFile,
    anchor_mono_ns: u64,
    closed_loop: bool,
) -> Aggregate {
    struct Acc {
        count: u64,
        latency: Histogram,
        overlap_latency: Histogram,
        over_threshold: u64,
    }
    let mut accs: Vec<Acc> = segments
        .segments
        .iter()
        .map(|_| Acc {
            count: 0,
            latency: Histogram::new(),
            overlap_latency: Histogram::new(),
            over_threshold: 0,
        })
        .collect();

    let mut reply_errors = 0u64;
    let mut expected_missing = 0u64;
    let first_write_after = segments.first_write_after_ns;
    let mut first_by_key: std::collections::BTreeMap<u32, (u64, u64)> =
        std::collections::BTreeMap::new();

    for record in records {
        if record.is_reply_error() {
            reply_errors += 1;
        }
        if record.was_expected_missing() {
            expected_missing += 1;
        }
        let send_abs = anchor_mono_ns.saturating_add(record.offset_ns);
        let latency_ns = u64::from(record.latency_us) * 1_000;
        let reply_abs = send_abs.saturating_add(latency_ns);

        for (index, spec) in segments.segments.iter().enumerate() {
            let acc = &mut accs[index];
            // Count/throughput/p50/p99 use the bin offset (send time for the
            // closed loop, due time for the open loop).
            if send_abs >= spec.start_ns && send_abs < spec.end_ns {
                acc.count += 1;
                acc.latency.record(latency_ns);
                if segments
                    .over_threshold_ns
                    .is_some_and(|threshold| latency_ns > threshold)
                {
                    acc.over_threshold += 1;
                }
            }
            // The G2 overlap rule, only meaningful when the offset is the
            // send time.
            if closed_loop && reply_abs >= spec.start_ns && send_abs < spec.end_ns {
                acc.overlap_latency.record(latency_ns);
            }
        }

        if closed_loop
            && record.is_write()
            && !record.is_new_key()
            && !record.is_reply_error()
            && let Some(after) = first_write_after
            && send_abs >= after
        {
            let entry = first_by_key
                .entry(record.key_index)
                .or_insert((send_abs, latency_ns));
            if send_abs < entry.0 {
                *entry = (send_abs, latency_ns);
            }
        }
    }

    let stats: Vec<SegmentStats> = segments
        .segments
        .iter()
        .zip(accs.iter())
        .map(|(spec, acc)| {
            let duration_s = (spec.end_ns.saturating_sub(spec.start_ns)) as f64 / 1e9;
            SegmentStats {
                name: spec.name.clone(),
                start_ns: spec.start_ns,
                end_ns: spec.end_ns,
                count: acc.count,
                throughput_ops_s: if duration_s > 0.0 {
                    acc.count as f64 / duration_s
                } else {
                    0.0
                },
                p50_ms: acc.latency.percentile_ms(50.0),
                p99_ms: acc.latency.percentile_ms(99.0),
                max_ms: acc.latency.max_ms(),
                max_overlap_ms: if closed_loop {
                    Some(acc.overlap_latency.max_ms())
                } else {
                    None
                },
                over_threshold_count: segments.over_threshold_ns.map(|_| acc.over_threshold),
            }
        })
        .collect();

    let first_write = if closed_loop {
        first_write_after.map(|_| {
            let per_key: Vec<FirstWrite> = first_by_key
                .into_iter()
                .map(|(key_index, (send_ns, latency_ns))| FirstWrite {
                    key_index,
                    send_ns,
                    latency_ms: latency_ns as f64 / 1e6,
                })
                .collect();
            let first_write_ms = per_key
                .iter()
                .map(|w| w.latency_ms)
                .fold(None, |max: Option<f64>, value| {
                    Some(max.map_or(value, |m| m.max(value)))
                });
            FirstWriteReport {
                per_key,
                first_write_ms,
            }
        })
    } else {
        None
    };

    Aggregate {
        segments: stats,
        first_write,
        reply_errors,
        expected_missing,
    }
}

pub fn write_segments(out: &mut String, stats: &[SegmentStats]) {
    out.push('{');
    for (index, stat) in stats.iter().enumerate() {
        if index > 0 {
            out.push(',');
        }
        out.push_str(&json::escape(&stat.name));
        out.push_str(":{");
        out.push_str(&format!(
            "\"start_ns\":{},\"end_ns\":{},\"count\":{},\"throughput_ops_s\":{:.3},",
            stat.start_ns, stat.end_ns, stat.count, stat.throughput_ops_s
        ));
        out.push_str(&format!(
            "\"p50_ms\":{:.6},\"p99_ms\":{:.6},\"max_ms\":{:.6},\"max_overlap_ms\":",
            stat.p50_ms, stat.p99_ms, stat.max_ms
        ));
        match stat.max_overlap_ms {
            Some(value) => out.push_str(&format!("{value:.6}")),
            None => out.push_str("null"),
        }
        out.push_str(",\"over_threshold_count\":");
        match stat.over_threshold_count {
            Some(value) => out.push_str(&value.to_string()),
            None => out.push_str("null"),
        }
        out.push('}');
    }
    out.push('}');
}

pub fn write_first_write(out: &mut String, report: Option<&FirstWriteReport>) {
    let Some(report) = report else {
        out.push_str("null");
        return;
    };
    out.push_str("{\"per_key\":[");
    for (index, write) in report.per_key.iter().enumerate() {
        if index > 0 {
            out.push(',');
        }
        out.push_str(&format!(
            "{{\"key_index\":{},\"src\":\"loadgen\",\"send_ns\":{},\"latency_ms\":{:.6}}}",
            write.key_index, write.send_ns, write.latency_ms
        ));
    }
    out.push_str("],\"first_write_ms\":");
    match report.first_write_ms {
        Some(value) => out.push_str(&format!("{value:.6}")),
        None => out.push_str("null"),
    }
    out.push('}');
}

/// Write the records file and return its sha256 (hex).
pub fn write_records(path: &Path, records: &[RequestRecord]) -> Result<String, String> {
    let mut bytes = Vec::with_capacity(records.len() * ENTRY_BYTES);
    for record in records {
        bytes.extend_from_slice(&record.encode());
    }
    std::fs::write(path, &bytes).map_err(|e| format!("write {}: {e}", path.display()))?;
    Ok(sha256::hex_encode(&sha256::digest(&bytes)))
}

/// Read a records file written by `write_records`.
pub fn read_records(path: &Path) -> Result<Vec<RequestRecord>, String> {
    let bytes = std::fs::read(path).map_err(|e| format!("read {}: {e}", path.display()))?;
    if bytes.len() % ENTRY_BYTES != 0 {
        return Err(format!(
            "{}: length {} is not a multiple of {ENTRY_BYTES}",
            path.display(),
            bytes.len()
        ));
    }
    let (entries, remainder) = bytes.as_chunks::<ENTRY_BYTES>();
    debug_assert!(remainder.is_empty(), "length was checked above");
    let mut records = Vec::with_capacity(entries.len());
    for entry in entries {
        records.push(RequestRecord::decode(entry));
    }
    Ok(records)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn entries_are_sixteen_bytes_and_round_trip() {
        let record = RequestRecord {
            offset_ns: 0x0102_0304_0506_0708,
            latency_us: 0x0A0B_0C0D,
            key_index: 0x00AB_CDEF,
            flags: FLAG_WRITE | FLAG_REPLY_ERROR,
        };
        let bytes = record.encode();
        assert_eq!(bytes.len(), 16);
        assert_eq!(bytes[0..8], 0x0102_0304_0506_0708u64.to_le_bytes());
        assert_eq!(bytes[8..12], 0x0A0B_0C0Du32.to_le_bytes());
        assert_eq!(bytes[12..15], [0xEF, 0xCD, 0xAB]);
        assert_eq!(bytes[15], FLAG_WRITE | FLAG_REPLY_ERROR);
        assert_eq!(RequestRecord::decode(&bytes), record);
    }

    #[test]
    fn key_index_is_masked_to_24_bits() {
        let record = RequestRecord {
            offset_ns: 0,
            latency_us: 0,
            key_index: u32::MAX,
            flags: 0,
        };
        assert_eq!(
            RequestRecord::decode(&record.encode()).key_index,
            KEY_INDEX_MASK
        );
    }

    #[test]
    fn parses_segments_and_optional_fields() {
        let text = r#"{"segments":{"nosave":[100,200],"save":[200,300]},"first_write_after_ns":250,"expected_missing_after_ns":400}"#;
        let file = SegmentsFile::parse(text).unwrap();
        assert_eq!(file.segments.len(), 2);
        assert_eq!(file.segments[0].name, "nosave");
        assert_eq!(file.first_write_after_ns, Some(250));
        assert_eq!(file.expected_missing_after_ns, Some(400));
        assert_eq!(file.over_threshold_ns, None);
    }

    #[test]
    fn rejects_bad_segments() {
        assert!(SegmentsFile::parse("{}").is_err());
        assert!(SegmentsFile::parse(r#"{"segments":{}}"#).is_err());
        assert!(SegmentsFile::parse(r#"{"segments":{"a":[300,200]}}"#).is_err());
        assert!(SegmentsFile::parse(r#"{"segments":{"a":[1,2,3]}}"#).is_err());
        assert!(
            SegmentsFile::parse(r#"{"segments":{"a":[1,2]},"expected_missing_after_ns":-1}"#)
                .is_err()
        );
    }

    fn record(offset_ns: u64, latency_us: u32, key_index: u32, flags: u8) -> RequestRecord {
        RequestRecord {
            offset_ns,
            latency_us,
            key_index,
            flags,
        }
    }

    #[test]
    fn classifies_by_bin_offset_and_first_write() {
        let segments = SegmentsFile {
            segments: vec![
                SegmentSpec {
                    name: "nosave".to_string(),
                    start_ns: 1_000,
                    end_ns: 2_000,
                },
                SegmentSpec {
                    name: "save".to_string(),
                    start_ns: 2_000,
                    end_ns: 3_000,
                },
            ],
            first_write_after_ns: Some(2_000),
            expected_missing_after_ns: None,
            over_threshold_ns: Some(1_000_000),
        };
        let records = vec![
            record(1_500, 10, 0, FLAG_WRITE),
            record(2_100, 20, 0, FLAG_WRITE),
            record(2_400, 2_000, 0, FLAG_WRITE | FLAG_REPLY_ERROR),
            record(2_500, 50, 1, FLAG_WRITE),
            record(2_600, 60, 0, 0),
        ];
        let agg = classify(&records, &segments, 0, true);
        assert_eq!(agg.segments[0].count, 1);
        assert_eq!(agg.segments[1].count, 4);
        assert_eq!(agg.reply_errors, 1);
        let first = agg.first_write.expect("first write");
        // key 0 first write at 2_100 (not the earlier 1_500, before the reply)
        assert_eq!(first.per_key.len(), 2);
        assert_eq!(first.per_key[0].key_index, 0);
        assert_eq!(first.per_key[0].send_ns, 2_100);
        assert_eq!(first.per_key[1].key_index, 1);
        assert_eq!(first.first_write_ms, Some(0.05));
        // The G2 overlap max in the save segment includes the request sent at
        // 1_500 but replied inside it (latency 1_000 us? no: 10 us there); the
        // 2_400 record is the 2 ms one.
        assert_eq!(agg.segments[1].max_ms, 2.0);
        assert_eq!(agg.segments[1].over_threshold_count, Some(1));
    }

    #[test]
    fn overlap_max_counts_in_flight_save_requests() {
        let segments = SegmentsFile {
            segments: vec![SegmentSpec {
                name: "save".to_string(),
                start_ns: 2_000,
                end_ns: 3_000,
            }],
            first_write_after_ns: None,
            expected_missing_after_ns: None,
            over_threshold_ns: None,
        };
        // Sent before the save starts, replied after it starts: by send time
        // it is not in the segment; by overlap it is.
        let records = vec![record(1_900, 500, 0, 0)];
        let agg = classify(&records, &segments, 0, true);
        assert_eq!(agg.segments[0].count, 0);
        assert_eq!(agg.segments[0].max_ms, 0.0);
        assert_eq!(agg.segments[0].max_overlap_ms, Some(0.5));
    }

    #[test]
    fn open_loop_has_no_overlap_max_or_first_write() {
        let segments = SegmentsFile {
            segments: vec![SegmentSpec {
                name: "save".to_string(),
                start_ns: 0,
                end_ns: 1_000,
            }],
            first_write_after_ns: Some(0),
            expected_missing_after_ns: None,
            over_threshold_ns: None,
        };
        let records = vec![record(10, 20, 0, FLAG_WRITE)];
        let agg = classify(&records, &segments, 0, false);
        assert_eq!(agg.segments[0].max_overlap_ms, None);
        assert!(agg.first_write.is_none());
    }

    #[test]
    fn records_file_round_trips_and_hashes() {
        let base = option_env!("CARGO_TARGET_TMPDIR")
            .map(std::path::PathBuf::from)
            .unwrap_or_else(std::env::temp_dir);
        let dir = base.join(format!(
            "loadgen-records-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("records.bin");
        let records = vec![
            record(1, 2, 3, FLAG_WRITE),
            record(4, 5, 6, FLAG_REPLY_ERROR | FLAG_NEW_KEY),
        ];
        let sha = write_records(&path, &records).unwrap();
        assert_eq!(std::fs::metadata(&path).unwrap().len(), 32);
        assert_eq!(read_records(&path).unwrap(), records);
        assert_eq!(sha.len(), 64);
        // A truncated file is refused.
        let bad = dir.join("bad.bin");
        std::fs::write(&bad, [0u8; 15]).unwrap();
        assert!(read_records(&bad).is_err());
    }
}
