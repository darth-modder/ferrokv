//! Per-request records, the driver-written segments file, and offline
//! aggregation (rig-design §2.1 items 3 and 5).
//!
//! The records file is a flat binary sequence of 16-byte entries:
//!
//! ```text
//! offset: u64 LE   bin offset relative to the anchor (send for closed loop,
//!                  due time for the open loop)
//! latency: u32 LE  request latency in microseconds, rounded to nearest
//! key: u24 LE      dataset key index (0..0xFFFFFF)
//! flags: u8        WRITE | REPLY_ERROR | EXPECTED_MISSING | NEW_KEY
//! ```
//!
//! Records are streamed to disk. During a run each thread writes fixed 24-byte
//! raw entries through a 64 KiB buffer; after the join the shards are merged by
//! offset and the final 16-byte file is written through another 64 KiB buffer
//! while it is hashed. The in-memory footprint is therefore independent of the
//! run length (review M4). `loadgen aggregate` streams the final file back.
//!
//! The same pure [`Classifier`] is used by the live run and by `aggregate`, so
//! the offline segment statistics match the online ones (latency is exact in
//! nanoseconds online and quantised to microseconds offline, per review L9).

use crate::fileio;
use crate::hist::Histogram;
use crate::json::{self, Json};
use crate::sha256;
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};

pub const ENTRY_BYTES: usize = 16;
/// The private per-thread shard entry: offset, exact latency, key, flags, code.
pub const RAW_ENTRY_BYTES: usize = 24;
pub const FLAG_WRITE: u8 = 1 << 0;
pub const FLAG_REPLY_ERROR: u8 = 1 << 1;
pub const FLAG_EXPECTED_MISSING: u8 = 1 << 2;
pub const FLAG_NEW_KEY: u8 = 1 << 3;
pub const KEY_INDEX_MASK: u32 = 0x00FF_FFFF;
/// Bounded per-thread buffering (review M4).
pub const STREAM_BUFFER_BYTES: usize = 64 * 1024;

/// Reply outcome codes, kept out of the record file; the live run resolves
/// them into flags once the segments file (and `expected_missing`) is known.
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

/// Round a nanosecond latency to the nearest microsecond (review L9).
pub fn latency_us_from_ns(latency_ns: u64) -> u32 {
    ((latency_ns.saturating_add(500)) / 1_000).min(u32::MAX as u64) as u32
}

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

/// The private streaming entry. Only the live run needs the reply code; the
/// final records file carries flags.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RawEntry {
    pub offset_ns: u64,
    pub latency_ns: u64,
    pub key_index: u32,
    pub flags: u8,
    pub code: u8,
}

impl RawEntry {
    pub fn encode(&self) -> [u8; RAW_ENTRY_BYTES] {
        let mut out = [0u8; RAW_ENTRY_BYTES];
        out[0..8].copy_from_slice(&self.offset_ns.to_le_bytes());
        out[8..16].copy_from_slice(&self.latency_ns.to_le_bytes());
        let key = self.key_index & KEY_INDEX_MASK;
        out[16] = (key & 0xFF) as u8;
        out[17] = ((key >> 8) & 0xFF) as u8;
        out[18] = ((key >> 16) & 0xFF) as u8;
        out[19] = self.flags;
        out[20] = self.code;
        out
    }

    pub fn decode(bytes: &[u8; RAW_ENTRY_BYTES]) -> Self {
        let offset_ns = u64::from_le_bytes(bytes[0..8].try_into().expect("8 bytes"));
        let latency_ns = u64::from_le_bytes(bytes[8..16].try_into().expect("8 bytes"));
        let key = u32::from(bytes[16]) | (u32::from(bytes[17]) << 8) | (u32::from(bytes[18]) << 16);
        Self {
            offset_ns,
            latency_ns,
            key_index: key,
            flags: bytes[19],
            code: bytes[20],
        }
    }
}

/// A per-thread bounded shard writer for [`RawEntry`] values.
pub struct ShardWriter {
    writer: BufWriter<File>,
}

impl ShardWriter {
    pub fn create(path: &Path) -> Result<Self, String> {
        let file = File::create(path).map_err(|e| format!("create {}: {e}", path.display()))?;
        Ok(Self {
            writer: BufWriter::with_capacity(STREAM_BUFFER_BYTES, file),
        })
    }

    pub fn push(&mut self, entry: &RawEntry) -> Result<(), String> {
        self.writer
            .write_all(&entry.encode())
            .map_err(|e| format!("write shard: {e}"))
    }

    pub fn finish(mut self) -> Result<(), String> {
        self.writer.flush().map_err(|e| format!("flush shard: {e}"))
    }
}

/// A streaming reader for one shard.
pub struct ShardReader {
    reader: BufReader<File>,
}

impl ShardReader {
    pub fn open(path: &Path) -> Result<Self, String> {
        let file = File::open(path).map_err(|e| format!("open {}: {e}", path.display()))?;
        Ok(Self {
            reader: BufReader::with_capacity(STREAM_BUFFER_BYTES, file),
        })
    }

    pub fn next_entry(&mut self) -> Result<Option<RawEntry>, String> {
        let mut bytes = [0u8; RAW_ENTRY_BYTES];
        match read_exact_or_eof(&mut self.reader, &mut bytes)? {
            true => Ok(Some(RawEntry::decode(&bytes))),
            false => Ok(None),
        }
    }
}

/// Fill `buf`; `Ok(false)` on a clean EOF at a record boundary, an error on a
/// truncated record.
fn read_exact_or_eof<R: Read>(reader: &mut R, buf: &mut [u8]) -> Result<bool, String> {
    let mut filled = 0;
    while filled < buf.len() {
        match reader.read(&mut buf[filled..]) {
            Ok(0) => {
                if filled == 0 {
                    return Ok(false);
                }
                return Err(format!("truncated stream: {filled} of {} bytes", buf.len()));
            }
            Ok(n) => filled += n,
            Err(e) => return Err(format!("read: {e}")),
        }
    }
    Ok(true)
}

/// A streaming writer for the final 16-byte records file. The file is written
/// through a sibling temp file and renamed into place; the SHA-256 is computed
/// while the entries are streamed (review L3/M4).
pub struct RecordWriter {
    dest: PathBuf,
    tmp: PathBuf,
    writer: BufWriter<File>,
    hasher: sha256::Sha256,
}

impl RecordWriter {
    pub fn create(dest: &Path) -> Result<Self, String> {
        let tmp = fileio::temp_path(dest);
        let file = File::create(&tmp).map_err(|e| format!("create {}: {e}", tmp.display()))?;
        Ok(Self {
            dest: dest.to_path_buf(),
            tmp,
            writer: BufWriter::with_capacity(STREAM_BUFFER_BYTES, file),
            hasher: sha256::Sha256::new(),
        })
    }

    pub fn push(&mut self, record: &RequestRecord) -> Result<(), String> {
        let bytes = record.encode();
        self.hasher.update(&bytes);
        self.writer
            .write_all(&bytes)
            .map_err(|e| format!("write records: {e}"))
    }

    pub fn finish(mut self) -> Result<String, String> {
        self.writer
            .flush()
            .map_err(|e| format!("flush records: {e}"))?;
        self.writer
            .get_ref()
            .sync_all()
            .map_err(|e| format!("sync records: {e}"))?;
        let digest = self.hasher.finish();
        fileio::rename_replace(&self.tmp, &self.dest)?;
        Ok(sha256::hex_encode(&digest))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SegmentRule {
    Save,
    Nosave,
}

impl SegmentRule {
    pub fn from_name(name: &str) -> Option<Self> {
        match name {
            "save" => Some(SegmentRule::Save),
            "nosave" => Some(SegmentRule::Nosave),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            SegmentRule::Save => "save",
            SegmentRule::Nosave => "nosave",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentSpec {
    pub name: String,
    pub start_ns: u64,
    pub end_ns: u64,
    pub rule: SegmentRule,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExpectedMissing {
    pub after_ns: u64,
    pub keys: Vec<u32>,
}

#[derive(Debug, Clone, Default)]
pub struct SegmentsFile {
    pub segments: Vec<SegmentSpec>,
    pub first_write_after_ns: Option<u64>,
    pub expected_missing: Option<ExpectedMissing>,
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
            // v7 requires an explicit rule on every segment (review M1).
            let Json::Obj(_) = value else {
                return Err(format!(
                    "segment {name:?} must be an object with start_ns, end_ns and rule"
                ));
            };
            let start_ns = value
                .get("start_ns")
                .and_then(Json::as_u64)
                .ok_or_else(|| format!("segment {name:?} start_ns must be an integer"))?;
            let end_ns = value
                .get("end_ns")
                .and_then(Json::as_u64)
                .ok_or_else(|| format!("segment {name:?} end_ns must be an integer"))?;
            if end_ns < start_ns {
                return Err(format!(
                    "segment {name:?} ends before it starts ({start_ns}..{end_ns})"
                ));
            }
            let rule_name = value
                .get("rule")
                .and_then(Json::as_str)
                .ok_or_else(|| format!("segment {name:?} rule is required (save or nosave)"))?;
            let rule = SegmentRule::from_name(rule_name)
                .ok_or_else(|| format!("segment {name:?} rule must be save or nosave"))?;
            segments.push(SegmentSpec {
                name: name.clone(),
                start_ns,
                end_ns,
                rule,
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
        let expected_missing = match doc.get("expected_missing") {
            None | Some(Json::Null) => None,
            Some(Json::Obj(_)) => {
                let object = doc.get("expected_missing").expect("checked above");
                let after_ns = object
                    .get("after_ns")
                    .and_then(Json::as_u64)
                    .ok_or_else(|| "expected_missing.after_ns must be an integer".to_string())?;
                let Json::Arr(items) = object
                    .get("keys")
                    .ok_or_else(|| "expected_missing.keys is required".to_string())?
                else {
                    return Err("expected_missing.keys must be an array".to_string());
                };
                let mut keys = Vec::with_capacity(items.len());
                for item in items {
                    let key = item.as_u64().ok_or_else(|| {
                        "expected_missing.keys entries must be key indices".to_string()
                    })?;
                    if key > u64::from(KEY_INDEX_MASK) {
                        return Err(format!(
                            "expected_missing key {key} is wider than the 24-bit key index"
                        ));
                    }
                    keys.push(key as u32);
                }
                Some(ExpectedMissing { after_ns, keys })
            }
            Some(_) => return Err("expected_missing must be an object".to_string()),
        };
        Ok(Self {
            segments,
            first_write_after_ns: optional_u64("first_write_after_ns")?,
            expected_missing,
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
    /// The v7 `max_window_rule` max for this segment's rule:
    /// - `save`: `reply >= start && send < end`;
    /// - `nosave`: `send >= start && reply < end`.
    ///
    /// `None` for the open loop, whose bin offset is the due time, not the
    /// send time.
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

struct Acc {
    count: u64,
    latency: Histogram,
    overlap_latency: Histogram,
    over_threshold: u64,
}

/// The pure streaming classifier. The live run pushes exact nanosecond
/// latencies; `aggregate` pushes the microsecond values from the file.
pub struct Classifier<'a> {
    segments: &'a SegmentsFile,
    anchor_mono_ns: u64,
    closed_loop: bool,
    accs: Vec<Acc>,
    reply_errors: u64,
    expected_missing: u64,
    first_by_key: BTreeMap<u32, (u64, u64)>,
}

impl<'a> Classifier<'a> {
    pub fn new(segments: &'a SegmentsFile, anchor_mono_ns: u64, closed_loop: bool) -> Self {
        let accs = segments
            .segments
            .iter()
            .map(|_| Acc {
                count: 0,
                latency: Histogram::new(),
                overlap_latency: Histogram::new(),
                over_threshold: 0,
            })
            .collect();
        Self {
            segments,
            anchor_mono_ns,
            closed_loop,
            accs,
            reply_errors: 0,
            expected_missing: 0,
            first_by_key: BTreeMap::new(),
        }
    }

    /// Push one record. `latency_ns` is the exact latency when the caller has
    /// it (live run), or `latency_us * 1000` for an offline read.
    pub fn push(&mut self, record: &RequestRecord, latency_ns: u64) {
        if record.is_reply_error() {
            self.reply_errors += 1;
        }
        if record.was_expected_missing() {
            self.expected_missing += 1;
        }
        let send_abs = self.anchor_mono_ns.saturating_add(record.offset_ns);
        let reply_abs = send_abs.saturating_add(latency_ns);

        for (index, spec) in self.segments.segments.iter().enumerate() {
            let acc = &mut self.accs[index];
            // Count/throughput/p50/p99/max use the bin offset (send time for
            // the closed loop, due time for the open loop).
            if send_abs >= spec.start_ns && send_abs < spec.end_ns {
                acc.count += 1;
                acc.latency.record(latency_ns);
            }
            // The v7 max-window rule is per segment (review M1/L8).
            let in_rule = match spec.rule {
                SegmentRule::Save => reply_abs >= spec.start_ns && send_abs < spec.end_ns,
                SegmentRule::Nosave => send_abs >= spec.start_ns && reply_abs < spec.end_ns,
            };
            if in_rule
                && self
                    .segments
                    .over_threshold_ns
                    .is_some_and(|threshold| latency_ns > threshold)
            {
                acc.over_threshold += 1;
            }
            if self.closed_loop && in_rule {
                acc.overlap_latency.record(latency_ns);
            }
        }

        if self.closed_loop
            && record.is_write()
            && !record.is_new_key()
            && !record.is_reply_error()
            && let Some(after) = self.segments.first_write_after_ns
            && send_abs >= after
        {
            let entry = self
                .first_by_key
                .entry(record.key_index)
                .or_insert((send_abs, latency_ns));
            if send_abs < entry.0 {
                *entry = (send_abs, latency_ns);
            }
        }
    }

    pub fn finish(self) -> Aggregate {
        let stats: Vec<SegmentStats> = self
            .segments
            .segments
            .iter()
            .zip(self.accs.iter())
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
                    max_overlap_ms: if self.closed_loop {
                        Some(acc.overlap_latency.max_ms())
                    } else {
                        None
                    },
                    over_threshold_count: self
                        .segments
                        .over_threshold_ns
                        .map(|_| acc.over_threshold),
                }
            })
            .collect();

        let first_write = if self.closed_loop {
            self.segments.first_write_after_ns.map(|_| {
                let per_key: Vec<FirstWrite> = self
                    .first_by_key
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
            reply_errors: self.reply_errors,
            expected_missing: self.expected_missing,
        }
    }
}

/// Classify an in-memory slice with quantised microsecond latencies. The live
/// run uses [`Classifier`] directly so it can use exact nanoseconds.
pub fn classify(
    records: &[RequestRecord],
    segments: &SegmentsFile,
    anchor_mono_ns: u64,
    closed_loop: bool,
) -> Aggregate {
    let mut classifier = Classifier::new(segments, anchor_mono_ns, closed_loop);
    for record in records {
        classifier.push(record, u64::from(record.latency_us) * 1_000);
    }
    classifier.finish()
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

/// Stream every record in `path` through `visit`, with bounded memory.
pub fn for_each_record<F: FnMut(RequestRecord)>(path: &Path, mut visit: F) -> Result<u64, String> {
    let file = File::open(path).map_err(|e| format!("open {}: {e}", path.display()))?;
    let mut reader = BufReader::with_capacity(STREAM_BUFFER_BYTES, file);
    let mut bytes = [0u8; ENTRY_BYTES];
    let mut count = 0u64;
    while read_exact_or_eof(&mut reader, &mut bytes)? {
        visit(RequestRecord::decode(&bytes));
        count += 1;
    }
    Ok(count)
}

/// Classify a records file offline, streaming it.
pub fn classify_file(
    path: &Path,
    segments: &SegmentsFile,
    anchor_mono_ns: u64,
    closed_loop: bool,
) -> Result<Aggregate, String> {
    let mut classifier = Classifier::new(segments, anchor_mono_ns, closed_loop);
    for_each_record(path, |record| {
        classifier.push(&record, u64::from(record.latency_us) * 1_000);
    })?;
    Ok(classifier.finish())
}

/// Write the records file atomically and return its sha256 (hex).
pub fn write_records(path: &Path, records: &[RequestRecord]) -> Result<String, String> {
    let mut writer = RecordWriter::create(path)?;
    for record in records {
        writer.push(record)?;
    }
    writer.finish()
}

/// Read a records file written by [`write_records`].
pub fn read_records(path: &Path) -> Result<Vec<RequestRecord>, String> {
    let mut records = Vec::new();
    for_each_record(path, |record| records.push(record))?;
    Ok(records)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fileio;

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
    fn raw_entries_round_trip_and_mask_the_key() {
        let entry = RawEntry {
            offset_ns: 0x0102_0304_0506_0708,
            latency_ns: 0x1122_3344_5566_7788,
            key_index: u32::MAX,
            flags: FLAG_WRITE,
            code: CODE_NIL,
        };
        let bytes = entry.encode();
        assert_eq!(bytes.len(), RAW_ENTRY_BYTES);
        let decoded = RawEntry::decode(&bytes);
        assert_eq!(decoded.offset_ns, entry.offset_ns);
        assert_eq!(decoded.latency_ns, entry.latency_ns);
        assert_eq!(decoded.key_index, KEY_INDEX_MASK);
        assert_eq!(decoded.flags, FLAG_WRITE);
        assert_eq!(decoded.code, CODE_NIL);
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
    fn latency_rounds_to_the_nearest_microsecond() {
        assert_eq!(latency_us_from_ns(0), 0);
        assert_eq!(latency_us_from_ns(499), 0);
        assert_eq!(latency_us_from_ns(500), 1);
        assert_eq!(latency_us_from_ns(1_499), 1);
        assert_eq!(latency_us_from_ns(1_500), 2);
        assert_eq!(latency_us_from_ns(1_999), 2);
    }

    #[test]
    fn parses_rules_and_expected_missing() {
        let text = r#"{"segments":{
            "nosave":{"rule":"nosave","start_ns":100,"end_ns":200},
            "save":{"rule":"save","start_ns":200,"end_ns":300}},
            "first_write_after_ns":250,
            "expected_missing":{"after_ns":400,"keys":[0,3]}}"#;
        let file = SegmentsFile::parse(text).unwrap();
        assert_eq!(file.segments.len(), 2);
        assert_eq!(file.segments[0].name, "nosave");
        assert_eq!(file.segments[0].rule, SegmentRule::Nosave);
        assert_eq!(file.segments[1].rule, SegmentRule::Save);
        assert_eq!(file.first_write_after_ns, Some(250));
        let missing = file.expected_missing.expect("expected missing");
        assert_eq!(missing.after_ns, 400);
        assert_eq!(missing.keys, vec![0, 3]);
        assert_eq!(file.over_threshold_ns, None);
    }

    #[test]
    fn rejects_bad_segments() {
        assert!(SegmentsFile::parse("{}").is_err());
        assert!(SegmentsFile::parse(r#"{"segments":{}}"#).is_err());
        // The old array form has no rule and is refused.
        assert!(SegmentsFile::parse(r#"{"segments":{"a":[1,2]}}"#).is_err());
        assert!(
            SegmentsFile::parse(r#"{"segments":{"a":{"start_ns":1,"end_ns":2}}}"#).is_err(),
            "a missing rule must be refused"
        );
        assert!(
            SegmentsFile::parse(r#"{"segments":{"a":{"rule":"other","start_ns":1,"end_ns":2}}}"#)
                .is_err()
        );
        assert!(
            SegmentsFile::parse(
                r#"{"segments":{"a":{"rule":"save","start_ns":300,"end_ns":200}}}"#
            )
            .is_err()
        );
        assert!(
            SegmentsFile::parse(
                r#"{"segments":{"a":{"rule":"save","start_ns":1,"end_ns":2}},"expected_missing":{"after_ns":-1,"keys":[0]}}"#
            )
            .is_err()
        );
        // expected_missing.keys is required.
        assert!(
            SegmentsFile::parse(
                r#"{"segments":{"a":{"rule":"save","start_ns":1,"end_ns":2}},"expected_missing":{"after_ns":3}}"#
            )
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

    fn two_segments() -> SegmentsFile {
        SegmentsFile {
            segments: vec![
                SegmentSpec {
                    name: "nosave".to_string(),
                    start_ns: 1_000,
                    end_ns: 2_000,
                    rule: SegmentRule::Nosave,
                },
                SegmentSpec {
                    name: "save".to_string(),
                    start_ns: 2_000,
                    end_ns: 3_000,
                    rule: SegmentRule::Save,
                },
            ],
            first_write_after_ns: Some(2_000),
            expected_missing: None,
            over_threshold_ns: Some(1_000_000),
        }
    }

    #[test]
    fn classifies_by_bin_offset_and_first_write() {
        let segments = two_segments();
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
        assert_eq!(agg.segments[1].max_ms, 2.0);
        assert_eq!(agg.segments[1].over_threshold_count, Some(1));
    }

    #[test]
    fn save_and_nosave_overlap_rules_are_asymmetric() {
        let segments = SegmentsFile {
            segments: vec![
                SegmentSpec {
                    name: "nosave".to_string(),
                    start_ns: 1_000_000,
                    end_ns: 2_000_000,
                    rule: SegmentRule::Nosave,
                },
                SegmentSpec {
                    name: "save".to_string(),
                    start_ns: 2_000_000,
                    end_ns: 3_000_000,
                    rule: SegmentRule::Save,
                },
            ],
            first_write_after_ns: None,
            expected_missing: None,
            over_threshold_ns: None,
        };
        // Sent inside nosave, replied after nosave ends (and inside save):
        // it belongs to nosave by count, but to save by the save overlap rule.
        let records = vec![record(1_900_000, 500, 0, 0)];
        let agg = classify(&records, &segments, 0, true);
        assert_eq!(agg.segments[0].count, 1);
        assert_eq!(agg.segments[0].max_overlap_ms, Some(0.0));
        assert_eq!(agg.segments[1].count, 0);
        assert_eq!(agg.segments[1].max_overlap_ms, Some(0.5));

        // Sent inside save, replied after save ends: the save rule has no
        // upper bound on the reply, so it is included with its full latency.
        let records = vec![record(2_500_000, 500, 0, 0)];
        let agg = classify(&records, &segments, 0, true);
        assert_eq!(agg.segments[1].count, 1);
        assert_eq!(agg.segments[1].max_overlap_ms, Some(0.5));

        // Sent inside save, replied inside save: belongs to save by both.
        let records = vec![record(2_500_000, 10, 0, 0)];
        let agg = classify(&records, &segments, 0, true);
        assert_eq!(agg.segments[1].max_overlap_ms, Some(0.01));

        // The nosave rule only counts a reply that lands before its end, so
        // the same in-flight request is excluded from the nosave max.
        let records = vec![record(1_950_000, 20, 0, 0)];
        let agg = classify(&records, &segments, 0, true);
        assert_eq!(agg.segments[0].max_overlap_ms, Some(0.02));
    }

    #[test]
    fn over_threshold_uses_the_segment_rule_not_only_the_bin() {
        let mut segments = two_segments();
        segments.over_threshold_ns = Some(100_000); // 100 us
        // Sent in nosave (1.9 ms) but replied in save: not in the nosave bin;
        // it is in the save rule and over threshold there.
        let records = vec![record(1_900, 500, 0, 0)];
        let agg = classify(&records, &segments, 0, true);
        assert_eq!(agg.segments[0].over_threshold_count, Some(0));
        assert_eq!(agg.segments[1].over_threshold_count, Some(1));
    }

    #[test]
    fn overlap_max_counts_in_flight_save_requests() {
        let segments = SegmentsFile {
            segments: vec![SegmentSpec {
                name: "save".to_string(),
                start_ns: 2_000,
                end_ns: 3_000,
                rule: SegmentRule::Save,
            }],
            first_write_after_ns: None,
            expected_missing: None,
            over_threshold_ns: None,
        };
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
                rule: SegmentRule::Save,
            }],
            first_write_after_ns: Some(0),
            expected_missing: None,
            over_threshold_ns: None,
        };
        let records = vec![record(10, 20, 0, FLAG_WRITE)];
        let agg = classify(&records, &segments, 0, false);
        assert_eq!(agg.segments[0].max_overlap_ms, None);
        assert!(agg.first_write.is_none());
    }

    #[test]
    fn the_classifier_uses_exact_ns_for_boundaries_and_rounds_the_file() {
        // 1_499 ns rounds to 1 us in the records file but is kept exactly
        // online. A boundary at 10_750 ns separates the two answers.
        let segments = SegmentsFile {
            segments: vec![SegmentSpec {
                name: "save".to_string(),
                start_ns: 10_750,
                end_ns: 1_000_000,
                rule: SegmentRule::Save,
            }],
            first_write_after_ns: None,
            expected_missing: None,
            over_threshold_ns: None,
        };
        assert_eq!(latency_us_from_ns(1_499), 1);
        let record = record(9_500, latency_us_from_ns(1_499), 0, 0);
        let mut online = Classifier::new(&segments, 0, true);
        online.push(&record, 1_499);
        let online = online.finish();
        assert_eq!(online.segments[0].max_overlap_ms, Some(0.001499));
        let offline = classify(&[record], &segments, 0, true);
        assert_eq!(offline.segments[0].max_overlap_ms, Some(0.0));
    }

    #[test]
    fn streaming_classifier_matches_the_slice_classifier() {
        let segments = two_segments();
        let records: Vec<RequestRecord> = (0..10_000u64)
            .map(|i| {
                record(
                    1_000 + i * 200,
                    (i % 50) as u32,
                    (i % 4) as u32,
                    if i % 10 == 0 { FLAG_WRITE } else { 0 },
                )
            })
            .collect();
        let slice = classify(&records, &segments, 0, true);
        let mut stream = Classifier::new(&segments, 0, true);
        for record in &records {
            stream.push(record, u64::from(record.latency_us) * 1_000);
        }
        let streamed = stream.finish();
        assert_eq!(slice.segments, streamed.segments);
        assert_eq!(slice.first_write, streamed.first_write);
    }

    #[test]
    fn records_file_round_trips_and_hashes() {
        let dir = fileio::scratch_dir("records").expect("scratch");
        let path = dir.join("records.bin");
        let records = vec![
            record(1, 2, 3, FLAG_WRITE),
            record(4, 5, 6, FLAG_REPLY_ERROR | FLAG_NEW_KEY),
        ];
        let sha = write_records(&path, &records).unwrap();
        assert_eq!(std::fs::metadata(&path).unwrap().len(), 32);
        assert_eq!(read_records(&path).unwrap(), records);
        assert_eq!(sha.len(), 64);
        let mut hash = sha256::Sha256::new();
        for record in &records {
            hash.update(&record.encode());
        }
        assert_eq!(sha256::hex_encode(&hash.finish()), sha);
        // A truncated file is refused.
        let bad = dir.join("bad.bin");
        std::fs::write(&bad, [0u8; 15]).unwrap();
        assert!(read_records(&bad).is_err());
    }

    #[test]
    fn shard_round_trip_is_streamed() {
        let dir = fileio::scratch_dir("shards").expect("scratch");
        let path = dir.join("shard.bin");
        let entries: Vec<RawEntry> = (0..1000u64)
            .map(|i| RawEntry {
                offset_ns: i * 10,
                latency_ns: i * 100,
                key_index: (i % 7) as u32,
                flags: 0,
                code: CODE_OK,
            })
            .collect();
        {
            let mut writer = ShardWriter::create(&path).unwrap();
            for entry in &entries {
                writer.push(entry).unwrap();
            }
            writer.finish().unwrap();
        }
        let mut reader = ShardReader::open(&path).unwrap();
        let mut seen = Vec::new();
        while let Some(entry) = reader.next_entry().unwrap() {
            seen.push(entry);
        }
        assert_eq!(seen, entries);
    }
}
