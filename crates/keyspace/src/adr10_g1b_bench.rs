//! ADR-0010 (c) step 4e-2b: the G1b in-process attach bench.
//!
//! `ADR10_G1B_KEYS` tables of ~65 KiB hashes are built, then `Db::start_snapshot_run`
//! attaches them in one burst. The bench times the burst (the value the server
//! reports as `snapshot_last_attach_us`) and reads `attached_clone_count()` (the
//! value the server reports as `snapshot_last_clones_attached`). It prints one
//! JSON line and is `#[ignore]`, run explicitly in release by
//! `scripts/adr10-4e2b.sh`. At full scale `--keys 16000` is the gate count; the
//! laptop passes a reduced count so 1 GiB is never allocated here.
#![allow(clippy::disallowed_methods)] // FUNNEL TEST: direct start-of-save attach for the G1b burst.

use crate::snapshot_stream::SinkRecord;
use crate::{
    BlobFormat, CloneRecord, DEFAULT_CLONE_MAX_BYTES, Db, Record, SnapshotSink,
    attached_clone_count, reset_snapshot_metrics,
};
use encodings::hashtable::view;
use std::time::Instant;

/// A clone-capable sink that retains the attach batch and writes nothing. Retaining
/// the batch keeps every `Arc<CloneInbox>` alive for the measured burst.
struct CloneCountSink {
    batches: Vec<Vec<CloneRecord>>,
}

impl CloneCountSink {
    fn new() -> Self {
        Self {
            batches: Vec::new(),
        }
    }
}

impl SnapshotSink for CloneCountSink {
    fn record(&mut self, _record: Record) {}
    fn supports_clones(&self) -> bool {
        true
    }
    fn record_clones(&mut self, batch: Vec<CloneRecord>) -> Result<(), Vec<CloneRecord>> {
        self.batches.push(batch);
        Ok(())
    }
    fn blob_format(&self) -> BlobFormat {
        BlobFormat::Plain
    }
    fn record_raw(
        &mut self,
        _db: u32,
        _key: &[u8],
        _value: crate::ValueRef<'_>,
        _expire: Option<i64>,
    ) -> SinkRecord {
        SinkRecord::Admitted
    }
}

fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .filter(|s| !s.is_empty())
        .map(|s| s.parse().expect("integer env value"))
        .unwrap_or(default)
}

fn mem_available() -> Option<u64> {
    let info = std::fs::read_to_string("/proc/meminfo").ok()?;
    let kb = info.lines().find_map(|s| {
        s.strip_prefix("MemAvailable:")?
            .split_whitespace()
            .next()?
            .parse::<u64>()
            .ok()
    })?;
    Some(kb * 1024)
}

#[test]
#[ignore = "ADR-0010 (c) 4e-2b G1b attach burst bench; run explicitly in release"]
fn g1b_attach_bench() {
    // ~65 KiB hash: 72 fields x 1 KiB, well over the 64 KiB clone threshold.
    const FIELDS: usize = 72;
    const VALUE_BYTES: usize = 1024;
    let keys = env_usize("ADR10_G1B_KEYS", 16_000);
    assert!(keys > 0, "G1b needs at least one key");
    let expected_bytes = keys.saturating_mul(FIELDS * VALUE_BYTES);
    if let Some(avail) = mem_available() {
        assert!(
            avail > expected_bytes as u64 + 300 * 1024 * 1024,
            "G1b: {keys} keys need ~{expected_bytes} B plus headroom; MemAvailable {avail} B"
        );
    }

    let mut db = Db::new();
    let mut value = vec![b'v'; VALUE_BYTES];
    let build_start = Instant::now();
    for i in 0..keys {
        let key = format!("k{i:015}");
        debug_assert_eq!(key.len(), 16);
        let mut h = db.hash_create(key.as_bytes());
        for f in 0..FIELDS {
            value[..8].copy_from_slice(&(i as u64).to_le_bytes());
            value[8..12].copy_from_slice(&(f as u32).to_le_bytes());
            h.set(format!("f{f:07}").as_bytes(), &value, -1, false);
        }
    }
    let build_us = build_start.elapsed().as_micros();
    let memory = db.memory();

    reset_snapshot_metrics();
    let run = view::new_run();
    let sink = Box::new(CloneCountSink::new());
    let attach_start = Instant::now();
    db.start_snapshot_run(sink, DEFAULT_CLONE_MAX_BYTES, &run);
    let attach_us = attach_start.elapsed().as_micros();
    let attached = attached_clone_count();

    // Cleanup: abort the run (unmarks every clone) before dropping the Db.
    view::abort_run(run.id());
    let open_after = view::open_count();

    let out = format!(
        "{{\"schema\":\"ferrokv.adr0010.4e2b.g1b.v1\",\"keys\":{keys},\"fields_per_key\":{FIELDS},\"value_bytes\":{VALUE_BYTES},\"build_us\":{build_us},\"snapshot_last_attach_us\":{attach_us},\"snapshot_last_clones_attached\":{attached},\"entry_bytes\":{},\"table_bytes\":{},\"open_after_abort\":{open_after}}}",
        memory.entry, memory.table
    );
    println!("ADR10_G1B {out}");
    if let Some(path) = std::env::var("ADR10_OUT").ok().filter(|s| !s.is_empty()) {
        std::fs::write(&path, format!("{out}\n")).expect("write g1b json");
    }
    assert_eq!(
        attached as usize, keys,
        "G1b: every table must attach (snapshot_last_clones_attached)"
    );
    assert_eq!(open_after, 0, "G1b: abort_run clears every clone");
}
