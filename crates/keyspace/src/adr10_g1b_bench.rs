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
#[cfg(feature = "snapshot-thread")]
use std::sync::Arc;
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

/// The cgroup memory limit of the current process (`memory.max` on cgroup v2,
/// `memory.limit_in_bytes` on v1). `None` when the limit is absent or `max`.
///
/// The guard must read the memory scope this process actually runs under
/// (`systemd-run -p MemoryMax=...`), not the host's `/proc/meminfo`: a host with
/// gigabytes free still OOMs a 2.5 GiB cgroup. Linux only; elsewhere there is no
/// guard.
#[cfg(target_os = "linux")]
fn cgroup_memory_max() -> Option<u64> {
    let parse = |s: &str| -> Option<u64> {
        let s = s.trim();
        if s.is_empty() || s == "max" {
            None
        } else {
            s.parse().ok()
        }
    };
    // cgroup v2: `/proc/self/cgroup` line `0::/user.slice/...`; the file lives at
    // `/sys/fs/cgroup<path>/memory.max`.
    if let Ok(text) = std::fs::read_to_string("/proc/self/cgroup") {
        for line in text.lines() {
            let Some(path) = line.strip_prefix("0::") else {
                continue;
            };
            let file = format!("/sys/fs/cgroup{}/memory.max", path.trim());
            if let Ok(raw) = std::fs::read_to_string(&file)
                && let Some(limit) = parse(&raw)
            {
                return Some(limit);
            }
        }
    }
    // cgroup v1 fallback.
    std::fs::read_to_string("/sys/fs/cgroup/memory/memory.limit_in_bytes")
        .ok()
        .and_then(|raw| parse(&raw))
        .filter(|&v| v < (1u64 << 60))
}

#[cfg(not(target_os = "linux"))]
fn cgroup_memory_max() -> Option<u64> {
    None
}

fn refuse_over_cgroup(context: &str, need: u64) {
    if let Some(limit) = cgroup_memory_max() {
        assert!(
            need < limit,
            "{context}: needs ~{need} B plus headroom, cgroup memory.max is {limit} B",
        );
    }
}

#[test]
#[ignore = "ADR-0010 (c) 4e-2b G1b attach burst bench; run explicitly in release"]
fn g1b_attach_bench() {
    // `16k65k`: ~65 KiB hashes (65 fields x 1 KiB), 16,000 keys = 1 GiB at full
    // scale. The key names follow the spec layout.
    const FIELDS: usize = 65;
    const VALUE_BYTES: usize = 1024;
    let keys = env_usize("ADR10_G1B_KEYS", 16_000);
    assert!(keys > 0, "G1b needs at least one key");
    let expected_bytes = keys.saturating_mul(FIELDS * VALUE_BYTES);
    refuse_over_cgroup("G1b", expected_bytes as u64 + 300 * 1024 * 1024);

    let mut db = Db::new();
    let mut value = vec![b'v'; VALUE_BYTES];
    let build_start = Instant::now();
    for i in 0..keys {
        let key = format!("adr10:hash:16k65k:{i}");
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

/// G1b, thread build: the start-of-save attach path of
/// [`Db::start_thread_snapshot_run`] (the snapshot-thread reader build). It is a
/// public keyspace entry point under the feature, so this test drives it
/// directly; the count is the same `snapshot_last_clones_attached` quantity.
#[cfg(feature = "snapshot-thread")]
#[test]
#[ignore = "ADR-0010 (c) 4e-2b G1b thread-build attach bench; run explicitly in release"]
fn g1b_thread_attach_bench() {
    const FIELDS: usize = 65;
    const VALUE_BYTES: usize = 1024;
    let keys = env_usize("ADR10_G1B_KEYS", 16_000);
    assert!(keys > 0, "G1b thread needs at least one key");
    let expected_bytes = keys.saturating_mul(FIELDS * VALUE_BYTES);
    refuse_over_cgroup("G1b thread", expected_bytes as u64 + 300 * 1024 * 1024);

    let mut db = Db::new();
    let mut value = vec![b'v'; VALUE_BYTES];
    let build_start = Instant::now();
    for i in 0..keys {
        let key = format!("adr10:hash:16k65k:{i}");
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
    let control = crate::snapshot_thread::ThreadControl::new(Box::new(CloneCountSink::new()));
    let _run = control.attach_run(view::new_run());
    let attach_start = Instant::now();
    let _view = db.start_thread_snapshot_run(Arc::clone(&control));
    let attach_us = attach_start.elapsed().as_micros();
    let attached = attached_clone_count();
    db.abort_thread_snapshot();
    let open_after = view::open_count();

    let out = format!(
        "{{\"schema\":\"ferrokv.adr0010.4e2b.g1b.v1\",\"build\":\"snapshot-thread\",\"keys\":{keys},\"fields_per_key\":{FIELDS},\"value_bytes\":{VALUE_BYTES},\"build_us\":{build_us},\"snapshot_last_attach_us\":{attach_us},\"snapshot_last_clones_attached\":{attached},\"entry_bytes\":{},\"table_bytes\":{},\"open_after_abort\":{open_after}}}",
        memory.entry, memory.table
    );
    println!("ADR10_G1B {out}");
    if let Some(path) = std::env::var("ADR10_OUT").ok().filter(|s| !s.is_empty()) {
        std::fs::write(&path, format!("{out}\n")).expect("write g1b thread json");
    }
    assert_eq!(
        attached as usize, keys,
        "G1b thread: every table must attach (snapshot_last_clones_attached)"
    );
    assert_eq!(open_after, 0, "G1b thread: abort clears every clone");
}
