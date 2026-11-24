//! The R9 attach-acceptance hook (`--check-attach`).
//!
//! Runs one dry BGSAVE on a FerroKV server and compares the engine's
//! `snapshot_last_clones_attached` with the layout's key count K. It reports
//! only: the minimal N raise for a `size_flag: attach_bound` layout is a
//! documented manual step at the R9 pilot, never an automatic action here.
//!
//! The counter may be absent from an older engine build; that is reported as
//! `field_present: false` rather than treated as a match.

use crate::resp::{Conn, Reply};
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

#[derive(Debug, Clone)]
pub struct AttachReport {
    pub expected: usize,
    pub attached: Option<u64>,
    pub field_present: bool,
    pub clones_open_max: Option<u64>,
    pub clone_done_us: Option<u64>,
    pub bgsave_status: Option<String>,
    pub polls: u64,
}

impl AttachReport {
    /// `Some(true/false)` only when the engine reported the counter.
    pub fn matched(&self) -> Option<bool> {
        self.attached.map(|a| a == self.expected as u64)
    }

    pub fn to_json(&self) -> String {
        let attached = match self.attached {
            Some(v) => v.to_string(),
            None => "null".to_string(),
        };
        let clones = match self.clones_open_max {
            Some(v) => v.to_string(),
            None => "null".to_string(),
        };
        let done = match self.clone_done_us {
            Some(v) => v.to_string(),
            None => "null".to_string(),
        };
        let status = match &self.bgsave_status {
            Some(s) => crate::json::escape(s),
            None => "null".to_string(),
        };
        let matched = match self.matched() {
            Some(true) => "true",
            Some(false) => "false",
            None => "null",
        };
        format!(
            "{{\"expected\":{},\"attached\":{},\"field_present\":{},\"match\":{},\"clones_open_max\":{},\"snapshot_clone_done_us\":{},\"rdb_last_bgsave_status\":{},\"polls\":{}}}",
            self.expected, attached, self.field_present, matched, clones, done, status, self.polls
        )
    }
}

fn parse_info(text: &str) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    for line in text.lines() {
        if line.starts_with('#') || line.is_empty() {
            continue;
        }
        if let Some((key, value)) = line.split_once(':') {
            out.insert(key.to_string(), value.to_string());
        }
    }
    out
}

fn info_reply(conn: &mut Conn) -> Result<String, String> {
    let reply = conn
        .round_trip(&[b"INFO", b"persistence"])
        .map_err(|e| format!("INFO persistence: {e}"))?;
    match reply {
        Reply::Bulk(Some(bytes)) => Ok(String::from_utf8_lossy(&bytes).into_owned()),
        Reply::Bulk(None) => Ok(String::new()),
        Reply::Error(e) => Err(format!("INFO persistence: {}", String::from_utf8_lossy(&e))),
        other => Err(format!("INFO persistence: unexpected reply {other:?}")),
    }
}

/// Run one dry BGSAVE and collect the attach counters.
pub fn check_attach(
    addr: &str,
    expected: usize,
    timeout: Duration,
) -> Result<AttachReport, String> {
    let mut conn = Conn::connect(addr).map_err(|e| format!("connect {addr}: {e}"))?;
    conn.set_read_timeout(Some(timeout))
        .map_err(|e| format!("set_read_timeout: {e}"))?;
    let reply = conn
        .round_trip(&[b"BGSAVE"])
        .map_err(|e| format!("BGSAVE: {e}"))?;
    if let Some(text) = reply.error_text() {
        return Err(format!("BGSAVE: {text}"));
    }

    let start = Instant::now();
    let mut report = AttachReport {
        expected,
        attached: None,
        field_present: false,
        clones_open_max: None,
        clone_done_us: None,
        bgsave_status: None,
        polls: 0,
    };
    loop {
        let map = parse_info(&info_reply(&mut conn)?);
        report.polls += 1;
        if let Some(value) = map.get("snapshot_last_clones_attached") {
            report.field_present = true;
            report.attached = value.parse().ok();
        }
        if let Some(value) = map
            .get("snapshot_clones_open")
            .and_then(|v| v.parse::<u64>().ok())
        {
            report.clones_open_max = Some(report.clones_open_max.unwrap_or(0).max(value));
        }
        if let Some(value) = map.get("snapshot_clone_done_us") {
            report.clone_done_us = value.parse().ok();
        }
        if let Some(value) = map.get("rdb_last_bgsave_status") {
            report.bgsave_status = Some(value.clone());
        }
        let in_progress = map.get("rdb_bgsave_in_progress").is_some_and(|v| v == "1");
        let clone_done_seen = report.clone_done_us.is_some_and(|v| v > 0);
        let attached_seen = report.field_present;
        if !in_progress
            && (clone_done_seen || attached_seen || start.elapsed() >= Duration::from_millis(200))
        {
            break;
        }
        if start.elapsed() >= timeout {
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    Ok(report)
}
