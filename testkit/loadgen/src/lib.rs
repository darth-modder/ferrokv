//! ADR-0010 (c) step 4e load generator.
//!
//! `loadgen` is a std-only RESP client with a closed loop (C connections x
//! pipeline P), an open loop (fixed rate, latency from the scheduled due
//! time), an HSCAN COUNT loop (G15 L_T), per-window HDR-style histograms and a
//! JSON summary. Measurement instants are CLOCK_MONOTONIC nanoseconds anchored
//! at start and paired with the kernel boot id; per-request records and the
//! driver-written segments file let `loadgen aggregate` re-derive the same
//! segment statistics offline. It has no crates.io dependencies; see
//! `README.md` for the workload spec and the files.
//!
//! Field names, hash values and set members come from the same functions as
//! `scripts/adr10_dataset.py` (gate-spec `common.dataset_shapes`), so an HSET
//! overwrites an existing field and an SADD never grows a set. The manifest's
//! test vectors are verified before the first request.

pub mod anchor;
pub mod attach;
pub mod hist;
pub mod hscan;
pub mod json;
pub mod records;
pub mod resp;
pub mod run;
pub mod sha256;
pub mod spec;
pub mod wire;

pub use anchor::Anchor;
pub use attach::{AttachReport, check_attach};
pub use hist::Histogram;
pub use hscan::{Calibration, calibrate as calibrate_hscan};
pub use records::{
    Aggregate, FirstWriteReport, RequestRecord, SegmentStats, SegmentsFile, classify, read_records,
    write_records,
};
pub use run::{Mode, RunConfig, StopReason, Summary, WindowStats, run};
pub use spec::{Cmd, Spec, hash_field, hash_value, hash_write_value, huge_payload, set_member};
pub use wire::{WireReport, payload as wire_payload};
