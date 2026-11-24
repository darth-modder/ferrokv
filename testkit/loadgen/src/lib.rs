//! ADR-0010 (c) step 4e load generator.
//!
//! `loadgen` is a std-only RESP client with a closed loop (C connections x
//! pipeline P) and an open loop (fixed rate, latency from the scheduled due
//! time), per-window HDR-style histograms and a JSON summary. It has no
//! crates.io dependencies; see `README.md` for the workload spec.
//!
//! Field names, hash values and set members come from the same functions as
//! `scripts/adr10_dataset.py` (gate-spec `common.dataset_shapes`), so an HSET
//! overwrites an existing field and an SADD never grows a set. The manifest's
//! test vectors are verified before the first request.

pub mod attach;
pub mod hist;
pub mod json;
pub mod resp;
pub mod run;
pub mod sha256;
pub mod spec;

pub use attach::{AttachReport, check_attach};
pub use hist::Histogram;
pub use run::{Mode, RunConfig, Summary, WindowStats, run};
pub use spec::{Spec, hash_field, hash_value, huge_payload, set_member};
