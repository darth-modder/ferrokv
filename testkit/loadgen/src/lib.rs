//! ADR-0010 (c) step 4e load generator.
//!
//! `loadgen` is a std-only RESP client with a closed loop (C connections x
//! pipeline P) and an open loop (fixed rate, latency from the scheduled due
//! time), per-window HDR-style histograms and a JSON summary. It has no
//! crates.io dependencies; see `README.md` for the workload spec.

pub mod hist;
pub mod json;
pub mod resp;
pub mod run;
pub mod spec;

pub use hist::Histogram;
pub use run::{Mode, RunConfig, Summary, WindowStats, run};
pub use spec::Spec;
