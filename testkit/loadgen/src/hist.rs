//! In-crate HDR-style latency histogram.
//!
//! Buckets are logarithmic with a fixed ratio of 1.01, so the value reported
//! for a bucket is at most 1% above any value that lands in it. That is the
//! "max error <= 1%" requirement of ADR-0010 step 4e. The first bucket starts
//! at 1 us; the last one tops out above 1000 s. Values are recorded in
//! nanoseconds; `max` is kept exactly.

/// Number of logarithmic buckets: 1 us * 1.01^2100 is about 1.2e12 ns
/// (1200 s), comfortably above any gate timeout.
pub const NBUCKETS: usize = 2100;

const MIN_NS: f64 = 1_000.0;
const RATIO: f64 = 1.01;

/// Upper bound, in ns, of bucket `index`. Bucket 0 is [0, 1010 ns].
pub fn bucket_upper_ns(index: usize) -> u64 {
    let upper = MIN_NS * RATIO.powi(index as i32 + 1);
    // Saturating cast; the table is bounded well below u64::MAX.
    if upper >= u64::MAX as f64 {
        u64::MAX
    } else {
        upper as u64
    }
}

/// Bucket index for a latency in nanoseconds.
pub fn bucket_index(ns: u64) -> usize {
    if ns as f64 <= MIN_NS {
        return 0;
    }
    let idx = ((ns as f64 / MIN_NS).ln() / RATIO.ln()).floor();
    if idx < 0.0 {
        0
    } else if idx >= (NBUCKETS - 1) as f64 {
        NBUCKETS - 1
    } else {
        idx as usize
    }
}

#[derive(Debug, Clone)]
pub struct Histogram {
    counts: Vec<u64>,
    count: u64,
    min_ns: u64,
    max_ns: u64,
    sum_ns: u128,
}

impl Default for Histogram {
    fn default() -> Self {
        Self::new()
    }
}

impl Histogram {
    pub fn new() -> Self {
        Self {
            counts: vec![0; NBUCKETS],
            count: 0,
            min_ns: u64::MAX,
            max_ns: 0,
            sum_ns: 0,
        }
    }

    pub fn record(&mut self, ns: u64) {
        let idx = bucket_index(ns);
        self.counts[idx] += 1;
        self.count += 1;
        self.min_ns = self.min_ns.min(ns);
        self.max_ns = self.max_ns.max(ns);
        self.sum_ns += u128::from(ns);
    }

    pub fn merge(&mut self, other: &Histogram) {
        if other.count == 0 {
            return;
        }
        for (dst, src) in self.counts.iter_mut().zip(other.counts.iter()) {
            *dst += *src;
        }
        self.count += other.count;
        self.min_ns = self.min_ns.min(other.min_ns);
        self.max_ns = self.max_ns.max(other.max_ns);
        self.sum_ns += other.sum_ns;
    }

    pub fn reset(&mut self) {
        self.counts.fill(0);
        self.count = 0;
        self.min_ns = u64::MAX;
        self.max_ns = 0;
        self.sum_ns = 0;
    }

    pub fn len(&self) -> u64 {
        self.count
    }

    pub fn is_empty(&self) -> bool {
        self.count == 0
    }

    pub fn min_ns(&self) -> u64 {
        if self.count == 0 { 0 } else { self.min_ns }
    }

    pub fn max_ns(&self) -> u64 {
        self.max_ns
    }

    pub fn mean_ns(&self) -> f64 {
        if self.count == 0 {
            0.0
        } else {
            self.sum_ns as f64 / self.count as f64
        }
    }

    /// Nearest-rank percentile in [0, 100]; returns the bucket upper bound in
    /// ns (so the reported value never understates a sample by more than the
    /// 1% bucket error; `max_ns` is exact for the 100th percentile).
    pub fn percentile_ns(&self, p: f64) -> u64 {
        if self.count == 0 {
            return 0;
        }
        let p = p.clamp(0.0, 100.0);
        if p >= 100.0 {
            return self.max_ns;
        }
        let rank = ((p / 100.0) * self.count as f64).ceil() as u64;
        let rank = rank.max(1).min(self.count);
        let mut cumulative = 0u64;
        for (idx, &c) in self.counts.iter().enumerate() {
            if c == 0 {
                continue;
            }
            cumulative += c;
            if cumulative >= rank {
                // The bucket upper bound never understates a sample, but it
                // can exceed the exact maximum when the max is the first
                // sample in its bucket. Cap at the exact max so a reported
                // percentile is never above the reported maximum.
                return bucket_upper_ns(idx).min(self.max_ns);
            }
        }
        self.max_ns
    }

    pub fn percentile_ms(&self, p: f64) -> f64 {
        self.percentile_ns(p) as f64 / 1_000_000.0
    }

    pub fn max_ms(&self) -> f64 {
        self.max_ns as f64 / 1_000_000.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn within_one_percent(reported: u64, actual: u64) -> bool {
        reported >= actual && (reported as f64) <= (actual as f64) * 1.01 + 1.0
    }

    #[test]
    fn percentiles_are_within_error_bound() {
        let mut h = Histogram::new();
        // A deterministic spread over 1 us .. 1 s.
        for i in 1..=100_000u64 {
            let ns = 1_000 + i * 10_000;
            h.record(ns);
        }
        for &p in &[50.0, 90.0, 99.0, 99.9] {
            let reported = h.percentile_ns(p);
            let rank = (((p / 100.0) * h.len() as f64).ceil() as u64).max(1);
            let actual = 1_000 + rank * 10_000;
            assert!(
                within_one_percent(reported, actual),
                "p{p}: reported {reported} actual {actual}"
            );
        }
        assert_eq!(h.percentile_ns(100.0), h.max_ns());
        assert_eq!(h.len(), 100_000);
    }

    #[test]
    fn single_value_percentile_has_bounded_error() {
        for &ns in &[1_010u64, 12_345, 999_999, 123_456_789, 9_876_543_210] {
            let mut h = Histogram::new();
            h.record(ns);
            assert!(within_one_percent(h.percentile_ns(50.0), ns), "{ns}");
            assert!(within_one_percent(h.percentile_ns(99.9), ns), "{ns}");
            assert_eq!(h.max_ns(), ns);
        }
    }

    #[test]
    fn percentile_never_exceeds_the_exact_max() {
        for &ns in &[1_010u64, 12_345, 999_999, 123_456_789, 9_876_543_210] {
            let mut h = Histogram::new();
            h.record(ns);
            for &p in &[50.0, 90.0, 99.0, 99.9, 100.0] {
                assert!(
                    h.percentile_ns(p) <= h.max_ns(),
                    "p{p}: percentile {} above max {} for {ns}",
                    h.percentile_ns(p),
                    h.max_ns()
                );
            }
        }
    }

    #[test]
    fn merge_is_count_additive_and_windowed_merges_match() {
        let mut a = Histogram::new();
        let mut b = Histogram::new();
        for i in 0..1000 {
            a.record(1_000 + i);
            b.record(50_000 + i);
        }
        let mut merged = a.clone();
        merged.merge(&b);
        assert_eq!(merged.len(), 2000);
        assert_eq!(merged.max_ns(), b.max_ns());
        assert_eq!(merged.percentile_ns(100.0), b.max_ns());
    }

    #[test]
    fn reset_clears_everything() {
        let mut h = Histogram::new();
        h.record(42);
        h.reset();
        assert!(h.is_empty());
        assert_eq!(h.max_ns(), 0);
        assert_eq!(h.percentile_ns(99.0), 0);
    }
}
