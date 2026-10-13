use std::time::Duration;

pub(super) fn is_due(deadline_ms: i64, now_ms: i64) -> bool {
    deadline_ms <= now_ms
}

pub(super) fn cycle_budget(slow: bool) -> Duration {
    if slow {
        Duration::from_micros(25_000)
    } else {
        Duration::from_millis(1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expiry_deadline_is_inclusive() {
        assert!(is_due(10, 10));
        assert!(!is_due(11, 10));
    }

    #[test]
    fn expiry_cycle_budgets_match_valkey_hz_ten_defaults() {
        assert_eq!(cycle_budget(false), Duration::from_micros(1_000));
        assert_eq!(cycle_budget(true), Duration::from_micros(25_000));
    }
}
