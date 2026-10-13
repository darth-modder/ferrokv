use std::time::Duration;

pub(super) fn is_due(deadline_ms: i64, now_ms: i64) -> bool {
    deadline_ms <= now_ms
}

pub(super) fn cycle_budget(slow: bool) -> Duration {
    if slow {
        Duration::from_millis(5)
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
}
