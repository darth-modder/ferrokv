pub(super) fn releasable_end(held: &[(usize, u64)], fsynced_offset: u64, written: usize) -> usize {
    held.iter()
        .filter(|(_, offset)| *offset <= fsynced_offset)
        .map(|(end, _)| *end)
        .max()
        .unwrap_or(written)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replies_wait_for_their_fsynced_offset() {
        let held = [(10, 4), (20, 8)];
        assert_eq!(releasable_end(&held, 4, 0), 10);
        assert_eq!(releasable_end(&held, 3, 0), 0);
        assert_eq!(releasable_end(&held, 8, 10), 20);
    }
}
