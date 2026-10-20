//! Test-only crate: differential tests (`tests/oracle.rs`) and a micro-benchmark
//! (`examples/lp_bench.rs`) that compare `encodings` with Valkey 9.1.2's own C listpack,
//! vendored in `oracle/` and compiled by `build.rs`. It is `publish = false` and nothing
//! depends on it, so the C code and the `cc` build dependency never reach `keyspace` or the
//! server, not even through feature unification.

/// Record of every allocation request size the Rust listpack makes on this thread, compared
/// with the C oracle's trace to prove exact growth. Armed per thread by [`trace::reset`]; the
/// `encodings` crate itself keeps no trace.
pub mod trace {
    use std::cell::RefCell;
    thread_local! { static T: RefCell<Vec<usize>> = const { RefCell::new(Vec::new()) }; }
    fn push(n: usize) {
        T.with(|t| t.borrow_mut().push(n));
    }
    /// Arm tracing on this thread and clear the record.
    pub fn reset() {
        encodings::listpack::set_alloc_trace_hook(Some(push));
        T.with(|t| t.borrow_mut().clear());
    }
    pub fn take() -> Vec<usize> {
        T.with(|t| t.borrow().clone())
    }
}
