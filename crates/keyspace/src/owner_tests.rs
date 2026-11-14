//! ADR-0010 (c) step 3-i (MED-1): store-scoping unit pins that must run in
//! both builds (the clone-stream module is default-build only).
#![allow(clippy::disallowed_methods)] // FUNNEL TEST: proves the reader thread is refused by pump_in_wait.
use encodings::hashtable::view;

/// A6 / MED-1: `pump_in_wait` refuses to run on the `snapshot-traversal`
/// thread (the reader passes `None` to every gate wait, so it can never reach
/// the pump). This pins the always-on **canary**; the real invariant is the
/// role→`Option<Owner>` mapping in `snapshot_thread::pump_owner_for`, whose
/// unit test pins the reader's `None`.
///
/// Guard: the thread-name `assert!` at the top of `pump_in_wait`. With it
/// removed, the call returns normally and this test fails.
#[test]
fn snapshot_traversal_thread_is_refused() {
    let owner = view::new_owner();
    let outcome = std::thread::Builder::new()
        .name("snapshot-traversal".into())
        .spawn(move || std::panic::catch_unwind(|| unsafe { crate::pump_in_wait(owner) }))
        .expect("spawn the reader-named thread")
        .join()
        .expect("the reader thread itself must not abort");
    let message = match outcome {
        Ok(()) => panic!("pump_in_wait must refuse the snapshot-traversal thread"),
        Err(payload) => payload
            .downcast_ref::<&str>()
            .map(|s| (*s).to_string())
            .or_else(|| payload.downcast_ref::<String>().cloned())
            .unwrap_or_default(),
    };
    assert!(
        message.contains("snapshot traversal thread must never pump"),
        "the reader-never-pumps guard must fire: {message}"
    );
}
