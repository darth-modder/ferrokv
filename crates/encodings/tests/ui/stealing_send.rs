// UI RED `stealing_send` (ADR-0010 (c) Appendix A, step 1a): `Stealing` is
// `!Send`, so a stolen allocation can never cross threads except through the
// step-1e `EntryBox` handoff.
fn assert_send<T: Send>() {}

fn leak() {
    // ERROR[E0277]: `Stealing` cannot be sent between threads.
    assert_send::<encodings::hashtable::Stealing<'static>>();
}
