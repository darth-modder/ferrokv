// UI RED `wait_with_live_handle` (ADR-0010 (c) §2.5 I14 / step 2b H1): the
// over-cap wait API must not be a public safe pump entry. A caller can legally
// hold a `HashWrite` (and the `&mut Db` it borrows) while obtaining the sink's
// `HardWaitHandle`; `wait_not_hard_blocked` pumps the attached tables, so it is
// `pub(crate)` and downstream code cannot call it at all.
use keyspace::hash::HashWriteLookup;
use keyspace::KvStore;

fn wait_with_live_handle() {
    let mut store = KvStore::new();
    let db = store.db(0).unwrap();
    let obj = keyspace::hash::new_hashtable_hash(0);
    let (ty, enc, ptr) = (obj.ty(), obj.enc(), obj.as_ptr());
    std::mem::forget(obj);
    unsafe { db.set_object(b"h", ty, enc, ptr, None) };
    let mut hw = match db.lookup_hash_write_unless_due(b"h", |_| false) {
        HashWriteLookup::Hash(hw) => hw,
        _ => panic!("hash missing"),
    };
    let _tm = hw.table();
    let path = std::env::temp_dir().join("ferrokv-ui-wait-with-live-handle.rdb");
    let counts = [(0usize, 0usize); 16];
    let (sink, _handle) =
        keyspace::snapshot_stream::writer_rdb_with_cap(&path, 1 << 20, 1024, counts, None)
            .expect("writer");
    let wait = sink.hard_wait_handle().expect("a wait handle");
    // ERROR[E0624]: `wait_not_hard_blocked` is `pub(crate)`: a live write handle
    // cannot reach the pumping wait API from a downstream crate.
    let _ = wait.wait_not_hard_blocked();
}
