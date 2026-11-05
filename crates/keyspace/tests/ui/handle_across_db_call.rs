// UI RED `handle_across_db_call` (ADR-0010 (c) Appendix A, step 1a; §2.5 I14):
// goes through the real path (`HashWrite::table`, which is the sole mint for
// `TableMut` and therefore for every `chain_mut`/`EntryMut` below it), then a
// `Db` call. While the minted handle is live the `Db` is mutably borrowed, so
// the second `Db` call cannot compile. (`drop(tm)` anchors the borrow past the
// call; every deeper handle borrows through the same witness, adding no new
// borrow edges.)
use keyspace::hash::HashWriteLookup;
use keyspace::KvStore;

fn hold_across_db_call() {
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
    let mut tm = hw.table();
    // The deepest handles: a chain witness minted from the `TableMut`, and a
    // bucket handle derived from that chain. All borrow (transitively) through
    // the same witness, so the `Db` below is still mutably borrowed.
    let mut cm = unsafe { encodings::hashtable::chain_mut(&mut tm, 0, 0) };
    let _b = cm.root();
    // ERROR[E0499]: `db` is still mutably borrowed through `hw`/`tm`/`cm`.
    let _ = db.lookup_hash_write_unless_due(b"h", |_| false);
    drop(cm);
    drop(tm);
}
