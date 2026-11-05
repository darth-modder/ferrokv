// UI RED `write_held` (ADR-0010 (c) Appendix A, step 1a; §2.5 I14, M2
// isolation): goes through the real path (`HashWrite::table`, which is the
// sole mint for `TableMut` and therefore for every `chain_mut`/`EntryMut`
// below it), then tries to drop the write handle itself while the deepest
// handles are live. Unlike `handle_across_db_call` no second `Db` call (and
// no `Drop`-carrying `ObjWrite`) is involved: this isolates the transitive
// borrow edge `hw -> tm -> cm`.
use keyspace::hash::HashWriteLookup;
use keyspace::KvStore;

fn drop_write_while_handle_live() {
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
    // bucket handle derived from that chain. Both borrow (transitively)
    // through `hw`, so moving `hw` cannot compile.
    let mut cm = unsafe { encodings::hashtable::chain_mut(&mut tm, 0, 0) };
    let _b = cm.root();
    // ERROR: `hw` is still mutably borrowed through `tm`/`cm`.
    drop(hw);
    drop(cm);
    drop(tm);
}
