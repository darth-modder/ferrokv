// UI RED `pump_with_live_handle` (ADR-0010 (c) §2.5 I14 / step 2a-ii): the
// only safe pump entry is `KvStore::snapshot_pump(&mut self)`. A live
// `HashWrite` (and the `&mut Db` it borrows) on the same store means the store
// is still mutably borrowed by the write handle, so a second `&mut store` for
// the pump cannot compile.
use keyspace::hash::HashWriteLookup;
use keyspace::KvStore;

fn pump_with_live_handle() {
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
    // ERROR[E0499]: `store` is still mutably borrowed through `db`/`hw`, so the
    // pump's `&mut self` is a second mutable borrow.
    let _ = store.snapshot_pump(std::time::Instant::now());
}
