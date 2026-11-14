// UI RED `owned_object_send` (ADR-0010 (c) step 3-i fix2 / H1): `take_object`
// returns an `OwnedObject`, which may carry a marked (attached) table whose
// clone lives in this thread's TLS registry. It is `!Send` by design, so a
// taken value cannot be moved to another thread. With the former
// `unsafe impl Send for OwnedObject` restored this compiles, and the UI runner
// (which expects failure) fails.

pub fn send_a_taken_object(db: &mut keyspace::Db) {
    let obj = db.take_object(b"k").expect("present");
    std::thread::spawn(move || drop(obj));
}
