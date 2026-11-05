// UI RED `raw_bucket_write` (ADR-0010 (c) Appendix A, step 1a): bucket fields are
// private to `mod bucket`, so a raw bucket write cannot compile. Writes go only
// through `BucketMut`.
use encodings::hashtable::Bucket;

fn poke(b: *mut Bucket) {
    unsafe {
        (*b).entries[0] = std::ptr::null_mut();
    }
}
