//! `DEBUG DIGEST` and `DEBUG DIGEST-VALUE`: the dataset digests of Valkey's debug.c.
use super::sha1::{Sha1, sha1};
use super::*;

// port of valkey-9.1.2 debug.c:xorDigest
pub(super) fn xor_digest(digest: &mut [u8; 20], data: &[u8]) {
    let hash = sha1(data);
    for (d, h) in digest.iter_mut().zip(hash) {
        *d ^= h;
    }
}

// port of valkey-9.1.2 debug.c:mixDigest
pub(super) fn mix_digest(digest: &mut [u8; 20], data: &[u8]) {
    xor_digest(digest, data);
    let mut ctx = Sha1::new();
    ctx.update(digest);
    *digest = ctx.finish();
}

/// The object type numbers `xorObjectDigest` mixes in (`OBJ_STRING` = 0).
const OBJ_STRING: u32 = 0;

// port of valkey-9.1.2 debug.c:xorObjectDigest
// Only strings live in the keyspace so far; the collection types add their arms here as they
// move out of the server fixtures.
pub(super) fn xor_string_digest(digest: &mut [u8; 20], value: &[u8], has_expire: bool) {
    mix_digest(digest, &OBJ_STRING.to_be_bytes());
    mix_digest(digest, value);
    // If the key has an expire, add it to the mix.
    if has_expire {
        xor_digest(digest, b"!!expire!!");
    }
}

/// The OBJ_LIST type number `xorObjectDigest` mixes in.
const OBJ_LIST: u32 = 1;

/// The OBJ_SET type number `xorObjectDigest` mixes in.
const OBJ_SET: u32 = 2;

/// The OBJ_HASH type number `xorObjectDigest` mixes in.
const OBJ_HASH: u32 = 4;

// port of valkey-9.1.2 debug.c:xorObjectDigest (OBJ_HASH)
pub(super) fn xor_hash_digest(
    digest: &mut [u8; 20],
    hash: &keyspace::hash::HashRef<'_>,
    has_expire: bool,
) {
    mix_digest(digest, &OBJ_HASH.to_be_bytes());
    let mut pair = [0u8; 20];
    hash.for_each(|f, v| {
        pair.fill(0);
        mix_digest(&mut pair, f);
        mix_digest(&mut pair, &v.to_vec());
        xor_digest(digest, &pair);
    });
    if has_expire {
        xor_digest(digest, b"!!expire!!");
    }
}

// port of valkey-9.1.2 debug.c:xorObjectDigest (OBJ_SET)
pub(super) fn xor_set_digest(
    digest: &mut [u8; 20],
    set: &keyspace::set::SetRef<'_>,
    has_expire: bool,
) {
    // port of valkey-9.1.2 debug.c:xorObjectDigest (OBJ_SET): the type, then
    // one xor per member (integers as decimal text, like `setTypeNextObject`).
    // Xor is order-independent, so any iteration order digests the same.
    mix_digest(digest, &OBJ_SET.to_be_bytes());
    set.for_each(|m| {
        xor_digest(digest, &m.bytes());
    });
    if has_expire {
        xor_digest(digest, b"!!expire!!");
    }
}

// port of valkey-9.1.2 debug.c:xorObjectDigest (OBJ_LIST)
pub(super) fn xor_list_digest(
    digest: &mut [u8; 20],
    list: &keyspace::list::ListRef<'_>,
    has_expire: bool,
) {
    mix_digest(digest, &OBJ_LIST.to_be_bytes());
    list.iterate(0, false, |v| {
        mix_digest(digest, &keyspace::list::value_to_vec(v));
        true
    });
    if has_expire {
        xor_digest(digest, b"!!expire!!");
    }
}

pub(super) fn hex(digest: &[u8; 20]) -> String {
    digest.iter().map(|b| format!("{b:02x}")).collect()
}

impl Server {
    /// The digest of one key's value, or all zeros when the key does not exist. A logically
    /// expired key still counts: debug commands do not use `lookupKey`.
    // port of valkey-9.1.2 debug.c:debugCommand (digest-value)
    pub(super) fn digest_value(&mut self, db: u32, key: &[u8]) -> Result<[u8; 20], NotString> {
        let mut digest = [0u8; 20];
        let database = self.store.db(db).expect("database index");
        let has_expire = database.expire(key).is_some();
        match database.key_type(key) {
            None => {}
            Some(keyspace::ObjType::List) => {
                let list = database.list_ref(key).ok().flatten().expect("a list");
                xor_list_digest(&mut digest, &list, has_expire);
            }
            Some(keyspace::ObjType::Hash) => {
                let hash = database.hash_ref(key).ok().flatten().expect("a hash");
                // port of valkey-9.1.2 debug.c:xorObjectDigest (OBJ_HASH): the
                // iterator is validated, so expired-but-unreclaimed fields are
                // hidden (E1). The thread-local command time is unset on the
                // DEBUG path, so set it explicitly; otherwise every positive
                // expiry reads as live and the digest diverges from Valkey.
                let now = self.now_ms;
                keyspace::hash::with_hash_now(now, || {
                    xor_hash_digest(&mut digest, &hash, has_expire)
                });
            }
            Some(keyspace::ObjType::Set) => {
                let set = database.set_ref(key).ok().flatten().expect("a set");
                xor_set_digest(&mut digest, &set, has_expire);
            }
            Some(keyspace::ObjType::String) => {
                let value = database.get_string(key).map_err(|_| NotString)?;
                xor_string_digest(&mut digest, &value.expect("a string"), has_expire);
            }
            Some(_) => return Err(NotString),
        }
        Ok(digest)
    }

    // port of valkey-9.1.2 debug.c:computeDatasetDigest
    pub(super) fn dataset_digest(&mut self) -> Result<[u8; 20], NotString> {
        let mut fin = [0u8; 20];
        for j in 0..DB_COUNT {
            let db = self.store.db(j as u32).expect("database index");
            if db.is_empty() {
                continue;
            }
            // Hash the DB id, so the same dataset in another DB gives another digest.
            mix_digest(&mut fin, &(j as u32).to_be_bytes());
            let mut keys = Vec::with_capacity(db.len());
            let mut cursor = 0;
            loop {
                cursor = db.scan_keys(cursor, |_, key| keys.push(key.to_vec()));
                if cursor == 0 {
                    break;
                }
            }
            for key in keys {
                let mut digest = [0u8; 20];
                mix_digest(&mut digest, &key);
                let has_expire = db.expire(&key).is_some();
                if let Ok(Some(list)) = db.list_ref(&key) {
                    xor_list_digest(&mut digest, &list, has_expire);
                } else if let Ok(Some(set)) = db.set_ref(&key) {
                    xor_set_digest(&mut digest, &set, has_expire);
                } else if let Ok(Some(hash)) = db.hash_ref(&key) {
                    // Same validated-iterator rule as `digest_value`: hide
                    // expired-but-unreclaimed fields (E1), like Valkey.
                    let now = self.now_ms;
                    keyspace::hash::with_hash_now(now, || {
                        xor_hash_digest(&mut digest, &hash, has_expire)
                    });
                } else {
                    let value = db
                        .get_string(&key)
                        .map_err(|_| NotString)?
                        .expect("scanned key exists");
                    xor_string_digest(&mut digest, &value, has_expire);
                }
                xor_digest(&mut fin, &digest);
            }
        }
        Ok(fin)
    }
}

/// A value object has no digest yet (its type is not in the keyspace as a value yet).
#[derive(Debug, PartialEq, Eq)]
pub(super) struct NotString;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn digest_is_order_independent_across_keys_and_sensitive_to_expire_and_db() {
        let mut a = Server::new();
        let mut b = Server::new();
        for (k, v) in [(&b"x"[..], &b"1"[..]), (b"y", b"hello world"), (b"z", b"3")] {
            a.store.db(0).unwrap().set(k, v, None);
        }
        for (k, v) in [(&b"z"[..], &b"3"[..]), (b"x", b"1"), (b"y", b"hello world")] {
            b.store.db(0).unwrap().set(k, v, None);
        }
        assert_eq!(a.dataset_digest().unwrap(), b.dataset_digest().unwrap());
        b.store.db(0).unwrap().set_expire(b"x", Some(i64::MAX / 2));
        assert_ne!(a.dataset_digest().unwrap(), b.dataset_digest().unwrap());
        let mut c = Server::new();
        c.store.db(1).unwrap().set(b"x", b"1", None);
        let mut d = Server::new();
        d.store.db(0).unwrap().set(b"x", b"1", None);
        assert_ne!(c.dataset_digest().unwrap(), d.dataset_digest().unwrap());
        assert_eq!(Server::new().dataset_digest(), Ok([0u8; 20]));
        assert_eq!(a.digest_value(0, b"missing"), Ok([0u8; 20]));
        assert_ne!(a.digest_value(0, b"x"), Ok([0u8; 20]));
    }
}
