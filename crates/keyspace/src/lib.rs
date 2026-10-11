mod entry;
mod table;
pub use entry::Encoding;
use entry::EntryPtr;
use table::HashTable;
pub use table::ResizePolicy;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Record {
    pub db: u32,
    pub key: Vec<u8>,
    pub value: Vec<u8>,
    pub expire: Option<i64>,
}

pub trait SnapshotSink {
    fn record(&mut self, record: Record);
}

pub struct VecSink(pub Vec<Record>);
impl SnapshotSink for VecSink {
    fn record(&mut self, record: Record) {
        self.0.push(record);
    }
}

struct Snapshot {
    epoch: u32,
    cursor: usize,
    finished: bool,
    sink: Box<dyn SnapshotSink>,
    prior_policy: ResizePolicy,
}

pub struct Db {
    keys: HashTable,
    expires: HashTable,
    epoch: u32,
    snapshot: Option<Snapshot>,
    entry_bytes: usize,
}

impl Db {
    pub fn new() -> Self {
        Self {
            keys: HashTable::new(),
            expires: HashTable::new(),
            epoch: 0,
            snapshot: None,
            entry_bytes: 0,
        }
    }
    pub fn len(&self) -> usize {
        self.keys.len()
    }
    pub fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }
    pub fn policy(&self) -> ResizePolicy {
        self.keys.policy()
    }
    pub fn set_policy(&mut self, policy: ResizePolicy) {
        self.keys.set_policy(policy);
        self.expires.set_policy(policy);
    }
    pub fn get(&mut self, key: &[u8]) -> Option<Vec<u8>> {
        self.keys.get(key).map(EntryPtr::value)
    }
    pub fn expire(&mut self, key: &[u8]) -> Option<i64> {
        self.keys.get(key).and_then(EntryPtr::expire)
    }
    pub fn encoding(&mut self, key: &[u8]) -> Option<Encoding> {
        self.keys.get(key).map(EntryPtr::encoding)
    }
    fn record_before_write(&mut self, entry: EntryPtr) {
        if let Some(s) = &mut self.snapshot
            && entry.version() < s.epoch
        {
            s.sink.record(Record {
                db: 0,
                key: entry.key().to_vec(),
                value: entry.value(),
                expire: entry.expire(),
            });
            entry.set_version(s.epoch);
        }
    }
    fn remove_entry(&mut self, key: &[u8]) -> Option<EntryPtr> {
        let old = self.keys.remove(key)?;
        if old.expire().is_some() {
            self.expires.remove(key);
        }
        self.entry_bytes -= old.allocation_bytes();
        Some(old)
    }
    pub fn set(&mut self, key: &[u8], value: &[u8], expire: Option<i64>) {
        if let Some(old) = self.keys.get(key) {
            self.record_before_write(old);
            let removed = self.remove_entry(key).expect("entry still present");
            // SAFETY: both indexes no longer contain the old pointer.
            unsafe {
                removed.destroy();
            }
        }
        let e = EntryPtr::new(
            key,
            value,
            expire,
            self.snapshot.as_ref().map_or(0, |s| s.epoch),
        );
        self.entry_bytes += e.allocation_bytes();
        self.keys.insert(e);
        if expire.is_some() {
            self.expires.insert(e);
        }
    }
    pub fn delete(&mut self, key: &[u8]) -> bool {
        let Some(old) = self.keys.get(key) else {
            return false;
        };
        self.record_before_write(old);
        let removed = self.remove_entry(key).expect("entry still present");
        // SAFETY: both indexes no longer contain this pointer.
        unsafe {
            removed.destroy();
        }
        true
    }
    pub fn set_expire(&mut self, key: &[u8], expire: Option<i64>) -> bool {
        let Some(old) = self.keys.get(key) else {
            return false;
        };
        if old.expire() == expire {
            return true;
        }
        self.record_before_write(old);
        if old.set_expire_in_place(expire) {
            if expire.is_some() && old.expire().is_some() {
                if self.expires.get(key).is_none() {
                    self.expires.insert(old);
                }
            } else {
                self.expires.remove(key);
            }
            return true;
        }
        let value = old.value();
        let new = EntryPtr::new(key, &value, expire, old.version());
        let reference = self.keys.find_ref(key).expect("entry still present");
        reference.replace(new);
        self.entry_bytes = self.entry_bytes - old.allocation_bytes() + new.allocation_bytes();
        if expire.is_some() {
            self.expires.insert(new);
        }
        // SAFETY: the keys slot now points to new; old never had an expire-index reference.
        unsafe {
            old.destroy();
        }
        true
    }
    pub fn start_snapshot(&mut self, sink: Box<dyn SnapshotSink>) {
        assert!(self.snapshot.is_none());
        self.epoch = (self.epoch + 1) & ((1 << 29) - 1);
        if self.epoch == 0 {
            self.keys.for_each(|e| e.set_version(0));
            self.epoch = 1;
        }
        let prior_policy = self.keys.policy();
        self.set_policy(ResizePolicy::Avoid);
        self.snapshot = Some(Snapshot {
            epoch: self.epoch,
            cursor: 0,
            finished: false,
            sink,
            prior_policy,
        });
    }
    pub fn snapshot_step(&mut self) -> bool {
        let Some(s) = &self.snapshot else {
            return false;
        };
        if s.finished {
            return false;
        }
        let (next, to_record) = self.keys.scan_collect(s.cursor);
        let s = self.snapshot.as_mut().expect("active snapshot");
        for e in to_record {
            if e.version() < s.epoch {
                s.sink.record(Record {
                    db: 0,
                    key: e.key().to_vec(),
                    value: e.value(),
                    expire: e.expire(),
                });
                e.set_version(s.epoch);
            }
        }
        s.cursor = next;
        s.finished = next == 0;
        !s.finished
    }
    pub fn finish_snapshot(&mut self) -> Box<dyn SnapshotSink> {
        while self.snapshot_step() {}
        let s = self.snapshot.take().expect("active snapshot");
        self.set_policy(s.prior_policy);
        s.sink
    }
    pub fn abort_snapshot(&mut self) -> Option<Box<dyn SnapshotSink>> {
        let s = self.snapshot.take()?;
        self.set_policy(s.prior_policy);
        Some(s.sink)
    }
    pub fn flush(&mut self) {
        self.abort_snapshot();
        let mut old = Self::new();
        std::mem::swap(self, &mut old);
    }
    pub(crate) fn scan<F: FnMut(&mut Self, EntryPtr)>(&mut self, cursor: usize, mut f: F) -> usize {
        let (next, entries) = self.keys.scan_collect(cursor);
        for e in entries {
            f(self, e);
        }
        next
    }
    pub fn scan_keys<F: FnMut(&mut Self, &[u8])>(&mut self, cursor: usize, mut f: F) -> usize {
        let mut keys = Vec::new();
        let next = self.scan(cursor, |_, e| keys.push(e.key().to_vec()));
        for key in keys {
            f(self, &key);
        }
        next
    }
    pub fn rehash_microseconds(&mut self, budget: u64) -> usize {
        self.keys.rehash_microseconds(budget) + self.expires.rehash_microseconds(budget)
    }
    pub fn rehashing(&self) -> bool {
        self.keys.rehashing() || self.expires.rehashing()
    }
    pub fn memory(&self) -> Memory {
        Memory {
            entry: self.entry_bytes,
            table: self.keys.table_bytes(),
            expires_index: self.expires.table_bytes(),
            version_metadata: 0,
        }
    }
}
impl Default for Db {
    fn default() -> Self {
        Self::new()
    }
}
impl Drop for Db {
    fn drop(&mut self) {
        self.keys.for_each(|e| {
            // SAFETY: keys is the sole owner and expires is dropped without dereferencing entries.
            unsafe {
                e.destroy();
            }
        });
    }
}

pub struct KvStore {
    db: Db,
}
impl KvStore {
    pub fn new() -> Self {
        Self { db: Db::new() }
    }
    pub fn db(&mut self, index: u32) -> Option<&mut Db> {
        if index == 0 { Some(&mut self.db) } else { None }
    }
}
impl Default for KvStore {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Memory {
    pub entry: usize,
    pub table: usize,
    pub expires_index: usize,
    pub version_metadata: usize,
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn string_encodings_and_expire() {
        let mut db = Db::new();
        db.set(b"small", b"12", None);
        assert_eq!(db.encoding(b"small"), Some(Encoding::Int));
        db.set(b"other", b"hello", None);
        assert_eq!(db.encoding(b"other"), Some(Encoding::Embstr));
        let before_replace = db.keys.get(b"other").expect("entry").as_ptr();
        db.set(b"long", &[b'x'; 200], None);
        assert_eq!(db.encoding(b"long"), Some(Encoding::Raw));
        assert!(db.set_expire(b"other", Some(123)));
        assert_ne!(
            db.keys.get(b"other").expect("entry").as_ptr(),
            before_replace
        );
        assert_eq!(db.expire(b"other"), Some(123));
        assert!(db.set_expire(b"other", None));
        assert_eq!(db.expire(b"other"), None);
        assert_eq!(db.get(b"other"), Some(b"hello".to_vec()));
        db.set(b"leading", b"0012", None);
        assert_eq!(db.encoding(b"leading"), Some(Encoding::Embstr));
        let long_key = [b'k'; 128];
        db.set(&long_key, b"v", None);
        assert!(db.keys.get(&long_key).expect("entry").has_expire_slot());
        let before_expire = db.keys.get(&long_key).expect("entry").as_ptr();
        assert!(db.set_expire(&long_key, Some(500)));
        assert_eq!(
            db.keys.get(&long_key).expect("entry").as_ptr(),
            before_expire
        );
        db.set(b"0123456789abcdef", &[b'x'; 100], None);
        assert_eq!(db.encoding(b"0123456789abcdef"), Some(Encoding::Raw));
    }
    #[test]
    fn incremental_rehash_and_scan() {
        let mut db = Db::new();
        for i in 0..200 {
            db.set(format!("key{i}").as_bytes(), b"payload", None);
        }
        while db.rehashing() {
            db.rehash_microseconds(1000);
        }
        let mut cursor = 0;
        let mut seen = std::collections::HashSet::new();
        loop {
            cursor = db.scan(cursor, |_, e| {
                seen.insert(e.key().to_vec());
            });
            if cursor == 0 {
                break;
            }
        }
        assert_eq!(seen.len(), 200);
        for i in 0..200 {
            assert!(db.delete(format!("key{i}").as_bytes()), "missing key{i}");
        }
        assert!(db.is_empty());
    }
}
