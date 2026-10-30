//! Value objects in the keyspace: header layout, accounting, the snapshot write rules
//! (clone small, record-before-write large), deletes, and the frozen-value assertion.
use super::*;
use crate::test_value as tv;

fn db_with(key: &[u8], payload: &[u8], expire: Option<i64>) -> Db {
    tv::register();
    let mut db = Db::new();
    // SAFETY: `tv::make` returns a live object of the registered layout, owned by nobody.
    unsafe { db.set_object(key, tv::TY, tv::ENC, tv::make(payload), expire) };
    db
}

fn payload_of(db: &mut Db, key: &[u8]) -> Vec<u8> {
    tv::bytes(std::ptr::NonNull::new(db.object(key).unwrap().as_ptr().cast_mut()).unwrap()).to_vec()
}

#[test]
fn header_layout_matches_the_adr_bit_table() {
    // Strings keep type 0 and Valkey's encoding numbers (RAW is now 0, not 2).
    let mut db = Db::new();
    db.set_raw(b"raw", b"x", None);
    db.set(b"int", b"42", None);
    db.set(b"emb", b"hello", None);
    assert_eq!(db.encoding(b"raw"), Some(Encoding::Raw));
    assert_eq!(db.encoding(b"int"), Some(Encoding::Int));
    assert_eq!(db.encoding(b"emb"), Some(Encoding::Embstr));
    assert_eq!(db.key_type(b"raw"), Some(ObjType::String));
    for (enc, number) in [
        (Encoding::Raw, 0u8),
        (Encoding::Int, 1),
        (Encoding::Hashtable, 2),
        (Encoding::Intset, 6),
        (Encoding::Skiplist, 7),
        (Encoding::Embstr, 8),
        (Encoding::Quicklist, 9),
        (Encoding::Listpack, 11),
    ] {
        assert_eq!(enc as u8, number, "{enc:?}");
    }
    for (ty, number) in [
        (ObjType::String, 0u8),
        (ObjType::List, 1),
        (ObjType::Set, 2),
        (ObjType::Zset, 3),
        (ObjType::Hash, 4),
    ] {
        assert_eq!(ty as u8, number, "{ty:?}");
    }
    // An object entry: type in bits 0-3, encoding in bits 4-7, the rest untouched.
    let mut db = db_with(b"obj", b"abc", Some(99));
    assert_eq!(db.key_type(b"obj"), Some(tv::TY));
    assert_eq!(db.encoding(b"obj"), Some(tv::ENC));
    assert_eq!(db.expire(b"obj"), Some(99));
    assert_eq!(db.expire_count(), 1);
}

#[test]
fn db_get_on_an_object_entry_is_a_type_error_in_the_digest() {
    let mut db = db_with(b"obj", b"abc", None);
    db.set(b"s", b"v", None);
    assert_eq!(db.get_string(b"obj"), Err(WrongType));
    assert_eq!(db.get_string(b"s"), Ok(Some(b"v".to_vec())));
    assert_eq!(db.get_string(b"missing"), Ok(None));
}

#[test]
#[cfg(debug_assertions)]
fn set_version_with_a_claim_set_asserts() {
    let e = EntryPtr::new(b"k", b"value", None, 0);
    assert_eq!(e.try_claim(1), entry::Claim::Won);
    let result = std::panic::catch_unwind(|| e.set_version(3));
    let message = result.expect_err("set_version must assert");
    let text = message
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| message.downcast_ref::<&str>().map(|s| (*s).to_string()))
        .unwrap_or_default();
    assert!(text.contains("live SNAP_CLAIM"), "{text}");
    assert!(e.is_claimed(), "the claim is untouched");
    e.release_claim();
    // SAFETY: the entry has no table owner or outstanding references.
    unsafe { e.destroy() };
}

#[test]
fn claim_bit_is_33_and_the_claim_protocol_is_exclusive() {
    let e = EntryPtr::new(b"k", b"value", None, 0);
    assert_eq!(e.try_claim(1), entry::Claim::Won);
    assert!(e.is_claimed());
    assert_eq!(e.try_claim(1), entry::Claim::Busy);
    // The claim lives in bit 33 of the header and survives LRU updates.
    // SAFETY: the entry is live; the header is its first atomic word.
    let header = unsafe { &*e.as_ptr().cast::<std::sync::atomic::AtomicU64>() }
        .load(std::sync::atomic::Ordering::Acquire);
    assert_eq!(header & (1 << 33), 1 << 33);
    e.set_lru(5, true);
    assert!(e.is_claimed());
    e.release_claim();
    assert!(!e.is_claimed());
    assert_eq!(e.try_claim(1), entry::Claim::Won);
    e.finish_claim(1);
    assert!(!e.is_claimed());
    assert_eq!(e.version(), 1);
    assert_eq!(e.try_claim(1), entry::Claim::Visited);
    assert_eq!(e.lru(), 5);
    // SAFETY: the entry has no table owner or outstanding references.
    unsafe { e.destroy() };
}

#[test]
fn unknown_encoding_bits_panic_instead_of_defaulting_to_raw() {
    let e = EntryPtr::new(b"k", b"v", None, 0);
    // SAFETY: the header is the entry's first atomic word.
    let header = unsafe { &*e.as_ptr().cast::<std::sync::atomic::AtomicU64>() };
    let original = header.load(std::sync::atomic::Ordering::Acquire);
    header.store(original | (15 << 4), std::sync::atomic::Ordering::Release);
    // The panic message on stderr is the expected outcome here.
    let result = std::panic::catch_unwind(|| e.encoding());
    assert!(result.is_err());
    header.store(original, std::sync::atomic::Ordering::Release);
    // SAFETY: the entry has no table owner or outstanding references.
    unsafe { e.destroy() };
}

#[test]
fn allocation_bytes_cover_the_entry_and_the_whole_value() {
    let mut db = db_with(b"obj", &[7u8; 1000], None);
    let entry = db.keys.get(b"obj").unwrap();
    // A value-object entry has no trailing state word (only raw strings do).
    let entry_part =
        alloc_acct::usable_size(std::alloc::Layout::from_size_align(entry.size(), 8).unwrap());
    // SAFETY: the entry is live and nothing mutates it.
    let value_part = unsafe { entry.object() }.alloc_bytes();
    assert_eq!(entry.allocation_bytes(), entry_part + value_part);
    assert_eq!(db.memory().entry, entry_part + value_part);
    // A mutation that grows the object settles the Db counter when the handle drops.
    {
        let mut w = db.write_object(b"obj").unwrap();
        let grown = tv::append(w.value(), &[8u8; 5000]);
        w.set_value(grown);
    }
    let entry = db.keys.get(b"obj").unwrap();
    assert_eq!(db.memory().entry, entry.allocation_bytes());
    assert!(db.memory().entry > entry_part + 6000);
    assert_eq!(payload_of(&mut db, b"obj").len(), 6000);
    assert!(db.delete(b"obj"));
    assert_eq!(db.memory().entry, 0);
}

#[test]
fn overwrite_delete_and_expire_index_work_across_types() {
    let mut db = db_with(b"k", b"abc", Some(50));
    assert_eq!(db.expire_count(), 1);
    // A string overwrites an object, then an object overwrites the string.
    db.set(b"k", b"str", None);
    assert_eq!(db.key_type(b"k"), Some(ObjType::String));
    assert_eq!(db.expire_count(), 0);
    // SAFETY: `tv::make` returns a live object of the registered layout.
    unsafe { db.set_object(b"k", tv::TY, tv::ENC, tv::make(b"xyz"), Some(60)) };
    assert_eq!(db.key_type(b"k"), Some(tv::TY));
    assert_eq!(db.expire_count(), 1);
    assert_eq!(payload_of(&mut db, b"k"), b"xyz");
    db.flush();
    assert!(db.is_empty());
}

#[cfg(feature = "snapshot-thread")]
mod thread_snapshot_objects {
    use super::*;
    use std::sync::{Arc, Mutex};

    pub(super) struct Records(pub Arc<Mutex<Vec<Record>>>);
    impl SnapshotSink for Records {
        fn record(&mut self, record: Record) {
            self.0.lock().unwrap().push(record);
        }
    }

    fn body(payload: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        snapshot_stream::rdb_raw_string(&mut out, payload);
        out
    }

    fn started(
        db: &mut Db,
        clone_max: usize,
    ) -> (Arc<snapshot_thread::ThreadControl>, Arc<Mutex<Vec<Record>>>) {
        let records = Arc::new(Mutex::new(Vec::new()));
        let control = snapshot_thread::ThreadControl::with_clone_max(
            Box::new(Records(records.clone())),
            clone_max,
        );
        let _ = db.start_thread_snapshot(control.clone());
        (control, records)
    }

    /// Ends a snapshot whose reader never ran (so values stay unvisited).
    fn end_without_reader(db: &mut Db, control: &Arc<snapshot_thread::ThreadControl>) {
        control.abort_without_reader();
        db.end_thread_snapshot();
    }

    #[test]
    fn small_unvisited_object_is_cloned_into_a_new_entry_and_the_old_one_retired() {
        let mut db = db_with(b"o", &[1u8; 100], Some(1000));
        let before = db.keys.get(b"o").unwrap();
        let (control, records) = started(&mut db, 1 << 16);
        {
            let mut w = db.write_object(b"o").unwrap();
            let grown = tv::append(w.value(), b"more");
            w.set_value(grown);
        }
        let after = db.keys.get(b"o").unwrap();
        assert_ne!(
            before, after,
            "the write must go to a clone, not the frozen entry"
        );
        assert_eq!(
            after.version(),
            db.active_epoch(),
            "the clone is created visited"
        );
        assert_eq!(after.expire(), Some(1000));
        assert_eq!(db.expire_count(), 1, "expires is re-pointed to the clone");
        assert_eq!(payload_of(&mut db, b"o").len(), 104);
        // A second write finds the clone visited and mutates it in place.
        {
            let mut w = db.write_object(b"o").unwrap();
            let grown = tv::append(w.value(), b"!");
            w.set_value(grown);
        }
        assert_eq!(db.keys.get(b"o").unwrap(), after);
        // The old entry is retired, still unvisited, with its original bytes.
        assert_eq!(before.version(), 0);
        // SAFETY: `before` is retired but not freed while the control holds it.
        let old = unsafe { before.object() };
        assert_eq!(
            tv::bytes(std::ptr::NonNull::new(old.as_ptr().cast_mut()).unwrap()),
            &[1u8; 100][..]
        );
        assert_eq!(records.lock().unwrap().len(), 0);
        end_without_reader(&mut db, &control);
    }

    #[test]
    fn large_unvisited_object_is_recorded_before_the_write_under_a_claim() {
        let mut db = db_with(b"o", &[2u8; 300], None);
        let entry = db.keys.get(b"o").unwrap();
        let (control, records) = started(&mut db, 64);
        {
            let mut w = db.write_object(b"o").unwrap();
            w.assert_writable();
            let grown = tv::append(w.value(), b"tail");
            w.set_value(grown);
        }
        assert_eq!(
            db.keys.get(b"o").unwrap(),
            entry,
            "a large value is mutated in place"
        );
        assert_eq!(entry.version(), db.active_epoch());
        assert!(!entry.is_claimed());
        let got = records.lock().unwrap().clone();
        assert_eq!(
            got,
            vec![Record {
                db: 0,
                key: b"o".to_vec(),
                value: body(&[2u8; 300]),
                expire: None
            }]
        );
        assert_eq!(payload_of(&mut db, b"o").len(), 304);
        // Written again: already visited, so no second record.
        {
            let mut w = db.write_object(b"o").unwrap();
            let grown = tv::append(w.value(), b"x");
            w.set_value(grown);
        }
        assert_eq!(records.lock().unwrap().len(), 1);
        end_without_reader(&mut db, &control);
    }

    #[test]
    fn deleting_or_overwriting_an_unvisited_value_neither_records_nor_charges() {
        let mut db = db_with(b"obj", &[3u8; 4000], None);
        db.set(b"str", &[4u8; 4000], None);
        db.set(b"ow", &[5u8; 4000], None);
        // A limit of one byte: any charged retire would block the executor forever, because
        // no reader runs here to free anything.
        let records = Arc::new(Mutex::new(Vec::new()));
        let control =
            snapshot_thread::ThreadControl::with_options(Box::new(Records(records.clone())), 1, 64);
        let _view = db.start_thread_snapshot(control.clone());
        assert!(db.delete(b"obj"));
        assert!(db.delete(b"str"));
        db.set(b"ow", b"new", None);
        assert_eq!(control.sync_records(), 0, "no synchronous record");
        assert_eq!(control.limit_waits(), 0, "no wait at the limit");
        assert!(
            !control.over_limit(),
            "nothing is charged against the retire limit"
        );
        assert!(records.lock().unwrap().is_empty());
        // The three pre-images are retired uncharged, and the INFO high-water mark sees them.
        assert_eq!(control.retired_peak_bytes(), 0);
        assert!(
            control.uncharged_retired_peak_bytes() >= 3 * 4000,
            "uncharged peak {}",
            control.uncharged_retired_peak_bytes()
        );
        end_without_reader(&mut db, &control);
        assert_eq!(db.len(), 1);
    }

    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "frozen by an active snapshot")]
    fn thread_snapshot_frozen_value_write_without_preparation_asserts() {
        let mut db = db_with(b"o", &[1u8; 100], None);
        let (control, _records) = started(&mut db, 1 << 16);
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut w = db.write_object_unprepared(b"o").unwrap();
            // The value is unvisited, hence frozen: a mutator that got here must trip.
            let same = w.value();
            w.set_value(same);
        }));
        end_without_reader(&mut db, &control);
        std::panic::resume_unwind(result.unwrap_err());
    }

    #[test]
    fn thread_snapshot_frozen_value_write_is_allowed_once_visited() {
        let mut db = db_with(b"o", &[1u8; 100], None);
        let (control, _records) = started(&mut db, 1 << 16);
        let _ = db.write_object(b"o").unwrap();
        let mut w = db.write_object_unprepared(b"o").unwrap();
        w.assert_writable(); // the clone is visited, so this must not fire
        let same = w.value();
        w.set_value(same);
        drop(w);
        end_without_reader(&mut db, &control);
    }
}

/// The SNAP_CLAIM protocol with a real reader thread (Miri runs the `miri_two_thread` ones).
#[cfg(feature = "snapshot-thread")]
mod claim_protocol {
    use super::thread_snapshot_objects::Records;
    use super::*;
    use std::sync::{Arc, Mutex};

    fn body(payload: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        snapshot_stream::rdb_raw_string(&mut out, payload);
        out
    }

    fn wait_scan(reader: &snapshot_thread::ThreadHandle) {
        while !reader.is_scan_done() {
            std::thread::yield_now();
        }
    }

    fn finish(
        db: &mut Db,
        reader: snapshot_thread::ThreadHandle,
        records: &Arc<Mutex<Vec<Record>>>,
    ) -> Vec<Record> {
        wait_scan(&reader);
        db.end_thread_snapshot();
        reader.stop();
        reader.join().unwrap();
        let mut got = records.lock().unwrap().clone();
        got.sort_by(|a, b| a.key.cmp(&b.key));
        got
    }

    /// Strings and objects on both sides of the clone threshold, written, replaced and
    /// deleted while the reader runs. Every key shows up once with its value at T.
    #[test]
    fn miri_two_thread_claim_strings_and_objects_exactly_once() {
        tv::register();
        let records = Arc::new(Mutex::new(Vec::new()));
        let control =
            snapshot_thread::ThreadControl::with_clone_max(Box::new(Records(records.clone())), 64);
        let mut db = Db::new();
        let big = vec![b'B'; 300];
        let small = vec![b's'; 10];
        db.set(b"a-big-string", &big, None);
        db.set(b"b-small-string", &small, Some(5000));
        // SAFETY: `tv::make` returns a live object of the registered layout.
        unsafe {
            db.set_object(b"c-big-object", tv::TY, tv::ENC, tv::make(&big), None);
            db.set_object(
                b"d-small-object",
                tv::TY,
                tv::ENC,
                tv::make(&small),
                Some(6000),
            );
            db.set_object(b"e-deleted-object", tv::TY, tv::ENC, tv::make(&big), None);
            db.set_object(
                b"f-replaced-object",
                tv::TY,
                tv::ENC,
                tv::make(&small),
                None,
            );
        }
        let originals = vec![
            Record {
                db: 0,
                key: b"a-big-string".to_vec(),
                value: big.clone(),
                expire: None,
            },
            Record {
                db: 0,
                key: b"b-small-string".to_vec(),
                value: small.clone(),
                expire: Some(5000),
            },
            Record {
                db: 0,
                key: b"c-big-object".to_vec(),
                value: body(&big),
                expire: None,
            },
            Record {
                db: 0,
                key: b"d-small-object".to_vec(),
                value: body(&small),
                expire: Some(6000),
            },
            Record {
                db: 0,
                key: b"e-deleted-object".to_vec(),
                value: body(&big),
                expire: None,
            },
            Record {
                db: 0,
                key: b"f-replaced-object".to_vec(),
                value: body(&small),
                expire: None,
            },
        ];
        let view = db.start_thread_snapshot(control.clone());
        let reader = snapshot_thread::spawn(vec![view], control, None).unwrap();
        for key in [&b"c-big-object"[..], b"d-small-object"] {
            let mut w = db.write_object(key).unwrap();
            let grown = tv::append(w.value(), b"-written");
            w.set_value(grown);
        }
        db.set(b"a-big-string", b"new", None);
        db.delete(b"e-deleted-object");
        db.delete(b"b-small-string");
        // SAFETY: `tv::make` returns a live object of the registered layout.
        unsafe { db.set_object(b"f-replaced-object", tv::TY, tv::ENC, tv::make(b"x"), None) };
        db.set(b"g-new", &big, None);
        let got = finish(&mut db, reader, &records);
        assert_eq!(got, originals);
        assert_eq!(db.memory().version_metadata, 0);
        // The mutations really happened.
        assert_eq!(payload_of(&mut db, b"c-big-object").len(), 308);
        assert_eq!(payload_of(&mut db, b"d-small-object").len(), 18);
    }

    /// A sink that parks inside the sink lock until released, so the reader is caught
    /// holding a claim.
    struct ParkedSink {
        records: Arc<Mutex<Vec<Record>>>,
        entered: std::sync::mpsc::Sender<()>,
        release: std::sync::mpsc::Receiver<()>,
        /// Panic after the release instead of recording (a reader that dies in the sink).
        panic: bool,
    }
    impl SnapshotSink for ParkedSink {
        fn record(&mut self, record: Record) {
            self.records.lock().unwrap().push(record);
        }
        fn record_encoded(
            &mut self,
            db: u32,
            key: &[u8],
            expire: Option<i64>,
            encoded: Vec<u8>,
            _slot: Option<crate::snapshot_stream::OverCapSlot>,
        ) {
            // A second caller (the executor recording the value after the reader died) finds
            // the channels closed and goes straight on.
            let _ = self.entered.send(());
            let _ = self.release.recv();
            if std::mem::take(&mut self.panic) {
                panic!("injected sink panic while the claim is held");
            }
            self.record(Record {
                db,
                key: key.to_vec(),
                value: encoded,
                expire,
            });
        }
    }

    /// The executor writes a large object the reader has claimed and is mid-append: the
    /// write waits for that one value, then goes on, and the pre-image is the one recorded.
    #[test]
    fn miri_two_thread_executor_write_waits_for_the_readers_claim() {
        tv::register();
        let records = Arc::new(Mutex::new(Vec::new()));
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let control = snapshot_thread::ThreadControl::with_clone_max(
            Box::new(ParkedSink {
                records: records.clone(),
                entered: entered_tx,
                release: release_rx,
                panic: false,
            }),
            64,
        );
        let mut db = Db::new();
        let big = vec![b'Q'; 300];
        // SAFETY: `tv::make` returns a live object of the registered layout.
        unsafe { db.set_object(b"obj", tv::TY, tv::ENC, tv::make(&big), None) };
        let view = db.start_thread_snapshot(control.clone());
        let reader = snapshot_thread::spawn(vec![view], control, None).unwrap();
        // The reader now holds the claim and is parked in the sink with the finished buffer.
        entered_rx.recv().unwrap();
        let entry_claimed = db.keys.get(b"obj").unwrap().is_claimed();
        assert!(
            entry_claimed,
            "the reader holds SNAP_CLAIM while it appends"
        );
        let releaser = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(50));
            release_tx.send(()).unwrap();
        });
        {
            // Blocks until the reader's claim is finished, then mutates in place.
            let mut w = db.write_object(b"obj").unwrap();
            w.assert_writable();
            let grown = tv::append(w.value(), b"!");
            w.set_value(grown);
        }
        releaser.join().unwrap();
        assert!(!db.keys.get(b"obj").unwrap().is_claimed());
        let got = finish(&mut db, reader, &records);
        assert_eq!(
            got,
            vec![Record {
                db: 0,
                key: b"obj".to_vec(),
                value: body(&big),
                expire: None
            }]
        );
        assert_eq!(payload_of(&mut db, b"obj").len(), 301);
    }

    type Parked = (
        Db,
        snapshot_thread::ThreadHandle,
        Arc<Mutex<Vec<Record>>>,
        std::sync::mpsc::Sender<()>,
        Vec<u8>,
    );

    /// One large object `obj`, a snapshot whose reader has claimed it and is parked in the
    /// sink with its finished buffer. `panic` makes the sink panic once released.
    fn reader_holding_a_claim(panic: bool) -> Parked {
        tv::register();
        let records = Arc::new(Mutex::new(Vec::new()));
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let control = snapshot_thread::ThreadControl::with_clone_max(
            Box::new(ParkedSink {
                records: records.clone(),
                entered: entered_tx,
                release: release_rx,
                panic,
            }),
            64,
        );
        let mut db = Db::new();
        let big = vec![b'Q'; 300];
        // SAFETY: `tv::make` returns a live object of the registered layout.
        unsafe { db.set_object(b"obj", tv::TY, tv::ENC, tv::make(&big), None) };
        let view = db.start_thread_snapshot(control.clone());
        let reader = snapshot_thread::spawn(vec![view], control, None).unwrap();
        entered_rx.recv().unwrap();
        assert!(db.keys.get(b"obj").unwrap().is_claimed());
        (db, reader, records, release_tx, big)
    }

    /// DEL of a value the reader is serialising does not wait for the reader: the value is
    /// retired, and the reader (the only freer) frees it after it finishes its own claim.
    #[test]
    fn miri_two_thread_del_of_a_claimed_value_does_not_wait_and_keeps_the_pre_image() {
        let (mut db, reader, records, release, big) = reader_holding_a_claim(false);
        // The reader is still parked, so this returns only if DEL never waits on it.
        assert!(db.delete(b"obj"));
        assert_eq!(db.key_type(b"obj"), None);
        assert!(
            records.lock().unwrap().is_empty(),
            "the reader has not finished"
        );
        release.send(()).unwrap();
        let got = finish(&mut db, reader, &records);
        assert_eq!(
            got,
            vec![Record {
                db: 0,
                key: b"obj".to_vec(),
                value: body(&big),
                expire: None
            }]
        );
        assert_eq!(db.memory().version_metadata, 0);
    }

    /// SET over a claimed object: same rule, and the new string is what the key holds.
    #[test]
    fn miri_two_thread_set_over_a_claimed_value_does_not_wait_and_keeps_the_pre_image() {
        let (mut db, reader, records, release, big) = reader_holding_a_claim(false);
        db.set(b"obj", b"new", None);
        assert_eq!(db.get(b"obj"), Some(b"new".to_vec()));
        assert!(
            records.lock().unwrap().is_empty(),
            "the reader has not finished"
        );
        release.send(()).unwrap();
        let got = finish(&mut db, reader, &records);
        assert_eq!(
            got,
            vec![Record {
                db: 0,
                key: b"obj".to_vec(),
                value: body(&big),
                expire: None
            }]
        );
        assert_eq!(db.get(b"obj"), Some(b"new".to_vec()));
    }

    /// The reader panics in the sink while it holds the claim: ClaimGuard::drop releases it,
    /// the executor waiting in `wait_claim` is woken, the snapshot is aborted, and the write
    /// goes ahead without a hang and without a claim left behind.
    #[test]
    fn miri_two_thread_reader_panic_with_a_claim_releases_the_waiting_executor() {
        let (mut db, reader, records, release, big) = reader_holding_a_claim(true);
        let releaser = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(50));
            release.send(()).unwrap();
        });
        {
            let mut w = db.write_object(b"obj").unwrap();
            let grown = tv::append(w.value(), b"!");
            w.set_value(grown);
        }
        releaser.join().unwrap();
        assert!(!db.keys.get(b"obj").unwrap().is_claimed());
        assert_eq!(payload_of(&mut db, b"obj").len(), big.len() + 1);
        // Whether the executor or the dead reader's abort got there first, the snapshot is
        // failed, and anything it recorded is the unmodified pre-image.
        wait_scan(&reader);
        assert!(reader.is_aborted(), "a dead reader aborts the snapshot");
        db.end_thread_snapshot();
        reader.stop();
        assert!(reader.join().is_err(), "the join reports the panic");
        for record in records.lock().unwrap().iter() {
            assert_eq!(record.value, body(&big));
        }
        assert_eq!(db.memory().version_metadata, 0);
    }

    /// An abort arrives while the executor sits in `wait_claim`: it stops waiting, runs
    /// abort_and_wait (which returns only once the reader has finished the claimed value),
    /// and only then writes, so the write never overlaps the reader's reads.
    #[test]
    fn miri_two_thread_abort_while_the_executor_waits_runs_abort_and_wait_first() {
        let (mut db, reader, records, release, big) = reader_holding_a_claim(false);
        let control = Arc::clone(reader.control());
        let aborter = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(50));
            control.request_abort();
            std::thread::sleep(std::time::Duration::from_millis(50));
            release.send(()).unwrap();
        });
        {
            let mut w = db.write_object(b"obj").unwrap();
            // abort_and_wait returned, so the reader had finished the claimed value.
            assert_eq!(
                records.lock().unwrap().len(),
                1,
                "the pre-image was appended first"
            );
            let grown = tv::append(w.value(), b"!");
            w.set_value(grown);
        }
        aborter.join().unwrap();
        assert!(!db.keys.get(b"obj").unwrap().is_claimed());
        assert_eq!(payload_of(&mut db, b"obj").len(), big.len() + 1);
        reader.stop();
        let _ = reader.join();
        assert_eq!(
            records.lock().unwrap()[0].value,
            body(&big),
            "the appended pre-image is the unmodified value"
        );
    }

    /// The reader skips a value the executor has claimed, and the executor's record is the
    /// only one.
    #[test]
    fn miri_two_thread_reader_skips_a_value_the_executor_claimed() {
        let records = Arc::new(Mutex::new(Vec::new()));
        let control =
            snapshot_thread::ThreadControl::with_clone_max(Box::new(Records(records.clone())), 64);
        let mut db = Db::new();
        let big = vec![b'Z'; 500];
        db.set(b"k", &big, None);
        let entry = db.keys.get(b"k").unwrap();
        let view = db.start_thread_snapshot(control.clone());
        // The executor wins the claim before the reader exists.
        assert_eq!(entry.try_claim(db.active_epoch()), entry::Claim::Won);
        let reader = snapshot_thread::spawn(vec![view], control, None).unwrap();
        wait_scan(&reader);
        assert!(
            records.lock().unwrap().is_empty(),
            "the reader must not serialise a claimed value"
        );
        // The claimant finishes it: record by hand, then mark.
        records.lock().unwrap().push(Record {
            db: 0,
            key: b"k".to_vec(),
            value: big.clone(),
            expire: None,
        });
        entry.finish_claim(db.active_epoch());
        let got = finish(&mut db, reader, &records);
        assert_eq!(got.len(), 1);
    }
}

/// The exactly-once property with objects and strings on both sides of the clone threshold.
#[cfg(all(feature = "snapshot-thread", not(miri)))]
mod claim_proptest {
    use super::thread_snapshot_objects::Records;
    use super::*;
    use proptest::prelude::*;
    use std::sync::{Arc, Mutex};

    fn body(payload: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        snapshot_stream::rdb_raw_string(&mut out, payload);
        out
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(64))]
        #[test]
        fn thread_snapshot_proptest_exactly_once_with_objects(
            clone_max in prop_oneof![Just(0usize), Just(64usize), Just(512usize), Just(1usize << 16)],
            ops in proptest::collection::vec((0u8..8, 0u8..6, any::<u8>(), 0u16..2048), 1..60)
        ) {
            tv::register();
            let records = Arc::new(Mutex::new(Vec::new()));
            let control = snapshot_thread::ThreadControl::with_clone_max(
                Box::new(Records(records.clone())),
                clone_max,
            );
            let mut db = Db::new();
            let mut originals = Vec::new();
            for i in 0..6u8 {
                let key = vec![b'k', b'0' + i];
                let payload = vec![b'a' + i; if i % 2 == 0 { 700 } else { 12 }];
                let expire = (i % 3 == 0).then_some(1000 + i64::from(i));
                if i < 3 {
                    db.set(&key, &payload, expire);
                    originals.push(Record { db: 0, key, value: payload, expire });
                } else {
                    // SAFETY: `tv::make` returns a live object of the registered layout.
                    unsafe { db.set_object(&key, tv::TY, tv::ENC, tv::make(&payload), expire) };
                    originals.push(Record { db: 0, key, value: body(&payload), expire });
                }
            }
            let view = db.start_thread_snapshot(control.clone());
            let reader = snapshot_thread::spawn(vec![view], control.clone(), None).unwrap();
            for (kind, slot, byte, len) in ops {
                let key = vec![b'k', b'0' + slot];
                let is_object = db.key_type(&key) == Some(tv::TY);
                match kind {
                    // Append to an object (clone or record-before-write, by size).
                    0 | 1 if is_object => {
                        let mut w = db.write_object(&key).unwrap();
                        let grown = tv::append(w.value(), &vec![byte; usize::from(len) % 200]);
                        w.set_value(grown);
                    }
                    2 => db.set(&key, &vec![byte; 1 + usize::from(len)], None),
                    3 => { db.delete(&key); }
                    4 => {
                        // SAFETY: `tv::make` returns a live object of the registered layout.
                        unsafe {
                            db.set_object(&key, tv::TY, tv::ENC, tv::make(&vec![byte; usize::from(len)]), Some(2000));
                        }
                    }
                    5 => { db.set_expire(&key, Some(3000 + i64::from(len))); }
                    6 => { db.get_touch_if_string(&key); }
                    _ => {}
                }
            }
            while !reader.is_scan_done() {
                std::thread::yield_now();
            }
            prop_assert!(!control.is_aborted(), "unexpected abort");
            db.end_thread_snapshot();
            reader.stop();
            reader.join().unwrap();
            let mut got = records.lock().unwrap().clone();
            got.sort_by(|a, b| a.key.cmp(&b.key));
            prop_assert_eq!(got.len(), originals.len());
            prop_assert!(got == originals, "snapshot differs from the state at T");
            prop_assert_eq!(db.memory().version_metadata, 0);
            // No claim may outlive the snapshot.
            let mut cursor = 0;
            loop {
                cursor = db.scan(cursor, |e| assert!(!e.is_claimed()));
                if cursor == 0 {
                    break;
                }
            }
        }
    }
}

/// Builds a one-field hashtable hash with a far-future field TTL (volatile).
fn volatile_hash_object() -> OwnedObject {
    let mut b = crate::hash::HashBuilder::new_volatile(1);
    b.push_with_expiry(b"f".to_vec(), b"v".to_vec(), 9_999_999_999_999)
        .unwrap();
    b.finish().unwrap().expect("one live field")
}

/// P1-2c HIGH 1 (tripwire self-test): the scan counter counts live element
/// visits, not call-site increments. A `position()` over the index that stops
/// at slot 1 visits exactly 2 elements; the uncounted iterator used by the
/// debug check and helpers moves the counter not at all.
#[test]
fn volatile_scan_counter_counts_element_visits() {
    let mut db = Db::new();
    for key in [b"h1".as_slice(), b"h2".as_slice(), b"h3".as_slice()] {
        db.set_owned_object(key, volatile_hash_object(), None);
    }
    assert_eq!(db.volatile_count(), 3);
    let scans = db.volatile_scan_count();
    assert_eq!(
        db.volatile_keys.iter().position(|k| k.as_bytes() == b"h2"),
        Some(1)
    );
    assert_eq!(
        db.volatile_scan_count() - scans,
        2,
        "a position() stopping at slot 1 must count exactly its 2 visited elements"
    );
    let scans = db.volatile_scan_count();
    assert!(
        db.volatile_keys
            .iter_uncounted()
            .any(|k| k.as_bytes() == b"h2")
    );
    assert_eq!(
        db.volatile_scan_count(),
        scans,
        "the uncounted iterator must leave the tripwire alone"
    );
}

/// P1-2c HIGH 1 (red first): string SET overwrites and DELs of non-hash keys
/// over a large volatile index must not visit the index (O(1) per op). Uses
/// the scan-counter hook, never wall-clock time. Scaled down under Miri.
#[test]
fn string_ops_over_large_volatile_index_scan_nothing() {
    let mut db = Db::new();
    let n_hashes: usize = if cfg!(miri) { 200 } else { 100_000 };
    for i in 0..n_hashes {
        let key = format!("h{i:06}");
        db.set_owned_object(key.as_bytes(), volatile_hash_object(), None);
    }
    assert_eq!(db.volatile_count(), n_hashes);
    let scans = db.volatile_scan_count();
    let early = db.volatile_early_return_count();
    let n_ops: usize = if cfg!(miri) { 20 } else { 2_000 };
    for i in 0..n_ops {
        db.set(format!("s{i:06}").as_bytes(), b"v", None);
    }
    for i in 0..n_ops {
        db.set(format!("s{i:06}").as_bytes(), b"v2", None);
    }
    for i in 0..n_ops {
        assert!(db.delete(format!("s{i:06}").as_bytes()));
    }
    assert_eq!(
        db.volatile_scan_count(),
        scans,
        "string overwrites/DELs must not scan the volatile index"
    );
    // Every overwrite and DEL takes the O(1) early return (fresh SETs never
    // consult the index: there is nothing to untrack). A reintroduced O(M)
    // scan in place of the early return drops this count even though it would
    // not bump the scan counter on a large index, so this fails first.
    assert_eq!(
        db.volatile_early_return_count() - early,
        2 * n_ops as u64,
        "every string overwrite/DEL must take the O(1) early return"
    );
    assert_eq!(db.volatile_count(), n_hashes);
}

/// P1-2c LOW 9: `volatile_count`/`has_volatile` follow the key across the
/// RENAME/MOVE/COPY/SWAPDB/FLUSH primitive sequences, with no index scans.
#[test]
fn volatile_index_follows_rename_move_copy_swapdb_flush() {
    let mut store = KvStore::new();
    // RENAME h1 -> h2 (take + install, as `rename` does for objects).
    store
        .db(0)
        .unwrap()
        .set_owned_object(b"h1", volatile_hash_object(), None);
    assert_eq!(store.db(0).unwrap().volatile_count(), 1);
    assert!(store.db(0).unwrap().has_volatile(b"h1"));
    let scans = store.db(0).unwrap().volatile_scan_count();
    let scans_db1 = store.db(1).unwrap().volatile_scan_count();
    let moved = store.db(0).unwrap().take_object(b"h1").expect("h1");
    assert_eq!(store.db(0).unwrap().volatile_count(), 0);
    assert!(!store.db(0).unwrap().has_volatile(b"h1"));
    store.db(0).unwrap().set_owned_object(b"h2", moved, None);
    assert_eq!(store.db(0).unwrap().volatile_count(), 1);
    assert!(store.db(0).unwrap().has_volatile(b"h2"));
    assert!(!store.db(0).unwrap().has_volatile(b"h1"));
    // MOVE h2 db0 -> db1.
    let moved = store.db(0).unwrap().take_object(b"h2").expect("h2");
    assert_eq!(store.db(0).unwrap().volatile_count(), 0);
    store.db(1).unwrap().set_owned_object(b"h2", moved, None);
    assert_eq!(store.db(1).unwrap().volatile_count(), 1);
    assert!(store.db(1).unwrap().has_volatile(b"h2"));
    // COPY h2 -> h3 (dup + install): both tracked, independent positions.
    let copy = store.db(1).unwrap().dup_object(b"h2").expect("h2");
    store.db(1).unwrap().set_owned_object(b"h3", copy, None);
    assert_eq!(store.db(1).unwrap().volatile_count(), 2);
    assert!(store.db(1).unwrap().has_volatile(b"h2"));
    assert!(store.db(1).unwrap().has_volatile(b"h3"));
    // Deleting the source leaves the copy tracked (no aliased position).
    assert!(store.db(1).unwrap().delete(b"h2"));
    assert_eq!(store.db(1).unwrap().volatile_count(), 1);
    assert!(store.db(1).unwrap().has_volatile(b"h3"));
    // The two `take_object` calls above leave detached shells whose
    // `remove_entry` hits the O(1) early return; over this small index (the
    // <=1024 gate holds) debug builds run the leak-check scan there, which
    // uses its own counter, never the hot-path scan counter. Nothing above
    // may scan the hot path.
    let leak_checks = if cfg!(debug_assertions) { 2 } else { 0 };
    assert_eq!(store.db(0).unwrap().volatile_scan_count(), scans);
    assert_eq!(store.db(1).unwrap().volatile_scan_count(), scans_db1);
    assert_eq!(
        store.db(0).unwrap().volatile_debug_check_count(),
        leak_checks
    );
    // SWAPDB 0 1 moves the counts with the DBs.
    assert!(store.swap_dbs(0, 1));
    assert_eq!(store.db(0).unwrap().volatile_count(), 1);
    assert!(store.db(0).unwrap().has_volatile(b"h3"));
    assert_eq!(store.db(1).unwrap().volatile_count(), 0);
    // FLUSH empties the index.
    store.db(0).unwrap().flush();
    assert_eq!(store.db(0).unwrap().volatile_count(), 0);
    assert!(!store.db(0).unwrap().has_volatile(b"h3"));
}
