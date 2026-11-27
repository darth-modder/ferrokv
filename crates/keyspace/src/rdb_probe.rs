//! Test-only minimal RDB value-record reader (ADR-0010 (c) step 2a-ii).
#![allow(dead_code)] // Each helper is used by one of two test modules; not both compile in every feature set.
//!
//! The clone writer and `rdb_dump` may emit the same hash/set field/value map
//! in a different order (hashtable iteration vs. copy-cursor order), so the
//! tests compare **decoded maps**, not byte sequences. `hash_record_at`/
//! `set_record_at` read one hash (type 4/22) or set (type 2) value record
//! starting at any offset; `dump_records` walks the whole dump sequentially and
//! also decodes the small-value encodings the traversal emits (hash listpack
//! type 16, set intset type 11, set listpack type 20). It handles the RDB
//! string encodings `rdb_raw_string_dump` can emit: integer (0xC0-0xC2), LZF
//! (0xC3) and raw length-prefixed strings.

use std::collections::BTreeMap;

fn take<'a>(data: &'a [u8], at: &mut usize, n: usize) -> Option<&'a [u8]> {
    let end = at.checked_add(n)?;
    let s = data.get(*at..end)?;
    *at = end;
    Some(s)
}

/// `rdbLoadLen` for the plain length encodings (1/2/5/9 bytes).
fn read_len(data: &[u8], at: &mut usize) -> Option<usize> {
    let b = *data.get(*at)?;
    *at += 1;
    match b >> 6 {
        0 => Some((b & 0x3f) as usize),
        1 => {
            let lo = *data.get(*at)? as usize;
            *at += 1;
            Some((((b & 0x3f) as usize) << 8) | lo)
        }
        2 => match b & 0x3f {
            0 => {
                let raw = take(data, at, 4)?;
                Some(u32::from_be_bytes(raw.try_into().ok()?) as usize)
            }
            1 => {
                let raw = take(data, at, 8)?;
                Some(u64::from_be_bytes(raw.try_into().ok()?) as usize)
            }
            _ => None,
        },
        // A special string encoding is not a length.
        _ => None,
    }
}

fn integer_string(v: i64) -> Vec<u8> {
    v.to_string().into_bytes()
}

/// `rdbLoadString` (integer, LZF and raw encodings).
fn read_string(data: &[u8], at: &mut usize) -> Option<Vec<u8>> {
    let b = *data.get(*at)?;
    if b >> 6 == 3 {
        match b & 0x3f {
            0 => {
                *at += 1;
                let v = *data.get(*at)? as i8 as i64;
                *at += 1;
                Some(integer_string(v))
            }
            1 => {
                *at += 1;
                let raw = take(data, at, 2)?;
                Some(integer_string(
                    i16::from_le_bytes(raw.try_into().ok()?) as i64
                ))
            }
            2 => {
                *at += 1;
                let raw = take(data, at, 4)?;
                Some(integer_string(
                    i32::from_le_bytes(raw.try_into().ok()?) as i64
                ))
            }
            3 => {
                *at += 1;
                let clen = read_len(data, at)?;
                let ulen = read_len(data, at)?;
                let compressed = take(data, at, clen)?;
                let mut out = vec![0u8; ulen];
                let n = encodings::lzf::decompress(compressed, &mut out).ok()?;
                if n != ulen {
                    return None;
                }
                Some(out)
            }
            _ => None,
        }
    } else {
        let n = read_len(data, at)?;
        take(data, at, n).map(|s| s.to_vec())
    }
}

/// A decoded hash record.
pub(crate) struct HashRecord {
    pub(crate) key: Vec<u8>,
    /// field -> (value, per-field expiry or `None`).
    pub(crate) map: BTreeMap<Vec<u8>, (Vec<u8>, Option<i64>)>,
}

/// Parse a hash (type 4/22) value record starting at `at` (the optional expire
/// opcode may precede the type).
pub(crate) fn hash_record_at(data: &[u8], at: usize) -> Option<HashRecord> {
    let mut at = at;
    if *data.get(at)? == 0xfc {
        at += 1;
        take(data, &mut at, 8)?;
    }
    let ty = *data.get(at)?;
    if ty != 4 && ty != 22 {
        return None;
    }
    at += 1;
    let key = read_string(data, &mut at)?;
    let n = read_len(data, &mut at)?;
    let mut map = BTreeMap::new();
    for _ in 0..n {
        let field = read_string(data, &mut at)?;
        let value = read_string(data, &mut at)?;
        let expiry = if ty == 22 {
            let raw = take(data, &mut at, 8)?;
            let e = i64::from_le_bytes(raw.try_into().ok()?);
            // The sentinel `EXPIRY_NONE` means "no expiry": normalise it so a
            // HASH_2 field with no expiry compares equal to the model.
            (e != -1).then_some(e)
        } else {
            None
        };
        map.insert(field, (value, expiry));
    }
    Some(HashRecord { key, map })
}

/// A decoded set record.
pub(crate) struct SetRecord {
    pub(crate) key: Vec<u8>,
    pub(crate) members: std::collections::BTreeSet<Vec<u8>>,
}

pub(crate) fn set_record_at(data: &[u8], at: usize) -> Option<SetRecord> {
    let mut at = at;
    if *data.get(at)? == 0xfc {
        at += 1;
        take(data, &mut at, 8)?;
    }
    if *data.get(at)? != 2 {
        return None;
    }
    at += 1;
    let key = read_string(data, &mut at)?;
    let n = read_len(data, &mut at)?;
    let mut members = std::collections::BTreeSet::new();
    for _ in 0..n {
        members.insert(read_string(data, &mut at)?);
    }
    Some(SetRecord { key, members })
}

/// The expected hash map from the live key (pre-image): field -> (value, expiry).
pub(crate) fn expected_hash(
    db: &mut crate::Db,
    key: &[u8],
) -> BTreeMap<Vec<u8>, (Vec<u8>, Option<i64>)> {
    let h = db.hash_ref(key).expect("hash type").expect("hash present");
    let mut map = BTreeMap::new();
    h.for_each(|f, v| {
        let expiry = h.field_expiry(f).filter(|e| *e != -1);
        map.insert(f.to_vec(), (v.to_vec(), expiry));
    });
    map
}

/// The expected set members from the live key (pre-image).
pub(crate) fn expected_set(db: &mut crate::Db, key: &[u8]) -> std::collections::BTreeSet<Vec<u8>> {
    let s = db.set_ref(key).expect("set type").expect("set present");
    let mut set = std::collections::BTreeSet::new();
    s.for_each(|m| {
        set.insert(m.bytes());
    });
    set
}

/// Decode a listpack blob into its entries (integers as decimal text).
fn listpack_entries(blob: &[u8]) -> Option<Vec<Vec<u8>>> {
    let lp = encodings::listpack::lp_from_bytes(blob);
    if lp.is_null() {
        return None;
    }
    // SAFETY: `lp` is a fresh block of `blob.len()` bytes; validate it before
    // any navigation reads.
    if unsafe { !encodings::listpack::lp_validate_integrity(lp, blob.len(), None) } {
        // SAFETY: a live block owns this allocation.
        unsafe { encodings::listpack::lp_free(lp) };
        return None;
    }
    let mut out = Vec::new();
    // SAFETY: a validated listpack; every pointer comes from lp_first/lp_next.
    unsafe {
        let mut p = encodings::listpack::lp_first(lp);
        while !p.is_null() {
            match encodings::listpack::lp_value(p) {
                encodings::listpack::Value::Str(s) => out.push(s.to_vec()),
                encodings::listpack::Value::Int(n) => out.push(n.to_string().into_bytes()),
            }
            p = encodings::listpack::lp_next(lp, p);
        }
        encodings::listpack::lp_free(lp);
    }
    Some(out)
}

/// Decode an intset blob into decimal-text members.
fn intset_members(blob: &[u8]) -> Option<Vec<Vec<u8>>> {
    // SAFETY: `blob` is readable for the call; `is_from_bytes` validates and
    // copies into a fresh owned block.
    let is = encodings::intset::is_from_bytes(blob);
    if is.is_null() {
        return None;
    }
    let mut out = Vec::new();
    // SAFETY: a validated intset owned here; `is_get`/`is_len` only read it.
    unsafe {
        let n = encodings::intset::is_len(is);
        let mut i = 0u32;
        let mut v = 0i64;
        while encodings::intset::is_get(is, i, &mut v) != 0 {
            out.push(v.to_string().into_bytes());
            i += 1;
        }
        debug_assert_eq!(i, n, "intset length matches the decoded members");
        encodings::intset::is_free(is);
    }
    Some(out)
}

/// A value record decoded by the sequential dump reader.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum DumpValue {
    Hash(BTreeMap<Vec<u8>, (Vec<u8>, Option<i64>)>),
    Set(std::collections::BTreeSet<Vec<u8>>),
    String(Vec<u8>),
}

/// One value record plus the database it was selected under, its frozen key
/// expire prefix and its RDB type byte. The last two let a test pin the
/// attach-time TTL (`0xFC`) and the frozen hash encoding (`HASH` vs `HASH_2`).
pub(crate) struct DumpRecord {
    pub(crate) db: u32,
    pub(crate) key: Vec<u8>,
    pub(crate) value: DumpValue,
    pub(crate) expire: Option<i64>,
    pub(crate) type_byte: u8,
}

/// Walk an RDB dump sequentially (magic, aux, SELECTDB/RESIZEDB, expire
/// prefixes, value records, EOF) and return every value record, so the caller
/// can prove there is exactly one record per `(db, key)`. Supports the types
/// these tests emit: string, set, hash, HASH_2, set intset, set listpack and
/// hash listpack.
pub(crate) fn dump_records(dump: &[u8]) -> Result<Vec<DumpRecord>, String> {
    let mut out = Vec::new();
    walk_dump(
        dump,
        |_| {},
        |record| {
            out.push(record);
        },
    )?;
    Ok(out)
}

/// The first hash record for `key`: its `(field, value, field-expiry)` rows.
/// Server-side 4c-B B9 uses this to compare the dumped record with the
/// snapshot-start pre-image (field, value and absolute TTL ms; FQ-13).
#[cfg(feature = "test-hooks")]
pub type HashFields = Vec<(Vec<u8>, Vec<u8>, Option<i64>)>;

#[cfg(feature = "test-hooks")]
pub fn hash_fields(dump: &[u8], key: &[u8]) -> Result<HashFields, String> {
    for record in dump_records(dump)? {
        if record.key == key {
            return match record.value {
                DumpValue::Hash(map) => Ok(map
                    .into_iter()
                    .map(|(field, (value, expiry))| (field, value, expiry))
                    .collect()),
                _ => Err("record is not a hash".into()),
            };
        }
    }
    Err("key not found in dump".into())
}

/// The server-side G12 summary: every SELECTDB value in dump order (duplicates
/// included) and every value record's `(db, key, type_byte, expire)` in order.
/// `expire` is the absolute millisecond TTL prefix (`0xFC`), so a test can
/// prove an attached key's TTL round-tripped, not only its value.
#[cfg(feature = "test-hooks")]
pub type RecordLayout = (Vec<u32>, Vec<(u32, Vec<u8>, u8, Option<i64>)>);

#[cfg(feature = "test-hooks")]
pub fn record_layout(dump: &[u8]) -> Result<RecordLayout, String> {
    let mut dbs = Vec::new();
    let mut records = Vec::new();
    walk_dump(
        dump,
        |db| dbs.push(db),
        |record| {
            records.push((record.db, record.key, record.type_byte, record.expire));
        },
    )?;
    Ok((dbs, records))
}

fn walk_dump(
    dump: &[u8],
    mut on_selectdb: impl FnMut(u32),
    mut on_record: impl FnMut(DumpRecord),
) -> Result<(), String> {
    if dump.len() < 9 {
        return Err("dump shorter than the RDB magic".into());
    }
    let mut at = 9usize;
    let mut db = 0u32;
    // An expire opcode applies to the value record that immediately follows.
    let mut pending_expire: Option<i64> = None;
    while at < dump.len() {
        let op = *dump.get(at).ok_or("offset past dump")?;
        match op {
            0xff => break,
            0xfa => {
                at += 1;
                read_string(dump, &mut at).ok_or("aux name")?;
                read_string(dump, &mut at).ok_or("aux value")?;
            }
            0xfe => {
                at += 1;
                let n = read_len(dump, &mut at).ok_or("selectdb")?;
                db = u32::try_from(n).map_err(|_| "selectdb out of range")?;
                on_selectdb(db);
            }
            0xfb => {
                at += 1;
                read_len(dump, &mut at).ok_or("resizedb keys")?;
                read_len(dump, &mut at).ok_or("resizedb expires")?;
            }
            0xfc => {
                at += 1;
                if dump.len() < at + 8 {
                    return Err("truncated expire".into());
                }
                pending_expire = Some(i64::from_le_bytes(
                    dump[at..at + 8].try_into().expect("8 bytes"),
                ));
                at += 8;
            }
            op if op >= 0xf0 => return Err(format!("unsupported RDB opcode {op:#x}")),
            ty => {
                at += 1;
                let key = read_string(dump, &mut at).ok_or("record key")?;
                let value = match ty {
                    0 => DumpValue::String(read_string(dump, &mut at).ok_or("string body")?),
                    2 => {
                        let n = read_len(dump, &mut at).ok_or("set len")?;
                        let mut members = std::collections::BTreeSet::new();
                        for _ in 0..n {
                            members.insert(read_string(dump, &mut at).ok_or("set member")?);
                        }
                        DumpValue::Set(members)
                    }
                    11 => {
                        // Set, intset: one raw string blob.
                        let blob = read_string(dump, &mut at).ok_or("intset body")?;
                        let members = intset_members(&blob).ok_or("intset blob")?;
                        DumpValue::Set(members.into_iter().collect())
                    }
                    20 => {
                        // Set, listpack: one raw string blob.
                        let blob = read_string(dump, &mut at).ok_or("set listpack body")?;
                        let members = listpack_entries(&blob).ok_or("set listpack blob")?;
                        DumpValue::Set(members.into_iter().collect())
                    }
                    16 => {
                        // Hash, listpack: one raw string blob of alternating
                        // field/value entries.
                        let blob = read_string(dump, &mut at).ok_or("hash listpack body")?;
                        let entries = listpack_entries(&blob).ok_or("hash listpack blob")?;
                        if entries.len() % 2 != 0 {
                            return Err("hash listpack has an odd entry count".into());
                        }
                        let mut map = BTreeMap::new();
                        for pair in entries.chunks(2) {
                            map.insert(pair[0].clone(), (pair[1].clone(), None));
                        }
                        DumpValue::Hash(map)
                    }
                    4 | 22 => {
                        let n = read_len(dump, &mut at).ok_or("hash len")?;
                        let mut map = BTreeMap::new();
                        for _ in 0..n {
                            let field = read_string(dump, &mut at).ok_or("hash field")?;
                            let value = read_string(dump, &mut at).ok_or("hash value")?;
                            let expiry = if ty == 22 {
                                let raw = take(dump, &mut at, 8).ok_or("hash expiry")?;
                                let e = i64::from_le_bytes(raw.try_into().expect("8 bytes"));
                                (e != -1).then_some(e)
                            } else {
                                None
                            };
                            map.insert(field, (value, expiry));
                        }
                        DumpValue::Hash(map)
                    }
                    other => return Err(format!("unsupported RDB value type {other}")),
                };
                on_record(DumpRecord {
                    db,
                    key,
                    value,
                    expire: pending_expire.take(),
                    type_byte: ty,
                });
            }
        }
    }
    Ok(())
}

/// All value records for one `(db, key)`, in dump order. Database-aware: two
/// DBs may legitimately hold the same key name.
pub(crate) type RecordsByKey = BTreeMap<(u32, Vec<u8>), Vec<DumpRecord>>;

/// Group a dump's value records by `(db, key)`, preserving each pair's records
/// in dump order, and return the database sequence the records appeared under.
pub(crate) fn records_by_key(dump: &[u8]) -> Result<(RecordsByKey, Vec<u32>), String> {
    let records = dump_records(dump)?;
    let dbs = records.iter().map(|r| r.db).collect();
    let mut by_key: RecordsByKey = BTreeMap::new();
    for r in records {
        by_key.entry((r.db, r.key.clone())).or_default().push(r);
    }
    Ok((by_key, dbs))
}
