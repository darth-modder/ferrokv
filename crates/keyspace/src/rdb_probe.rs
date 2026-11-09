//! Test-only minimal RDB value-record reader (ADR-0010 (c) step 2a-ii).
#![allow(dead_code)] // Each helper is used by one of two test modules; not both compile in every feature set.
//!
//! The clone writer and `rdb_dump` may emit the same hash/set field/value map
//! in a different order (hashtable iteration vs. copy-cursor order), so the
//! tests compare **decoded maps**, not byte sequences. This parser reads one
//! hash (type 4/22) or set (type 2) value record starting at any offset; the
//! caller scans for the record whose key matches. It handles the RDB string
//! encodings `rdb_raw_string_dump` can emit: integer (0xC0-0xC2), LZF (0xC3)
//! and raw length-prefixed strings.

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

/// Find the decoded hash record for `key` anywhere in `dump`.
pub(crate) fn find_hash(dump: &[u8], key: &[u8]) -> Option<HashRecord> {
    (0..dump.len()).find_map(|at| hash_record_at(dump, at).filter(|r| r.key == key))
}

/// Find the decoded set record for `key` anywhere in `dump`.
pub(crate) fn find_set(dump: &[u8], key: &[u8]) -> Option<SetRecord> {
    (0..dump.len()).find_map(|at| set_record_at(dump, at).filter(|r| r.key == key))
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
