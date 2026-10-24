//! Reading and validation of Valkey's legacy `ziplist` blobs (RDB types 10, 12, 13, 14 and
//! the RESTORE payloads of Redis <= 6.2). A ziplist is only ever *loaded* and converted to a
//! listpack or quicklist, as Valkey 9.1.2 does (ADR-0007); nothing in FerroKV creates or
//! mutates one, so this module is entirely safe code over `&[u8]`: every access is bounds
//! checked, and a hostile blob can only make validation return `false`.
//!
//! Layout (`ziplist.c` header comment): `<zlbytes u32><zltail u32><zllen u16>` entries `0xFF`,
//! each entry `<prevlen><encoding+len><data>`, all little-endian.
//!
//! [`build`] writes a well-formed ziplist for tests and fixture generation; it is not used by
//! the server.

/// One decoded entry, as `ziplistGet` returns it (`sstr`/`slen`, or `sval`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Entry<'a> {
    Str(&'a [u8]),
    Int(i64),
}

// constants of valkey-9.1.2 ziplist.c (ZIP_END .. ZIP_INT_IMM_MAX), as used by
// port of valkey-9.1.2 ziplist.c:zipEncodingLenSize
const ZIP_END: u8 = 255;
const ZIP_BIG_PREVLEN: u8 = 254;
const ZIP_STR_MASK: u8 = 0xc0;
const ZIP_STR_06B: u8 = 0;
const ZIP_STR_14B: u8 = 1 << 6;
const ZIP_STR_32B: u8 = 2 << 6;
const ZIP_INT_16B: u8 = 0xc0;
const ZIP_INT_32B: u8 = 0xc0 | (1 << 4);
const ZIP_INT_64B: u8 = 0xc0 | (2 << 4);
const ZIP_INT_24B: u8 = 0xc0 | (3 << 4);
const ZIP_INT_8B: u8 = 0xfe;
const ZIP_INT_IMM_MASK: u8 = 0x0f;
const ZIP_INT_IMM_MIN: u8 = 0xf1;
const ZIP_INT_IMM_MAX: u8 = 0xfd;
// header layout of valkey-9.1.2 ziplist.c (ZIPLIST_HEADER_SIZE, ZIPLIST_END_SIZE), as used by
// port of valkey-9.1.2 ziplist.c:ziplistValidateIntegrity
const HEADER_SIZE: usize = 4 + 4 + 2;
const END_SIZE: usize = 1;

/// A decoded entry header (`zlentry`, without the pointer).
struct Zle {
    prevrawlen: u64,
    headersize: usize,
    len: usize,
    encoding: u8,
}

// port of valkey-9.1.2 ziplist.c:zipEntrySafe (the ZIP_ENTRY_ENCODING macro)
fn entry_encoding(b: u8) -> u8 {
    if b < ZIP_STR_MASK {
        b & ZIP_STR_MASK
    } else {
        b
    }
}

// port of valkey-9.1.2 ziplist.c:zipEncodingLenSize (None = ZIP_ENCODING_SIZE_INVALID)
fn encoding_len_size(encoding: u8) -> Option<usize> {
    match encoding {
        ZIP_INT_16B | ZIP_INT_32B | ZIP_INT_24B | ZIP_INT_64B | ZIP_INT_8B => Some(1),
        ZIP_INT_IMM_MIN..=ZIP_INT_IMM_MAX | ZIP_STR_06B => Some(1),
        ZIP_STR_14B => Some(2),
        ZIP_STR_32B => Some(5),
        _ => None,
    }
}

// port of valkey-9.1.2 ziplist.c:ziplistGet (the ZIP_IS_STR macro)
fn is_str(encoding: u8) -> bool {
    (encoding & ZIP_STR_MASK) < ZIP_STR_MASK
}

/// port of valkey-9.1.2 ziplist.c:zipEntrySafe (the careful path; the "fast path" there is the
/// same checks with the bounds tests known to pass). `off` is the entry's offset in `zl`.
/// Never reads outside the blob and never overflows: lengths are at most 2^32 and offsets
/// at most the blob length, both well inside `usize` (checked arithmetic regardless).
fn entry_safe(zl: &[u8], off: usize, validate_prevlen: bool) -> Option<Zle> {
    let zlfirst = HEADER_SIZE;
    let zllast = zl.len().checked_sub(END_SIZE)?;
    let out_of_range = |p: usize| p < zlfirst || p > zllast;
    // Make sure the pointer doesn't reach outside the edge of the ziplist.
    if out_of_range(off) {
        return None;
    }
    // Make sure the encoded prevlen header doesn't reach outside the allocation.
    let prevrawlensize = if zl[off] < ZIP_BIG_PREVLEN { 1 } else { 5 };
    if out_of_range(off.checked_add(prevrawlensize)?) {
        return None;
    }
    // Make sure the encoded entry header is valid.
    let p = off + prevrawlensize; // <= zllast, so zl[p] is readable
    let encoding = entry_encoding(zl[p]);
    let lensize = encoding_len_size(encoding)?;
    // Make sure the encoded entry header doesn't reach outside the allocation.
    if out_of_range(p.checked_add(lensize)?) {
        return None;
    }
    // Decode the prevlen and entry len headers (ZIP_DECODE_PREVLEN, ZIP_DECODE_LENGTH).
    let prevrawlen = if prevrawlensize == 1 {
        u64::from(zl[off])
    } else {
        u64::from(u32::from_le_bytes([
            zl[off + 1],
            zl[off + 2],
            zl[off + 3],
            zl[off + 4],
        ]))
    };
    let len = match encoding {
        ZIP_STR_06B => usize::from(zl[p] & 0x3f),
        ZIP_STR_14B => (usize::from(zl[p] & 0x3f) << 8) | usize::from(zl[p + 1]),
        ZIP_STR_32B => u32::from_be_bytes([zl[p + 1], zl[p + 2], zl[p + 3], zl[p + 4]]) as usize,
        ZIP_INT_8B => 1,
        ZIP_INT_16B => 2,
        ZIP_INT_24B => 3,
        ZIP_INT_32B => 4,
        ZIP_INT_64B => 8,
        _ => 0, // 4-bit immediate (the only other encoding encoding_len_size accepts)
    };
    let headersize = prevrawlensize + lensize;
    // Make sure the entry doesn't reach outside the edge of the ziplist.
    if out_of_range(off.checked_add(headersize)?.checked_add(len)?) {
        return None;
    }
    // Make sure prevlen doesn't reach outside the edge of the ziplist.
    if validate_prevlen && (prevrawlen > off as u64 || out_of_range(off - prevrawlen as usize)) {
        return None;
    }
    Some(Zle {
        prevrawlen,
        headersize,
        len,
        encoding,
    })
}

/// port of valkey-9.1.2 ziplist.c:zipLoadInteger. `p` holds at least the integer's bytes
/// (the caller checked the entry's extent).
fn load_integer(p: &[u8], encoding: u8) -> i64 {
    match encoding {
        ZIP_INT_8B => i64::from(p[0] as i8),
        ZIP_INT_16B => i64::from(i16::from_le_bytes([p[0], p[1]])),
        ZIP_INT_32B => i64::from(i32::from_le_bytes([p[0], p[1], p[2], p[3]])),
        // i32 = bytes << 8, then arithmetic shift right 8: sign-extends the 24-bit value.
        ZIP_INT_24B => i64::from(i32::from_le_bytes([0, p[0], p[1], p[2]]) >> 8),
        ZIP_INT_64B => i64::from_le_bytes([p[0], p[1], p[2], p[3], p[4], p[5], p[6], p[7]]),
        // 4-bit immediate: the value is in the encoding byte, handled by the caller.
        _ => 0,
    }
}

/// port of valkey-9.1.2 ziplist.c:ziplistGet, on an entry `entry_safe` already accepted.
fn get<'a>(zl: &'a [u8], off: usize, e: &Zle) -> Entry<'a> {
    let data = off + e.headersize;
    if is_str(e.encoding) {
        Entry::Str(&zl[data..data + e.len])
    } else if (ZIP_INT_IMM_MIN..=ZIP_INT_IMM_MAX).contains(&e.encoding) {
        Entry::Int(i64::from(e.encoding & ZIP_INT_IMM_MASK) - 1)
    } else {
        Entry::Int(load_integer(&zl[data..data + e.len], e.encoding))
    }
}

/// port of valkey-9.1.2 ziplist.c:ziplistValidateIntegrity. `deep == false` checks the header
/// only. With `deep`, every entry is decoded, its `prevlen` checked against the previous
/// entry, and `entry_cb` called with the decoded entry (the callback returns `false` to
/// reject); the entry count and tail offset must agree with the header. Returns `true` when
/// the blob is a valid ziplist and the callback accepted every entry.
pub fn validate_integrity<F: FnMut(Entry<'_>) -> bool>(
    zl: &[u8],
    deep: bool,
    mut entry_cb: F,
) -> bool {
    let size = zl.len();
    // check that we can actually read the header. (and ZIP_END)
    if size < HEADER_SIZE + END_SIZE {
        return false;
    }
    // check that the encoded size in the header must match the allocated size.
    let bytes = u32::from_le_bytes([zl[0], zl[1], zl[2], zl[3]]) as usize;
    if bytes != size {
        return false;
    }
    // the last byte must be the terminator.
    if zl[size - END_SIZE] != ZIP_END {
        return false;
    }
    // make sure the tail offset isn't reaching outside the allocation.
    let tail = u32::from_le_bytes([zl[4], zl[5], zl[6], zl[7]]) as usize;
    if tail > size - END_SIZE {
        return false;
    }
    if !deep {
        return true;
    }
    let header_count = u64::from(u16::from_le_bytes([zl[8], zl[9]]));
    let mut count: u64 = 0;
    let mut p = HEADER_SIZE;
    let mut prev: Option<usize> = None;
    let mut prev_raw_size: u64 = 0;
    while zl[p] != ZIP_END {
        // Decode the entry headers and fail if invalid or reaches outside the allocation.
        let Some(e) = entry_safe(zl, p, true) else {
            return false;
        };
        // Make sure the record stating the prev entry size is correct.
        if e.prevrawlen != prev_raw_size {
            return false;
        }
        // Optionally let the caller validate the entry too.
        if !entry_cb(get(zl, p, &e)) {
            return false;
        }
        // Move to the next entry. entry_safe proved p + headersize + len <= size - 1.
        prev_raw_size = (e.headersize + e.len) as u64;
        prev = Some(p);
        p += e.headersize + e.len;
        count += 1;
    }
    // Make sure 'p' really does point to the end of the ziplist.
    if p != size - END_SIZE {
        return false;
    }
    // Make sure the <zltail> entry really do point to the start of the last entry.
    if prev.is_some_and(|q| q != tail) {
        return false;
    }
    // Check that the count in the header is correct.
    if header_count != u64::from(u16::MAX) && count != header_count {
        return false;
    }
    true
}

/// Writes a well-formed ziplist holding `entries`, byte for byte what `ziplistPush` at the tail
/// produces for the same sequence: integers use the smallest encoding (strings are *not*
/// converted; pass [`Entry::Int`] for those), `zllen` saturates at 65535. For tests and
/// fixtures only. Panics if a string is 4 GiB or longer.
pub fn build(entries: &[Entry<'_>]) -> Vec<u8> {
    let mut out = vec![0u8; HEADER_SIZE];
    let mut prev_len = 0usize;
    let mut tail = HEADER_SIZE;
    for e in entries {
        let start = out.len();
        tail = start;
        if prev_len < usize::from(ZIP_BIG_PREVLEN) {
            out.push(prev_len as u8);
        } else {
            out.push(ZIP_BIG_PREVLEN);
            out.extend_from_slice(&(prev_len as u32).to_le_bytes());
        }
        match *e {
            Entry::Str(s) => {
                let n = s.len();
                if n <= 0x3f {
                    out.push(ZIP_STR_06B | n as u8);
                } else if n <= 0x3fff {
                    out.push(ZIP_STR_14B | (n >> 8) as u8);
                    out.push(n as u8);
                } else {
                    out.push(ZIP_STR_32B);
                    out.extend_from_slice(
                        &u32::try_from(n).expect("string under 4 GiB").to_be_bytes(),
                    );
                }
                out.extend_from_slice(s);
            }
            Entry::Int(v) => {
                if (0..=12).contains(&v) {
                    out.push(ZIP_INT_IMM_MIN + v as u8);
                } else if let Ok(x) = i8::try_from(v) {
                    out.push(ZIP_INT_8B);
                    out.push(x as u8);
                } else if let Ok(x) = i16::try_from(v) {
                    out.push(ZIP_INT_16B);
                    out.extend_from_slice(&x.to_le_bytes());
                } else if (-(1 << 23)..(1 << 23)).contains(&v) {
                    out.push(ZIP_INT_24B);
                    out.extend_from_slice(&(v as i32).to_le_bytes()[..3]);
                } else if let Ok(x) = i32::try_from(v) {
                    out.push(ZIP_INT_32B);
                    out.extend_from_slice(&x.to_le_bytes());
                } else {
                    out.push(ZIP_INT_64B);
                    out.extend_from_slice(&v.to_le_bytes());
                }
            }
        }
        prev_len = out.len() - start;
    }
    out.push(ZIP_END);
    let total = out.len() as u32;
    out[0..4].copy_from_slice(&total.to_le_bytes());
    out[4..8].copy_from_slice(&(tail as u32).to_le_bytes());
    let n = entries.len().min(usize::from(u16::MAX)) as u16;
    out[8..10].copy_from_slice(&n.to_le_bytes());
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn collect(zl: &[u8]) -> Option<Vec<String>> {
        let mut v = Vec::new();
        validate_integrity(zl, true, |e| {
            v.push(format!("{e:?}"));
            true
        })
        .then_some(v)
    }

    #[test]
    fn roundtrip_every_encoding() {
        let big = vec![b'x'; 300];
        let huge = vec![b'y'; if cfg!(miri) { 16_400 } else { 20_000 }];
        let ints = [
            0i64,
            12,
            13,
            -1,
            127,
            -128,
            128,
            32767,
            -32768,
            32768,
            8_388_607,
            -8_388_608,
            8_388_608,
            i64::from(i32::MAX),
            i64::from(i32::MIN),
            i64::from(i32::MAX) + 1,
            i64::MIN,
            i64::MAX,
        ];
        let mut entries: Vec<Entry> = vec![
            Entry::Str(b""),
            Entry::Str(b"hello"),
            Entry::Str(&big),
            Entry::Str(&huge),
        ];
        entries.extend(ints.iter().map(|&i| Entry::Int(i)));
        let zl = build(&entries);
        let mut i = 0;
        assert!(validate_integrity(&zl, true, |e| {
            // Compared in place: formatting a 20000-byte string with {:?} is far too slow in Miri.
            assert_eq!(Some(&e), entries.get(i), "entry {i}");
            i += 1;
            true
        }));
        assert_eq!(i, entries.len());
        assert!(validate_integrity(&zl, false, |_| false));
    }

    #[test]
    fn empty_and_big_prevlen() {
        let empty = build(&[]);
        assert_eq!(empty.len(), 11);
        assert_eq!(collect(&empty), Some(vec![]));
        // A 300-byte entry makes the next prevlen the 5-byte form.
        let big = vec![b'a'; 300];
        let zl = build(&[Entry::Str(&big), Entry::Str(b"b")]);
        assert_eq!(collect(&zl).map(|v| v.len()), Some(2));
    }

    #[test]
    fn a_saturated_header_count_is_not_checked_against_the_entries() {
        // zllen = 65535 means "count by scanning": any number of entries is valid (ziplist.c).
        let mut zl = build(&[Entry::Int(1), Entry::Int(2), Entry::Int(3)]);
        zl[8..10].copy_from_slice(&u16::MAX.to_le_bytes());
        assert_eq!(collect(&zl).map(|v| v.len()), Some(3));
        // ... while any other count must be exact.
        zl[8..10].copy_from_slice(&4u16.to_le_bytes());
        assert!(collect(&zl).is_none());
    }

    // 70000 entries are too slow for the Miri interpreter; the test above covers the rule.
    #[cfg(not(miri))]
    #[test]
    fn count_saturates_and_still_validates() {
        let entries: Vec<Entry> = (0..70_000).map(|i| Entry::Int(i % 13)).collect();
        let zl = build(&entries);
        assert_eq!(u16::from_le_bytes([zl[8], zl[9]]), u16::MAX);
        let mut n = 0;
        assert!(validate_integrity(&zl, true, |_| {
            n += 1;
            true
        }));
        assert_eq!(n, 70_000);
    }

    #[test]
    fn rejects_structural_damage() {
        let zl = build(&[Entry::Str(b"a"), Entry::Str(b"bc"), Entry::Int(7)]);
        assert!(collect(&zl).is_some());
        for cut in 0..zl.len() {
            assert!(collect(&zl[..cut]).is_none(), "cut {cut}");
        }
        let mut z = zl.clone();
        z[0] ^= 1; // zlbytes
        assert!(collect(&z).is_none());
        let mut z = zl.clone();
        z[4] = z[4].wrapping_add(1); // zltail
        assert!(collect(&z).is_none());
        let mut z = zl.clone();
        z[8] = 9; // zllen
        assert!(collect(&z).is_none());
        let mut z = zl.clone();
        let n = z.len();
        z[n - 1] = 0; // terminator
        assert!(collect(&z).is_none());
        let mut z = zl.clone();
        z[11] = 5; // first entry's prevlen must be 0
        assert!(collect(&z).is_none());
        // Callback rejection propagates.
        assert!(!validate_integrity(&zl, true, |_| false));
    }

    #[test]
    fn rejects_hostile_headers() {
        // 32-bit string length reaching past the blob, and a prevlen larger than the offset.
        let mut zl = vec![0u8; 10];
        zl.extend_from_slice(&[0, ZIP_STR_32B, 0xff, 0xff, 0xff, 0xff, ZIP_END]);
        let n = zl.len() as u32;
        zl[0..4].copy_from_slice(&n.to_le_bytes());
        zl[4..8].copy_from_slice(&10u32.to_le_bytes());
        zl[8] = 1;
        assert!(collect(&zl).is_none());
        // Invalid encoding bytes inside an otherwise sound blob.
        for bad in [0xc1u8, 0xcf, 0xd1, 0xef, 0xff] {
            let mut z = build(&[Entry::Int(1_000_000)]);
            z[11] = bad; // encoding byte of the only entry
            assert!(collect(&z).is_none(), "encoding {bad:#x}");
        }
        // 5-byte prevlen cut by the end of the blob.
        let mut z = vec![0u8; 10];
        z.extend_from_slice(&[ZIP_BIG_PREVLEN, 1, ZIP_END]);
        let n = z.len() as u32;
        z[0..4].copy_from_slice(&n.to_le_bytes());
        assert!(collect(&z).is_none());
    }

    /// Every single-byte mutation and truncation of a mixed blob is classified without a panic.
    #[test]
    fn exhaustive_single_byte_mutation_never_panics() {
        let big = vec![b'z'; 70];
        let zl = build(&[
            Entry::Str(b"abc"),
            Entry::Int(300),
            Entry::Str(&big),
            Entry::Int(-5),
            Entry::Int(i64::MAX),
            Entry::Int(70_000),
        ]);
        for i in 0..zl.len() {
            for v in (0..=255u8).step_by(if cfg!(miri) { 61 } else { 1 }) {
                let mut z = zl.clone();
                z[i] = v;
                let _ = validate_integrity(&z, true, |_| true);
            }
        }
    }
}
