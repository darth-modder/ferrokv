//! Reading and validation of Valkey's legacy `zipmap` blobs (RDB type 9 and the
//! RESTORE payloads of Redis <= 2.4). A zipmap is only ever *loaded* and converted to a
//! listpack hash, as Valkey 9.1.2 does (ADR-0009); nothing in FerroKV creates or mutates
//! one, so this module is entirely safe code over `&[u8]`: every access is bounds
//! checked, and a hostile blob can only make validation return `false`.
//!
//! Layout (`zipmap.c` header comment), for "foo" => "bar", "hello" => "world":
//! ```text
//! <zmlen:1><len>"foo"<len><free:1>"bar"<len>"hello"<len><free:1>"world"<0xFF>
//! ```
//! `<len>` is 1 byte for lengths < 254, else `0xFE` followed by a 4-byte little-endian
//! length (host order in C; RDB blobs are little-endian in practice, matching `memrev`
//! no-ops on the supported platforms). `<free:1>` counts unused bytes after a value.
//! `<zmlen>` is the entry count, or 254+ when the map is large (count by traversal).

/// One decoded zipmap pair: borrowed field and value bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Pair<'a> {
    pub field: &'a [u8],
    pub value: &'a [u8],
}

const ZIPMAP_BIGLEN: u8 = 254;
const ZIPMAP_END: u8 = 255;

// port of valkey-9.1.2 zipmap.c:zipmapDecodeLength
fn decode_len(zm: &[u8], off: usize) -> Option<usize> {
    let b = *zm.get(off)?;
    if b < ZIPMAP_BIGLEN {
        Some(b as usize)
    } else if b == ZIPMAP_BIGLEN {
        let mut raw = [0u8; 4];
        raw.copy_from_slice(zm.get(off + 1..off + 5)?);
        Some(u32::from_le_bytes(raw) as usize)
    } else {
        None // ZIPMAP_END where a length was expected
    }
}

// port of valkey-9.1.2 zipmap.c:zipmapGetEncodedLengthSize
fn len_size(first: u8) -> Option<usize> {
    if first < ZIPMAP_BIGLEN {
        Some(1)
    } else if first == ZIPMAP_BIGLEN {
        Some(5)
    } else {
        None
    }
}

// port of valkey-9.1.2 zipmap.c:zipmapValidateIntegrity (deep path) fused with
// zipmapNext: validates the whole blob and calls `f` for every pair, in order.
// Returns false (and calls nothing further) on the first integrity failure,
// mirroring the C validator's order of checks.
pub fn validate_and_iter<F: FnMut(Pair<'_>) -> bool>(zm: &[u8], mut f: F) -> bool {
    // The header (or ZIPMAP_END) must be readable, and the last byte must be
    // the terminator.
    if zm.len() < 2 || zm[zm.len() - 1] != ZIPMAP_END {
        return false;
    }
    let end = zm.len() - 1; // offset of ZIPMAP_END
    let mut off = 1; // skip zmlen
    let mut count = 0usize;
    while off != end {
        // Field length.
        let s = match len_size(*zm.get(off).unwrap_or(&ZIPMAP_END)) {
            Some(s) => s,
            None => return false,
        };
        if off + s > end {
            return false;
        }
        let flen = match decode_len(zm, off) {
            Some(l) => l,
            None => return false,
        };
        // Sanity check: length < 254 must be encoded in 1 byte, not 5.
        if flen < ZIPMAP_BIGLEN as usize && s != 1 {
            return false;
        }
        off += s;
        // Bounds-check the field before advancing (CWE-190: 64-bit space).
        if flen as u64 > (end - off) as u64 {
            return false;
        }
        let field = &zm[off..off + flen];
        off += flen;
        if off >= end {
            return false;
        }
        // Value length + free byte.
        let s = match len_size(*zm.get(off).unwrap_or(&ZIPMAP_END)) {
            Some(s) => s,
            None => return false,
        };
        if off + s + 1 > end {
            return false;
        }
        let vlen = match decode_len(zm, off) {
            Some(l) => l,
            None => return false,
        };
        if vlen < ZIPMAP_BIGLEN as usize && s != 1 {
            return false;
        }
        off += s;
        let free = zm[off] as usize;
        off += 1;
        // Bounds-check `vlen + free` before advancing (CWE-190).
        if vlen as u64 + free as u64 > (end - off) as u64 {
            return false;
        }
        let value = &zm[off..off + vlen];
        off += vlen + free;
        count += 1;
        if off > end {
            return false;
        }
        if !f(Pair { field, value }) {
            return false;
        }
    }
    // An empty zipmap is invalid, and a small count header must be exact
    // (254+ means "traverse to count").
    if count == 0 {
        return false;
    }
    if zm[0] != ZIPMAP_BIGLEN && zm[0] as usize != count {
        return false;
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    // "\x02\x03foo\x03\x00bar\x05hello\x05\x00world\xff" (zipmap.c header comment).
    fn sample() -> Vec<u8> {
        vec![
            0x02, 0x03, b'f', b'o', b'o', 0x03, 0x00, b'b', b'a', b'r', 0x05, b'h', b'e', b'l',
            b'l', b'o', 0x05, 0x00, b'w', b'o', b'r', b'l', b'd', 0xff,
        ]
    }

    #[test]
    fn sample_validates_and_iterates() {
        let zm = sample();
        let mut pairs = Vec::new();
        assert!(validate_and_iter(&zm, |p| {
            pairs.push((p.field.to_vec(), p.value.to_vec()));
            true
        }));
        assert_eq!(
            pairs,
            vec![
                (b"foo".to_vec(), b"bar".to_vec()),
                (b"hello".to_vec(), b"world".to_vec())
            ]
        );
    }

    #[test]
    fn hostile_blobs_fail() {
        // Empty, missing terminator, bad count header.
        assert!(!validate_and_iter(&[], |_| true));
        assert!(!validate_and_iter(&[0xff], |_| true));
        let mut bad = sample();
        bad[0] = 0x03;
        assert!(!validate_and_iter(&bad, |_| true));
        let mut bad = sample();
        bad.pop();
        assert!(!validate_and_iter(&bad, |_| true));
        // Truncated field: the length byte claims 32 bytes, the blob holds 21.
        // (Mutating a content byte instead would still parse: like C's
        // `zipmapValidateIntegrity`, a desynchronised but in-bounds blob with
        // a matching count header is a *different valid* zipmap.)
        let mut bad = sample();
        bad[1] = 0x20;
        assert!(!validate_and_iter(&bad, |_| true));
        // Only end marker (empty map is invalid).
        assert!(!validate_and_iter(&[0x00, 0xff], |_| true));
        // Callback veto.
        let mut n = 0;
        assert!(!validate_and_iter(&sample(), |_| {
            n += 1;
            n < 2
        }));
    }
}
