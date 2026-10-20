//! LZF compression, a port of liblzf as vendored in Valkey 9.1.2 (`lzf_c.c`, `lzf_d.c`).
//!
//! Differences from the C code, all deliberate:
//! - The compressor's hash table starts **zeroed**. Valkey builds with `INIT_HTAB 0`, so its
//!   table starts as stack garbage and the output can vary from run to run (it is always valid
//!   LZF). With a zeroed table the output is deterministic, and equal to what Valkey produces
//!   when `INIT_HTAB` is forced to 1; the C-oracle tests prove that byte for byte.
//! - The decompressor is hardened for hostile input (RDB files, RESTORE payloads): it is safe
//!   Rust, never reads or writes outside its slices and returns an error where C returns 0.
//!   The accepted inputs and the output bytes are the same as C's.
//!
//! The settings are Valkey's: `HLOG 16`, `VERY_FAST 1`, `ULTRA_FAST 0`, `STRICT_ALIGN 0`,
//! `CHECK_INPUT 1`, 32-bit hash slots holding offsets from the start of the input.

const HLOG: u32 = 16;
const HSIZE: usize = 1 << HLOG;
const MAX_LIT: usize = 1 << 5;
const MAX_OFF: usize = 1 << 13;
const MAX_REF: usize = (1 << 8) + (1 << 3);

#[inline(always)]
fn frst(p: &[u8], i: usize) -> u32 {
    ((p[i] as u32) << 8) | p[i + 1] as u32
}
#[inline(always)]
fn next(v: u32, p: &[u8], i: usize) -> u32 {
    (v << 8) | p[i + 2] as u32
}
/// `IDX(h)` for `VERY_FAST`: `(((h >> (24 - HLOG)) - h * 5) & (HSIZE - 1))` in `unsigned int`.
#[inline(always)]
fn idx(h: u32) -> usize {
    ((h >> (3 * 8 - HLOG)).wrapping_sub(h.wrapping_mul(5)) as usize) & (HSIZE - 1)
}

/// Compresses `input` into `out`. Returns the compressed length, or 0 when the input is empty,
/// `out` is empty, or the result would not fit in `out` (the data is not compressible enough).
/// `out` may be any size; nothing is written outside it.
///
/// Port of valkey-9.1.2 lzf_c.c:lzf_compress, with a zeroed hash table.
pub fn compress(input: &[u8], out: &mut [u8]) -> usize {
    // port of valkey-9.1.2 lzf_c.c:lzf_compress
    let in_len = input.len();
    let out_len = out.len();
    if in_len == 0 || out_len == 0 {
        return 0;
    }
    // C stores 32-bit offsets (LZF_USE_OFFSETS) and would wrap past 4 GiB; refuse instead.
    if in_len > u32::MAX as usize {
        return 0;
    }
    // Zeroed (calloc) so the output is deterministic: slot 0 means "empty", as in C.
    let mut htab: Vec<u32> = vec![0; HSIZE];

    let mut ip = 0usize;
    // `op` starts at 1: byte 0 is the first literal-run control byte.
    let mut op = 1usize;
    let mut lit = 0usize;
    // C: `while (ip < in_end - 2)`; also reads input[0..2] first (only used inside the loop).
    let mut hval = if in_len >= 2 { frst(input, 0) } else { 0 };

    while ip + 2 < in_len {
        hval = next(hval, input, ip);
        let hslot = idx(hval);
        let slot = htab[hslot];
        // `ref = *hslot ? (*hslot + bias) : NULL`
        let rf = if slot != 0 { Some(slot as usize) } else { None };
        htab[hslot] = ip as u32;

        let matched = match rf {
            // `(off = ip - ref - 1) < MAX_OFF`, an unsigned compare that fails for ref >= ip.
            Some(r) => {
                let off = ip.wrapping_sub(r).wrapping_sub(1);
                off < MAX_OFF
                    && r > 0
                    && input[r + 2] == input[ip + 2]
                    && input[r] == input[ip]
                    && input[r + 1] == input[ip + 1]
            }
            None => false,
        };

        if matched {
            let r = rf.unwrap_or(0);
            let off = ip - r - 1;
            // match found at *ref++
            let mut len = 2usize;
            let mut maxlen = in_len - ip - len;
            if maxlen > MAX_REF {
                maxlen = MAX_REF;
            }

            // first a faster conservative test, then the exact but rare one
            if op + 3 + 1 >= out_len && op - usize::from(lit == 0) + 3 + 1 >= out_len {
                return 0;
            }

            out[op - lit - 1] = (lit as u8).wrapping_sub(1); // stop run
            if lit == 0 {
                op -= 1; // undo run if length is zero
            }

            // The C `for (;;) { ...; break; }` runs once.
            if maxlen > 16 {
                // 16 unrolled compares, stopping at the first mismatch
                let mut stopped = false;
                for _ in 0..16 {
                    len += 1;
                    if input[r + len] != input[ip + len] {
                        stopped = true;
                        break;
                    }
                }
                if !stopped {
                    loop {
                        len += 1;
                        if !(len < maxlen && input[r + len] == input[ip + len]) {
                            break;
                        }
                    }
                }
            } else {
                loop {
                    len += 1;
                    if !(len < maxlen && input[r + len] == input[ip + len]) {
                        break;
                    }
                }
            }

            len -= 2; // len is now #octets - 1
            ip += 1;

            if len < 7 {
                out[op] = ((off >> 8) + (len << 5)) as u8;
                op += 1;
            } else {
                out[op] = ((off >> 8) + (7 << 5)) as u8;
                op += 1;
                out[op] = (len - 7) as u8;
                op += 1;
            }
            out[op] = off as u8;
            op += 1;

            lit = 0;
            op += 1; // start run

            ip += len + 1;

            if ip + 2 >= in_len {
                break;
            }

            // VERY_FAST: re-hash only the last two positions of the match.
            ip -= 2;
            hval = frst(input, ip);

            hval = next(hval, input, ip);
            htab[idx(hval)] = ip as u32;
            ip += 1;

            hval = next(hval, input, ip);
            htab[idx(hval)] = ip as u32;
            ip += 1;
        } else {
            // one more literal byte we must copy
            if op >= out_len {
                return 0;
            }
            lit += 1;
            out[op] = input[ip];
            op += 1;
            ip += 1;

            if lit == MAX_LIT {
                out[op - lit - 1] = (lit as u8) - 1; // stop run
                lit = 0;
                op += 1; // start run
            }
        }
    }

    if op + 3 > out_len {
        // at most 3 bytes can be missing here
        return 0;
    }

    while ip < in_len {
        lit += 1;
        out[op] = input[ip];
        op += 1;
        ip += 1;

        if lit == MAX_LIT {
            out[op - lit - 1] = (lit as u8) - 1; // stop run
            lit = 0;
            op += 1; // start run
        }
    }

    out[op - lit - 1] = (lit as u8).wrapping_sub(1); // end run
    if lit == 0 {
        op -= 1; // undo run if length is zero
    }

    op
}

/// Why [`decompress`] refused its input (C sets `errno` and returns 0).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LzfError {
    /// The output would not fit in the buffer (`E2BIG`).
    OutputTooSmall,
    /// The input is truncated or a back reference points before the start of the output
    /// (`EINVAL`).
    Corrupt,
}

/// Decompresses `input` into `out` and returns the number of bytes written. Never reads or
/// writes outside the two slices. The output may be shorter than `out` (C does not require an
/// exact fit; callers that know the size must compare the result).
///
/// Port of valkey-9.1.2 lzf_d.c:lzf_decompress.
pub fn decompress(input: &[u8], out: &mut [u8]) -> Result<usize, LzfError> {
    // port of valkey-9.1.2 lzf_d.c:lzf_decompress
    let in_len = input.len();
    let out_len = out.len();
    let mut ip = 0usize;
    let mut op = 0usize;

    while ip < in_len {
        let ctrl = input[ip] as usize;
        ip += 1;

        if ctrl < (1 << 5) {
            // literal run
            let n = ctrl + 1;
            if op + n > out_len {
                return Err(LzfError::OutputTooSmall);
            }
            if ip + n > in_len {
                return Err(LzfError::Corrupt);
            }
            out[op..op + n].copy_from_slice(&input[ip..ip + n]);
            op += n;
            ip += n;
        } else {
            // back reference
            let mut len = ctrl >> 5;
            let hi = (ctrl & 0x1f) << 8;

            if ip >= in_len {
                return Err(LzfError::Corrupt);
            }
            if len == 7 {
                len += input[ip] as usize;
                ip += 1;
                if ip >= in_len {
                    return Err(LzfError::Corrupt);
                }
            }
            let back = hi + 1 + input[ip] as usize;
            ip += 1;

            if op + len + 2 > out_len {
                return Err(LzfError::OutputTooSmall);
            }
            if back > op {
                return Err(LzfError::Corrupt);
            }

            let len = len + 2;
            let from = op - back;
            if back >= len {
                // disjunct areas
                out.copy_within(from..from + len, op);
            } else {
                // overlapping: byte by byte, so the repeated pattern extends
                for i in 0..len {
                    out[op + i] = out[from + i];
                }
            }
            op += len;
        }
    }

    Ok(op)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn roundtrip(data: &[u8]) -> Option<Vec<u8>> {
        let mut c = vec![0u8; data.len()];
        let n = compress(data, &mut c);
        if n == 0 {
            return None;
        }
        c.truncate(n);
        let mut d = vec![0u8; data.len()];
        assert_eq!(decompress(&c, &mut d), Ok(data.len()));
        assert_eq!(d, data);
        Some(c)
    }

    #[test]
    fn compresses_and_roundtrips_repetitive_data() {
        let data: Vec<u8> = b"hello world, hello world, hello world! "
            .iter()
            .cycle()
            .take(1000)
            .copied()
            .collect();
        let c = roundtrip(&data).expect("compressible");
        assert!(c.len() < data.len() / 4);
        let zeros = vec![0u8; 5000];
        assert!(roundtrip(&zeros).expect("compressible").len() < 100);
    }

    #[test]
    fn output_is_deterministic() {
        let data: Vec<u8> = (0..4000u32).map(|i| (i % 37) as u8).collect();
        let a = roundtrip(&data).expect("compressible");
        let b = roundtrip(&data).expect("compressible");
        assert_eq!(a, b);
    }

    #[test]
    fn incompressible_and_tiny_inputs_return_zero_or_roundtrip() {
        assert_eq!(compress(&[], &mut [0u8; 8]), 0);
        assert_eq!(compress(&[1, 2, 3], &mut []), 0);
        let mut x = 0x1234_5678u32;
        let noise: Vec<u8> = (0..2000)
            .map(|_| {
                x = x.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                (x >> 24) as u8
            })
            .collect();
        assert!(roundtrip(&noise).is_none());
        for n in 1..40 {
            let d: Vec<u8> = (0..n as u8).collect();
            let mut out = vec![0u8; n];
            let c = compress(&d, &mut out);
            assert!(c == 0 || c <= n);
        }
    }

    #[test]
    fn every_output_size_is_safe() {
        let data: Vec<u8> = b"abcabcabcabcabcabcabc-xyzxyzxyzxyz-12345678".repeat(8);
        for out_len in 0..data.len() {
            let mut out = vec![0xAAu8; out_len];
            let n = compress(&data, &mut out);
            assert!(n <= out_len);
        }
    }

    #[test]
    fn decompress_rejects_hostile_input_without_panicking() {
        let mut out = [0u8; 16];
        // literal run longer than the input
        assert_eq!(decompress(&[5, 1, 2], &mut out), Err(LzfError::Corrupt));
        // literal run longer than the output
        assert_eq!(
            decompress(
                &[
                    31, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20,
                    21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31
                ],
                &mut out
            ),
            Err(LzfError::OutputTooSmall)
        );
        // back reference before the start of the output
        assert_eq!(
            decompress(&[0, 7, 0x20, 5], &mut out),
            Err(LzfError::Corrupt)
        );
        // truncated back references
        assert_eq!(decompress(&[0, 7, 0x20], &mut out), Err(LzfError::Corrupt));
        assert_eq!(decompress(&[0, 7, 0xE0], &mut out), Err(LzfError::Corrupt));
        assert_eq!(
            decompress(&[0, 7, 0xE0, 3], &mut out),
            Err(LzfError::Corrupt)
        );
        // reference whose copy overruns the output
        assert_eq!(
            decompress(&[0, 7, 0xE0, 200, 0, 0], &mut out),
            Err(LzfError::OutputTooSmall)
        );
        assert_eq!(decompress(&[], &mut out), Ok(0));
        assert_eq!(decompress(&[0, 7], &mut []), Err(LzfError::OutputTooSmall));
    }

    #[test]
    fn decompress_overlapping_reference_extends_a_run() {
        // literal 'a', then a reference of length 5 at distance 1.
        let mut out = [0u8; 6];
        assert_eq!(decompress(&[0, b'a', 0x60, 0], &mut out), Ok(6));
        assert_eq!(&out, b"aaaaaa");
    }

    #[test]
    fn random_garbage_never_panics() {
        let mut x = 0x9E37_79B9u32;
        let mut next = || {
            x ^= x << 13;
            x ^= x >> 17;
            x ^= x << 5;
            x
        };
        for _ in 0..3000 {
            let len = (next() % 64) as usize;
            let input: Vec<u8> = (0..len).map(|_| next() as u8).collect();
            let mut out = vec![0u8; (next() % 300) as usize];
            let _ = decompress(&input, &mut out);
        }
    }
}
