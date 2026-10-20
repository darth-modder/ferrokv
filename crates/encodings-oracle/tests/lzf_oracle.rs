//! Differential tests: the Rust LZF port against Valkey 9.1.2's own lzf_c.c / lzf_d.c.
//!
//! lzf_c.c is compiled with `INIT_HTAB=1` (zeroed hash table; Valkey's default leaves it
//! uninitialised, so its output can vary), which is what the Rust port does, so the compressed
//! bytes must be identical. The whole output buffer is compared, not only the returned prefix.
//! The decompressor is compared on arbitrary and mutated input: same accept/reject decision,
//! same returned length, same output buffer.
#![cfg(all(not(windows), not(miri)))]

// Links the C archives that the crate's build script compiles.
extern crate encodings_oracle;

use encodings::lzf;
use proptest::prelude::*;

unsafe extern "C" {
    fn lzf_compress(inp: *const u8, in_len: usize, out: *mut u8, out_len: usize) -> usize;
    fn lzf_decompress(inp: *const u8, in_len: usize, out: *mut u8, out_len: usize) -> usize;
}

const CANARY: u8 = 0xA5;

fn c_compress(input: &[u8], out_len: usize) -> (usize, Vec<u8>) {
    let mut out = vec![CANARY; out_len];
    // SAFETY: both buffers are valid for the lengths passed.
    let n = unsafe { lzf_compress(input.as_ptr(), input.len(), out.as_mut_ptr(), out.len()) };
    (n, out)
}

fn rs_compress(input: &[u8], out_len: usize) -> (usize, Vec<u8>) {
    let mut out = vec![CANARY; out_len];
    let n = lzf::compress(input, &mut out);
    (n, out)
}

fn c_decompress(input: &[u8], out_len: usize) -> (usize, Vec<u8>) {
    let mut out = vec![CANARY; out_len];
    // SAFETY: both buffers are valid for the lengths passed.
    let n = unsafe { lzf_decompress(input.as_ptr(), input.len(), out.as_mut_ptr(), out.len()) };
    (n, out)
}

fn check_compress(input: &[u8], out_len: usize) {
    let (cn, cout) = c_compress(input, out_len);
    let (rn, rout) = rs_compress(input, out_len);
    assert_eq!(
        rn,
        cn,
        "returned length (in_len {}, out_len {out_len})",
        input.len()
    );
    assert_eq!(
        rout,
        cout,
        "output buffer (in_len {}, out_len {out_len})",
        input.len()
    );
    if cn > 0 {
        // both decompressors give the original back
        let (dn, dout) = c_decompress(&cout[..cn], input.len());
        assert_eq!(dn, input.len());
        assert_eq!(dout, input);
        let mut d = vec![0u8; input.len()];
        assert_eq!(lzf::decompress(&cout[..cn], &mut d), Ok(input.len()));
        assert_eq!(d, input);
    }
}

fn check_decompress(input: &[u8], out_len: usize) {
    let (cn, cout) = c_decompress(input, out_len);
    let mut rout = vec![CANARY; out_len];
    let r = lzf::decompress(input, &mut rout);
    match r {
        Ok(n) => assert_eq!(n, cn, "length for {input:?} out_len {out_len}"),
        Err(_) => assert_eq!(
            cn, 0,
            "Rust rejected, C returned {cn}: {input:?} out_len {out_len}"
        ),
    }
    assert_eq!(rout, cout, "output buffer for {input:?} out_len {out_len}");
}

/// Structured data: a mix of runs, repeated chunks (near and far back references) and noise.
fn structured(seed: &[(u8, u16, u8)]) -> Vec<u8> {
    let mut v: Vec<u8> = Vec::new();
    for &(kind, n, b) in seed {
        let n = n as usize % 700 + 1;
        match kind % 6 {
            0 => v.extend(std::iter::repeat_n(b, n)),
            1 => {
                // repeat the last chunk
                let from = v.len().saturating_sub(n);
                let chunk: Vec<u8> = v[from..].to_vec();
                v.extend_from_slice(&chunk);
            }
            2 => v.extend((0..n).map(|i| b.wrapping_add((i * 7) as u8))),
            3 => v.extend((0..n).map(|i| b"abcdefghij"[(i * 3 + b as usize) % 10])),
            4 => {
                // far back reference: copy from an early position
                if v.len() > n {
                    let from = (b as usize * 37) % (v.len() - n);
                    let chunk: Vec<u8> = v[from..from + n].to_vec();
                    v.extend_from_slice(&chunk);
                }
            }
            _ => {
                let mut x = (b as u32).wrapping_mul(2654435761).wrapping_add(n as u32);
                v.extend((0..n).map(|_| {
                    x = x.wrapping_mul(1664525).wrapping_add(1013904223);
                    (x >> 24) as u8
                }));
            }
        }
    }
    v
}

fn cases() -> u32 {
    std::env::var("LZF_PROPTEST_CASES")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(20_000)
}

proptest! {
    #![proptest_config(ProptestConfig { cases: cases(), failure_persistence: None, .. ProptestConfig::default() })]

    #[test]
    fn compress_matches_c_on_structured_data(
        seed in proptest::collection::vec((any::<u8>(), any::<u16>(), any::<u8>()), 1..40),
        out_pick in 0u8..8,
        delta in 0usize..64,
    ) {
        let data = structured(&seed);
        let out_len = match out_pick {
            0 => data.len(),
            1 => data.len().saturating_sub(delta),
            2 => data.len() + delta,
            3 => delta,
            4 => data.len() / 2,
            5 => data.len().saturating_sub(8),
            6 => data.len().saturating_sub(48),
            _ => data.len(),
        };
        check_compress(&data, out_len);
    }

    #[test]
    fn compress_matches_c_on_random_bytes(data in proptest::collection::vec(any::<u8>(), 0..3000), delta in 0usize..40) {
        check_compress(&data, data.len());
        check_compress(&data, data.len() + delta);
        check_compress(&data, data.len().saturating_sub(delta));
    }

    #[test]
    fn compress_matches_c_on_tiny_inputs(data in proptest::collection::vec(0u8..3, 0..24), out_len in 0usize..40) {
        check_compress(&data, out_len);
    }

    #[test]
    fn decompress_matches_c_on_arbitrary_input(
        input in proptest::collection::vec(any::<u8>(), 0..200),
        out_len in 0usize..600,
    ) {
        check_decompress(&input, out_len);
    }

    /// Valid streams with a few mutated bytes, truncated, or extended: the interesting rejects.
    #[test]
    fn decompress_matches_c_on_mutated_streams(
        seed in proptest::collection::vec((any::<u8>(), any::<u16>(), any::<u8>()), 1..20),
        muts in proptest::collection::vec((any::<u16>(), any::<u8>()), 0..4),
        cut in 0usize..16,
        out_delta in -20isize..20,
    ) {
        let data = structured(&seed);
        let (n, out) = c_compress(&data, data.len() + 64);
        prop_assume!(n > 0);
        let mut stream = out[..n].to_vec();
        for (pos, b) in muts {
            let i = pos as usize % stream.len();
            stream[i] = b;
        }
        let keep = stream.len().saturating_sub(cut);
        stream.truncate(keep.max(1));
        let out_len = (data.len() as isize + out_delta).max(0) as usize;
        check_decompress(&stream, out_len);
    }
}

#[test]
fn boundary_inputs_match_c() {
    // lengths around the hash, literal-run (32), reference (264) and window (8192) limits
    for len in [
        1usize, 2, 3, 4, 5, 6, 7, 8, 9, 15, 16, 17, 18, 19, 20, 31, 32, 33, 34, 35, 47, 48, 49, 63,
        64, 255, 256, 257, 258, 259, 260, 261, 262, 263, 264, 265, 266, 267, 268, 270, 300, 8191,
        8192, 8193, 8194, 8195, 16384, 70_000,
    ] {
        for pat in 0..4u8 {
            let data: Vec<u8> = (0..len)
                .map(|i| match pat {
                    0 => 0,
                    1 => (i % 2) as u8,
                    2 => b"xyzxyzxyzq"[i % 10],
                    _ => (i / 300) as u8,
                })
                .collect();
            for out_len in [
                len,
                len + 1,
                len.saturating_sub(1),
                len / 2,
                len.saturating_sub(8),
                8,
                1,
            ] {
                check_compress(&data, out_len);
            }
        }
    }
}

/// A long deterministic fuzz of compress + decompress on mixed data.
#[test]
fn fuzz_compress_and_decompress() {
    let total: u64 = std::env::var("LZF_FUZZ_OPS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(if cfg!(debug_assertions) {
            3_000
        } else {
            200_000
        });
    let mut x = 0x2545_F491_4F6C_DD1Du64;
    let mut next = move || {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x
    };
    for _ in 0..total {
        let nseeds = 1 + (next() % 12) as usize;
        let seed: Vec<(u8, u16, u8)> = (0..nseeds)
            .map(|_| (next() as u8, next() as u16, next() as u8))
            .collect();
        let data = structured(&seed);
        let out_len = match next() % 5 {
            0 => data.len() / 2,
            1 => data.len() + 4,
            _ => data.len(),
        };
        check_compress(&data, out_len);
        // decompress a corrupted version of a good stream
        let (n, out) = c_compress(&data, data.len());
        if n > 0 && next() % 4 == 0 {
            let mut s = out[..n].to_vec();
            let i = (next() % s.len() as u64) as usize;
            s[i] = next() as u8;
            check_decompress(&s, data.len());
        }
    }
}

#[cfg(all(any(feature = "jemalloc", feature = "mimalloc"), not(miri)))]
#[global_allocator]
static TEST_ALLOC: alloc_acct::AccountedAllocator = alloc_acct::AccountedAllocator;
