//! Differential tests: the Rust ziplist reader (`encodings::ziplist`) against Valkey 9.1.2's own
//! ziplist.c (vendored in `oracle/`). The C side builds the blobs with `ziplistPush` and
//! validates with `ziplistValidateIntegrity`; the Rust side must accept and reject the same
//! blobs, and decode the same entries, including on truncated and byte-mutated blobs.
#![cfg(all(not(windows), not(miri)))]

extern crate encodings_oracle;

// Size-class allocator builds: every oracle test binary installs the accounted global
// allocator (this target is read-only and never queries size classes, but uniformity
// keeps feature-unified builds from mixing allocators).
#[cfg(all(any(feature = "jemalloc", feature = "mimalloc"), not(miri)))]
alloc_acct::install_global_allocator!();

use encodings::ziplist::{self, Entry};
use proptest::prelude::*;

unsafe extern "C" {
    fn oracle_zl_validate(zl: *mut u8, size: usize, deep: i32, out: *mut u8, cap: usize) -> isize;
    fn oracle_zl_new() -> *mut u8;
    fn oracle_zl_push(zl: *mut u8, s: *const u8, len: usize, tail: i32) -> *mut u8;
    fn oracle_zl_blob_len(zl: *mut u8) -> usize;
    fn oracle_zl_free(zl: *mut u8);
}

/// The C verdict: `None` when ziplistValidateIntegrity rejects, else the entries in the
/// textual form the Rust side produces below.
fn c_validate(blob: &[u8], deep: bool) -> Option<Vec<String>> {
    let mut copy = blob.to_vec(); // the C code takes a mutable pointer; give it its own bytes
    let mut cap = 64 + blob.len() * 16;
    loop {
        let mut out = vec![0u8; cap];
        // SAFETY: `copy` and `out` are valid for the lengths passed.
        let n = unsafe {
            oracle_zl_validate(
                copy.as_mut_ptr(),
                copy.len(),
                i32::from(deep),
                out.as_mut_ptr(),
                out.len(),
            )
        };
        if n == -1 {
            return None;
        }
        if n == -2 {
            cap *= 4;
            continue;
        }
        let out = &out[..n as usize];
        let mut v = Vec::new();
        let mut i = 0;
        while i < out.len() {
            if out[i] == 1 {
                let l = u32::from_le_bytes(out[i + 1..i + 5].try_into().unwrap()) as usize;
                v.push(format!("{:?}", Entry::Str(&out[i + 5..i + 5 + l])));
                i += 5 + l;
            } else {
                v.push(format!(
                    "{:?}",
                    Entry::Int(i64::from_le_bytes(out[i + 1..i + 9].try_into().unwrap()))
                ));
                i += 9;
            }
        }
        return Some(v);
    }
}

fn rs_validate(blob: &[u8], deep: bool) -> Option<Vec<String>> {
    let mut v = Vec::new();
    ziplist::validate_integrity(blob, deep, |e| {
        v.push(format!("{e:?}"));
        true
    })
    .then_some(v)
}

/// A ziplist built by the C library from `items` (strings; integer-looking ones get integer encodings).
fn c_build(items: &[Vec<u8>], head: &[bool]) -> Vec<u8> {
    // SAFETY: the C ziplist is created, grown and freed here; the returned slice is copied before the free.
    unsafe {
        let mut zl = oracle_zl_new();
        for (s, &h) in items.iter().zip(head) {
            zl = oracle_zl_push(zl, s.as_ptr(), s.len(), i32::from(!h));
        }
        let n = oracle_zl_blob_len(zl);
        let v = std::slice::from_raw_parts(zl, n).to_vec();
        oracle_zl_free(zl);
        v
    }
}

fn cases() -> u32 {
    std::env::var("ZL_PROPTEST_CASES")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(3000)
}

fn item() -> impl Strategy<Value = Vec<u8>> {
    prop_oneof![
        3 => proptest::collection::vec(any::<u8>(), 0..80),
        2 => proptest::collection::vec(any::<u8>(), 250..400),
        1 => proptest::collection::vec(any::<u8>(), 16_380..16_400),
        1 => (-3i64..20).prop_map(|v| v.to_string().into_bytes()),
        3 => prop_oneof![Just(127i64), Just(-128), Just(128), Just(32767), Just(-32769), Just(8_388_607), Just(-8_388_609), Just(i64::from(i32::MAX)),
            Just(i64::from(i32::MIN) - 1), Just(i64::MAX), Just(i64::MIN)].prop_map(|v| v.to_string().into_bytes()),
        2 => any::<i64>().prop_map(|v| v.to_string().into_bytes()),
        1 => any::<i32>().prop_map(|v| v.to_string().into_bytes()),
        1 => (-10_000_000i64..10_000_000).prop_map(|v| v.to_string().into_bytes()),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig { cases: cases(), ..ProptestConfig::default() })]

    /// Valid blobs built by the C library: identical verdict and entries.
    #[test]
    fn valid_blobs_agree(items in proptest::collection::vec(item(), 0..60), seed in any::<u64>()) {
        let head: Vec<bool> = (0..items.len()).map(|i| (seed >> (i % 64)) & 1 == 1 && i % 3 == 0).collect();
        let blob = c_build(&items, &head);
        let c = c_validate(&blob, true);
        prop_assert!(c.is_some());
        prop_assert_eq!(&c, &rs_validate(&blob, true));
        prop_assert_eq!(c_validate(&blob, false).is_some(), rs_validate(&blob, false).is_some());
    }

    /// The Rust `build` writes the same bytes as `ziplistPush` at the tail.
    #[test]
    fn build_matches_c(items in proptest::collection::vec(item(), 0..40)) {
        let blob = c_build(&items, &vec![false; items.len()]);
        let entries: Vec<Entry> = items.iter().map(|s| match encodings::listpack::string2ll(s) {
            // ziplist.c zipTryEncoding: only strings under 32 bytes that parse as integers
            Some(v) if !s.is_empty() && s.len() < 32 => Entry::Int(v),
            _ => Entry::Str(s),
        }).collect();
        prop_assert_eq!(ziplist::build(&entries), blob);
    }

    /// Mutated and truncated blobs: same verdict, same entries.
    #[test]
    fn mutated_blobs_agree(
        items in proptest::collection::vec(item(), 0..12),
        edits in proptest::collection::vec((any::<prop::sample::Index>(), any::<u8>()), 0..4),
        cut in proptest::option::of(any::<prop::sample::Index>()),
        deep in prop::bool::weighted(0.9),
    ) {
        let mut blob = c_build(&items, &vec![false; items.len()]);
        for (i, v) in &edits {
            if !blob.is_empty() { let k = i.index(blob.len()); blob[k] = *v; }
        }
        if let Some(c) = cut { let k = c.index(blob.len() + 1); blob.truncate(k); }
        prop_assert_eq!(c_validate(&blob, deep), rs_validate(&blob, deep));
    }
}

/// Targeted: every single-byte value at every position of a blob using all encodings.
#[test]
fn every_byte_every_position_agrees() {
    let items: Vec<Vec<u8>> = [
        "",
        "hi",
        "5",
        "-1",
        "127",
        "300",
        "70000",
        "9000000",
        "3000000000",
        "9223372036854775807",
    ]
    .iter()
    .map(|s| s.as_bytes().to_vec())
    .chain([vec![b'q'; 70], vec![b'w'; 300]])
    .collect();
    let blob = c_build(&items, &vec![false; items.len()]);
    assert!(c_validate(&blob, true).is_some());
    for i in 0..blob.len() {
        for v in 0..=255u8 {
            let mut b = blob.clone();
            b[i] = v;
            assert_eq!(
                c_validate(&b, true),
                rs_validate(&b, true),
                "pos {i} value {v}"
            );
        }
    }
}

// ---- RDB fixtures built from ziplists made by Valkey's own ziplist.c ----

fn rdb_len(o: &mut Vec<u8>, n: usize) {
    if n < 1 << 6 {
        o.push(n as u8);
    } else if n < 1 << 14 {
        o.extend_from_slice(&[0x40 | (n >> 8) as u8, n as u8]);
    } else {
        o.push(0x80);
        o.extend_from_slice(&(n as u32).to_be_bytes());
    }
}

fn rdb_str(o: &mut Vec<u8>, s: &[u8]) {
    rdb_len(o, s.len());
    o.extend_from_slice(s);
}

/// rdb crc64 (Jones polynomial, reflected, init 0, no final xor), bit by bit.
fn crc64(mut crc: u64, data: &[u8]) -> u64 {
    for &b in data {
        crc ^= u64::from(b);
        for _ in 0..8 {
            crc = if crc & 1 == 1 {
                (crc >> 1) ^ 0x95AC_9329_AC4B_C9B5
            } else {
                crc >> 1
            };
        }
    }
    crc
}

fn typed(code: u8, key: &[u8], f: impl FnOnce(&mut Vec<u8>)) -> Vec<u8> {
    let mut o = vec![code];
    rdb_str(&mut o, key);
    f(&mut o);
    o
}

/// With `ZL_FIXTURE_OUT=<dir>`, writes `c-built.rdb` (REDIS0009 header, list types 10 and 14)
/// whose ziplists were created by `ziplistPush`. The server crate's cross-check test loads it
/// into FerroKV and Valkey (`ZIPLIST_FIXTURE_DIR`) and compares `DEBUG DIGEST`.
#[test]
fn write_c_built_fixture() {
    let Ok(dir) = std::env::var("ZL_FIXTURE_OUT") else {
        return;
    };
    let strs = |v: &[&str]| v.iter().map(|s| s.as_bytes().to_vec()).collect::<Vec<_>>();
    let build = |v: &[Vec<u8>]| c_build(v, &vec![false; v.len()]);
    let small = build(&strs(&[
        "a",
        "b",
        "1",
        "300",
        "hello world",
        "-5",
        "9223372036854775807",
        "-8388608",
        "0",
        "12",
        "13",
        "",
    ]));
    let big = build(
        &(0..500)
            .map(|i| format!("element-number-{i:04}").into_bytes())
            .collect::<Vec<_>>(),
    );
    let n1 = build(
        &(0..100)
            .map(|i: i32| i.to_string().into_bytes())
            .collect::<Vec<_>>(),
    );
    let n2 = build(&[vec![b'x'; 200], vec![b'y'; 20_000]]);
    let n3 = build(&strs(&["tail-a", "tail-b", "77777"]));
    let empty = build(&[]);
    let many = build(
        &(0..70_000)
            .map(|i: i32| (i % 1000).to_string().into_bytes())
            .collect::<Vec<_>>(),
    );
    // Head pushes (ziplist order is reversed for those): still a valid ziplist.
    let heads = c_build(
        &strs(&["h1", "h2", "h3", "7"]).to_vec(),
        &[true, true, false, true],
    );
    let mut o = b"REDIS0009".to_vec();
    for (k, v) in [
        ("redis-ver", "6.2.6"),
        ("ctime", "1700000000"),
        ("used-mem", "1048576"),
        ("aof-preamble", "0"),
    ] {
        o.push(250);
        rdb_str(&mut o, k.as_bytes());
        rdb_str(&mut o, v.as_bytes());
    }
    o.extend_from_slice(&[254, 0, 251, 7, 0]);
    o.extend(typed(10, b"zl:small", |o| rdb_str(o, &small)));
    o.extend(typed(10, b"zl:big", |o| rdb_str(o, &big)));
    o.extend(typed(14, b"ql:v1", |o| {
        rdb_len(o, 4);
        for n in [&n1, &n2, &empty, &n3] {
            rdb_str(o, n);
        }
    }));
    o.extend(typed(14, b"ql:many", |o| {
        rdb_len(o, 1);
        rdb_str(o, &many);
    }));
    o.extend(typed(10, b"zl:ttl", |o| rdb_str(o, &heads)));
    o.extend(typed(14, b"ql:one", |o| {
        rdb_len(o, 1);
        rdb_str(o, &n3);
    }));
    o.extend(typed(0, b"plain", |o| rdb_str(o, b"value")));
    o.push(255);
    let crc = crc64(0, &o);
    o.extend_from_slice(&crc.to_le_bytes());
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(std::path::Path::new(&dir).join("c-built.rdb"), o).unwrap();
}
