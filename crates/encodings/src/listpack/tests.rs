//! Unit tests (pure Rust, Miri-clean). The differential tests against the C listpack are in
//! `tests/oracle.rs`.
use super::*;

/// Test-only owning handle so tests cannot leak; the production value is the bare pointer.
struct Lp(*mut u8);
impl Lp {
    fn new() -> Self {
        Lp(lp_new(0))
    }
    fn bytes(&self) -> &[u8] {
        // SAFETY: self.0 is a live listpack.
        unsafe { lp_as_slice(self.0) }
    }
    fn items(&self) -> Vec<Vec<u8>> {
        let mut v = Vec::new();
        // SAFETY: self.0 is a live valid listpack.
        unsafe {
            let mut p = lp_first(self.0);
            while !p.is_null() {
                v.push(match lp_value(p) {
                    Value::Int(i) => i.to_string().into_bytes(),
                    Value::Str(s) => s.to_vec(),
                });
                p = lp_next(self.0, p);
            }
        }
        v
    }
    fn items_rev(&self) -> Vec<Vec<u8>> {
        let mut v = Vec::new();
        // SAFETY: self.0 is a live valid listpack.
        unsafe {
            let mut p = lp_last(self.0);
            while !p.is_null() {
                v.push(match lp_value(p) {
                    Value::Int(i) => i.to_string().into_bytes(),
                    Value::Str(s) => s.to_vec(),
                });
                p = lp_prev(self.0, p);
            }
        }
        v.reverse();
        v
    }
    fn check(&self, model: &[Vec<u8>]) {
        assert_eq!(self.items(), model);
        assert_eq!(self.items_rev(), model);
        // SAFETY: self.0 is a live valid listpack.
        unsafe {
            assert_eq!(lp_length(self.0), model.len());
            assert_eq!(lp_bytes(self.0), self.bytes().len());
            assert!(lp_validate_integrity(self.0, self.bytes().len(), None));
            let mut n = 0;
            let mut cb = |_p: *mut u8, _h: u32| {
                n += 1;
                true
            };
            assert!(lp_validate_integrity(
                self.0,
                self.bytes().len(),
                Some(&mut cb)
            ));
            assert_eq!(n, model.len());
            // Exact growth: the allocation is exactly the used bytes (system allocator model).
            #[cfg(not(any(feature = "jemalloc", feature = "mimalloc")))]
            assert_eq!(lp_alloc_bytes(self.0), lp_bytes(self.0));
        }
    }
}
impl Drop for Lp {
    fn drop(&mut self) {
        // SAFETY: live listpack owned by this handle.
        unsafe { lp_free(self.0) }
    }
}

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

const BOUNDARY_INTS: [i64; 22] = [
    0,
    1,
    127,
    128,
    -1,
    -4096,
    -4097,
    4095,
    4096,
    32767,
    32768,
    -32768,
    -32769,
    8388607,
    8388608,
    -8388608,
    -8388609,
    2147483647,
    2147483648,
    -2147483648,
    -2147483649,
    i64::MAX,
];

fn gen_value(r: &mut Rng) -> Vec<u8> {
    match r.below(6) {
        0 => BOUNDARY_INTS[r.below(22) as usize].to_string().into_bytes(),
        1 => (r.next() as i64).to_string().into_bytes(),
        2 => {
            let lens = [
                0usize, 1, 2, 62, 63, 64, 65, 125, 126, 127, 128, 4094, 4095, 4096, 4097,
            ];
            let n = lens[r.below(lens.len() as u64) as usize];
            vec![b'a' + r.below(26) as u8; n]
        }
        3 => {
            // Integer-looking strings that must stay strings.
            let c = [
                &b"007"[..],
                b"-0",
                b"+5",
                b" 1",
                b"9223372036854775808",
                b"1.5",
                b"",
            ];
            c[r.below(7) as usize].to_vec()
        }
        4 => (i64::MIN).to_string().into_bytes(),
        _ => {
            let n = r.below(40) as usize;
            (0..n).map(|_| r.next() as u8).collect()
        }
    }
}

#[test]
fn empty_listpack_bytes() {
    let lp = Lp::new();
    assert_eq!(lp.bytes(), &[7, 0, 0, 0, 0, 0, 0xFF]);
    lp.check(&[]);
    // SAFETY: live listpack.
    unsafe {
        assert!(lp_first(lp.0).is_null());
        assert!(lp_last(lp.0).is_null());
        assert!(lp_seek(lp.0, 0).is_null());
        assert!(lp_seek(lp.0, -1).is_null());
    }
}

#[test]
fn known_vectors() {
    let mut lp = Lp::new();
    // SAFETY: live listpack.
    unsafe {
        lp.0 = lp_append_integer(lp.0, 1);
        lp.0 = lp_append(lp.0, b"ab");
        lp.0 = lp_append_integer(lp.0, -1);
    }
    // 7bit(1)+bl(1): 01 01 | 6bit str "ab": 82 61 62 | bl 03 | -1 as 13bit: DF FF | bl 02
    assert_eq!(
        lp.bytes(),
        &[
            16, 0, 0, 0, 3, 0, 0x01, 0x01, 0x82, b'a', b'b', 0x03, 0xDF, 0xFF, 0x02, 0xFF
        ]
    );
}

#[test]
fn string2ll_cases() {
    assert_eq!(string2ll(b"0"), Some(0));
    assert_eq!(string2ll(b"-1"), Some(-1));
    assert_eq!(string2ll(b"9223372036854775807"), Some(i64::MAX));
    assert_eq!(string2ll(b"-9223372036854775808"), Some(i64::MIN));
    for bad in [
        &b""[..],
        b"-",
        b"-0",
        b"00",
        b"01",
        b"+1",
        b" 1",
        b"1 ",
        b"9223372036854775808",
        b"-9223372036854775809",
        b"123456789012345678901",
        b"1a",
    ] {
        assert_eq!(string2ll(bad), None, "{bad:?}");
    }
}

#[test]
fn ll2string_cases() {
    let mut b = [0u8; LP_INTBUF_SIZE];
    for v in [0i64, 5, -5, 12345, i64::MAX, i64::MIN] {
        let n = ll2string(&mut b, v);
        assert_eq!(&b[..n], v.to_string().as_bytes());
    }
    assert_eq!(ll2string(&mut [0u8; 3], 1234), 0);
}

#[test]
fn ll2string_nul_position_when_the_buffer_is_too_small_matches_util_c() {
    // Positive: NUL at dst[0]. Negative: '-' stays and the NUL is at dst[1] (util.c writes the
    // sign, then fails inside ull2string); with room for only the sign, NUL at dst[0].
    let mut b = [0xAAu8; 8];
    assert_eq!(ll2string(&mut b[..3], 1234), 0);
    assert_eq!(&b[..4], &[0, 0xAA, 0xAA, 0xAA]);
    let mut b = [0xAAu8; 8];
    assert_eq!(ll2string(&mut b[..3], -123), 0);
    assert_eq!(&b[..4], &[b'-', 0, 0xAA, 0xAA]);
    let mut b = [0xAAu8; 8];
    assert_eq!(ll2string(&mut b[..1], -5), 0);
    assert_eq!(&b[..2], &[0, 0xAA]);
    let mut b = [0xAAu8; 8];
    assert_eq!(ll2string(&mut b[..0], 5), 0);
    assert_eq!(b[0], 0xAA);
    // Exact fit: digits plus NUL.
    let mut b = [0xAAu8; 8];
    assert_eq!(ll2string(&mut b[..4], -12), 3);
    assert_eq!(&b[..4], b"-12\0");
}

#[test]
fn random_ops_match_model() {
    let iters = if cfg!(miri) { 2 } else { 300 };
    let ops = if cfg!(miri) { 40 } else { 120 };
    for seed in 1..=iters {
        let mut r = Rng(0x9E37_79B9_7F4A_7C15 ^ (seed as u64) << 20);
        let mut lp = Lp::new();
        let mut model: Vec<Vec<u8>> = Vec::new();
        for _ in 0..ops {
            let v = gen_value(&mut r);
            let n = model.len();
            // SAFETY: `lp.0` is a live valid listpack and every entry pointer comes from it.
            unsafe {
                match r.below(9) {
                    0 => {
                        lp.0 = lp_append(lp.0, &v);
                        model.push(v);
                    }
                    1 => {
                        lp.0 = lp_prepend(lp.0, &v);
                        model.insert(0, v);
                    }
                    2 if n > 0 => {
                        let i = r.below(n as u64) as usize;
                        let p = lp_seek(lp.0, i as i64);
                        assert!(!p.is_null());
                        lp.0 = lp_insert_string(lp.0, &v, p, Where::Before, ptr::null_mut());
                        model.insert(i, v);
                    }
                    3 if n > 0 => {
                        let i = r.below(n as u64) as usize;
                        let p = lp_seek(lp.0, i as i64 - n as i64);
                        lp.0 = lp_insert_string(lp.0, &v, p, Where::After, ptr::null_mut());
                        model.insert(i + 1, v);
                    }
                    4 if n > 0 => {
                        let i = r.below(n as u64) as usize;
                        let mut p = lp_seek(lp.0, i as i64);
                        lp.0 = lp_replace(lp.0, &mut p, &v);
                        assert_eq!(lp_value(p), lp_value(lp_seek(lp.0, i as i64)));
                        model[i] = v;
                    }
                    5 if n > 0 => {
                        let i = r.below(n as u64) as usize;
                        let p = lp_seek(lp.0, i as i64);
                        let mut np = ptr::null_mut();
                        lp.0 = lp_delete(lp.0, p, &mut np);
                        assert_eq!(np, lp_seek(lp.0, i as i64));
                        model.remove(i);
                    }
                    6 if n > 0 => {
                        let i = r.below(n as u64 + 2) as i64 - 1;
                        let num = r.below(n as u64 + 2);
                        lp.0 = lp_delete_range(lp.0, i, num);
                        let start = if i < 0 { n as i64 + i } else { i };
                        if start >= 0 && (start as usize) < n {
                            let end = (start as usize + num as usize).min(n);
                            model.drain(start as usize..end);
                        }
                    }
                    7 if n > 1 => {
                        let a = r.below(n as u64) as usize;
                        let b = a + 1 + r.below((n - a) as u64) as usize - 1;
                        let ps: Vec<_> = (a..=b.min(n - 1))
                            .filter(|_| r.below(2) == 0)
                            .map(|k| lp_seek(lp.0, k as i64))
                            .collect();
                        let idx: Vec<usize> = ps
                            .iter()
                            .map(|&p| {
                                let mut q = lp_first(lp.0);
                                let mut k = 0;
                                while q != p {
                                    q = lp_next(lp.0, q);
                                    k += 1;
                                }
                                k
                            })
                            .collect();
                        lp.0 = lp_batch_delete(lp.0, &ps);
                        for &k in idx.iter().rev() {
                            model.remove(k);
                        }
                    }
                    _ => {
                        let x = r.next() as i64 >> r.below(60);
                        lp.0 = lp_append_integer(lp.0, x);
                        model.push(x.to_string().into_bytes());
                    }
                }
            }
            lp.check(&model);
        }
        // Seek and find agree with the model.
        // SAFETY: live valid listpack.
        unsafe {
            for (i, want) in model.iter().enumerate() {
                let p = lp_seek(lp.0, i as i64);
                assert!(lp_compare(p, want));
                let f = lp_find(lp.0, lp_first(lp.0), want, 0);
                let first = model.iter().position(|m| m == want).unwrap();
                assert_eq!(f, lp_seek(lp.0, first as i64), "find {want:?}");
            }
        }
    }
}

#[test]
fn find_with_skip_and_integers() {
    let mut lp = Lp::new();
    // SAFETY: live valid listpack.
    unsafe {
        for (k, v) in [("a", "1"), ("b", "22"), ("c", "x")] {
            lp.0 = lp_append(lp.0, k.as_bytes());
            lp.0 = lp_append(lp.0, v.as_bytes());
        }
        let first = lp_first(lp.0);
        assert_eq!(lp_find(lp.0, first, b"b", 1), lp_seek(lp.0, 2));
        assert!(lp_find(lp.0, first, b"22", 1).is_null());
        assert_eq!(lp_find(lp.0, first, b"22", 0), lp_seek(lp.0, 3));
        assert!(lp_find(lp.0, first, b"nope", 0).is_null());
        assert!(lp_find(lp.0, first, b"", 0).is_null());
    }
}

#[test]
fn big_entries_and_backlen_boundaries() {
    // Entry sizes around the backlen thresholds 127/128 and 16383/16384.
    let sizes = [
        60usize, 61, 62, 63, 64, 125, 126, 4090, 4091, 4092, 4093, 4094, 4095, 4096, 16372, 16373,
        16378, 16379, 16380, 16384,
    ];
    let mut lp = Lp::new();
    let mut model = Vec::new();
    for &n in &sizes {
        let v = vec![b'z'; n];
        // SAFETY: live valid listpack.
        unsafe { lp.0 = lp_append(lp.0, &v) };
        model.push(v);
        lp.check(&model);
    }
    // SAFETY: live valid listpack.
    unsafe {
        while !model.is_empty() {
            let p = lp_seek(lp.0, -1);
            lp.0 = lp_delete(lp.0, p, ptr::null_mut());
            model.pop();
            lp.check(&model);
        }
    }
}

#[test]
fn merge_dup_and_estimate() {
    for (na, nb) in [(0usize, 0usize), (3, 0), (0, 3), (2, 5), (5, 2), (4, 4)] {
        let mut a = lp_new(0);
        let mut b = lp_new(0);
        let mut model = Vec::new();
        // SAFETY: live valid listpacks.
        unsafe {
            for i in 0..na {
                a = lp_append_integer(a, i as i64 * 1000);
                model.push((i as i64 * 1000).to_string().into_bytes());
            }
            for i in 0..nb {
                b = lp_append(b, format!("s{i}").as_bytes());
                model.push(format!("s{i}").into_bytes());
            }
            let d = lp_dup(a);
            assert_eq!(lp_as_slice(d), lp_as_slice(a));
            lp_free(d);
            let merged = lp_merge(&mut a, &mut b);
            assert!(!merged.is_null());
            assert!(a.is_null() != b.is_null());
            let l = Lp(merged);
            l.check(&model);
        }
    }
    assert_eq!(lp_estimate_bytes_repeated_integer(5, 10), 6 + 2 * 10 + 1);
    // SAFETY: null checks only.
    unsafe { assert!(lp_merge(&mut ptr::null_mut(), &mut ptr::null_mut()).is_null()) };
}

#[test]
fn numele_unknown_over_65535() {
    let mut lp = Lp::new();
    // SAFETY: live valid listpack.
    unsafe {
        let n = if cfg!(miri) { 300 } else { 70_000 };
        let lim = if cfg!(miri) { 0 } else { 1 };
        let _ = lim;
        for i in 0..n {
            lp.0 = lp_append_integer(lp.0, (i % 100) as i64);
        }
        if !cfg!(miri) {
            assert_eq!(get_num_elements(lp.0), LP_HDR_NUMELE_UNKNOWN);
        }
        assert_eq!(lp_length(lp.0), n);
        let p = lp_seek(lp.0, -3);
        assert_eq!(lp_value(p), Value::Int(((n - 3) % 100) as i64));
        let p = lp_seek(lp.0, 5);
        assert_eq!(lp_value(p), Value::Int(5));
        lp.0 = lp_delete_range(lp.0, 0, (n - 10) as u64);
        assert_eq!(lp_length(lp.0), 10);
        assert!(lp_validate_integrity(lp.0, lp_bytes(lp.0), None));
    }
}

#[test]
fn shrink_and_delete_range_keep_header_consistent() {
    let mut lp = Lp::new();
    let mut model = Vec::new();
    // SAFETY: live valid listpack.
    unsafe {
        for i in 0..50 {
            lp.0 = lp_append_integer(lp.0, i);
            model.push(i.to_string().into_bytes());
        }
        lp.0 = lp_delete_range(lp.0, -10, 100);
        model.truncate(40);
        lp.check(&model);
        lp.0 = lp_delete_range(lp.0, 5, 10);
        model.drain(5..15);
        lp.check(&model);
        lp.0 = lp_delete_range(lp.0, 100, 1);
        lp.check(&model);
        lp.0 = lp_shrink_to_fit(lp.0);
        lp.check(&model);
    }
}

fn validate(bytes: &mut [u8]) -> bool {
    // SAFETY: the slice is readable for its length.
    unsafe { lp_validate_integrity(bytes.as_mut_ptr(), bytes.len(), None) }
}

#[test]
fn validate_rejects_corruption_without_ub() {
    // Build valid listpacks, then flip / truncate / overwrite bytes.
    let rounds = if cfg!(miri) { 30 } else { 4000 };
    let mut r = Rng(0xDEADBEEF12345);
    for _ in 0..rounds {
        let mut lp = Lp::new();
        for _ in 0..r.below(8) {
            let v = gen_value(&mut r);
            // SAFETY: live valid listpack.
            unsafe { lp.0 = lp_append(lp.0, &v) };
        }
        let mut b = lp.bytes().to_vec();
        assert!(validate(&mut b));
        for _ in 0..1 + r.below(3) {
            match r.below(4) {
                0 => {
                    let i = r.below(b.len() as u64) as usize;
                    b[i] = r.next() as u8;
                }
                1 => {
                    let i = r.below(b.len() as u64) as usize;
                    b[i] ^= 1 << r.below(8);
                }
                2 => {
                    // Keep the header consistent with a shorter buffer so entries are parsed.
                    let keep = (LP_HDR_SIZE + 1) + r.below(b.len() as u64) as usize % b.len();
                    let keep = keep.min(b.len());
                    b.truncate(keep);
                    let n = b.len() as u32;
                    b[..4].copy_from_slice(&n.to_le_bytes());
                    *b.last_mut().unwrap() = LP_EOF;
                }
                _ => {
                    let i =
                        LP_HDR_SIZE + r.below(b.len() as u64) as usize % (b.len() - LP_HDR_SIZE);
                    b[i] = [0xF0, 0xF4, 0xE0, 0xFF, 0xF5, 0x80][r.below(6) as usize];
                }
            }
            if b.len() < LP_HDR_SIZE + 1 {
                break;
            }
        }
        let _ = validate(&mut b); // must neither panic nor read out of range
    }
    // Total garbage of every small length.
    for len in 0..64usize {
        for _ in 0..if cfg!(miri) { 3 } else { 50 } {
            let mut g: Vec<u8> = (0..len).map(|_| r.next() as u8).collect();
            if len >= 7 {
                g[..4].copy_from_slice(&(len as u32).to_le_bytes());
                g[len - 1] = LP_EOF;
            }
            let _ = validate(&mut g);
        }
    }
    // Specific traps: a 32-bit string length far beyond the buffer; a backlen chain.
    let mut t = vec![
        14, 0, 0, 0, 1, 0, 0xF0, 0xFF, 0xFF, 0xFF, 0xFF, 0x05, 0xFF, 0xFF,
    ];
    let tl = t.len() as u32;
    t[..4].copy_from_slice(&tl.to_le_bytes());
    assert!(!validate(&mut t));
    let mut t = vec![10, 0, 0, 0, 1, 0, 0xFF, 0xFF, 0xFF, 0xFF];
    assert!(!validate(&mut t));
}

#[test]
fn random_functions_smoke() {
    let mut lp = Lp::new();
    // SAFETY: live valid listpack of 4 key/value pairs.
    unsafe {
        for i in 0..4 {
            lp.0 = lp_append(lp.0, format!("k{i}").as_bytes());
            lp.0 = lp_append_integer(lp.0, i);
        }
        let mut seq = 0u32;
        let mut rng = || {
            seq = seq.wrapping_mul(1103515245).wrapping_add(12345) & 0x7fff_ffff;
            seq
        };
        let mut k = ListpackEntry::default();
        let mut v = ListpackEntry::default();
        lp_random_pair(lp.0, 4, &mut k, Some(&mut v), &mut rng);
        assert!(!k.sval.is_null() && v.sval.is_null());
        let mut es = vec![ListpackEntry::default(); 6];
        lp_random_entries(lp.0, 6, &mut es, &mut rng);
        let mut ks = vec![ListpackEntry::default(); 5];
        let mut vs = vec![ListpackEntry::default(); 5];
        lp_random_pairs(lp.0, 5, &mut ks, Some(&mut vs), &mut rng);
        let n = lp_random_pairs_unique(lp.0, 10, &mut ks, Some(&mut vs), &mut rng);
        assert_eq!(n, 4);
        let mut seen: Vec<i64> = vs[..4].iter().map(|e| e.lval).collect();
        seen.sort();
        assert_eq!(seen, vec![0, 1, 2, 3]);
        assert!(lp_repr(lp.0).contains("{end}"));
    }
}

#[test]
fn safe_to_add() {
    let lp = Lp::new();
    // SAFETY: live listpack.
    unsafe {
        assert!(lp_safe_to_add(lp.0, 100));
        assert!(!lp_safe_to_add(lp.0, 1 << 30));
        assert!(lp_safe_to_add(ptr::null_mut(), 1 << 30));
    }
}

// ---- allocation: lp_new(capacity), size classes, Miri-visible layouts ----

#[test]
fn lp_new_with_capacity_append_shrink_free() {
    // Miri checks that every dealloc/realloc layout matches the allocation. With the system
    // allocator the capacity is ignored; with jemalloc/mimalloc it is a size-class pre-alloc.
    let mut lp = Lp(lp_new(100));
    let mut model = Vec::new();
    // SAFETY: lp is a live valid listpack; every returned pointer replaces it.
    unsafe {
        assert_eq!(lp_bytes(lp.0), 7);
        #[cfg(not(any(feature = "jemalloc", feature = "mimalloc")))]
        assert_eq!(lp_alloc_bytes(lp.0), 7);
        #[cfg(any(feature = "jemalloc", feature = "mimalloc"))]
        assert!(lp_alloc_bytes(lp.0) >= 100);
        for i in 0..40u32 {
            let v = format!("value-{i}-{}", "x".repeat((i % 7) as usize));
            lp.0 = lp_append(lp.0, v.as_bytes());
            model.push(v.into_bytes());
            lp.check(&model);
        }
        // Shrink: delete the head half, then shrink to fit and keep working.
        lp.0 = lp_delete_range(lp.0, 0, 20);
        model.drain(..20);
        lp.check(&model);
        lp.0 = lp_shrink_to_fit(lp.0);
        lp.check(&model);
        lp.0 = lp_prepend(lp.0, b"head");
        model.insert(0, b"head".to_vec());
        lp.check(&model);
    }
    // Drop frees through lp_free (layout must equal the allocation's).
}

#[test]
fn lp_new_capacity_zero_one_and_seven_free_cleanly() {
    for cap in [0usize, 1, 7, 8, 9, 64, 4096] {
        let lp = Lp(lp_new(cap));
        lp.check(&[]);
    }
}

#[cfg(all(any(feature = "jemalloc", feature = "mimalloc"), not(miri)))]
#[test]
fn growth_inside_a_size_class_does_not_move_and_frees_cleanly() {
    // lpNew(200) holds a whole size class; appends that fit in it must not realloc (the
    // pointer stays), they write inside the Layout requested (the full class), and the final
    // free passes the matching layout. Accounting stays at one class.
    const SLOT: usize = 11;
    alloc_acct::set_thread_slot(SLOT);
    let before = alloc_acct::slot_bytes(SLOT);
    let mut lp = Lp(lp_new(200));
    // SAFETY: lp is live and valid.
    unsafe {
        let class = lp_alloc_bytes(lp.0);
        assert!(class >= 200);
        assert_eq!(alloc_acct::slot_bytes(SLOT) - before, class as isize);
        let first = lp.0;
        // No heap use in the loop: it would be charged to the accounting slot under test.
        let mut n = 0usize;
        while lp_bytes(lp.0) + 12 <= class {
            lp.0 = lp_append(lp.0, b"item-0123");
            n += 1;
            assert_eq!(
                lp.0, first,
                "append inside the class must not move the block"
            );
            assert_eq!(lp_alloc_bytes(lp.0), class);
            assert_eq!(alloc_acct::slot_bytes(SLOT) - before, class as isize);
        }
        assert_eq!(lp_length(lp.0), n);
        assert!(n > 5);
        // Push it past the class: now it reallocs into a bigger class.
        for _ in 0..40 {
            lp.0 = lp_append(lp.0, b"overflow-the-class-now");
        }
        assert!(lp_alloc_bytes(lp.0) > class);
        assert_eq!(
            alloc_acct::slot_bytes(SLOT) - before,
            lp_alloc_bytes(lp.0) as isize
        );
    }
    drop(lp);
    assert_eq!(alloc_acct::slot_bytes(SLOT), before);
}

/// Prints the allocator accounting after every step of a fixed script. Run before and after the
/// size-class change and diff the output: the accounted numbers must not change.
#[cfg(all(any(feature = "jemalloc", feature = "mimalloc"), not(miri)))]
#[test]
fn accounting_digest_is_the_block_size_class() {
    const SLOT: usize = 10;
    alloc_acct::set_thread_slot(SLOT);
    // Reserved up front so recording a step allocates nothing in the measured slot.
    let mut rows: Vec<(&'static str, usize, i64, isize, usize, usize)> = Vec::with_capacity(512);
    let caps = [0usize, 100, 1000];
    let base = alloc_acct::slot_bytes(SLOT);
    let mut note = |what: &'static str, cap: usize, i: i64, lp: *mut u8, other: usize| {
        // SAFETY: lp is live.
        let (a, b) = unsafe { (lp_alloc_bytes(lp), lp_bytes(lp)) };
        let acct = alloc_acct::slot_bytes(SLOT) - base;
        // Accounting is exactly the block's usable size.
        assert_eq!(acct, (a + other) as isize, "{what} {i}");
        rows.push((what, cap, i, acct, a, b));
    };
    // SAFETY: lp is live and valid; each result replaces the pointer.
    unsafe {
        for cap in caps {
            let mut lp = lp_new(cap);
            note("new", cap, 0, lp, 0);
            for i in 0..300i64 {
                lp = if i % 3 == 0 {
                    lp_append_integer(lp, i * 1_000_003)
                } else {
                    lp_append(lp, b"some string value 0123456789")
                };
                if i % 25 == 0 {
                    note("append", cap, i, lp, 0);
                }
            }
            note("full", cap, 0, lp, 0);
            lp = lp_delete_range(lp, 10, 150);
            note("delete_range", cap, 0, lp, 0);
            lp = lp_shrink_to_fit(lp);
            note("shrink", cap, 0, lp, 0);
            let d = lp_dup(lp);
            note("dup", cap, 0, d, lp_alloc_bytes(lp));
            lp_free(d);
            lp_free(lp);
        }
        // merge (separate: both inputs are consumed)
        let mut a = lp_new(0);
        for i in 0..50 {
            a = lp_append_integer(a, i);
        }
        let mut b = lp_new(0);
        b = lp_append(b, b"tail");
        let merged = lp_merge(&mut a, &mut b);
        // a and b are consumed: only `merged` is live.
        note("merge", 0, 0, merged, 0);
        lp_free(merged);
    }
    assert_eq!(alloc_acct::slot_bytes(SLOT), base);
    println!("--- accounting digest ---");
    for r in &rows {
        println!(
            "{} cap={} i={} acct={} alloc={} bytes={}",
            r.0, r.1, r.2, r.3, r.4, r.5
        );
    }
    println!("--- end ---");
}

// ---- aliasing: input bytes must not point into the listpack ----

#[cfg(debug_assertions)]
#[test]
#[should_panic(expected = "aliases the listpack")]
fn append_rejects_bytes_that_point_into_the_listpack() {
    let mut lp = Lp::new();
    // SAFETY: lp is live and valid. The slice handed to lp_append deliberately aliases the
    // block (the misuse the contract forbids); the debug check fires before any byte moves.
    unsafe {
        lp.0 = lp_append(lp.0, b"some entry long enough to matter");
        let first = lp_first(lp.0);
        let Value::Str(s) = lp_value(first) else {
            panic!("string entry expected");
        };
        lp.0 = lp_append(lp.0, s);
    }
}

#[cfg(debug_assertions)]
#[test]
#[should_panic(expected = "aliases the listpack")]
fn replace_rejects_bytes_that_point_into_the_listpack() {
    let mut lp = Lp::new();
    // SAFETY: as above.
    unsafe {
        lp.0 = lp_append(lp.0, b"first entry that is long enough");
        lp.0 = lp_append(lp.0, b"second entry that is long enough");
        let mut p = lp_first(lp.0);
        let Value::Str(s) = lp_value(lp_next(lp.0, p)) else {
            panic!("string entry expected");
        };
        lp.0 = lp_replace(lp.0, &mut p, s);
    }
}

#[test]
fn copying_the_bytes_out_first_is_fine() {
    let mut lp = Lp::new();
    // SAFETY: lp is live and valid.
    unsafe {
        lp.0 = lp_append(lp.0, b"some entry long enough to matter");
        let Value::Str(s) = lp_value(lp_first(lp.0)) else {
            panic!("string entry expected");
        };
        let copy = s.to_vec();
        lp.0 = lp_append(lp.0, &copy);
    }
    assert_eq!(lp.items()[0], lp.items()[1]);
}

// ---- coverage gaps: merge at the count sentinel, the 2^32 limit, a rejecting callback ----

#[test]
#[cfg_attr(
    miri,
    ignore = "70k-entry lists are too slow under Miri; the oracle tests cover them"
)]
fn merge_with_large_second_list_and_at_the_count_sentinel() {
    for (n1, n2) in [
        (3usize, 70_000usize),
        (70_000, 3),
        (65_534, 1),
        (65_535, 1),
        (40_000, 30_000),
    ] {
        let (mut a, mut b) = (Lp::new(), Lp::new());
        // SAFETY: a and b are live valid listpacks; merge consumes both.
        unsafe {
            for i in 0..n1 {
                a.0 = lp_append_integer(a.0, (i % 300) as i64);
            }
            for i in 0..n2 {
                b.0 = lp_append(b.0, format!("v{}", i % 500).as_bytes());
            }
            let (ba, bb) = (lp_bytes(a.0), lp_bytes(b.0));
            let merged = lp_merge(&mut a.0, &mut b.0);
            assert!(!merged.is_null());
            // The larger list is the target and survives in its own pointer; the other is
            // consumed (null).
            assert_eq!(a.0.is_null(), ba < bb, "{n1}+{n2}");
            assert_eq!(b.0.is_null(), ba >= bb, "{n1}+{n2}");
            assert_eq!(lp_length(merged), n1 + n2);
            assert_eq!(get_num_elements(merged) as usize, (n1 + n2).min(65_535));
            assert!(lp_validate_integrity(merged, lp_bytes(merged), None));
            // Free the survivor through its handle (the consumed one is null; Drop ignores it).
            if a.0.is_null() {
                b.0 = ptr::null_mut();
            } else {
                a.0 = ptr::null_mut();
            }
            lp_free(merged);
        }
    }
}

#[test]
fn insert_past_the_four_gib_limit_returns_null_and_changes_nothing() {
    // A real 4 GiB listpack is too big for CI, so the header is made to claim a size just
    // under the limit. lp_insert decides before touching any byte past the real block (and
    // before the realloc), so no memory beyond the small real block is read or written.
    let mut lp = Lp::new();
    // SAFETY: lp is a live valid listpack; the header is restored before anything else uses it.
    unsafe {
        lp.0 = lp_append(lp.0, b"abc");
        lp.0 = lp_append(lp.0, b"defghij");
        let snapshot = lp.bytes().to_vec();
        let real_total = lp_bytes(lp.0) as u32;
        let first = lp_first(lp.0);
        let second = lp_next(lp.0, first);
        // Puts the real size back even if an assertion below panics (Drop frees by header).
        struct Restore(*mut u8, u32);
        impl Drop for Restore {
            fn drop(&mut self) {
                // SAFETY: the header is inside the live block.
                unsafe { set_total_bytes(self.0, self.1) }
            }
        }
        let restore = Restore(lp.0, real_total);
        set_total_bytes(lp.0, u32::MAX - 1);

        // Before: a 10-byte string adds 11 bytes.
        let r = lp_insert_string(lp.0, b"0123456789", first, Where::Before, ptr::null_mut());
        assert!(r.is_null(), "string insert past 2^32-1 must fail");
        // An integer adds 2 bytes: still over.
        let r = lp_insert_integer(lp.0, 5, first, Where::Before, ptr::null_mut());
        assert!(r.is_null(), "integer insert past 2^32-1 must fail");
        // Replace "defghij" (8 bytes with backlen) by a long string: growth of 14 bytes.
        let mut p = second;
        let r = lp_replace(lp.0, &mut p, b"much longer than the one it replaces");
        assert!(r.is_null(), "replace growing past 2^32-1 must fail");

        drop(restore);
        assert_eq!(
            lp.bytes(),
            &snapshot[..],
            "a failed insert leaves the block untouched"
        );
        assert!(lp_validate_integrity(lp.0, lp.bytes().len(), None));
        // And the listpack still works.
        lp.0 = lp_append(lp.0, b"klm");
        assert_eq!(lp_length(lp.0), 3);
    }
}

#[test]
fn rejecting_validation_callback_fails_validation() {
    let mut lp = Lp::new();
    // SAFETY: lp is live and valid.
    unsafe {
        for i in 0..6 {
            lp.0 = lp_append(lp.0, format!("entry-{i}").as_bytes());
        }
        let size = lp_bytes(lp.0);
        for k in 0..8u32 {
            let mut seen = 0u32;
            let mut cb = |_p: *mut u8, _h: u32| {
                let reject = seen == k;
                seen += 1;
                !reject
            };
            let ok = lp_validate_integrity(lp.0, size, Some(&mut cb));
            assert_eq!(ok, k >= 6, "reject at {k}");
            // Stops calling at the rejecting entry.
            assert_eq!(seen, (k + 1).min(6), "reject at {k}");
        }
    }
}

#[test]
fn lp_from_bytes_makes_an_independent_listpack_from_validated_bytes() {
    // SAFETY: lp_* on blocks made by this module.
    unsafe {
        let mut lp = lp_new(0);
        for s in [&b"alpha"[..], b"42", b"gamma"] {
            lp = lp_append(lp, s);
        }
        let bytes = lp_as_slice(lp).to_vec();
        let copy = lp_from_bytes(&bytes);
        assert!(lp_validate_integrity(copy, bytes.len(), None));
        assert_eq!(lp_as_slice(copy), &bytes[..]);
        lp_free(lp);
        // The copy outlives the original and grows by exact realloc like any listpack.
        let copy = lp_append(copy, b"delta");
        assert_eq!(lp_length(copy), 4);
        lp_free(copy);
    }
}
