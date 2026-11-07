//! C-oracle parity for the zsl + fpconv ports (ADR-0012 App. A, M5).
//!
//! The C side is Valkey 9.1.2's own `t_zset.c` (included verbatim by
//! `oracle/zsl_oracle.c`), `util.c`, `fpconv_dtoa.c`, `valkey_strtod.c`, `ffc.h`,
//! `mt19937-64.c` and `sds.c`, driven through the `zsl_oracle_*` wrappers. Both sides
//! run the same op sequence with the same RNG seed, and must agree after every op.
//!
//! Knobs (laptop defaults; full scale is PC-pending — see step1/report.md):
//! * `ZSL_ORACLE_SEEDS` (default 4), `ZSL_ORACLE_OPS` (default 2000)
//! * `ZSL_FPCONV_N` (default 20000), `ZSL_PARSE_N` (default 20000)
//! * `ZSL_GEN_CORPORA=/path` with `-- --ignored` writes the persisted corpora.
#![cfg(all(not(windows), not(miri)))]

extern crate encodings_oracle;

// Size-class allocators (jemalloc/mimalloc features): the zsl queries the block's size
// class, so AccountedAllocator must be this binary's global allocator.
#[cfg(all(any(feature = "jemalloc", feature = "mimalloc"), not(miri)))]
alloc_acct::install_global_allocator!();

use encodings::fpconv as rf;
use encodings::skiplist as rz;
use std::collections::BTreeMap;
use std::ffi::c_void;
use std::os::raw::{c_char, c_double, c_int, c_long, c_uint, c_ulong};

unsafe extern "C" {
    fn zsl_oracle_init();
    fn zsl_oracle_seed(seed: c_ulonglong);
    fn zsl_oracle_mt_next() -> c_ulonglong;
    fn zsl_oracle_create() -> *mut c_void;
    fn zsl_oracle_free(zsl: *mut c_void);
    fn zsl_oracle_len(zsl: *mut c_void) -> c_ulong;
    fn zsl_oracle_height(zsl: *mut c_void) -> c_int;
    fn zsl_oracle_tail(zsl: *mut c_void) -> *mut c_void;
    fn zsl_oracle_first(zsl: *mut c_void) -> *mut c_void;
    fn zsl_oracle_alloc_size() -> usize;
    fn zsl_oracle_node_alloc_size(level: c_int) -> usize;
    fn zsl_oracle_insert(
        zsl: *mut c_void,
        score: c_double,
        ele: *const c_char,
        len: usize,
    ) -> *mut c_void;
    fn zsl_oracle_delete(zsl: *mut c_void, node: *mut c_void);
    fn zsl_oracle_update_score(
        zsl: *mut c_void,
        node: *mut c_void,
        newscore: c_double,
    ) -> *mut c_void;
    fn zsl_oracle_delete_range_by_score(
        zsl: *mut c_void,
        range: *const CScoreRange,
        ht: *mut c_void,
    ) -> c_ulong;
    fn zsl_oracle_delete_range_by_lex(
        zsl: *mut c_void,
        range: *const CLexRange,
        ht: *mut c_void,
    ) -> c_ulong;
    fn zsl_oracle_delete_range_by_rank(
        zsl: *mut c_void,
        start: c_uint,
        end: c_uint,
        ht: *mut c_void,
    ) -> c_ulong;
    fn zsl_oracle_delete_range_by_rank_wide(
        zsl: *mut c_void,
        start: c_ulonglong,
        end: c_ulonglong,
        ht: *mut c_void,
    ) -> c_ulong;
    fn zsl_oracle_rank(zsl: *mut c_void, node: *mut c_void) -> c_ulong;
    fn zsl_oracle_by_rank(zsl: *mut c_void, rank: c_ulong) -> *mut c_void;
    fn zsl_oracle_element(node: *mut c_void, len: *mut usize) -> *const c_char;
    fn zsl_oracle_score(node: *mut c_void) -> c_double;
    fn zsl_oracle_next(node: *mut c_void) -> *mut c_void;
    fn zsl_oracle_prev(node: *mut c_void) -> *mut c_void;
    fn zsl_oracle_span_at(node: *mut c_void, level: c_int) -> c_ulong;
    fn zsl_oracle_node_height(node: *mut c_void) -> c_ulong;
    fn zsl_oracle_is_in_range(zsl: *mut c_void, range: *const CScoreRange) -> c_int;
    fn zsl_oracle_is_in_lex_range(zsl: *mut c_void, range: *const CLexRange) -> c_int;
    fn zsl_oracle_nth_in_range(
        zsl: *mut c_void,
        range: *const CScoreRange,
        n: c_long,
        rank: *mut c_long,
    ) -> *mut c_void;
    fn zsl_oracle_nth_in_lex_range(
        zsl: *mut c_void,
        range: *const CLexRange,
        n: c_long,
    ) -> *mut c_void;
    fn zsl_oracle_parse_range(
        min: *const c_char,
        minlen: usize,
        min_is_int: c_int,
        min_int: c_long,
        max: *const c_char,
        maxlen: usize,
        max_is_int: c_int,
        max_int: c_long,
        spec: *mut CScoreRange,
    ) -> c_int;
    fn zsl_oracle_parse_lex_range(
        min: *const c_char,
        minlen: usize,
        max: *const c_char,
        maxlen: usize,
        spec: *mut CLexRange,
    ) -> c_int;
    fn zsl_oracle_free_lex_range(spec: *mut CLexRange);
    fn zsl_oracle_parse_lex_item(
        item: *const c_char,
        len: usize,
        dest: *mut *mut c_char,
        ex: *mut c_int,
    ) -> c_int;
    fn zsl_oracle_fpconv_dtoa(v: c_double, dest: *mut c_char) -> c_int;
    fn zsl_oracle_d2string(v: c_double, dest: *mut c_char, len: usize) -> c_int;
    fn zsl_oracle_double2ll(v: c_double, out: *mut c_longlong) -> c_int;
    fn zsl_oracle_string2d(s: *const c_char, len: usize, out: *mut c_double) -> c_int;
    fn zsl_oracle_usable_size(ptr: *mut c_void) -> usize;
    fn zsl_oracle_sdslen(s: *const c_char) -> usize;
    fn zsl_oracle_minstring() -> *const c_char;
    fn zsl_oracle_maxstring() -> *const c_char;
    fn zsl_oracle_sscanf_lg(s: *const c_char, len: usize, out: *mut c_double) -> c_int;
    fn zsl_oracle_ht_create() -> *mut c_void;
    fn zsl_oracle_ht_release(ht: *mut c_void);
    fn zsl_oracle_ht_add(ht: *mut c_void, node: *mut c_void) -> c_int;
    fn zsl_oracle_ht_find(ht: *mut c_void, k: *const c_char, len: usize) -> *mut c_void;
    fn zsl_oracle_ht_pop(ht: *mut c_void, k: *const c_char, len: usize) -> c_int;
    fn zsl_oracle_ht_set_seed(seed: *const u8);
    fn valkey_strtod_n(s: *const c_char, len: usize, eptr: *mut *mut c_char) -> c_double;
    fn sdsfree(s: *mut c_char);
    fn sdsnewlen(init: *const c_void, len: usize) -> *mut c_char;
}

// glibc-only: report the runtime libc version alongside the class-D probe.
#[cfg(target_env = "gnu")]
unsafe extern "C" {
    fn gnu_get_libc_version() -> *const c_char;
}

#[allow(non_camel_case_types)]
type c_ulonglong = u64;
#[allow(non_camel_case_types)]
type c_longlong = i64;

#[repr(C)]
#[derive(Clone, Copy)]
struct CScoreRange {
    min: c_double,
    max: c_double,
    minex: c_int,
    maxex: c_int,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct CLexRange {
    min: *mut c_char,
    max: *mut c_char,
    minex: c_int,
    maxex: c_int,
}

// Deterministic SplitMix64 for op generation.
struct SplitMix(u64);
impl SplitMix {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn mint(z: &mut rz::Zsl) -> rz::ZslMut<'_> {
    // SAFETY: test-only single-threaded use.
    unsafe { rz::ZslMut::mint(z) }
}

// The C oracle keeps process-global MT state: tests that drive it hold C_LOCK,
// and the shared sentinels are built once.
static C_INIT: std::sync::Once = std::sync::Once::new();
static C_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn c_init() {
    C_INIT.call_once(|| unsafe { zsl_oracle_init() });
}

fn c_lock() -> std::sync::MutexGuard<'static, ()> {
    c_init();
    // A failed C-driving test must not poison the rest (every test reseeds).
    C_LOCK.lock().unwrap_or_else(|e| e.into_inner())
}

fn c_bytes(ptr: *const c_char, len: usize) -> Vec<u8> {
    // SAFETY: C oracle hands live bytes of the given length.
    unsafe { std::slice::from_raw_parts(ptr as *const u8, len).to_vec() }
}

// Full C chain as (score bits, member).
fn c_chain(zsl: *mut c_void) -> Vec<(u64, Vec<u8>)> {
    let mut out = Vec::new();
    unsafe {
        let mut x = zsl_oracle_first(zsl);
        let mut guard = 0;
        while !x.is_null() {
            guard += 1;
            assert!(guard < 10_000_000, "C chain does not terminate");
            let mut len = 0usize;
            let e = zsl_oracle_element(x, &mut len);
            out.push((zsl_oracle_score(x).to_bits(), c_bytes(e, len)));
            x = zsl_oracle_next(x);
        }
    }
    out
}

fn rust_chain(z: &rz::Zsl) -> Vec<(u64, Vec<u8>)> {
    let mut out = Vec::new();
    let mut x = z.first();
    while let Some(n) = x {
        let r = z.node_ref(n);
        out.push((r.score.to_bits(), r.member.to_vec()));
        x = r.next;
    }
    out
}

#[test]
fn mt_parity() {
    // The MT19937-64 port draws the identical u64 stream for the same seed.
    let _guard = c_lock();
    unsafe {
        zsl_oracle_seed(0x1234_5678_9ABC_DEF0);
    }
    let expect = rz::mt_stream(0x1234_5678_9ABC_DEF0, 1000);
    for (i, &w) in expect.iter().enumerate() {
        let c = unsafe { zsl_oracle_mt_next() };
        assert_eq!(w, c, "MT draw {i}");
    }
}

// ---------------------------------------------------------------------------------------
// fpconv parity
// ---------------------------------------------------------------------------------------

fn c_dtoa(v: f64) -> Vec<u8> {
    let mut buf = [0 as c_char; 32];
    let n = unsafe { zsl_oracle_fpconv_dtoa(v, buf.as_mut_ptr()) };
    assert!((0..32).contains(&n));
    buf[..n as usize].iter().map(|&b| b as u8).collect()
}

fn c_d2string(v: f64) -> Vec<u8> {
    let mut buf = [0 as c_char; 128];
    let n = unsafe { zsl_oracle_d2string(v, buf.as_mut_ptr(), 128) };
    assert!((0..128).contains(&n));
    buf[..n as usize].iter().map(|&b| b as u8).collect()
}

#[test]
fn fpconv_parity() {
    // RED fpconv_eq_c_1e7 (reduced on the laptop; the 10^7 run is PC-pending).
    let n = env_usize("ZSL_FPCONV_N", 20_000);
    let mut rng = SplitMix(0xC0FF_EE11_2233_4455);
    let edge: Vec<u64> = vec![
        0x0000_0000_0000_0000,
        0x8000_0000_0000_0000,
        0x3FF0_0000_0000_0000,
        0xBFF0_0000_0000_0000,
        0x0000_0000_0000_0001,
        0x000F_FFFF_FFFF_FFFF,
        0x0010_0000_0000_0000,
        0x7FEF_FFFF_FFFF_FFFF,
        0xFFEFFFFFFFFFFFFF,
        0x7FF0_0000_0000_0000,
        0xFFF0_0000_0000_0000,
        0x7FF8_0000_0000_0000,
        0x3FF0_0000_0000_0001,
        0x432F_FFFF_FFFF_FFFF,
        0x4330_0000_0000_0000,
        0x3C00_0000_0000_0000,
    ];
    let rand_bits: Vec<u64> = (0..n).map(|_| rng.next()).collect();
    for &bits in edge.iter().chain(rand_bits.iter()) {
        let v = f64::from_bits(bits);
        if v.is_nan() {
            continue;
        }
        assert_eq!(
            rf::fpconv_dtoa_string(v).as_bytes(),
            c_dtoa(v),
            "dtoa bits={bits:#x}"
        );
        assert_eq!(
            rf::d2string(v).as_bytes(),
            c_d2string(v),
            "d2string bits={bits:#x}"
        );
        let mut ll = 0 as c_longlong;
        let c = unsafe { zsl_oracle_double2ll(v, &mut ll) };
        assert_eq!(
            (rf::double2ll(v).is_some(), c),
            (c != 0, c),
            "double2ll flag {v}"
        );
        if let Some(r) = rf::double2ll(v) {
            assert_eq!(r as c_longlong, ll, "double2ll value {v}");
        }
    }
    // Powers of 2 and 10, 2^53±1, ±LLONG_MAX/2, subnormals.
    for e in -1074..1024 {
        let v = f64::from_bits((((e + 1075) as u64) << 52).min(0x7FEF_FFFF_FFFF_FFFF));
        if v.is_nan() || v.is_infinite() {
            continue;
        }
        assert_eq!(
            rf::fpconv_dtoa_string(v).as_bytes(),
            c_dtoa(v),
            "pow2 exp={e}"
        );
    }
    for e in -323..309 {
        let v = 10f64.powi(e);
        assert_eq!(rf::fpconv_dtoa_string(v).as_bytes(), c_dtoa(v), "pow10 {e}");
        assert_eq!(
            rf::d2string(v).as_bytes(),
            c_d2string(v),
            "d2string pow10 {e}"
        );
    }
    for v in [
        9_007_199_254_740_991.0,
        9_007_199_254_740_992.0,
        9_007_199_254_740_993.0,
        4_611_686_018_427_387_904.0,
        -4_611_686_018_427_387_904.0,
    ] {
        assert_eq!(rf::d2string(v).as_bytes(), c_d2string(v), "d2string {v}");
    }
}

// The float token alphabet for the parse fuzz (mirrors ffc's accepted bytes).
const PARSE_ALPHABET: &[u8] = b"0123456789.eE+- infINTFANnanxy()X_pP_\t";

fn rand_input(rng: &mut SplitMix) -> Vec<u8> {
    let len = rng.below(13) as usize;
    (0..len)
        .map(|_| PARSE_ALPHABET[rng.below(PARSE_ALPHABET.len() as u64) as usize])
        .collect()
}

fn c_strtod(s: &[u8]) -> (u64, usize) {
    // (value bits, consumed). errno/NaN rules are pinned end to end by string2d
    // below, which folds them in on both sides exactly like the callers do.
    let mut eptr = std::ptr::null_mut();
    let v = unsafe { valkey_strtod_n(s.as_ptr() as *const c_char, s.len(), &mut eptr) };
    let consumed = unsafe { eptr.offset_from(s.as_ptr() as *const c_char) as usize };
    (v.to_bits(), consumed)
}

#[test]
fn parse_parity() {
    // libc policy probe for class D (dangling exponent). libc versions disagree
    // about whether the mantissa prefix converts, so pin the policy once up front.
    let probes: [&[u8]; 4] = [b"1e", b"0x1p", b"1e+", b"0x1.8p-"];
    let mut probe_accepts = 0;
    for p in probes {
        let mut out = 0.0;
        let c = unsafe { zsl_oracle_sscanf_lg(p.as_ptr() as *const c_char, p.len(), &mut out) };
        if c == 1 {
            probe_accepts += 1;
        }
    }
    let reject_policy = match probe_accepts {
        0 => true,
        n if n == probes.len() => false,
        _ => panic!(
            "unknown libc dangling-exponent policy ({probe_accepts}/{} probes accepted)",
            probes.len()
        ),
    };
    eprintln!(
        "libc dangling-exponent policy: {}",
        if reject_policy { "Reject" } else { "Accept" }
    );
    #[cfg(target_env = "gnu")]
    {
        let v = unsafe { std::ffi::CStr::from_ptr(gnu_get_libc_version()) };
        eprintln!("libc version: glibc {}", v.to_string_lossy());
    }

    // The prefix before the exponent marker, for the Accept-policy comparison.
    // Class D guarantees a valid mantissa precedes the marker.
    fn dangling_prefix(s: &[u8]) -> &[u8] {
        let mut i = 0;
        while i < s.len() && matches!(s[i], b' ' | b'\t' | b'\n' | 0x0b | b'\x0c' | b'\r') {
            i += 1;
        }
        if i < s.len() && (s[i] == b'+' || s[i] == b'-') {
            i += 1;
        }
        let hex = i + 1 < s.len() && s[i] == b'0' && (s[i + 1] == b'x' || s[i + 1] == b'X');
        let mut j = i;
        if hex {
            j += 2;
            while j < s.len() && !matches!(s[j], b'p' | b'P') {
                j += 1;
            }
        } else {
            while j < s.len() && !matches!(s[j], b'e' | b'E') {
                j += 1;
            }
        }
        &s[..j]
    }

    fn check_sscanf(f: &[u8], reject_policy: bool, class_d_hits: &mut usize) {
        let mut s = f.to_vec();
        if s.len() > 60 {
            s.truncate(60);
        }
        let verdict = rf::sscanf_lg_verdict(&s);
        let mut out = 0.0;
        let c = unsafe { zsl_oracle_sscanf_lg(s.as_ptr() as *const c_char, s.len(), &mut out) };
        match verdict {
            rf::SscanfVerdict::DanglingExponent => {
                *class_d_hits += 1;
                if reject_policy {
                    // Reject policy: the pinned reading is exact.
                    assert_ne!(c, 1, "sscanf rejects dangling-exponent {s:?}");
                } else if c == 1 {
                    // Accept policy: a libc that converts must yield the value of
                    // the mantissa prefix before the e/p.
                    let prefix = dangling_prefix(&s);
                    let pv = rf::sscanf_lg(prefix).expect("class-D prefix converts");
                    assert_eq!(
                        out.to_bits(),
                        pv.to_bits(),
                        "sscanf dangling-exponent prefix {s:?} (prefix {prefix:?})"
                    );
                }
            }
            // sscanf returns EOF (-1) or 0 when nothing converts; both reject.
            rf::SscanfVerdict::NoConversion => assert_ne!(c, 1, "sscanf rejects {s:?}"),
            rf::SscanfVerdict::Value(v) => {
                assert_eq!(c, 1, "sscanf accepts {s:?}");
                if v.is_nan() {
                    assert!(out.is_nan(), "sscanf nan {s:?}");
                } else {
                    assert_eq!(v.to_bits(), out.to_bits(), "sscanf {s:?}");
                }
            }
        }
    }
    let mut class_d_hits = 0usize;
    let n = env_usize("ZSL_PARSE_N", 20_000);
    let mut rng = SplitMix(0x9E37_79B9_7F4A_7C15);
    for _ in 0..n {
        let s = rand_input(&mut rng);
        // strtod_span vs valkey_strtod_n (value bits + end pointer).
        let (rv, rc, _) = rf::strtod_span(&s);
        let (cv, cc) = c_strtod(&s);
        assert_eq!((rv.to_bits(), rc), (cv, cc), "strtod {s:?}");
        // string2d end to end (verdict + accepted value; C also writes the partial
        // value into *out on failure, which is not comparable).
        let r = rf::string2d(&s);
        let mut out = 0.0;
        let c = unsafe { zsl_oracle_string2d(s.as_ptr() as *const c_char, s.len(), &mut out) };
        match (r, c != 0) {
            (None, false) => {}
            (Some(v), true) => assert_eq!(v.to_bits(), out.to_bits(), "string2d {s:?}"),
            _ => panic!("string2d verdict {s:?}: rust={r:?} c={c}"),
        }
    }
    // sscanf %lg acceptance vs libc (through the shim wrapper). The random
    // alphabet (PARSE_ALPHABET) almost never synthesizes a hex float with a
    // binary exponent, so the H1 subnormal / wide-mantissa forms are driven
    // deterministically here; every form is also in sscanf_forms.txt.
    // Linux-only ground truth: glibc sscanf. See the sscanf_lg docs for the pin.
    for f in [
        &b"0x1p-1074"[..],
        b"0x1p-1073",
        b"0x1.8p-1073",
        b"0x1.fffffffffffffp-1023",
        b"0x0.8p-1073",
        b"-0x1p-1074",
        b"0x123456789abcdef0p0",
        b"0x10000000000000000p0",
        b"0x1.0000000000000002p0",
        b"0xFFFFFFFFFFFFFFFFFp0",
        // M2: single-rounding repros (the old code double-rounded / cut off).
        b"0xd.9214a4p-1078",
        b"0xc50666f113895db09d.7fec0424cec9p-1096",
        b"0x6.p-1077",
        b"0x1p",
        b"0x1p-",
        b"0x.8p",
        b"1e",
        b"1e+",
        b"1E",
        b"6ef",
    ] {
        check_sscanf(f, reject_policy, &mut class_d_hits);
    }
    // M2: long random-hex fuzz — mantissas up to 40 digits with exponents
    // spanning the subnormal boundary, where double rounding bites.
    let mut hrng = SplitMix(0x1E5E_ED01);
    for _ in 0..env_usize("ZSL_HEX_N", 20_000) {
        let ilen = 1 + hrng.below(24) as usize;
        let flen = hrng.below(24) as usize;
        let mut s = b"0x".to_vec();
        for _ in 0..ilen {
            s.push(b"0123456789abcdef"[hrng.below(16) as usize]);
        }
        if flen > 0 {
            s.push(b'.');
            for _ in 0..flen {
                s.push(b"0123456789abcdef"[hrng.below(16) as usize]);
            }
        }
        s.push(b'p');
        if hrng.below(2) == 0 {
            s.push(b'-');
        }
        for b in hrng.below(1100).to_string().bytes() {
            s.push(b);
        }
        if s.len() > 60 {
            s.truncate(60);
        }
        check_sscanf(&s, reject_policy, &mut class_d_hits);
    }
    let before_random = class_d_hits;
    for _ in 0..n {
        let mut s = rand_input(&mut rng);
        if s.len() > 60 {
            s.truncate(60);
        }
        check_sscanf(&s, reject_policy, &mut class_d_hits);
    }
    eprintln!(
        "class-D inputs: {} total; {} in the {n}-input random loop",
        class_d_hits,
        class_d_hits - before_random
    );
}

// ---------------------------------------------------------------------------------------
// range / lex / rank parity
// ---------------------------------------------------------------------------------------

fn c_parse_range(min: &[u8], max: &[u8]) -> Option<(f64, f64, bool, bool)> {
    let mut spec = CScoreRange {
        min: 0.0,
        max: 0.0,
        minex: 0,
        maxex: 0,
    };
    let rc = unsafe {
        zsl_oracle_parse_range(
            min.as_ptr() as *const c_char,
            min.len(),
            0,
            0,
            max.as_ptr() as *const c_char,
            max.len(),
            0,
            0,
            &mut spec,
        )
    };
    if rc != 0 {
        return None;
    }
    Some((spec.min, spec.max, spec.minex != 0, spec.maxex != 0))
}

fn c_parse_range_int(min_int: i64, max: &[u8]) -> Option<(f64, f64, bool, bool)> {
    let mut spec = CScoreRange {
        min: 0.0,
        max: 0.0,
        minex: 0,
        maxex: 0,
    };
    let rc = unsafe {
        zsl_oracle_parse_range(
            std::ptr::null(),
            0,
            1,
            min_int as c_long,
            max.as_ptr() as *const c_char,
            max.len(),
            0,
            0,
            &mut spec,
        )
    };
    if rc != 0 {
        return None;
    }
    Some((spec.min, spec.max, spec.minex != 0, spec.maxex != 0))
}

#[test]
fn range_parse_parity() {
    c_init();
    // RAW encoding, incl. the "" / "(" / "1e400" / embedded-NUL / space corpus.
    let cases: Vec<(Vec<u8>, Vec<u8>)> = vec![
        (b"".to_vec(), b"".to_vec()),
        (b"(".to_vec(), b"".to_vec()),
        (b"(1.5".to_vec(), b"2.5".to_vec()),
        (b"1e400".to_vec(), b"1e-400".to_vec()),
        (b"-inf".to_vec(), b"+inf".to_vec()),
        (b" ".to_vec(), b"1".to_vec()),
        (b"1\x002".to_vec(), b"3".to_vec()),
        (b"nan".to_vec(), b"1".to_vec()),
        (b"1".to_vec(), b"nan".to_vec()),
        (b"1e".to_vec(), b"2".to_vec()),
        (b"abc".to_vec(), b"2".to_vec()),
        (b"5".to_vec(), b"4".to_vec()),
        (b"(5".to_vec(), b"(5".to_vec()),
    ];
    for (lo, hi) in &cases {
        let r = rf::parse_score_range(lo, hi)
            .map(|s| (s.min.to_bits(), s.max.to_bits(), s.minex, s.maxex));
        let c = c_parse_range(lo, hi).map(|(a, b, x, y)| (a.to_bits(), b.to_bits(), x, y));
        assert_eq!(r, c, "range {lo:?} {hi:?}");
    }
    // INT encoding takes the long value (equivalent outcome to parsing the digits).
    let r = rf::parse_score_range(b"42", b"43");
    let c = c_parse_range_int(42, b"43");
    assert_eq!(
        r.map(|s| (s.min.to_bits(), s.max.to_bits(), s.minex, s.maxex)),
        c.map(|(a, b, x, y)| (a.to_bits(), b.to_bits(), x, y)),
        "int-encoded min"
    );
    // Fuzz.
    let mut rng = SplitMix(0xABCDEF01_23456789);
    for _ in 0..env_usize("ZSL_PARSE_N", 20_000) {
        let lo = rand_input(&mut rng);
        let hi = rand_input(&mut rng);
        let r = rf::parse_score_range(&lo, &hi)
            .map(|s| (s.min.to_bits(), s.max.to_bits(), s.minex, s.maxex));
        let c = c_parse_range(&lo, &hi).map(|(a, b, x, y)| (a.to_bits(), b.to_bits(), x, y));
        assert_eq!(r, c, "range fuzz {lo:?} {hi:?}");
    }
}

fn rust_lex_item(item: &[u8]) -> Option<(LexTag, Vec<u8>, bool)> {
    rf::parse_lex_range_item(item).map(|(b, ex)| match b {
        rf::LexBound::NegInf => (LexTag::NegInf, vec![], ex),
        rf::LexBound::PosInf => (LexTag::PosInf, vec![], ex),
        rf::LexBound::Member(m) => (LexTag::Member, m.to_vec(), ex),
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LexTag {
    NegInf,
    PosInf,
    Member,
}

fn c_lex_item(item: &[u8]) -> Option<(LexTag, Vec<u8>, bool)> {
    unsafe {
        let mut dest: *mut c_char = std::ptr::null_mut();
        let mut ex = 0 as c_int;
        let rc = zsl_oracle_parse_lex_item(
            item.as_ptr() as *const c_char,
            item.len(),
            &mut dest,
            &mut ex,
        );
        if rc != 0 {
            return None;
        }
        let tag_bytes = if std::ptr::eq(dest, zsl_oracle_minstring() as *mut c_char) {
            (LexTag::NegInf, vec![])
        } else if std::ptr::eq(dest, zsl_oracle_maxstring() as *mut c_char) {
            (LexTag::PosInf, vec![])
        } else {
            let n = zsl_oracle_sdslen(dest);
            let b = c_bytes(dest, n);
            sdsfree(dest);
            (LexTag::Member, b)
        };
        Some((tag_bytes.0, tag_bytes.1, ex != 0))
    }
}

#[test]
fn lex_parse_parity() {
    c_init();
    let cases: Vec<Vec<u8>> = vec![
        b"+".to_vec(),
        b"-".to_vec(),
        b"(a".to_vec(),
        b"[a".to_vec(),
        b"(".to_vec(),
        b"".to_vec(),
        b"a".to_vec(),
        b"++".to_vec(),
        b"--".to_vec(),
        b"+a".to_vec(),
        b"[\xff\x00]".to_vec(),
        // M1: `+`/`-` followed by a NUL is the sentinel, like C (c[1] == '\0').
        b"+\x00".to_vec(),
        b"-\x00".to_vec(),
        b"+\x00a".to_vec(),
        b"-\x00a".to_vec(),
    ];
    for item in &cases {
        assert_eq!(rust_lex_item(item), c_lex_item(item), "lex item {item:?}");
    }
    let mut rng = SplitMix(0x1111_2222_3333_4444);
    for _ in 0..env_usize("ZSL_PARSE_N", 20_000) {
        let item = rand_input(&mut rng);
        assert_eq!(rust_lex_item(&item), c_lex_item(&item), "lex fuzz {item:?}");
    }
}

// ---------------------------------------------------------------------------------------
// skiplist parity: same ops, same RNG seed, full compare after every op
// ---------------------------------------------------------------------------------------

fn pool() -> Vec<Vec<u8>> {
    let mut p = vec![
        vec![],
        b"a".to_vec(),
        b"b".to_vec(),
        b"ab".to_vec(),
        b"aa".to_vec(),
        b"\x00".to_vec(),
        b"a\x00b".to_vec(),
        b"\xff".to_vec(),
        b"\x00\xff".to_vec(),
    ];
    for i in 0..16 {
        p.push(format!("key{i:02}").into_bytes());
    }
    p.push(vec![b'z'; 64]);
    p.push(vec![b'q'; 65]);
    p
}

fn score_pool(rng: &mut SplitMix) -> f64 {
    match rng.below(20) {
        0 => 0.0,
        1 => -0.0,
        2 => 1.0,
        3 => -1.0,
        4 => 0.5,
        5 => f64::INFINITY,
        6 => f64::NEG_INFINITY,
        7 => 5e-324,
        8 => f64::MIN_POSITIVE,
        9 => 1.7976931348623157e308,
        10 => -1.7976931348623157e308,
        11 => 9_007_199_254_740_992.0,
        12 => (rng.below(20001) as f64 - 10000.0) / 7.0,
        _ => {
            let f = f64::from_bits(rng.next());
            if f.is_nan() { 1.5 } else { f }
        }
    }
}

fn c_find(cht: *mut c_void, member: &[u8]) -> *mut c_void {
    unsafe { zsl_oracle_ht_find(cht, member.as_ptr() as *const c_char, member.len()) }
}

fn rust_find(z: &rz::Zsl, member: &[u8]) -> Option<rz::NodePtr> {
    let mut c = z.first();
    while let Some(n) = c {
        let r = z.node_ref(n);
        if r.member == member {
            return Some(n);
        }
        c = r.next;
    }
    None
}

// Full structural compare: len, height, chain, spans (level>=1), tail, backward
// links, ranks, nodes_bytes vs the C usable sum (size-class sum under jemalloc,
// where the C shim reports exact requests; a covering lower bound under
// mimalloc, whose exact class is not a function of the request).
fn compare_all(rz: &rz::Zsl, c: *mut c_void, cht: *mut c_void, ctx: &str) {
    let rc = rust_chain(rz);
    let cc = c_chain(c);
    assert_eq!(rc, cc, "chain {ctx}");
    assert_eq!(rz.len(), unsafe { zsl_oracle_len(c) } as u64, "len {ctx}");
    assert_eq!(
        rz.height(),
        unsafe { zsl_oracle_height(c) } as u32,
        "height {ctx}"
    );
    // Tail + backward links.
    let rt = rz.last();
    let ct = unsafe { zsl_oracle_tail(c) };
    match (rt, ct.is_null()) {
        (None, true) => {}
        (Some(_), false) => {
            let mut len = 0usize;
            let e = unsafe { zsl_oracle_element(ct, &mut len) };
            let tm = c_bytes(e, len);
            assert_eq!(rz.node_ref(rt.unwrap()).member, tm.as_slice(), "tail {ctx}");
        }
        _ => panic!("tail mismatch {ctx}"),
    }
    // Per-node: height, spans, rank, by_rank.
    let mut c_bytes_sum = 0u64;
    // Exact class prediction holds for jemalloc only: mimalloc's usable size is
    // not a function of the request (`mi_usable_size` ≠ `mi_good_size`), so the
    // class sum is tracked there and only a lower bound is asserted there.
    #[cfg(feature = "jemalloc")]
    let mut c_class_sum = 0u64;
    for (i, (sb, m)) in cc.iter().enumerate() {
        let cn = c_find(cht, m);
        assert!(!cn.is_null(), "C ht has {m:?} {ctx}");
        let rn = rust_find(rz, m).expect("Rust has member");
        let rh = rz::node_height(rn) as usize;
        let ch = unsafe { zsl_oracle_node_height(cn) } as usize;
        assert_eq!(rh, ch, "height of {m:?} {ctx}");
        for lvl in 1..rh {
            let rs = rz.debug_span_at(rn, lvl);
            let cs = unsafe { zsl_oracle_span_at(cn, lvl as c_int) } as u64;
            assert_eq!(rs, cs, "span lvl {lvl} of {m:?} {ctx}");
        }
        // Rank + by_rank round-trip through the C node.
        let rr = rz.rank(rn);
        let cr = unsafe { zsl_oracle_rank(c, cn) } as u64;
        assert_eq!(rr, cr, "rank of {m:?} {ctx}");
        assert_eq!(*sb, rz.node_ref(rn).score.to_bits());
        let _ = i;
        // The C shim stores the exact request (oracle_shim.c); the Rust port keeps
        // the allocator's size class, so both sums are tracked.
        let c_req = unsafe { zsl_oracle_usable_size(cn) };
        c_bytes_sum += c_req as u64;
        #[cfg(feature = "jemalloc")]
        {
            c_class_sum +=
                alloc_acct::usable_size(std::alloc::Layout::from_size_align(c_req, 8).unwrap())
                    as u64;
        }
    }
    // nodes_bytes == the C usable sum with the system allocator (exact sizes);
    // under jemalloc it is the size-class sum (node_bytes_exact_vs_c RED); under
    // mimalloc size classes only cover the requests (see above).
    #[cfg(not(any(feature = "jemalloc", feature = "mimalloc")))]
    assert_eq!(rz.nodes_bytes(), c_bytes_sum, "nodes_bytes {ctx}");
    #[cfg(feature = "jemalloc")]
    assert_eq!(
        rz.nodes_bytes(),
        c_class_sum,
        "nodes_bytes (size class) {ctx}"
    );
    #[cfg(any(feature = "jemalloc", feature = "mimalloc"))]
    assert!(
        rz.nodes_bytes() >= c_bytes_sum,
        "nodes_bytes covers requests {ctx}"
    );
    // Header alloc size sanity (documented delta: 552 vs C's 528).
    assert_eq!(rz::HDR_LAYOUT.size(), 552);
    assert_eq!(unsafe { zsl_oracle_alloc_size() }, 528);
    for h in 1..=32 {
        assert_eq!(
            unsafe { zsl_oracle_node_alloc_size(h) },
            32 + 16 * (h as usize - 1),
            "node alloc formula h={h}"
        );
    }
    // by_rank agreement + backward walk from the tail.
    let mut prev_members = Vec::new();
    let mut x = rz.last();
    while let Some(n) = x {
        let r = rz.node_ref(n);
        prev_members.push(r.member.to_vec());
        x = r.prev;
    }
    prev_members.reverse();
    assert_eq!(
        prev_members,
        rc.iter().map(|(_, m)| m.clone()).collect::<Vec<_>>(),
        "backward walk {ctx}"
    );
    // C backward walk from the tail via prev pointers.
    let mut cprev = Vec::new();
    unsafe {
        let mut x = zsl_oracle_tail(c);
        let mut guard = 0;
        while !x.is_null() {
            guard += 1;
            assert!(guard < 10_000_000, "C backward walk terminates");
            let mut elen = 0usize;
            let e = zsl_oracle_element(x, &mut elen);
            cprev.push(c_bytes(e, elen));
            x = zsl_oracle_prev(x);
        }
    }
    cprev.reverse();
    assert_eq!(cprev, prev_members, "C backward walk {ctx}");
    for (i, (_, m)) in rc.iter().enumerate() {
        let rank = i as u64 + 1;
        let cb = unsafe { zsl_oracle_by_rank(c, rank as c_ulong) };
        assert!(!cb.is_null(), "C by_rank({rank}) {ctx}");
        let mut elen = 0usize;
        let e = unsafe { zsl_oracle_element(cb, &mut elen) };
        assert_eq!(&c_bytes(e, elen), m, "by_rank({rank}) {ctx}");
        let rb = rz.by_rank(rank).expect("Rust by_rank");
        assert_eq!(
            rz.node_ref(rb).member,
            m.as_slice(),
            "Rust by_rank({rank}) {ctx}"
        );
    }
    // NOTE: C by_rank(0) returns the header (garbage for the invalid rank 0);
    // Rust returns None. Rank 0 never occurs in valid calls; parity starts at 1.
    let _ = ctx;
}

fn run_parity(seed: u64, nops: usize) {
    let _guard = c_lock();
    let members = pool();
    unsafe {
        zsl_oracle_seed(seed);
        zsl_oracle_ht_set_seed([0x11; 16].as_ptr());
    }
    let mut rz = rz::Zsl::create_seeded(seed);
    let c = unsafe { zsl_oracle_create() };
    let cht = unsafe { zsl_oracle_ht_create() };
    let mut rng = SplitMix(seed ^ 0xD1E5_5EED_1234_5678);
    let mut mt = SplitMix(seed ^ 0x5EED_9876_5432_10FF);
    let mut model: BTreeMap<Vec<u8>, f64> = BTreeMap::new();
    for op_i in 0..nops {
        let ctx = format!("seed={seed} op={op_i}");
        // Q2(c): random mark bits on the Rust side before every op.
        {
            let mut x = rz.first();
            while let Some(n) = x {
                let nx = rz.node_ref(n).next;
                rz::test_set_mark(n, mt.next() >> 8);
                x = nx;
            }
        }
        let choice = rng.below(100);
        if choice < 40 {
            let mi = rng.below(members.len() as u64) as usize;
            let e = &members[mi];
            let s = score_pool(&mut rng);
            match model.get(e) {
                Some(_) => {
                    let cn = c_find(cht, e);
                    assert!(!cn.is_null());
                    let rn = rust_find(&rz, e).unwrap();
                    let cr = unsafe { zsl_oracle_update_score(c, cn, s) };
                    let rr = mint(&mut rz).update_score(rn, s);
                    assert_eq!(cr.is_null(), rr.is_none(), "update path {ctx}");
                    if let Some(rn2) = rr {
                        assert_eq!(cn, cr, "reinsert reuses node {ctx}");
                        assert_eq!(rn, rn2, "Rust reinsert same node {ctx}");
                    }
                    model.insert(e.clone(), s);
                }
                None => {
                    let cn =
                        unsafe { zsl_oracle_insert(c, s, e.as_ptr() as *const c_char, e.len()) };
                    assert!(!cn.is_null());
                    assert_ne!(unsafe { zsl_oracle_ht_add(cht, cn) }, 0);
                    mint(&mut rz).insert(s, e);
                    model.insert(e.clone(), s);
                }
            }
        } else if choice < 55 {
            let mi = rng.below(members.len() as u64) as usize;
            let e = &members[mi];
            if model.remove(e).is_some() {
                let cn = c_find(cht, e);
                assert!(!cn.is_null());
                let rn = rust_find(&rz, e).unwrap();
                unsafe {
                    // Valkey's own order (a single delete is a dict pop, then
                    // zslDelete): pop first, while the node's key bytes are live.
                    assert_ne!(
                        zsl_oracle_ht_pop(cht, e.as_ptr() as *const c_char, e.len()),
                        0
                    );
                    zsl_oracle_delete(c, cn);
                }
                mint(&mut rz).delete(rn);
            }
        } else if choice < 65 {
            let mi = rng.below(members.len() as u64) as usize;
            let e = &members[mi].clone();
            if let Some(old) = model.get(e).copied() {
                let _ = old;
                let s = score_pool(&mut rng);
                let cn = c_find(cht, e);
                let rn = rust_find(&rz, e).unwrap();
                let cr = unsafe { zsl_oracle_update_score(c, cn, s) };
                let rr = mint(&mut rz).update_score(rn, s);
                assert_eq!(cr.is_null(), rr.is_none(), "update path {ctx}");
                model.insert(e.clone(), s);
            }
        } else if choice < 78 {
            let (mut a, mut b) = (score_pool(&mut rng), score_pool(&mut rng));
            if a > b {
                std::mem::swap(&mut a, &mut b);
            }
            let (xa, xb) = (rng.below(2) == 0, rng.below(2) == 0);
            let range = rf::ScoreRange {
                min: a,
                max: b,
                minex: xa,
                maxex: xb,
            };
            let crange = CScoreRange {
                min: a,
                max: b,
                minex: xa as c_int,
                maxex: xb as c_int,
            };
            let cn = unsafe { zsl_oracle_delete_range_by_score(c, &crange, cht) } as u64;
            let mut gone = Vec::new();
            let rn = mint(&mut rz).delete_range_by_score(&range, &mut |m| gone.push(m.to_vec()));
            assert_eq!(rn, cn, "range count {ctx}");
            for g in &gone {
                assert!(model.remove(g).is_some(), "removed member in model {ctx}");
            }
        } else if choice < 89 {
            let (mut a, mut b) = (
                rng.below(members.len() as u64) as usize,
                rng.below(members.len() as u64) as usize,
            );
            if members[a] > members[b] {
                std::mem::swap(&mut a, &mut b);
            }
            let (xa, xb) = (rng.below(2) == 0, rng.below(2) == 0);
            let spec = (members[a].clone(), members[b].clone(), xa, xb);
            // C spec: member sds or sentinels for the extremes.
            let lo_ptr: *mut c_char = if a == 0 && xa {
                unsafe { zsl_oracle_minstring() as *mut c_char }
            } else {
                unsafe { sdsnewlen(spec.0.as_ptr() as *const c_void, spec.0.len()) }
            };
            let hi_ptr: *mut c_char = if b == members.len() - 1 && xb {
                unsafe { zsl_oracle_maxstring() as *mut c_char }
            } else {
                unsafe { sdsnewlen(spec.1.as_ptr() as *const c_void, spec.1.len()) }
            };
            let sent_lo = lo_ptr == unsafe { zsl_oracle_minstring() as *mut c_char };
            let sent_hi = hi_ptr == unsafe { zsl_oracle_maxstring() as *mut c_char };
            let crange = CLexRange {
                min: lo_ptr,
                max: hi_ptr,
                minex: xa as c_int,
                maxex: xb as c_int,
            };
            let rrange = rz::LexRange {
                min: if sent_lo {
                    rf::LexBound::NegInf
                } else {
                    rf::LexBound::Member(&spec.0)
                },
                max: if sent_hi {
                    rf::LexBound::PosInf
                } else {
                    rf::LexBound::Member(&spec.1)
                },
                minex: xa,
                maxex: xb,
            };
            let cn = unsafe { zsl_oracle_delete_range_by_lex(c, &crange, cht) } as u64;
            if !sent_lo {
                unsafe { sdsfree(lo_ptr) };
            }
            if !sent_hi {
                unsafe { sdsfree(hi_ptr) };
            }
            let mut gone = Vec::new();
            let rn = mint(&mut rz).delete_range_by_lex(&rrange, &mut |m| gone.push(m.to_vec()));
            assert_eq!(rn, cn, "lex count {ctx}");
            for g in &gone {
                assert!(model.remove(g).is_some(), "removed member in model {ctx}");
            }
        } else {
            let total = model.len() as u64;
            let s = rng.below(total + 5) as u32;
            let e = rng.below(total + 5) as u32;
            let (s, e) = (s.min(e.wrapping_add(1)), e.max(s.wrapping_sub(1)));
            let cn = unsafe { zsl_oracle_delete_range_by_rank(c, s, e, cht) } as u64;
            let mut gone = Vec::new();
            let rn = mint(&mut rz).delete_range_by_rank(s, e, &mut |m| gone.push(m.to_vec()));
            assert_eq!(rn, cn, "rank count {ctx}");
            for g in &gone {
                assert!(model.remove(g).is_some(), "removed member in model {ctx}");
            }
        }
        compare_all(&rz, c, cht, &ctx);
        // Sampled nth_in_range / nth_in_lex_range agreement every 25 ops.
        if op_i % 25 == 0 && !model.is_empty() {
            sample_nth(&rz, c, &model, &ctx);
        }
    }
    unsafe {
        zsl_oracle_ht_release(cht);
        zsl_oracle_free(c);
    }
    rz.free_all();
}

fn sample_nth(rz: &rz::Zsl, c: *mut c_void, model: &BTreeMap<Vec<u8>, f64>, ctx: &str) {
    let scores: Vec<f64> = model.values().copied().collect();
    let (mut lo, mut hi) = (scores[0], scores[0]);
    for s in &scores[1..] {
        lo = lo.min(*s);
        hi = hi.max(*s);
    }
    let ranges = [
        rf::ScoreRange {
            min: lo,
            max: hi,
            minex: false,
            maxex: false,
        },
        rf::ScoreRange {
            min: lo,
            max: hi,
            minex: true,
            maxex: true,
        },
        rf::ScoreRange {
            min: f64::NEG_INFINITY,
            max: f64::INFINITY,
            minex: false,
            maxex: false,
        },
    ];
    let len = model.len() as i64;
    for range in &ranges {
        let crange = CScoreRange {
            min: range.min,
            max: range.max,
            minex: range.minex as c_int,
            maxex: range.maxex as c_int,
        };
        assert_eq!(
            rz.is_in_range(range),
            unsafe { zsl_oracle_is_in_range(c, &crange) } != 0,
            "is_in_range {ctx}"
        );
        for n in [
            -11i64,
            -10,
            -2,
            -1,
            0,
            1,
            9,
            10,
            11,
            len - 1,
            len,
            -len,
            -len - 1,
        ] {
            let rr = rz.nth_in_range(range, n).map(|(p, r)| {
                let rf = rz.node_ref(p);
                (rf.score.to_bits(), rf.member.to_vec(), r)
            });
            let mut crank = 0 as c_long;
            let cn = unsafe { zsl_oracle_nth_in_range(c, &crange, n as c_long, &mut crank) };
            let cr = if cn.is_null() {
                None
            } else {
                let mut elen = 0usize;
                let e = unsafe { zsl_oracle_element(cn, &mut elen) };
                Some((
                    unsafe { zsl_oracle_score(cn) }.to_bits(),
                    c_bytes(e, elen),
                    crank as i64,
                ))
            };
            assert_eq!(rr, cr, "nth_in_range n={n} {ctx}");
        }
        // Lex over the member extremes.
        let members: Vec<&Vec<u8>> = model.keys().collect();
        let (first, last) = (members[0].clone(), members[members.len() - 1].clone());
        let lrange = rz::LexRange {
            min: rf::LexBound::Member(&first),
            max: rf::LexBound::Member(&last),
            minex: false,
            maxex: false,
        };
        let (lo_sds, hi_sds) = unsafe {
            (
                sdsnewlen(first.as_ptr() as *const c_void, first.len()),
                sdsnewlen(last.as_ptr() as *const c_void, last.len()),
            )
        };
        let clrange = CLexRange {
            min: lo_sds,
            max: hi_sds,
            minex: 0,
            maxex: 0,
        };
        assert_eq!(
            rz.is_in_lex_range(&lrange),
            unsafe { zsl_oracle_is_in_lex_range(c, &clrange) } != 0,
            "is_in_lex_range {ctx}"
        );
        for n in [
            -11i64,
            -10,
            -2,
            -1,
            0,
            1,
            9,
            10,
            11,
            len - 1,
            len,
            -len,
            -len - 1,
        ] {
            let rr = rz.nth_in_lex_range(&lrange, n).map(|p| {
                let rf = rz.node_ref(p);
                (rf.score.to_bits(), rf.member.to_vec())
            });
            let cn = unsafe { zsl_oracle_nth_in_lex_range(c, &clrange, n as c_long) };
            let cr = if cn.is_null() {
                None
            } else {
                let mut elen = 0usize;
                let e = unsafe { zsl_oracle_element(cn, &mut elen) };
                Some((unsafe { zsl_oracle_score(cn) }.to_bits(), c_bytes(e, elen)))
            };
            assert_eq!(rr, cr, "nth_in_lex_range n={n} {ctx}");
        }
        unsafe {
            sdsfree(lo_sds);
            sdsfree(hi_sds);
        }
    }
}

#[test]
fn skiplist_parity() {
    // RED: C-oracle parity over seeds × ops (64 × 10k on the PC; reduced here).
    let seeds = env_usize("ZSL_ORACLE_SEEDS", 4);
    let ops = env_usize("ZSL_ORACLE_OPS", 2000);
    for s in 0..seeds {
        run_parity(0xC0DE_0000_0000_0000 + s as u64, ops);
    }
}

#[test]
fn rank_range_u32_truncation() {
    // RED: C takes `unsigned int`; a wide rank truncates at the caller's cast.
    let _guard = c_lock();
    let mut rz = rz::Zsl::create_seeded(7);
    let c = unsafe { zsl_oracle_create() };
    let cht = unsafe { zsl_oracle_ht_create() };
    for (s, e) in [(1.0, "a"), (2.0, "b")] {
        let cn = unsafe { zsl_oracle_insert(c, s, e.as_ptr() as *const c_char, e.len()) };
        assert_ne!(unsafe { zsl_oracle_ht_add(cht, cn) }, 0);
        mint(&mut rz).insert(s, e.as_bytes());
    }
    // 2^32+2 truncates to 2: removes the 2nd element on both sides.
    let wide: u64 = (1 << 32) + 2;
    let cn = unsafe { zsl_oracle_delete_range_by_rank_wide(c, wide, wide, cht) };
    let mut gone = Vec::new();
    let rn = mint(&mut rz)
        .delete_range_by_rank(wide as u32, wide as u32, &mut |m| gone.push(m.to_vec()));
    assert_eq!((cn as u64, rn), (1, 1));
    assert_eq!(gone, vec![b"b".to_vec()]);
    compare_all(&rz, c, cht, "truncation");
    unsafe {
        zsl_oracle_ht_release(cht);
        zsl_oracle_free(c);
    }
    rz.free_all();
}

#[test]
fn lex_range_parse_parity() {
    // zsetParseLexRange end to end (sentinels compare by identity on both sides).
    c_init();
    let cases: Vec<(Vec<u8>, Vec<u8>, bool)> = vec![
        (b"-".to_vec(), b"+".to_vec(), true),
        (b"[a".to_vec(), b"(z".to_vec(), true),
        (b"-".to_vec(), b"[a".to_vec(), true),
        (b"(a".to_vec(), b"+".to_vec(), true),
        (b"a".to_vec(), b"z".to_vec(), false),
        (b"".to_vec(), b"+".to_vec(), false),
        (b"[a".to_vec(), b"a".to_vec(), false),
    ];
    for (lo, hi, ok) in &cases {
        let mut spec = CLexRange {
            min: std::ptr::null_mut(),
            max: std::ptr::null_mut(),
            minex: 0,
            maxex: 0,
        };
        let rc = unsafe {
            zsl_oracle_parse_lex_range(
                lo.as_ptr() as *const c_char,
                lo.len(),
                hi.as_ptr() as *const c_char,
                hi.len(),
                &mut spec,
            )
        };
        assert_eq!(rc == 0, *ok, "lex range {lo:?} {hi:?}");
        if rc == 0 {
            let tag = |p: *mut c_char| unsafe {
                if std::ptr::eq(p, zsl_oracle_minstring() as *mut c_char) {
                    (LexTag::NegInf, vec![])
                } else if std::ptr::eq(p, zsl_oracle_maxstring() as *mut c_char) {
                    (LexTag::PosInf, vec![])
                } else {
                    let n = zsl_oracle_sdslen(p);
                    (LexTag::Member, c_bytes(p, n))
                }
            };
            let (tmin, bmin) = tag(spec.min);
            let (tmax, bmax) = tag(spec.max);
            // Rust side: parse_lex_range_item per end (same rule).
            let rmin = rf::parse_lex_range_item(lo).map(|(b, ex)| match b {
                rf::LexBound::NegInf => (LexTag::NegInf, vec![], ex),
                rf::LexBound::PosInf => (LexTag::PosInf, vec![], ex),
                rf::LexBound::Member(m) => (LexTag::Member, m.to_vec(), ex),
            });
            let rmax = rf::parse_lex_range_item(hi).map(|(b, ex)| match b {
                rf::LexBound::NegInf => (LexTag::NegInf, vec![], ex),
                rf::LexBound::PosInf => (LexTag::PosInf, vec![], ex),
                rf::LexBound::Member(m) => (LexTag::Member, m.to_vec(), ex),
            });
            // The full-range parse succeeds iff both items parse (int-encoding
            // excluded on both sides).
            match (rmin, rmax) {
                (Some((a, ba, xa)), Some((b, bb, xb))) => {
                    assert_eq!(
                        ((tmin, bmin, spec.minex != 0), (tmax, bmax, spec.maxex != 0)),
                        ((a, ba, xa), (b, bb, xb)),
                        "lex range {lo:?} {hi:?}"
                    );
                }
                _ => panic!("C accepted what Rust rejects: {lo:?} {hi:?}"),
            }
            unsafe { zsl_oracle_free_lex_range(&mut spec) };
        }
    }
}

// ---------------------------------------------------------------------------------------
// persisted corpora (ADR-0012 step 1: artifacts/adr-0012/corpora/, never in the engine)
// ---------------------------------------------------------------------------------------

#[test]
#[ignore]
fn gen_corpora() {
    // Writes the deterministic corpora; the 10^7 fpconv run is PC-pending
    // (ZSL_CORPORA_N=10000000). Laptop default is a 100k prefix of the same stream.
    let dir = std::env::var("ZSL_GEN_CORPORA").expect("set ZSL_GEN_CORPORA=/path");
    let n = env_usize("ZSL_CORPORA_N", 100_000);
    std::fs::create_dir_all(&dir).unwrap();
    // Edge bit patterns: the fpconv_parity edge set, all powers of 2 (incl.
    // subnormals), powers of 10, 2^53±1 and ±LLONG_MAX/2.
    let mut edge: Vec<u64> = vec![
        0x0000_0000_0000_0000,
        0x8000_0000_0000_0000,
        0x3FF0_0000_0000_0000,
        0xBFF0_0000_0000_0000,
        0x0000_0000_0000_0001,
        0x000F_FFFF_FFFF_FFFF,
        0x0010_0000_0000_0000,
        0x7FEF_FFFF_FFFF_FFFF,
        0xFFEFFFFFFFFFFFFF,
        0x7FF0_0000_0000_0000,
        0xFFF0_0000_0000_0000,
        0x7FF8_0000_0000_0000,
        0x3FF0_0000_0000_0001,
        0x432F_FFFF_FFFF_FFFF,
        0x4330_0000_0000_0000,
        0x3C00_0000_0000_0000,
    ];
    for e in -1074i32..1024 {
        edge.push((((e + 1075) as u64) << 52).min(0x7FEF_FFFF_FFFF_FFFF));
    }
    for e in -323..309 {
        edge.push(10f64.powi(e).to_bits());
    }
    for v in [
        9_007_199_254_740_991.0f64,
        9_007_199_254_740_992.0,
        9_007_199_254_740_993.0,
        4_611_686_018_427_387_904.0,
        -4_611_686_018_427_387_904.0,
    ] {
        edge.push(v.to_bits());
    }
    let mut buf = Vec::with_capacity(edge.len() * 8);
    for b in &edge {
        buf.extend_from_slice(&b.to_le_bytes());
    }
    std::fs::write(format!("{dir}/fpconv_edge.u64le"), &buf).unwrap();
    // Random stream: the fpconv_parity SplitMix seed, first N draws.
    let mut rng = SplitMix(0xC0FF_EE11_2233_4455);
    let mut buf = Vec::with_capacity(n * 8);
    for _ in 0..n {
        buf.extend_from_slice(&rng.next().to_le_bytes());
    }
    std::fs::write(format!("{dir}/fpconv_rand.u64le"), &buf).unwrap();
    // sscanf %lg forms (glibc-pinned verdicts in the unit corpus).
    let sscanf_forms: &[&[u8]] = &[
        b"  12.5xyz",
        b"0x10",
        b"0x1p3",
        b"-0x1p3",
        b"+0x1p3",
        b"0x.8",
        b"0XABC",
        b"0x1p-2",
        b"0x1.8p1",
        b"0x1p",
        b"  -12",
        b"1e",
        b"inf",
        b"  +inf  ",
        b"nan",
        b"1e400",
        b"1e-400",
        b"0x",
        b"-0x",
        b"0x.",
        b"   ",
        b"",
        b"abc",
        b"0x1p10000",
        b"6ef",
        b"1e+",
        b"1.5e",
        b"0x1p+",
        b"nan(",
        b"infini",
        b"infx",
        b"5.e3",
        b"6e3",
        b"1E+2x",
        b"nan(abc)",
        b"infinity",
        b"0x1p-1074",
        b"0x1p-1073",
        b"0x1.8p-1073",
        b"0x1.fffffffffffffp-1023",
        b"0x0.8p-1073",
        b"-0x1p-1074",
        b"0x123456789abcdef0p0",
        b"0x10000000000000000p0",
        b"0x1.0000000000000002p0",
        b"0xFFFFFFFFFFFFFFFFFp0",
    ];
    let mut out = Vec::new();
    for f in sscanf_forms {
        out.extend_from_slice(f);
        out.push(b'\n');
    }
    std::fs::write(format!("{dir}/sscanf_forms.txt"), &out).unwrap();
    // Range/lex parse forms ("" and "(" parse as 0; embedded NUL ends the parse).
    let parse_forms: &[&[u8]] = &[
        b"",
        b"(",
        b"(1.5",
        b"1e400",
        b"1e-400",
        b" 1",
        b"+inf",
        b"infinity",
        b"(inf",
        b"(-inf",
        b"[a",
        b"(a",
        b"-",
        b"+",
        b"(\x00",
        b"a\x00b",
    ];
    let mut out = Vec::new();
    for f in parse_forms {
        out.extend_from_slice(f);
        out.push(b'\n');
    }
    std::fs::write(format!("{dir}/parse_forms.txt"), &out).unwrap();
    std::fs::write(
        format!("{dir}/meta.txt"),
        format!("seed=0xC0FFEE1122334455 n={n} alphabet={PARSE_ALPHABET:?}\n"),
    )
    .unwrap();
}
