//! Step-1 RED + corpus tests for the fpconv port (ADR-0012 App. A).
//!
//! Bit-exactness against C is pinned by the oracle tests (`zsl_oracle.rs`); these unit
//! tests pin the documented orderings, boundaries and acceptance rules.

use super::*;

#[test]
fn fpconv_dtoa_spots() {
    // Shortest-round-trip spots (checked against C by the oracle corpus test too).
    let cases: &[(f64, &str)] = &[
        (0.5, "0.5"),
        (0.1, "0.1"),
        (1.5, "1.5"),
        (-2.25, "-2.25"),
        (100.0, "100"),
        (123.456, "123.456"),
        (0.001, "0.001"),
        (1e-7, "1e-7"),
        (1e21, "1e+21"),
        (123456789.0, "123456789"),
        (5e-324, "5e-324"),
        (2.2250738585072014e-308, "2.2250738585072014e-308"),
        (1.7976931348623157e308, "1.7976931348623157e+308"),
        (f64::NAN, "nan"),
        (f64::INFINITY, "inf"),
        (f64::NEG_INFINITY, "-inf"),
        (-0.0, "-0"),
        (0.0, "0"),
    ];
    for (v, expect) in cases {
        assert_eq!(fpconv_dtoa_string(*v), *expect, "dtoa({v})");
    }
}

#[test]
fn d2string_order_and_int_path() {
    // RED: nan → ±inf → −0/0 → integer → fpconv_dtoa, in this order.
    assert_eq!(d2string(f64::NAN), "nan");
    assert_eq!(d2string(f64::INFINITY), "inf");
    assert_eq!(d2string(f64::NEG_INFINITY), "-inf");
    assert_eq!(d2string(-0.0), "-0");
    assert_eq!(d2string(0.0), "0");
    // Integer fast path (|d| ≤ LLONG_MAX/2 and exactly representable).
    assert_eq!(d2string(42.0), "42");
    assert_eq!(d2string(-7.0), "-7");
    assert_eq!(d2string(9_007_199_254_740_992.0), "9007199254740992");
    assert_eq!(d2string(9_007_199_254_740_994.0), "9007199254740994");
    assert_eq!(d2string(1e19), "1e+19", "beyond LLONG_MAX/2: dtoa");
    assert_eq!(d2string(0.1 + 0.2), "0.30000000000000004");
    assert_eq!(d2string(1.5), "1.5");
}

#[test]
fn double2ll_boundaries() {
    assert_eq!(double2ll(0.0), Some(0));
    assert_eq!(double2ll(-0.0), Some(0));
    assert_eq!(double2ll(4.5), None);
    assert_eq!(double2ll(4611686018427387904.0), Some(4611686018427387904));
    assert_eq!(double2ll(4.611686018427388e18), Some(4611686018427387904));
    assert_eq!(double2ll(9.223372036854776e18), None);
    assert_eq!(double2ll(-9.223372036854776e18), None);
    assert_eq!(double2ll(f64::NAN), None);
    assert_eq!(double2ll(f64::INFINITY), None);
}

#[test]
fn string2d_corpus() {
    // Accepts.
    let ok: &[(&[u8], f64)] = &[
        (b"1", 1.0),
        (b"+1", 1.0),
        (b"-1", -1.0),
        (b".5", 0.5),
        (b"5.", 5.0),
        (b"+.5", 0.5),
        (b"-.5", -0.5),
        (b"1e3", 1000.0),
        (b"1E-3", 0.001),
        (b"1e+3", 1000.0),
        (b"inf", f64::INFINITY),
        (b"-inf", f64::NEG_INFINITY),
        (b"+inf", f64::INFINITY),
        (b"infinity", f64::INFINITY),
        (b"INFINITY", f64::INFINITY),
        (b"-INFINITY", f64::NEG_INFINITY),
        (b"0.30000000000000004", 0.1 + 0.2),
        (b"5e-324", 5e-324),
        (b"2.2250738585072014e-308", 2.2250738585072014e-308),
        (b"1.7976931348623157e308", 1.7976931348623157e308),
        (b"0", 0.0),
        (b"-0", -0.0),
        (b"00.5", 0.5),
    ];
    for (s, v) in ok {
        assert_eq!(string2d(s), Some(*v), "string2d({s:?})");
    }
    // Rejects: empty, leading space, partial, NaN, ERANGE overflow and underflow-to-0.
    let bad: &[&[u8]] = &[
        b"",
        b" ",
        b" 1",
        b"\t1",
        b"1 ",
        b"1\n",
        b"nan",
        b"NaN",
        b"-nan",
        b"1e400",
        b"-1e400",
        b"1e-400",
        b"-1e-400",
        b"0x1",
        b"0x10",
        b"1e",
        b"abc",
        b"--1",
        b"+-1",
        b".",
        b"+.",
        b"e5",
        b"1_0",
        b"infinit",
        b"infinityX",
        b"in",
        b"na",
        b"+",
        b"-",
        b"1d5",
        b" ",
    ];
    for s in bad {
        assert_eq!(string2d(s), None, "string2d({s:?}) rejects");
    }
}

#[test]
fn strtod_span_edges() {
    // (input, value-bits or repr, consumed, outcome)
    assert_eq!(strtod_span(b""), (0.0, 0, StrtodOutcome::Invalid));
    assert_eq!(strtod_span(b"("), (0.0, 0, StrtodOutcome::Invalid));
    assert_eq!(strtod_span(b"+"), (0.0, 0, StrtodOutcome::Invalid));
    assert_eq!(strtod_span(b"1e"), (1.0, 1, StrtodOutcome::Ok));
    assert_eq!(strtod_span(b"1e+"), (1.0, 1, StrtodOutcome::Ok));
    assert_eq!(strtod_span(b"0x1"), (0.0, 1, StrtodOutcome::Ok));
    assert_eq!(strtod_span(b"."), (0.0, 0, StrtodOutcome::Invalid));
    let (v, c, o) = strtod_span(b"1e400");
    assert_eq!((c, o), (5, StrtodOutcome::OutOfRange));
    assert!(v.is_infinite() && v > 0.0);
    let (v, c, o) = strtod_span(b"-1e400");
    assert_eq!((c, o), (6, StrtodOutcome::OutOfRange));
    assert!(v.is_infinite() && v < 0.0);
    // All-zero mantissa with a huge exponent is exactly zero with outcome Ok.
    assert_eq!(strtod_span(b"0e400"), (0.0, 5, StrtodOutcome::Ok));
    assert_eq!(strtod_span(b"-0e400"), (-0.0, 6, StrtodOutcome::Ok));
    // Underflow to zero.
    let (v, c, o) = strtod_span(b"1e-400");
    assert_eq!((c, o), (6, StrtodOutcome::OutOfRange));
    assert_eq!(v, 0.0);
    // nan(...) spellings.
    let (v, c, o) = strtod_span(b"nan(abc)rest");
    assert!(v.is_nan());
    assert_eq!((c, o), (8, StrtodOutcome::Ok));
    let (v, c, o) = strtod_span(b"nan(abc");
    assert!(v.is_nan());
    assert_eq!((c, o), (3, StrtodOutcome::Ok));
    let (v, c, o) = strtod_span(b"-NAN");
    assert!(v.is_nan() && v.is_sign_negative());
    assert_eq!((c, o), (4, StrtodOutcome::Ok));
    // infinity spellings.
    assert_eq!(
        strtod_span(b"Infinity"),
        (f64::INFINITY, 8, StrtodOutcome::Ok)
    );
    assert_eq!(strtod_span(b"infx"), (f64::INFINITY, 3, StrtodOutcome::Ok));
    assert_eq!(
        strtod_span(b"infinite"),
        (f64::INFINITY, 3, StrtodOutcome::Ok)
    );
}

#[test]
fn range_parse_corpus() {
    // RED: "" and "(" parse as 0; out-of-range takes ffc's value; embedded NUL ends
    // the parse; leading space is rejected.
    let r = parse_score_range(b"", b"").unwrap();
    assert_eq!((r.min, r.max, r.minex, r.maxex), (0.0, 0.0, false, false));
    let r = parse_score_range(b"(", b"").unwrap();
    assert_eq!((r.min, r.max, r.minex, r.maxex), (0.0, 0.0, true, false));
    let r = parse_score_range(b"-inf", b"+inf").unwrap();
    assert_eq!((r.min, r.max), (f64::NEG_INFINITY, f64::INFINITY));
    let r = parse_score_range(b"(1.5", b"2.5").unwrap();
    assert_eq!((r.min, r.max, r.minex, r.maxex), (1.5, 2.5, true, false));
    let r = parse_score_range(b"1e400", b"1e-400").unwrap();
    assert!(r.min.is_infinite() && r.min > 0.0);
    assert_eq!(r.max, 0.0);
    let r = parse_score_range(b"-inf", b"+inf").unwrap();
    assert_eq!((r.min, r.max), (f64::NEG_INFINITY, f64::INFINITY));
    assert!(parse_score_range(b" ", b"1").is_none(), "leading space");
    // An embedded NUL ends the parse; like C (`eptr[0] == '\0'`), the value parses.
    let r = parse_score_range(b"1\x002", b"3").unwrap();
    assert_eq!((r.min, r.max), (1.0, 3.0));
    assert!(parse_score_range(b"nan", b"1").is_none());
    assert!(parse_score_range(b"1", b"nan").is_none());
    assert!(parse_score_range(b"1e", b"2").is_none(), "partial");
    assert!(parse_score_range(b"(1e", b"2").is_none());
    assert!(parse_score_range(b"abc", b"2").is_none());
}

#[test]
fn lex_parse_corpus() {
    assert_eq!(parse_lex_range_item(b"+"), Some((LexBound::PosInf, true)));
    assert_eq!(parse_lex_range_item(b"-"), Some((LexBound::NegInf, true)));
    assert_eq!(
        parse_lex_range_item(b"(a"),
        Some((LexBound::Member(b"a".as_slice()), true))
    );
    assert_eq!(
        parse_lex_range_item(b"[a"),
        Some((LexBound::Member(b"a".as_slice()), false))
    );
    assert_eq!(
        parse_lex_range_item(b"("),
        Some((LexBound::Member(b"".as_slice()), true))
    );
    assert_eq!(parse_lex_range_item(b""), None);
    assert_eq!(parse_lex_range_item(b"a"), None);
    assert_eq!(parse_lex_range_item(b"++"), None);
    assert_eq!(parse_lex_range_item(b"--"), None);
    assert_eq!(parse_lex_range_item(b"+a"), None);
    // M1: like C (c[1] != '\0'), `+`/`-` followed by a NUL is the sentinel.
    assert_eq!(
        parse_lex_range_item(b"+\x00"),
        Some((LexBound::PosInf, true))
    );
    assert_eq!(
        parse_lex_range_item(b"-\x00"),
        Some((LexBound::NegInf, true))
    );
    assert_eq!(
        parse_lex_range_item(b"+\x00a"),
        Some((LexBound::PosInf, true))
    );
    assert_eq!(
        parse_lex_range_item(b"-\x00a"),
        Some((LexBound::NegInf, true))
    );
}

#[test]
fn sscanf_lg_corpus() {
    // RED: whitespace, trailing garbage, hex, inf/nan spellings, overflow.
    assert_eq!(sscanf_lg(b"  12.5xyz"), Some(12.5));
    assert_eq!(sscanf_lg(b"0x10"), Some(16.0));
    assert_eq!(sscanf_lg(b"0x1p3"), Some(8.0));
    assert_eq!(sscanf_lg(b"-0x1p3"), Some(-8.0));
    assert_eq!(sscanf_lg(b"+0x1p3"), Some(8.0));
    assert_eq!(sscanf_lg(b"0x.8"), Some(0.5));
    assert_eq!(sscanf_lg(b"0XABC"), Some(2748.0));
    assert_eq!(sscanf_lg(b"0x1p-2"), Some(0.25));
    assert_eq!(sscanf_lg(b"0x1.8p1"), Some(3.0));
    assert_eq!(
        sscanf_lg(b"0x1p"),
        None,
        "bare p commits, then fails (glibc)"
    );
    assert_eq!(sscanf_lg(b"  -12"), Some(-12.0));
    assert_eq!(
        sscanf_lg(b"1e"),
        None,
        "dangling e commits, then fails (glibc)"
    );
    assert_eq!(sscanf_lg(b"inf"), Some(f64::INFINITY));
    assert_eq!(sscanf_lg(b"  +inf  "), Some(f64::INFINITY));
    assert!(sscanf_lg(b"nan").unwrap().is_nan());
    assert_eq!(sscanf_lg(b"1e400"), Some(f64::INFINITY));
    assert_eq!(sscanf_lg(b"1e-400"), Some(0.0));
    assert_eq!(sscanf_lg(b"0x"), None);
    assert_eq!(sscanf_lg(b"-0x"), None);
    assert_eq!(sscanf_lg(b"0x."), None);
    assert_eq!(sscanf_lg(b"   "), None);
    assert_eq!(sscanf_lg(b""), None);
    assert_eq!(sscanf_lg(b"abc"), None);
    assert_eq!(sscanf_lg(b"0x1p10000"), Some(f64::INFINITY));
    // scanf/strtod split probes (pinned against glibc sscanf %lg).
    assert_eq!(sscanf_lg(b"6ef"), None);
    assert_eq!(sscanf_lg(b"1e+"), None);
    assert_eq!(sscanf_lg(b"1.5e"), None);
    assert_eq!(sscanf_lg(b"0x1p+"), None);
    assert_eq!(sscanf_lg(b"0x1p-2"), Some(0.25));
    assert_eq!(sscanf_lg(b"nan("), None);
    assert_eq!(sscanf_lg(b"infini"), None);
    assert_eq!(sscanf_lg(b"infx"), Some(f64::INFINITY));
    assert_eq!(sscanf_lg(b"5.e3"), Some(5000.0));
    // Hex-float subnormals (H1): every case in [2^-1074, 2^-1022) is pinned
    // against glibc sscanf %lg (see the libc-backed fixed-forms section of
    // parse_parity in the oracle harness).
    assert_eq!(sscanf_lg(b"0x1p-1074"), Some(f64::from_bits(1)));
    assert_eq!(sscanf_lg(b"0x1p-1073"), Some(f64::from_bits(2)));
    assert_eq!(sscanf_lg(b"0x1.8p-1073"), Some(f64::from_bits(3)));
    // Ties-to-even rounds up into the smallest normal (glibc agrees).
    assert_eq!(
        sscanf_lg(b"0x1.fffffffffffffp-1023"),
        Some(f64::from_bits(0x0010_0000_0000_0000))
    );
    assert_eq!(sscanf_lg(b"0x0.8p-1073"), Some(f64::from_bits(1)));
    assert_eq!(
        sscanf_lg(b"-0x1p-1074"),
        Some(f64::from_bits(0x8000_0000_0000_0001))
    );
    assert_eq!(
        sscanf_lg(b"0x0.00000000000000000000000001p-10000"),
        Some(0.0)
    );
    // Mantissas wider than 53 bits round once, then scale (the dropped bits
    // used to shift m without adjusting e; glibc values pinned below).
    assert_eq!(
        sscanf_lg(b"0x123456789abcdef0p0"),
        Some(f64::from_bits(0x43B2_3456_789A_BCDF))
    );
    assert_eq!(
        sscanf_lg(b"0x10000000000000000p0"),
        Some(f64::from_bits(0x43F0_0000_0000_0000))
    );
    assert_eq!(
        sscanf_lg(b"0x1.0000000000000002p0"),
        Some(f64::from_bits(0x3FF0_0000_0000_0000))
    );
    // M2: single round-to-nearest-even at the final precision (glibc agrees).
    // 0xd.9214a4p-1078 sits in [2^-1075, 2^-1074) and rounds UP to the least
    // subnormal (the old top_exp >= -1074 cutoff returned 0.0); the long
    // mantissa below double-rounded to ...26 instead of ...25.
    assert_eq!(sscanf_lg(b"0xd.9214a4p-1078"), Some(f64::from_bits(1)));
    assert_eq!(
        sscanf_lg(b"0xc50666f113895db09d.7fec0424cec9p-1096"),
        Some(f64::from_bits(0x0003_1419_9BC4_4E25))
    );
}
