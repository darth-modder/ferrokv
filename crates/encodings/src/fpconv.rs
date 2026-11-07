//! Exact ports of Valkey 9.1.2 score formatting/parsing for zsets (ADR-0012 §2.1, §4).
//!
//! * `fpconv_dtoa`: port of `valkey-9.1.2 deps/fpconv/fpconv_dtoa.c:fpconv_dtoa` (Grisu, Florian Loitsch).
//! * `double2ll`, `d2string`, `string2d`: ports of `src/util.c` (same names).
//! * `strtod_span`: port of `valkey-9.1.2 src/valkey_strtod.c:valkey_strtod_n` over `ffc.h` with
//!   `FFC_PRESET_GENERAL | FFC_FORMAT_FLAG_ALLOW_LEADING_PLUS`: the outcome, the end
//!   pointer and the out-of-range value. Callers apply the `valkey-9.1.2 src/util.c:string2d` and
//!   `valkey-9.1.2 src/t_zset.c:zslParseRange` acceptance rules on top.
//! * `parse_score_range`: the numeric rule of `valkey-9.1.2 src/t_zset.c:zslParseRange` (int-encoded fast
//!   path excluded: step-1 callers pass the already-decoded bytes; `"42"` parses to 42.0
//!   either way).
//! * `parse_lex_range_item`: port of `valkey-9.1.2 src/t_zset.c:zslParseLexRangeItem`.
//! * `sscanf_lg`: the acceptance rule of `valkey-9.1.2 src/rdb.c:rdbLoadDoubleValue`'s `sscanf(buf, "%lg")`
//!   (leading whitespace and trailing garbage after a valid prefix; 253/254/255 are handled
//!   by the RDB framing in step 3, not here).
//!
//! Deviations from C (all byte-observable behavior preserved):
//! * No `errno`: [`strtod_span`] returns the outcome (`Ok` / `OutOfRange` / `Invalid`)
//!   instead of setting `ERANGE`/`EINVAL`.
//! * Decimal token values are parsed with Rust's correctly-rounded `f64` parser, which
//!   agrees with `ffc` (both round once, correctly). Overflow yields ±inf and underflow
//!   to zero yields ±0 with `OutOfRange`, exactly like `ffc`'s out-of-range value.
//! * `ld2string` (`LD_STR_AUTO`, `%.17Lg`) is NOT here: it lands in step 3 in the server
//!   crate (ADR-0012 §2.1).
//!
//! # Contract shared by every function
//! * Inputs are arbitrary bytes. Only ASCII matters; non-ASCII bytes never parse.
//! * `fpconv_dtoa` needs `dest.len() >= 24`.
#![allow(clippy::missing_safety_doc)]

// ---------------------------------------------------------------------------------------
// fpconv_dtoa (port of valkey-9.1.2 deps/fpconv/fpconv_dtoa.c:fpconv_dtoa)
// ---------------------------------------------------------------------------------------

const FRAC_MASK: u64 = 0x000F_FFFF_FFFF_FFFF;
const EXP_MASK: u64 = 0x7FF0_0000_0000_0000;
const HIDDEN_BIT: u64 = 0x0010_0000_0000_0000;
const SIGN_MASK: u64 = 0x8000_0000_0000_0000;
const EXP_BIAS: i32 = 1023 + 52;

// port of valkey-9.1.2 deps/fpconv/fpconv_dtoa.c:tens
const TENS: [u64; 20] = [
    10_000_000_000_000_000_000,
    1_000_000_000_000_000_000,
    100_000_000_000_000_000,
    10_000_000_000_000_000,
    1_000_000_000_000_000,
    100_000_000_000_000,
    10_000_000_000_000,
    1_000_000_000_000,
    100_000_000_000,
    10_000_000_000,
    1_000_000_000,
    100_000_000,
    10_000_000,
    1_000_000,
    100_000,
    10_000,
    1000,
    100,
    10,
    1,
];

#[derive(Clone, Copy)]
struct Fp {
    frac: u64,
    exp: i32,
}

// port of valkey-9.1.2 deps/fpconv/fpconv_powers.h:powers_ten
const POWERS_TEN: [(u64, i32); 87] = [
    (18054884314459144840, -1220),
    (13451937075301367670, -1193),
    (10022474136428063862, -1166),
    (14934650266808366570, -1140),
    (11127181549972568877, -1113),
    (16580792590934885855, -1087),
    (12353653155963782858, -1060),
    (18408377700990114895, -1034),
    (13715310171984221708, -1007),
    (10218702384817765436, -980),
    (15227053142812498563, -954),
    (11345038669416679861, -927),
    (16905424996341287883, -901),
    (12595523146049147757, -874),
    (9384396036005875287, -847),
    (13983839803942852151, -821),
    (10418772551374772303, -794),
    (15525180923007089351, -768),
    (11567161174868858868, -741),
    (17236413322193710309, -715),
    (12842128665889583758, -688),
    (9568131466127621947, -661),
    (14257626930069360058, -635),
    (10622759856335341974, -608),
    (15829145694278690180, -582),
    (11793632577567316726, -555),
    (17573882009934360870, -529),
    (13093562431584567480, -502),
    (9755464219737475723, -475),
    (14536774485912137811, -449),
    (10830740992659433045, -422),
    (16139061738043178685, -396),
    (12024538023802026127, -369),
    (17917957937422433684, -343),
    (13349918974505688015, -316),
    (9946464728195732843, -289),
    (14821387422376473014, -263),
    (11042794154864902060, -236),
    (16455045573212060422, -210),
    (12259964326927110867, -183),
    (18268770466636286478, -157),
    (13611294676837538539, -130),
    (10141204801825835212, -103),
    (15111572745182864684, -77),
    (11258999068426240000, -50),
    (16777216000000000000, -24),
    (12500000000000000000, 3),
    (9313225746154785156, 30),
    (13877787807814456755, 56),
    (10339757656912845936, 83),
    (15407439555097886824, 109),
    (11479437019748901445, 136),
    (17105694144590052135, 162),
    (12744735289059618216, 189),
    (9495567745759798747, 216),
    (14149498560666738074, 242),
    (10542197943230523224, 269),
    (15709099088952724970, 295),
    (11704190886730495818, 322),
    (17440603504673385349, 348),
    (12994262207056124023, 375),
    (9681479787123295682, 402),
    (14426529090290212157, 428),
    (10748601772107342003, 455),
    (16016664761464807395, 481),
    (11933345169920330789, 508),
    (17782069995880619868, 534),
    (13248674568444952270, 561),
    (9871031767461413346, 588),
    (14708983551653345445, 614),
    (10959046745042015199, 641),
    (16330252207878254650, 667),
    (12166986024289022870, 694),
    (18130221999122236476, 720),
    (13508068024458167312, 747),
    (10064294952495520794, 774),
    (14996968138956309548, 800),
    (11173611982879273257, 827),
    (16649979327439178909, 853),
    (12405201291620119593, 880),
    (9242595204427927429, 907),
    (13772540099066387757, 933),
    (10261342003245940623, 960),
    (15290591125556738113, 986),
    (11392378155556871081, 1013),
    (16975966327722178521, 1039),
    (12648080533535911531, 1066),
];

// port of valkey-9.1.2 deps/fpconv/fpconv_dtoa.c:get_dbits
fn get_dbits(d: f64) -> u64 {
    d.to_bits()
}

// port of valkey-9.1.2 deps/fpconv/fpconv_dtoa.c:build_fp
fn build_fp(d: f64) -> Fp {
    let bits = get_dbits(d);
    let mut fp = Fp {
        frac: bits & FRAC_MASK,
        exp: ((bits & EXP_MASK) >> 52) as i32,
    };
    if fp.exp != 0 {
        fp.frac += HIDDEN_BIT;
        fp.exp -= EXP_BIAS;
    } else {
        fp.exp = -EXP_BIAS + 1;
    }
    fp
}

// port of valkey-9.1.2 deps/fpconv/fpconv_dtoa.c:normalize
fn normalize(fp: &mut Fp) {
    while fp.frac & HIDDEN_BIT == 0 {
        fp.frac <<= 1;
        fp.exp -= 1;
    }
    let shift = 64 - 52 - 1;
    fp.frac <<= shift;
    fp.exp -= shift;
}

// port of valkey-9.1.2 deps/fpconv/fpconv_dtoa.c:get_normalized_boundaries
fn get_normalized_boundaries(fp: &Fp, lower: &mut Fp, upper: &mut Fp) {
    upper.frac = (fp.frac << 1) + 1;
    upper.exp = fp.exp - 1;

    while upper.frac & (HIDDEN_BIT << 1) == 0 {
        upper.frac <<= 1;
        upper.exp -= 1;
    }

    let u_shift = 64 - 52 - 2;
    upper.frac <<= u_shift;
    upper.exp -= u_shift;

    let l_shift = if fp.frac == HIDDEN_BIT { 2 } else { 1 };
    lower.frac = (fp.frac << l_shift) - 1;
    lower.exp = fp.exp - l_shift;

    lower.frac <<= lower.exp - upper.exp;
    lower.exp = upper.exp;
}

// port of valkey-9.1.2 deps/fpconv/fpconv_dtoa.c:multiply
fn multiply(a: &Fp, b: &Fp) -> Fp {
    const LO_MASK: u64 = 0x0000_0000_FFFF_FFFF;
    let ah_bl = (a.frac >> 32).wrapping_mul(b.frac & LO_MASK);
    let al_bh = (a.frac & LO_MASK).wrapping_mul(b.frac >> 32);
    let al_bl = (a.frac & LO_MASK).wrapping_mul(b.frac & LO_MASK);
    let ah_bh = (a.frac >> 32).wrapping_mul(b.frac >> 32);

    let mut tmp = (ah_bl & LO_MASK)
        .wrapping_add(al_bh & LO_MASK)
        .wrapping_add(al_bl >> 32);
    // round up
    tmp = tmp.wrapping_add(1 << 31);

    Fp {
        frac: ah_bh
            .wrapping_add(ah_bl >> 32)
            .wrapping_add(al_bh >> 32)
            .wrapping_add(tmp >> 32),
        exp: a.exp + b.exp + 64,
    }
}

// port of valkey-9.1.2 deps/fpconv/fpconv_dtoa.c:round_digit
fn round_digit(digits: &mut [u8], ndigits: usize, delta: u64, mut rem: u64, kappa: u64, frac: u64) {
    while rem < frac
        && delta.wrapping_sub(rem) >= kappa
        && (rem.wrapping_add(kappa) < frac
            || frac.wrapping_sub(rem) > rem.wrapping_add(kappa).wrapping_sub(frac))
    {
        digits[ndigits - 1] -= 1;
        rem = rem.wrapping_add(kappa);
    }
}

// port of valkey-9.1.2 deps/fpconv/fpconv_dtoa.c:generate_digits
fn generate_digits(fp: &Fp, upper: &Fp, lower: &Fp, digits: &mut [u8; 18], k: &mut i32) -> usize {
    let wfrac = upper.frac.wrapping_sub(fp.frac);
    let mut delta = upper.frac.wrapping_sub(lower.frac);

    let one_exp = upper.exp;
    debug_assert!(-one_exp >= 0 && -one_exp < 64);
    let one_frac = 1u64 << (-one_exp);

    let mut part1 = upper.frac >> (-one_exp);
    let mut part2 = upper.frac & (one_frac - 1);

    let mut idx = 0usize;
    let mut kappa = 10i32;
    // 1000000000: `for (divp = tens + 10; kappa > 0; divp++)`
    for divp in TENS.iter().skip(10) {
        let div = *divp;
        let digit = part1 / div;

        if digit != 0 || idx != 0 {
            digits[idx] = digit as u8 + b'0';
            idx += 1;
        }

        part1 -= digit * div;
        kappa -= 1;

        let tmp = (part1 << (-one_exp)).wrapping_add(part2);
        if tmp <= delta {
            *k += kappa;
            round_digit(&mut digits[..], idx, delta, tmp, div << (-one_exp), wfrac);
            return idx;
        }
        if kappa == 0 {
            break;
        }
    }

    // 10: `uint64_t *unit = tens + 18;`
    let mut unit_idx = 18usize;
    loop {
        part2 = part2.wrapping_mul(10);
        delta = delta.wrapping_mul(10);
        kappa -= 1;

        let digit = part2 >> (-one_exp);
        if digit != 0 || idx != 0 {
            digits[idx] = digit as u8 + b'0';
            idx += 1;
        }

        part2 &= one_frac - 1;
        if part2 < delta {
            *k += kappa;
            round_digit(
                &mut digits[..],
                idx,
                delta,
                part2,
                one_frac,
                wfrac.wrapping_mul(TENS[unit_idx]),
            );
            return idx;
        }

        unit_idx -= 1;
    }
}

// port of valkey-9.1.2 deps/fpconv/fpconv_powers.h:find_cachedpow10
fn find_cachedpow10(exp: i32, k: &mut i32) -> Fp {
    const ONE_LOG_TEN: f64 = 0.30102999566398114;
    const NPOWERS: i32 = 87;
    const STEPPOWERS: i32 = 8;
    const FIRSTPOWER: i32 = -348;
    const EXPMAX: i32 = -32;
    const EXPMIN: i32 = -60;

    let approx = (-(exp + NPOWERS) as f64 * ONE_LOG_TEN) as i32;
    let mut idx = (approx - FIRSTPOWER) / STEPPOWERS;

    loop {
        let current = exp + POWERS_TEN[idx as usize].1 + 64;
        if current < EXPMIN {
            idx += 1;
            continue;
        }
        if current > EXPMAX {
            idx -= 1;
            continue;
        }
        *k = FIRSTPOWER + idx * STEPPOWERS;
        let (frac, e) = POWERS_TEN[idx as usize];
        return Fp { frac, exp: e };
    }
}

// port of valkey-9.1.2 deps/fpconv/fpconv_dtoa.c:grisu2
fn grisu2(d: f64, digits: &mut [u8; 18], k: &mut i32) -> usize {
    let mut w = build_fp(d);

    let mut lower = Fp { frac: 0, exp: 0 };
    let mut upper = Fp { frac: 0, exp: 0 };
    get_normalized_boundaries(&w, &mut lower, &mut upper);

    normalize(&mut w);

    let mut ck = 0;
    let cp = find_cachedpow10(upper.exp, &mut ck);

    w = multiply(&w, &cp);
    upper = multiply(&upper, &cp);
    lower = multiply(&lower, &cp);

    lower.frac = lower.frac.wrapping_add(1);
    upper.frac = upper.frac.wrapping_sub(1);

    *k = -ck;

    generate_digits(&w, &upper, &lower, digits, k)
}

// port of valkey-9.1.2 deps/fpconv/fpconv_dtoa.c:emit_digits
fn emit_digits(digits: &[u8], ndigits: usize, dest: &mut [u8], mut k: i32, neg: bool) -> usize {
    // saturating: k + ndigits - 1 is tiny for finite doubles (i32::MIN is
    // unreachable), but abs() would panic in debug on i32::MIN.
    let exp = (k + ndigits as i32 - 1).saturating_abs();

    // write plain integer
    if k >= 0 && (exp < (ndigits as i32 + 7)) {
        dest[..ndigits].copy_from_slice(&digits[..ndigits]);
        dest[ndigits..ndigits + k as usize].fill(b'0');
        return ndigits + k as usize;
    }

    // write decimal w/o scientific notation
    if k < 0 && (k > -7 || exp < 4) {
        let offset = ndigits as i32 - (-k);
        // fp < 1.0 -> write leading zero
        if offset <= 0 {
            let offset = (-offset) as usize;
            dest[0] = b'0';
            dest[1] = b'.';
            dest[2..2 + offset].fill(b'0');
            dest[2 + offset..2 + offset + ndigits].copy_from_slice(&digits[..ndigits]);
            return ndigits + 2 + offset;
        // fp > 1.0
        } else {
            let offset = offset as usize;
            dest[..offset].copy_from_slice(&digits[..offset]);
            dest[offset] = b'.';
            dest[offset + 1..offset + 1 + ndigits - offset]
                .copy_from_slice(&digits[offset..ndigits]);
            return ndigits + 1;
        }
    }

    // write decimal w/ scientific notation
    let ndigits = ndigits.min(18 - neg as usize);

    let mut idx = 0;
    dest[idx] = digits[0];
    idx += 1;

    if ndigits > 1 {
        dest[idx] = b'.';
        idx += 1;
        dest[idx..idx + ndigits - 1].copy_from_slice(&digits[1..ndigits]);
        idx += ndigits - 1;
    }

    dest[idx] = b'e';
    idx += 1;

    let sign = if k + ndigits as i32 - 1 < 0 {
        b'-'
    } else {
        b'+'
    };
    dest[idx] = sign;
    idx += 1;

    let mut exp = exp;
    let mut cent = 0;

    if exp > 99 {
        cent = exp / 100;
        dest[idx] = cent as u8 + b'0';
        idx += 1;
        exp -= cent * 100;
    }
    if exp > 9 {
        let dec = exp / 10;
        dest[idx] = dec as u8 + b'0';
        idx += 1;
        exp -= dec * 10;
    } else if cent != 0 {
        dest[idx] = b'0';
        idx += 1;
    }

    dest[idx] = (exp % 10) as u8 + b'0';
    idx += 1;

    let _ = &mut k;
    idx
}

// port of valkey-9.1.2 deps/fpconv/fpconv_dtoa.c:filter_special
// Returns the length written, or 0 when `d` is a normal value.
fn filter_special(d: f64, dest: &mut [u8]) -> usize {
    if d == 0.0 {
        dest[0] = b'0';
        return 1;
    }

    let bits = get_dbits(d);
    let nan = (bits & EXP_MASK) == EXP_MASK;
    if !nan {
        return 0;
    }

    if bits & FRAC_MASK != 0 {
        dest[0] = b'n';
        dest[1] = b'a';
        dest[2] = b'n';
    } else {
        dest[0] = b'i';
        dest[1] = b'n';
        dest[2] = b'f';
    }
    3
}

/// Port of `valkey-9.1.2 deps/fpconv/fpconv_dtoa.c:fpconv_dtoa`.
///
/// Writes the shortest string that round-trips to `d` into `dest` and returns the
/// number of bytes written. `dest` must hold at least 32 bytes (24 per the C
/// signature, plus margin: a negative 17-digit plain integer takes 25).
pub fn fpconv_dtoa(d: f64, dest: &mut [u8]) -> usize {
    assert!(dest.len() >= 32);
    let mut digits = [0u8; 18];

    let mut str_len = 0usize;
    let neg = get_dbits(d) & SIGN_MASK != 0;
    if neg {
        dest[0] = b'-';
        str_len += 1;
    }

    let spec = filter_special(d, &mut dest[str_len..]);
    if spec != 0 {
        return str_len + spec;
    }

    let mut k = 0i32;
    let ndigits = grisu2(d, &mut digits, &mut k);

    str_len += emit_digits(&digits, ndigits, &mut dest[str_len..], k, neg);

    str_len
}

/// Convenience wrapper: the `fpconv_dtoa` output as a `String`.
pub fn fpconv_dtoa_string(d: f64) -> String {
    let mut dest = [0u8; 32];
    let n = fpconv_dtoa(d, &mut dest);
    String::from_utf8(dest[..n].to_vec()).expect("fpconv_dtoa emits ASCII")
}

// ---------------------------------------------------------------------------------------
// ll2string / double2ll / d2string (ports of src/util.c)
// ---------------------------------------------------------------------------------------

// port of valkey-9.1.2 src/util.c:digits10
fn digits10(v: u64) -> u32 {
    if v < 10 {
        return 1;
    }
    if v < 100 {
        return 2;
    }
    if v < 1000 {
        return 3;
    }
    if v < 1_000_000_000_000 {
        if v < 100_000_000 {
            if v < 1_000_000 {
                if v < 10_000 {
                    return 4;
                }
                return 5 + (v >= 100_000) as u32;
            }
            return 7 + (v >= 10_000_000) as u32;
        }
        if v < 10_000_000_000 {
            return 9 + (v >= 1_000_000_000) as u32;
        }
        return 11 + (v >= 100_000_000_000) as u32;
    }
    12 + digits10(v / 1_000_000_000_000)
}

// port of valkey-9.1.2 src/util.c:ull2string (writes into `dst`, returns length or 0)
fn ull2string(dst: &mut [u8], mut value: u64) -> usize {
    const DIGITS: &[u8; 200] = b"0001020304050607080910111213141516171819\
        2021222324252627282930313233343536373839\
        4041424344454647484950515253545556575859\
        6061626364656667686970717273747576777879\
        8081828384858687888990919293949596979899";

    let length = digits10(value) as usize;
    if length >= dst.len() {
        if !dst.is_empty() {
            dst[0] = 0;
        }
        return 0;
    }

    let mut next = length - 1;
    dst[next + 1] = 0;
    while value >= 100 {
        let i = (value % 100) as usize * 2;
        value /= 100;
        dst[next - 1..next + 1].copy_from_slice(&DIGITS[i..i + 2]);
        next -= 2;
    }

    if value < 10 {
        dst[next] = b'0' + value as u8;
    } else {
        let i = value as usize * 2;
        dst[next - 1..next + 1].copy_from_slice(&DIGITS[i..i + 2]);
    }
    length
}

// port of valkey-9.1.2 src/util.c:ll2string (writes into `dst`, returns length or 0)
fn ll2string(dst: &mut [u8], svalue: i64) -> usize {
    let (value, negative) = if svalue < 0 {
        if svalue == i64::MIN {
            (i64::MAX as u64 + 1, true)
        } else {
            ((-svalue) as u64, true)
        }
    } else {
        (svalue as u64, false)
    };
    if negative {
        if dst.len() < 2 {
            if !dst.is_empty() {
                dst[0] = 0;
            }
            return 0;
        }
        dst[0] = b'-';
        let n = ull2string(&mut dst[1..], value);
        if n == 0 {
            return 0;
        }
        return n + 1;
    }
    ull2string(dst, value)
}

/// Port of `valkey-9.1.2 src/util.c:double2ll`.
///
/// Returns the `long long` when `d` is exactly representable, else `None`.
pub fn double2ll(d: f64) -> Option<i64> {
    if d < -((i64::MAX as f64) / 2.0) || d > (i64::MAX as f64) / 2.0 {
        return None;
    }
    // SAFETY-free: the range check above keeps the cast in bounds.
    let ll = d as i64;
    if ll as f64 == d { Some(ll) } else { None }
}

/// Port of `valkey-9.1.2 src/util.c:d2string`.
///
/// Score reply text: nan → ±inf → −0/0 → integer when `double2ll` applies →
/// `fpconv_dtoa`. Never fails; the longest output (a 19-char integer or a 24-char
/// dtoa) fits any caller buffer the C code sizings rely on.
pub fn d2string(value: f64) -> String {
    if value.is_nan() {
        return "nan".to_string();
    }
    if value.is_infinite() {
        if value < 0.0 {
            return "-inf".to_string();
        }
        return "inf".to_string();
    }
    if value == 0.0 {
        if (1.0 / value) < 0.0 {
            return "-0".to_string();
        }
        return "0".to_string();
    }
    if let Some(lvalue) = double2ll(value) {
        // Integer printing is much faster (port of valkey-9.1.2 src/util.c:d2string fast path).
        let mut buf = [0u8; 32];
        let n = ll2string(&mut buf, lvalue);
        debug_assert!(n > 0);
        return String::from_utf8(buf[..n].to_vec()).expect("ll2string emits ASCII");
    }
    fpconv_dtoa_string(value)
}

// ---------------------------------------------------------------------------------------
// valkey_strtod_n (port of valkey-9.1.2 src/valkey_strtod.c:valkey_strtod_n over
// valkey-9.1.2 deps/fast_float/ffc.h GENERAL | ALLOW_LEADING_PLUS)
// ---------------------------------------------------------------------------------------

/// Outcome of [`strtod_span`], mirroring the `errno` contract of `valkey_strtod_n`:
/// `Ok` (errno 0), `OutOfRange` (errno `ERANGE`), `Invalid` (errno `EINVAL`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StrtodOutcome {
    Ok,
    OutOfRange,
    Invalid,
}

fn is_space(b: u8) -> bool {
    // C locale isspace: space \t \n \v \f \r (port of valkey-9.1.2 deps/fast_float/ffc.h:ffc_is_space use in from_chars).
    matches!(b, b' ' | b'\t' | b'\n' | 0x0b | b'\x0c' | b'\r')
}

fn is_digit(b: u8) -> bool {
    b.is_ascii_digit()
}

fn lower3(s: &[u8]) -> Option<[u8; 3]> {
    if s.len() < 3 {
        return None;
    }
    Some([
        s[0].to_ascii_lowercase(),
        s[1].to_ascii_lowercase(),
        s[2].to_ascii_lowercase(),
    ])
}

// port of valkey-9.1.2 deps/fast_float/ffc.h:ffc_parse_infnan (double only)
fn parse_infnan(s: &[u8]) -> (f64, usize, StrtodOutcome) {
    let mut i = 0;
    let minus = !s.is_empty() && s[0] == b'-';
    if !s.is_empty() && (s[0] == b'-' || s[0] == b'+') {
        i += 1;
    }
    if s.len() - i >= 3 {
        if lower3(&s[i..]) == Some(*b"nan") {
            let mut j = i + 3;
            // nan(n-char-seq-opt): '(' alnum* ')' (port of the scan loop in
            // valkey-9.1.2 deps/fast_float/ffc.h:ffc_parse_infnan).
            if j < s.len() && s[j] == b'(' {
                let mut k = j + 1;
                loop {
                    if k >= s.len() {
                        break;
                    }
                    if s[k] == b')' {
                        j = k + 1;
                        break;
                    }
                    if !(s[k].is_ascii_alphanumeric() || s[k] == b'_') {
                        break;
                    }
                    k += 1;
                }
            }
            return (
                if minus { -f64::NAN } else { f64::NAN },
                j,
                StrtodOutcome::Ok,
            );
        }
        if lower3(&s[i..]) == Some(*b"inf") {
            let mut j = i + 3;
            // "infinity": 8 chars when the tail matches (port of the infinity check in
            // valkey-9.1.2 deps/fast_float/ffc.h:ffc_parse_infnan).
            if s.len() - i >= 8
                && s[i + 3].eq_ignore_ascii_case(&b'i')
                && s[i + 4].eq_ignore_ascii_case(&b'n')
                && s[i + 5].eq_ignore_ascii_case(&b'i')
                && s[i + 6].eq_ignore_ascii_case(&b't')
                && s[i + 7].eq_ignore_ascii_case(&b'y')
            {
                j = i + 8;
            }
            return (
                if minus {
                    f64::NEG_INFINITY
                } else {
                    f64::INFINITY
                },
                j,
                StrtodOutcome::Ok,
            );
        }
    }
    (0.0, 0, StrtodOutcome::Invalid)
}

/// Port of `valkey-9.1.2 src/valkey_strtod.c:valkey_strtod_n` (with `errno` folded into
/// the returned [`StrtodOutcome`).
///
/// Returns `(value, consumed, outcome)`: `consumed` is the `endptr - str` offset and
/// `value` is `ffc`'s value, including the out-of-range value (±inf on overflow, ±0 on
/// underflow to zero). On `Invalid` the value is 0.0 and `consumed` is 0.
pub fn strtod_span(s: &[u8]) -> (f64, usize, StrtodOutcome) {
    if s.is_empty() {
        return (0.0, 0, StrtodOutcome::Invalid);
    }
    let mut i = 0;
    if s[0] == b'-' || s[0] == b'+' {
        i += 1;
        if i >= s.len() {
            // Sign with nothing after it: number parse fails, infnan fails.
            return (0.0, 0, StrtodOutcome::Invalid);
        }
        if !is_digit(s[i]) && s[i] != b'.' {
            // Not a number start: ffc falls through to infnan on the whole input.
            return parse_infnan(s);
        }
    }

    let int_start = i;
    while i < s.len() && is_digit(s[i]) {
        i += 1;
    }
    let int_digits = i - int_start;
    let mut frac_digits = 0;
    let mut frac_start = i;
    if i < s.len() && s[i] == b'.' {
        i += 1;
        frac_start = i;
        while i < s.len() && is_digit(s[i]) {
            i += 1;
        }
        frac_digits = i - frac_start;
    }
    if int_digits == 0 && frac_digits == 0 {
        // No digits at all (covers ".", "+.", "e5", ...): ffc tries infnan.
        return parse_infnan(s);
    }
    // All-zero mantissa (e.g. "0e400"): ffc computes exactly zero with outcome OK,
    // whatever the exponent says.
    let mantissa_nonzero = s[int_start..int_start + int_digits]
        .iter()
        .chain(s[frac_start..frac_start + frac_digits].iter())
        .any(|&b| b != b'0');
    // Explicit exponent: consumed only with at least one digit (port of the FIXED
    // fallback `p = location_of_e` in valkey-9.1.2 deps/fast_float/ffc.h:ffc_parse_number_string).
    if i < s.len() && (s[i] == b'e' || s[i] == b'E') {
        let mut j = i + 1;
        if j < s.len() && (s[j] == b'-' || s[j] == b'+') {
            j += 1;
        }
        if j < s.len() && is_digit(s[j]) {
            j += 1;
            while j < s.len() && is_digit(s[j]) {
                j += 1;
            }
            i = j;
        }
    }

    let token = &s[..i];
    debug_assert!(!token.is_empty());
    if !mantissa_nonzero {
        // Like ffc: only '-' makes a negative zero.
        let negative = !s.is_empty() && s[0] == b'-';
        return (if negative { -0.0 } else { 0.0 }, i, StrtodOutcome::Ok);
    }
    // Both ffc and Rust round the decimal token once, correctly.
    let text = core::str::from_utf8(token).expect("strtod token is ASCII");
    let value: f64 = match text.parse() {
        Ok(v) => v,
        // Rust rejects what ffc accepts nowhere: the token grammar above is a subset
        // of Rust's float grammar, so this is unreachable; map it like ffc's invalid.
        Err(_) => return (0.0, 0, StrtodOutcome::Invalid),
    };
    if value.is_infinite() {
        // Finite decimal token overflowing to infinity: ffc OUT_OF_RANGE with ±inf.
        return (value, i, StrtodOutcome::OutOfRange);
    }
    if value == 0.0 {
        // Nonzero decimal token rounding to zero: ffc OUT_OF_RANGE with ±0.
        return (value, i, StrtodOutcome::OutOfRange);
    }
    (value, i, StrtodOutcome::Ok)
}

/// Port of `valkey-9.1.2 src/util.c:string2d`.
///
/// Strict full-string parse: rejects empty input, leading space, partial parses, NaN,
/// and the `ERANGE` overflow and underflow-to-zero cases.
pub fn string2d(s: &[u8]) -> Option<f64> {
    if s.is_empty() || is_space(s[0]) {
        return None;
    }
    let (v, consumed, outcome) = strtod_span(s);
    if consumed != s.len() {
        return None;
    }
    match outcome {
        StrtodOutcome::Invalid => None,
        StrtodOutcome::OutOfRange => None,
        StrtodOutcome::Ok if v.is_nan() => None,
        StrtodOutcome::Ok => Some(v),
    }
}

// ---------------------------------------------------------------------------------------
// zslParseRange numeric rule + zslParseLexRangeItem (ports of t_zset.c)
// ---------------------------------------------------------------------------------------

/// Score range bound spec (port of valkey-9.1.2 src/server.h:zrangespec as used by
/// valkey-9.1.2 src/t_zset.c:zslParseRange).
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ScoreRange {
    pub min: f64,
    pub max: f64,
    pub minex: bool,
    pub maxex: bool,
}

fn parse_range_end(s: &[u8]) -> Option<(f64, bool)> {
    let (body, ex) = match s.first() {
        Some(&b'(') => (&s[1..], true),
        _ => (s, false),
    };
    let (v, consumed, _) = strtod_span(body);
    // Port of valkey-9.1.2 src/util.c:string2d (`eptr[0] != '\0'` → C_ERR): the byte
    // where the parse stopped must be NUL. An embedded NUL ends the parse (accepted, like C); the sds terminator
    // ends it at the span end.
    let at = s.len() - body.len() + consumed;
    let is_nul = s.get(at) == Some(&0) || at == s.len();
    if !is_nul || v.is_nan() {
        return None;
    }
    Some((v, ex))
}

/// Port of the numeric rule of `valkey-9.1.2 src/t_zset.c:zslParseRange`.
///
/// `""` and `"("` parse as 0 (the sds NUL terminates the empty `valkey_strtod_n` span,
/// so `eptr[0] == '\0'`); `1e400`/`1e-400` keep ffc's value; an embedded NUL ends the
/// parse and is accepted (it is the `eptr[0] == '\0'` byte); a leading space is
/// rejected (ffc never skips it and the stop byte is not NUL).
pub fn parse_score_range(min: &[u8], max: &[u8]) -> Option<ScoreRange> {
    let (lo, minex) = parse_range_end(min)?;
    let (hi, maxex) = parse_range_end(max)?;
    Some(ScoreRange {
        min: lo,
        max: hi,
        minex,
        maxex,
    })
}

/// Lex range endpoint (port of valkey-9.1.2 src/server.h:zlexrangespec sentinels
/// `shared.minstring` / `shared.maxstring`, which compare below/above every member).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LexBound<'a> {
    NegInf,
    PosInf,
    Member(&'a [u8]),
}

/// Port of `valkey-9.1.2 src/t_zset.c:zslParseLexRangeItem`.
///
/// Returns the bound and whether it is exclusive. Only `(`/`[` with any (possibly
/// empty) tail and the exact single bytes `-`/`+` are valid. Like C (which only
/// checks `c[1] != '\0'`), a `+`/`-` followed by a NUL accepts the sentinel:
/// the NUL ends the C string there, so trailing bytes are ignored.
pub fn parse_lex_range_item(item: &[u8]) -> Option<(LexBound<'_>, bool)> {
    let (&first, rest) = item.split_first()?;
    let rest_is_nul_terminated = rest.first().is_none_or(|&b| b == 0);
    match first {
        b'+' if rest_is_nul_terminated => Some((LexBound::PosInf, true)),
        b'-' if rest_is_nul_terminated => Some((LexBound::NegInf, true)),
        b'(' => Some((LexBound::Member(rest), true)),
        b'[' => Some((LexBound::Member(rest), false)),
        _ => None,
    }
}

// ---------------------------------------------------------------------------------------
// rdbLoadDoubleValue acceptance (port of the sscanf("%lg") rule in
// valkey-9.1.2 src/rdb.c:rdbLoadDoubleValue)
// ---------------------------------------------------------------------------------------

/// Outcome of the legacy-RDB zset score rule (`sscanf(buf, "%lg", val)` in
/// `valkey-9.1.2 src/rdb.c:rdbLoadDoubleValue`). See [`sscanf_lg_verdict`].
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum SscanfVerdict {
    /// A numeric value converted (`sscanf` returns 1).
    Value(f64),
    /// No conversion (`sscanf` returns 0 or EOF).
    NoConversion,
    /// A valid mantissa, an exponent marker, an optional sign, and then no ASCII
    /// digit or the end of input. libc versions disagree on this class.
    DanglingExponent,
}

impl SscanfVerdict {
    /// Apply the leading sign to a converted magnitude; other outcomes pass through.
    fn with_sign(self, negval: f64) -> Self {
        match self {
            SscanfVerdict::Value(v) => SscanfVerdict::Value(negval * v),
            other => other,
        }
    }
}

/// Classify `s` with the `sscanf(buf, "%lg", val)` rule of
/// `valkey-9.1.2 src/rdb.c:rdbLoadDoubleValue`.
///
/// Leading whitespace is skipped and trailing garbage after a valid prefix is allowed;
/// hex floats, `inf`/`infinity` and `nan` follow the libc `strtod` spelling.
///
/// [`SscanfVerdict::DanglingExponent`] (class D) is an optional sign and one of:
/// a valid decimal mantissa (≥ 1 digit, optional `.`) followed by `e`/`E`, or a
/// valid hex mantissa (`0x`/`0X`, ≥ 1 hex digit, optional `.`) followed by `p`/`P`;
/// then an optional `+`/`-`; then not an ASCII digit or the end of input.
///
/// Exclusion: dangling-exponent strings in legacy RDB zset scores: libc-dependent
/// in Valkey, FerroKV pins reject; unreachable from Valkey-written RDBs.
pub fn sscanf_lg_verdict(s: &[u8]) -> SscanfVerdict {
    let mut i = 0;
    while i < s.len() && is_space(s[i]) {
        i += 1;
    }
    if i >= s.len() {
        return SscanfVerdict::NoConversion;
    }
    // Sign (a bare sign, or sign + spaces, is no conversion).
    let neg = s[i] == b'-';
    if s[i] == b'-' || s[i] == b'+' {
        i += 1;
        if i >= s.len() {
            return SscanfVerdict::NoConversion;
        }
    }
    let rest = &s[i..];
    // inf: "inf" (case-insensitive); a following 'i' commits to "infinity".
    if rest.len() >= 3
        && rest[0].eq_ignore_ascii_case(&b'i')
        && rest[1].eq_ignore_ascii_case(&b'n')
        && rest[2].eq_ignore_ascii_case(&b'f')
    {
        let mut k = 3;
        if rest.len() > 3 && rest[3].eq_ignore_ascii_case(&b'i') {
            // Committed to "infinity": all 8 chars required (else no conversion).
            if rest.len() < 8
                || !rest[4].eq_ignore_ascii_case(&b'n')
                || !rest[5].eq_ignore_ascii_case(&b'i')
                || !rest[6].eq_ignore_ascii_case(&b't')
                || !rest[7].eq_ignore_ascii_case(&b'y')
            {
                return SscanfVerdict::NoConversion;
            }
            k = 8;
        }
        let _ = k;
        return SscanfVerdict::Value(if neg {
            f64::NEG_INFINITY
        } else {
            f64::INFINITY
        });
    }
    // nan: "nan" (case-insensitive); a following '(' commits to "nan(...)".
    if rest.len() >= 3
        && rest[0].eq_ignore_ascii_case(&b'n')
        && rest[1].eq_ignore_ascii_case(&b'a')
        && rest[2].eq_ignore_ascii_case(&b'n')
    {
        if rest.len() > 3 && rest[3] == b'(' {
            // Committed to nan(n-char-seq): alnum* then ')' required.
            let mut k = 4;
            while k < rest.len() && (rest[k].is_ascii_alphanumeric() || rest[k] == b'_') {
                k += 1;
            }
            if k >= rest.len() || rest[k] != b')' {
                return SscanfVerdict::NoConversion;
            }
        }
        return SscanfVerdict::Value(if neg { -f64::NAN } else { f64::NAN });
    }
    let negval = if neg { -1.0 } else { 1.0 };
    // Hex float: 0x hex-digits [. hex-digits] [p [sign] digits]. A present 'p'
    // commits to a full binary exponent (else no conversion).
    if rest.len() >= 2 && rest[0] == b'0' && (rest[1] == b'x' || rest[1] == b'X') {
        return sscanf_hex_verdict(rest).with_sign(negval);
    }
    // Decimal: int digits [. frac digits] | '.' frac digits (≥1 digit), then an
    // optional exponent; a present 'e' commits to [sign] digits.
    let mut k = 0;
    while k < rest.len() && rest[k].is_ascii_digit() {
        k += 1;
    }
    let int_digits = k;
    let mut frac_digits = 0;
    if k < rest.len() && rest[k] == b'.' {
        let mut j = k + 1;
        while j < rest.len() && rest[j].is_ascii_digit() {
            j += 1;
        }
        frac_digits = j - (k + 1);
        // "5." keeps the dot as trailing garbage; ".", "5.e" need frac digits.
        if frac_digits > 0 || int_digits > 0 {
            k = j;
        }
    }
    if int_digits == 0 && frac_digits == 0 {
        return SscanfVerdict::NoConversion;
    }
    if k < rest.len() && (rest[k] == b'e' || rest[k] == b'E') {
        let mut j = k + 1;
        if j < rest.len() && (rest[j] == b'-' || rest[j] == b'+') {
            j += 1;
        }
        let dstart = j;
        while j < rest.len() && rest[j].is_ascii_digit() {
            j += 1;
        }
        if j == dstart {
            // A present 'e' commits to [sign] digits. FerroKV pins reject (the
            // strict scanf reading), but some libc versions accept the mantissa
            // prefix, so report the class instead of assuming one reading.
            return SscanfVerdict::DanglingExponent;
        }
        k = j;
    }
    let token = core::str::from_utf8(&rest[..k]).expect("sscanf token is ASCII");
    // All-zero mantissa (e.g. "0E+1") is exactly zero; otherwise the token is a
    // strict Rust float (same grammar ffc accepts, correctly rounded once).
    let mantissa_nonzero = rest[..k]
        .iter()
        .filter(|b| b.is_ascii_digit())
        .any(|&b| b != b'0');
    if !mantissa_nonzero {
        return SscanfVerdict::Value(if neg { -0.0 } else { 0.0 });
    }
    match token.parse::<f64>() {
        Ok(v) => {
            debug_assert!(!v.is_nan());
            SscanfVerdict::Value(if neg { -v } else { v })
        }
        Err(_) => SscanfVerdict::NoConversion,
    }
}

/// Port of the `sscanf(buf, "%lg", val)` acceptance rule in
/// `valkey-9.1.2 src/rdb.c:rdbLoadDoubleValue`.
///
/// Leading whitespace is skipped and trailing garbage after a valid prefix is allowed;
/// hex floats, `inf`/`infinity` and `nan` follow the libc `strtod` spelling. Returns
/// `None` exactly when `sscanf` would return a value other than 1. (The 253/254/255
/// single-byte nan/±inf codes are RDB framing handled by the loader in step 3.)
///
/// This wrapper keeps the historical strict reading: a dangling exponent
/// ([`SscanfVerdict::DanglingExponent`]) returns `None`. Use [`sscanf_lg_verdict`]
/// when the class itself matters. That class is version-dependent across libc builds
/// (some accept the mantissa prefix), so it is not accurate to call rejection a glibc
/// guarantee. The oracle `parse_parity` fixed-forms section plus the long random-hex
/// fuzz check this port against the host libc; the harness itself is
/// `cfg(all(not(windows), not(miri)))` and there is no Windows CI coverage for it
/// (see `check_zsl_span0.sh`, which runs everywhere, vs the oracle tests, which do not).
///
/// Exclusion: dangling-exponent strings in legacy RDB zset scores: libc-dependent
/// in Valkey, FerroKV pins reject; unreachable from Valkey-written RDBs.
pub fn sscanf_lg(s: &[u8]) -> Option<f64> {
    match sscanf_lg_verdict(s) {
        SscanfVerdict::Value(v) => Some(v),
        SscanfVerdict::NoConversion | SscanfVerdict::DanglingExponent => None,
    }
}

// Parse a libc-hex-float prefix: 0x hex-digits [. hex-digits] [p [sign] digits].
// NoConversion when there is no hex digit (libc: no conversion).
fn sscanf_hex_verdict(s: &[u8]) -> SscanfVerdict {
    debug_assert!(s.len() >= 2 && s[0] == b'0' && (s[1] == b'x' || s[1] == b'X'));
    let mut i = 2;
    let int_start = i;
    while i < s.len() && s[i].is_ascii_hexdigit() {
        i += 1;
    }
    let int_digits = i - int_start;
    let mut frac_digits = 0;
    if i < s.len() && s[i] == b'.' {
        // The '.' is only part of the subject sequence with hex digits around it;
        // "0x.1" is valid, "0x." alone is not a conversion... but "0x1." hmm:
        // glibc accepts "0x1." (trailing dot, no frac digits) as 1.0.
        let mut j = i + 1;
        while j < s.len() && s[j].is_ascii_hexdigit() {
            j += 1;
        }
        if j - (i + 1) > 0 || int_digits > 0 {
            frac_digits = j - (i + 1);
            i = j;
        }
        // Else the '.' is trailing garbage: subject ends before it.
    }
    if int_digits == 0 && frac_digits == 0 {
        return SscanfVerdict::NoConversion;
    }
    // Optional binary exponent.
    let mut exp2: i32 = 0;
    if i < s.len() && (s[i] == b'p' || s[i] == b'P') {
        let mut j = i + 1;
        let eneg = if j < s.len() && (s[j] == b'-' || s[j] == b'+') {
            let n = s[j] == b'-';
            j += 1;
            n
        } else {
            false
        };
        let dstart = j;
        while j < s.len() && s[j].is_ascii_digit() {
            j += 1;
        }
        if j > dstart {
            let mut e: i32 = 0;
            for &b in &s[dstart..j] {
                e = e.saturating_mul(10).saturating_add((b - b'0') as i32);
            }
            exp2 = if eneg { -e } else { e };
            i = j;
        } else {
            // A present 'p' commits to [sign] digits. FerroKV pins reject, but some
            // libc versions accept the mantissa prefix (see sscanf_lg_verdict).
            return SscanfVerdict::DanglingExponent;
        }
    }
    let _ = i;
    SscanfVerdict::Value(hex_mantissa_to_f64(
        &s[int_start..int_start + int_digits],
        if frac_digits > 0 {
            // frac starts after the '.'; recompute: int part end + 1.
            &s[int_start + int_digits + 1..int_start + int_digits + 1 + frac_digits]
        } else {
            &[]
        },
        exp2,
    ))
}

// Exact hex-float value with a single round-to-nearest-even to f64.
fn hex_mantissa_to_f64(int_hex: &[u8], frac_hex: &[u8], exp2: i32) -> f64 {
    let hex_val = |b: u8| (b as char).to_digit(16).unwrap() as u8;
    // Bit position of the top set bit of a nonzero hex digit.
    let top_of = |v: u8| -> i64 {
        debug_assert!((1..16).contains(&v));
        if v >= 8 {
            3
        } else if v >= 4 {
            2
        } else if v >= 2 {
            1
        } else {
            0
        }
    };
    // 2^first_bit_exp is the value of the highest set bit of the mantissa.
    let mut first_bit_exp: i64 = 0;
    let mut found = false;
    let mut digits: [u8; 16] = [0; 16];
    let mut nd = 0usize;
    let mut sticky = false;
    for (idx, &b) in int_hex.iter().chain(frac_hex.iter()).enumerate() {
        let v = hex_val(b);
        let is_int = idx < int_hex.len();
        if !found {
            if v == 0 {
                continue;
            }
            found = true;
            if is_int {
                first_bit_exp = ((int_hex.len() - 1 - idx) as i64) * 4 + top_of(v);
            } else {
                let fidx = idx - int_hex.len();
                first_bit_exp = -((fidx as i64 + 1) * 4 - top_of(v));
            }
        }
        if nd < 16 {
            digits[nd] = v;
            nd += 1;
        } else if v != 0 {
            sticky = true;
        }
    }
    if !found {
        return 0.0;
    }
    // mantissa value: digits as a 64-bit int (nd <= 16 hex digits).
    let mut m: u64 = 0;
    for &d in &digits[..nd] {
        m = (m << 4) | d as u64;
    }
    // value = m * 2^e, where the top bit of m is worth 2^first_bit_exp.
    let bitlen = 64 - m.leading_zeros() as i64;
    let mut e = first_bit_exp - (bitlen - 1) + exp2 as i64;
    // Now value = m * 2^e with m < 2^64, rounded once below (M2): the old code
    // first rounded m to 53 bits and then rounded *again* when shifting into
    // the subnormal field, and it cut off at top_exp >= -1074, returning 0.0
    // for values in [2^-1075, 2^-1074) that round up to the least subnormal.
    let top_exp = e + bitlen - 1;
    if top_exp > 1023 {
        return f64::INFINITY;
    }
    if top_exp >= -1022 {
        // Normal: drop the top bit, shift the rest into the 52-bit field. The
        // single round-to-nearest-even uses the true bit length: nd*4 would
        // over-round when the top hex digit holds fewer than 4 bits.
        // (This arm returns, so rounding here never feeds the subnormal arm.)
        let bitlen = 64 - m.leading_zeros() as i64;
        if bitlen > 53 {
            let drop = (bitlen - 53) as u32;
            let half = 1u64 << (drop - 1);
            let mask = (1u64 << drop) - 1;
            let tail = m & mask;
            m >>= drop;
            e += drop as i64;
            if tail > half || (tail == half && (sticky || (m & 1) == 1)) {
                m += 1;
                if m == (1u64 << 53) {
                    m >>= 1;
                    e += 1;
                }
            }
        }
        let bitlen = 64 - m.leading_zeros() as i64;
        let top_exp = e + bitlen - 1;
        let field = (m & ((1u64 << (bitlen - 1)) - 1)) << (52 - (bitlen - 1));
        let exp_bits = ((top_exp + 1023) as u64) << 52;
        return f64::from_bits(exp_bits | field);
    }
    if top_exp < -1075 {
        // Below half the least subnormal: rounds to zero.
        return 0.0;
    }
    // Subnormal: the field is round(m * 2^(e+1074)), a single
    // round-to-nearest-even at the final precision (the sticky bit carries the
    // hex digits past the first 16). u128 so no shift overflows: with
    // top_exp in [-1075, -1023] and bitlen <= 64, scale lies in [-64, 51].
    let scale = e + 1074;
    if scale >= 0 {
        let field = (m as u128) << (scale as u32);
        if field >= (1u128 << 52) {
            // Rounded up into the smallest normal (only from top_exp == -1023
            // with a full round-up; stay total rather than wrap to 0).
            return f64::from_bits((1023u64 - 1022) << 52);
        }
        return f64::from_bits(field as u64);
    }
    let shift = (-scale) as u32;
    let half = 1u128 << (shift - 1);
    let mask = (1u128 << shift) - 1;
    let tail = (m as u128) & mask;
    let mut kept = (m as u128) >> shift;
    if tail > half || (tail == half && (sticky || (kept & 1) == 1)) {
        kept += 1;
    }
    if kept >= (1u128 << 52) {
        // Rounded up into the smallest normal (-1022, zero field).
        return f64::from_bits((1023u64 - 1022) << 52);
    }
    f64::from_bits(kept as u64)
}

#[cfg(test)]
#[path = "fpconv_tests.rs"]
mod tests;
