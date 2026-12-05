/*!
 * The text form of `Float64`, `Float32`, and `BFloat16` values, as the engine writes
 * and reads it.
 *
 * Writing produces the shortest decimal that reads back as the same value (for a
 * `Float32` or `BFloat16`, the same `f32`), laid out like JavaScript's
 * `Number.prototype.toString` without the `+` of a positive exponent: plain digits for
 * magnitudes in `[1e-6, 1e21)`, scientific notation (`1e21`, `1.5e-7`) outside. The
 * special values are `inf`, `-inf`, and `nan` (never `-nan`).
 *
 * Reading accepts an optional sign, digits with an optional point (`1.`, `.5`), an
 * optional exponent, and `inf`, `infinity`, or `nan` in any case. The result is the
 * correctly rounded value; out-of-range magnitudes become infinity or zero.
 */

use std::fmt::Write as _;

/**
 * Append the text of `x` to `out`.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::write_f64_text;
 *
 * let text = |x: f64| { let mut out = Vec::new(); write_f64_text(x, &mut out); String::from_utf8(out).unwrap() };
 * assert_eq!(text(0.1), "0.1");
 * assert_eq!(text(1e21), "1e21");
 * assert_eq!(text(1e20), "100000000000000000000");
 * assert_eq!(text(1.5e-7), "1.5e-7");
 * assert_eq!(text(-0.0), "-0");
 * assert_eq!(text(f64::NAN), "nan");
 * ```
 */
pub fn write_f64_text(x: f64, out: &mut Vec<u8>) {
    if !write_special(x, out) {
        let mut buf = ScientificBuffer::default();
        // `{:e}` prints the shortest round-trip digits of the value.
        let _ = write!(buf, "{x:e}");
        layout(buf.as_bytes(), out);
    }
}

/**
 * Append the text of the `Float32` (or `BFloat16`) value `x`: the shortest decimal that
 * reads back as the same `f32`.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::write_f32_text;
 *
 * let mut out = Vec::new();
 * write_f32_text(1.0 / 3.0, &mut out);
 * assert_eq!(out, b"0.33333334");
 * ```
 */
pub fn write_f32_text(x: f32, out: &mut Vec<u8>) {
    if !write_special(x as f64, out) {
        let mut buf = ScientificBuffer::default();
        let _ = write!(buf, "{x:e}");
        layout(buf.as_bytes(), out);
    }
}

/**
 * Parse the whole of `text` as a `Float64`.
 *
 * # Returns
 *
 * `None` when `text` is not a number in the accepted syntax (see the module
 * documentation), including empty text and text with surrounding whitespace.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::parse_f64_text;
 *
 * assert_eq!(parse_f64_text(b"+.5e1"), Some(5.0));
 * assert_eq!(parse_f64_text(b"-Infinity"), Some(f64::NEG_INFINITY));
 * assert_eq!(parse_f64_text(b"1e400"), Some(f64::INFINITY));
 * assert_eq!(parse_f64_text(b"1e"), None);
 * assert_eq!(parse_f64_text(b" 1"), None);
 * ```
 */
pub fn parse_f64_text(text: &[u8]) -> Option<f64> {
    // Rust's grammar for `f64::from_str` is the engine's: a sign, digits with an
    // optional point, an exponent, `inf`/`infinity`/`nan` in any case; nothing else.
    std::str::from_utf8(text).ok()?.parse().ok()
}

/**
 * Parse the whole of `text` as a `Float32`, rounding the decimal once, directly to the
 * nearest `f32` (rounding through `f64` could round twice).
 *
 * # Returns
 *
 * `None` when `text` is not a number in the accepted syntax.
 */
pub fn parse_f32_text(text: &[u8]) -> Option<f32> {
    std::str::from_utf8(text).ok()?.parse().ok()
}

/** Write `inf`, `-inf`, or `nan` for a non-finite `x` and return true; false for a finite `x`. */
fn write_special(x: f64, out: &mut Vec<u8>) -> bool {
    if x.is_nan() {
        out.extend_from_slice(b"nan");
    } else if x == f64::INFINITY {
        out.extend_from_slice(b"inf");
    } else if x == f64::NEG_INFINITY {
        out.extend_from_slice(b"-inf");
    } else {
        return false;
    }
    true
}

/**
 * Lay out Rust's scientific form `[-]d[.ddd]e[-]E` the way the engine prints it. With
 * the digits `d1..dk` and `n = E + 1` (the position of the decimal point relative to
 * the first digit), the number is written as plain digits when `-6 < n <= 21` and in
 * scientific notation otherwise.
 */
fn layout(scientific: &[u8], out: &mut Vec<u8>) {
    let (negative, rest) = match scientific.split_first() {
        Some((b'-', rest)) => (true, rest),
        _ => (false, scientific),
    };
    let e_at = rest.iter().position(|&b| b == b'e').unwrap_or(rest.len());
    let (mantissa, exponent) = (&rest[..e_at], &rest[(e_at + 1).min(rest.len())..]);
    let exponent: i32 = std::str::from_utf8(exponent)
        .ok()
        .and_then(|e| e.parse().ok())
        .unwrap_or(0);
    let mut digits = [0u8; 20];
    let mut k = 0;
    for &b in mantissa {
        if b != b'.' {
            digits[k] = b;
            k += 1;
        }
    }
    let digits = &digits[..k];
    let n = exponent + 1;
    if negative {
        out.push(b'-');
    }
    if k as i32 <= n && n <= 21 {
        out.extend_from_slice(digits);
        out.resize(out.len() + (n - k as i32) as usize, b'0');
    } else if 0 < n && n <= 21 {
        out.extend_from_slice(&digits[..n as usize]);
        out.push(b'.');
        out.extend_from_slice(&digits[n as usize..]);
    } else if -6 < n && n <= 0 {
        out.extend_from_slice(b"0.");
        out.resize(out.len() + (-n) as usize, b'0');
        out.extend_from_slice(digits);
    } else {
        out.push(digits[0]);
        if k > 1 {
            out.push(b'.');
            out.extend_from_slice(&digits[1..]);
        }
        out.push(b'e');
        let _ = write!(ByteWriter(out), "{}", n - 1);
    }
}

/** A stack buffer for one scientific-notation float: at most 17 digits, a sign, a point, and `e-324`. */
#[derive(Default)]
struct ScientificBuffer {
    bytes: [u8; 32],
    len: usize,
}

impl ScientificBuffer {
    fn as_bytes(&self) -> &[u8] {
        &self.bytes[..self.len]
    }
}

impl std::fmt::Write for ScientificBuffer {
    fn write_str(&mut self, s: &str) -> std::fmt::Result {
        let end = self.len + s.len();
        self.bytes
            .get_mut(self.len..end)
            .ok_or(std::fmt::Error)?
            .copy_from_slice(s.as_bytes());
        self.len = end;
        Ok(())
    }
}

/** `fmt::Write` over a byte vector, for formatting integers without an intermediate `String`. */
pub(crate) struct ByteWriter<'a>(pub &'a mut Vec<u8>);

impl std::fmt::Write for ByteWriter<'_> {
    fn write_str(&mut self, s: &str) -> std::fmt::Result {
        self.0.extend_from_slice(s.as_bytes());
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn f64_text(x: f64) -> String {
        let mut out = Vec::new();
        write_f64_text(x, &mut out);
        String::from_utf8(out).unwrap()
    }

    fn f32_text(x: f32) -> String {
        let mut out = Vec::new();
        write_f32_text(x, &mut out);
        String::from_utf8(out).unwrap()
    }

    #[test]
    fn layout_matches_reference() {
        let cases = [
            (1e21, "1e21"),
            (1e20, "100000000000000000000"),
            (123456789012345680000.0, "123456789012345680000"),
            (0.000001, "0.000001"),
            (0.0000001, "1e-7"),
            (1.5e-7, "1.5e-7"),
            (1.5e-6, "0.0000015"),
            (1.2345e-7, "1.2345e-7"),
            (1.23456789e21, "1.23456789e21"),
            (9.5e20, "950000000000000000000"),
            (0.1, "0.1"),
            (-0.0, "-0"),
            (0.0, "0"),
            (1e300, "1e300"),
            (5e-324, "5e-324"),
            (1.0 / 3.0, "0.3333333333333333"),
            (100.0, "100"),
            (12345678901234567890.0, "12345678901234567000"),
            (9007199254740993.0, "9007199254740992"),
            (1.7976931348623157e308, "1.7976931348623157e308"),
            (-1.5e-7, "-1.5e-7"),
            (-1e21, "-1e21"),
            (f64::INFINITY, "inf"),
            (f64::NEG_INFINITY, "-inf"),
            (-f64::NAN, "nan"),
        ];
        for (x, want) in cases {
            assert_eq!(f64_text(x), want, "{x:e}");
        }
        assert_eq!(f32_text(0.1), "0.1");
        assert_eq!(f32_text(1e21), "1e21");
        assert_eq!(f32_text(16777216.0), "16777216");
        assert_eq!(f32_text(33554448.0), "33554450");
        assert_eq!(f32_text(3.4028235e38), "3.4028235e38");
        assert_eq!(f32_text(9999220736.0), "9999221000");
    }

    #[test]
    fn written_text_reads_back() {
        let mut rng = 0x2545_f491_4f6c_dd1du64;
        for _ in 0..20_000 {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            let x = f64::from_bits(rng);
            if x.is_finite() {
                assert_eq!(
                    parse_f64_text(f64_text(x).as_bytes()).map(f64::to_bits),
                    Some(x.to_bits())
                );
            }
            let y = f32::from_bits(rng as u32);
            if y.is_finite() {
                assert_eq!(
                    parse_f32_text(f32_text(y).as_bytes()).map(f32::to_bits),
                    Some(y.to_bits())
                );
            }
        }
    }

    #[test]
    fn parsing_accepts_reference_syntax_only() {
        for (text, want) in [
            ("1.", 1.0),
            (".5", 0.5),
            ("-.5", -0.5),
            ("1E+3", 1000.0),
            ("00012", 12.0),
            ("1e-400", 0.0),
        ] {
            assert_eq!(parse_f64_text(text.as_bytes()), Some(want), "{text}");
        }
        for text in ["inf", "+inf", "INF", "Infinity", "infinity"] {
            assert_eq!(
                parse_f64_text(text.as_bytes()),
                Some(f64::INFINITY),
                "{text}"
            );
        }
        assert!(parse_f64_text(b"NaN").unwrap().is_nan());
        assert!(parse_f64_text(b"-nan").unwrap().is_nan());
        for text in [
            "", " 1", "1 ", "0x10", "1e", "1.5.5", "-", ".", "1_0", "e5", "--1", "1e5.5", "infx",
            "nanx",
        ] {
            assert_eq!(parse_f64_text(text.as_bytes()), None, "{text:?}");
        }
        assert_eq!(parse_f32_text(b"3.4028236e38"), Some(f32::INFINITY));
        assert_eq!(parse_f32_text(b"16777217"), Some(16777216.0));
    }
}
