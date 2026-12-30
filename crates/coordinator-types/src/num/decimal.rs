/*!
 * `Decimal(P, S)` values: their text, and their conversions to and from other numbers.
 *
 * A decimal is an integer scaled by 10^S, stored in the native integer of its width
 * (`Int32`, `Int64`, `Int128`, or `Int256` for precisions up to 9, 18, 38, and 76).
 * Here every value is widened to an [`I256`] — the `unscaled` value — so one
 * implementation serves all widths; the width only decides the range a result must
 * fit.
 *
 * The rules are the engine's. A conversion checks the result against the range of the
 * target's *native integer*, not against its declared precision: `CAST(1000 AS
 * Decimal(3, 0))` is `1000`. Parsing text is stricter and counts digits against the
 * width's largest precision (9, 18, 38, or 76). Excess fractional digits are cut, not
 * rounded, everywhere.
 */

use std::fmt::Write as _;

use super::I256;
use super::float_text::ByteWriter;
use crate::text::{cannot_parse, parse_error};
use crate::{DecimalWidth, Error, ErrorCode, Result};

/** 10^0 ..= 10^76: every scale multiplier a decimal can need. */
const POW10: [I256; 77] = {
    let mut table = [I256::ZERO; 77];
    let mut limbs = [1u64, 0, 0, 0];
    let mut i = 0;
    while i < 77 {
        table[i] = I256(limbs);
        // limbs *= 10, limb by limb with carry; 10^76 < 2^255 never overflows.
        let mut carry = 0u128;
        let mut j = 0;
        while j < 4 {
            let p = limbs[j] as u128 * 10 + carry;
            limbs[j] = p as u64;
            carry = p >> 64;
            j += 1;
        }
        i += 1;
    }
    table
};

/**
 * 10^n as an [`I256`].
 *
 * # Panics
 *
 * When `n > 76`, which no decimal scale reaches.
 */
pub fn pow10(n: u32) -> I256 {
    POW10[n as usize]
}

/** The smallest and largest value of a width's native integer. */
pub fn native_range(width: DecimalWidth) -> (I256, I256) {
    match width {
        DecimalWidth::W32 => (
            I256::from_i64(i32::MIN as i64),
            I256::from_i64(i32::MAX as i64),
        ),
        DecimalWidth::W64 => (I256::from_i64(i64::MIN), I256::from_i64(i64::MAX)),
        DecimalWidth::W128 => (I256::from_i128(i128::MIN), I256::from_i128(i128::MAX)),
        DecimalWidth::W256 => (I256::MIN, I256::MAX),
    }
}

/** True when `v` fits the native integer of `width`. */
pub fn fits_width(v: I256, width: DecimalWidth) -> bool {
    let (min, max) = native_range(width);
    min <= v && v <= max
}

fn overflow(what: impl Into<std::borrow::Cow<'static, str>>) -> Error {
    Error::new(ErrorCode::DecimalOverflow, what)
}

/**
 * Append the text of the decimal `unscaled / 10^scale` to `out`: the digits with a
 * point before the last `scale` of them, trailing fractional zeros removed (and the
 * point with them), and a leading `0` before a bare fraction.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::{write_decimal_text, I256};
 *
 * let text = |v: i64, scale| { let mut out = Vec::new(); write_decimal_text(I256::from_i64(v), scale, &mut out); String::from_utf8(out).unwrap() };
 * assert_eq!(text(1500, 3), "1.5");
 * assert_eq!(text(-1, 3), "-0.001");
 * assert_eq!(text(10000, 2), "100");
 * assert_eq!(text(0, 2), "0");
 * ```
 */
pub fn write_decimal_text(unscaled: I256, scale: u8, out: &mut Vec<u8>) {
    if unscaled.is_negative() {
        out.push(b'-');
    }
    let magnitude = unscaled.unsigned_abs();
    let start = out.len();
    match magnitude.to_u128() {
        Some(m) => {
            let _ = write!(ByteWriter(out), "{m}");
        }
        None => {
            let _ = write!(ByteWriter(out), "{magnitude}");
        }
    }
    let scale = scale as usize;
    if scale == 0 {
        return;
    }
    // Pad to at least scale + 1 digits so there is an integer digit before the point.
    let len = out.len() - start;
    if len <= scale {
        let pad = scale + 1 - len;
        out.splice(start..start, std::iter::repeat_n(b'0', pad));
    }
    let point = out.len() - scale;
    let mut end = out.len();
    while end > point && out[end - 1] == b'0' {
        end -= 1;
    }
    out.truncate(end);
    if end > point {
        out.insert(point, b'.');
    }
}

/**
 * Parse the whole of `text` as a decimal of `width` and `scale`, returning the
 * unscaled value (the number times 10^scale).
 *
 * The syntax is the engine's: an optional sign; digits, among which every `.` starts
 * or continues the fractional part; and an optional exponent `e[+-]N` that ends the
 * number. Leading zeros are free. Fractional digits beyond the scale, or beyond the
 * width's largest precision, are cut. This is the grammar of `CAST(String AS
 * Decimal(P, S))`, which counts digits against the width's largest precision rather
 * than `P`; a value inside an array or a tuple is read with [`read_decimal_prefix`]
 * against `P`.
 *
 * # Errors
 *
 * - `ATTEMPT_TO_READ_AFTER_EOF` — the text is empty.
 * - `CANNOT_PARSE_NUMBER` — the exponent is malformed or does not fit 32 bits.
 * - `CANNOT_PARSE_TEXT` — text follows the number.
 * - `DECIMAL_OVERFLOW` — the integer digits (after applying the exponent) exceed the
 *   width's largest precision minus the scale.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::{parse_decimal_text, DecimalWidth, ErrorCode, I256};
 *
 * let parse = |s: &str| parse_decimal_text(s.as_bytes(), DecimalWidth::W32, 2);
 * assert_eq!(parse("1.239").unwrap(), I256::from_i64(123));
 * assert_eq!(parse("-.5").unwrap(), I256::from_i64(-50));
 * assert_eq!(parse("1.23e1").unwrap(), I256::from_i64(1230));
 * assert_eq!(parse("21474836.48").unwrap_err().error_code(), ErrorCode::DecimalOverflow);
 * assert_eq!(parse("1 ").unwrap_err().error_code(), ErrorCode::CannotParseText);
 * ```
 */
pub fn parse_decimal_text(text: &[u8], width: DecimalWidth, scale: u8) -> Result<I256> {
    let read = read_decimal_prefix(text, width.max_precision(), scale, false)?;
    if read.len != text.len() {
        return Err(cannot_parse(text, "Decimal"));
    }
    if !fits_width(read.unscaled, width) {
        return Err(overflow("Decimal math overflow"));
    }
    Ok(read.unscaled)
}

/** A decimal read from the start of a text by [`read_decimal_prefix`]. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DecimalPrefix {
    /** The value times 10^scale. */
    pub unscaled: I256,
    /** The number of bytes read. */
    pub len: usize,
    /** Whether any digit was read: `.`, `-`, and `e9` read as zero without one. */
    pub has_digits: bool,
}

/**
 * Read a decimal from the start of `text`, the way the engine's `readDecimalText`
 * reads one from a stream, and return it at `scale` together with how much text it
 * took. This is the reader behind decimals inside arrays, tuples, and maps, and behind
 * the bare Unix timestamps a `DateTime` accepts there.
 *
 * The syntax is the one of [`parse_decimal_text`]. The number ends at the first byte
 * that cannot continue it; with `digits_only` set, such a byte is an error instead.
 * After `e`, an exponent of an optional sign and digits is read; `e` followed by
 * neither reads as `e0`.
 *
 * - `precision` — the most significant digits the value may have, at most 76.
 * - `scale` — the scale of the result.
 *
 * The result always fits 76 digits, so it never overflows an [`I256`]; whether it fits
 * a decimal width is the caller's check ([`fits_width`]).
 *
 * # Errors
 *
 * - `ATTEMPT_TO_READ_AFTER_EOF` — `text` is empty.
 * - `CANNOT_PARSE_NUMBER` — an exponent has a sign without digits or does not fit 32
 *   bits.
 * - `CANNOT_PARSE_TEXT` — (with `digits_only`) a byte cannot continue the number.
 * - `DECIMAL_OVERFLOW` — more than `precision - scale` integer digits.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::{read_decimal_prefix, I256};
 *
 * let read = read_decimal_prefix(b"1.555]", 5, 2, false).unwrap();
 * assert_eq!((read.unscaled, read.len), (I256::from_i64(155), 5));
 * let read = read_decimal_prefix(b"1e,", 5, 2, false).unwrap();
 * assert_eq!((read.unscaled, read.len), (I256::from_i64(100), 2));
 * assert!(read_decimal_prefix(b"1234.5", 5, 2, false).is_err());
 * assert!(read_decimal_prefix(b"1]", 5, 2, true).is_err());
 * ```
 */
pub fn read_decimal_prefix(
    text: &[u8],
    precision: u8,
    scale: u8,
    digits_only: bool,
) -> Result<DecimalPrefix> {
    if text.is_empty() {
        return Err(parse_error(
            ErrorCode::AttemptToReadAfterEof,
            text,
            "Decimal",
        ));
    }
    let max_digits = precision as i32;
    let mut pos = 0;
    let negative = match text[0] {
        b'-' => {
            pos = 1;
            true
        }
        b'+' => {
            pos = 1;
            false
        }
        _ => false,
    };
    // The digit loop of the engine's `readDigits`: `x` collects the significant digits,
    // `places` counts digits seen since the last one applied (zeros after the point
    // wait there until a non-zero digit makes them significant), and `exponent` is the
    // power of ten `x` is to be multiplied by.
    let mut x = I256::ZERO;
    let mut digits: i32 = 0;
    let mut places: i32 = 0;
    let mut exponent: i32 = 0;
    let mut leading_zeros = true;
    let mut after_point = false;
    let mut has_digits = false;
    while pos < text.len() {
        let byte = text[pos];
        has_digits |= byte.is_ascii_digit();
        match byte {
            b'.' => {
                after_point = true;
                leading_zeros = false;
            }
            b'0' if leading_zeros => {}
            b'0' if after_point => places += 1,
            b'0'..=b'9' => {
                leading_zeros = false;
                places += 1;
                if digits + places > max_digits {
                    if !after_point {
                        return Err(overflow(format!(
                            "Too many digits ({} > {max_digits}) in decimal value",
                            digits + places
                        )));
                    }
                    // Excess fractional digits are cut.
                } else {
                    digits += places;
                    if after_point {
                        exponent -= places;
                    }
                    x = x
                        .wrapping_mul(pow10(places as u32))
                        .wrapping_add(I256::from_i64((byte - b'0') as i64));
                    places = 0;
                }
            }
            b'e' | b'E' => {
                let (exp, len) = read_exponent(&text[pos + 1..])
                    .ok_or_else(|| parse_error(ErrorCode::CannotParseNumber, text, "Decimal"))?;
                exponent = exponent.saturating_add(exp);
                pos += 1 + len;
                break;
            }
            _ if digits_only => return Err(cannot_parse(text, "Decimal")),
            _ => break,
        }
        pos += 1;
    }
    if negative {
        x = x.wrapping_neg();
    }
    let digits_i64 = i64::from(digits);
    let exponent_i64 = i64::from(exponent);
    let scale_i64 = i64::from(scale);
    let max_digits_i64 = i64::from(max_digits);
    if digits_i64 + exponent_i64 > max_digits_i64 - scale_i64 {
        return Err(overflow(format!(
            "Decimal value is too big: {digits} digits were read: {x}e{exponent}. Expected to read decimal with scale {scale} and precision {max_digits}"
        )));
    }
    let shift = scale_i64 + exponent_i64;
    let unscaled = if shift < 0 {
        let divisor = -shift;
        if divisor >= 76 {
            I256::ZERO
        } else {
            x.div_rem(pow10(divisor as u32))
                .map(|(q, _)| q)
                .unwrap_or(I256::ZERO)
        }
    } else if shift > 76 {
        // Reachable only when `digits == 0` (`x == 0`); avoid out-of-bounds `POW10` indexing.
        I256::ZERO
    } else {
        // digits + exponent <= precision - scale, so the product has at most 76 digits.
        x.wrapping_mul(pow10(shift as u32))
    };
    Ok(DecimalPrefix {
        unscaled,
        len: pos,
        has_digits,
    })
}

/**
 * The exponent after `e`, read an `Int32`: one
 * optional sign and digits, ending at the first other byte. With neither, it is 0 and
 * takes no text; a sign without digits, an empty text, or a value beyond 32 bits is
 * `None`.
 *
 * # Returns
 *
 * The exponent and the number of bytes it took.
 */
fn read_exponent(text: &[u8]) -> Option<(i32, usize)> {
    let first = *text.first()?;
    let (negative, start) = match first {
        b'-' => (true, 1),
        b'+' => (false, 1),
        _ => (false, 0),
    };
    let end = start
        + text[start..]
            .iter()
            .take_while(|b| b.is_ascii_digit())
            .count();
    if start == 1 && end == start {
        return None;
    }
    let mut magnitude: i64 = 0;
    for &d in &text[start..end] {
        magnitude = magnitude * 10 + (d - b'0') as i64;
        if magnitude > i32::MAX as i64 + 1 {
            return None;
        }
    }
    let value = if negative { -magnitude } else { magnitude };
    Some((i32::try_from(value).ok()?, end))
}

/**
 * The decimal `unscaled / 10^from_scale` at `to_scale`, in `to`'s range. Extra digits
 * are cut toward zero.
 *
 * # Errors
 *
 * `DECIMAL_OVERFLOW` when the rescaled value does not fit `to`'s native integer.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::{rescale_decimal, DecimalWidth, I256};
 *
 * assert_eq!(rescale_decimal(I256::from_i64(-1239), 3, 2, DecimalWidth::W64).unwrap(), I256::from_i64(-123));
 * assert!(rescale_decimal(I256::from_i64(1), 0, 10, DecimalWidth::W32).is_err());
 * ```
 */
pub fn rescale_decimal(
    unscaled: I256,
    from_scale: u8,
    to_scale: u8,
    to: DecimalWidth,
) -> Result<I256> {
    let value = if to_scale >= from_scale {
        unscaled
            .checked_mul(pow10((to_scale - from_scale) as u32))
            .ok_or_else(|| {
                overflow(format!(
                    "Decimal convert overflow while multiplying {unscaled} by scale"
                ))
            })?
    } else {
        unscaled
            .div_rem(pow10((from_scale - to_scale) as u32))
            .map(|(q, _)| q)
            .unwrap_or(I256::ZERO)
    };
    if !fits_width(value, to) {
        return Err(overflow(format!(
            "Decimal convert overflow: {value} is not in range of Decimal{}",
            width_bits(to)
        )));
    }
    Ok(value)
}

/**
 * The integer `v` as a decimal of `to` and `scale`: `v * 10^scale`.
 *
 * # Errors
 *
 * `DECIMAL_OVERFLOW` when the result does not fit `to`'s native integer.
 */
pub fn decimal_from_integer(v: I256, to: DecimalWidth, scale: u8) -> Result<I256> {
    rescale_decimal(v, 0, scale, to)
}

/**
 * The float `x` as a decimal of `to` and `scale`: `x * 10^scale` truncated toward zero.
 * The product is computed in `f32` when `single` is set and both the target native integer
 * range and `10^scale` fit finite `f32` (`W32`, `W64`, `W128` with `scale <= 38`); for
 * `W256` (whose range ±5.79e76 and scales above 38 exceed `f32::MAX`), the `f32` input is
 * widened to `f64` before scaling so in-range values do not spuriously overflow `f32`.
 * The scaled product must lie strictly inside the native integer's range.
 *
 * # Errors
 *
 * `DECIMAL_OVERFLOW` for an infinite or NaN `x`, or a product outside the range.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::{decimal_from_float, DecimalWidth, I256};
 *
 * assert_eq!(decimal_from_float(1.239, false, DecimalWidth::W32, 2).unwrap(), I256::from_i64(123));
 * assert!(decimal_from_float(21474836.47, false, DecimalWidth::W32, 2).is_err());
 * assert!(decimal_from_float(f64::NAN, false, DecimalWidth::W32, 2).is_err());
 * ```
 */
pub fn decimal_from_float(x: f64, single: bool, to: DecimalWidth, scale: u8) -> Result<I256> {
    if !x.is_finite() {
        return Err(overflow(
            "Decimal convert overflow. Cannot convert infinity or NaN to decimal",
        ));
    }
    let multiplier = pow10(scale as u32).to_f64();
    // `Decimal256` spans ±5.79e76 and scales up to 10^76, both beyond `f32::MAX` (~3.4e38);
    // multiplying or computing range bounds in `f32` overflows to ±Inf/NaN for valid inputs.
    let use_f32 = single && to != DecimalWidth::W256 && scale <= 38;
    let product = if use_f32 {
        (x as f32 * multiplier as f32) as f64
    } else if single {
        (x as f32 as f64) * multiplier
    } else {
        x * multiplier
    };
    let (min, max) = native_range(to);
    let (min, max) = if use_f32 {
        (min.to_f64() as f32 as f64, max.to_f64() as f32 as f64)
    } else {
        (min.to_f64(), max.to_f64())
    };
    if !product.is_finite() || product <= min || product >= max {
        return Err(overflow(
            "Decimal convert overflow. Float is out of Decimal range",
        ));
    }
    Ok(I256::from_f64_saturating(product))
}

/** The decimal `unscaled / 10^scale` as the nearest `f64`, computed: both parts as `f64`, then divided. */
pub fn decimal_to_f64(unscaled: I256, scale: u8) -> f64 {
    unscaled.to_f64() / pow10(scale as u32).to_f64()
}

/** The integer part of `unscaled / 10^scale`, truncated toward zero. */
pub fn decimal_whole_part(unscaled: I256, scale: u8) -> I256 {
    unscaled
        .div_rem(pow10(scale as u32))
        .map(|(q, _)| q)
        .unwrap_or(I256::ZERO)
}

/** The bit width of a decimal width's native integer, for messages. */
fn width_bits(width: DecimalWidth) -> u32 {
    match width {
        DecimalWidth::W32 => 32,
        DecimalWidth::W64 => 64,
        DecimalWidth::W128 => 128,
        DecimalWidth::W256 => 256,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(v: I256, scale: u8) -> String {
        let mut out = Vec::new();
        write_decimal_text(v, scale, &mut out);
        String::from_utf8(out).unwrap()
    }

    fn parse(s: &str, width: DecimalWidth, scale: u8) -> std::result::Result<String, ErrorCode> {
        parse_decimal_text(s.as_bytes(), width, scale)
            .map(|v| text(v, scale))
            .map_err(|e| e.error_code())
    }

    #[test]
    fn powers_of_ten() {
        assert_eq!(pow10(0), I256::ONE);
        assert_eq!(pow10(18), I256::from_i64(1_000_000_000_000_000_000));
        assert_eq!(pow10(76).to_string(), format!("1{}", "0".repeat(76)));
    }

    #[test]
    fn text_trims_fractional_zeros() {
        assert_eq!(text(I256::from_i64(-1234000), 5), "-12.34");
        assert_eq!(text(I256::from_i64(5), 1), "0.5");
        assert_eq!(text(I256::from_i64(-5), 1), "-0.5");
        assert_eq!(
            text(I256::MIN, 76),
            "-5.7896044618658097711785492504343953926634992332820282019728792003956564819968"
        );
        assert_eq!(text(I256::from_i64(42), 0), "42");
    }

    #[test]
    fn parsing_follows_reference() {
        use DecimalWidth::*;
        let ok = |s: &str| parse(s, W32, 2);
        assert_eq!(ok("1.005"), Ok("1".into()));
        assert_eq!(ok("-1.009"), Ok("-1".into()));
        assert_eq!(ok("1e2"), Ok("100".into()));
        assert_eq!(ok("1."), Ok("1".into()));
        assert_eq!(ok(".5"), Ok("0.5".into()));
        assert_eq!(ok("+.5"), Ok("0.5".into()));
        assert_eq!(ok("1.2.3"), Ok("1.23".into()));
        assert_eq!(ok("123e-5"), Ok("0".into()));
        assert_eq!(ok("0.0000001"), Ok("0".into()));
        assert_eq!(ok("-0.001"), Ok("0".into()));
        assert_eq!(ok("00000000000001"), Ok("1".into()));
        assert_eq!(ok("1.000000000000000000001"), Ok("1".into()));
        assert_eq!(ok("-"), Ok("0".into()));
        assert_eq!(ok("1e7"), Err(ErrorCode::DecimalOverflow));
        assert_eq!(ok("21474836.48"), Err(ErrorCode::DecimalOverflow));
        assert_eq!(ok("1e"), Err(ErrorCode::CannotParseNumber));
        assert_eq!(ok(" 1.5"), Err(ErrorCode::CannotParseText));
        assert_eq!(ok(""), Err(ErrorCode::AttemptToReadAfterEof));
        assert_eq!(ok("abc"), Err(ErrorCode::CannotParseText));
        assert_eq!(
            parse("1234567890123456789012345678.123456789012345", W128, 10),
            Ok("1234567890123456789012345678.123456789".into())
        );
        assert_eq!(
            parse("12345678901234567890123456789.1", W128, 10),
            Err(ErrorCode::DecimalOverflow)
        );
    }

    #[test]
    fn conversions_check_the_native_range() {
        use DecimalWidth::*;
        assert_eq!(
            decimal_from_integer(I256::from_i64(1000), W32, 0).unwrap(),
            I256::from_i64(1000)
        );
        assert!(decimal_from_integer(I256::from_i64(21474837), W32, 2).is_err());
        assert_eq!(
            decimal_from_float(1e7, false, W32, 2).unwrap(),
            I256::from_i64(1_000_000_000)
        );
        assert!(decimal_from_float(1e8, false, W32, 2).is_err());
        assert_eq!(
            decimal_from_float(-1.009, false, W32, 2).unwrap(),
            I256::from_i64(-100)
        );
        assert_eq!(
            decimal_from_float(0.1, true, W64, 3).unwrap(),
            I256::from_i64(100)
        );
        assert_eq!(
            rescale_decimal(I256::from_i64(1239), 3, 2, W32).unwrap(),
            I256::from_i64(123)
        );
        assert!(rescale_decimal(I256::from_i128(1 << 100), 0, 0, W64).is_err());
        assert_eq!(
            decimal_whole_part(I256::from_i64(-19), 1),
            I256::from_i64(-1)
        );
        assert_eq!(decimal_to_f64(I256::from_i64(3333), 4), 0.3333);
    }

    #[test]
    fn float32_to_decimal256_does_not_overflow_f32_range() {
        use DecimalWidth::*;
        assert_eq!(decimal_from_float(0.0, true, W256, 40).unwrap(), I256::ZERO);
        assert_eq!(
            decimal_from_float(1.0, true, W256, 40).unwrap(),
            I256::from_f64_saturating(pow10(40).to_f64())
        );
        assert_eq!(
            decimal_from_float(1e37, true, W256, 2).unwrap(),
            I256::from_f64_saturating((1e37_f32 as f64) * 100.0)
        );
        assert!(decimal_from_float(1e37, true, W128, 2).is_err());
    }
}
