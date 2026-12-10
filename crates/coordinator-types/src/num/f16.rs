/*!
 * `Float16`: IEEE 754 binary16 half-precision floating point (1 sign bit, 5-bit exponent,
 * 10-bit mantissa; finite range up to ±65504).
 *
 * Conversions from `f32` and `f64` round to nearest even using the `half` crate,
 * preserving subnormals, signed zero, infinities, and NaN.
 */

use half::f16;

/**
 * The IEEE 754 `Float16` bits of `x`, rounded to nearest even.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::{f16_from_f64, f16_to_f32};
 *
 * assert_eq!(f16_from_f64(1.0), 0x3C00);
 * assert_eq!(f16_from_f64(65504.0), 0x7BFF);
 * assert_eq!(f16_to_f32(f16_from_f64(1.5)), 1.5);
 * ```
 */
pub fn f16_from_f64(x: f64) -> u16 {
    f16::from_f64(x).to_bits()
}

/** The IEEE 754 `Float16` bits of `x`, rounded to nearest even. */
pub fn f16_from_f32(x: f32) -> u16 {
    f16::from_f32(x).to_bits()
}

/** The `f32` value of the `Float16` bits `bits` (exact: every `Float16` is an `f32`). */
pub fn f16_to_f32(bits: u16) -> f32 {
    f16::from_bits(bits).to_f32()
}

/** The `f64` value of the `Float16` bits `bits` (exact: every `Float16` is an `f64`). */
pub fn f16_to_f64(bits: u16) -> f64 {
    f16::from_bits(bits).to_f64()
}

/** `x` rounded to `Float16` and widened back to `f64`: the value a `Float16` holds. */
pub fn round_to_f16(x: f64) -> f64 {
    f16::from_f64(x).to_f64()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ieee_754_half_precision_conversions() {
        assert_eq!(f16_from_f64(0.0), 0x0000);
        assert_eq!(f16_from_f64(-0.0), 0x8000);
        assert_eq!(f16_from_f64(1.0), 0x3C00);
        assert_eq!(f16_from_f64(-1.5), 0xBE00);
        assert_eq!(f16_from_f64(65504.0), 0x7BFF);
        assert_eq!(round_to_f16(65504.0), 65504.0);
        // Overflow beyond max finite half-precision rounds to infinity.
        assert_eq!(round_to_f16(65520.0), f64::INFINITY);
        assert_eq!(round_to_f16(-65520.0), f64::NEG_INFINITY);
        // Smallest positive subnormal (2^-24).
        assert_eq!(f16_from_f64(5.960464477539063e-8), 0x0001);
        assert_eq!(f16_to_f32(0x0001), 2.0_f32.powi(-24));
        // Round-to-nearest-even at halfway point between 1.0 and 1.0 + 2^-10.
        assert_eq!(f16_from_f64(1.0 + 2.0_f64.powi(-11)), 0x3C00);
        assert_eq!(f16_from_f64(1.0 + 3.0 * 2.0_f64.powi(-11)), 0x3C02);
        assert!(round_to_f16(f64::NAN).is_nan());
        assert_eq!(round_to_f16(-0.0).to_bits(), (-0.0f64).to_bits());
        assert_eq!(round_to_f16(f64::INFINITY), f64::INFINITY);
    }
}
