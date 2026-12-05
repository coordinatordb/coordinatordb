/*!
 * `BFloat16`: the upper half of an IEEE 754 `f32` (sign, 8-bit exponent, 7-bit
 * mantissa).
 *
 * a value becomes a `BFloat16` by rounding it to `f32` and then
 * *truncating* the lower 16 bits, not rounding them: `1.005859375` becomes `1.0`, not
 * the nearer `1.0078125`. Arithmetic on `BFloat16` values happens in `f32` and is
 * truncated back the same way.
 */

/**
 * The `BFloat16` bits of `x`: `x` rounded to `f32`, its lower 16 bits dropped.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::{bf16_from_f64, bf16_to_f32};
 *
 * assert_eq!(bf16_from_f64(1.0), 0x3F80);
 * assert_eq!(bf16_from_f64(1.005859375), 0x3F80);
 * assert_eq!(bf16_to_f32(bf16_from_f64(0.1)), 0.099609375);
 * ```
 */
pub fn bf16_from_f64(x: f64) -> u16 {
    bf16_from_f32(x as f32)
}

/** The `BFloat16` bits of `x`: its upper 16 bits. */
pub fn bf16_from_f32(x: f32) -> u16 {
    (x.to_bits() >> 16) as u16
}

/** The `f32` value of the `BFloat16` bits `bits` (exact: every `BFloat16` is an `f32`). */
pub fn bf16_to_f32(bits: u16) -> f32 {
    f32::from_bits((bits as u32) << 16)
}

/** `x` made a `BFloat16` value and widened back to `f64`: the value a `BFloat16` value holds. */
pub fn round_to_bf16(x: f64) -> f64 {
    bf16_to_f32(bf16_from_f64(x)) as f64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn conversion_truncates_like_reference() {
        assert_eq!(round_to_bf16(0.1), 0.099609375);
        assert_eq!(round_to_bf16(1.3), 1.296875);
        assert_eq!(round_to_bf16(65504.0), 65280.0);
        assert_eq!(round_to_bf16(-1.5), -1.5);
        assert_eq!(bf16_from_f64(1.0078125), 16257);
        assert_eq!(bf16_from_f64(1.01171875), 16257);
        assert!(round_to_bf16(f64::NAN).is_nan());
        assert_eq!(round_to_bf16(-0.0).to_bits(), (-0.0f64).to_bits());
        assert_eq!(round_to_bf16(f64::INFINITY), f64::INFINITY);
    }
}
