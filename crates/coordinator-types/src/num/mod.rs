/*!
 * Number representations and number text beyond the standard library.
 *
 * - `wide` — the 256-bit integers [`U256`] and [`I256`] behind `UInt256`, `Int256`, and
 *   `Decimal256`.
 * - `decimal` — `Decimal` text and conversions over the widened [`I256`] value.
 * - `bf16` — `BFloat16`, the truncated upper half of an `f32`.
 * - `f16` — `Float16`, IEEE 754 binary16 half-precision float.
 * - `float_text` — the shortest round-trip text of floats, and float parsing.
 * - `int` — the integer and float families the conversions and operators compute in.
 */

mod bf16;
mod decimal;
mod f16;
mod float_text;
mod int;
mod wide;

pub use bf16::{bf16_from_f32, bf16_from_f64, bf16_to_f32, round_to_bf16};
pub use decimal::{
    DecimalPrefix, decimal_from_float, decimal_from_integer, decimal_to_f64, decimal_whole_part,
    fits_width, native_range, parse_decimal_text, pow10, read_decimal_prefix, rescale_decimal,
    write_decimal_text,
};
pub use f16::{f16_from_f32, f16_from_f64, f16_to_f32, f16_to_f64, round_to_f16};
pub use float_text::{parse_f32_text, parse_f64_text, write_f32_text, write_f64_text};
pub(crate) use int::{FloatTy, Int, IntTy, Num};
pub use wide::{I256, ParseWideError, U256, u128_from_limbs, u128_to_limbs};
