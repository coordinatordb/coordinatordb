/*!
 * The number model the conversions and the operators compute in: the integer families
 * ([`IntTy`]), an integer of any of them ([`Int`]), the float families ([`FloatTy`]), and
 * how a value of a type reads as a number ([`Num`]).
 */

use super::{I256, U256, u128_from_limbs};
use crate::{DataType, Value};

/** An integer family: its width in bits and its signedness. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct IntTy {
    pub(crate) bits: u32,
    pub(crate) signed: bool,
}

impl IntTy {
    pub(crate) const U8: IntTy = IntTy {
        bits: 8,
        signed: false,
    };
    pub(crate) const U16: IntTy = IntTy {
        bits: 16,
        signed: false,
    };
    pub(crate) const U32: IntTy = IntTy {
        bits: 32,
        signed: false,
    };
    pub(crate) const U64: IntTy = IntTy {
        bits: 64,
        signed: false,
    };
    pub(crate) const I8: IntTy = IntTy {
        bits: 8,
        signed: true,
    };
    pub(crate) const I16: IntTy = IntTy {
        bits: 16,
        signed: true,
    };
    pub(crate) const I32: IntTy = IntTy {
        bits: 32,
        signed: true,
    };
    pub(crate) const I64: IntTy = IntTy {
        bits: 64,
        signed: true,
    };

    /** The family of an integer type `t` (not `Bool`). */
    pub(crate) fn of(t: &DataType) -> Option<IntTy> {
        let (bits, signed) = match t {
            DataType::UInt8 => (8, false),
            DataType::UInt16 => (16, false),
            DataType::UInt32 => (32, false),
            DataType::UInt64 => (64, false),
            DataType::UInt128 => (128, false),
            DataType::UInt256 => (256, false),
            DataType::Int8 => (8, true),
            DataType::Int16 => (16, true),
            DataType::Int32 => (32, true),
            DataType::Int64 => (64, true),
            DataType::Int128 => (128, true),
            DataType::Int256 => (256, true),
            _ => return None,
        };
        Some(IntTy { bits, signed })
    }
}

/**
 * An integer of any family: its value modulo 2^256 in two's complement and whether it
 * is negative, which together tell every integer from `Int256::MIN` to `UInt256::MAX`.
 */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Int {
    bits: U256,
    negative: bool,
}

impl Int {
    pub(crate) fn from_u64(v: u64) -> Int {
        Int {
            bits: U256::from_u64(v),
            negative: false,
        }
    }

    pub(crate) fn from_i64(v: i64) -> Int {
        Int {
            bits: I256::from_i64(v).as_u256(),
            negative: v < 0,
        }
    }

    pub(crate) fn from_i256(v: I256) -> Int {
        Int {
            bits: v.as_u256(),
            negative: v.is_negative(),
        }
    }

    /** The integer of sign `negative` and `magnitude`, modulo 2^256. */
    pub(crate) fn from_sign_magnitude(negative: bool, magnitude: U256) -> Int {
        if negative && !magnitude.is_zero() {
            Int {
                bits: U256::ZERO.wrapping_sub(magnitude),
                negative: true,
            }
        } else {
            Int {
                bits: magnitude,
                negative: false,
            }
        }
    }

    /**
     * The integer an integer-holding value holds: the variant tells the sign, so this
     * reads any integer type, and the unscaled value of a `Decimal`.
     */
    pub(crate) fn of_value(v: &Value) -> Int {
        match v {
            Value::UInt64(v) => Int::from_u64(*v),
            Value::Int64(v) => Int::from_i64(*v),
            Value::UInt128(l) => Int {
                bits: U256::from_u128(u128_from_limbs(*l)),
                negative: false,
            },
            Value::Int128(l) => Int::from_i256(I256::from_i128(u128_from_limbs(*l) as i128)),
            Value::UInt256(v) => Int {
                bits: **v,
                negative: false,
            },
            Value::Int256(v) => Int::from_i256(**v),
            other => {
                debug_assert!(false, "{other:?} is not an integer value");
                Int::from_u64(0)
            }
        }
    }

    /**
     * `x`, a finite float, truncated toward zero, modulo 2^256 (the bits that do not fit
     * are dropped, as the wide integers' conversion from a float does).
     */
    pub(crate) fn trunc_f64(x: f64) -> Int {
        let bits = x.to_bits();
        let exponent = ((bits >> 52) & 0x7ff) as i32;
        let fraction = bits & ((1 << 52) - 1);
        let mantissa = if exponent == 0 {
            fraction
        } else {
            fraction | (1 << 52)
        };
        // The value is mantissa * 2^shift.
        let shift = exponent.max(1) - 1075;
        let magnitude = if shift >= 0 {
            U256::from_u64(mantissa) << shift as u32
        } else if shift > -64 {
            U256::from_u64(mantissa >> -shift)
        } else {
            U256::ZERO
        };
        Int::from_sign_magnitude(x < 0.0, magnitude)
    }

    /** True when the integer is a value of `to`. */
    pub(crate) fn fits(self, to: IntTy) -> bool {
        if self.negative {
            // Negative values fit when every bit from the sign bit of `to` up is set.
            to.signed && self.bits.as_i256() >> (to.bits - 1) == I256::from_i64(-1)
        } else {
            let value_bits = if to.signed { to.bits - 1 } else { to.bits };
            value_bits >= 256 || (self.bits >> value_bits).is_zero()
        }
    }

    /** The integer's bits: its value modulo 2^256 in two's complement. */
    pub(crate) fn bits(self) -> U256 {
        self.bits
    }

    /**
     * The integer of two's-complement `bits`, read as an `Int256`. Only the bits matter
     * to [`Int::wrap`] and [`Int::wrapped`], so this is how a result computed modulo
     * 2^256 becomes a value.
     */
    pub(crate) fn from_bits(bits: U256) -> Int {
        Int {
            bits,
            negative: bits.as_i256().is_negative(),
        }
    }

    /** The integer wrapped modulo 2^N into `to`, as a `static_cast` to that type gives it. */
    pub(crate) fn wrapped(self, to: IntTy) -> Int {
        if to.bits >= 256 {
            return Int {
                bits: self.bits,
                negative: to.signed && self.bits.as_i256().is_negative(),
            };
        }
        let mask = (U256::ONE << to.bits).wrapping_sub(U256::ONE);
        let low = self.bits & mask;
        if to.signed && !(low >> (to.bits - 1)).is_zero() {
            Int {
                bits: low | !mask,
                negative: true,
            }
        } else {
            Int {
                bits: low,
                negative: false,
            }
        }
    }

    /** True when the integer is the smallest value of the signed family `to`. */
    pub(crate) fn is_min_of(self, to: IntTy) -> bool {
        to.signed && self.negative && self.bits == U256::MAX << (to.bits - 1)
    }

    /** True when the integer is -1. */
    pub(crate) fn is_minus_one(self) -> bool {
        self.negative && self.bits == U256::MAX
    }

    /** The integer wrapped modulo 2^N into a value of `to`. */
    pub(crate) fn wrap(self, to: IntTy) -> Value {
        let low = self.bits.0[0];
        match (to.bits, to.signed) {
            (8, false) => Value::UInt64(low as u8 as u64),
            (16, false) => Value::UInt64(low as u16 as u64),
            (32, false) => Value::UInt64(low as u32 as u64),
            (64, false) => Value::UInt64(low),
            (8, true) => Value::Int64(low as i8 as i64),
            (16, true) => Value::Int64(low as i16 as i64),
            (32, true) => Value::Int64(low as i32 as i64),
            (64, true) => Value::Int64(low as i64),
            (128, false) => Value::from_u128(self.bits.low_u128()),
            (128, true) => Value::from_i128(self.bits.low_u128() as i128),
            (256, false) => Value::UInt256(Box::new(self.bits)),
            _ => Value::Int256(Box::new(self.bits.as_i256())),
        }
    }

    /** The low 64 bits as an `i64`: `static_cast<Int64>` of the integer. */
    pub(crate) fn low_i64(self) -> i64 {
        self.bits.0[0] as i64
    }

    /** The value as a signed 256-bit integer; only for values that fit `Int256`. */
    pub(crate) fn as_i256(self) -> I256 {
        self.bits.as_i256()
    }

    /** The nearest `f64`. */
    pub(crate) fn to_f64(self) -> f64 {
        if self.negative {
            self.bits.as_i256().to_f64()
        } else {
            self.bits.to_f64()
        }
    }

    pub(crate) fn is_zero(self) -> bool {
        self.bits.is_zero()
    }

    pub(crate) fn is_negative(self) -> bool {
        self.negative
    }
}

impl std::fmt::Display for Int {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.negative {
            write!(f, "{}", self.bits.as_i256())
        } else {
            write!(f, "{}", self.bits)
        }
    }
}

/** A float family. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FloatTy {
    F16,
    BF16,
    F32,
    F64,
}

impl FloatTy {
    pub(crate) fn of(t: &DataType) -> Option<FloatTy> {
        match t {
            DataType::Float16 => Some(FloatTy::F16),
            DataType::BFloat16 => Some(FloatTy::BF16),
            DataType::Float32 => Some(FloatTy::F32),
            DataType::Float64 => Some(FloatTy::F64),
            _ => None,
        }
    }
}

/** How a source type's value reads as a number. */
#[derive(Debug, Clone, Copy)]
pub(crate) enum Num {
    /** An integer of the family: the integers, and `Bool`, the dates, `Time`, `Enum`, and `Interval` by their storage. */
    Int(IntTy),
    Float(FloatTy),
    /** A decimal of the scale: `Decimal`, and `DateTime64` and `Time64` by their ticks. */
    Decimal(u8),
}

impl Num {
    /** The number a value of `t` reads as; `None` for the types that are no number. */
    pub(crate) fn of(t: &DataType) -> Option<Num> {
        if let Some(int) = IntTy::of(t) {
            return Some(Num::Int(int));
        }
        if let Some(float) = FloatTy::of(t) {
            return Some(Num::Float(float));
        }
        Some(match t {
            DataType::Bool => Num::Int(IntTy::U8),
            DataType::Date => Num::Int(IntTy::U16),
            DataType::Date32 | DataType::Time => Num::Int(IntTy::I32),
            DataType::DateTime(_) => Num::Int(IntTy::U32),
            DataType::Enum8(_) => Num::Int(IntTy::I8),
            DataType::Enum16(_) => Num::Int(IntTy::I16),
            DataType::Interval(_) => Num::Int(IntTy::I64),
            DataType::Decimal { scale, .. } => Num::Decimal(*scale),
            DataType::DateTime64(precision, _) | DataType::Time64(precision) => {
                Num::Decimal(*precision)
            }
            _ => return None,
        })
    }
}
