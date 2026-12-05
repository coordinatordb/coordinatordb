/*!
 * The 256-bit integers behind `UInt256`, `Int256`, and `Decimal256`: [`U256`] and
 * [`I256`], four little-endian `u64` limbs each.
 *
 * The standard library stops at 128 bits and the crate takes no dependencies, so
 * the arithmetic is written here. Every operation the engine defines on these types
 * wraps on overflow (`wrapping_*`); the `checked_*` forms exist for Decimal, whose
 * arithmetic reports overflow instead. Signed values are two's complement over the
 * same limbs, so addition, subtraction, multiplication, and the bitwise operators
 * share one implementation and differ only in comparison, division, shifts, and
 * conversion.
 *
 * The limbs are plain `u64`s (alignment 8), not `u128`s, so a value boxed inside a
 * `Value` costs exactly 32 bytes.
 */

use std::cmp::Ordering;
use std::fmt;
use std::ops::{BitAnd, BitOr, BitXor, Not, Shl, Shr};

/**
 * An unsigned 256-bit integer, limbs least significant first.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::U256;
 *
 * let max = U256::MAX;
 * assert_eq!(max.wrapping_add(U256::ONE), U256::ZERO);
 * assert_eq!(U256::from_u128(u128::MAX).wrapping_add(U256::ONE).to_string(),
 *            "340282366920938463463374607431768211456");
 * assert_eq!("115792089237316195423570985008687907853269984665640564039457584007913129639935"
 *            .parse::<U256>().unwrap(), U256::MAX);
 * ```
 */
#[derive(Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct U256(pub [u64; 4]);

/**
 * A signed 256-bit integer in two's complement, limbs least significant first.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::I256;
 *
 * let minus_one = I256::from_i64(-1);
 * assert!(minus_one.is_negative());
 * assert_eq!(minus_one.wrapping_mul(I256::from_i64(-7)), I256::from_i64(7));
 * assert_eq!(I256::MIN.wrapping_sub(I256::ONE), I256::MAX);
 * assert_eq!("-12345678901234567890123456789012345678901".parse::<I256>().unwrap().to_string(),
 *            "-12345678901234567890123456789012345678901");
 * ```
 */
#[derive(Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct I256(pub [u64; 4]);

/** Add with carry: `(sum, carry_out)`. */
#[inline]
fn adc(a: u64, b: u64, carry: u64) -> (u64, u64) {
    let s = a as u128 + b as u128 + carry as u128;
    (s as u64, (s >> 64) as u64)
}

/** Subtract with borrow: `(difference, borrow_out)`. */
#[inline]
fn sbb(a: u64, b: u64, borrow: u64) -> (u64, u64) {
    let d = (a as u128)
        .wrapping_sub(b as u128)
        .wrapping_sub(borrow as u128);
    (d as u64, ((d >> 64) as u64) & 1)
}

/** Limb-wise wrapping sum and the final carry. */
fn limbs_add(a: &[u64; 4], b: &[u64; 4]) -> ([u64; 4], bool) {
    let mut out = [0u64; 4];
    let mut carry = 0;
    for i in 0..4 {
        let (s, c) = adc(a[i], b[i], carry);
        out[i] = s;
        carry = c;
    }
    (out, carry != 0)
}

/** Limb-wise wrapping difference and the final borrow. */
fn limbs_sub(a: &[u64; 4], b: &[u64; 4]) -> ([u64; 4], bool) {
    let mut out = [0u64; 4];
    let mut borrow = 0;
    for i in 0..4 {
        let (d, b2) = sbb(a[i], b[i], borrow);
        out[i] = d;
        borrow = b2;
    }
    (out, borrow != 0)
}

/**
 * The full 512-bit product of two 256-bit magnitudes, as eight limbs. The low four
 * limbs are the wrapping product; a non-zero high half means an unsigned overflow.
 */
fn limbs_mul_full(a: &[u64; 4], b: &[u64; 4]) -> [u64; 8] {
    let mut out = [0u64; 8];
    for i in 0..4 {
        if a[i] == 0 {
            continue;
        }
        let mut carry = 0u128;
        for j in 0..4 {
            let cur = out[i + j] as u128 + (a[i] as u128) * (b[j] as u128) + carry;
            out[i + j] = cur as u64;
            carry = cur >> 64;
        }
        let mut k = i + 4;
        while carry != 0 && k < 8 {
            let cur = out[k] as u128 + carry;
            out[k] = cur as u64;
            carry = cur >> 64;
            k += 1;
        }
    }
    out
}

/** Compare two magnitudes from the most significant limb down. */
fn limbs_cmp(a: &[u64; 4], b: &[u64; 4]) -> Ordering {
    for i in (0..4).rev() {
        match a[i].cmp(&b[i]) {
            Ordering::Equal => {}
            other => return other,
        }
    }
    Ordering::Equal
}

/** The number of leading zero bits (256 for zero). */
fn limbs_leading_zeros(a: &[u64; 4]) -> u32 {
    for i in (0..4).rev() {
        if a[i] != 0 {
            return (3 - i as u32) * 64 + a[i].leading_zeros();
        }
    }
    256
}

/** Logical shift left by `n` bits; `n >= 256` gives zero. */
fn limbs_shl(a: &[u64; 4], n: u32) -> [u64; 4] {
    if n >= 256 {
        return [0; 4];
    }
    let (limbs, bits) = ((n / 64) as usize, n % 64);
    let mut out = [0u64; 4];
    for i in (limbs..4).rev() {
        let src = i - limbs;
        out[i] = a[src] << bits;
        if bits != 0 && src > 0 {
            out[i] |= a[src - 1] >> (64 - bits);
        }
    }
    out
}

/** Logical shift right by `n` bits, filling with `fill` (0 or `u64::MAX`). */
fn limbs_shr(a: &[u64; 4], n: u32, fill: u64) -> [u64; 4] {
    if n >= 256 {
        return [fill; 4];
    }
    let (limbs, bits) = ((n / 64) as usize, n % 64);
    let mut out = [fill; 4];
    for (i, limb) in out.iter_mut().enumerate().take(4 - limbs) {
        let src = i + limbs;
        let hi = if src + 1 < 4 { a[src + 1] } else { fill };
        *limb = if bits == 0 {
            a[src]
        } else {
            (a[src] >> bits) | (hi << (64 - bits))
        };
    }
    out
}

/**
 * Unsigned long division of 256-bit magnitudes: `(quotient, remainder)`.
 *
 * A divisor that fits one limb takes the fast path of four `u128 / u64` steps; a
 * wider divisor uses binary long division over the significant bits only, which is
 * rare (both operands beyond 2^64) and still bounded by 256 iterations.
 *
 * # Panics
 *
 * Panics on a zero divisor; callers check for zero and raise `ILLEGAL_DIVISION`.
 */
fn limbs_div_rem(a: &[u64; 4], b: &[u64; 4]) -> ([u64; 4], [u64; 4]) {
    assert!(b.iter().any(|&l| l != 0), "256-bit division by zero");
    if limbs_cmp(a, b) == Ordering::Less {
        return ([0; 4], *a);
    }
    if b[1] == 0 && b[2] == 0 && b[3] == 0 {
        let d = b[0] as u128;
        let mut q = [0u64; 4];
        let mut rem = 0u128;
        for i in (0..4).rev() {
            let cur = (rem << 64) | a[i] as u128;
            q[i] = (cur / d) as u64;
            rem = cur % d;
        }
        return (q, [rem as u64, 0, 0, 0]);
    }
    let shift = limbs_leading_zeros(b) - limbs_leading_zeros(a);
    let mut divisor = limbs_shl(b, shift);
    let mut rem = *a;
    let mut q = [0u64; 4];
    for bit in (0..=shift).rev() {
        if limbs_cmp(&rem, &divisor) != Ordering::Less {
            rem = limbs_sub(&rem, &divisor).0;
            q[(bit / 64) as usize] |= 1 << (bit % 64);
        }
        divisor = limbs_shr(&divisor, 1, 0);
    }
    (q, rem)
}

/** Two's-complement negation of the limbs. */
fn limbs_neg(a: &[u64; 4]) -> [u64; 4] {
    let inverted = [!a[0], !a[1], !a[2], !a[3]];
    limbs_add(&inverted, &[1, 0, 0, 0]).0
}

/**
 * The decimal digits of a magnitude, most significant first, without a sign. Uses
 * repeated division by 10^19 so a full 78-digit value takes five divisions.
 */
fn limbs_to_decimal(mut a: [u64; 4]) -> String {
    const CHUNK: u64 = 10_000_000_000_000_000_000; // 10^19, the largest power of ten in a u64
    if a == [0; 4] {
        return "0".to_string();
    }
    let mut chunks = Vec::with_capacity(5);
    while a != [0; 4] {
        let (q, r) = limbs_div_rem(&a, &[CHUNK, 0, 0, 0]);
        chunks.push(r[0]);
        a = q;
    }
    let mut out = chunks.pop().map(|c| c.to_string()).unwrap_or_default();
    for chunk in chunks.iter().rev() {
        out.push_str(&format!("{chunk:019}"));
    }
    out
}

/**
 * Parse unsigned decimal digits into a magnitude.
 *
 * # Returns
 *
 * `None` for an empty string, a non-digit byte, or a value of 2^256 or more.
 */
fn limbs_from_decimal(digits: &[u8]) -> Option<[u64; 4]> {
    if digits.is_empty() {
        return None;
    }
    let mut acc = [0u64; 4];
    for &d in digits {
        if !d.is_ascii_digit() {
            return None;
        }
        let wide = limbs_mul_full(&acc, &[10, 0, 0, 0]);
        if wide[4..].iter().any(|&l| l != 0) {
            return None;
        }
        let (sum, carry) = limbs_add(
            &[wide[0], wide[1], wide[2], wide[3]],
            &[(d - b'0') as u64, 0, 0, 0],
        );
        if carry {
            return None;
        }
        acc = sum;
    }
    Some(acc)
}

/** The magnitude of a finite, non-negative `f64` truncated toward zero, saturating at 2^256 - 1. */
fn limbs_from_f64(f: f64) -> [u64; 4] {
    // NaN compares false with everything, so it lands here with the values below one.
    if f.is_nan() || f < 1.0 {
        return [0; 4];
    }
    if f >= 115_792_089_237_316_195_423_570_985_008_687_907_853_269_984_665_640_564_039_457_584_007_913_129_639_936.0 {
        return [u64::MAX; 4];
    }
    let bits = f.to_bits();
    let exponent = ((bits >> 52) & 0x7ff) as i32 - 1075;
    let mantissa = (bits & ((1 << 52) - 1)) | (1 << 52);
    if exponent < 0 {
        return [mantissa >> (-exponent) as u32, 0, 0, 0];
    }
    limbs_shl(&[mantissa, 0, 0, 0], exponent as u32)
}

/** The nearest `f64` of a magnitude (rounding through each limb's power of 2^64). */
fn limbs_to_f64(a: &[u64; 4]) -> f64 {
    const TWO_64: f64 = 18_446_744_073_709_551_616.0;
    let mut f = 0.0;
    for i in (0..4).rev() {
        f = f * TWO_64 + a[i] as f64;
    }
    f
}

impl U256 {
    /** Zero. */
    pub const ZERO: U256 = U256([0; 4]);
    /** One. */
    pub const ONE: U256 = U256([1, 0, 0, 0]);
    /** 2^256 - 1. */
    pub const MAX: U256 = U256([u64::MAX; 4]);

    /** The value of a `u64`. */
    pub const fn from_u64(v: u64) -> U256 {
        U256([v, 0, 0, 0])
    }

    /** The value of a `u128`. */
    pub const fn from_u128(v: u128) -> U256 {
        U256([v as u64, (v >> 64) as u64, 0, 0])
    }

    /** The low 64 bits (a wrapping conversion). */
    pub const fn low_u64(self) -> u64 {
        self.0[0]
    }

    /** The low 128 bits (a wrapping conversion). */
    pub const fn low_u128(self) -> u128 {
        self.0[0] as u128 | (self.0[1] as u128) << 64
    }

    /** The value as a `u128`, or `None` when it does not fit. */
    pub fn to_u128(self) -> Option<u128> {
        (self.0[2] == 0 && self.0[3] == 0).then(|| self.low_u128())
    }

    /** The bits reinterpreted as a signed value. */
    pub const fn as_i256(self) -> I256 {
        I256(self.0)
    }

    /** True for zero. */
    pub fn is_zero(self) -> bool {
        self.0 == [0; 4]
    }

    /** Sum modulo 2^256. */
    pub fn wrapping_add(self, rhs: U256) -> U256 {
        U256(limbs_add(&self.0, &rhs.0).0)
    }

    /** Difference modulo 2^256. */
    pub fn wrapping_sub(self, rhs: U256) -> U256 {
        U256(limbs_sub(&self.0, &rhs.0).0)
    }

    /** Product modulo 2^256. */
    pub fn wrapping_mul(self, rhs: U256) -> U256 {
        let p = limbs_mul_full(&self.0, &rhs.0);
        U256([p[0], p[1], p[2], p[3]])
    }

    /** Sum, or `None` on overflow. */
    pub fn checked_add(self, rhs: U256) -> Option<U256> {
        let (s, carry) = limbs_add(&self.0, &rhs.0);
        (!carry).then_some(U256(s))
    }

    /** Difference, or `None` when `rhs > self`. */
    pub fn checked_sub(self, rhs: U256) -> Option<U256> {
        let (d, borrow) = limbs_sub(&self.0, &rhs.0);
        (!borrow).then_some(U256(d))
    }

    /** Product, or `None` on overflow. */
    pub fn checked_mul(self, rhs: U256) -> Option<U256> {
        let p = limbs_mul_full(&self.0, &rhs.0);
        p[4..]
            .iter()
            .all(|&l| l == 0)
            .then_some(U256([p[0], p[1], p[2], p[3]]))
    }

    /**
     * Quotient and remainder, or `None` for a zero divisor.
     *
     * # Examples
     *
     * ```
     * use coordinator_types::U256;
     *
     * let (q, r) = U256::MAX.div_rem(U256::from_u64(10)).unwrap();
     * assert_eq!(r, U256::from_u64(5));
     * assert_eq!(q.wrapping_mul(U256::from_u64(10)).wrapping_add(r), U256::MAX);
     * assert!(U256::ONE.div_rem(U256::ZERO).is_none());
     * ```
     */
    pub fn div_rem(self, rhs: U256) -> Option<(U256, U256)> {
        if rhs.is_zero() {
            return None;
        }
        let (q, r) = limbs_div_rem(&self.0, &rhs.0);
        Some((U256(q), U256(r)))
    }

    /** The number of leading zero bits (256 for zero). */
    pub fn leading_zeros(self) -> u32 {
        limbs_leading_zeros(&self.0)
    }

    /** The nearest `f64`. */
    pub fn to_f64(self) -> f64 {
        limbs_to_f64(&self.0)
    }

    /** `f` truncated toward zero; NaN and values below one give zero, values beyond the range saturate. */
    pub fn from_f64_saturating(f: f64) -> U256 {
        U256(limbs_from_f64(f))
    }
}

impl I256 {
    /** Zero. */
    pub const ZERO: I256 = I256([0; 4]);
    /** One. */
    pub const ONE: I256 = I256([1, 0, 0, 0]);
    /** 2^255 - 1. */
    pub const MAX: I256 = I256([u64::MAX, u64::MAX, u64::MAX, i64::MAX as u64]);
    /** -2^255. */
    pub const MIN: I256 = I256([0, 0, 0, 1 << 63]);

    /** The value of an `i64`. */
    pub const fn from_i64(v: i64) -> I256 {
        let fill = if v < 0 { u64::MAX } else { 0 };
        I256([v as u64, fill, fill, fill])
    }

    /** The value of an `i128`. */
    pub const fn from_i128(v: i128) -> I256 {
        let fill = if v < 0 { u64::MAX } else { 0 };
        I256([v as u64, (v >> 64) as u64, fill, fill])
    }

    /** The value of a `u128`. */
    pub const fn from_u128(v: u128) -> I256 {
        I256([v as u64, (v >> 64) as u64, 0, 0])
    }

    /** The low 64 bits as an `i64` (a wrapping conversion). */
    pub const fn low_i64(self) -> i64 {
        self.0[0] as i64
    }

    /** The low 128 bits as an `i128` (a wrapping conversion). */
    pub const fn low_i128(self) -> i128 {
        (self.0[0] as u128 | (self.0[1] as u128) << 64) as i128
    }

    /** The value as an `i128`, or `None` when it does not fit. */
    pub fn to_i128(self) -> Option<i128> {
        let low = self.low_i128();
        (I256::from_i128(low) == self).then_some(low)
    }

    /** The value as an `i64`, or `None` when it does not fit. */
    pub fn to_i64(self) -> Option<i64> {
        let low = self.low_i64();
        (I256::from_i64(low) == self).then_some(low)
    }

    /** The bits reinterpreted as an unsigned value. */
    pub const fn as_u256(self) -> U256 {
        U256(self.0)
    }

    /** True below zero. */
    pub const fn is_negative(self) -> bool {
        (self.0[3] as i64) < 0
    }

    /** True for zero. */
    pub fn is_zero(self) -> bool {
        self.0 == [0; 4]
    }

    /** The absolute value as an unsigned magnitude (exact even for [`I256::MIN`]). */
    pub fn unsigned_abs(self) -> U256 {
        if self.is_negative() {
            U256(limbs_neg(&self.0))
        } else {
            U256(self.0)
        }
    }

    /** `-self` modulo 2^256 ([`I256::MIN`] stays itself). */
    pub fn wrapping_neg(self) -> I256 {
        I256(limbs_neg(&self.0))
    }

    /** Sum modulo 2^256. */
    pub fn wrapping_add(self, rhs: I256) -> I256 {
        I256(limbs_add(&self.0, &rhs.0).0)
    }

    /** Difference modulo 2^256. */
    pub fn wrapping_sub(self, rhs: I256) -> I256 {
        I256(limbs_sub(&self.0, &rhs.0).0)
    }

    /** Product modulo 2^256. */
    pub fn wrapping_mul(self, rhs: I256) -> I256 {
        let p = limbs_mul_full(&self.0, &rhs.0);
        I256([p[0], p[1], p[2], p[3]])
    }

    /** Sum, or `None` when it leaves the signed range. */
    pub fn checked_add(self, rhs: I256) -> Option<I256> {
        let sum = self.wrapping_add(rhs);
        // Overflow iff both operands share a sign the sum does not.
        let overflow =
            self.is_negative() == rhs.is_negative() && sum.is_negative() != self.is_negative();
        (!overflow).then_some(sum)
    }

    /** Difference, or `None` when it leaves the signed range. */
    pub fn checked_sub(self, rhs: I256) -> Option<I256> {
        let diff = self.wrapping_sub(rhs);
        let overflow =
            self.is_negative() != rhs.is_negative() && diff.is_negative() != self.is_negative();
        (!overflow).then_some(diff)
    }

    /** Product, or `None` when it leaves the signed range. */
    pub fn checked_mul(self, rhs: I256) -> Option<I256> {
        let negative = self.is_negative() != rhs.is_negative();
        let magnitude = self.unsigned_abs().checked_mul(rhs.unsigned_abs())?;
        I256::from_sign_magnitude(negative, magnitude)
    }

    /**
     * The value `-magnitude` or `+magnitude`, or `None` when it is outside the signed
     * range (a magnitude of exactly 2^255 is representable only as negative).
     */
    pub fn from_sign_magnitude(negative: bool, magnitude: U256) -> Option<I256> {
        let limit = U256([0, 0, 0, 1 << 63]);
        match limbs_cmp(&magnitude.0, &limit.0) {
            Ordering::Less => Some(if negative {
                I256(limbs_neg(&magnitude.0))
            } else {
                I256(magnitude.0)
            }),
            Ordering::Equal if negative => Some(I256::MIN),
            _ => None,
        }
    }

    /**
     * Quotient truncated toward zero and the remainder with the dividend's sign, or
     * `None` for a zero divisor. [`I256::MIN`] / -1 wraps to [`I256::MIN`].
     */
    pub fn div_rem(self, rhs: I256) -> Option<(I256, I256)> {
        if rhs.is_zero() {
            return None;
        }
        let (q, r) = limbs_div_rem(&self.unsigned_abs().0, &rhs.unsigned_abs().0);
        let q = if self.is_negative() != rhs.is_negative() {
            limbs_neg(&q)
        } else {
            q
        };
        let r = if self.is_negative() { limbs_neg(&r) } else { r };
        Some((I256(q), I256(r)))
    }

    /** The nearest `f64`. */
    pub fn to_f64(self) -> f64 {
        let magnitude = limbs_to_f64(&self.unsigned_abs().0);
        if self.is_negative() {
            -magnitude
        } else {
            magnitude
        }
    }

    /** `f` truncated toward zero, saturating at the signed range; NaN gives zero. */
    pub fn from_f64_saturating(f: f64) -> I256 {
        if f.is_nan() {
            return I256::ZERO;
        }
        let magnitude = U256(limbs_from_f64(f.abs()));
        I256::from_sign_magnitude(f < 0.0, magnitude).unwrap_or(if f < 0.0 {
            I256::MIN
        } else {
            I256::MAX
        })
    }
}

/**
 * The bitwise operators of both types, limb by limb: two's complement makes them the
 * same for signed and unsigned values.
 */
macro_rules! bitwise_operators {
    ($t:ident) => {
        impl BitAnd for $t {
            type Output = $t;
            fn bitand(self, rhs: $t) -> $t {
                $t(std::array::from_fn(|i| self.0[i] & rhs.0[i]))
            }
        }

        impl BitOr for $t {
            type Output = $t;
            fn bitor(self, rhs: $t) -> $t {
                $t(std::array::from_fn(|i| self.0[i] | rhs.0[i]))
            }
        }

        impl BitXor for $t {
            type Output = $t;
            fn bitxor(self, rhs: $t) -> $t {
                $t(std::array::from_fn(|i| self.0[i] ^ rhs.0[i]))
            }
        }

        impl Not for $t {
            type Output = $t;
            fn not(self) -> $t {
                $t(std::array::from_fn(|i| !self.0[i]))
            }
        }

        /** Shift left by `n` bits; `n >= 256` gives zero rather than panicking. */
        impl Shl<u32> for $t {
            type Output = $t;
            fn shl(self, n: u32) -> $t {
                $t(limbs_shl(&self.0, n))
            }
        }
    };
}

bitwise_operators!(U256);
bitwise_operators!(I256);

/** Logical shift right by `n` bits; `n >= 256` gives zero rather than panicking. */
impl Shr<u32> for U256 {
    type Output = U256;
    fn shr(self, n: u32) -> U256 {
        U256(limbs_shr(&self.0, n, 0))
    }
}

/** Arithmetic shift right by `n` bits: the sign fills in, and `n >= 256` leaves only the sign. */
impl Shr<u32> for I256 {
    type Output = I256;
    fn shr(self, n: u32) -> I256 {
        let fill = if self.is_negative() { u64::MAX } else { 0 };
        I256(limbs_shr(&self.0, n, fill))
    }
}

impl Ord for U256 {
    fn cmp(&self, other: &U256) -> Ordering {
        limbs_cmp(&self.0, &other.0)
    }
}

impl PartialOrd for U256 {
    fn partial_cmp(&self, other: &U256) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for I256 {
    fn cmp(&self, other: &I256) -> Ordering {
        match (self.is_negative(), other.is_negative()) {
            (true, false) => Ordering::Less,
            (false, true) => Ordering::Greater,
            // Same sign: two's complement orders like the unsigned bits.
            _ => limbs_cmp(&self.0, &other.0),
        }
    }
}

impl PartialOrd for I256 {
    fn partial_cmp(&self, other: &I256) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl fmt::Display for U256 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&limbs_to_decimal(self.0))
    }
}

impl fmt::Debug for U256 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "U256({self})")
    }
}

impl fmt::Display for I256 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.is_negative() {
            f.write_str("-")?;
        }
        f.write_str(&limbs_to_decimal(self.unsigned_abs().0))
    }
}

impl fmt::Debug for I256 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "I256({self})")
    }
}

/**
 * The error of parsing a 256-bit integer from text: the text is empty, holds a byte
 * that is not a digit (after one optional sign), or is out of range.
 */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParseWideError;

impl fmt::Display for ParseWideError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("invalid 256-bit integer")
    }
}

impl std::error::Error for ParseWideError {}

impl std::str::FromStr for U256 {
    type Err = ParseWideError;

    /** Plain decimal digits with an optional `+`; no spaces. */
    fn from_str(s: &str) -> Result<U256, ParseWideError> {
        let digits = s.strip_prefix('+').unwrap_or(s);
        limbs_from_decimal(digits.as_bytes())
            .map(U256)
            .ok_or(ParseWideError)
    }
}

impl std::str::FromStr for I256 {
    type Err = ParseWideError;

    /** Plain decimal digits with an optional `+` or `-`; no spaces. */
    fn from_str(s: &str) -> Result<I256, ParseWideError> {
        let (negative, digits) = match s.as_bytes().first() {
            Some(b'-') => (true, &s[1..]),
            Some(b'+') => (false, &s[1..]),
            _ => (false, s),
        };
        let magnitude = limbs_from_decimal(digits.as_bytes()).ok_or(ParseWideError)?;
        I256::from_sign_magnitude(negative, U256(magnitude)).ok_or(ParseWideError)
    }
}

/** The bits of a `u128` as two limbs (low first), the `Value` holder layout. */
pub const fn u128_to_limbs(v: u128) -> [u64; 2] {
    [v as u64, (v >> 64) as u64]
}

/** A `u128` from two limbs (low first). */
pub const fn u128_from_limbs(l: [u64; 2]) -> u128 {
    l[0] as u128 | (l[1] as u128) << 64
}

#[cfg(test)]
mod tests {
    use super::*;

    /** A tiny deterministic generator so the property checks need no dependency. */
    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }
        fn u128(&mut self) -> u128 {
            (self.next() as u128) << 64 | self.next() as u128
        }
    }

    #[test]
    fn arithmetic_matches_u128_where_it_fits() {
        let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
        for _ in 0..2000 {
            let (a, b) = (rng.u128() >> 1, rng.u128() >> 1);
            let (wa, wb) = (U256::from_u128(a), U256::from_u128(b));
            assert_eq!(wa.wrapping_add(wb).to_u128(), Some(a + b));
            let (x, y) = (a >> 64, b >> 64);
            assert_eq!(
                U256::from_u128(x)
                    .wrapping_mul(U256::from_u128(y))
                    .to_u128(),
                Some(x * y)
            );
            if let (Some(quotient), Some(remainder)) = (a.checked_div(b), a.checked_rem(b)) {
                let (q, r) = wa.div_rem(wb).unwrap();
                assert_eq!(
                    (q.to_u128(), r.to_u128()),
                    (Some(quotient), Some(remainder))
                );
            }
            let (sa, sb) = (a as i128 - (b as i128), (b >> 3) as i128 + 1);
            let (q, r) = I256::from_i128(sa).div_rem(I256::from_i128(-sb)).unwrap();
            assert_eq!((q.to_i128(), r.to_i128()), (Some(sa / -sb), Some(sa % -sb)));
            assert_eq!(I256::from_i128(sa).cmp(&I256::from_i128(-sb)), sa.cmp(&-sb));
        }
    }

    #[test]
    fn division_with_wide_divisors_reconstructs_the_dividend() {
        let mut rng = Rng(42);
        for _ in 0..500 {
            let a = U256([rng.next(), rng.next(), rng.next(), rng.next()]);
            let b = U256([rng.next(), rng.next(), rng.next() >> (rng.next() % 64), 0]);
            if b.is_zero() {
                continue;
            }
            let (q, r) = a.div_rem(b).unwrap();
            assert!(r < b);
            assert_eq!(q.wrapping_mul(b).wrapping_add(r), a);
        }
    }

    #[test]
    fn decimal_text_round_trips_at_the_limits() {
        for s in [
            "0",
            "1",
            "18446744073709551616",
            "115792089237316195423570985008687907853269984665640564039457584007913129639935",
        ] {
            assert_eq!(s.parse::<U256>().unwrap().to_string(), s);
        }
        assert!(
            "115792089237316195423570985008687907853269984665640564039457584007913129639936"
                .parse::<U256>()
                .is_err()
        );
        assert_eq!(
            I256::MIN.to_string(),
            "-57896044618658097711785492504343953926634992332820282019728792003956564819968"
        );
        assert_eq!(
            I256::MAX.to_string(),
            "57896044618658097711785492504343953926634992332820282019728792003956564819967"
        );
        assert_eq!(I256::MIN.to_string().parse::<I256>().unwrap(), I256::MIN);
        assert!(
            "57896044618658097711785492504343953926634992332820282019728792003956564819968"
                .parse::<I256>()
                .is_err()
        );
        for bad in ["", "-", "+", "1 ", " 1", "1a", "--1"] {
            assert!(bad.parse::<I256>().is_err(), "{bad:?}");
        }
    }

    #[test]
    fn checked_arithmetic_detects_signed_overflow() {
        assert_eq!(I256::MAX.checked_add(I256::ONE), None);
        assert_eq!(I256::MIN.checked_sub(I256::ONE), None);
        assert_eq!(I256::MIN.checked_mul(I256::from_i64(-1)), None);
        assert_eq!(
            I256::from_i64(-3).checked_mul(I256::from_i64(4)),
            Some(I256::from_i64(-12))
        );
        assert_eq!(U256::MAX.checked_mul(U256::from_u64(2)), None);
        assert_eq!(I256::MIN.div_rem(I256::from_i64(-1)).unwrap().0, I256::MIN);
    }

    #[test]
    fn shifts_and_floats() {
        assert_eq!((U256::ONE << 255) >> 255, U256::ONE);
        assert_eq!(I256::from_i64(-8) >> 2, I256::from_i64(-2));
        assert_eq!(I256::from_i64(-8) >> 300, I256::from_i64(-1));
        assert_eq!(U256::ONE << 256, U256::ZERO);
        assert_eq!((U256::ONE << 200).to_f64(), 2f64.powi(200));
        assert_eq!(!U256::ZERO, U256::MAX);
        assert_eq!(I256::from_i64(-1) & I256::from_i64(6), I256::from_i64(6));
        assert_eq!(U256::from_u64(5) ^ U256::from_u64(3), U256::from_u64(6));
        assert_eq!(U256::from_u64(4) | U256::ONE, U256::from_u64(5));
        assert_eq!(I256::from_f64_saturating(-1e100), I256::MIN);
        assert_eq!(I256::MIN.to_f64(), -(2f64.powi(255)));
        assert_eq!(I256::from_f64_saturating(-2.9), I256::from_i64(-2));
        assert_eq!(U256::from_f64_saturating(1e300), U256::MAX);
        assert_eq!(U256::from_f64_saturating(f64::NAN), U256::ZERO);
    }
}
