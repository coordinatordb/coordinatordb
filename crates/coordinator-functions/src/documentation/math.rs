/*! Embedded documentation for mathematical, arithmetic, rounding, and random functions. */

use super::FunctionDocumentation;

pub static DOC_ABS_F9AC6B05: FunctionDocumentation = FunctionDocumentation {
    description: r#"Calculates the absolute value of `x`. Has no effect if `x` is of an unsigned type. If `x` is of a signed type, it returns an unsigned number."#,
    syntax: r#"abs(x)"#,
    arguments: r#"- `x` — Value to get the absolute value of"#,
    parameters: r#""#,
    returned_value: r#"The absolute value of `x`"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT abs(-0.5)
```

```response title=Response
0.5
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arithmetic"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ACOS_CBDB2632: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the arc cosine of the argument."#,
    syntax: r#"acos(x)"#,
    arguments: r#"- `x` — The value for which to find arc cosine of. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns the arc cosine of x [`Float*`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT acos(0.5);
```

```response title=Response
1.0471975511965979
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ACOSH_23EE62EE: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the inverse hyperbolic cosine."#,
    syntax: r#"acosh(x)"#,
    arguments: r#"- `x` — Hyperbolic cosine of angle. Values from the interval: `1 ≤ x < +∞`. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns the angle, in radians. Values from the interval: `0 ≤ acosh(x) < +∞`. [`Float64`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT acosh(1)
```

```response title=Response
0
```
"#,
    introduced_in: r#"20.12.0"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ASIN_62130E1B: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Calculates the arcsine of the provided argument.
For arguments in the range `[-1, 1]` it returns the value in the range of `[-pi() / 2, pi() / 2]`.
"#,
    syntax: r#"asin(x)"#,
    arguments: r#"- `x` — Argument for which to calculate arcsine of. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns the arcsine value of the provided argument `x` [`Float64`](/reference/data-types/float)"#,
    examples: r#"**inverse**

```sql title=Query
SELECT asin(1.0) = pi() / 2, sin(asin(1)), asin(sin(1))
```

```response title=Response
1 1 1
```

**float32**

```sql title=Query
SELECT toTypeName(asin(1.0::Float32))
```

```response title=Response
Float64
```

**nan**

```sql title=Query
SELECT asin(1.1), asin(-2), asin(inf), asin(nan)
```

```response title=Response
nan nan nan nan
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ASINH_F6CB8E42: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the inverse hyperbolic sine."#,
    syntax: r#"asinh(x)"#,
    arguments: r#"- `x` — Hyperbolic sine of angle. Values from the interval: `-∞ < x < +∞`. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns the angle, in radians. Values from the interval: `-∞ < asinh(x) < +∞`. [`Float64`](/reference/data-types/float)"#,
    examples: r#"**Basic usage**

```sql title=Query
SELECT asinh(0)
```

```response title=Response
0
```
"#,
    introduced_in: r#"20.12.0"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ATAN_6D86BCDC: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the arc tangent of the argument."#,
    syntax: r#"atan(x)"#,
    arguments: r#"- `x` — The value for which to find arc tangent of. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns the arc tangent of `x`. [`Float*`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT atan(1);
```

```response title=Response
0.7853981633974483
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ATAN2_CF36371C: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the atan2 as the angle in the Euclidean plane, given in radians, between the positive x axis and the ray to the point `(x, y) ≠ (0, 0)`."#,
    syntax: r#"atan2(y, x)"#,
    arguments: r#"- `y` — y-coordinate of the point through which the ray passes. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`BFloat16`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)
- `x` — x-coordinate of the point through which the ray passes. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`BFloat16`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns the angle `θ` such that `-π < θ ≤ π`, in radians [`Float64`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT atan2(1, 1)
```

```response title=Response
0.7853981633974483
```
"#,
    introduced_in: r#"20.12.0"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ATANH_03D734A4: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the inverse hyperbolic tangent."#,
    syntax: r#"atanh(x)"#,
    arguments: r#"- `x` — Hyperbolic tangent of angle. Values from the interval: -1 < x < 1. `(U)Int*`, `Float*` or `Decimal*`. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns the angle, in radians. Values from the interval: -∞ < atanh(x) < +∞ [`Float64`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT atanh(0)
```

```response title=Response
0
```
"#,
    introduced_in: r#"20.12.0"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_CEIL_6FEE666D: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`floor`](#floor) but returns the smallest rounded number greater than or equal to `x`.
If rounding causes an overflow (for example, `ceil(255, -1)`), the result is undefined."#,
    syntax: r#"ceil(x[, N])"#,
    arguments: r#"- `x` — The value to round. [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal) or [`(U)Int*`](/reference/data-types/int-uint)
- `N` — Optional. The number of decimal places to round to. Defaults to zero, which means rounding to an integer. Can be negative. [`(U)Int*`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a rounded number of the same type as `x`. [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal) or [`(U)Int*`](/reference/data-types/int-uint)"#,
    examples: r#"**Basic usage**

```sql title=Query
SELECT ceil(123.45, 1) AS rounded
```

```response title=Response
┌─rounded─┐
│   123.5 │
└─────────┘
```

**Negative precision**

```sql title=Query
SELECT ceil(123.45, -1)
```

```response title=Response
┌─ceil(123.45, -1)─┐
│                 130 │
└─────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Rounding"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_COS_4D00D79B: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the cosine of the argument."#,
    syntax: r#"cos(x)"#,
    arguments: r#"- `x` — The angle in radians. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns the cosine of `x`. [`Float*`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT cos(0);
```

```response title=Response
1
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_COSH_1A9B5EE1: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the hyperbolic cosine of the argument."#,
    syntax: r#"cosh(x)"#,
    arguments: r#"- `x` — The angle, in radians. Values from the interval: `-∞ < x < +∞`. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns values from the interval: `1 ≤ cosh(x) < +∞` [`Float64`](/reference/data-types/float)"#,
    examples: r#"**Basic usage**

```sql title=Query
SELECT cosh(0)
```

```response title=Response
1
```
"#,
    introduced_in: r#"20.12.0"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_DEGREES_18DAEE01: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts radians to degrees."#,
    syntax: r#"degrees(x)"#,
    arguments: r#"- `x` — Input in radians. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns the value of `x` in degrees. [`Float64`](/reference/data-types/float)"#,
    examples: r#"**Basic usage**

```sql title=Query
SELECT degrees(3.141592653589793)
```

```response title=Response
180
```
"#,
    introduced_in: r#"22.2.0"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_E_E1671797: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns Euler's constant (e)."#,
    syntax: r#"e()"#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#"Returns Euler's constant [`Float64`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT e();
```

```response title=Response
2.718281828459045
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_EXP_B0AB0254: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns e raised to the power of `x`, where `x` is the given argument to the function."#,
    syntax: r#"exp(x)"#,
    arguments: r#"- `x` — The exponent. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns `e^x` [`Float*`](/reference/data-types/float)"#,
    examples: r#"**Basic usage**

```sql title=Query
SELECT round(exp(-1), 4)
```

```response title=Response
┌─round(exp(-1), 4)─┐
│            0.3679 │
└───────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_FLOOR_75158758: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the largest rounded number less than or equal to `x`, where the rounded number is a multiple of `1 / 10 * N`, or the nearest number of the appropriate data type if `1 / 10 * N` isn't exact.

Integer arguments may be rounded with a negative `N` argument.
With non-negative `N` the function returns `x`.

If rounding causes an overflow (for example, `floor(-128, -1)`), the result is undefined."#,
    syntax: r#"floor(x[, N])"#,
    arguments: r#"- `x` — The value to round. [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal) or [`(U)Int*`](/reference/data-types/int-uint)
- `N` — Optional. The number of decimal places to round to. Defaults to zero, which means rounding to an integer. Can be negative. [`(U)Int*`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a rounded number of the same type as `x`. [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal) or [`(U)Int*`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT floor(123.45, 1) AS rounded
```

```response title=Response
┌─rounded─┐
│   123.4 │
└─────────┘
```

**Negative precision**

```sql title=Query
SELECT floor(123.45, -1)
```

```response title=Response
┌─floor(123.45, -1)─┐
│               120 │
└───────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Rounding"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ISFINITE_9AEDE895: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns `1` if the Float32 or Float64, or BFloat16 argument not infinite and not a `NaN`,
otherwise this function returns `0`.
"#,
    syntax: r#"is_finite(x)"#,
    arguments: r#"- `x` — Number to check for finiteness. [`Float*`](/reference/data-types/float) or [`BFloat16`](/reference/data-types/float)"#,
    parameters: r#""#,
    returned_value: r#"`1` if x is not infinite and not `NaN`, otherwise `0`."#,
    examples: r#"**Test if a number is finite**

```sql title=Query
SELECT is_finite(inf)
```

```response title=Response
0
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arithmetic"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ISINFINITE_52B5D9D6: FunctionDocumentation = FunctionDocumentation {
    description: r#"
    Returns `1` if the Float32 or Float64, or BFloat16 argument is infinite, otherwise this function returns `0`.
    Note that `0` is returned for a `NaN`.
"#,
    syntax: r#"is_infinite(x)"#,
    arguments: r#"- `x` — Number to check for infiniteness. [`Float*`](/reference/data-types/float) or [`BFloat16`](/reference/data-types/float)"#,
    parameters: r#""#,
    returned_value: r#"`1` if x is infinite, otherwise `0` (including for `NaN`)."#,
    examples: r#"**Test if a number is infinite**

```sql title=Query
SELECT is_infinite(inf), is_infinite(NaN), is_infinite(10))
```

```response title=Response
1 0 0
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arithmetic"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ISNAN_22F89537: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns `1` if the Float32 or Float64, or BFloat16 argument is `NaN`, otherwise returns `0`."#,
    syntax: r#"is_nan(x)"#,
    arguments: r#"- `x` — Argument to evaluate for if it is `NaN`. [`Float*`](/reference/data-types/float) or [`BFloat16`](/reference/data-types/float)"#,
    parameters: r#""#,
    returned_value: r#"`1` if `NaN`, otherwise `0`"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT is_nan(NaN)
```

```response title=Response
1
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arithmetic"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_LOG_DC1D71BB: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the natural logarithm of the argument."#,
    syntax: r#"ln(x)"#,
    arguments: r#"- `x` — The number for which to compute the natural logarithm of. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns the natural logarithm of `x`. [`Float*`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT ln(10);
```

```response title=Response
2.302585092994046
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_LOG10_D535E755: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the decimal logarithm of the argument."#,
    syntax: r#"log10(x)"#,
    arguments: r#"- `x` — Number for which to compute the decimal logarithm of. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns the decimal logarithm of `x`. [`Float*`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT log10(100);
```

```response title=Response
2
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_LOG2_7B1A5A4D: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the binary logarithm of the argument."#,
    syntax: r#"log2(x)"#,
    arguments: r#"- `x` — The number for which to compute the binary logarithm of. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns the binary logarithm of `x`. [`Float*`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT log2(8);
```

```response title=Response
3
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_PI_72AB8AF5: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns pi (π)."#,
    syntax: r#"pi()"#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#"Returns pi [`Float64`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT pi();
```

```response title=Response
3.141592653589793
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_POW_30D7E049: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns x raised to the power of y."#,
    syntax: r#"pow(x, y)"#,
    arguments: r#"- `x` — The base. [`(U)Int8/16/32/64`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`BFloat16`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)
- `y` — The exponent. [`(U)Int8/16/32/64`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`BFloat16`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns x^y [`Float64`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT pow(2, 3);
```

```response title=Response
8
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_RADIANS_017969BA: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts degrees to radians."#,
    syntax: r#"radians(x)"#,
    arguments: r#"- `x` — Input in degrees. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns value in radians [`Float64`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT radians(180)
```

```response title=Response
3.141592653589793
```
"#,
    introduced_in: r#"22.2.0"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_RAND_34D1C350: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns a random `UInt32` number with uniform distribution.

Uses a linear congruential generator with an initial state obtained from the system, which means that while it appears random, it's not truly random and can be predictable if the initial state is known.
For scenarios where true randomness is crucial, consider using alternative methods like system-level calls or integrating with external libraries.
"#,
    syntax: r#"random_uint32([x])"#,
    arguments: r#"- `x` — Optional and ignored. The only purpose of the argument is to prevent [common subexpression elimination](/reference/functions/regular-functions/overview#common-subexpression-elimination) when the same function call is used multiple times in a query. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns a random number of type `UInt32`. [`UInt32`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT random_uint32();
```

```response title=Response
1569354847
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Random Number"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_RAND64_D06FB237: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns a random distributed `UInt64` number with uniform distribution.

Uses a linear congruential generator with an initial state obtained from the system, which means that while it appears random, it's not truly random and can be predictable if the initial state is known.
For scenarios where true randomness is crucial, consider using alternative methods like system-level calls or integrating with external libraries.
"#,
    syntax: r#"random_uint64([x])"#,
    arguments: r#"- `x` — Optional and ignored. The only purpose of the argument is to prevent [common subexpression elimination](/reference/functions/regular-functions/overview#common-subexpression-elimination) when the same function call is used multiple times in a query. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns a random UInt64 number with uniform distribution. [`UInt64`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT random_uint64();
```

```response title=Response
15030268859237645412
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Random Number"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_RANDOMFIXEDSTRING_8BF81A1E: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Generates a random fixed-size string with the specified number of character.
The returned characters are not necessarily ASCII characters, i.e. they may not be printable.
"#,
    syntax: r#"random_fixed_string(length)"#,
    arguments: r#"- `length` — Length of the string in bytes. [`UInt*`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a string filled with random bytes. [`FixedString`](/reference/data-types/fixedstring)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT random_fixed_string(13) AS rnd, toTypeName(rnd)
```

```response title=Response
┌─rnd────────┬─toTypeName(random_fixed_string(13))─┐
│ j▒h㋖HɨZ'▒ │ FixedString(13)                   │
└────────────┴───────────────────────────────────┘
```
"#,
    introduced_in: r#"20.5.0"#,
    categories: r#"Random Number"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_RANDOMPRINTABLEASCII_D5F703C7: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Generates a random [ASCII](https://en.wikipedia.org/wiki/ASCII#Printable_characters) string with the specified number of characters.

If you pass `length < 0`, the behavior of the function is undefined.
"#,
    syntax: r#"random_printable_ascii(length[, x])"#,
    arguments: r#"- `length` — String length in bytes. [`(U)Int*`](/reference/data-types/int-uint)
- `x` — Optional and ignored. The only purpose of the argument is to prevent [common subexpression elimination](/reference/functions/regular-functions/overview#common-subexpression-elimination) when the same function call is used multiple times in a query. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns a string with a random set of ASCII printable characters. [`String`](/reference/data-types/string)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT number, random_printable_ascii(30) AS str, length(str) FROM system.numbers LIMIT 3
```

```response title=Response
┌─number─┬─str────────────────────────────┬─length(random_printable_ascii(30))─┐
│      0 │ SuiCOSTvC0csfABSw=UcSzp2.`rv8x │                               30 │
│      1 │ 1Ag NlJ &RCN:*>HVPG;PE-nO"SUFD │                               30 │
│      2 │ /"+<"with:=LjJ Vm!c&hI*m#XTfzz │                               30 │
└────────┴────────────────────────────────┴──────────────────────────────────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"Random Number"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_RANDOMSTRING_9AF24B16: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Generates a random string with the specified number of characters.
The returned characters are not necessarily ASCII characters, i.e. they may not be printable.
"#,
    syntax: r#"random_string(length[, x])"#,
    arguments: r#"- `length` — Length of the string in bytes. [`(U)Int*`](/reference/data-types/int-uint)
- `x` — Optional and ignored. The only purpose of the argument is to prevent [common subexpression elimination](/reference/functions/regular-functions/overview#common-subexpression-elimination) when the same function call is used multiple times in a query. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns a string filled with random bytes. [`String`](/reference/data-types/string)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT random_string(5) AS str FROM numbers(2)
```

```response title=Response
���
�v6B�
```
"#,
    introduced_in: r#"20.5.0"#,
    categories: r#"Random Number"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_ROUND_9BBD993D: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Rounds a value to a specified number of decimal places `N`.

- If `N > 0`, the function rounds to the right of the decimal point.
- If `N < 0`, the function rounds to the left of the decimal point.
- If `N = 0`, the function rounds to the next integer.

The function returns the nearest number of the specified order, breaking ties away from zero across floats, decimals, and integers. Use `round_even` for banker's rounding (ties to even).

If rounding causes an overflow (for example, `round(255, -1)`), the result is undefined."#,
    syntax: r#"round(x[, N])"#,
    arguments: r#"- `x` — A number to round. [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal) or [`(U)Int*`](/reference/data-types/int-uint)
- `N` — Optional. The number of decimal places to round to. Defaults to `0`. [`(U)Int*`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a rounded number of the same type as `x`. [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal) or [`(U)Int*`](/reference/data-types/int-uint)"#,
    examples: r#"**Float inputs**

```sql title=Query
SELECT number / 2 AS x, round(x) FROM system.numbers LIMIT 3;
```

```response title=Response
┌───x─┬─round(x)─┐
│   0 │        0 │
│ 0.5 │        1 │
│   1 │        1 │
└─────┴──────────┘
```

**Decimal inputs**

```sql title=Query
SELECT cast(number / 2 AS  Decimal(10,4)) AS x, round(x) FROM system.numbers LIMIT 3;
```

```response title=Response
┌───x─┬─round(x)─┐
│   0 │        0 │
│ 0.5 │        1 │
│   1 │        1 │
└─────┴──────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Rounding"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_SIGN_04B29480: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the sign of a real number."#,
    syntax: r#"sign(x)"#,
    arguments: r#"- `x` — Values from -∞ to +∞. [`(U)Int*`](/reference/data-types/int-uint) or [`Decimal*`](/reference/data-types/decimal) or [`Float*`](/reference/data-types/float)"#,
    parameters: r#""#,
    returned_value: r#"Returns `-1` for `x < 0`, `0` for `x = 0`, `1` for `x > 0`. [`Int8`](/reference/data-types/int-uint)"#,
    examples: r#"**Sign for zero**

```sql title=Query
SELECT sign(0)
```

```response title=Response
0
```

**Sign for positive**

```sql title=Query
SELECT sign(1)
```

```response title=Response
1
```

**Sign for negative**

```sql title=Query
SELECT sign(-1)
```

```response title=Response
-1
```
"#,
    introduced_in: r#"21.2.0"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_SIN_7D27E4A7: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the sine of the argument."#,
    syntax: r#"sin(x)"#,
    arguments: r#"- `x` — The number whose sine will be returned. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns the sine of x."#,
    examples: r#"**simple**

```sql title=Query
SELECT sin(1.23)
```

```response title=Response
0.9424888019316975
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_SINH_A7CD83FE: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the hyperbolic sine."#,
    syntax: r#"sinh(x)"#,
    arguments: r#"- `x` — The angle, in radians. Values from the interval: -∞ < x < +∞. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns values from the interval: -∞ < sinh(x) < +∞ [`Float64`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT sinh(0)
```

```response title=Response
0
```
"#,
    introduced_in: r#"20.12.0"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_SQRT_DD1DE98E: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the square root of the argument."#,
    syntax: r#"sqrt(x)"#,
    arguments: r#"- `x` — The number for which to find the square root of. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns the square root of x [`Float*`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT sqrt(16);
```

```response title=Response
4
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TAN_5B2D4484: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the tangent of the argument."#,
    syntax: r#"tan(x)"#,
    arguments: r#"- `x` — The angle in radians. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns the tangent of `x`. [`Float*`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT tan(0);
```

```response title=Response
0
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TANH_5C0DBBA3: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the hyperbolic tangent."#,
    syntax: r#"tanh(x)"#,
    arguments: r#"- `x` — The angle in radians. Values from the interval: -∞ < x < +∞. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns values from the interval: -1 < tanh(x) < 1 [`Float*`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT tanh(0)
```

```response title=Response
0
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TRUNC_DE501066: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`floor`](#floor) but returns the rounded number with the largest absolute value less than or equal to that of `x`."#,
    syntax: r#"trunc(x[, N])"#,
    arguments: r#"- `x` — The value to round. [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal) or [`(U)Int*`](/reference/data-types/int-uint)
- `N` — Optional. The number of decimal places to round to. Defaults to zero, which means rounding to an integer. [`(U)Int*`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a rounded number of the same type as `x`. [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal) or [`(U)Int*`](/reference/data-types/int-uint)"#,
    examples: r#"**Basic usage**

```sql title=Query
SELECT trunc(123.499, 1) AS res;
```

```response title=Response
┌───res─┐
│ 123.4 │
└───────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Rounding"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_MOD_AD148A3C: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the remainder of division."#,
    syntax: r#"mod(dividend, divisor)"#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#"Arithmetic"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_INT_DIV: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes the integer quotient of `a / b`, truncating toward zero. Raises `ILLEGAL_DIVISION` when dividing by zero, on signed `MIN / -1`, or when a floating-point quotient falls outside the integer result range."#,
    syntax: r#"int_div(a, b)"#,
    arguments: r#"- `a` — Dividend (integer, float, or `Decimal`).
- `b` — Divisor (integer, float, or `Decimal`)."#,
    parameters: r#""#,
    returned_value: r#"Integer quotient with the dividend's integer width and signedness if either operand is signed."#,
    examples: r#"SELECT int_div(7, 2), int_div(-7, 2);"#,
    introduced_in: r#"0.1.18"#,
    categories: r#"Arithmetic"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_RANDOM_FLOAT64: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns a pseudo-random `Float64` value uniformly distributed in the half-open interval `[0.0, 1.0)` with 53 bits of precision."#,
    syntax: r#"random_float64([x])"#,
    arguments: r#"- `x` — Optional ignored argument used to prevent common subexpression elimination when called multiple times in one query."#,
    parameters: r#""#,
    returned_value: r#"A pseudo-random `Float64` in `[0.0, 1.0)`."#,
    examples: r#"SELECT random_float64();"#,
    introduced_in: r#"0.1.18"#,
    categories: r#"Random Number"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_RANDOM_UNIFORM: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns a pseudo-random `Float64` uniformly distributed in `[min, max)` (or `min` when `min = max`)."#,
    syntax: r#"random_uniform(min, max[, x])"#,
    arguments: r#"- `min` — Finite lower bound (numeric).
- `max` — Finite upper bound (numeric, must satisfy `min <= max`).
- `x` — Optional ignored argument to prevent common subexpression elimination."#,
    parameters: r#""#,
    returned_value: r#"A pseudo-random `Float64` in `[min, max)`."#,
    examples: r#"SELECT random_uniform(10, 20);"#,
    introduced_in: r#"0.1.18"#,
    categories: r#"Random Number"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_RANDOM_NORMAL: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns a pseudo-random `Float64` drawn from a normal (Gaussian) distribution with mean `mean` and standard deviation `stddev` (defaults to standard normal `mean = 0`, `stddev = 1`)."#,
    syntax: r#"random_normal([mean, stddev[, x]])"#,
    arguments: r#"- `mean` — Optional finite mean (default `0.0`).
- `stddev` — Optional finite standard deviation `>= 0` (default `1.0`).
- `x` — Optional ignored argument to prevent common subexpression elimination."#,
    parameters: r#""#,
    returned_value: r#"A normally distributed `Float64`."#,
    examples: r#"SELECT random_normal(), random_normal(100, 15);"#,
    introduced_in: r#"0.1.18"#,
    categories: r#"Random Number"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_RANDOM_EXPONENTIAL: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns a pseudo-random `Float64` drawn from an exponential distribution with rate parameter `lambda > 0` (mean `1 / lambda`)."#,
    syntax: r#"random_exponential(lambda[, x])"#,
    arguments: r#"- `lambda` — Finite rate parameter `> 0`.
- `x` — Optional ignored argument to prevent common subexpression elimination."#,
    parameters: r#""#,
    returned_value: r#"A non-negative exponentially distributed `Float64`."#,
    examples: r#"SELECT random_exponential(0.5);"#,
    introduced_in: r#"0.1.18"#,
    categories: r#"Random Number"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_RANDOM_POISSON: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns a pseudo-random `UInt64` drawn from a Poisson distribution with mean/rate `lambda >= 0`."#,
    syntax: r#"random_poisson(lambda[, x])"#,
    arguments: r#"- `lambda` — Finite mean/rate parameter in `[0, 1e15]`.
- `x` — Optional ignored argument to prevent common subexpression elimination."#,
    parameters: r#""#,
    returned_value: r#"A Poisson-distributed `UInt64` event count."#,
    examples: r#"SELECT random_poisson(5.0);"#,
    introduced_in: r#"0.1.18"#,
    categories: r#"Random Number"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_RANDOM_BERNOULLI: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns `1` with probability `p` and `0` with probability `1 - p`."#,
    syntax: r#"random_bernoulli(p[, x])"#,
    arguments: r#"- `p` — Finite success probability in `[0, 1]`.
- `x` — Optional ignored argument to prevent common subexpression elimination."#,
    parameters: r#""#,
    returned_value: r#"`UInt8` (`0` or `1`)."#,
    examples: r#"SELECT random_bernoulli(0.25);"#,
    introduced_in: r#"0.1.18"#,
    categories: r#"Random Number"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_RANDOM_BINOMIAL: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns a pseudo-random `UInt64` drawn from a binomial distribution `Bin(n, p)` representing the number of successes in `n` independent trials with success probability `p`."#,
    syntax: r#"random_binomial(n, p[, x])"#,
    arguments: r#"- `n` — Non-negative integer number of trials in `[0, 1e15]`.
- `p` — Finite success probability in `[0, 1]`.
- `x` — Optional ignored argument to prevent common subexpression elimination."#,
    parameters: r#""#,
    returned_value: r#"A binomially distributed `UInt64` count in `[0, n]`."#,
    examples: r#"SELECT random_binomial(100, 0.3);"#,
    introduced_in: r#"0.1.18"#,
    categories: r#"Random Number"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_RANDOM_ZIPF: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns a pseudo-random 1-based rank in `[1, n]` drawn from a Zipf distribution with skewness exponent `s > 0` (`P(k) ∝ k^(-s)`)."#,
    syntax: r#"random_zipf(s, n[, x])"#,
    arguments: r#"- `s` — Finite skewness exponent `> 0`.
- `n` — Positive integer number of elements in `[1, 1e15]`.
- `x` — Optional ignored argument to prevent common subexpression elimination."#,
    parameters: r#""#,
    returned_value: r#"A Zipf-distributed `UInt64` rank in `[1, n]`."#,
    examples: r#"SELECT random_zipf(1.2, 1000);"#,
    introduced_in: r#"0.1.18"#,
    categories: r#"Random Number"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_BINOM: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes the exact binomial coefficient `C(n, k)` (the number of ways to choose `k` items from `n`). Returns `0` when `k < 0` or `k > n`."#,
    syntax: r#"binom(n, k)"#,
    arguments: r#"- `n` — Non-negative integer total count.
- `k` — Integer subset size."#,
    parameters: r#""#,
    returned_value: r#"`Int64` binomial coefficient."#,
    examples: r#"SELECT binom(10, 3);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_CBRT: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the real cube root of `x`."#,
    syntax: r#"cbrt(x)"#,
    arguments: r#"- `x` — Numeric value."#,
    parameters: r#""#,
    returned_value: r#"`Float64` cube root of `x`."#,
    examples: r#"SELECT cbrt(27);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_CEILING: FunctionDocumentation = FunctionDocumentation {
    description: r#"Alias of `ceil`: rounds `x` up toward positive infinity to `N` decimal places."#,
    syntax: r#"ceiling(x[, N])"#,
    arguments: r#"- `x` — Numeric value.
- `N` — Optional integer number of decimal places (default `0`)."#,
    parameters: r#""#,
    returned_value: r#"Rounded value of the same numeric type as `x`."#,
    examples: r#"SELECT ceiling(2.1);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Rounding"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_CLAMP: FunctionDocumentation = FunctionDocumentation {
    description: r#"Constrains `x` to the closed interval `[min_val, max_val]`."#,
    syntax: r#"clamp(x, min_val, max_val)"#,
    arguments: r#"- `x` — Numeric value to clamp.
- `min_val` — Lower bound.
- `max_val` — Upper bound (must be `>= min_val`)."#,
    parameters: r#""#,
    returned_value: r#"Clamped value in the common numeric supertype."#,
    examples: r#"SELECT clamp(15, 0, 10);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_COMBINATION: FunctionDocumentation = FunctionDocumentation {
    description: r#"Alias of `binom`: computes the exact binomial coefficient `C(n, k)`."#,
    syntax: r#"combination(n, k)"#,
    arguments: r#"- `n` — Non-negative integer total count.
- `k` — Integer subset size."#,
    parameters: r#""#,
    returned_value: r#"`Int64` binomial coefficient."#,
    examples: r#"SELECT combination(5, 2);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_COT: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the cotangent (`1 / tan(x)`) of angle `x` in radians."#,
    syntax: r#"cot(x)"#,
    arguments: r#"- `x` — Angle in radians."#,
    parameters: r#""#,
    returned_value: r#"`Float64` cotangent of `x`."#,
    examples: r#"SELECT cot(radians(45));"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_DIV: FunctionDocumentation = FunctionDocumentation {
    description: r#"Alias of `int_div`: returns the truncating integer quotient of `a / b`."#,
    syntax: r#"div(a, b)"#,
    arguments: r#"- `a` — Dividend.
- `b` — Divisor."#,
    parameters: r#""#,
    returned_value: r#"Integer quotient truncated toward zero."#,
    examples: r#"SELECT div(7, 2);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Arithmetic"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_DIV0: FunctionDocumentation = FunctionDocumentation {
    description: r#"Divides `x` by `y` in `Float64`, returning `0.0` instead of `Inf`/`NaN` when `y` is zero."#,
    syntax: r#"div0(x, y)"#,
    arguments: r#"- `x` — Dividend.
- `y` — Divisor."#,
    parameters: r#""#,
    returned_value: r#"`Float64` quotient, or `0.0` if `y = 0`."#,
    examples: r#"SELECT div0(10, 0);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Arithmetic"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ERF: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the Gauss error function `erf(x)`."#,
    syntax: r#"erf(x)"#,
    arguments: r#"- `x` — Numeric value."#,
    parameters: r#""#,
    returned_value: r#"`Float64` error function value in `[-1, 1]`."#,
    examples: r#"SELECT erf(1.0);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ERFC: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the complementary error function `1 - erf(x)` with full precision for large positive `x`."#,
    syntax: r#"erfc(x)"#,
    arguments: r#"- `x` — Numeric value."#,
    parameters: r#""#,
    returned_value: r#"`Float64` complementary error function value."#,
    examples: r#"SELECT erfc(1.0);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_EVEN: FunctionDocumentation = FunctionDocumentation {
    description: r#"Rounds `x` away from zero to the nearest even integer."#,
    syntax: r#"even(x)"#,
    arguments: r#"- `x` — Numeric value."#,
    parameters: r#""#,
    returned_value: r#"`Float64` even integer."#,
    examples: r#"SELECT even(2.9);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Rounding"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_EXP2: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns `2` raised to the power `x`."#,
    syntax: r#"exp2(x)"#,
    arguments: r#"- `x` — Exponent."#,
    parameters: r#""#,
    returned_value: r#"`Float64` value of `2^x`."#,
    examples: r#"SELECT exp2(10);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_EXPM1: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns `exp(x) - 1` with high precision for values of `x` close to zero."#,
    syntax: r#"expm1(x)"#,
    arguments: r#"- `x` — Numeric value."#,
    parameters: r#""#,
    returned_value: r#"`Float64` value of `e^x - 1`."#,
    examples: r#"SELECT expm1(0);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_FACTORIAL: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the exact integer factorial `n!` for `n` between `0` and `33`."#,
    syntax: r#"factorial(n)"#,
    arguments: r#"- `n` — Integer in `0..=33`."#,
    parameters: r#""#,
    returned_value: r#"`Int128` factorial of `n`."#,
    examples: r#"SELECT factorial(5);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_FDIV: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the floor of floating-point division `floor(x / y)`."#,
    syntax: r#"fdiv(x, y)"#,
    arguments: r#"- `x` — Dividend.
- `y` — Divisor."#,
    parameters: r#""#,
    returned_value: r#"`Float64` floor quotient."#,
    examples: r#"SELECT fdiv(5, 2);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Arithmetic"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_FMOD: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the IEEE 754 floating-point remainder of `x / y`."#,
    syntax: r#"fmod(x, y)"#,
    arguments: r#"- `x` — Dividend.
- `y` — Divisor."#,
    parameters: r#""#,
    returned_value: r#"`Float64` remainder."#,
    examples: r#"SELECT fmod(5.5, 2.0);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Arithmetic"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_GAMMA: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the gamma function `Γ(x)` (for positive integer `n`, `gamma(n) = (n - 1)!`)."#,
    syntax: r#"gamma(x)"#,
    arguments: r#"- `x` — Numeric value."#,
    parameters: r#""#,
    returned_value: r#"`Float64` value of `Γ(x)`."#,
    examples: r#"SELECT gamma(5);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_GCD: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the non-negative greatest common divisor of two integers (`gcd(0, 0) = 0`)."#,
    syntax: r#"gcd(a, b)"#,
    arguments: r#"- `a` — First integer.
- `b` — Second integer."#,
    parameters: r#""#,
    returned_value: r#"Greatest common divisor as a 64- or 128-bit integer."#,
    examples: r#"SELECT gcd(42, 56);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_HYPOT: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes `sqrt(x^2 + y^2)` without intermediate overflow or underflow."#,
    syntax: r#"hypot(x, y)"#,
    arguments: r#"- `x` — First leg.
- `y` — Second leg."#,
    parameters: r#""#,
    returned_value: r#"`Float64` hypotenuse length."#,
    examples: r#"SELECT hypot(3, 4);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_LCM: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the non-negative least common multiple of two integers (`lcm(0, x) = 0`)."#,
    syntax: r#"lcm(a, b)"#,
    arguments: r#"- `a` — First integer.
- `b` — Second integer."#,
    parameters: r#""#,
    returned_value: r#"Least common multiple as a 64- or 128-bit integer."#,
    examples: r#"SELECT lcm(42, 56);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_LGAMMA: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the natural logarithm of the absolute value of the gamma function `ln(|Γ(x)|)`."#,
    syntax: r#"lgamma(x)"#,
    arguments: r#"- `x` — Numeric value."#,
    parameters: r#""#,
    returned_value: r#"`Float64` value of `ln(|Γ(x)|)`."#,
    examples: r#"SELECT lgamma(5);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_LOG: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes the base-10 logarithm `log(x)` when called with one argument, or the base-`base` logarithm `log(base, x)` when called with two arguments."#,
    syntax: r#"log(x) / log(base, x)"#,
    arguments: r#"- `x` — Positive numeric value (or `base, x` for arbitrary base)."#,
    parameters: r#""#,
    returned_value: r#"`Float64` logarithm."#,
    examples: r#"SELECT log(100), log(2, 8);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_LOG1P: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns `ln(1 + x)` with high precision for values of `x` close to zero."#,
    syntax: r#"log1p(x)"#,
    arguments: r#"- `x` — Numeric value."#,
    parameters: r#""#,
    returned_value: r#"`Float64` value of `ln(1 + x)`."#,
    examples: r#"SELECT log1p(0);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_NEXTAFTER: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the next representable `Float64` value after `x` in the direction of `y`."#,
    syntax: r#"nextafter(x, y)"#,
    arguments: r#"- `x` — Starting numeric value.
- `y` — Direction value."#,
    parameters: r#""#,
    returned_value: r#"Adjacent `Float64` value toward `y`."#,
    examples: r#"SELECT nextafter(1.0, 2.0);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_POWER: FunctionDocumentation = FunctionDocumentation {
    description: r#"Alias of `pow`: raises `x` to the power `y`."#,
    syntax: r#"power(x, y)"#,
    arguments: r#"- `x` — Base.
- `y` — Exponent."#,
    parameters: r#""#,
    returned_value: r#"`Float64` value of `x^y`."#,
    examples: r#"SELECT power(2, 10);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ROUND_EVEN: FunctionDocumentation = FunctionDocumentation {
    description: r#"Rounds `x` to `N` decimal places using banker's rounding (ties to the nearest even digit)."#,
    syntax: r#"round_even(x[, N])"#,
    arguments: r#"- `x` — Numeric value.
- `N` — Optional integer number of decimal places (default `0`)."#,
    parameters: r#""#,
    returned_value: r#"Rounded value of the same numeric type as `x`."#,
    examples: r#"SELECT round_even(2.5), round_even(3.5);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Rounding"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ROUNDBANKERS: FunctionDocumentation = FunctionDocumentation {
    description: r#"Alias of `round_even`: rounds `x` to `N` decimal places using banker's rounding (ties to even)."#,
    syntax: r#"roundbankers(x[, N])"#,
    arguments: r#"- `x` — Numeric value.
- `N` — Optional integer number of decimal places (default `0`)."#,
    parameters: r#""#,
    returned_value: r#"Rounded value of the same numeric type as `x`."#,
    examples: r#"SELECT roundbankers(2.5);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Rounding"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_SAFE_DIVIDE: FunctionDocumentation = FunctionDocumentation {
    description: r#"Divides `x` by `y` in `Float64`, returning `NULL` when `y` is zero."#,
    syntax: r#"safe_divide(x, y)"#,
    arguments: r#"- `x` — Dividend.
- `y` — Divisor."#,
    parameters: r#""#,
    returned_value: r#"`Nullable(Float64)` quotient, or `NULL` if `y = 0`."#,
    examples: r#"SELECT safe_divide(10, 0);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Arithmetic"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_SIGNBIT: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns `1` if the IEEE 754 sign bit of `x` is set (including `-0.0` and `-inf`), else `0`."#,
    syntax: r#"signbit(x)"#,
    arguments: r#"- `x` — Numeric value."#,
    parameters: r#""#,
    returned_value: r#"`UInt8` (`0` or `1`)."#,
    examples: r#"SELECT signbit(-0.0), signbit(0.0);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TRUNCATE: FunctionDocumentation = FunctionDocumentation {
    description: r#"Alias of `trunc`: truncates `x` toward zero to `N` decimal places."#,
    syntax: r#"truncate(x[, N])"#,
    arguments: r#"- `x` — Numeric value.
- `N` — Optional integer number of decimal places (default `0`)."#,
    parameters: r#""#,
    returned_value: r#"Truncated value of the same numeric type as `x`."#,
    examples: r#"SELECT truncate(-2.9);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Rounding"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_WIDTH_BUCKET: FunctionDocumentation = FunctionDocumentation {
    description: r#"Assigns `x` to an equi-width histogram bucket in `0..=count+1` over `[min_val, max_val)` (supports ascending and descending bounds)."#,
    syntax: r#"width_bucket(x, min_val, max_val, count)"#,
    arguments: r#"- `x` — Numeric value to classify.
- `min_val` — Finite lower bound.
- `max_val` — Finite upper bound (distinct from `min_val`).
- `count` — Positive integer number of buckets."#,
    parameters: r#""#,
    returned_value: r#"`Int64` bucket index (`0` below range, `1..=count` in range, `count + 1` above range)."#,
    examples: r#"SELECT width_bucket(5.3, 0.2, 10.6, 5);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};
