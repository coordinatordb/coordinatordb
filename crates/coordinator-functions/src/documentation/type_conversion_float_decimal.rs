/*! Embedded documentation for floating-point and decimal conversion functions. */

use super::FunctionDocumentation;

pub static DOC_TOBFLOAT16_81B78273: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type BFloat16.
Throws an exception in case of an error.

See also:
- [`to_bfloat16_or_zero`](#to_bfloat16_or_zero).
- [`to_bfloat16_or_null`](#to_bfloat16_or_null).
"#,
    syntax: r#"to_bfloat16(expr)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)"#,
    parameters: r#""#,
    returned_value: r#"Returns a 16-bit brain-float value. [`BFloat16`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
to_bfloat16(to_float32(42.7)),
to_bfloat16(to_float32('42.7')),
to_bfloat16('42.7')
FORMAT one_field_per_line;
```

```response title=Response
to_bfloat16(to_float32(42.7)): 42.5
to_bfloat16(t⋯32('42.7')):    42.5
to_bfloat16('42.7'):          42.5
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOBFLOAT16ORNULL_E82134B5: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts a String input value to a value of type BFloat16.
If the string does not represent a floating point value, the function returns NULL.

Supported arguments:
- String representations of numeric values.

Unsupported arguments (return `NULL`):
- String representations of binary and hexadecimal values.
- Numeric values.

:::note
The function allows a silent loss of precision while converting from the string representation.
:::

See also:
- [`to_bfloat16`](#to_bfloat16).
- [`to_bfloat16_or_zero`](#to_bfloat16_or_zero).
"#,
    syntax: r#"to_bfloat16_or_null(x)"#,
    arguments: r#"- `x` — A String representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Reurns a 16-bit brain-float value, otherwise `NULL`. [`BFloat16`](/reference/data-types/float) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_bfloat16_or_null('0x5E'), -- unsupported arguments
       to_bfloat16_or_null('12.3'), -- typical use
       to_bfloat16_or_null('12.3456789') -- silent loss of precision
```

```response title=Response
\N
12.25
12.3125
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOBFLOAT16ORZERO_5F182B87: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts a String input value to a value of type BFloat16.
If the string does not represent a floating point value, the function returns zero.

Supported arguments:
- String representations of numeric values.

Unsupported arguments (return `0`):
- String representations of binary and hexadecimal values.
- Numeric values.

:::note
The function allows a silent loss of precision while converting from the string representation.
:::

See also:
- [`to_bfloat16`](#to_bfloat16).
- [`to_bfloat16_or_null`](#to_bfloat16_or_null).
"#,
    syntax: r#"to_bfloat16_or_zero(x)"#,
    arguments: r#"- `x` — A String representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a 16-bit brain-float value, otherwise `0`. [`BFloat16`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_bfloat16_or_zero('0x5E'), -- unsupported arguments
       to_bfloat16_or_zero('12.3'), -- typical use
       to_bfloat16_or_zero('12.3456789') -- silent loss of precision
```

```response title=Response
0
12.25
12.3125
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODECIMAL128_2129BE7D: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [`Decimal(38, S)`](/reference/data-types/decimal) with scale of `S`.
Throws an exception in case of an error.

Supported arguments:
- Values or string representations of type (U)Int*.
- Values or string representations of type Float*.

Unsupported arguments:
- Values or string representations of Float* values `NaN` and `Inf` (case-insensitive).
- String representations of binary and hexadecimal values, e.g. `SELECT to_decimal128('0xc0fe', 1);`.

:::note
An overflow can occur if the value of `expr` exceeds the bounds of `Decimal128`:`(-1*10^(38 - S), 1*10^(38 - S))`.
Excessive digits in a fraction are discarded (not rounded).
Excessive digits in the integer part will lead to an exception.
:::

:::warning
Conversions drop extra digits and could operate in an unexpected way when working with Float32/Float64 inputs as the operations are performed using floating point instructions.
For example: `to_decimal128(1.15, 2)` is equal to `1.14` because 1.15 * 100 in floating point is 114.99.
You can use a String input so the operations use the underlying integer type: `to_decimal128('1.15', 2) = 1.15`
:::
"#,
    syntax: r#"to_decimal128(expr, S)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)
- `S` — Scale parameter between 0 and 38, specifying how many digits the fractional part of a number can have. [`UInt8`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type `Decimal(38, S)` [`Decimal128(S)`](/reference/data-types/decimal)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_decimal128(99, 1) AS a, toTypeName(a) AS type_a,
    to_decimal128(99.67, 2) AS b, toTypeName(b) AS type_b,
    to_decimal128('99.67', 3) AS c, toTypeName(c) AS type_c
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
a:      99
type_a: Decimal(38, 1)
b:      99.67
type_b: Decimal(38, 2)
c:      99.67
type_c: Decimal(38, 3)
```
"#,
    introduced_in: r#"18.12.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODECIMAL128ORDEFAULT_573F1D82: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_decimal128`](#to_decimal128), this function converts an input value to a value of type [Decimal(38, S)](/reference/data-types/decimal) but returns the default value in case of an error.
"#,
    syntax: r#"to_decimal128_or_default(expr, S[, default])"#,
    arguments: r#"- `expr` — A String representation of a number. [`String`](/reference/data-types/string)
- `S` — Scale parameter between 0 and 38, specifying how many digits the fractional part of a number can have. [`UInt8`](/reference/data-types/int-uint)
- `default` — Optional. The default value to return if parsing to type Decimal128(S) is unsuccessful. [`Decimal128(S)`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Value of type Decimal(38, S) if successful, otherwise returns the default value if passed or 0 if not. [`Decimal128(S)`](/reference/data-types/decimal)"#,
    examples: r#"**Successful conversion**

```sql title=Query
SELECT to_decimal128_or_default(to_string(1/42), 18)
```

```response title=Response
0.023809523809523808
```

**Failed conversion**

```sql title=Query
SELECT to_decimal128_or_default('Inf', 0, CAST('-1', 'Decimal128(0)'))
```

```response title=Response
-1
```
"#,
    introduced_in: r#"21.11.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODECIMAL128ORNULL_B72DB85C: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [`Decimal(38, S)`](/reference/data-types/decimal) but returns `NULL` in case of an error.
Like [`to_decimal128`](#to_decimal128) but returns `NULL` instead of throwing an exception on conversion errors.

Supported arguments:
- Values or string representations of type (U)Int*.
- Values or string representations of type Float*.

Unsupported arguments (return `NULL`):
- Values or string representations of Float* values `NaN` and `Inf` (case-insensitive).
- String representations of binary and hexadecimal values.
- Values that exceed the bounds of `Decimal128`:`(-1*10^(38 - S), 1*10^(38 - S))`.

See also:
- [`to_decimal128`](#to_decimal128).
- [`to_decimal128_or_zero`](#to_decimal128_or_zero).
- [`to_decimal128_or_default`](#to_decimal128_or_default).
"#,
    syntax: r#"to_decimal128_or_null(expr, S)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)
- `S` — Scale parameter between 0 and 38, specifying how many digits the fractional part of a number can have. [`UInt8`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a Decimal(38, S) value if successful, otherwise `NULL`. [`Decimal128(S)`](/reference/data-types/decimal) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_decimal128_or_null('42.7', 2), to_decimal128_or_null('invalid', 2)
```

```response title=Response
┌─to_decimal128_or_null('42.7', 2)─┬─to_decimal128_or_null('invalid', 2)─┐
│                         42.70 │                             ᴺᵁᴸᴸ │
└───────────────────────────────┴──────────────────────────────────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODECIMAL128ORZERO_042FA698: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [Decimal(38, S)](/reference/data-types/decimal) but returns `0` in case of an error.
Like [`to_decimal128`](#to_decimal128) but returns `0` instead of throwing an exception on conversion errors.

Supported arguments:
- Values or string representations of type (U)Int*.
- Values or string representations of type Float*.

Unsupported arguments (return `0`):
- Values or string representations of Float* values `NaN` and `Inf` (case-insensitive).
- String representations of binary and hexadecimal values.

:::note
If the input value exceeds the bounds of `Decimal128`:`(-1*10^(38 - S), 1*10^(38 - S))`, the function returns `0`.
:::
"#,
    syntax: r#"to_decimal128_or_zero(expr, S)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)
- `S` — Scale parameter between 0 and 38, specifying how many digits the fractional part of a number can have. [`UInt8`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a Decimal(38, S) value if successful, otherwise `0`. [`Decimal128(S)`](/reference/data-types/decimal)"#,
    examples: r#"**Basic usage**

```sql title=Query
SELECT to_decimal128_or_zero('42.7', 2), to_decimal128_or_zero('invalid', 2)
```

```response title=Response
┌─to_decimal128_or_zero('42.7', 2)─┬─to_decimal128_or_zero('invalid', 2)─┐
│                         42.70 │                             0.00 │
└───────────────────────────────┴──────────────────────────────────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODECIMAL256_37A460F2: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [`Decimal(76, S)`](/reference/data-types/decimal) with scale of `S`. Throws an exception in case of an error.

Supported arguments:
- Values or string representations of type (U)Int*.
- Values or string representations of type Float*.

Unsupported arguments:
- Values or string representations of Float* values `NaN` and `Inf` (case-insensitive).
- String representations of binary and hexadecimal values, e.g. `SELECT to_decimal256('0xc0fe', 1);`.

:::note
An overflow can occur if the value of `expr` exceeds the bounds of `Decimal256`:`(-1*10^(76 - S), 1*10^(76 - S))`.
Excessive digits in a fraction are discarded (not rounded).
Excessive digits in the integer part will lead to an exception.
:::

:::warning
Conversions drop extra digits and could operate in an unexpected way when working with Float32/Float64 inputs as the operations are performed using floating point instructions.
For example: `to_decimal256(1.15, 2)` is equal to `1.14` because 1.15 * 100 in floating point is 114.99.
You can use a String input so the operations use the underlying integer type: `to_decimal256('1.15', 2) = 1.15`
:::
"#,
    syntax: r#"to_decimal256(expr, S)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)
- `S` — Scale parameter between 0 and 76, specifying how many digits the fractional part of a number can have. [`UInt8`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type `Decimal(76, S)`. [`Decimal256(S)`](/reference/data-types/decimal)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_decimal256(99, 1) AS a, toTypeName(a) AS type_a,
    to_decimal256(99.67, 2) AS b, toTypeName(b) AS type_b,
    to_decimal256('99.67', 3) AS c, toTypeName(c) AS type_c
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
a:      99
type_a: Decimal(76, 1)
b:      99.67
type_b: Decimal(76, 2)
c:      99.67
type_c: Decimal(76, 3)
```
"#,
    introduced_in: r#"20.8.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODECIMAL256ORDEFAULT_8CB139C5: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_decimal256`](#to_decimal256), this function converts an input value to a value of type [Decimal(76, S)](/reference/data-types/decimal) but returns the default value in case of an error.
"#,
    syntax: r#"to_decimal256_or_default(expr, S[, default])"#,
    arguments: r#"- `expr` — A String representation of a number. [`String`](/reference/data-types/string)
- `S` — Scale parameter between 0 and 76, specifying how many digits the fractional part of a number can have. [`UInt8`](/reference/data-types/int-uint)
- `default` — Optional. The default value to return if parsing to type Decimal256(S) is unsuccessful. [`Decimal256(S)`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Value of type Decimal(76, S) if successful, otherwise returns the default value if passed or 0 if not. [`Decimal256(S)`](/reference/data-types/decimal)"#,
    examples: r#"**Successful conversion**

```sql title=Query
SELECT to_decimal256_or_default(to_string(1/42), 76)
```

```response title=Response
0.023809523809523808
```

**Failed conversion**

```sql title=Query
SELECT to_decimal256_or_default('Inf', 0, CAST('-1', 'Decimal256(0)'))
```

```response title=Response
-1
```
"#,
    introduced_in: r#"21.11.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODECIMAL256ORNULL_D3A055BF: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [`Decimal(76, S)`](/reference/data-types/decimal) but returns `NULL` in case of an error.
Like [`to_decimal256`](#to_decimal256) but returns `NULL` instead of throwing an exception on conversion errors.

Supported arguments:
- Values or string representations of type (U)Int*.
- Values or string representations of type Float*.

Unsupported arguments (return `NULL`):
- Values or string representations of Float* values `NaN` and `Inf` (case-insensitive).
- String representations of binary and hexadecimal values.
- Values that exceed the bounds of `Decimal256`: `(-1 * 10^(76 - S), 1 * 10^(76 - S))`.

See also:
- [`to_decimal256`](#to_decimal256).
- [`to_decimal256_or_zero`](#to_decimal256_or_zero).
- [`to_decimal256_or_default`](#to_decimal256_or_default).
"#,
    syntax: r#"to_decimal256_or_null(expr, S)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)
- `S` — Scale parameter between 0 and 76, specifying how many digits the fractional part of a number can have. [`UInt8`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a Decimal(76, S) value if successful, otherwise `NULL`. [`Decimal256(S)`](/reference/data-types/decimal) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_decimal256_or_null('42.7', 2), to_decimal256_or_null('invalid', 2)
```

```response title=Response
┌─to_decimal256_or_null('42.7', 2)─┬─to_decimal256_or_null('invalid', 2)─┐
│                         42.70 │                             ᴺᵁᴸᴸ │
└───────────────────────────────┴──────────────────────────────────┘
```
"#,
    introduced_in: r#"20.8.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODECIMAL256ORZERO_B6DFFA8C: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [Decimal(76, S)](/reference/data-types/decimal) but returns `0` in case of an error.
Like [`to_decimal256`](#to_decimal256) but returns `0` instead of throwing an exception on conversion errors.

Supported arguments:
- Values or string representations of type (U)Int*.
- Values or string representations of type Float*.

Unsupported arguments (return `0`):
- Values or string representations of Float* values `NaN` and `Inf` (case-insensitive).
- String representations of binary and hexadecimal values.

:::note
If the input value exceeds the bounds of `Decimal256`:`(-1*10^(76 - S), 1*10^(76 - S))`, the function returns `0`.
:::

See also:
- [`to_decimal256`](#to_decimal256).
- [`to_decimal256_or_null`](#to_decimal256_or_null).
- [`to_decimal256_or_default`](#to_decimal256_or_default).
"#,
    syntax: r#"to_decimal256_or_zero(expr, S)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)
- `S` — Scale parameter between 0 and 76, specifying how many digits the fractional part of a number can have. [`UInt8`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a Decimal(76, S) value if successful, otherwise `0`. [`Decimal256(S)`](/reference/data-types/decimal)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_decimal256_or_zero('42.7', 2), to_decimal256_or_zero('invalid', 2)
```

```response title=Response
┌─to_decimal256_or_zero('42.7', 2)─┬─to_decimal256_or_zero('invalid', 2)─┐
│                         42.70 │                             0.00 │
└───────────────────────────────┴──────────────────────────────────┘
```
"#,
    introduced_in: r#"20.8.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODECIMAL32_BCA75360: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [`Decimal(9, S)`](/reference/data-types/decimal) with scale of `S`. Throws an exception in case of an error.

Supported arguments:
- Values or string representations of type (U)Int*.
- Values or string representations of type Float*.

Unsupported arguments:
- Values or string representations of Float* values `NaN` and `Inf` (case-insensitive).
- String representations of binary and hexadecimal values, e.g. `SELECT to_decimal32('0xc0fe', 1);`.

:::note
An overflow can occur if the value of `expr` exceeds the bounds of `Decimal32`:`(-1*10^(9 - S), 1*10^(9 - S))`.
Excessive digits in a fraction are discarded (not rounded).
Excessive digits in the integer part will lead to an exception.
:::

:::warning
Conversions drop extra digits and could operate in an unexpected way when working with Float32/Float64 inputs as the operations are performed using floating point instructions.
For example: `to_decimal32(1.15, 2)` is equal to `1.14` because 1.15 * 100 in floating point is 114.99.
You can use a String input so the operations use the underlying integer type: `to_decimal32('1.15', 2) = 1.15`
:::
"#,
    syntax: r#"to_decimal32(expr, S)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)
- `S` — Scale parameter between 0 and 9, specifying how many digits the fractional part of a number can have. [`UInt8`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type `Decimal(9, S)` [`Decimal32(S)`](/reference/data-types/decimal)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_decimal32(2, 1) AS a, toTypeName(a) AS type_a,
    to_decimal32(4.2, 2) AS b, toTypeName(b) AS type_b,
    to_decimal32('4.2', 3) AS c, toTypeName(c) AS type_c
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
a:      2
type_a: Decimal(9, 1)
b:      4.2
type_b: Decimal(9, 2)
c:      4.2
type_c: Decimal(9, 3)
```
"#,
    introduced_in: r#"18.12.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODECIMAL32ORDEFAULT_9DCF20C0: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_decimal32`](#to_decimal32), this function converts an input value to a value of type [Decimal(9, S)](/reference/data-types/decimal) but returns the default value in case of an error.
"#,
    syntax: r#"to_decimal32_or_default(expr, S[, default])"#,
    arguments: r#"- `expr` — A String representation of a number. [`String`](/reference/data-types/string)
- `S` — Scale parameter between 0 and 9, specifying how many digits the fractional part of a number can have. [`UInt8`](/reference/data-types/int-uint)
- `default` — Optional. The default value to return if parsing to type Decimal32(S) is unsuccessful. [`Decimal32(S)`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Value of type Decimal(9, S) if successful, otherwise returns the default value if passed or 0 if not. [`Decimal32(S)`](/reference/data-types/decimal)"#,
    examples: r#"**Successful conversion**

```sql title=Query
SELECT to_decimal32_or_default(to_string(0.0001), 5)
```

```response title=Response
0.0001
```

**Failed conversion**

```sql title=Query
SELECT to_decimal32_or_default('Inf', 0, CAST('-1', 'Decimal32(0)'))
```

```response title=Response
-1
```
"#,
    introduced_in: r#"21.11.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODECIMAL32ORNULL_D60184C8: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [`Decimal(9, S)`](/reference/data-types/decimal) but returns `NULL` in case of an error.
Like [`to_decimal32`](#to_decimal32) but returns `NULL` instead of throwing an exception on conversion errors.

Supported arguments:
- Values or string representations of type (U)Int*.
- Values or string representations of type Float*.

Unsupported arguments (return `NULL`):
- Values or string representations of Float* values `NaN` and `Inf` (case-insensitive).
- String representations of binary and hexadecimal values.
- Values that exceed the bounds of `Decimal32`:`(-1*10^(9 - S), 1*10^(9 - S))`.

See also:
- [`to_decimal32`](#to_decimal32).
- [`to_decimal32_or_zero`](#to_decimal32_or_zero).
- [`to_decimal32_or_default`](#to_decimal32_or_default).
"#,
    syntax: r#"to_decimal32_or_null(expr, S)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)
- `S` — Scale parameter between 0 and 9, specifying how many digits the fractional part of a number can have. [`UInt8`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a Decimal(9, S) value if successful, otherwise `NULL`. [`Decimal32(S)`](/reference/data-types/decimal) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_decimal32_or_null('42.7', 2), to_decimal32_or_null('invalid', 2)
```

```response title=Response
┌─to_decimal32_or_null('42.7', 2)─┬─to_decimal32_or_null('invalid', 2)─┐
│                        42.70 │                            ᴺᵁᴸᴸ │
└──────────────────────────────┴─────────────────────────────────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODECIMAL32ORZERO_3BA66B94: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [Decimal(9, S)](/reference/data-types/decimal) but returns `0` in case of an error.
Like [`to_decimal32`](#to_decimal32) but returns `0` instead of throwing an exception on conversion errors.

Supported arguments:
- Values or string representations of type (U)Int*.
- Values or string representations of type Float*.

Unsupported arguments (return `0`):
- Values or string representations of Float* values `NaN` and `Inf` (case-insensitive).
- String representations of binary and hexadecimal values.

:::note
If the input value exceeds the bounds of `Decimal32`:`(-1*10^(9 - S), 1*10^(9 - S))`, the function returns `0`.
:::
"#,
    syntax: r#"to_decimal32_or_zero(expr, S)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)
- `S` — Scale parameter between 0 and 9, specifying how many digits the fractional part of a number can have. [`UInt8`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a Decimal(9, S) value if successful, otherwise `0`. [`Decimal32(S)`](/reference/data-types/decimal)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_decimal32_or_zero('42.7', 2), to_decimal32_or_zero('invalid', 2)
```

```response title=Response
┌─to_decimal32_or_zero('42.7', 2)─┬─to_decimal32_or_zero('invalid', 2)─┐
│                        42.70 │                            0.00 │
└──────────────────────────────┴─────────────────────────────────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODECIMAL64_5F5495BA: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [`Decimal(18, S)`](/reference/data-types/decimal) with scale of `S`.
Throws an exception in case of an error.

Supported arguments:
- Values or string representations of type (U)Int*.
- Values or string representations of type Float*.

Unsupported arguments:
- Values or string representations of Float* values `NaN` and `Inf` (case-insensitive).
- String representations of binary and hexadecimal values, e.g. `SELECT to_decimal64('0xc0fe', 1);`.

:::note
An overflow can occur if the value of `expr` exceeds the bounds of `Decimal64`:`(-1*10^(18 - S), 1*10^(18 - S))`.
Excessive digits in a fraction are discarded (not rounded).
Excessive digits in the integer part will lead to an exception.
:::

:::warning
Conversions drop extra digits and could operate in an unexpected way when working with Float32/Float64 inputs as the operations are performed using floating point instructions.
For example: `to_decimal64(1.15, 2)` is equal to `1.14` because 1.15 * 100 in floating point is 114.99.
You can use a String input so the operations use the underlying integer type: `to_decimal64('1.15', 2) = 1.15`
:::
"#,
    syntax: r#"to_decimal64(expr, S)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)
- `S` — Scale parameter between 0 and 18, specifying how many digits the fractional part of a number can have. [`UInt8`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a decimal value. [`Decimal(18, S)`](/reference/data-types/decimal)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_decimal64(2, 1) AS a, toTypeName(a) AS type_a,
    to_decimal64(4.2, 2) AS b, toTypeName(b) AS type_b,
    to_decimal64('4.2', 3) AS c, toTypeName(c) AS type_c
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
a:      2.0
type_a: Decimal(18, 1)
b:      4.20
type_b: Decimal(18, 2)
c:      4.200
type_c: Decimal(18, 3)
```
"#,
    introduced_in: r#"18.12.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODECIMAL64ORDEFAULT_53F67C67: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_decimal64`](#to_decimal64), this function converts an input value to a value of type [Decimal(18, S)](/reference/data-types/decimal) but returns the default value in case of an error.
"#,
    syntax: r#"to_decimal64_or_default(expr, S[, default])"#,
    arguments: r#"- `expr` — A String representation of a number. [`String`](/reference/data-types/string)
- `S` — Scale parameter between 0 and 18, specifying how many digits the fractional part of a number can have. [`UInt8`](/reference/data-types/int-uint)
- `default` — Optional. The default value to return if parsing to type Decimal64(S) is unsuccessful. [`Decimal64(S)`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Value of type Decimal(18, S) if successful, otherwise returns the default value if passed or 0 if not. [`Decimal64(S)`](/reference/data-types/decimal)"#,
    examples: r#"**Successful conversion**

```sql title=Query
SELECT to_decimal64_or_default(to_string(0.0001), 18)
```

```response title=Response
0.0001
```

**Failed conversion**

```sql title=Query
SELECT to_decimal64_or_default('Inf', 0, CAST('-1', 'Decimal64(0)'))
```

```response title=Response
-1
```
"#,
    introduced_in: r#"21.11.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODECIMAL64ORNULL_F1A614D7: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [Decimal(18, S)](/reference/data-types/decimal) but returns `NULL` in case of an error.
Like [`to_decimal64`](#to_decimal64) but returns `NULL` instead of throwing an exception on conversion errors.

Supported arguments:
- Values or string representations of type (U)Int*.
- Values or string representations of type Float*.

Unsupported arguments (return `NULL`):
- Values or string representations of Float* values `NaN` and `Inf` (case-insensitive).
- String representations of binary and hexadecimal values.
- Values that exceed the bounds of `Decimal64`:`(-1*10^(18 - S), 1*10^(18 - S))`.

See also:
- [`to_decimal64`](#to_decimal64).
- [`to_decimal64_or_zero`](#to_decimal64_or_zero).
- [`to_decimal64_or_default`](#to_decimal64_or_default).
"#,
    syntax: r#"to_decimal64_or_null(expr, S)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)
- `S` — Scale parameter between 0 and 18, specifying how many digits the fractional part of a number can have. [`UInt8`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a Decimal(18, S) value if successful, otherwise `NULL`. [`Decimal64(S)`](/reference/data-types/decimal) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_decimal64_or_null('42.7', 2), to_decimal64_or_null('invalid', 2)
```

```response title=Response
┌─to_decimal64_or_null('42.7', 2)─┬─to_decimal64_or_null('invalid', 2)─┐
│                        42.70 │                            ᴺᵁᴸᴸ │
└──────────────────────────────┴─────────────────────────────────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODECIMAL64ORZERO_9C60BF13: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [Decimal(18, S)](/reference/data-types/decimal) but returns `0` in case of an error.
Like [`to_decimal64`](#to_decimal64) but returns `0` instead of throwing an exception on conversion errors.

Supported arguments:
- Values or string representations of type (U)Int*.
- Values or string representations of type Float*.

Unsupported arguments (return `0`):
- Values or string representations of Float* values `NaN` and `Inf` (case-insensitive).
- String representations of binary and hexadecimal values.

:::note
If the input value exceeds the bounds of `Decimal64`:`(-1*10^(18 - S), 1*10^(18 - S))`, the function returns `0`.
:::

See also:
- [`to_decimal64`](#to_decimal64).
- [`to_decimal64_or_null`](#to_decimal64_or_null).
- [`to_decimal64_or_default`](#to_decimal64_or_default).
"#,
    syntax: r#"to_decimal64_or_zero(expr, S)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)
- `S` — Scale parameter between 0 and 18, specifying how many digits the fractional part of a number can have. [`UInt8`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a Decimal(18, S) value if successful, otherwise `0`. [`Decimal64(S)`](/reference/data-types/decimal)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_decimal64_or_zero('42.7', 2), to_decimal64_or_zero('invalid', 2)
```

```response title=Response
┌─to_decimal64_or_zero('42.7', 2)─┬─to_decimal64_or_zero('invalid', 2)─┐
│                        42.70 │                            0.00 │
└──────────────────────────────┴─────────────────────────────────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODECIMALSTRING_9CD0AC87: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts a numeric value to a String with specified number of fractional digits.

The function rounds the input value to the specified number of decimal places. If the input value has fewer fractional
digits than requested, the result is padded with zeros to achieve the exact number of fractional digits specified.
"#,
    syntax: r#"toDecimalString(number, scale)"#,
    arguments: r#"- `number` — The numeric value to convert to a string. Can be any numeric type (Int, UInt, Float, Decimal). [`Int8`](/reference/data-types/int-uint) or [`Int16`](/reference/data-types/int-uint) or [`Int32`](/reference/data-types/int-uint) or [`Int64`](/reference/data-types/int-uint) or [`UInt8`](/reference/data-types/int-uint) or [`UInt16`](/reference/data-types/int-uint) or [`UInt32`](/reference/data-types/int-uint) or [`UInt64`](/reference/data-types/int-uint) or [`Float32`](/reference/data-types/float) or [`Float64`](/reference/data-types/float) or [`Decimal`](/reference/data-types/decimal)
- `scale` — The number of digits to display in the fractional part. The result will be rounded if necessary. [`UInt8`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a String representation of the number with exactly the specified number of fractional digits. [`String`](/reference/data-types/string)"#,
    examples: r#"**Round and format a number**

```sql title=Query
SELECT toDecimalString(2.1456, 2)
```

```response title=Response
┌─toDecimalString(2.1456, 2)─┐
│ 2.15                       │
└────────────────────────────┘
```

**Pad with zeros**

```sql title=Query
SELECT toDecimalString(5, 3)
```

```response title=Response
┌─toDecimalString(5, 3)─┐
│ 5.000                 │
└───────────────────────┘
```

**Different numeric types**

```sql title=Query
SELECT toDecimalString(CAST(123.456 AS Decimal(10,3)), 2) AS decimal_val,
       toDecimalString(CAST(42.7 AS Float32), 4) AS float_val
```

```response title=Response
┌─decimal_val─┬─float_val─┐
│ 123.46      │ 42.7000   │
└─────────────┴───────────┘
```
"#,
    introduced_in: r#"23.3.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOFLOAT16_7B4E21A0: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [Float16](/reference/data-types/float) (IEEE 754 binary16 half-precision floating point).
Throws an exception in case of an error.

See also:
- [`to_float16_or_zero`](#to_float16_or_zero).
- [`to_float16_or_null`](#to_float16_or_null).
- [`to_float16_or_default`](#to_float16_or_default).
"#,
    syntax: r#"to_float16(expr)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)"#,
    parameters: r#""#,
    returned_value: r#"Returns a 16-bit IEEE 754 floating point value. [`Float16`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_float16(1.5),
    to_float16('65504'),
    to_float16('NaN')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_float16(1.5):     1.5
to_float16('65504'): 65504
to_float16('NaN'):   nan
```
"#,
    introduced_in: r#"0.1.12"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOFLOAT16ORDEFAULT_4C9D38E1: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_float16`](#to_float16), this function converts an input value to a value of type [Float16](/reference/data-types/float) but returns the default value in case of an error.
If no `default` value is passed then `0` is returned in case of an error.
"#,
    syntax: r#"to_float16_or_default(expr[, default])"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)
- `default` — Optional. The default value to return if parsing is unsuccessful. [`Float16`](/reference/data-types/float)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type Float16 if successful, otherwise returns the default value if passed or 0 if not. [`Float16`](/reference/data-types/float)"#,
    examples: r#"**Successful conversion**

```sql title=Query
SELECT to_float16_or_default('8', CAST('0', 'Float16'))
```

```response title=Response
8
```

**Failed conversion**

```sql title=Query
SELECT to_float16_or_default('abc', CAST('0', 'Float16'))
```

```response title=Response
0
```
"#,
    introduced_in: r#"0.1.12"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOFLOAT16ORNULL_8A1F52C3: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_float16`](#to_float16) but returns `NULL` instead of throwing an exception on conversion errors.

See also:
- [`to_float16`](#to_float16).
- [`to_float16_or_zero`](#to_float16_or_zero).
- [`to_float16_or_default`](#to_float16_or_default).
"#,
    syntax: r#"to_float16_or_null(x)"#,
    arguments: r#"- `x` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)"#,
    parameters: r#""#,
    returned_value: r#"Returns a 16-bit IEEE 754 floating point value if successful, otherwise `NULL`. [`Float16`](/reference/data-types/float) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_float16_or_null('1.5'),
    to_float16_or_null('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_float16_or_null('1.5'): 1.5
to_float16_or_null('abc'): \N
```
"#,
    introduced_in: r#"0.1.12"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOFLOAT16ORZERO_2F6B94D7: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_float16`](#to_float16) but returns `0` instead of throwing an exception on conversion errors.

See also:
- [`to_float16`](#to_float16).
- [`to_float16_or_null`](#to_float16_or_null).
- [`to_float16_or_default`](#to_float16_or_default).
"#,
    syntax: r#"to_float16_or_zero(x)"#,
    arguments: r#"- `x` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)"#,
    parameters: r#""#,
    returned_value: r#"Returns a 16-bit IEEE 754 floating point value if successful, otherwise `0`. [`Float16`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_float16_or_zero('1.5'),
    to_float16_or_zero('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_float16_or_zero('1.5'): 1.5
to_float16_or_zero('abc'): 0
```
"#,
    introduced_in: r#"0.1.12"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOFLOAT32_01C50B94: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [Float32](/reference/data-types/float).
Throws an exception in case of an error.

Supported arguments:
- Values of type (U)Int*.
- String representations of (U)Int8/16/32/128/256.
- Values of type Float*, including `NaN` and `Inf`.
- String representations of Float*, including `NaN` and `Inf` (case-insensitive).

Unsupported arguments:
- String representations of binary and hexadecimal values, e.g. `SELECT to_float32('0xc0fe');`.

See also:
- [`to_float32_or_zero`](#to_float32_or_zero).
- [`to_float32_or_null`](#to_float32_or_null).
- [`to_float32_or_default`](#to_float32_or_default).
"#,
    syntax: r#"to_float32(expr)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)"#,
    parameters: r#""#,
    returned_value: r#"Returns a 32-bit floating point value. [`Float32`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_float32(42.7),
    to_float32('42.7'),
    to_float32('NaN')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_float32(42.7):   42.7
to_float32('42.7'): 42.7
to_float32('NaN'):  nan
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOFLOAT32ORDEFAULT_0588634D: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_float32`](#to_float32), this function converts an input value to a value of type [Float32](/reference/data-types/float) but returns the default value in case of an error.
If no `default` value is passed then `0` is returned in case of an error.
"#,
    syntax: r#"to_float32_or_default(expr[, default])"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)
- `default` — Optional. The default value to return if parsing is unsuccessful. [`Float32`](/reference/data-types/float)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type Float32 if successful, otherwise returns the default value if passed or 0 if not. [`Float32`](/reference/data-types/float)"#,
    examples: r#"**Successful conversion**

```sql title=Query
SELECT to_float32_or_default('8', CAST('0', 'Float32'))
```

```response title=Response
8
```

**Failed conversion**

```sql title=Query
SELECT to_float32_or_default('abc', CAST('0', 'Float32'))
```

```response title=Response
0
```
"#,
    introduced_in: r#"21.11.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOFLOAT32ORNULL_9E548842: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [Float32](/reference/data-types/float) but returns `NULL` in case of an error.
Like [`to_float32`](#to_float32) but returns `NULL` instead of throwing an exception on conversion errors.

Supported arguments:
- Values of type (U)Int*.
- String representations of (U)Int8/16/32/128/256.
- Values of type Float*, including `NaN` and `Inf`.
- String representations of Float*, including `NaN` and `Inf` (case-insensitive).

Unsupported arguments (return `NULL`):
- String representations of binary and hexadecimal values, e.g. `SELECT to_float32_or_null('0xc0fe');`.
- Invalid string formats.

See also:
- [`to_float32`](#to_float32).
- [`to_float32_or_zero`](#to_float32_or_zero).
- [`to_float32_or_default`](#to_float32_or_default).
"#,
    syntax: r#"to_float32_or_null(x)"#,
    arguments: r#"- `x` — A string representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a 32-bit Float value if successful, otherwise `NULL`. [`Float32`](/reference/data-types/float) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_float32_or_null('42.7'),
    to_float32_or_null('NaN'),
    to_float32_or_null('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_float32_or_null('42.7'): 42.7
to_float32_or_null('NaN'):  nan
to_float32_or_null('abc'):  \N
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOFLOAT32ORZERO_6AE325E6: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [Float32](/reference/data-types/float) but returns `0` in case of an error.
Like [`to_float32`](#to_float32) but returns `0` instead of throwing an exception on conversion errors.

See also:
- [`to_float32`](#to_float32).
- [`to_float32_or_null`](#to_float32_or_null).
- [`to_float32_or_default`](#to_float32_or_default).
"#,
    syntax: r#"to_float32_or_zero(x)"#,
    arguments: r#"- `x` — A string representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a 32-bit Float value if successful, otherwise `0`. [`Float32`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_float32_or_zero('42.7'),
    to_float32_or_zero('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_float32_or_zero('42.7'): 42.7
to_float32_or_zero('abc'):  0
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOFLOAT64_8F8144AF: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [`Float64`](/reference/data-types/float).
Throws an exception in case of an error.

Supported arguments:
- Values of type (U)Int*.
- String representations of (U)Int8/16/32/128/256.
- Values of type Float*, including `NaN` and `Inf`.
- String representations of type Float*, including `NaN` and `Inf` (case-insensitive).

Unsupported arguments:
- String representations of binary and hexadecimal values, e.g. `SELECT to_float64('0xc0fe');`.

See also:
- [`to_float64_or_zero`](#to_float64_or_zero).
- [`to_float64_or_null`](#to_float64_or_null).
- [`to_float64_or_default`](#to_float64_or_default).
"#,
    syntax: r#"to_float64(expr)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)"#,
    parameters: r#""#,
    returned_value: r#"Returns a 64-bit floating point value. [`Float64`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_float64(42.7),
    to_float64('42.7'),
    to_float64('NaN')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_float64(42.7):   42.7
to_float64('42.7'): 42.7
to_float64('NaN'):  nan
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOFLOAT64ORDEFAULT_07A246CC: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_float64`](#to_float64), this function converts an input value to a value of type [Float64](/reference/data-types/float) but returns the default value in case of an error.
If no `default` value is passed then `0` is returned in case of an error.
"#,
    syntax: r#"to_float64_or_default(expr[, default])"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)
- `default` — Optional. The default value to return if parsing is unsuccessful. [`Float64`](/reference/data-types/float)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type Float64 if successful, otherwise returns the default value if passed or 0 if not. [`Float64`](/reference/data-types/float)"#,
    examples: r#"**Successful conversion**

```sql title=Query
SELECT to_float64_or_default('8', CAST('0', 'Float64'))
```

```response title=Response
8
```

**Failed conversion**

```sql title=Query
SELECT to_float64_or_default('abc', CAST('0', 'Float64'))
```

```response title=Response
0
```
"#,
    introduced_in: r#"21.11.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOFLOAT64ORNULL_ED401AC2: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [Float64](/reference/data-types/float) but returns `NULL` in case of an error.
Like [`to_float64`](#to_float64) but returns `NULL` instead of throwing an exception on conversion errors.

Supported arguments:
- Values of type (U)Int*.
- String representations of (U)Int8/16/32/128/256.
- Values of type Float*, including `NaN` and `Inf`.
- String representations of type Float*, including `NaN` and `Inf` (case-insensitive).

Unsupported arguments (return `NULL`):
- String representations of binary and hexadecimal values, e.g. `SELECT to_float64_or_null('0xc0fe');`.
- Invalid string formats.

See also:
- [`to_float64`](#to_float64).
- [`to_float64_or_zero`](#to_float64_or_zero).
- [`to_float64_or_default`](#to_float64_or_default).
"#,
    syntax: r#"to_float64_or_null(x)"#,
    arguments: r#"- `x` — A string representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a 64-bit Float value if successful, otherwise `NULL`. [`Float64`](/reference/data-types/float) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_float64_or_null('42.7'),
    to_float64_or_null('NaN'),
    to_float64_or_null('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_float64_or_null('42.7'): 42.7
to_float64_or_null('NaN'):  nan
to_float64_or_null('abc'):  \N
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOFLOAT64ORZERO_B3481B49: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [Float64](/reference/data-types/float) but returns `0` in case of an error.
Like [`to_float64`](#to_float64) but returns `0` instead of throwing an exception on conversion errors.

See also:
- [`to_float64`](#to_float64).
- [`to_float64_or_null`](#to_float64_or_null).
- [`to_float64_or_default`](#to_float64_or_default).
"#,
    syntax: r#"to_float64_or_zero(x)"#,
    arguments: r#"- `x` — A string representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a 64-bit Float value if successful, otherwise `0`. [`Float64`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_float64_or_zero('42.7'),
    to_float64_or_zero('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_float64_or_zero('42.7'): 42.7
to_float64_or_zero('abc'):  0
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};
