/*! Embedded documentation for unsigned integer conversion functions. */

use super::FunctionDocumentation;

pub static DOC_TOUINT128_A2E79642: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [`UInt128`](/reference/functions/regular-functions/type-conversion-functions#to_uint128).
Throws an exception in case of an error.
The function uses rounding towards zero, meaning it truncates fractional digits of numbers.

Supported arguments:
- Values or string representations of type (U)Int*.
- Values of type Float*.

Unsupported arguments:
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_uint128('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of UInt128, the result over or under flows.
This is not considered an error.
:::

See also:
- [`to_uint128_or_zero`](#to_uint128_or_zero).
- [`to_uint128_or_null`](#to_uint128_or_null).
- [`to_uint128_or_default`](#to_uint128_or_default).
"#,
    syntax: r#"to_uint128(expr)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)"#,
    parameters: r#""#,
    returned_value: r#"Returns a 128-bit unsigned integer value. [`UInt128`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_uint128(128),
    to_uint128(128.8),
    to_uint128('128')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_uint128(128):   128
to_uint128(128.8): 128
to_uint128('128'): 128
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOUINT128ORDEFAULT_840C7DC3: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_uint128`](#to_uint128), this function converts an input value to a value of type [`UInt128`](/reference/data-types/int-uint) but returns the default value in case of an error.
If no `default` value is passed then `0` is returned in case of an error.
"#,
    syntax: r#"to_uint128_or_default(expr[, default])"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)
- `default` — Optional. The default value to return if parsing is unsuccessful. [`UInt128`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type UInt128 if successful, otherwise returns the default value if passed, or 0 if not. [`UInt128`](/reference/data-types/int-uint)"#,
    examples: r#"**Successful conversion**

```sql title=Query
SELECT to_uint128_or_default('128', CAST('0', 'UInt128'))
```

```response title=Response
128
```

**Failed conversion**

```sql title=Query
SELECT to_uint128_or_default('abc', CAST('0', 'UInt128'))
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

pub static DOC_TOUINT128ORNULL_8233C473: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_uint128`](#to_uint128), this function converts an input value to a value of type [`UInt128`](/reference/data-types/int-uint) but returns `NULL` in case of an error.

Supported arguments:
- String representations of (U)Int*.

Unsupported arguments (return `NULL`):
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_uint128_or_null('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [`UInt128`](/reference/data-types/int-uint), overflow or underflow of the result occurs.
This is not considered an error.
:::

See also:
- [`to_uint128`](#to_uint128).
- [`to_uint128_or_zero`](#to_uint128_or_zero).
- [`to_uint128_or_default`](#to_uint128_or_default).
"#,
    syntax: r#"to_uint128_or_null(x)"#,
    arguments: r#"- `x` — A String representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type UInt128, otherwise `NULL` if the conversion is unsuccessful. [`UInt128`](/reference/data-types/int-uint) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_uint128_or_null('128'),
    to_uint128_or_null('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_uint128_or_null('128'): 128
to_uint128_or_null('abc'): \N
```
"#,
    introduced_in: r#"21.6.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOUINT128ORZERO_4140EA77: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_uint128`](#to_uint128), this function converts an input value to a value of type [`UInt128`](/reference/data-types/int-uint) but returns `0` in case of an error.

Supported arguments:
- String representations of (U)Int*.

Unsupported arguments (return `0`):
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_uint128_or_zero('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [`UInt128`](/reference/data-types/int-uint), overflow or underflow of the result occurs.
This is not considered an error.
:::

See also:
- [`to_uint128`](#to_uint128).
- [`to_uint128_or_null`](#to_uint128_or_null).
- [`to_uint128_or_default`](#to_uint128_or_default).
"#,
    syntax: r#"to_uint128_or_zero(x)"#,
    arguments: r#"- `x` — A String representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type UInt128, otherwise `0` if the conversion is unsuccessful. [`UInt128`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_uint128_or_zero('128'),
    to_uint128_or_zero('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_uint128_or_zero('128'): 128
to_uint128_or_zero('abc'): 0
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOUINT16_9E543EF4: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [`UInt16`](/reference/data-types/int-uint).
Throws an exception in case of an error.

Supported arguments:
- Values or string representations of type (U)Int*.
- Values of type Float*.

Unsupported arguments:
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_uint16('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [`UInt16`](/reference/data-types/int-uint), overflow or underflow of the result occurs.
This is not considered an error.
For example: `SELECT to_uint16(65536) == 0;`.
:::

:::note
The function uses [rounding towards zero](https://en.wikipedia.org/wiki/Rounding#Rounding_towards_zero), meaning it truncates fractional digits of numbers.
:::

See also:
- [`to_uint16_or_zero`](#to_uint16_or_zero).
- [`to_uint16_or_null`](#to_uint16_or_null).
- [`to_uint16_or_default`](#to_uint16_or_default).
"#,
    syntax: r#"to_uint16(expr)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)"#,
    parameters: r#""#,
    returned_value: r#"Returns a 16-bit unsigned integer value. [`UInt16`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_uint16(16),
    to_uint16(16.16),
    to_uint16('16')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_uint16(16):    16
to_uint16(16.16): 16
to_uint16('16'):  16
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOUINT16ORDEFAULT_B808D3A9: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_uint16`](#to_uint16), this function converts an input value to a value of type [UInt16](/reference/data-types/int-uint) but returns the default value in case of an error.
If no `default` value is passed then `0` is returned in case of an error.
"#,
    syntax: r#"to_uint16_or_default(expr[, default])"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)
- `default` — Optional. The default value to return if parsing is unsuccessful. [`UInt16`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type UInt16 if successful, otherwise returns the default value if passed, or 0 if not. [`UInt16`](/reference/data-types/int-uint)"#,
    examples: r#"**Successful conversion**

```sql title=Query
SELECT to_uint16_or_default('16', CAST('0', 'UInt16'))
```

```response title=Response
16
```

**Failed conversion**

```sql title=Query
SELECT to_uint16_or_default('abc', CAST('0', 'UInt16'))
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

pub static DOC_TOUINT16ORNULL_FE81C5D9: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_uint16`](#to_uint16), this function converts an input value to a value of type [`UInt16`](/reference/data-types/int-uint) but returns `NULL` in case of an error.

Supported arguments:
- String representations of (U)Int8/16/32/128/256.

Unsupported arguments (return `NULL`):
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_uint16_or_null('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [`UInt16`](/reference/data-types/int-uint), overflow or underflow of the result occurs.
This is not considered an error.
:::

See also:
- [`to_uint16`](#to_uint16).
- [`to_uint16_or_zero`](#to_uint16_or_zero).
- [`to_uint16_or_default`](#to_uint16_or_default).
"#,
    syntax: r#"to_uint16_or_null(x)"#,
    arguments: r#"- `x` — A String representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type `UInt16`, otherwise `NULL` if the conversion is unsuccessful. [`UInt16`](/reference/data-types/int-uint) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_uint16_or_null('16'),
    to_uint16_or_null('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_uint16_or_null('16'):  16
to_uint16_or_null('abc'): \N
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOUINT16ORZERO_2E7D9923: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_uint16`](#to_uint16), this function converts an input value to a value of type [`UInt16`](/reference/data-types/int-uint) but returns `0` in case of an error.

Supported arguments:
- String representations of (U)Int8/16/32/128/256.

Unsupported arguments (return `0`):
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_uint16_or_zero('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [`UInt16`](/reference/data-types/int-uint), overflow or underflow of the result occurs.
This is not considered an error.
:::

See also:
- [`to_uint16`](#to_uint16).
- [`to_uint16_or_null`](#to_uint16_or_null).
- [`to_uint16_or_default`](#to_uint16_or_default).
"#,
    syntax: r#"to_uint16_or_zero(x)"#,
    arguments: r#"- `x` — A String representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type UInt16, otherwise `0` if the conversion is unsuccessful. [`UInt16`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_uint16_or_zero('16'),
    to_uint16_or_zero('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_uint16_or_zero('16'):  16
to_uint16_or_zero('abc'): 0
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOUINT256_C0BB7C9A: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type UInt256.
Throws an exception in case of an error.
The function uses rounding towards zero, meaning it truncates fractional digits of numbers.

Supported arguments:
- Values or string representations of type (U)Int*.
- Values of type Float*.

Unsupported arguments:
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_uint256('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of UInt256, the result over or under flows.
This is not considered an error.
:::

See also:
- [`to_uint256_or_zero`](#to_uint256_or_zero).
- [`to_uint256_or_null`](#to_uint256_or_null).
- [`to_uint256_or_default`](#to_uint256_or_default).
"#,
    syntax: r#"to_uint256(expr)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)"#,
    parameters: r#""#,
    returned_value: r#"Returns a 256-bit unsigned integer value. [`UInt256`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_uint256(256),
    to_uint256(256.256),
    to_uint256('256')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_uint256(256):     256
to_uint256(256.256): 256
to_uint256('256'):   256
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOUINT256ORDEFAULT_A4CA2483: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_uint256`](#to_uint256), this function converts an input value to a value of type [UInt256](/reference/data-types/int-uint) but returns the default value in case of an error.
If no `default` value is passed then `0` is returned in case of an error.
"#,
    syntax: r#"to_uint256_or_default(expr[, default])"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)
- `default` — Optional. The default value to return if parsing is unsuccessful. [`UInt256`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type UInt256 if successful, otherwise returns the default value if passed, or 0 if not. [`UInt256`](/reference/data-types/int-uint)"#,
    examples: r#"**Successful conversion**

```sql title=Query
SELECT to_uint256_or_default('-256', CAST('0', 'UInt256'))
```

```response title=Response
0
```

**Failed conversion**

```sql title=Query
SELECT to_uint256_or_default('abc', CAST('0', 'UInt256'))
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

pub static DOC_TOUINT256ORNULL_FD86C689: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_uint256`](#to_uint256), this function converts an input value to a value of type [`UInt256`](/reference/data-types/int-uint) but returns `NULL` in case of an error.

Supported arguments:
- String representations of (U)Int*.

Unsupported arguments (return `NULL`):
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_uint256_or_null('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [`UInt256`](/reference/data-types/int-uint), overflow or underflow of the result occurs.
This is not considered an error.
:::

See also:
- [`to_uint256`](#to_uint256).
- [`to_uint256_or_zero`](#to_uint256_or_zero).
- [`to_uint256_or_default`](#to_uint256_or_default).
"#,
    syntax: r#"to_uint256_or_null(x)"#,
    arguments: r#"- `x` — A String representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type UInt256, otherwise `NULL` if the conversion is unsuccessful. [`UInt256`](/reference/data-types/int-uint) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_uint256_or_null('256'),
    to_uint256_or_null('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_uint256_or_null('256'): 256
to_uint256_or_null('abc'): \N
```
"#,
    introduced_in: r#"20.8.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOUINT256ORZERO_020E6398: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_uint256`](#to_uint256), this function converts an input value to a value of type [`UInt256`](/reference/data-types/int-uint) but returns `0` in case of an error.

Supported arguments:
- String representations of (U)Int*.

Unsupported arguments (return `0`):
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_uint256_or_zero('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [`UInt256`](/reference/data-types/int-uint), overflow or underflow of the result occurs.
This is not considered an error.
:::

See also:
- [`to_uint256`](#to_uint256).
- [`to_uint256_or_null`](#to_uint256_or_null).
- [`to_uint256_or_default`](#to_uint256_or_default).
"#,
    syntax: r#"to_uint256_or_zero(x)"#,
    arguments: r#"- `x` — A String representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type UInt256, otherwise `0` if the conversion is unsuccessful. [`UInt256`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_uint256_or_zero('256'),
    to_uint256_or_zero('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_uint256_or_zero('256'): 256
to_uint256_or_zero('abc'): 0
```
"#,
    introduced_in: r#"20.8.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOUINT32_521E624E: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [`UInt32`](/reference/data-types/int-uint).
Throws an exception in case of an error.

Supported arguments:
- Values or string representations of type (U)Int*.
- Values of type Float*.

Unsupported arguments:
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_uint32('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [`UInt32`](/reference/data-types/int-uint), the result over or under flows.
This is not considered an error.
For example: `SELECT to_uint32(4294967296) == 0;`
:::

:::note
The function uses [rounding towards zero](https://en.wikipedia.org/wiki/Rounding#Rounding_towards_zero), meaning it truncates fractional digits of numbers.
:::

See also:
- [`to_uint32_or_zero`](#to_uint32_or_zero).
- [`to_uint32_or_null`](#to_uint32_or_null).
- [`to_uint32_or_default`](#to_uint32_or_default).
"#,
    syntax: r#"to_uint32(expr)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)"#,
    parameters: r#""#,
    returned_value: r#"Returns a 32-bit unsigned integer value. [`UInt32`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_uint32(32),
    to_uint32(32.32),
    to_uint32('32')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_uint32(32):    32
to_uint32(32.32): 32
to_uint32('32'):  32
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOUINT32ORDEFAULT_04923F18: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_uint32`](#to_uint32), this function converts an input value to a value of type [UInt32](/reference/data-types/int-uint) but returns the default value in case of an error.
If no `default` value is passed then `0` is returned in case of an error.
"#,
    syntax: r#"to_uint32_or_default(expr[, default])"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)
- `default` — Optional. The default value to return if parsing is unsuccessful. [`UInt32`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type UInt32 if successful, otherwise returns the default value if passed, or 0 if not. [`UInt32`](/reference/data-types/int-uint)"#,
    examples: r#"**Successful conversion**

```sql title=Query
SELECT to_uint32_or_default('32', CAST('0', 'UInt32'))
```

```response title=Response
32
```

**Failed conversion**

```sql title=Query
SELECT to_uint32_or_default('abc', CAST('0', 'UInt32'))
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

pub static DOC_TOUINT32ORNULL_B59E931C: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_uint32`](#to_uint32), this function converts an input value to a value of type [`UInt32`](/reference/data-types/int-uint) but returns `NULL` in case of an error.

Supported arguments:
- String representations of (U)Int8/16/32/128/256.

Unsupported arguments (return `NULL`):
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_uint32_or_null('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [`UInt32`](/reference/data-types/int-uint), overflow or underflow of the result occurs.
This is not considered an error.
:::

See also:
- [`to_uint32`](#to_uint32).
- [`to_uint32_or_zero`](#to_uint32_or_zero).
- [`to_uint32_or_default`](#to_uint32_or_default).
"#,
    syntax: r#"to_uint32_or_null(x)"#,
    arguments: r#"- `x` — A String representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type `UInt32`, otherwise `NULL` if the conversion is unsuccessful. [`UInt32`](/reference/data-types/int-uint) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_uint32_or_null('32'),
    to_uint32_or_null('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_uint32_or_null('32'):  32
to_uint32_or_null('abc'): \N
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOUINT32ORZERO_1FEF62AA: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_uint32`](#to_uint32), this function converts an input value to a value of type [`UInt32`](/reference/data-types/int-uint) but returns `0` in case of an error.

Supported arguments:
- String representations of (U)Int8/16/32/128/256.

Unsupported arguments (return `0`):
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_uint32_or_zero('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [`UInt32`](/reference/data-types/int-uint), overflow or underflow of the result occurs.
This is not considered an error.
:::

See also:
- [`to_uint32`](#to_uint32).
- [`to_uint32_or_null`](#to_uint32_or_null).
- [`to_uint32_or_default`](#to_uint32_or_default).
"#,
    syntax: r#"to_uint32_or_zero(x)"#,
    arguments: r#"- `x` — A String representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type UInt32, otherwise `0` if the conversion is unsuccessful. [`UInt32`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_uint32_or_zero('32'),
    to_uint32_or_zero('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_uint32_or_zero('32'):  32
to_uint32_or_zero('abc'): 0
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOUINT64_B672C35C: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [`UInt64`](/reference/data-types/int-uint).
Throws an exception in case of an error.

Supported arguments:
- Values or string representations of type (U)Int*.
- Values of type Float*.

Unsupported types:
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_uint64('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [`UInt64`](/reference/data-types/int-uint), the result over or under flows.
This is not considered an error.
For example: `SELECT to_uint64(18446744073709551616) == 0;`
:::

:::note
The function uses [rounding towards zero](https://en.wikipedia.org/wiki/Rounding#Rounding_towards_zero), meaning it truncates fractional digits of numbers.
:::

See also:
- [`to_uint64_or_zero`](#to_uint64_or_zero).
- [`to_uint64_or_null`](#to_uint64_or_null).
- [`to_uint64_or_default`](#to_uint64_or_default).
"#,
    syntax: r#"to_uint64(expr)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)"#,
    parameters: r#""#,
    returned_value: r#"Returns a 64-bit unsigned integer value. [`UInt64`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_uint64(64),
    to_uint64(64.64),
    to_uint64('64')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_uint64(64):    64
to_uint64(64.64): 64
to_uint64('64'):  64
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOUINT64ORDEFAULT_30247F70: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_uint64`](#to_uint64), this function converts an input value to a value of type [UInt64](/reference/data-types/int-uint) but returns the default value in case of an error.
If no `default` value is passed then `0` is returned in case of an error.
"#,
    syntax: r#"to_uint64_or_default(expr[, default])"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)
- `default` — Optional. The default value to return if parsing is unsuccessful. [`UInt64`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type UInt64 if successful, otherwise returns the default value if passed, or 0 if not. [`UInt64`](/reference/data-types/int-uint)"#,
    examples: r#"**Successful conversion**

```sql title=Query
SELECT to_uint64_or_default('64', CAST('0', 'UInt64'))
```

```response title=Response
64
```

**Failed conversion**

```sql title=Query
SELECT to_uint64_or_default('abc', CAST('0', 'UInt64'))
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

pub static DOC_TOUINT64ORNULL_81CAAA8C: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_uint64`](#to_uint64), this function converts an input value to a value of type [`UInt64`](/reference/data-types/int-uint) but returns `NULL` in case of an error.

Supported arguments:
- String representations of (U)Int*.

Unsupported arguments (return `NULL`):
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_uint64_or_null('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [`UInt64`](/reference/data-types/int-uint), overflow or underflow of the result occurs.
This is not considered an error.
:::

See also:
- [`to_uint64`](#to_uint64).
- [`to_uint64_or_zero`](#to_uint64_or_zero).
- [`to_uint64_or_default`](#to_uint64_or_default).
"#,
    syntax: r#"to_uint64_or_null(x)"#,
    arguments: r#"- `x` — A String representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type UInt64, otherwise `NULL` if the conversion is unsuccessful. [`UInt64`](/reference/data-types/int-uint) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_uint64_or_null('64'),
    to_uint64_or_null('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_uint64_or_null('64'):  64
to_uint64_or_null('abc'): \N
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOUINT64ORZERO_82D3AB05: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_uint64`](#to_uint64), this function converts an input value to a value of type [`UInt64`](/reference/data-types/int-uint) but returns `0` in case of an error.

Supported arguments:
- String representations of (U)Int*.

Unsupported arguments (return `0`):
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_uint64_or_zero('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [`UInt64`](/reference/data-types/int-uint), overflow or underflow of the result occurs.
This is not considered an error.
:::

See also:
- [`to_uint64`](#to_uint64).
- [`to_uint64_or_null`](#to_uint64_or_null).
- [`to_uint64_or_default`](#to_uint64_or_default).
"#,
    syntax: r#"to_uint64_or_zero(x)"#,
    arguments: r#"- `x` — A String representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type UInt64, otherwise `0` if the conversion is unsuccessful. [`UInt64`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_uint64_or_zero('64'),
    to_uint64_or_zero('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_uint64_or_zero('64'):  64
to_uint64_or_zero('abc'): 0
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOUINT8_4D4D6ED5: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [`UInt8`](/reference/data-types/int-uint).
Throws an exception in case of an error.

Supported arguments:
- Values or string representations of type (U)Int*.
- Values of type Float*.

Unsupported arguments:
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_uint8('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [UInt8](/reference/data-types/int-uint), overflow or underflow of the result occurs.
This is not considered an error.
For example: `SELECT to_uint8(256) == 0;`.
:::

:::note
The function uses [rounding towards zero](https://en.wikipedia.org/wiki/Rounding#Rounding_towards_zero), meaning it truncates fractional digits of numbers.
:::

See also:
- [`to_uint8_or_zero`](#to_uint8_or_zero).
- [`to_uint8_or_null`](#to_uint8_or_null).
- [`to_uint8_or_default`](#to_uint8_or_default).
"#,
    syntax: r#"to_uint8(expr)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)"#,
    parameters: r#""#,
    returned_value: r#"Returns an 8-bit unsigned integer value. [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_uint8(8),
    to_uint8(8.8),
    to_uint8('8')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_uint8(8):   8
to_uint8(8.8): 8
to_uint8('8'): 8
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOUINT8ORDEFAULT_E58FF974: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_uint8`](#to_uint8), this function converts an input value to a value of type [UInt8](/reference/data-types/int-uint) but returns the default value in case of an error.
If no `default` value is passed then `0` is returned in case of an error.
"#,
    syntax: r#"to_uint8_or_default(expr[, default])"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)
- `default` — Optional. The default value to return if parsing is unsuccessful. [`UInt8`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type UInt8 if successful, otherwise returns the default value if passed, or 0 if not. [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"**Successful conversion**

```sql title=Query
SELECT to_uint8_or_default('8', CAST('0', 'UInt8'))
```

```response title=Response
8
```

**Failed conversion**

```sql title=Query
SELECT to_uint8_or_default('abc', CAST('0', 'UInt8'))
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

pub static DOC_TOUINT8ORNULL_1668B54A: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_uint8`](#to_uint8), this function converts an input value to a value of type [`UInt8`](/reference/data-types/int-uint) but returns `NULL` in case of an error.

Supported arguments:
- String representations of (U)Int8/16/32/128/256.

Unsupported arguments (return `NULL`):
- String representations of ordinary Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_uint8_or_null('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [`UInt8`](/reference/data-types/int-uint), overflow or underflow of the result occurs.
This is not considered an error.
:::

See also:
- [`to_uint8`](#to_uint8).
- [`to_uint8_or_zero`](#to_uint8_or_zero).
- [`to_uint8_or_default`](#to_uint8_or_default).
"#,
    syntax: r#"to_uint8_or_null(x)"#,
    arguments: r#"- `x` — A String representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type UInt8, otherwise `NULL` if the conversion is unsuccessful. [`UInt8`](/reference/data-types/int-uint) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_uint8_or_null('42'),
    to_uint8_or_null('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_uint8_or_null('42'):  42
to_uint8_or_null('abc'): \N
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOUINT8ORZERO_D314080A: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_uint8`](#to_uint8), this function converts an input value to a value of type [`UInt8`](/reference/data-types/int-uint) but returns `0` in case of an error.

Supported arguments:
- String representations of (U)Int8/16/32/128/256.

Unsupported arguments (return `0`):
- String representations of ordinary Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_uint8_or_zero('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [`UInt8`](/reference/data-types/int-uint), overflow or underflow of the result occurs.
This is not considered an error.
:::

See also:
- [`to_uint8`](#to_uint8).
- [`to_uint8_or_null`](#to_uint8_or_null).
- [`to_uint8_or_default`](#to_uint8_or_default).
"#,
    syntax: r#"to_uint8_or_zero(x)"#,
    arguments: r#"- `x` — A String representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type UInt8, otherwise `0` if the conversion is unsuccessful. [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_uint8_or_zero('-8'),
    to_uint8_or_zero('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_uint8_or_zero('-8'):  0
to_uint8_or_zero('abc'): 0
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};
