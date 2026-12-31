/*! Embedded documentation for signed integer conversion functions. */

use super::FunctionDocumentation;

pub static DOC_TOINT128_11AB0615: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [Int128](/reference/data-types/int-uint).
Throws an exception in case of an error.
The function uses rounding towards zero, meaning it truncates fractional digits of numbers.

Supported arguments:
- Values or string representations of type (U)Int*.
- Values of type Float*.

Unsupported arguments:
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_int128('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of Int128, the result over or under flows.
This is not considered an error.
:::

See also:
- [`to_int128_or_zero`](#to_int128_or_zero).
- [`to_int128_or_null`](#to_int128_or_null).
- [`to_int128_or_default`](#to_int128_or_default).
"#,
    syntax: r#"to_int128(expr)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)"#,
    parameters: r#""#,
    returned_value: r#"Returns a 128-bit integer value. [`Int128`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_int128(-128),
    to_int128(-128.8),
    to_int128('-128')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_int128(-128):   -128
to_int128(-128.8): -128
to_int128('-128'): -128
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINT128ORDEFAULT_EA2DC580: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_int128`](#to_int128), this function converts an input value to a value of type [Int128](/reference/data-types/int-uint) but returns the default value in case of an error.
If no `default` value is passed then `0` is returned in case of an error.
"#,
    syntax: r#"to_int128_or_default(expr[, default])"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)
- `default` — Optional. The default value to return if parsing is unsuccessful. [`Int128`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type Int128 if successful, otherwise returns the default value if passed, or 0 if not. [`Int128`](/reference/data-types/int-uint)"#,
    examples: r#"**Successful conversion**

```sql title=Query
SELECT to_int128_or_default('-128', CAST('-1', 'Int128'))
```

```response title=Response
-128
```

**Failed conversion**

```sql title=Query
SELECT to_int128_or_default('abc', CAST('-1', 'Int128'))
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

pub static DOC_TOINT128ORNULL_EBC48BAD: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_int128`](#to_int128), this function converts an input value to a value of type [Int128](/reference/data-types/int-uint) but returns `NULL` in case of an error.

Supported arguments:
- String representations of (U)Int*.

Unsupported arguments (return `NULL`):
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_int128_or_null('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [Int128](/reference/data-types/int-uint), overflow or underflow of the result occurs.
This is not considered an error.
:::

See also:
- [`to_int128`](#to_int128).
- [`to_int128_or_zero`](#to_int128_or_zero).
- [`to_int128_or_default`](#to_int128_or_default).
"#,
    syntax: r#"to_int128_or_null(x)"#,
    arguments: r#"- `x` — A String representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type Int128, otherwise `NULL` if the conversion is unsuccessful. [`Int128`](/reference/data-types/int-uint) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_int128_or_null('-128'),
    to_int128_or_null('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_int128_or_null('-128'): -128
to_int128_or_null('abc'):  \N
```
"#,
    introduced_in: r#"20.8.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINT128ORZERO_833AE3F9: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to type [Int128](/reference/data-types/int-uint) but returns `0` in case of an error.
Like [`to_int128`](#to_int128) but returns `0` instead of throwing an exception.

See also:
- [`to_int128`](#to_int128).
- [`to_int128_or_null`](#to_int128_or_null).
- [`to_int128_or_default`](#to_int128_or_default).
"#,
    syntax: r#"to_int128_or_zero(x)"#,
    arguments: r#"- `x` — Input value to convert. [`String`](/reference/data-types/string) or [`FixedString`](/reference/data-types/fixedstring) or [`Float*`](/reference/data-types/float) or [`Decimal`](/reference/data-types/decimal) or [`(U)Int*`](/reference/data-types/int-uint) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime)"#,
    parameters: r#""#,
    returned_value: r#"Returns the converted input value, otherwise `0` if conversion fails. [`Int128`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_int128_or_zero('123')
```

```response title=Response
123
```

**Failed conversion returns zero**

```sql title=Query
SELECT to_int128_or_zero('abc')
```

```response title=Response
0
```
"#,
    introduced_in: r#"20.8.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINT16_FDCCDD6D: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [`Int16`](/reference/data-types/int-uint).
Throws an exception in case of an error.

Supported arguments:
- Values or string representations of type (U)Int*.
- Values of type Float*.

Unsupported arguments:
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_int16('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [Int16](/reference/data-types/int-uint), overflow or underflow of the result occurs.
This is not considered an error.
For example: `SELECT to_int16(32768) == -32768;`.
:::

:::note
The function uses [rounding towards zero](https://en.wikipedia.org/wiki/Rounding#Rounding_towards_zero), meaning it truncates fractional digits of numbers.
:::

See also:
- [`to_int16_or_zero`](#to_int16_or_zero).
- [`to_int16_or_null`](#to_int16_or_null).
- [`to_int16_or_default`](#to_int16_or_default).
"#,
    syntax: r#"to_int16(expr)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)"#,
    parameters: r#""#,
    returned_value: r#"Returns a 16-bit integer value. [`Int16`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_int16(-16),
    to_int16(-16.16),
    to_int16('-16')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_int16(-16):    -16
to_int16(-16.16): -16
to_int16('-16'):  -16
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINT16ORDEFAULT_0D4E7AC3: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_int16`](#to_int16), this function converts an input value to a value of type [Int16](/reference/data-types/int-uint) but returns the default value in case of an error.
If no `default` value is passed then `0` is returned in case of an error.
"#,
    syntax: r#"to_int16_or_default(expr[, default])"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)
- `default` — Optional. The default value to return if parsing is unsuccessful. [`Int16`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type Int16 if successful, otherwise returns the default value if passed, or 0 if not. [`Int16`](/reference/data-types/int-uint)"#,
    examples: r#"**Successful conversion**

```sql title=Query
SELECT to_int16_or_default('-16', CAST('-1', 'Int16'))
```

```response title=Response
-16
```

**Failed conversion**

```sql title=Query
SELECT to_int16_or_default('abc', CAST('-1', 'Int16'))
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

pub static DOC_TOINT16ORNULL_20BF0FC5: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_int16`](#to_int16), this function converts an input value to a value of type [Int16](/reference/data-types/int-uint) but returns `NULL` in case of an error.

Supported arguments:
- String representations of (U)Int*.

Unsupported arguments (return `NULL`):
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_int16_or_null('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [Int16](/reference/data-types/int-uint), overflow or underflow of the result occurs.
This is not considered an error.
:::

See also:
- [`to_int16`](#to_int16).
- [`to_int16_or_zero`](#to_int16_or_zero).
- [`to_int16_or_default`](#to_int16_or_default).
"#,
    syntax: r#"to_int16_or_null(x)"#,
    arguments: r#"- `x` — A String representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type `Int16`, otherwise `NULL` if the conversion is unsuccessful. [`Int16`](/reference/data-types/int-uint) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_int16_or_null('-16'),
    to_int16_or_null('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_int16_or_null('-16'): -16
to_int16_or_null('abc'): \N
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINT16ORZERO_A41C1410: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_int16`](#to_int16), this function converts an input value to a value of type [Int16](/reference/data-types/int-uint) but returns `0` in case of an error.

Supported arguments:
- String representations of (U)Int*.

Unsupported arguments (return `0`):
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_int16_or_zero('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [Int16](/reference/data-types/int-uint), overflow or underflow of the result occurs.
This is not considered an error.
:::

See also:
- [`to_int16`](#to_int16).
- [`to_int16_or_null`](#to_int16_or_null).
- [`to_int16_or_default`](#to_int16_or_default).
"#,
    syntax: r#"to_int16_or_zero(x)"#,
    arguments: r#"- `x` — A String representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type Int16, otherwise `0` if the conversion is unsuccessful. [`Int16`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_int16_or_zero('16'),
    to_int16_or_zero('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_int16_or_zero('16'): 16
to_int16_or_zero('abc'): 0
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINT256_E5B806D8: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [Int256](/reference/data-types/int-uint).
Throws an exception in case of an error.
The function uses rounding towards zero, meaning it truncates fractional digits of numbers.

Supported arguments:
- Values or string representations of type (U)Int*.
- Values of type Float*.

Unsupported arguments:
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_int256('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of Int256, the result over or under flows.
This is not considered an error.
:::

See also:
- [`to_int256_or_zero`](#to_int256_or_zero).
- [`to_int256_or_null`](#to_int256_or_null).
- [`to_int256_or_default`](#to_int256_or_default).
"#,
    syntax: r#"to_int256(expr)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)"#,
    parameters: r#""#,
    returned_value: r#"Returns a 256-bit integer value. [`Int256`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_int256(-256),
    to_int256(-256.256),
    to_int256('-256')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_int256(-256):     -256
to_int256(-256.256): -256
to_int256('-256'):   -256
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINT256ORDEFAULT_8A744662: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_int256`](#to_int256), this function converts an input value to a value of type [Int256](/reference/data-types/int-uint) but returns the default value in case of an error.
If no `default` value is passed then `0` is returned in case of an error.
"#,
    syntax: r#"to_int256_or_default(expr[, default])"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)
- `default` — Optional. The default value to return if parsing is unsuccessful. [`Int256`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type Int256 if successful, otherwise returns the default value if passed, or 0 if not. [`Int256`](/reference/data-types/int-uint)"#,
    examples: r#"**Successful conversion**

```sql title=Query
SELECT to_int256_or_default('-256', CAST('-1', 'Int256'))
```

```response title=Response
-256
```

**Failed conversion**

```sql title=Query
SELECT to_int256_or_default('abc', CAST('-1', 'Int256'))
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

pub static DOC_TOINT256ORNULL_3A9AA453: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_int256`](#to_int256), this function converts an input value to a value of type [Int256](/reference/data-types/int-uint) but returns `NULL` in case of an error.

Supported arguments:
- String representations of (U)Int*.

Unsupported arguments (return `NULL`):
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_int256_or_null('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [Int256](/reference/data-types/int-uint), overflow or underflow of the result occurs.
This is not considered an error.
:::

See also:
- [`to_int256`](#to_int256).
- [`to_int256_or_zero`](#to_int256_or_zero).
- [`to_int256_or_default`](#to_int256_or_default).
"#,
    syntax: r#"to_int256_or_null(x)"#,
    arguments: r#"- `x` — A String representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type Int256, otherwise `NULL` if the conversion is unsuccessful. [`Int256`](/reference/data-types/int-uint) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_int256_or_null('-256'),
    to_int256_or_null('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_int256_or_null('-256'): -256
to_int256_or_null('abc'):  \N
```
"#,
    introduced_in: r#"20.8.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINT256ORZERO_95CF83EF: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to type [Int256](/reference/data-types/int-uint) but returns `0` in case of an error.
Like [`to_int256`](#to_int256) but returns `0` instead of throwing an exception.

See also:
- [`to_int256`](#to_int256).
- [`to_int256_or_null`](#to_int256_or_null).
- [`to_int256_or_default`](#to_int256_or_default).
"#,
    syntax: r#"to_int256_or_zero(x)"#,
    arguments: r#"- `x` — Input value to convert. [`String`](/reference/data-types/string) or [`FixedString`](/reference/data-types/fixedstring) or [`Float*`](/reference/data-types/float) or [`Decimal`](/reference/data-types/decimal) or [`(U)Int*`](/reference/data-types/int-uint) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime)"#,
    parameters: r#""#,
    returned_value: r#"Returns the converted input value, otherwise `0` if conversion fails. [`Int256`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_int256_or_zero('123')
```

```response title=Response
123
```

**Failed conversion returns zero**

```sql title=Query
SELECT to_int256_or_zero('abc')
```

```response title=Response
0
```
"#,
    introduced_in: r#"20.8.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINT32_E6F7B9AD: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [`Int32`](/reference/data-types/int-uint).
Throws an exception in case of an error.

Supported arguments:
- Values or string representations of type (U)Int*.
- Values of type Float*.

Unsupported arguments:
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_int32('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [Int32](/reference/data-types/int-uint), the result over or under flows.
This is not considered an error.
For example: `SELECT to_int32(2147483648) == -2147483648;`
:::

:::note
The function uses [rounding towards zero](https://en.wikipedia.org/wiki/Rounding#Rounding_towards_zero), meaning it truncates fractional digits of numbers.
:::

See also:
- [`to_int32_or_zero`](#to_int32_or_zero).
- [`to_int32_or_null`](#to_int32_or_null).
- [`to_int32_or_default`](#to_int32_or_default).
"#,
    syntax: r#"to_int32(expr)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)"#,
    parameters: r#""#,
    returned_value: r#"Returns a 32-bit integer value. [`Int32`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_int32(-32),
    to_int32(-32.32),
    to_int32('-32')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_int32(-32):    -32
to_int32(-32.32): -32
to_int32('-32'):  -32
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINT32ORDEFAULT_E9A4B286: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_int32`](#to_int32), this function converts an input value to a value of type [Int32](/reference/data-types/int-uint) but returns the default value in case of an error.
If no `default` value is passed then `0` is returned in case of an error.
"#,
    syntax: r#"to_int32_or_default(expr[, default])"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)
- `default` — Optional. The default value to return if parsing is unsuccessful. [`Int32`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type Int32 if successful, otherwise returns the default value if passed or 0 if not. [`Int32`](/reference/data-types/int-uint)"#,
    examples: r#"**Successful conversion**

```sql title=Query
SELECT to_int32_or_default('-32', CAST('-1', 'Int32'))
```

```response title=Response
-32
```

**Failed conversion**

```sql title=Query
SELECT to_int32_or_default('abc', CAST('-1', 'Int32'))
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

pub static DOC_TOINT32ORNULL_718BA860: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_int32`](#to_int32), this function converts an input value to a value of type [Int32](/reference/data-types/int-uint) but returns `NULL` in case of an error.

Supported arguments:
- String representations of (U)Int*.

Unsupported arguments (return `NULL`):
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_int32_or_null('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [Int32](/reference/data-types/int-uint), overflow or underflow of the result occurs.
This is not considered an error.
:::

See also:
- [`to_int32`](#to_int32).
- [`to_int32_or_zero`](#to_int32_or_zero).
- [`to_int32_or_default`](#to_int32_or_default).
"#,
    syntax: r#"to_int32_or_null(x)"#,
    arguments: r#"- `x` — A String representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type Int32, otherwise `NULL` if the conversion is unsuccessful. [`Int32`](/reference/data-types/int-uint) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_int32_or_null('-32'),
    to_int32_or_null('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_int32_or_null('-32'): -32
to_int32_or_null('abc'): \N
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINT32ORZERO_EEAE0B86: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_int32`](#to_int32), this function converts an input value to a value of type [Int32](/reference/data-types/int-uint) but returns `0` in case of an error.

Supported arguments:
- String representations of (U)Int*.

Unsupported arguments (return `0`):
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_int32_or_zero('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [Int32](/reference/data-types/int-uint), overflow or underflow of the result occurs.
This is not considered an error.
:::

See also:
- [`to_int32`](#to_int32).
- [`to_int32_or_null`](#to_int32_or_null).
- [`to_int32_or_default`](#to_int32_or_default).
"#,
    syntax: r#"to_int32_or_zero(x)"#,
    arguments: r#"- `x` — A String representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type Int32, otherwise `0` if the conversion is unsuccessful. [`Int32`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_int32_or_zero('32'),
    to_int32_or_zero('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_int32_or_zero('32'): 32
to_int32_or_zero('abc'): 0
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINT64_D8136A77: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [`Int64`](/reference/data-types/int-uint).
Throws an exception in case of an error.

Supported arguments:
- Values or string representations of type (U)Int*.
- Values of type Float*.

Unsupported arguments:
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_int64('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [Int64](/reference/data-types/int-uint), the result over or under flows.
This is not considered an error.
For example: `SELECT to_int64(9223372036854775808) == -9223372036854775808;`
:::

:::note
The function uses [rounding towards zero](https://en.wikipedia.org/wiki/Rounding#Rounding_towards_zero), meaning it truncates fractional digits of numbers.
:::

See also:
- [`to_int64_or_zero`](#to_int64_or_zero).
- [`to_int64_or_null`](#to_int64_or_null).
- [`to_int64_or_default`](#to_int64_or_default).
"#,
    syntax: r#"to_int64(expr)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. Supported: values or string representations of type (U)Int*, values of type Float*. Unsupported: string representations of Float* values including NaN and Inf, string representations of binary and hexadecimal values. [`Expression`](/reference/data-types/special-data-types/expression)"#,
    parameters: r#""#,
    returned_value: r#"Returns a 64-bit integer value. [`Int64`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_int64(-64),
    to_int64(-64.64),
    to_int64('-64')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_int64(-64):    -64
to_int64(-64.64): -64
to_int64('-64'):  -64
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINT64ORDEFAULT_391CC9A3: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_int64`](#to_int64), this function converts an input value to a value of type [Int64](/reference/data-types/int-uint) but returns the default value in case of an error.
If no `default` value is passed then `0` is returned in case of an error.
"#,
    syntax: r#"to_int64_or_default(expr[, default])"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)
- `default` — Optional. The default value to return if parsing is unsuccessful. [`Int64`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type Int64 if successful, otherwise returns the default value if passed, or 0 if not. [`Int64`](/reference/data-types/int-uint)"#,
    examples: r#"**Successful conversion**

```sql title=Query
SELECT to_int64_or_default('-64', CAST('-1', 'Int64'))
```

```response title=Response
-64
```

**Failed conversion**

```sql title=Query
SELECT to_int64_or_default('abc', CAST('-1', 'Int64'))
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

pub static DOC_TOINT64ORNULL_E7BC6E40: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_int64`](#to_int64), this function converts an input value to a value of type [Int64](/reference/data-types/int-uint) but returns `NULL` in case of an error.

Supported arguments:
- String representations of (U)Int*.

Unsupported arguments (return `NULL`):
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_int64_or_null('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [Int64](/reference/data-types/int-uint), overflow or underflow of the result occurs.
This is not considered an error.
:::

See also:
- [`to_int64`](#to_int64).
- [`to_int64_or_zero`](#to_int64_or_zero).
- [`to_int64_or_default`](#to_int64_or_default).
"#,
    syntax: r#"to_int64_or_null(x)"#,
    arguments: r#"- `x` — A String representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type Int64, otherwise `NULL` if the conversion is unsuccessful. [`Int64`](/reference/data-types/int-uint) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_int64_or_null('-64'),
    to_int64_or_null('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_int64_or_null('-64'): -64
to_int64_or_null('abc'): \N
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINT64ORZERO_4BFD914F: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to type [Int64](/reference/data-types/int-uint) but returns `0` in case of an error.
Like [`to_int64`](#to_int64) but returns `0` instead of throwing an exception.

See also:
- [`to_int64`](#to_int64).
- [`to_int64_or_null`](#to_int64_or_null).
- [`to_int64_or_default`](#to_int64_or_default).
"#,
    syntax: r#"to_int64_or_zero(x)"#,
    arguments: r#"- `x` — Input value to convert. [`String`](/reference/data-types/string) or [`FixedString`](/reference/data-types/fixedstring) or [`Float*`](/reference/data-types/float) or [`Decimal`](/reference/data-types/decimal) or [`(U)Int*`](/reference/data-types/int-uint) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime)"#,
    parameters: r#""#,
    returned_value: r#"Returns the converted input value, otherwise `0` if conversion fails. [`Int64`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_int64_or_zero('123')
```

```response title=Response
123
```

**Failed conversion returns zero**

```sql title=Query
SELECT to_int64_or_zero('abc')
```

```response title=Response
0
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINT8_BF51390B: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [`Int8`](/reference/data-types/int-uint).
Throws an exception in case of an error.

Supported arguments:
- Values or string representations of type (U)Int*.
- Values of type Float*.

Unsupported arguments:
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_int8('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [Int8](/reference/data-types/int-uint), overflow or underflow of the result occurs.
This is not considered an error.
For example: `SELECT to_int8(128) == -128;`.
:::

:::note
The function uses [rounding towards zero](https://en.wikipedia.org/wiki/Rounding#Rounding_towards_zero), meaning it truncates fractional digits of numbers.
:::

See also:
- [`to_int8_or_zero`](#to_int8_or_zero).
- [`to_int8_or_null`](#to_int8_or_null).
- [`to_int8_or_default`](#to_int8_or_default).
"#,
    syntax: r#"to_int8(expr)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)"#,
    parameters: r#""#,
    returned_value: r#"Returns an 8-bit integer value. [`Int8`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_int8(-8),
    to_int8(-8.8),
    to_int8('-8')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_int8(-8):   -8
to_int8(-8.8): -8
to_int8('-8'): -8
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINT8ORDEFAULT_497A1B99: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_int8`](#to_int8), this function converts an input value to a value of type [Int8](/reference/data-types/int-uint) but returns the default value in case of an error.
If no `default` value is passed then `0` is returned in case of an error.
"#,
    syntax: r#"to_int8_or_default(expr[, default])"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)
- `default` — Optional. The default value to return if parsing is unsuccessful. [`Int8`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type Int8 if successful, otherwise returns the default value if passed, or 0 if not. [`Int8`](/reference/data-types/int-uint)"#,
    examples: r#"**Successful conversion**

```sql title=Query
SELECT to_int8_or_default('-8', CAST('-1', 'Int8'))
```

```response title=Response
-8
```

**Failed conversion**

```sql title=Query
SELECT to_int8_or_default('abc', CAST('-1', 'Int8'))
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

pub static DOC_TOINT8ORNULL_A222B57A: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_int8`](#to_int8), this function converts an input value to a value of type [Int8](/reference/data-types/int-uint) but returns `NULL` in case of an error.

Supported arguments:
- String representations of (U)Int*.

Unsupported arguments (return `NULL`):
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_int8_or_null('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [Int8](/reference/data-types/int-uint), overflow or underflow of the result occurs.
This is not considered an error.
:::

See also:
- [`to_int8`](#to_int8).
- [`to_int8_or_zero`](#to_int8_or_zero).
- [`to_int8_or_default`](#to_int8_or_default).
"#,
    syntax: r#"to_int8_or_null(x)"#,
    arguments: r#"- `x` — A String representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type Int8, otherwise `NULL` if the conversion is unsuccessful. [`Int8`](/reference/data-types/int-uint) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_int8_or_null('-8'),
    to_int8_or_null('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_int8_or_null('-8'):  -8
to_int8_or_null('abc'): \N
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINT8ORZERO_0AC567ED: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_int8`](#to_int8), this function converts an input value to a value of type [Int8](/reference/data-types/int-uint) but returns `0` in case of an error.

Supported arguments:
- String representations of (U)Int*.

Unsupported arguments (return `0`):
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_int8_or_zero('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [Int8](/reference/data-types/int-uint), overflow or underflow of the result occurs.
This is not considered an error.
:::

See also:
- [`to_int8`](#to_int8).
- [`to_int8_or_null`](#to_int8_or_null).
- [`to_int8_or_default`](#to_int8_or_default).
"#,
    syntax: r#"to_int8_or_zero(x)"#,
    arguments: r#"- `x` — A String representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type Int8, otherwise `0` if the conversion is unsuccessful. [`Int8`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_int8_or_zero('8'),
    to_int8_or_zero('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_int8_or_zero('8'): 8
to_int8_or_zero('abc'): 0
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};
