/*! Embedded documentation for general cast, string, boolean, and UUID conversion functions. */

use super::FunctionDocumentation;

pub static DOC_ACCURATECAST_2C2B52BD: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts a value to a specified data type. Unlike [`CAST`](#CAST), `checked_cast` performs stricter type checking and throws an exception if the conversion would result in a loss of data precision or if the conversion is not possible.

This function is safer than regular `CAST` as it prevents precision loss and invalid conversions.
"#,
    syntax: r#"checked_cast(x, T)"#,
    arguments: r#"- `x` — A value to convert. [`Any`](/reference/data-types)
- `T` — The target data type name. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns the converted value with the target data type. [`Any`](/reference/data-types)"#,
    examples: r#"**Successful conversion**

```sql title=Query
SELECT checked_cast(42, 'UInt16')
```

```response title=Response
┌─checked_cast(42, 'UInt16')─┐
│                         42 │
└────────────────────────────┘
```

**String to number**

```sql title=Query
SELECT checked_cast('123.45', 'Float64')
```

```response title=Response
┌─checked_cast('123.45', 'Float64')─┐
│                            123.45 │
└───────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ACCURATECASTORDEFAULT_8863E9BD: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts a value to a specified data type.
Like [`checked_cast`](#checked_cast), but returns a default value instead of throwing an exception if the conversion cannot be performed accurately.

If a default value is provided as the second argument, it must be of the target type.
If no default value is provided, the default value of the target type is used.
"#,
    syntax: r#"checked_cast_or_default(x, T[, default_value])"#,
    arguments: r#"- `x` — A value to convert. [`Any`](/reference/data-types)
- `T` — The target data type name. [`const String`](/reference/data-types/string)
- `default_value` — Optional. Default value to return if conversion fails. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns the converted value with the target data type, or the default value if conversion is not possible. [`Any`](/reference/data-types)"#,
    examples: r#"**Successful conversion**

```sql title=Query
SELECT checked_cast_or_default(42, 'String')
```

```response title=Response
┌─checked_cast_or_default(42, 'String')─┐
│ 42                                  │
└─────────────────────────────────────┘
```

**Failed conversion with explicit default**

```sql title=Query
SELECT checked_cast_or_default('abc', 'UInt32', 999::UInt32)
```

```response title=Response
┌─checked_cast_or_default('abc', 'UInt32', 999)─┐
│                                         999 │
└─────────────────────────────────────────────┘
```

**Failed conversion with implicit default**

```sql title=Query
SELECT checked_cast_or_default('abc', 'UInt32')
```

```response title=Response
┌─checked_cast_or_default('abc', 'UInt32')─┐
│                                      0 │
└────────────────────────────────────────┘
```
"#,
    introduced_in: r#"21.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ACCURATECASTORNULL_8362A601: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts a value to a specified data type.
Like [`checked_cast`](#checked_cast), but returns `NULL` instead of throwing an exception if the conversion cannot be performed accurately.

This function combines the safety of [`checked_cast`](#checked_cast) with graceful error handling.
"#,
    syntax: r#"checked_cast_or_null(x, T)"#,
    arguments: r#"- `x` — A value to convert. [`Any`](/reference/data-types)
- `T` — The target data type name. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns the converted value with the target data type, or `NULL` if conversion is not possible. [`Any`](/reference/data-types)"#,
    examples: r#"**Successful conversion**

```sql title=Query
SELECT checked_cast_or_null(42, 'String')
```

```response title=Response
┌─checked_cast_or_null(42, 'String')─┐
│ 42                               │
└──────────────────────────────────┘
```

**Failed conversion returns NULL**

```sql title=Query
SELECT checked_cast_or_null('abc', 'UInt32')
```

```response title=Response
┌─checked_cast_or_null('abc', 'UInt32')─┐
│                                ᴺᵁᴸᴸ │
└─────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_CAST_28392990: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts a value to a specified data type.
Unlike the reinterpret function, CAST tries to generate the same value in the target type.
If that is not possible, an exception is raised.
"#,
    syntax: r#"CAST(x, T)
or CAST(x AS T)
or x::T"#,
    arguments: r#"- `x` — A value of any type. [`Any`](/reference/data-types)
- `T` — The target data type. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns the converted value with the target data type. [`Any`](/reference/data-types)"#,
    examples: r#"**Basic usage**

```sql title=Query
SELECT CAST(42, 'String')
```

```response title=Response
┌─CAST(42, 'String')─┐
│ 42                 │
└────────────────────┘
```

**Using AS syntax**

```sql title=Query
SELECT CAST('2025-01-01' AS Date)
```

```response title=Response
┌─CAST('2025-01-01', 'Date')─┐
│                 2025-01-01 │
└────────────────────────────┘
```

**Using :: syntax**

```sql title=Query
SELECT '123'::UInt32
```

```response title=Response
┌─CAST('123', 'UInt32')─┐
│                   123 │
└───────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOBOOL_93C11866: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type Bool.
"#,
    syntax: r#"to_bool(expr)"#,
    arguments: r#"- `expr` — Expression returning a number or a string. For strings, accepts 'true' or 'false' (case-insensitive). [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`String`](/reference/data-types/string) or [`Expression`](/reference/data-types/special-data-types/expression)"#,
    parameters: r#""#,
    returned_value: r#"Returns `true` or `false` based on evaluation of the argument. [`Bool`](/reference/data-types/boolean)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_bool(to_uint8(1)),
    to_bool(to_int8(-1)),
    to_bool(to_float32(1.01)),
    to_bool('true'),
    to_bool('false'),
    to_bool('FALSE')
FORMAT one_field_per_line
```

```response title=Response
to_bool(to_uint8(1)):      true
to_bool(to_int8(-1)):      true
to_bool(to_float32(1.01)): true
to_bool('true'):          true
to_bool('false'):         false
to_bool('FALSE'):         false
```
"#,
    introduced_in: r#"22.2.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOFIXEDSTRING_7004BF3D: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts a [`String`](/reference/data-types/string) argument to a [`FixedString(N)`](/reference/data-types/fixedstring) type (a string of fixed length N).

If the string has fewer bytes than N, it is padded with null bytes to the right.
If the string has more bytes than N, an exception is thrown.
"#,
    syntax: r#"to_fixed_string(s, N)"#,
    arguments: r#"- `s` — String to convert. [`String`](/reference/data-types/string)
- `N` — Length of the resulting FixedString. [`const UInt*`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a FixedString of length N. [`FixedString(N)`](/reference/data-types/fixedstring)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_fixed_string('foo', 8) AS s;
```

```response title=Response
┌─s─────────────┐
│ foo\0\0\0\0\0 │
└───────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOSTRING_C424B461: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts values to their string representation.
For DateTime arguments, the function can take a second String argument containing the name of the time zone."#,
    syntax: r#"to_string(value[, timezone])"#,
    arguments: r#"- `value` — Value to convert to string. [`Any`](/reference/data-types)
- `timezone` — Optional. Timezone name for DateTime conversion. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a string representation of the input value. [`String`](/reference/data-types/string)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    now() AS ts,
    time_zone,
    to_string(ts, time_zone) AS str_tz_datetime
FROM system.time_zones
WHERE time_zone LIKE 'Europe%'
LIMIT 10
```

```response title=Response
┌──────────────────ts─┬─time_zone─────────┬─str_tz_datetime─────┐
│ 2023-09-08 19:14:59 │ Europe/Amsterdam  │ 2023-09-08 21:14:59 │
│ 2023-09-08 19:14:59 │ Europe/Andorra    │ 2023-09-08 21:14:59 │
│ 2023-09-08 19:14:59 │ Europe/Astrakhan  │ 2023-09-08 23:14:59 │
│ 2023-09-08 19:14:59 │ Europe/Athens     │ 2023-09-08 22:14:59 │
│ 2023-09-08 19:14:59 │ Europe/Belfast    │ 2023-09-08 20:14:59 │
└─────────────────────┴───────────────────┴─────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOSTRINGCUTTOZERO_FAC4176B: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Accepts a [String](/reference/data-types/string) or [FixedString](/reference/data-types/fixedstring) argument and returns a String that contains a copy of the original string truncated at the first null byte.

Null bytes (\\0) are considered as string terminators.
This function is useful for processing C-style strings or binary data where null bytes mark the end of meaningful content.
"#,
    syntax: r#"string_before_zero_byte(s)"#,
    arguments: r#"- `s` — String or FixedString to process. [`String`](/reference/data-types/string) or [`FixedString`](/reference/data-types/fixedstring)"#,
    parameters: r#""#,
    returned_value: r#"Returns a String containing the characters before the first null byte. [`String`](/reference/data-types/string)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    string_before_zero_byte('hello'),
    string_before_zero_byte('hello\0world')
```

```response title=Response
┌─string_before_zero_byte('hello')─┬─string_before_zero_byte('hello\0world')─┐
│ hello                      │ hello                             │
└────────────────────────────┴───────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOUUID_CF4EDD39: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts a String value to a UUID value.
"#,
    syntax: r#"to_uuid(string)"#,
    arguments: r#"- `string` — UUID as a string. [`String`](/reference/data-types/string) or [`FixedString`](/reference/data-types/fixedstring)"#,
    parameters: r#""#,
    returned_value: r#"Returns a UUID from the string representation of the UUID. [`UUID`](/reference/data-types/uuid)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_uuid('61f0c404-5cb3-11e7-907b-a6006ad3dba0') AS uuid
```

```response title=Response
┌─────────────────────────────────uuid─┐
│ 61f0c404-5cb3-11e7-907b-a6006ad3dba0 │
└──────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOUUIDORZERO_682D0EE9: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [UUID](/reference/data-types/uuid) but returns zero UUID in case of an error.
Like [`to_uuid`](/reference/functions/regular-functions/type-conversion-functions#to_uuid) but returns zero UUID (`00000000-0000-0000-0000-000000000000`) instead of throwing an exception on conversion errors.

Supported arguments:
- String representations of UUID in standard format (8-4-4-4-12 hexadecimal digits).
- String representations of UUID without hyphens (32 hexadecimal digits).

Unsupported arguments (return zero UUID):
- Invalid string formats.
- Non-string types.
"#,
    syntax: r#"to_uuid_or_zero(x)"#,
    arguments: r#"- `x` — A string representation of a UUID. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a UUID value if successful, otherwise zero UUID (`00000000-0000-0000-0000-000000000000`). [`UUID`](/reference/data-types/uuid)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_uuid_or_zero('550e8400-e29b-41d4-a716-446655440000') AS valid_uuid,
    to_uuid_or_zero('invalid-uuid') AS invalid_uuid
```

```response title=Response
┌─valid_uuid───────────────────────────┬─invalid_uuid─────────────────────────┐
│ 550e8400-e29b-41d4-a716-446655440000 │ 00000000-0000-0000-0000-000000000000 │
└──────────────────────────────────────┴──────────────────────────────────────┘
```
"#,
    introduced_in: r#"20.12.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};
