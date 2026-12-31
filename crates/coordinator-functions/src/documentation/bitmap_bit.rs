/*! Embedded documentation for bitmap and bitwise functions. */

use super::FunctionDocumentation;

pub static DOC_BITAND_D35707C0: FunctionDocumentation = FunctionDocumentation {
    description: r#"Performs bitwise AND operation between two values."#,
    syntax: r#"bit_and(a, b)"#,
    arguments: r#"- `a` — First value. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)
- `b` — Second value. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)"#,
    parameters: r#""#,
    returned_value: r#"Returns the result of bitwise operation `a AND b`"#,
    examples: r#"**Usage example**

```sql title=Query
CREATE TABLE bits
(
    `a` UInt8,
    `b` UInt8
)
ENGINE = MemoryStore;

INSERT INTO bits VALUES (0, 0), (0, 1), (1, 0), (1, 1);

SELECT
    a,
    b,
    bit_and(a, b)
FROM bits
```

```response title=Response
┌─a─┬─b─┬─bit_and(a, b)─┐
│ 0 │ 0 │            0 │
│ 0 │ 1 │            0 │
│ 1 │ 0 │            0 │
│ 1 │ 1 │            1 │
└───┴───┴──────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Bit"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITCOUNT_1694E35D: FunctionDocumentation = FunctionDocumentation {
    description: r#"Calculates the number of bits set to one in the binary representation of a number."#,
    syntax: r#"bit_count(x)"#,
    arguments: r#"- `x` — An integer or float value. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)"#,
    parameters: r#""#,
    returned_value: r#"Returns the number of bits set to one in `x`. [`UInt8`](/reference/data-types/int-uint).

:::note
The function does not convert the input value to a larger type ([sign extension](https://en.wikipedia.org/wiki/Sign_extension)).
For example: `bit_count(to_uint8(-1)) = 8`.
:::"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT bin(333), bit_count(333);
```

```response title=Response
┌─bin(333)─────────┬─bit_count(333)─┐
│ 0000000101001101 │             5 │
└──────────────────┴───────────────┘
```
"#,
    introduced_in: r#"20.3.0"#,
    categories: r#"Bit"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITNOT_95541027: FunctionDocumentation = FunctionDocumentation {
    description: r#"Performs the bitwise NOT operation."#,
    syntax: r#"bit_not(a)"#,
    arguments: r#"- `a` — Value for which to apply bitwise NOT operation. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns the result of `~a` i.e `a` with bits flipped."#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    CAST('5', 'UInt8') AS original,
    bin(original) AS original_binary,
    bit_not(original) AS result,
    bin(bit_not(original)) AS result_binary;
```

```response title=Response
┌─original─┬─original_binary─┬─result─┬─result_binary─┐
│        5 │ 00000101        │    250 │ 11111010      │
└──────────┴─────────────────┴────────┴───────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Bit"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITOR_A446F8F8: FunctionDocumentation = FunctionDocumentation {
    description: r#"Performs bitwise OR operation between two values."#,
    syntax: r#"bit_or(a, b)"#,
    arguments: r#"- `a` — First value. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)
- `b` — Second value. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)"#,
    parameters: r#""#,
    returned_value: r#"Returns the result of bitwise operation `a OR b`"#,
    examples: r#"**Usage example**

```sql title=Query
CREATE TABLE bits
(
    `a` UInt8,
    `b` UInt8
)
ENGINE = MemoryStore;

INSERT INTO bits VALUES (0, 0), (0, 1), (1, 0), (1, 1);

SELECT
    a,
    b,
    bit_or(a, b)
FROM bits;
```

```response title=Response
┌─a─┬─b─┬─bit_or(a, b)─┐
│ 0 │ 0 │           0 │
│ 0 │ 1 │           1 │
│ 1 │ 0 │           1 │
│ 1 │ 1 │           1 │
└───┴───┴─────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Bit"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITSHIFTLEFT_5A5D96B3: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Shifts the binary representation of a value to the left by a specified number of bit positions.

A `FixedString` or a `String` is treated as a single multibyte value.

Bits of a `FixedString` value are lost as they are shifted out.
On the contrary, a `String` value is extended with additional bytes, so no bits are lost."#,
    syntax: r#"bit_shift_left(a, N)"#,
    arguments: r#"- `a` — A value to shift. [`(U)Int*`](/reference/data-types/int-uint) or [`String`](/reference/data-types/string) or [`FixedString`](/reference/data-types/fixedstring)
- `N` — The number of positions to shift. [`UInt8/16/32/64`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns the shifted value with type equal to that of `a`."#,
    examples: r#"**Usage example with binary encoding**

```sql title=Query
SELECT 99 AS a, bin(a), bit_shift_left(a, 2) AS a_shifted, bin(a_shifted);
```

```response title=Response
┌──a─┬─bin(99)──┬─a_shifted─┬─bin(bit_shift_left(99, 2))─┐
│ 99 │ 01100011 │       140 │ 10001100                 │
└────┴──────────┴───────────┴──────────────────────────┘
```

**Usage example with hexadecimal encoding**

```sql title=Query
SELECT 'abc' AS a, hex_encode(a), bit_shift_left(a, 4) AS a_shifted, hex_encode(a_shifted);
```

```response title=Response
┌─a───┬─hex_encode('abc')─┬─a_shifted─┬─hex_encode(bit_shift_left('abc', 4))─┐
│ abc │ 616263     │ &0        │ 06162630                    │
└─────┴────────────┴───────────┴─────────────────────────────┘
```

**Usage example with Fixed String encoding**

```sql title=Query
SELECT to_fixed_string('abc', 3) AS a, hex_encode(a), bit_shift_left(a, 4) AS a_shifted, hex_encode(a_shifted);
```

```response title=Response
┌─a───┬─hex_encode(to_fixed_string('abc', 3))─┬─a_shifted─┬─hex_encode(bit_shift_left(to_fixed_string('abc', 3), 4))─┐
│ abc │ 616263                       │ &0        │ 162630                                        │
└─────┴──────────────────────────────┴───────────┴───────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Bit"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITSHIFTRIGHT_002AA75C: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Shifts the binary representation of a value to the right by a specified number of bit positions.

A `FixedString` or a `String` is treated as a single multibyte value.

Bits of a `FixedString` value are lost as they are shifted out.
On the contrary, a `String` value is extended with additional bytes, so no bits are lost."#,
    syntax: r#"bit_shift_right(a, N)"#,
    arguments: r#"- `a` — A value to shift. [`(U)Int*`](/reference/data-types/int-uint) or [`String`](/reference/data-types/string) or [`FixedString`](/reference/data-types/fixedstring)
- `N` — The number of positions to shift. [`UInt8/16/32/64`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns the shifted value with type equal to that of `a`."#,
    examples: r#"**Usage example with binary encoding**

```sql title=Query
SELECT 101 AS a, bin(a), bit_shift_right(a, 2) AS a_shifted, bin(a_shifted);
```

```response title=Response
┌───a─┬─bin(101)─┬─a_shifted─┬─bin(bit_shift_right(101, 2))─┐
│ 101 │ 01100101 │        25 │ 00011001                   │
└─────┴──────────┴───────────┴────────────────────────────┘
```

**Usage example with hexadecimal encoding**

```sql title=Query
SELECT 'abc' AS a, hex_encode(a), bit_shift_left(a, 4) AS a_shifted, hex_encode(a_shifted);
```

```response title=Response
┌─a───┬─hex_encode('abc')─┬─a_shifted─┬─hex_encode(bit_shift_right('abc', 12))─┐
│ abc │ 616263     │           │ 0616                          │
└─────┴────────────┴───────────┴───────────────────────────────┘
```

**Usage example with Fixed String encoding**

```sql title=Query
SELECT to_fixed_string('abc', 3) AS a, hex_encode(a), bit_shift_right(a, 12) AS a_shifted, hex_encode(a_shifted);
```

```response title=Response
┌─a───┬─hex_encode(to_fixed_string('abc', 3))─┬─a_shifted─┬─hex_encode(bit_shift_right(to_fixed_string('abc', 3), 12))─┐
│ abc │ 616263                       │           │ 000616                                          │
└─────┴──────────────────────────────┴───────────┴─────────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Bit"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITXOR_42A57D41: FunctionDocumentation = FunctionDocumentation {
    description: r#"Performs bitwise exclusive or (XOR) operation between two values."#,
    syntax: r#"bit_xor(a, b)"#,
    arguments: r#"- `a` — First value. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)
- `b` — Second value. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)"#,
    parameters: r#""#,
    returned_value: r#"Returns the result of bitwise operation `a XOR b`"#,
    examples: r#"**Usage example**

```sql title=Query
CREATE TABLE bits
(
    `a` UInt8,
    `b` UInt8
)
ENGINE = MemoryStore;

INSERT INTO bits VALUES (0, 0), (0, 1), (1, 0), (1, 1);

SELECT
    a,
    b,
    bit_xor(a, b)
FROM bits;
```

```response title=Response
┌─a─┬─b─┬─bit_xor(a, b)─┐
│ 0 │ 0 │            0 │
│ 0 │ 1 │            1 │
│ 1 │ 0 │            1 │
│ 1 │ 1 │            0 │
└───┴───┴──────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Bit"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_EMPTY: FunctionDocumentation = FunctionDocumentation {
    description: r#"Creates an empty 64-bit Roaring `Bitmap`."#,
    syntax: r#"bitmap_empty()"#,
    arguments: r#"None."#,
    parameters: r#""#,
    returned_value: r#"An empty `Bitmap`."#,
    examples: r#"SELECT bitmap_cardinality(bitmap_empty());"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_BUILD: FunctionDocumentation = FunctionDocumentation {
    description: r#"Builds a 64-bit Roaring `Bitmap` from an array of non-negative 8..64-bit integers."#,
    syntax: r#"bitmap_build(arr)"#,
    arguments: r#"- `arr` — `Array` of 8..64-bit integers (`NULL` elements are ignored; negative values fail)."#,
    parameters: r#""#,
    returned_value: r#"A `Bitmap` containing the distinct elements of `arr`."#,
    examples: r#"SELECT bitmap_to_array(bitmap_build([3, 1, 3, 2]));"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_FROM_RANGE: FunctionDocumentation = FunctionDocumentation {
    description: r#"Creates a `Bitmap` containing all integers in the half-open interval `[start, end)`."#,
    syntax: r#"bitmap_from_range(start, end)"#,
    arguments: r#"- `start` — Inclusive lower bound (non-negative integer).
- `end` — Exclusive upper bound (non-negative integer)."#,
    parameters: r#""#,
    returned_value: r#"A `Bitmap` containing `[start, end)`, or empty if `start >= end`."#,
    examples: r#"SELECT bitmap_cardinality(bitmap_from_range(10, 20));"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_TO_ARRAY: FunctionDocumentation = FunctionDocumentation {
    description: r#"Materializes the sorted elements of a `Bitmap` as `Array(UInt64)`."#,
    syntax: r#"bitmap_to_array(b)"#,
    arguments: r#"- `b` — `Bitmap` value."#,
    parameters: r#""#,
    returned_value: r#"Sorted `Array(UInt64)` of all elements in `b`."#,
    examples: r#"SELECT bitmap_to_array(bitmap_build([10, 2, 5]));"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_TO_STRING: FunctionDocumentation = FunctionDocumentation {
    description: r#"Formats the sorted elements of a `Bitmap` as a comma-separated string (`'1,2,3'`)."#,
    syntax: r#"bitmap_to_string(b)"#,
    arguments: r#"- `b` — `Bitmap` value."#,
    parameters: r#""#,
    returned_value: r#"`String` listing elements in ascending order."#,
    examples: r#"SELECT bitmap_to_string(bitmap_build([3, 1, 2]));"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_TO_BYTES: FunctionDocumentation = FunctionDocumentation {
    description: r#"Serializes a `Bitmap` into its portable 64-bit Roaring binary representation (empty bitmap = empty byte string)."#,
    syntax: r#"bitmap_to_bytes(b)"#,
    arguments: r#"- `b` — `Bitmap` value."#,
    parameters: r#""#,
    returned_value: r#"Raw portable 64-bit Roaring bytes as `String`."#,
    examples: r#"SELECT length(bitmap_to_bytes(bitmap_build([1, 2, 3])));"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_FROM_BYTES: FunctionDocumentation = FunctionDocumentation {
    description: r#"Deserializes a `Bitmap` from its portable 64-bit Roaring binary representation."#,
    syntax: r#"bitmap_from_bytes(bytes)"#,
    arguments: r#"- `bytes` — `String` or `FixedString` holding portable 64-bit Roaring bytes."#,
    parameters: r#""#,
    returned_value: r#"Decoded `Bitmap`."#,
    examples: r#"SELECT bitmap_cardinality(bitmap_from_bytes(bitmap_to_bytes(bitmap_build([1, 2]))));"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_AND: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes the set intersection of two `Bitmap` values."#,
    syntax: r#"bitmap_and(a, b)"#,
    arguments: r#"- `a`, `b` — `Bitmap` values."#,
    parameters: r#""#,
    returned_value: r#"`Bitmap` containing elements present in both `a` and `b`."#,
    examples: r#"SELECT bitmap_to_array(bitmap_and(bitmap_build([1, 2, 3]), bitmap_build([2, 3, 4])));"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_OR: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes the set union of two `Bitmap` values."#,
    syntax: r#"bitmap_or(a, b)"#,
    arguments: r#"- `a`, `b` — `Bitmap` values."#,
    parameters: r#""#,
    returned_value: r#"`Bitmap` containing elements present in `a` or `b`."#,
    examples: r#"SELECT bitmap_to_array(bitmap_or(bitmap_build([1, 2]), bitmap_build([2, 3])));"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_XOR: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes the symmetric difference of two `Bitmap` values."#,
    syntax: r#"bitmap_xor(a, b)"#,
    arguments: r#"- `a`, `b` — `Bitmap` values."#,
    parameters: r#""#,
    returned_value: r#"`Bitmap` containing elements present in exactly one of `a` or `b`."#,
    examples: r#"SELECT bitmap_to_array(bitmap_xor(bitmap_build([1, 2]), bitmap_build([2, 3])));"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_ANDNOT: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes the set difference `a \ b` of two `Bitmap` values."#,
    syntax: r#"bitmap_andnot(a, b)"#,
    arguments: r#"- `a`, `b` — `Bitmap` values."#,
    parameters: r#""#,
    returned_value: r#"`Bitmap` containing elements in `a` that are not in `b`."#,
    examples: r#"SELECT bitmap_to_array(bitmap_andnot(bitmap_build([1, 2, 3]), bitmap_build([2])));"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_AND_CARDINALITY: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the exact cardinality of the intersection of two `Bitmap` values without allocating an intermediate bitmap."#,
    syntax: r#"bitmap_and_cardinality(a, b)"#,
    arguments: r#"- `a`, `b` — `Bitmap` values."#,
    parameters: r#""#,
    returned_value: r#"`UInt64` count of elements in both `a` and `b`."#,
    examples: r#"SELECT bitmap_and_cardinality(bitmap_build([1, 2, 3]), bitmap_build([2, 3, 4]));"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_OR_CARDINALITY: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the exact cardinality of the union of two `Bitmap` values without allocating an intermediate bitmap."#,
    syntax: r#"bitmap_or_cardinality(a, b)"#,
    arguments: r#"- `a`, `b` — `Bitmap` values."#,
    parameters: r#""#,
    returned_value: r#"`UInt64` count of distinct elements across `a` and `b`."#,
    examples: r#"SELECT bitmap_or_cardinality(bitmap_build([1, 2]), bitmap_build([2, 3]));"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_XOR_CARDINALITY: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the exact cardinality of the symmetric difference of two `Bitmap` values without allocating an intermediate bitmap."#,
    syntax: r#"bitmap_xor_cardinality(a, b)"#,
    arguments: r#"- `a`, `b` — `Bitmap` values."#,
    parameters: r#""#,
    returned_value: r#"`UInt64` count of elements in exactly one of `a` or `b`."#,
    examples: r#"SELECT bitmap_xor_cardinality(bitmap_build([1, 2]), bitmap_build([2, 3]));"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_ANDNOT_CARDINALITY: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the exact cardinality of the set difference `a \ b` without allocating an intermediate bitmap."#,
    syntax: r#"bitmap_andnot_cardinality(a, b)"#,
    arguments: r#"- `a`, `b` — `Bitmap` values."#,
    parameters: r#""#,
    returned_value: r#"`UInt64` count of elements in `a` not in `b`."#,
    examples: r#"SELECT bitmap_andnot_cardinality(bitmap_build([1, 2, 3]), bitmap_build([2]));"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_CARDINALITY: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the number of distinct elements stored in a `Bitmap`."#,
    syntax: r#"bitmap_cardinality(b)"#,
    arguments: r#"- `b` — `Bitmap` value."#,
    parameters: r#""#,
    returned_value: r#"`UInt64` element count."#,
    examples: r#"SELECT bitmap_cardinality(bitmap_build([1, 2, 2, 3]));"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_IS_EMPTY: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns `true` if the `Bitmap` contains no elements."#,
    syntax: r#"bitmap_is_empty(b)"#,
    arguments: r#"- `b` — `Bitmap` value."#,
    parameters: r#""#,
    returned_value: r#"`Bool` (`true` when empty, `false` otherwise)."#,
    examples: r#"SELECT bitmap_is_empty(bitmap_empty());"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_CONTAINS: FunctionDocumentation = FunctionDocumentation {
    description: r#"Checks whether a `Bitmap` contains the given integer element."#,
    syntax: r#"bitmap_contains(b, x)"#,
    arguments: r#"- `b` — `Bitmap` value.
- `x` — 8..64-bit integer to test (negative values always return `false`)."#,
    parameters: r#""#,
    returned_value: r#"`Bool`."#,
    examples: r#"SELECT bitmap_contains(bitmap_build([1, 5, 9]), 5);"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_HAS_ALL: FunctionDocumentation = FunctionDocumentation {
    description: r#"Checks whether `a` is a superset of `b` (every element of `b` is present in `a`)."#,
    syntax: r#"bitmap_has_all(a, b)"#,
    arguments: r#"- `a`, `b` — `Bitmap` values."#,
    parameters: r#""#,
    returned_value: r#"`Bool`."#,
    examples: r#"SELECT bitmap_has_all(bitmap_build([1, 2, 3]), bitmap_build([1, 3]));"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_HAS_ANY: FunctionDocumentation = FunctionDocumentation {
    description: r#"Checks whether two `Bitmap` values share at least one element."#,
    syntax: r#"bitmap_has_any(a, b)"#,
    arguments: r#"- `a`, `b` — `Bitmap` values."#,
    parameters: r#""#,
    returned_value: r#"`Bool`."#,
    examples: r#"SELECT bitmap_has_any(bitmap_build([1, 2]), bitmap_build([2, 3]));"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_MIN: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the smallest element in a `Bitmap`, or `NULL` if it is empty."#,
    syntax: r#"bitmap_min(b)"#,
    arguments: r#"- `b` — `Bitmap` value."#,
    parameters: r#""#,
    returned_value: r#"`Nullable(UInt64)`."#,
    examples: r#"SELECT bitmap_min(bitmap_build([10, 3, 7]));"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_MAX: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the largest element in a `Bitmap`, or `NULL` if it is empty."#,
    syntax: r#"bitmap_max(b)"#,
    arguments: r#"- `b` — `Bitmap` value."#,
    parameters: r#""#,
    returned_value: r#"`Nullable(UInt64)`."#,
    examples: r#"SELECT bitmap_max(bitmap_build([10, 3, 7]));"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_RANK: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the number of elements in `b` that are less than or equal to `x`."#,
    syntax: r#"bitmap_rank(b, x)"#,
    arguments: r#"- `b` — `Bitmap` value.
- `x` — 8..64-bit integer threshold."#,
    parameters: r#""#,
    returned_value: r#"`UInt64` count of elements `<= x`."#,
    examples: r#"SELECT bitmap_rank(bitmap_build([1, 5, 10]), 5);"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_ADD: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns a `Bitmap` with the non-negative integer `x` added."#,
    syntax: r#"bitmap_add(b, x)"#,
    arguments: r#"- `b` — `Bitmap` value.
- `x` — Non-negative 8..64-bit integer."#,
    parameters: r#""#,
    returned_value: r#"Updated `Bitmap`."#,
    examples: r#"SELECT bitmap_to_array(bitmap_add(bitmap_build([1, 2]), 5));"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_REMOVE: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns a `Bitmap` with the integer `x` removed if present."#,
    syntax: r#"bitmap_remove(b, x)"#,
    arguments: r#"- `b` — `Bitmap` value.
- `x` — 8..64-bit integer."#,
    parameters: r#""#,
    returned_value: r#"Updated `Bitmap`."#,
    examples: r#"SELECT bitmap_to_array(bitmap_remove(bitmap_build([1, 2, 3]), 2));"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_SUBSET_IN_RANGE: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns a `Bitmap` containing only the elements of `b` within the half-open interval `[start, end)`."#,
    syntax: r#"bitmap_subset_in_range(b, start, end)"#,
    arguments: r#"- `b` — `Bitmap` value.
- `start` — Inclusive lower bound.
- `end` — Exclusive upper bound."#,
    parameters: r#""#,
    returned_value: r#"Filtered `Bitmap`."#,
    examples: r#"SELECT bitmap_to_array(bitmap_subset_in_range(bitmap_build([1, 5, 10, 15]), 5, 15));"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_SUBSET_LIMIT: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns a paginated slice of `b`: skips the first `offset` sorted elements and keeps at most `limit` elements."#,
    syntax: r#"bitmap_subset_limit(b, offset, limit)"#,
    arguments: r#"- `b` — `Bitmap` value.
- `offset` — Number of smallest elements to skip.
- `limit` — Maximum number of elements to keep."#,
    parameters: r#""#,
    returned_value: r#"Paginated `Bitmap`."#,
    examples: r#"SELECT bitmap_to_array(bitmap_subset_limit(bitmap_build([10, 20, 30, 40]), 1, 2));"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_XOR: FunctionDocumentation = FunctionDocumentation {
    description: r#"Alias of `bit_xor`: computes the bitwise exclusive OR of two integers."#,
    syntax: r#"xor(a, b)"#,
    arguments: r#"- `a` — First integer.
- `b` — Second integer."#,
    parameters: r#""#,
    returned_value: r#"Bitwise XOR of `a` and `b`."#,
    examples: r#"SELECT xor(12, 10);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Bit"#,
    deterministic: Some(true),
    higher_order: Some(false),
};
