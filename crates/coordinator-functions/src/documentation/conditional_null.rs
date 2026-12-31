/*! Embedded documentation for conditional, null-handling, and comparison functions. */

use super::FunctionDocumentation;

pub static DOC_ASSUMENOTNULL_5B8EF017: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the corresponding non-`Nullable` value for a value of type [`Nullable`](/reference/data-types/nullable).
If the original value is `NULL`, an arbitrary result can be returned.

See also: functions [`ifNull`](#ifNull) and [`coalesce`](#coalesce).
"#,
    syntax: r#"assume_not_null(x)"#,
    arguments: r#"- `x` — The original value of any nullable type. [`Nullable(T)`](/reference/data-types/nullable)"#,
    parameters: r#""#,
    returned_value: r#"Returns the non-nullable value, if the original value was not `NULL`, otherwise an arbitrary value, if the input value is `NULL`. [`Any`](/reference/data-types)"#,
    examples: r#"**Usage example**

```sql title=Query
CREATE TABLE t_null (x Int8, y Nullable(Int8))
ENGINE=ColumnStore()
ORDER BY x;

INSERT INTO t_null VALUES (1, NULL), (2, 3);

SELECT assume_not_null(y) FROM t_null;
SELECT toTypeName(assume_not_null(y)) FROM t_null;
```

```response title=Response
┌─assume_not_null(y)─┐
│                0 │
│                3 │
└──────────────────┘
┌─toTypeName(assume_not_null(y))─┐
│ Int8                         │
│ Int8                         │
└──────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Null"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_COALESCE_F1154AE1: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the leftmost non-`NULL` argument.
"#,
    syntax: r#"coalesce(x[, y, ...])"#,
    arguments: r#"- `x[, y, ...]` — Any number of parameters of non-compound type. All parameters must be of mutually compatible data types. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns the first non-`NULL` argument, otherwise `NULL`, if all arguments are `NULL`. [`Any`](/reference/data-types) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
-- Consider a list of contacts that may specify multiple ways to contact a customer.

CREATE TABLE aBook
(
    name String,
    mail Nullable(String),
    phone Nullable(String),
    telegram Nullable(UInt32)
)
ENGINE = ColumnStore
ORDER BY tuple();

INSERT INTO aBook VALUES ('client 1', NULL, '123-45-67', 123), ('client 2', NULL, NULL, NULL);

-- The mail and phone fields are of type String, but the telegram field is UInt32 so it needs to be converted to String.

-- Get the first available contact method for the customer from the contact list

SELECT name, coalesce(mail, phone, CAST(telegram,'Nullable(String)')) FROM aBook;
```

```response title=Response
┌─name─────┬─coalesce(mail, phone, CAST(telegram, 'Nullable(String)'))─┐
│ client 1 │ 123-45-67                                                 │
│ client 2 │ ᴺᵁᴸᴸ                                                      │
└──────────┴───────────────────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Null"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_GREATEST_1130A355: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the greatest value among the arguments.
`NULL` arguments are ignored.

- For arrays, returns the lexicographically greatest array.
- For `DateTime` types, the result type is promoted to the largest type (e.g., `DateTime64` if mixed with `DateTime32`).

:::note Use setting `least_greatest_legacy_null_behavior` to change `NULL` behavior
NULL arguments are ignored.
To retain the previous behavior, set setting `least_greatest_legacy_null_behavior` (default: `false`) to `true`.
:::
"#,
    syntax: r#"greatest(x1[, x2, ...])"#,
    arguments: r#"- `x1[, x2, ...]` — One or multiple values to compare. All arguments must be of comparable types. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns the greatest value among the arguments, promoted to the largest compatible type. [`Any`](/reference/data-types)"#,
    examples: r#"**Numeric types**

```sql title=Query
-- The type returned is a Float64 as the UInt8 must be promoted to 64 bit for the comparison.
SELECT greatest(1, 2, to_uint8(3), 3.) AS result, toTypeName(result) AS type;
```

```response title=Response
┌─result─┬─type────┐
│      3 │ Float64 │
└────────┴─────────┘
```

**Arrays**

```sql title=Query
SELECT greatest(['hello'], ['there'], ['world']);
```

```response title=Response
┌─greatest(['hello'], ['there'], ['world'])─┐
│ ['world']                                 │
└───────────────────────────────────────────┘
```

**DateTime types**

```sql title=Query
-- The type returned is a DateTime64 as the DateTime32 must be promoted to 64 bit for the comparison.
SELECT greatest(to_datetime32('2025-01-02 12:00:00'), to_datetime64('2025-01-01 12:00:00.000', 3));
```

```response title=Response
┌─greatest(toD⋯0.000', 3))─┐
│  2025-01-02 12:00:00.000 │
└──────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Conditional"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_IF_39C8942E: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns `then` when `cond` is nonzero, otherwise `else`. A NULL condition is false. Branches must have a common result type. At execution, only the selected branch is evaluated. Constant expressions may be evaluated while planning; leading constant conditions skip branches that cannot be selected."#,
    syntax: r#"if(cond, then, else)"#,
    arguments: r#"- `cond` — The evaluated condition. [`UInt8`](/reference/data-types/int-uint) or [`Nullable(UInt8)`](/reference/data-types/nullable) or [`NULL`](/reference/syntax#null)
- `then` — The expression returned if `cond` is true. - `else` — The expression returned if `cond` is false or `NULL`."#,
    parameters: r#""#,
    returned_value: r#"The result of either the `then` or `else` expressions, depending on condition `cond`."#,
    examples: r#"**Example usage**

```sql title=Query
SELECT if(1, 2 + 2, 2 + 6) AS res;
```

```response title=Response
┌─res─┐
│   4 │
└─────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Conditional"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_IFNULL_80C5EAD8: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns an alternative value if the first argument is `NULL`.
"#,
    syntax: r#"ifNull(x, alt)"#,
    arguments: r#"- `x` — The value to check for `NULL`. [`Any`](/reference/data-types)
- `alt` — The value that the function returns if `x` is `NULL`. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns the value of `x` if it is not `NULL`, otherwise `alt`. [`Any`](/reference/data-types)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT ifNull('a', 'b'), ifNull(NULL, 'b');
```

```response title=Response
┌─ifNull('a', 'b')─┬─ifNull(NULL, 'b')─┐
│ a                │ b                 │
└──────────────────┴───────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Null"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_IN_13B5BFE9: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns NULL when x is NULL. Otherwise compares x with the non-NULL elements of the set."#,
    syntax: r#"is_in(x, set)"#,
    arguments: r#"- `x` — The value to check. - `set` — The set of values."#,
    parameters: r#""#,
    returned_value: r#"Returns 1 if the set contains a matching value, 0 if it contains no match, and NULL if x is NULL."#,
    examples: r#"**Basic usage**

```sql title=Query
SELECT is_in(1, (1, 2, 3))
```

```response title=Response
1
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Comparison"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ISNOTNULL_F4C8C5CA: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Checks if the argument is not `NULL`.

Also see: operator [`IS NOT NULL`](/reference/operators#is_not_null).
"#,
    syntax: r#"is_not_null(x)"#,
    arguments: r#"- `x` — A value of non-compound data type. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns `1` if `x` is not `NULL`, otherwise `0`. [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
CREATE TABLE t_null
(
  x Int32,
  y Nullable(Int32)
)
ENGINE = ColumnStore
ORDER BY tuple();

INSERT INTO t_null VALUES (1, NULL), (2, 3);

SELECT x FROM t_null WHERE is_not_null(y);
```

```response title=Response
┌─x─┐
│ 2 │
└───┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Null"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ISNULL_771318A7: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Checks if the argument is `NULL`.

Also see: operator [`IS NULL`](/reference/operators#is_null).
"#,
    syntax: r#"is_null(x)"#,
    arguments: r#"- `x` — A value of non-compound data type. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns `1` if `x` is `NULL`, otherwise `0`. [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
CREATE TABLE t_null
(
  x Int32,
  y Nullable(Int32)
)
ENGINE = ColumnStore
ORDER BY tuple();

INSERT INTO t_null VALUES (1, NULL), (2, 3);

SELECT x FROM t_null WHERE is_null(y);
```

```response title=Response
┌─x─┐
│ 1 │
└───┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Null"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ISNULLABLE_27570670: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Checks whether the argument's data type is `Nullable` (i.e it allows `NULL` values).
"#,
    syntax: r#"is_nullable(x)"#,
    arguments: r#"- `x` — A value of any data type. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns `1` if `x` is of a `Nullable` data type, otherwise `0`. [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
CREATE TABLE tab (
    ordinary_col UInt32,
    nullable_col Nullable(UInt32)
)
ENGINE = ColumnStore
ORDER BY tuple();
INSERT INTO tab (ordinary_col, nullable_col) VALUES (1,1), (2, 2), (3,3);
SELECT is_nullable(ordinary_col), is_nullable(nullable_col) FROM tab;
```

```response title=Response
┌───is_nullable(ordinary_col)──┬───is_nullable(nullable_col)──┐
│                           0 │                           1 │
│                           0 │                           1 │
│                           0 │                           1 │
└─────────────────────────────┴─────────────────────────────┘
```
"#,
    introduced_in: r#"22.7.0"#,
    categories: r#"Null"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ISZEROORNULL_5ED08CFB: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Checks if the argument is either zero (`0`) or `NULL`.
"#,
    syntax: r#"is_zero_or_null(x)"#,
    arguments: r#"- `x` — A numeric value. [`UInt`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns `1` if `x` is `NULL` or equal to zero, otherwise `0`. [`UInt8/16/32/64`](/reference/data-types/int-uint) or [`Float32/Float64`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
CREATE TABLE t_null
(
  x Int32,
  y Nullable(Int32)
)
ENGINE = ColumnStore
ORDER BY tuple();

INSERT INTO t_null VALUES (1, NULL), (2, 0), (3, 3);

SELECT x FROM t_null WHERE is_zero_or_null(y);
```

```response title=Response
┌─x─┐
│ 1 │
│ 2 │
└───┘
```
"#,
    introduced_in: r#"20.3.0"#,
    categories: r#"Null"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_LEAST_8451FC65: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the smallest value among the arguments.
`NULL` arguments are ignored.

- For arrays, returns the lexicographically least array.
- For DateTime types, the result type is promoted to the largest type (e.g., DateTime64 if mixed with DateTime32).

:::note Use setting `least_greatest_legacy_null_behavior` to change `NULL` behavior
NULL arguments are ignored.
To retain the previous behavior, set setting `least_greatest_legacy_null_behavior` (default: `false`) to `true`.
:::
"#,
    syntax: r#"least(x1[, x2, ...])"#,
    arguments: r#"- `x1[, x2, ...]` — A single value or multiple values to compare. All arguments must be of comparable types. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns the least value among the arguments, promoted to the largest compatible type. [`Any`](/reference/data-types)"#,
    examples: r#"**Numeric types**

```sql title=Query
-- The type returned is a Float64 as the UInt8 must be promoted to 64 bit for the comparison.
SELECT least(1, 2, to_uint8(3), 3.) AS result, toTypeName(result) AS type;
```

```response title=Response
┌─result─┬─type────┐
│      1 │ Float64 │
└────────┴─────────┘
```

**Arrays**

```sql title=Query
SELECT least(['hello'], ['there'], ['world']);
```

```response title=Response
┌─least(['hell⋯ ['world'])─┐
│ ['hello']                │
└──────────────────────────┘
```

**DateTime types**

```sql title=Query
-- The type returned is a DateTime64 as the DateTime32 must be promoted to 64 bit for the comparison.
SELECT least(to_datetime32('2025-01-02 12:00:00'), to_datetime64('2025-01-01 12:00:00.000', 3));
```

```response title=Response
┌─least(to_date⋯0.000', 3))─┐
│  2025-01-01 12:00:00.000 │
└──────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Conditional"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_MULTIIF_E3F22A85: FunctionDocumentation = FunctionDocumentation {
    description: r#"Evaluates conditions in order and returns the branch value for the first true condition, or `else` when none is true. Zero and NULL conditions are false. All branch values must have a common result type. At execution, only the selected branch is evaluated. Constant expressions may be evaluated while planning; leading constant conditions skip branches that cannot be selected."#,
    syntax: r#"multiIf(cond_1, then_1, cond_2, then_2, ..., else)"#,
    arguments: r#"- `cond_N` — The N-th evaluated condition which controls if `then_N` is returned. [`UInt8`](/reference/data-types/int-uint) or [`Nullable(UInt8)`](/reference/data-types/nullable) or [`NULL`](/reference/syntax#null)
- `then_N` — The result of the function when `cond_N` is true. - `else` — The result of the function if none of the conditions is true."#,
    parameters: r#""#,
    returned_value: r#"Returns the result of `then_N` for matching `cond_N`, otherwise returns the `else` condition."#,
    examples: r#"**Example usage**

```sql title=Query
CREATE TABLE LEFT_RIGHT (left Nullable(UInt8), right Nullable(UInt8)) ENGINE = MemoryStore;
INSERT INTO LEFT_RIGHT VALUES (NULL, 4), (1, 3), (2, 2), (3, 1), (4, NULL);

SELECT
    left,
    right,
    multiIf(left < right, 'left is smaller', left > right, 'left is greater', left = right, 'Both equal', 'Null value') AS result
FROM LEFT_RIGHT;
```

```response title=Response
┌─left─┬─right─┬─result──────────┐
│ ᴺᵁᴸᴸ │     4 │ Null value      │
│    1 │     3 │ left is smaller │
│    2 │     2 │ Both equal      │
│    3 │     1 │ left is greater │
│    4 │  ᴺᵁᴸᴸ │ Null value      │
└──────┴───────┴─────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Conditional"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_NOTIN_F3B45B74: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns NULL when x is NULL. Otherwise compares x with the non-NULL elements of the set."#,
    syntax: r#"is_not_in(x, set)"#,
    arguments: r#"- `x` — The value to check. - `set` — The set of values."#,
    parameters: r#""#,
    returned_value: r#"Returns 1 if the set contains no matching value, 0 if it contains a match, and NULL if x is NULL."#,
    examples: r#"**Basic usage**

```sql title=Query
SELECT is_not_in(4, (1, 2, 3))
```

```response title=Response
1
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Comparison"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_NULLIF_F7C5CBDD: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns `NULL` if both arguments are equal.
"#,
    syntax: r#"nullIf(x, y)"#,
    arguments: r#"- `x` — The first value. [`Any`](/reference/data-types)
- `y` — The second value. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns `NULL` if both arguments are equal, otherwise returns the first argument. [`NULL`](/reference/syntax#null) or [`Nullable(x)`](/reference/data-types/nullable)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT nullIf(1, 1), nullIf(1, 2);
```

```response title=Response
┌─nullIf(1, 1)─┬─nullIf(1, 2)─┐
│         ᴺᵁᴸᴸ │            1 │
└──────────────┴──────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Null"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TONULLABLE_ECC08ED0: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts the provided argument type to `Nullable`.
"#,
    syntax: r#"to_nullable(x)"#,
    arguments: r#"- `x` — A value of any non-compound type. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns the input value but of `Nullable` type. [`Nullable(Any)`](/reference/data-types/nullable)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT toTypeName(10), toTypeName(to_nullable(10));
```

```response title=Response
┌─toTypeName(10)─┬─toTypeName(to_nullable(10))─┐
│ UInt8          │ Nullable(UInt8)            │
└────────────────┴────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Null"#,
    deterministic: Some(true),
    higher_order: Some(false),
};
