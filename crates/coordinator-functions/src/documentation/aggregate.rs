/*! Embedded documentation for general aggregate functions. */

use super::FunctionDocumentation;

pub static DOC_ANY_100B8CAD: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Selects the first encountered value of a column.

:::warning
As a query can be executed in arbitrary order, the result of this function is non-deterministic. If you need an arbitrary but deterministic result, use functions min or max.
:::

By default, the function never returns NULL, i.e. ignores NULL values in the input column.
However, if the function is used with the `RESPECT NULLS` modifier, it returns the first value reads no matter if NULL or not.

**Implementation details**

In some cases, you can rely on the order of execution.
This applies to cases when `SELECT` comes from a subquery that uses `ORDER BY`.

When a `SELECT` query has the `GROUP BY` clause or at least one aggregate function, the query engine requires that all expressions in the `SELECT`, `HAVING`, and `ORDER BY` clauses be calculated from keys or from aggregate functions.
In other words, each column selected from the table must be used either in keys or inside aggregate functions.
To get behavior like in MySQL, you can put the other columns in the `any` aggregate function.

:::note
The return type of the function is the same as the input, except for LowCardinality which is discarded.
This means that given no rows as input it will return the default value of that type (0 for integers, or Null for a Nullable() column).
You might use the -OrNull combinator to modify this behaviour.
:::
"#,
    syntax: r#"any(column)[ RESPECT NULLS]"#,
    arguments: r#"- `column` — The column name. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns the first value encountered.
     [`Any`](/reference/data-types)"#,
    examples: r#"**Usage example**

```sql title=Query
CREATE TABLE tab (city Nullable(String)) ENGINE=MemoryStore;
INSERT INTO tab (city) VALUES (NULL), ('Amsterdam'), ('New York'), ('Tokyo'), ('Valencia'), (NULL);
SELECT any(city), anyRespectNulls(city) FROM tab;
```

```response title=Response
┌─any(city)─┬─anyRespectNulls(city)─┐
│ Amsterdam │ ᴺᵁᴸᴸ                  │
└───────────┴───────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_ANYHEAVY_0E658401: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Selects a frequently occurring value using the [heavy hitters](https://doi.org/10.1145/762471.762473) algorithm.
If there is a value that occurs more than in half the cases in each of the query's execution threads, this value is returned.
Normally, the result is nondeterministic.
"#,
    syntax: r#"anyHeavy(column)"#,
    arguments: r#"- `column` — The column name. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a frequently occurring value. The result is nondeterministic. [`Any`](/reference/data-types)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT anyHeavy(AirlineID) AS res
FROM ontime;
```

```response title=Response
┌───res─┐
│ 19690 │
└───────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_ANYLAST_CDBBE273: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Selects the last encountered value of a column.

:::warning
As a query can be executed in arbitrary order, the result of this function is non-deterministic.
If you need an arbitrary but deterministic result, use functions [min](/reference/functions/aggregate-functions/min) or [max](/reference/functions/aggregate-functions/max).
:::

By default, the function never returns NULL, i.e. ignores NULL values in the input column.
However, if the function is used with the `RESPECT NULLS` modifier, it returns the last value reads no matter if NULL or not.
"#,
    syntax: r#"anyLast(column) [RESPECT NULLS]"#,
    arguments: r#"- `column` — The column name. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns the last value encountered. [`Any`](/reference/data-types)"#,
    examples: r#"**Usage example**

```sql title=Query
CREATE TABLE tab(city Nullable(String)) ENGINE=MemoryStore;
INSERT INTO tab (city) VALUES ('Amsterdam'), (NULL), ('New York'), ('Tokyo'), ('Valencia'), (NULL);
SELECT anyLast(city), anyLastRespectNulls(city) FROM tab;
```

```response title=Response
┌─anyLast(city)─┬─anyLastRespectNulls(city)─┐
│ Valencia      │ ᴺᵁᴸᴸ                      │
└───────────────┴───────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_ARGMAX_74BC1B36: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Calculates the `arg` value for a maximum `val` value. If there are multiple rows with equal `val` being the maximum, which of the associated `arg` is returned is not deterministic.
Both parts the `arg` and the `max` behave as [aggregate functions](/reference/functions/aggregate-functions), they both [skip `Null`](/reference/functions/aggregate-functions#null-processing) during processing and return not `Null` values if not `Null` values are available.

**See also**

- [Tuple](/reference/data-types/tuple)
"#,
    syntax: r#"argMax(arg, val)"#,
    arguments: r#"- `arg` — Argument for which to find the maximum value. [`const String`](/reference/data-types/string)
- `val` — The maximum value. [`(U)Int8/16/32/64`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime) or [`Tuple`](/reference/data-types/tuple)"#,
    parameters: r#""#,
    returned_value: r#"Returns the `arg` value that corresponds to maximum `val` value. Type matches `arg` type."#,
    examples: r#"**Basic usage**

```sql title=Query
SELECT argMax(user, salary) FROM salary;
```

```response title=Response
┌─argMax(user, salary)─┐
│ director             │
└──────────────────────┘
```

**Extended example with NULL handling**

```sql title=Query
CREATE TABLE test
(
    a Nullable(String),
    b Nullable(Int64)
)
ENGINE = MemoryStore AS
SELECT *
FROM VALUES(('a', 1), ('b', 2), ('c', 2), (NULL, 3), (NULL, NULL), ('d', NULL));

SELECT argMax(a, b), max(b) FROM test;
```

```response title=Response
┌─argMax(a, b)─┬─max(b)─┐
│ b            │      3 │
└──────────────┴────────┘
```

**Using Tuple in arguments**

```sql title=Query
SELECT argMax(a, (b,a)) FROM test;
```

```response title=Response
┌─argMax(a, tuple(b, a))─┐
│ c                      │
└────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_ARGMIN_4494E147: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Calculates the `arg` value for a minimum `val` value. If there are multiple rows with equal `val` being the maximum, which of the associated `arg` is returned is not deterministic.
Both parts the `arg` and the `min` behave as [aggregate functions](/reference/functions/aggregate-functions), they both [skip `Null`](/reference/functions/aggregate-functions#null-processing) during processing and return not `Null` values if not `Null` values are available.

**See also**

- [Tuple](/reference/data-types/tuple)
"#,
    syntax: r#"argMin(arg, val)"#,
    arguments: r#"- `arg` — Argument for which to find the maximum value. [`const String`](/reference/data-types/string)
- `val` — The minimum value. [`(U)Int8/16/32/64`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime) or [`Tuple`](/reference/data-types/tuple)"#,
    parameters: r#""#,
    returned_value: r#"Returns the `arg` value that corresponds to minimum `val` value. Type matches `arg` type."#,
    examples: r#"**Basic usage**

```sql title=Query
SELECT argMin(user, salary) FROM salary;
```

```response title=Response
┌─argMin(user, salary)─┐
│ worker               │
└──────────────────────┘
```

**Extended example with NULL handling**

```sql title=Query
CREATE TABLE test
(
    a Nullable(String),
    b Nullable(Int64)
)
ENGINE = MemoryStore AS
SELECT *
FROM VALUES((NULL, 0), ('a', 1), ('b', 2), ('c', 2), (NULL, NULL), ('d', NULL));

SELECT argMin(a, b), min(b) FROM test;
```

```response title=Response
┌─argMin(a, b)─┬─min(b)─┐
│ a            │      0 │
└──────────────┴────────┘
```

**Using Tuple in arguments**

```sql title=Query
SELECT argMin(a, (b, a)), min(tuple(b, a)) FROM test;
```

```response title=Response
┌─argMin(a, tuple(b, a))─┬─min(tuple(b, a))─┐
│ d                      │ (NULL,NULL)      │
└────────────────────────┴──────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_AVG_E322D423: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Calculates the arithmetic mean.
"#,
    syntax: r#"avg(x)"#,
    arguments: r#"- `x` — Input values. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns the arithmetic mean, otherwise returns `NaN` if the input parameter `x` is empty. [`Float64`](/reference/data-types/float)"#,
    examples: r#"**Basic usage**

```sql title=Query
SELECT avg(x) FROM VALUES('x Int8', 0, 1, 2, 3, 4, 5);
```

```response title=Response
┌─avg(x)─┐
│    2.5 │
└────────┘
```

**Empty table returns NaN**

```sql title=Query
CREATE TABLE test (t UInt8) ENGINE = MemoryStore;

SELECT avg(t) FROM test;
```

```response title=Response
┌─avg(x)─┐
│    nan │
└────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_AVGWEIGHTED_0D48ECD6: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Calculates the [weighted arithmetic mean](https://en.wikipedia.org/wiki/Weighted_arithmetic_mean).
"#,
    syntax: r#"avgWeighted(x, weight)"#,
    arguments: r#"- `x` — Values. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)
- `weight` — Weights of the values. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)"#,
    parameters: r#""#,
    returned_value: r#"Returns `NaN` if all the weights are equal to 0 or the supplied weights parameter is empty, or the weighted mean otherwise. [`Float64`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT avgWeighted(x, w)
FROM VALUES('x Int8, w Int8', (4, 1), (1, 0), (10, 2))
```

```response title=Response
┌─avgWeighted(x, w)─┐
│                 8 │
└───────────────────┘
```

**Mixed integer and float weights**

```sql title=Query
SELECT avgWeighted(x, w)
FROM VALUES('x Int8, w Float64', (4, 1), (1, 0), (10, 2))
```

```response title=Response
┌─avgWeighted(x, w)─┐
│                 8 │
└───────────────────┘
```

**All weights are zero returns NaN**

```sql title=Query
SELECT avgWeighted(x, w)
FROM VALUES('x Int8, w Int8', (0, 0), (1, 0), (10, 0))
```

```response title=Response
┌─avgWeighted(x, w)─┐
│               nan │
└───────────────────┘
```

**Empty table returns NaN**

```sql title=Query
CREATE TABLE test (t UInt8) ENGINE = MemoryStore;
SELECT avgWeighted(t, t) FROM test
```

```response title=Response
┌─avgWeighted(t, t)─┐
│               nan │
└───────────────────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_COUNT_E2942A04: FunctionDocumentation = FunctionDocumentation {
    description: r#"Counts rows with `count()` or `count(*)`. With `count(expr)`, rows whose Nullable argument is NULL are skipped. `COUNT(DISTINCT expr)` counts distinct argument values. The result is UInt64, including zero for an empty input."#,
    syntax: r#"count([expr])"#,
    arguments: r#"- `expr` — Optional. An expression. The function counts how many times this expression returned not null. [`Expression`](/reference/data-types/special-data-types/expression)"#,
    parameters: r#""#,
    returned_value: r#"Returns the a row count if the function is called without parameters, otherwise returns a count of how many times the passed expression returned not null. [`UInt64`](/reference/data-types/int-uint)"#,
    examples: r#"```sql
SELECT count(), count(number), count(DISTINCT number % 3) FROM numbers(5);
```

```text
5	5	3
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_GROUP_CONCAT_577D9632: FunctionDocumentation = FunctionDocumentation {
    description: r#""#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#""#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_GROUPARRAY_71EA3B11: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Creates an array of argument values.
Values can be added to the array in any (indeterminate) order.

The second version (with the `max_size` parameter) limits the size of the resulting array to `max_size` elements. For example, `groupArray(1)(x)` is equivalent to `[any(x)]`.

In some cases, you can still rely on the order of execution. This applies to cases when `SELECT` comes from a subquery that uses `ORDER BY` if the subquery result is small enough.

The `groupArray` function will remove `NULL` values from the result.
"#,
    syntax: r#"groupArray(x)
groupArray(max_size)(x)"#,
    arguments: r#"- `x` — Argument values to collect into an array. [`Any`](/reference/data-types)"#,
    parameters: r#"- `max_size` — Optional. Limits the size of the resulting array to `max_size` elements. [`UInt64`](/reference/data-types/int-uint)"#,
    returned_value: r#"Returns an array of argument values. [`Array`](/reference/data-types/array)"#,
    examples: r#"**Basic usage**

```sql title=Query
SELECT id, groupArray(10)(name) FROM default.ck GROUP BY id;
```

```response title=Response
┌─id─┬─groupArray(10)(name)─┐
│  1 │ ['zhangsan','lisi']  │
│  2 │ ['wangwu']           │
└────┴──────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_GROUPARRAYINSERTAT_2A012CBA: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Inserts a value into the array at the specified position.

If in one query several values are inserted into the same position, the function behaves in the following ways:
- If a query is executed in a single thread, the first one of the inserted values is used.
- If a query is executed in multiple threads, the resulting value is an undetermined one of the inserted values.
"#,
    syntax: r#"groupArrayInsertAt(default_x, size)([x, pos])"#,
    arguments: r#"- `x` — Value to be inserted. [`Any`](/reference/data-types)
- `pos` — Position at which the specified element `x` is to be inserted. Index numbering in the array starts from zero. [`UInt32`](/reference/data-types/int-uint)"#,
    parameters: r#"- `default_x` — Optional. Default value for substituting in empty positions. [`Any`](/reference/data-types)
- `size` — Optional. Length of the resulting array. When using this parameter, the default value `default_x` must be specified. [`UInt32`](/reference/data-types/int-uint)"#,
    returned_value: r#"Returns an array with inserted values. [`Array`](/reference/data-types/array)"#,
    examples: r#"**Basic usage without parameters**

```sql title=Query
SELECT groupArrayInsertAt(to_string(number), number * 2) FROM numbers(5);
```

```response title=Response
┌─groupArrayInsertAt(to_string(number), multiply(number, 2))─┐
│ ['0','','1','','2','','3','','4']                         │
└───────────────────────────────────────────────────────────┘
```

**Usage with default value parameter**

```sql title=Query
SELECT groupArrayInsertAt('-')(to_string(number), number * 2) FROM numbers(5);
```

```response title=Response
┌─groupArrayInsertAt('-')(to_string(number), multiply(number, 2))─┐
│ ['0','-','1','-','2','-','3','-','4']                          │
└────────────────────────────────────────────────────────────────┘
```

**Usage with default value and size parameters**

```sql title=Query
SELECT groupArrayInsertAt('-', 5)(to_string(number), number * 2) FROM numbers(5);
```

```response title=Response
┌─groupArrayInsertAt('-', 5)(to_string(number), multiply(number, 2))─┐
│ ['0','-','1','-','2']                                             │
└───────────────────────────────────────────────────────────────────┘
```

**Multi-threaded insertion into same position**

```sql title=Query
SELECT groupArrayInsertAt(number, 0) FROM numbers_mt(10) SETTINGS max_block_size = 1;
```

```response title=Response
┌─groupArrayInsertAt(number, 0)─┐
│ [7]                           │
└───────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_GROUPARRAYINTERSECT_664CD754: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Return an intersection of given arrays (Return all items of arrays, that are in all given arrays).
"#,
    syntax: r#"groupArrayIntersect(x)"#,
    arguments: r#"- `x` — Argument (column name or expression). [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns an array that contains elements that are in all arrays. [`Array`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
-- Create table with MemoryStore engine
CREATE TABLE numbers (
    a Array(Int32)
) ENGINE = MemoryStore;

-- Insert sample data
INSERT INTO numbers VALUES
    ([1,2,4]),
    ([1,5,2,8,-1,0]),
    ([1,5,7,5,8,2]);

SELECT groupArrayIntersect(a) AS intersection FROM numbers;
```

```response title=Response
┌─intersection──────┐
│ [1, 2]            │
└───────────────────┘
```
"#,
    introduced_in: r#"24.2.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_GROUPARRAYLAST_0712586C: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Creates an array of the last argument values.
For example, `groupArrayLast(1)(x)` is equivalent to `[anyLast(x)]`.
In some cases, you can still rely on the order of execution.
This applies to cases when SELECT comes from a subquery that uses ORDER BY if the subquery result is small enough.
"#,
    syntax: r#"groupArrayLast(max_size)(x)"#,
    arguments: r#"- `max_size` — Maximum size of the resulting array. [`UInt64`](/reference/data-types/int-uint)
- `x` — Argument (column name or expression). [`Any`](/reference/data-types)"#,
    parameters: r#"- `max_size` — Maximum size of the resulting array. [`UInt64`](/reference/data-types/int-uint)"#,
    returned_value: r#"Returns an array of the last argument values. [`Array(T)`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT groupArrayLast(2)(number+1) numbers FROM numbers(10);
```

```response title=Response
┌─numbers─┐
│ [9,10]  │
└─────────┘
```

**Comparison with groupArray**

```sql title=Query
-- Compare with groupArray (first values)
SELECT groupArray(2)(number+1) numbers FROM numbers(10);
```

```response title=Response
┌─numbers─┐
│ [1,2]   │
└─────────┘
```
"#,
    introduced_in: r#"23.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_GROUPARRAYSAMPLE_B4359DA6: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Creates an array of sample argument values.
The size of the resulting array is limited to `max_size` elements.
Argument values are selected and added to the array randomly.
"#,
    syntax: r#"groupArraySample(max_size[, seed])(x)"#,
    arguments: r#"- `array_column` — Column containing arrays to be aggregated. [`Array`](/reference/data-types/array)"#,
    parameters: r#"- `max_size` — Maximum size of the resulting array. [`UInt64`](/reference/data-types/int-uint)
- `seed` — Optional. Seed for the random number generator. Default value: 123456. [`UInt64`](/reference/data-types/int-uint)
- `x` — Argument (column name or expression). [`Any`](/reference/data-types)"#,
    returned_value: r#"Array of randomly selected x arguments. [`Array(T)`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
CREATE TABLE default.colors (
    id Int32,
    color String
) ENGINE = MemoryStore;

INSERT INTO default.colors VALUES
(1, 'red'),
(2, 'blue'),
(3, 'green'),
(4, 'white'),
(5, 'orange');

SELECT groupArraySample(3)(color) as newcolors FROM default.colors;
```

```response title=Response
┌─newcolors──────────────────┐
│ ['white','blue','green']   │
└────────────────────────────┘
```

**Example using a seed**

```sql title=Query
-- Query with column name and different seed
SELECT groupArraySample(3, 987654321)(color) as newcolors FROM default.colors;
```

```response title=Response
┌─newcolors──────────────────┐
│ ['red','orange','green']   │
└────────────────────────────┘
```

**Using an expression as an argument**

```sql title=Query
-- Query with expression as argument
SELECT groupArraySample(3)(concat('light-', color)) as newcolors FROM default.colors;
```

```response title=Response
┌─newcolors───────────────────────────────────┐
│ ['light-blue','light-orange','light-green'] │
└─────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"20.3.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_GROUPARRAYSORTED_8A38E1FC: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns an array with the first N items in ascending order.
"#,
    syntax: r#"groupArraySorted(N)(column)"#,
    arguments: r#"- `column` — Column for which to group into an array. [`Any`](/reference/data-types)"#,
    parameters: r#"- `N` — The number of elements to return. [`UInt64`](/reference/data-types/int-uint)"#,
    returned_value: r#"Returns an array with the first N items in ascending order. [`Array`](/reference/data-types/array)"#,
    examples: r#"**Getting first 10 numbers**

```sql title=Query
SELECT groupArraySorted(10)(number) FROM numbers(100);
```

```response title=Response
┌─groupArraySorted(10)(number)─┐
│ [0,1,2,3,4,5,6,7,8,9]        │
└──────────────────────────────┘
```

**String sorting example**

```sql title=Query
SELECT groupArraySorted(5)(str) FROM (SELECT to_string(number) AS str FROM numbers(5));
```

```response title=Response
┌─groupArraySorted(5)(str)─┐
│ ['0','1','2','3','4']    │
└──────────────────────────┘
```
"#,
    introduced_in: r#"24.2.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_GROUPCONCAT_79440DB4: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Calculates a concatenated string from a group of strings, optionally separated by a delimiter, and optionally limited by a maximum number of elements.

:::note
If delimiter is specified without limit, it must be the first parameter. If both delimiter and limit are specified, delimiter must precede limit.

Also, if different delimiters are specified as parameters and arguments, the delimiter from arguments will be used only.
:::
"#,
    syntax: r#"groupConcat[(delimiter [, limit])](expression)"#,
    arguments: r#"- `expression` — The expression or column name that outputs strings to be concatenated. [`String`](/reference/data-types/string)
- `delimiter` — A string that will be used to separate concatenated values. This parameter is optional and defaults to an empty string or delimiter from parameters if not specified. [`String`](/reference/data-types/string)"#,
    parameters: r#"- `delimiter` — A string that will be used to separate concatenated values. This parameter is optional and defaults to an empty string if not specified. [`String`](/reference/data-types/string)
- `limit` — A positive integer specifying the maximum number of elements to concatenate. If more elements are present, excess elements are ignored. This parameter is optional. [`UInt*`](/reference/data-types/int-uint)"#,
    returned_value: r#"Returns a string consisting of the concatenated values of the column or expression. If the group has no elements or only null elements, and the function does not specify a handling for only null values, the result is a nullable string with a null value. [`String`](/reference/data-types/string)"#,
    examples: r#"**Basic usage without a delimiter**

```sql title=Query
SELECT groupConcat(Name) FROM Employees;
```

```response title=Response
JohnJaneBob
```

**Using comma as a delimiter (parameter syntax)**

```sql title=Query
SELECT groupConcat(', ')(Name) FROM Employees;
```

```response title=Response
John, Jane, Bob
```

**Using comma as a delimiter (argument syntax)**

```sql title=Query
SELECT groupConcat(Name, ', ') FROM Employees;
```

```response title=Response
John, Jane, Bob
```

**Limiting the number of concatenated elements**

```sql title=Query
SELECT groupConcat(', ', 2)(Name) FROM Employees;
```

```response title=Response
John, Jane
```
"#,
    introduced_in: r#"24.8.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_GROUPUNIQARRAY_C1B44D75: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Creates an array from different argument values.
The memory consumption of this function is the same as for the [`uniqExact`](/reference/functions/aggregate-functions/uniqExact) function.
"#,
    syntax: r#"groupUniqArray(x)
groupUniqArray(max_size)(x)"#,
    arguments: r#"- `x` — Expression. [`Any`](/reference/data-types)"#,
    parameters: r#"- `max_size` — Limits the size of the resulting array to `max_size` elements. `groupUniqArray(1)(x)` is equivalent to `[any(x)]`. [`UInt64`](/reference/data-types/int-uint)"#,
    returned_value: r#"Returns an array of unique values. [`Array`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
CREATE TABLE t (x UInt8) ENGINE = MemoryStore;
INSERT INTO t VALUES (1), (2), (1), (3), (2), (4);

SELECT groupUniqArray(x) FROM t;
```

```response title=Response
┌─groupUniqArray(x)─┐
│ [1,2,3,4]         │
└───────────────────┘
```

**With max_size parameter**

```sql title=Query
SELECT groupUniqArray(2)(x) FROM t;
```

```response title=Response
┌─groupUniqArray(2)(x)─┐
│ [1,2]                │
└──────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_MAX_2FFE4E77: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Aggregate function that calculates the maximum across a group of values.
"#,
    syntax: r#"max(column)"#,
    arguments: r#"- `column` — Column name or expression. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"The maximum value across the group with type equal to that of the input. [`Any`](/reference/data-types)"#,
    examples: r#"**Simple max example**

```sql title=Query
CREATE TABLE employees (name String, salary UInt32) ENGINE = MemoryStore;
INSERT INTO employees VALUES ('Alice', 3000), ('Bob', 4000), ('Charlie', 3500);

SELECT max(salary) FROM employees;
```

```response title=Response
┌─max(salary)─┐
│        4000 │
└─────────────┘
```

**Max with GROUP BY**

```sql title=Query
CREATE TABLE sales (department String, revenue UInt32) ENGINE = MemoryStore;
INSERT INTO sales VALUES ('Engineering', 100000), ('Engineering', 120000), ('Marketing', 80000), ('Marketing', 90000);

SELECT department, max(revenue) FROM sales GROUP BY department ORDER BY department;
```

```response title=Response
┌─department──┬─max(revenue)─┐
│ Engineering │       120000 │
│ Marketing   │        90000 │
└─────────────┴──────────────┘
```

**Note about non-aggregate maximum**

```sql title=Query
-- If you need non-aggregate function to choose a maximum of two values, see greatest():
SELECT greatest(a, b) FROM table;
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_MIN_D8BD79CC: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Aggregate function that calculates the minimum across a group of values.
"#,
    syntax: r#"min(column)"#,
    arguments: r#"- `column` — Column name or expression. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns the minimum value across the group with type equal to that of the input. [`Any`](/reference/data-types)"#,
    examples: r#"**Simple min example**

```sql title=Query
CREATE TABLE employees (name String, salary UInt32) ENGINE = MemoryStore;
INSERT INTO employees VALUES ('Alice', 3000), ('Bob', 4000), ('Charlie', 3500);

SELECT min(salary) FROM employees;
```

```response title=Response
┌─min(salary)─┐
│        3000 │
└─────────────┘
```

**Min with GROUP BY**

```sql title=Query
CREATE TABLE sales (department String, revenue UInt32) ENGINE = MemoryStore;
INSERT INTO sales VALUES ('Engineering', 100000), ('Engineering', 120000), ('Marketing', 80000), ('Marketing', 90000);

SELECT department, min(revenue) FROM sales GROUP BY department ORDER BY department;
```

```response title=Response
┌─department──┬─min(revenue)─┐
│ Engineering │       100000 │
│ Marketing   │        80000 │
└─────────────┴──────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_STRING_AGG_976247A4: FunctionDocumentation = FunctionDocumentation {
    description: r#""#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#""#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_SUM_1D623B89: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Calculates the sum of numeric values.
"#,
    syntax: r#"sum(num)"#,
    arguments: r#"- `num` — Column of numeric values. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns the sum of the values. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    examples: r#"**Computing sum of employee salaries**

```sql title=Query
CREATE TABLE employees
(
    id UInt32,
    name String,
    salary UInt32
)
ENGINE = MemoryStore;

INSERT INTO employees VALUES
    (87432, 'John Smith', 45680),
    (59018, 'Jane Smith', 72350),
    (20376, 'Ivan Ivanovich', 58900),
    (71245, 'Anastasia Ivanovna', 89210);

SELECT sum(salary) FROM employees;
```

```response title=Response
┌─sum(salary)─┐
│      266140 │
└─────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_SUMCOUNT_DB9DDC28: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns a tuple containing the sum and the number of non-NULL input values. The sum uses the same result type and accumulation rules as `sum`; the count is UInt64."#,
    syntax: r#"sumCount(x)"#,
    arguments: r#"- `x` — Input value. [`(U)Int*`](/reference/data-types/int-uint) or [`Float`](/reference/data-types/float) or [`Decimal`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns a tuple `(sum, count)`, where `sum` is the sum of numbers and `count` is the number of rows with not-NULL values. [`Tuple`](/reference/data-types/tuple)"#,
    examples: r#"```sql
SELECT sumCount(number) FROM numbers(20);
```

```text
(190,20)
```
"#,
    introduced_in: r#"21.6.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_SUMMAPWITHOVERFLOW_9BF416C4: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Totals a `value` array according to the keys specified in the `key` array. Returns a tuple of two arrays: keys in sorted order, and values summed for the corresponding keys.
It differs from the [`sumMap`](/reference/functions/aggregate-functions/sumMap) function in that it does summation with overflow - i.e. returns the same data type for the summation as the argument data type.

:::note
- Passing a tuple of key and value arrays is identical to passing an array of keys and an array of values.
- The number of elements in `key` and `value` must be the same for each row that is totaled.
:::
"#,
    syntax: r#"sumMapWithOverflow(key, value)
sumMapWithOverflow(Tuple(key, value))"#,
    arguments: r#"- `key` — Array of keys. [`Array`](/reference/data-types/array)
- `value` — Array of values. [`Array`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"Returns a tuple of two arrays: keys in sorted order, and values summed for the corresponding keys. [`Tuple(Array, Array)`](/reference/data-types/tuple)"#,
    examples: r#"**Array syntax demonstrating overflow behavior**

```sql title=Query
CREATE TABLE sum_map(
    date Date,
    timeslot DateTime,
    statusMap Nested(
        status UInt8,
        requests UInt8
    ),
    statusMapTuple Tuple(Array(Int8), Array(Int8))
) ENGINE = MemoryStore;

INSERT INTO sum_map VALUES
    ('2000-01-01', '2000-01-01 00:00:00', [1, 2, 3], [10, 10, 10], ([1, 2, 3], [10, 10, 10])),
    ('2000-01-01', '2000-01-01 00:00:00', [3, 4, 5], [10, 10, 10], ([3, 4, 5], [10, 10, 10])),
    ('2000-01-01', '2000-01-01 00:01:00', [4, 5, 6], [10, 10, 10], ([4, 5, 6], [10, 10, 10])),
    ('2000-01-01', '2000-01-01 00:01:00', [6, 7, 8], [10, 10, 10], ([6, 7, 8], [10, 10, 10]));

SELECT
    timeslot,
    toTypeName(sumMap(statusMap.status, statusMap.requests)),
    toTypeName(sumMapWithOverflow(statusMap.status, statusMap.requests))
FROM sum_map
GROUP BY timeslot;
```

```response title=Response
┌────────────timeslot─┬─toTypeName(sumMap⋯usMap.requests))─┬─toTypeName(sumMa⋯usMap.requests))─┐
│ 2000-01-01 00:01:00 │ Tuple(Array(UInt8), Array(UInt64)) │ Tuple(Array(UInt8), Array(UInt8)) │
│ 2000-01-01 00:00:00 │ Tuple(Array(UInt8), Array(UInt64)) │ Tuple(Array(UInt8), Array(UInt8)) │
└─────────────────────┴────────────────────────────────────┴───────────────────────────────────┘
```

**Tuple syntax with same result**

```sql title=Query
SELECT
    timeslot,
    toTypeName(sumMap(statusMapTuple)),
    toTypeName(sumMapWithOverflow(statusMapTuple))
FROM sum_map
GROUP BY timeslot;
```

```response title=Response
┌────────────timeslot─┬─toTypeName(sumMap(statusMapTuple))─┬─toTypeName(sumM⋯tatusMapTuple))─┐
│ 2000-01-01 00:01:00 │ Tuple(Array(Int8), Array(Int64))   │ Tuple(Array(Int8), Array(Int8)) │
│ 2000-01-01 00:00:00 │ Tuple(Array(Int8), Array(Int64))   │ Tuple(Array(Int8), Array(Int8)) │
└─────────────────────┴────────────────────────────────────┴─────────────────────────────────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_SUMWITHOVERFLOW_AC55F1ED: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Computes a sum of numeric values, using the same data type for the result as for the input parameters.
If the sum exceeds the maximum value for this data type, it is calculated with overflow.
"#,
    syntax: r#"sumWithOverflow(num)"#,
    arguments: r#"- `num` — Column of numeric values. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"The sum of the values. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    examples: r#"**Demonstrating overflow behavior with UInt16**

```sql title=Query
CREATE TABLE employees
(
    id UInt32,
    name String,
    monthly_salary UInt16 -- selected so that the sum of values produces an overflow
)
ENGINE = MemoryStore;

INSERT INTO employees VALUES
    (1, 'John', 20000),
    (2, 'Jane', 18000),
    (3, 'Bob', 12000),
    (4, 'Alice', 10000),
    (5, 'Charlie', 8000);

-- Query for the total amount of the employee salaries using the sum and sumWithOverflow functions and show their types using the toTypeName function
-- For the sum function the resulting type is UInt64, big enough to contain the sum, whilst for sumWithOverflow the resulting type remains as UInt16.

SELECT
    sum(monthly_salary) AS no_overflow,
    sumWithOverflow(monthly_salary) AS overflow,
    toTypeName(no_overflow),
    toTypeName(overflow)
FROM employees;
```

```response title=Response
┌─no_overflow─┬─overflow─┬─toTypeName(no_overflow)─┬─toTypeName(overflow)─┐
│       68000 │     2464 │ UInt64                  │ UInt16               │
└─────────────┴──────────┴─────────────────────────┴──────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_TOPK_5F19ED25: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns an array of the approximately most frequent values in the specified column. The resulting array is sorted in descending order of approximate frequency of values (not by the values themselves).

Implements the [Filtered Space-Saving](https://doi.org/10.1016/j.ins.2010.08.024) algorithm for analyzing TopK, based on the reduce-and-combine algorithm from [Parallel Space Saving](https://doi.org/10.1016/j.ins.2015.09.003).

This function does not provide a guaranteed result. In certain situations, errors might occur and it might return frequent values that aren't the most frequent values.

**See Also**

- [topKWeighted](/reference/functions/aggregate-functions/topKWeighted)
- [approx_top_k](/reference/functions/aggregate-functions/approxtopk)
- [approx_top_sum](/reference/functions/aggregate-functions/approxtopsum)
"#,
    syntax: r#"topK(N)(column)
topK(N, load_factor)(column)
topK(N, load_factor, 'counts')(column)"#,
    arguments: r#"- `column` — The name of the column for which to find the most frequent values. [`String`](/reference/data-types/string)"#,
    parameters: r#"- `N` — The number of elements to return. Default value: 10. Maximum value of `N = 65536`. [`UInt64`](/reference/data-types/int-uint)
- `load_factor` — Optional. Defines, how many cells reserved for values. If `uniq(column) > N * load_factor`, result of topK function will be approximate. Default value: 3. [`UInt64`](/reference/data-types/int-uint)
- `counts` — Optional. Defines whether the result should contain an approximate count and error value. [`Bool`](/reference/data-types/boolean)"#,
    returned_value: r#"Returns an array of the approximately most frequent values, sorted in descending order of approximate frequency. [`Array`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT topK(3)(AirlineID) AS res
FROM ontime;
```

```response title=Response
┌─res─────────────────┐
│ [19393,19790,19805] │
└─────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_TOPKWEIGHTED_4BCFAE2F: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns an array of the approximately most frequent values in the specified column.
The resulting array is sorted in descending order of approximate frequency of values (not by the values themselves).
Additionally, the weight of the value is taken into account.

**See Also**

- [topK](/reference/functions/aggregate-functions/topK)
- [approx_top_k](/reference/functions/aggregate-functions/approxtopk)
- [approx_top_sum](/reference/functions/aggregate-functions/approxtopsum)
"#,
    syntax: r#"topKWeighted(N)(column, weight)
topKWeighted(N, load_factor)(column, weight)
topKWeighted(N, load_factor, 'counts')(column, weight)"#,
    arguments: r#"- `column` — The name of the column for which to find the most frequent values. - `weight` — The weight. Every value is accounted `weight` times for frequency calculation. [`UInt64`](/reference/data-types/int-uint)"#,
    parameters: r#"- `N` — The number of elements to return. Default value: 10. [`UInt64`](/reference/data-types/int-uint)
- `load_factor` — Optional. Defines, how many cells reserved for values. If `uniq(column) > N * load_factor`, result of topK function will be approximate. Default value: 3. [`UInt64`](/reference/data-types/int-uint)
- `counts` — Optional. Defines whether the result should contain an approximate count and error value. [`Bool`](/reference/data-types/boolean)"#,
    returned_value: r#"Returns an array of the values with maximum approximate sum of weights. [`Array`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT topKWeighted(2)(k, w) FROM
VALUES('k Char, w UInt64', ('y', 1), ('y', 1), ('x', 5), ('y', 1), ('z', 10));
```

```response title=Response
┌─topKWeighted(2)(k, w)──┐
│ ['z','x']              │
└────────────────────────┘
```

**With counts parameter**

```sql title=Query
SELECT topKWeighted(2, 10, 'counts')(k, w)
FROM VALUES('k Char, w UInt64', ('y', 1), ('y', 1), ('x', 5), ('y', 1), ('z', 10));
```

```response title=Response
┌─topKWeighted(2, 10, 'counts')(k, w)─┐
│ [('z',10,0),('x',5,0)]              │
└─────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_UNIQ_CEB6B355: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Calculates the approximate number of different values of the argument.

The function uses an adaptive sampling algorithm. For the calculation state, the function uses a sample of element hash values up to 65536. This algorithm is very accurate and very efficient on the CPU. When the query contains several of these functions, using uniq is almost as fast as using other aggregate functions.

<details>
<summary>Implementation details</summary>

This function calculates a hash for all parameters in the aggregate, then uses it in calculations.
It uses an adaptive sampling algorithm.
For the calculation state, the function uses a sample of element hash values up to 65536.
This algorithm is very accurate and very efficient on the CPU.
When the query contains several of these functions, using `uniq` is almost as fast as using other aggregate functions.

</details>

:::tip
We recommend using this function over other variants in almost all scenarios.
:::
"#,
    syntax: r#"uniq(x[, ...])"#,
    arguments: r#"- `x` — The function takes a variable number of parameters. [`Tuple(T)`](/reference/data-types/tuple) or [`Array(T)`](/reference/data-types/array) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime) or [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns a UInt64-type number representing the approximate number of different values. [`UInt64`](/reference/data-types/int-uint)"#,
    examples: r#"**Example usage**

```sql title=Query
CREATE TABLE example_table (
    id UInt32,
    category String,
    value Float64
) ENGINE = MemoryStore;

INSERT INTO example_table VALUES
(1, 'A', 10.5),
(2, 'B', 20.3),
(3, 'A', 15.7),
(4, 'C', 8.9),
(5, 'B', 12.1),
(6, 'A', 18.4);

SELECT uniq(category) as unique_categories
FROM example_table;
```

```response title=Response
┌─unique_categories─┐
│                 3 │
└───────────────────┘
```

**Multiple arguments**

```sql title=Query
SELECT uniq(category, value) as unique_combinations
FROM example_table;
```

```response title=Response
┌─unique_combinations─┐
│                   6 │
└─────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_UNIQCOMBINED_E0E775FB: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Calculates the approximate number of different argument values.
It provides the result deterministically (it does not depend on the query processing order).

:::note
Since it uses a 32-bit hash for non-String types, the result will have very high error for cardinalities significantly larger than `UINT_MAX` (the error will raise quickly after a few tens of billions of distinct values).
In the case cardinalities are larger than `UINT_MAX`, you should use [`uniqCombined64`](/reference/functions/aggregate-functions/uniqCombined64) instead.
:::

Compared to the uniq function, the uniqCombined function:
- Consumes several times less memory
- Calculates with several times higher accuracy
- Usually has slightly lower performance. In some scenarios, uniqCombined can perform better than uniq, for example, with distributed queries that transmit a large number of aggregation states over the network

<details>
<summary>Implementation details</summary>
This function calculates a hash (64-bit hash for String and 32-bit otherwise) for all parameters in the aggregate, then uses it in calculations.
It uses a combination of three algorithms: array, hash table, and HyperLogLog with an error correction table:
- For a small number of distinct elements, an array is used
- When the set size is larger, a hash table is used
- For a larger number of elements, HyperLogLog is used, which will occupy a fixed amount of memory
</details>
"#,
    syntax: r#"uniqCombined(HLL_precision)(x[, ...])
uniqCombined(x[, ...])"#,
    arguments: r#"- `x` — A variable number of parameters. [`Tuple(T)`](/reference/data-types/tuple) or [`Array(T)`](/reference/data-types/array) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime) or [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal`](/reference/data-types/decimal)"#,
    parameters: r#"- `HLL_precision` — Optional. The base-2 logarithm of the number of cells in HyperLogLog. The default value is 17, which is effectively 96 KiB of space (2^17 cells, 6 bits each). Range: [12, 20]. [`UInt8`](/reference/data-types/int-uint)"#,
    returned_value: r#"Returns a UInt64-type number representing the approximate number of different argument values. [`UInt64`](/reference/data-types/int-uint)"#,
    examples: r#"**Basic usage**

```sql title=Query
SELECT uniqCombined(number) FROM numbers(1e6);
```

```response title=Response
┌─uniqCombined(number)─┐
│              1001148 │
└──────────────────────┘
```

**With custom precision**

```sql title=Query
SELECT uniqCombined(15)(number) FROM numbers(1e5);
```

```response title=Response
┌─uniqCombined(15)(number)─┐
│                   100768 │
└──────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_UNIQCOMBINED64_19BFD709: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Calculates the approximate number of different argument values.
It is the same as [`uniqCombined`](/reference/functions/aggregate-functions/uniqCombined), but uses a 64-bit hash for all data types rather than just for the String data type.

This function provides the result deterministically (it does not depend on the query processing order).

:::note
Since it uses 64-bit hash for all types, the result does not suffer from very high error for cardinalities significantly larger than `UINT_MAX` like [`uniqCombined`](/reference/functions/aggregate-functions/uniqCombined) does, which uses a 32-bit hash for non-String types.
:::

Compared to the [uniq](/reference/functions/aggregate-functions/uniq) function, the uniqCombined64 function:
- Consumes several times less memory
- Calculates with several times higher accuracy

<details>
<summary>Implementation details</summary>
This function calculates a 64-bit hash for all data types for all parameters in the aggregate, then uses it in calculations.
It uses a combination of three algorithms: array, hash table, and [HyperLogLog](https://en.wikipedia.org/wiki/HyperLogLog) with an error correction table:
- For a small number of distinct elements, an array is used
- When the set size is larger, a hash table is used
- For a larger number of elements, HyperLogLog is used, which will occupy a fixed amount of memory
</details>
"#,
    syntax: r#"uniqCombined64(HLL_precision)(x[, ...])
uniqCombined64(x[, ...])"#,
    arguments: r#"- `x` — A variable number of parameters. [`Tuple(T)`](/reference/data-types/tuple) or [`Array(T)`](/reference/data-types/array) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime) or [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal`](/reference/data-types/decimal)"#,
    parameters: r#"- `HLL_precision` — Optional. The base-2 logarithm of the number of cells in HyperLogLog. The default value is 17, which is effectively 96 KiB of space (2^17 cells, 6 bits each). Range: [12, 20]. [`UInt8`](/reference/data-types/int-uint)"#,
    returned_value: r#"Returns a UInt64-type number representing the approximate number of different argument values. [`UInt64`](/reference/data-types/int-uint)"#,
    examples: r#"**Large dataset example**

```sql title=Query
SELECT uniqCombined64(number) FROM numbers(1e10);
```

```response title=Response
┌─uniqCombined64(number)─┐
│             9998568925 │
└────────────────────────┘
```

**Comparison with uniqCombined**

```sql title=Query
-- uniqCombined64 with large dataset
SELECT uniqCombined64(number) FROM numbers(1e10);

-- uniqCombined with same dataset shows poor approximation
SELECT uniqCombined(number) FROM numbers(1e10);
```

```response title=Response
┌─uniqCombined64(number)─┐
│             9998568925 │
└────────────────────────┘
approximately 10.00 billion
┌─uniqCombined(number)─┐
│           5545308725 │
└──────────────────────┘
approximately 5.55 billion
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_UNIQEXACT_B1F624D0: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Calculates the exact number of different argument values.

:::warning
The `uniqExact` function uses more memory than `uniq`, because the size of the state has unbounded growth as the number of different values increases.
Use the `uniqExact` function if you absolutely need an exact result.
Otherwise use the [`uniq`](/reference/functions/aggregate-functions/uniq) function.
:::
"#,
    syntax: r#"uniqExact(x[, ...])"#,
    arguments: r#"- `x` — The function takes a variable number of parameters. [`Tuple(T)`](/reference/data-types/tuple) or [`Array(T)`](/reference/data-types/array) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime) or [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns the exact number of different argument values as a UInt64. [`UInt64`](/reference/data-types/int-uint)"#,
    examples: r#"**Basic usage**

```sql title=Query
CREATE TABLE example_data
(
    id UInt32,
    category String
)
ENGINE = MemoryStore;

INSERT INTO example_data VALUES
(1, 'A'), (2, 'B'), (3, 'A'), (4, 'C'), (5, 'B'), (6, 'A');

SELECT uniqExact(category) as exact_unique_categories
FROM example_data;
```

```response title=Response
┌─exact_unique_categories─┐
│                       3 │
└─────────────────────────┘
```

**Multiple arguments**

```sql title=Query
SELECT uniqExact(id, category) as exact_unique_combinations
FROM example_data;
```

```response title=Response
┌─exact_unique_combinations─┐
│                         6 │
└───────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_UNIQHLL12_6442017D: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Calculates the approximate number of different argument values, using the [HyperLogLog](https://en.wikipedia.org/wiki/HyperLogLog) algorithm.

:::warning
We do not recommend using this function. In most cases, use the [uniq](/reference/functions/aggregate-functions/uniq) or [uniqCombined](/reference/functions/aggregate-functions/uniqCombined) function.
:::

<details>
<summary>Implementation details</summary>
This function calculates a hash for all parameters in the aggregate, then uses it in calculations.
It uses the HyperLogLog algorithm to approximate the number of different argument values.

2^12 5-bit cells are used.
The size of the state is slightly more than 2.5 KB.
The result is not very accurate (up to ~10% error) for small data sets (\<10K elements).
However, the result is fairly accurate for high-cardinality data sets (10K-100M), with a maximum error of ~1.6%.
Starting from 100M, the estimation error increases, and the function will return very inaccurate results for data sets with extremely high cardinality (1B+ elements).

Provides a determinate result (it does not depend on the query processing order).
</details>
"#,
    syntax: r#"uniqHLL12(x[, ...])"#,
    arguments: r#"- `x` — The function takes a variable number of parameters. [`Tuple(T)`](/reference/data-types/tuple) or [`Array(T)`](/reference/data-types/array) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime) or [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns a UInt64-type number representing the approximate number of different argument values. [`UInt64`](/reference/data-types/int-uint)"#,
    examples: r#"**Basic usage**

```sql title=Query
CREATE TABLE example_hll
(
    id UInt32,
    category String
)
ENGINE = MemoryStore;

INSERT INTO example_hll VALUES
(1, 'A'), (2, 'B'), (3, 'A'), (4, 'C'), (5, 'B'), (6, 'A');

SELECT uniqHLL12(category) AS hll_unique_categories
FROM example_hll;
```

```response title=Response
┌─hll_unique_categories─┐
│                     3 │
└───────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_UNIQTHETA_962601CC: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Calculates the approximate number of different argument values, using the [Theta Sketch Framework](https://datasketches.apache.org/docs/Theta/ThetaSketches.html#theta-sketch-framework).

<details>
<summary>Implementation details</summary>

This function calculates a hash for all parameters in the aggregate, then uses it in calculations.
It uses the [KMV](https://datasketches.apache.org/docs/Theta/InverseEstimate.html) algorithm to approximate the number of different argument values.

4096(2^12) 64-bit sketch are used.
The size of the state is about 41 KB.

The relative error is 3.125% (95% confidence), see the [relative error table](https://datasketches.apache.org/docs/Theta/ThetaErrorTable.html) for detail.
</details>
"#,
    syntax: r#"uniqTheta(x[, ...])"#,
    arguments: r#"- `x` — The function takes a variable number of parameters. [`Tuple(T)`](/reference/data-types/tuple) or [`Array(T)`](/reference/data-types/array) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime) or [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns a UInt64-type number representing the approximate number of different argument values. [`UInt64`](/reference/data-types/int-uint)"#,
    examples: r#"**Basic usage**

```sql title=Query
CREATE TABLE example_theta
(
    id UInt32,
    category String
)
ENGINE = MemoryStore;

INSERT INTO example_theta VALUES
(1, 'A'), (2, 'B'), (3, 'A'), (4, 'C'), (5, 'B'), (6, 'A');

SELECT uniqTheta(category) as theta_unique_categories
FROM example_theta;
```

```response title=Response
┌─theta_unique_categories─┐
│                       3 │
└─────────────────────────┘
```
"#,
    introduced_in: r#"21.6.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_UNIQUPTO_15ED50A9: FunctionDocumentation = FunctionDocumentation {
    description: r#"Calculates the number of distinct values of the argument, but only up to the specified threshold; if the number of distinct values exceeds the threshold, it returns 0."#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_GROUPING: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns a UInt64 bitmask indicating which GROUP BY expressions are aggregated (1) versus grouped (0) in the current row of a GROUPING SETS, ROLLUP, CUBE, or WITH TOTALS query."#,
    syntax: r#"grouping(expr1[, expr2, ...])"#,
    arguments: r#"- `expr1, ...` — One to 64 expressions that appear in the GROUP BY clause."#,
    parameters: r#""#,
    returned_value: r#"A `UInt64` bitmask with bit `0` for grouped expressions and `1` for rolled-up expressions (most-significant bit corresponds to the first argument)."#,
    examples: r#"SELECT a, b, grouping(a, b) AS gid, count() FROM t GROUP BY ROLLUP(a, b);"#,
    introduced_in: r#""#,
    categories: r#"Aggregate Functions"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_MODE: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the most frequent non-NULL value in a group ordered by WITHIN GROUP (ORDER BY expr), breaking ties by the first value in the requested order."#,
    syntax: r#"mode() WITHIN GROUP (ORDER BY expr [ASC | DESC])"#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#"The modal value as `Nullable(T)`, or `NULL` when the group has no non-NULL rows."#,
    examples: r#"SELECT mode() WITHIN GROUP (ORDER BY category ASC) FROM t;"#,
    introduced_in: r#""#,
    categories: r#"Aggregate Functions"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_RETENTION: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes cohort retention over a group: returns an `Array(UInt8)` where element 1 is 1 if condition `c1` held for at least one row, and each subsequent element `i` is 1 if both `c1` and `ci` held."#,
    syntax: r#"retention(c1, c2, ...)"#,
    arguments: r#"- `c1, c2, ...` — 1 to 32 boolean or integer condition expressions (`NULL` counts as false)."#,
    parameters: r#""#,
    returned_value: r#"`Array(UInt8)` of length equal to the number of conditions."#,
    examples: r#"SELECT user_id, retention(day = 0, day = 1, day = 7) FROM events GROUP BY user_id;"#,
    introduced_in: r#"0.3.8"#,
    categories: r#"Aggregate Functions"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_WINDOW_FUNNEL: FunctionDocumentation = FunctionDocumentation {
    description: r#"Searches a timestamp-ordered event stream for the longest sequential chain of conditions `c1, c2, ...` completed within `window` units of the first step."#,
    syntax: r#"window_funnel(window[, mode...])(ts, c1, c2, ...)"#,
    arguments: r#"- `ts` — Event timestamp (`Date`, `Date32`, `DateTime`, `DateTime64`, or integer).
- `c1, c2, ...` — 1 to 32 boolean or integer funnel step conditions."#,
    parameters: r#"- `window` — Non-negative sliding window length in native units of `ts`.
- `mode` — Optional mode strings: `'strict_deduplication'`, `'strict_order'`, `'strict_increase'`, `'strict_once'`."#,
    returned_value: r#"`UInt32` maximum consecutive funnel step reached (`0..=N`)."#,
    examples: r#"SELECT user_id, window_funnel(3600)(ts, ev = 'view', ev = 'cart', ev = 'buy') FROM events GROUP BY user_id;"#,
    introduced_in: r#"0.3.8"#,
    categories: r#"Aggregate Functions"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_SEQUENCE_MATCH: FunctionDocumentation = FunctionDocumentation {
    description: r#"Checks whether a timestamp-ordered event stream contains a sequence of events matching a regex-like event pattern (`(?N)`, `.`, `.*`, `(?t op seconds)`)."#,
    syntax: r#"sequence_match(pattern)(ts, c1, c2, ...)"#,
    arguments: r#"- `ts` — Event timestamp (`Date`, `Date32`, `DateTime`, `DateTime64`, or integer).
- `c1, c2, ...` — 1 to 32 boolean or integer event conditions referenced as `(?1)`..`(?N)`."#,
    parameters: r#"- `pattern` — Pattern string combining `(?N)`, `.`, `.*`, and time-delta constraints `(?t==|!=|<|<=|>|>=X)`."#,
    returned_value: r#"`UInt8` (`1` if the pattern matched, `0` otherwise)."#,
    examples: r#"SELECT user_id, sequence_match('(?1)(?t>=10).*(?2)')(ts, ev = 'A', ev = 'B') FROM events GROUP BY user_id;"#,
    introduced_in: r#"0.3.8"#,
    categories: r#"Aggregate Functions"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_SEQUENCE_COUNT: FunctionDocumentation = FunctionDocumentation {
    description: r#"Counts the maximum number of non-overlapping occurrences of an event pattern (`(?N)`, `.`, `.*`, `(?t op seconds)`) in a timestamp-ordered event stream."#,
    syntax: r#"sequence_count(pattern)(ts, c1, c2, ...)"#,
    arguments: r#"- `ts` — Event timestamp (`Date`, `Date32`, `DateTime`, `DateTime64`, or integer).
- `c1, c2, ...` — 1 to 32 boolean or integer event conditions referenced as `(?1)`..`(?N)`."#,
    parameters: r#"- `pattern` — Pattern string combining `(?N)`, `.`, `.*`, and time-delta constraints `(?t==|!=|<|<=|>|>=X)`."#,
    returned_value: r#"`UInt64` count of non-overlapping pattern matches."#,
    examples: r#"SELECT user_id, sequence_count('(?1).*(?2)')(ts, ev = 'open', ev = 'close') FROM events GROUP BY user_id;"#,
    introduced_in: r#"0.3.8"#,
    categories: r#"Aggregate Functions"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_SEQUENCE_NEXT_NODE: FunctionDocumentation = FunctionDocumentation {
    description: r#"Finds a chain of consecutive events matching `c1, c2, ...` in `direction` (`'forward'` or `'backward'`) anchored by `base` (`'head'`, `'tail'`, `'first_match'`, or `'last_match'`) and returns the next `event` value."#,
    syntax: r#"sequence_next_node(direction, base)(ts, event[, c1, c2, ...])"#,
    arguments: r#"- `ts` — Event timestamp (`Date`, `Date32`, `DateTime`, `DateTime64`, or integer).
- `event` — Event value column whose next value is returned.
- `c1, c2, ...` — 0 to 32 boolean or integer conditions defining the prefix chain."#,
    parameters: r#"- `direction` — `'forward'` (chronological) or `'backward'` (reverse chronological).
- `base` — `'head'` (forward only), `'tail'` (backward only), `'first_match'`, or `'last_match'`."#,
    returned_value: r#"`Nullable(T)` next event value, or `NULL` if no match or no subsequent event exists."#,
    examples: r#"SELECT user_id, sequence_next_node('forward', 'head')(ts, page, page = 'home', page = 'cart') FROM clicks GROUP BY user_id;"#,
    introduced_in: r#"0.3.8"#,
    categories: r#"Aggregate Functions"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_AGG: FunctionDocumentation = FunctionDocumentation {
    description: r#"Aggregates non-negative 8..64-bit integers in each group into a single 64-bit Roaring `Bitmap`."#,
    syntax: r#"bitmap_agg(x)"#,
    arguments: r#"- `x` — 8..64-bit integer expression (`NULL` values are skipped)."#,
    parameters: r#""#,
    returned_value: r#"`Bitmap` of all distinct values in the group."#,
    examples: r#"SELECT day, bitmap_cardinality(bitmap_agg(user_id)) FROM events GROUP BY day;"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Aggregate Functions"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_UNION_AGG: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes the set union of all `Bitmap` values in a group (also callable via alias `bitmap_union` and supported in `SimpleAggregateFunction`)."#,
    syntax: r#"bitmap_union_agg(b)"#,
    arguments: r#"- `b` — `Bitmap` expression (`NULL` values are skipped)."#,
    parameters: r#""#,
    returned_value: r#"Combined `Bitmap`."#,
    examples: r#"SELECT bitmap_cardinality(bitmap_union_agg(users)) FROM daily_users;"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Aggregate Functions"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_UNION_COUNT: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the exact distinct count across the union of all `Bitmap` values in a group."#,
    syntax: r#"bitmap_union_count(b)"#,
    arguments: r#"- `b` — `Bitmap` expression (`NULL` values are skipped)."#,
    parameters: r#""#,
    returned_value: r#"`UInt64` exact cardinality of the union."#,
    examples: r#"SELECT bitmap_union_count(users) AS total_dau FROM daily_users;"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Aggregate Functions"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_INTERSECT_AGG: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes the set intersection of all non-NULL `Bitmap` values in a group."#,
    syntax: r#"bitmap_intersect_agg(b)"#,
    arguments: r#"- `b` — `Bitmap` expression (`NULL` values are skipped)."#,
    parameters: r#""#,
    returned_value: r#"`Bitmap` of elements common to every row in the group."#,
    examples: r#"SELECT bitmap_cardinality(bitmap_intersect_agg(users)) FROM daily_users;"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Aggregate Functions"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_XOR_AGG: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes the symmetric difference (XOR) across all non-NULL `Bitmap` values in a group."#,
    syntax: r#"bitmap_xor_agg(b)"#,
    arguments: r#"- `b` — `Bitmap` expression (`NULL` values are skipped)."#,
    parameters: r#""#,
    returned_value: r#"`Bitmap` of elements occurring an odd number of times in the group."#,
    examples: r#"SELECT bitmap_to_array(bitmap_xor_agg(users)) FROM daily_users;"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Aggregate Functions"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_PRODUCT: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes the product of all non-NULL values in a group (`NULL` for an empty group)."#,
    syntax: r#"product(x)"#,
    arguments: r#"- `x` — Numeric value."#,
    parameters: r#""#,
    returned_value: r#"`Nullable(Float64)` product."#,
    examples: r#"SELECT product(x) FROM (VALUES (2), (3), (4)) AS t(x);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_BOOL_AND: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns `true` if every non-NULL input value in the group is true (non-zero), `false` if any non-NULL input is false (zero), or `NULL` if there are no non-NULL inputs. Also available as `every`."#,
    syntax: r#"bool_and(expr)"#,
    arguments: r#"- `expr` — Boolean or native integer expression."#,
    parameters: r#""#,
    returned_value: r#"`Nullable(Bool)` logical conjunction across the group."#,
    examples: r#"```sql
SELECT bool_and(active) FROM users;
```"#,
    introduced_in: r#"0.1.41"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_BOOL_OR: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns `true` if at least one non-NULL input value in the group is true (non-zero), `false` if all non-NULL inputs are false (zero), or `NULL` if there are no non-NULL inputs."#,
    syntax: r#"bool_or(expr)"#,
    arguments: r#"- `expr` — Boolean or native integer expression."#,
    parameters: r#""#,
    returned_value: r#"`Nullable(Bool)` logical disjunction across the group."#,
    examples: r#"```sql
SELECT bool_or(has_error) FROM events;
```"#,
    introduced_in: r#"0.1.41"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_JSON_AGG: FunctionDocumentation = FunctionDocumentation {
    description: r#"Aggregates all input values in a group (including SQL `NULL` values as JSON `null`) into a single JSON array string, returning `NULL` for an empty group."#,
    syntax: r#"json_agg(expr)"#,
    arguments: r#"- `expr` — Expression of any supported SQL type."#,
    parameters: r#""#,
    returned_value: r#"`Nullable(String)` containing a JSON array, or `NULL` when the group is empty."#,
    examples: r#"```sql
SELECT dept, json_agg(name) FROM employees GROUP BY dept;
```"#,
    introduced_in: r#"0.1.41"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_JSON_OBJECT_AGG: FunctionDocumentation = FunctionDocumentation {
    description: r#"Aggregates key/value pairs in a group into a single JSON object string, preserving SQL `NULL` values as JSON `null` and returning `NULL` for an empty group. Duplicate keys keep the last value in first-seen key order; `NULL` keys raise an error."#,
    syntax: r#"json_object_agg(key, value)"#,
    arguments: r#"- `key` — Non-NULL string key expression.
- `value` — Value expression of any supported SQL type."#,
    parameters: r#""#,
    returned_value: r#"`Nullable(String)` containing a JSON object, or `NULL` when the group is empty."#,
    examples: r#"```sql
SELECT user_id, json_object_agg(setting_key, setting_val) FROM user_settings GROUP BY user_id;
```"#,
    introduced_in: r#"0.1.41"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};
