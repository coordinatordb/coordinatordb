/*! Embedded documentation for array construction, access, sorting, and set functions. */

use super::FunctionDocumentation;

pub static DOC_ARRAY_F1F713C9: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Creates an array from the function arguments.

The arguments should be constants and have types that share a common supertype.
At least one argument must be passed, because otherwise it isn't clear which type of array to create.
This means that you can't use this function to create an empty array. To do so, use the `emptyArray*` function.

Use the `[ ]` operator for the same functionality.
"#,
    syntax: r#"array(x1 [, x2, ..., xN])"#,
    arguments: r#"- `x1` — Constant value of any type T. If only this argument is provided, the array will be of type T. - `[, x2, ..., xN]` — Additional N constant values sharing a common supertype with `x1`"#,
    parameters: r#""#,
    returned_value: r#"Returns an array, where 'T' is the smallest common type out of the passed arguments. [`Array(T)`](/reference/data-types/array)"#,
    examples: r#"**Valid usage**

```sql title=Query
SELECT array(to_int32(1), to_uint16(2), to_int8(3)) AS a, toTypeName(a)
```

```response title=Response
┌─a───────┬─toTypeName(a)─┐
│ [1,2,3] │ Array(Int32)  │
└─────────┴───────────────┘
```

**Invalid usage**

```sql title=Query
SELECT array(to_int32(5), to_datetime('1998-06-16'), to_int8(5)) AS a, toTypeName(a)
```

```response title=Response
Received exception from server (version 25.4.3):
Code: 386. DB::Exception: Received from localhost:9000. DB::Exception:
There is no supertype for types Int32, DateTime, Int8 ...
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ARRAYCONCAT_E18887C7: FunctionDocumentation = FunctionDocumentation {
    description: r#"Combines arrays passed as arguments."#,
    syntax: r#"array_concat(arr1 [, arr2, ... , arrN])"#,
    arguments: r#"- `arr1 [, arr2, ... , arrN]` — N number of arrays to concatenate. [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"Returns a single combined array from the provided array arguments. [`Array(T)`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT array_concat([1, 2], [3, 4], [5, 6]) AS res
```

```response title=Response
[1, 2, 3, 4, 5, 6]
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ARRAYDISTINCT_CF00E60F: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns an array containing only the distinct elements of an array."#,
    syntax: r#"array_distinct(arr)"#,
    arguments: r#"- `arr` — Array for which to extract distinct elements. [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"Returns an array containing the distinct elements [`Array(T)`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT array_distinct([1, 2, 2, 3, 1]);
```

```response title=Response
[1,2,3]
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ARRAYELEMENT_012AE1BF: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Gets the element of the provided array with index `n` where `n` can be any integer type.
If the index falls outside of the bounds of an array, it returns a default value (0 for numbers, an empty string for strings, etc.),
except for arguments of a non-constant array and a constant index 0. In this case there will be an error `Array indices are 1-based`.

When `n` is an array of integers, returns an array of the elements at the specified positions (a gather operation).
This is equivalent to `array_map(i -> arr[i], n)`, but has a separate, more efficient implementation.
Out-of-bounds positions produce the default value, the same as for a scalar index.
The index elements may be nullable. A `NULL` index produces `NULL` (and makes the result element type nullable) when the element type can be
wrapped in `Nullable`; for element types that cannot be inside `Nullable` (such as `Array`, `Map`), a `NULL` index produces the
default value instead. This is the same behavior as for a scalar `NULL` index.

:::note
Arrays are one-indexed.
:::

Negative indexes are supported. In this case, the corresponding element is selected, numbered from the end. For example, `arr[-1]` is the last item in the array.

Operator `[n]` provides the same functionality.

The first argument may also be a [QBit](/sql-reference/data-types/qbit): the n-th vector element is reconstructed at the full precision of the QBit element type, reading only the bit planes of the stride group that contains it.
"#,
    syntax: r#"array_element(arr, n)"#,
    arguments: r#"- `arr` — The array to search. [`Array(T)`](/reference/data-types/array) or [`QBit`](/reference/data-types/qbit). - `n` — Position of the element to get, or an array of positions. The positions may be nullable. [`(U)Int*`](/reference/data-types/int-uint) or [`Array((U)Int*)`](/reference/data-types/array)."#,
    parameters: r#""#,
    returned_value: r#"When `n` is a scalar, returns the element of type `T`. When `n` is an array, returns `Array(Nullable(T))` if the index elements are nullable and `T` can be wrapped in `Nullable`, otherwise `Array(T)`. [`Any`](/reference/data-types) or [`Array(T)`](/reference/data-types/array) or [`Array(Nullable(T))`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT array_element(arr, 2) FROM (SELECT [1, 2, 3] AS arr)
```

```response title=Response
2
```

**Negative indexing**

```sql title=Query
SELECT array_element(arr, -1) FROM (SELECT [1, 2, 3] AS arr)
```

```response title=Response
3
```

**Using [n] notation**

```sql title=Query
SELECT arr[2] FROM (SELECT [1, 2, 3] AS arr)
```

```response title=Response
2
```

**Index out of array bounds**

```sql title=Query
SELECT array_element(arr, 4) FROM (SELECT [1, 2, 3] AS arr)
```

```response title=Response
0
```

**Array of indices**

```sql title=Query
SELECT [10, 20, 30, 40][[2, 4, 1]]
```

```response title=Response
[20,40,10]
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ARRAYEXCEPT_6610170C: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns an array containing elements from `source` that are not present in `except`, preserving the original order.

This function performs a set difference operation between two arrays. For each element in `source`, it checks if the element exists in `except` (using exact comparison). If not, the element is included in the result.

The operation maintains these properties:
1. Order of elements from `source` is preserved
2. Duplicates in `source` are preserved if they don't exist in `except`
3. NULL is handled as a separate value
"#,
    syntax: r#"array_except(source, except)"#,
    arguments: r#"- `source` — The source array containing elements to filter.  [`Array(T)`](/reference/data-types/array)
- `except` — The array containing elements to exclude from the result.  [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"Returns an array of the same type as the input array containing elements from `source` that weren't found in `except`.  [`Array(T)`](/reference/data-types/array)"#,
    examples: r#"**basic**

```sql title=Query
SELECT array_except([1, 2, 3, 2, 4], [3, 5])
```

```response title=Response
[1, 2, 2, 4]
```

**with_nulls1**

```sql title=Query
SELECT array_except([1, NULL, 2, NULL], [2])
```

```response title=Response
[1, NULL, NULL]
```

**with_nulls2**

```sql title=Query
SELECT array_except([1, NULL, 2, NULL], [NULL, 2, NULL])
```

```response title=Response
[1]
```

**strings**

```sql title=Query
SELECT array_except(['apple', 'banana', 'cherry'], ['banana', 'date'])
```

```response title=Response
['apple', 'cherry']
```
"#,
    introduced_in: r#"25.9.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ARRAYINTERSECT_6E91C79B: FunctionDocumentation = FunctionDocumentation {
    description: r#"Takes multiple arrays and returns an array with elements which are present in all source arrays. The result contains only unique values."#,
    syntax: r#"array_intersect(arr, arr1, ..., arrN)"#,
    arguments: r#"- `arrN` — N arrays from which to make the new array. [`Array(T)`](/reference/data-types/array)."#,
    parameters: r#""#,
    returned_value: r#"Returns an array with distinct elements that are present in all N arrays [`Array(T)`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
array_intersect([1, 2], [1, 3], [2, 3]) AS empty_intersection,
array_intersect([1, 2], [1, 3], [1, 4]) AS non_empty_intersection
```

```response title=Response
┌─empty_intersection─┬─non_empty_intersection─┐
│ []                 │ [1]                    │
└────────────────────┴────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ARRAYJOIN_774947AD: FunctionDocumentation = FunctionDocumentation {
    description: r#"
The `array_expand_rows` function takes a row that contains an array and unfolds it, generating multiple rows – one for each element in the array.
This is in contrast to scalar functions which map input values to output values within the same row,
and Aggregate Functions which take a group of rows and "compress" or "reduce" them into a single summary row
(or a single value within a summary row if used with `GROUP BY`).

All the values in the columns are simply copied, except the values in the column where this function is applied;
these are replaced with the corresponding array value.

`array_expand_rows` cannot be used in a `JOIN ON` condition that is evaluated during the join, because such a condition must
preserve the number of rows. A condition that applies to one side only, and an equality key over `array_expand_rows`, are
extracted before the join and are unaffected. A non-disjunctive `ALL INNER JOIN` condition is also unaffected,
because there the condition is applied after the join instead.
Where the expansion depends on one side only, move it into an `ARRAY JOIN` in a subquery before the join; a condition whose `array_expand_rows` argument reads columns from both sides has to be restructured."#,
    syntax: r#"array_expand_rows(arr)"#,
    arguments: r#"- `arr` — An array to unfold. [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"Returns a set of rows unfolded from `arr`."#,
    examples: r#"**Basic usage**

```sql title=Query
SELECT array_expand_rows([1, 2, 3] AS src) AS dst, 'Hello', src
```

```response title=Response
┌─dst─┬─\'Hello\'─┬─src─────┐
│   1 │ Hello     │ [1,2,3] │
│   2 │ Hello     │ [1,2,3] │
│   3 │ Hello     │ [1,2,3] │
└─────┴───────────┴─────────┘
```

**array_expand_rows affects all sections of the query**

```sql title=Query
-- The array_expand_rows function affects all sections of the query, including the WHERE section. Notice the result 2, even though the subquery returned 1 row.

SELECT sum(1) AS impressions
FROM
(
    SELECT ['Istanbul', 'Berlin', 'Bobruisk'] AS cities
)
WHERE array_expand_rows(cities) IN ['Istanbul', 'Berlin'];
```

```response title=Response
┌─impressions─┐
│           2 │
└─────────────┘
```

**Using multiple array_expand_rows functions**

```sql title=Query
-- A query can use multiple array_expand_rows functions. In this case, the transformation is performed multiple times and the rows are multiplied.

SELECT
    sum(1) AS impressions,
    array_expand_rows(cities) AS city,
    array_expand_rows(browsers) AS browser
FROM
(
    SELECT
        ['Istanbul', 'Berlin', 'Bobruisk'] AS cities,
        ['Firefox', 'Chrome', 'Chrome'] AS browsers
)
GROUP BY
    2,
    3
ORDER BY
    city,
    browser
```

```response title=Response
┌─impressions─┬─city─────┬─browser─┐
│           2 │ Berlin   │ Chrome  │
│           1 │ Berlin   │ Firefox │
│           2 │ Bobruisk │ Chrome  │
│           1 │ Bobruisk │ Firefox │
│           2 │ Istanbul │ Chrome  │
│           1 │ Istanbul │ Firefox │
└─────────────┴──────────┴─────────┘
```

**Unexpected results due to optimizations**

```sql title=Query
-- Using multiple array_expand_rows with the same expression may not produce the expected result due to optimizations.
-- For these cases, consider modifying the repeated array expression with extra operations that do not affect join result.
-- e.g. array_expand_rows(array_sort(arr)), array_expand_rows(array_concat(arr, []))

SELECT
    array_expand_rows(dice) as first_throw,
    /* array_expand_rows(dice) as second_throw */ -- is technically correct, but will annihilate result set
    array_expand_rows(array_concat(dice, [])) as second_throw -- intentionally changed expression to force re-evaluation
FROM (
    SELECT [1, 2, 3, 4, 5, 6] as dice
);
```

```response title=Response
┌─first_throw─┬─second_throw─┐
│           1 │            1 │
│           1 │            2 │
│           1 │            3 │
│           1 │            4 │
│           1 │            5 │
│           1 │            6 │
│           2 │            1 │
│           2 │            2 │
│           2 │            3 │
│           2 │            4 │
│           2 │            5 │
│           2 │            6 │
│           3 │            1 │
│           3 │            2 │
│           3 │            3 │
│           3 │            4 │
│           3 │            5 │
│           3 │            6 │
│           4 │            1 │
│           4 │            2 │
│           4 │            3 │
│           4 │            4 │
│           4 │            5 │
│           4 │            6 │
│           5 │            1 │
│           5 │            2 │
│           5 │            3 │
│           5 │            4 │
│           5 │            5 │
│           5 │            6 │
│           6 │            1 │
│           6 │            2 │
│           6 │            3 │
│           6 │            4 │
│           6 │            5 │
│           6 │            6 │
└─────────────┴──────────────┘
```

**Using the ARRAY JOIN syntax**

```sql title=Query
-- Note the ARRAY JOIN syntax in the `SELECT` query below, which provides broader possibilities.
-- ARRAY JOIN allows you to convert multiple arrays with the same number of elements at a time.

SELECT
    sum(1) AS impressions,
    city,
    browser
FROM
(
    SELECT
        ['Istanbul', 'Berlin', 'Bobruisk'] AS cities,
        ['Firefox', 'Chrome', 'Chrome'] AS browsers
)
ARRAY JOIN
    cities AS city,
    browsers AS browser
GROUP BY
    2,
    3
ORDER BY
    2,
    3
```

```response title=Response
┌─impressions─┬─city─────┬─browser─┐
│           1 │ Berlin   │ Chrome  │
│           1 │ Bobruisk │ Chrome  │
│           1 │ Istanbul │ Firefox │
└─────────────┴──────────┴─────────┘
```

**Using Tuple**

```sql title=Query
-- You can also use Tuple

SELECT
    sum(1) AS impressions,
    (array_expand_rows(array_zip(cities, browsers)) AS t).1 AS city,
    t.2 AS browser
FROM
(
    SELECT
        ['Istanbul', 'Berlin', 'Bobruisk'] AS cities,
        ['Firefox', 'Chrome', 'Chrome'] AS browsers
)
GROUP BY
    2,
    3
ORDER BY
    2,
    3
```

```response title=Response
┌─impressions─┬─city─────┬─browser─┐
│           1 │ Berlin   │ Chrome  │
│           1 │ Bobruisk │ Chrome  │
│           1 │ Istanbul │ Firefox │
└─────────────┴──────────┴─────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_ARRAYPOPBACK_845C9DA2: FunctionDocumentation = FunctionDocumentation {
    description: r#"Removes the last element from the array."#,
    syntax: r#"array_remove_last(arr)"#,
    arguments: r#"- `arr` — The array for which to remove the last element from. [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"Returns an array identical to `arr` but without the last element of `arr` [`Array(T)`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT array_remove_last([1, 2, 3]) AS res;
```

```response title=Response
[1, 2]
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ARRAYPOPFRONT_747EC4B1: FunctionDocumentation = FunctionDocumentation {
    description: r#"Removes the first item from the array."#,
    syntax: r#"array_remove_first(arr)"#,
    arguments: r#"- `arr` — The array for which to remove the first element from. [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"Returns an array identical to `arr` but without the first element of `arr` [`Array(T)`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT array_remove_first([1, 2, 3]) AS res;
```

```response title=Response
[2, 3]
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ARRAYPUSHBACK_4FA5697F: FunctionDocumentation = FunctionDocumentation {
    description: r#"Adds one item to the end of the array."#,
    syntax: r#"array_append(arr, x)"#,
    arguments: r#"- `arr` — The array for which to add value `x` to the end of. [`Array(T)`](/reference/data-types/array)
- `x` —
- Single value to add to the end of the array. [`Array(T)`](/reference/data-types/array).

:::note
- Only numbers can be added to an array with numbers, and only strings can be added to an array of strings.
- When adding numbers, the engine automatically sets the type of `x` for the data type of the array.
- Can be `NULL`. The function adds a `NULL` element to an array, and the type of array elements converts to `Nullable`.

For more information about the types of data, see [Data types](/reference/data-types).
:::
"#,
    parameters: r#""#,
    returned_value: r#"Returns an array identical to `arr` but with an additional value `x` at the end of the array [`Array(T)`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT array_append(['a'], 'b') AS res;
```

```response title=Response
['a','b']
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ARRAYPUSHFRONT_3B1C37F2: FunctionDocumentation = FunctionDocumentation {
    description: r#"Adds one element to the beginning of the array."#,
    syntax: r#"array_prepend(arr, x)"#,
    arguments: r#"- `arr` — The array for which to add value `x` to the end of. [`Array(T)`](/reference/data-types/array). - `x` —
- Single value to add to the start of the array. [`Array(T)`](/reference/data-types/array).

:::note
- Only numbers can be added to an array with numbers, and only strings can be added to an array of strings.
- When adding numbers, the engine automatically sets the type of `x` for the data type of the array.
- Can be `NULL`. The function adds a `NULL` element to an array, and the type of array elements converts to `Nullable`.

For more information about the types of data, see [Data types](/reference/data-types).
:::
"#,
    parameters: r#""#,
    returned_value: r#"Returns an array identical to `arr` but with an additional value `x` at the beginning of the array [`Array(T)`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT array_prepend(['b'], 'a') AS res;
```

```response title=Response
['a','b']
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ARRAYREMOVE_C350D492: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Removes all elements equal to a given value from an array.
NULLs are treated as equal."#,
    syntax: r#"array_remove(arr, elem)"#,
    arguments: r#"- `arr` — Array(T) - `elem` — T"#,
    parameters: r#""#,
    returned_value: r#"Returns a subset of the source array [`Array(T)`](/reference/data-types/array)"#,
    examples: r#"**Example 1**

```sql title=Query
SELECT array_remove([1, 2, 2, 3], 2)
```

```response title=Response
[1, 3]
```

**Example 2**

```sql title=Query
SELECT array_remove(['a', NULL, 'b', NULL], NULL)
```

```response title=Response
['a', 'b']
```
"#,
    introduced_in: r#"25.11.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ARRAYRESIZE_FA62D6D1: FunctionDocumentation = FunctionDocumentation {
    description: r#"Changes the length of the array."#,
    syntax: r#"array_resize(arr, size[, extender])"#,
    arguments: r#"- `arr` — Array to resize. [`Array(T)`](/reference/data-types/array)
- `size` —
-The new length of the array.
If `size` is less than the original size of the array, the array is truncated from the right.
If `size` is larger than the initial size of the array, the array is extended to the right with `extender` values or default values for the data type of the array items.
 - `extender` — Value to use for extending the array. Can be `NULL`."#,
    parameters: r#""#,
    returned_value: r#"An array of length `size`. [`Array(T)`](/reference/data-types/array)"#,
    examples: r#"**Example 1**

```sql title=Query
SELECT array_resize([1], 3);
```

```response title=Response
[1,0,0]
```

**Example 2**

```sql title=Query
SELECT array_resize([1], 3, NULL);
```

```response title=Response
[1,NULL,NULL]
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ARRAYREVERSE_DFC709FA: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Reverses the order of elements of a given array.

:::note
Function `reverse(arr)` performs the same functionality but works on other data-types
in addition to Arrays.
:::"#,
    syntax: r#"array_reverse(arr)"#,
    arguments: r#"- `arr` — The array to reverse. [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"Returns an array of the same size as the original array containing the elements in reverse order [`Array(T)`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT array_reverse([1, 2, 3])
```

```response title=Response
[3,2,1]
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ARRAYREVERSESORT_34277F46: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Sorts the elements of an array in descending order.
If a function `f` is specified, the provided array is sorted according to the result
of the function applied to the elements of the array, and then the sorted array is reversed.
If `f` accepts multiple arguments, the `array_sort_descending` function is passed several arrays that
the arguments of `func` will correspond to.

If the array to sort contains `-Inf`, `NULL`, `NaN`, or `Inf` they will be sorted in the following order:

1. `-Inf`
2. `Inf`
3. `NaN`
4. `NULL`

`array_sort_descending` is a [higher-order function](/reference/functions/regular-functions/overview#higher-order-functions).
"#,
    syntax: r#"array_sort_descending([f,] arr [, arr1, ... ,arrN])"#,
    arguments: r#"- `f(y1[, y2 ... yN])` — The lambda function to apply to elements of array `x`. - `arr` — An array to be sorted. [`Array(T)`](/reference/data-types/array) - `arr1, ..., arrN` — Optional. N additional arrays, in the case when `f` accepts multiple arguments."#,
    parameters: r#""#,
    returned_value: r#"Returns the array `x` sorted in descending order if no lambda function is provided, otherwise
it returns an array sorted according to the logic of the provided lambda function, and then reversed. [`Array(T)`](/reference/data-types/array)."#,
    examples: r#"**Example 1**

```sql title=Query
SELECT array_sort_descending((x, y) -> y, [4, 3, 5], ['a', 'b', 'c']) AS res;
```

```response title=Response
[5,3,4]
```

**Example 2**

```sql title=Query
SELECT array_sort_descending((x, y) -> -y, [4, 3, 5], [1, 2, 3]) AS res;
```

```response title=Response
[4,3,5]
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(true),
};

pub static DOC_ARRAYSHUFFLE_625C0993: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns an array of the same size as the original array containing the elements in shuffled order.
Elements are reordered in such a way that each possible permutation of those elements has equal probability of appearance.

:::note
This function will not materialize constants.
:::
"#,
    syntax: r#"array_shuffle(arr [, seed])"#,
    arguments: r#"- `arr` — The array to shuffle. [`Array(T)`](/reference/data-types/array)
- `seed (optional)` — Optional. The seed to be used with random number generation. If not provided a random one is used. [`(U)Int*`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Array with elements shuffled [`Array(T)`](/reference/data-types/array)"#,
    examples: r#"**Example without seed (unstable results)**

```sql title=Query
SELECT array_shuffle([1, 2, 3, 4]);
```

```response title=Response
[1,4,2,3]
```

**Example without seed (stable results)**

```sql title=Query
SELECT array_shuffle([1, 2, 3, 4], 41);
```

```response title=Response
[3,2,1,4]
```
"#,
    introduced_in: r#"23.2.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_ARRAYSLICE_327F68F8: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns a slice of the array, with `NULL` elements included.

The first argument may also be a [QBit](/sql-reference/data-types/qbit): the result is a QBit over the selected dimensions (a projection to a subset of dimensions). In that case `offset` and `length` must be constants, because the dimension of a QBit is part of its type, and the slice must select at least one dimension. A slice aligned to the QBit's stride-group boundaries keeps the stride and reuses the stored bit-plane streams without copying.
"#,
    syntax: r#"array_slice(arr, offset [, length])"#,
    arguments: r#"- `arr` — Array to slice. [`Array(T)`](/reference/data-types/array) or [`QBit`](/reference/data-types/qbit)
- `offset` — Indent from the edge of the array. A positive value indicates an offset on the left, and a negative value is an indent on the right. Numbering of the array items begins with `1`. [`(U)Int*`](/reference/data-types/int-uint)
- `length` — The length of the required slice. If you specify a negative value, the function returns an open slice `[offset, array_length - length]`. If you omit the value, the function returns the slice `[offset, the_end_of_array]`. [`(U)Int*`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a slice of the array with `length` elements from the specified `offset` [`Array(T)`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT array_slice([1, 2, NULL, 4, 5], 2, 3) AS res;
```

```response title=Response
[2, NULL, 4]
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ARRAYSORT_8D8B5E8A: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Sorts the elements of the provided array in ascending order.
If a lambda function `f` is specified, sorting order is determined by the result of
the lambda applied to each element of the array.
If the lambda accepts multiple arguments, the `array_sort` function is passed several
arrays that the arguments of `f` will correspond to.

If the array to sort contains `-Inf`, `NULL`, `NaN`, or `Inf` they will be sorted in the following order:

1. `-Inf`
2. `Inf`
3. `NaN`
4. `NULL`

`array_sort` is a [higher-order function](/reference/functions/regular-functions/overview#higher-order-functions)."#,
    syntax: r#"array_sort([f,] arr [, arr1, ... ,arrN])"#,
    arguments: r#"- `f(y1[, y2 ... yN])` — The lambda function to apply to elements of array `x`. - `arr` — An array to be sorted. [`Array(T)`](/reference/data-types/array) - `arr1, ..., arrN` — Optional. N additional arrays, in the case when `f` accepts multiple arguments."#,
    parameters: r#""#,
    returned_value: r#"Returns the array `arr` sorted in ascending order if no lambda function is provided, otherwise
it returns an array sorted according to the logic of the provided lambda function. [`Array(T)`](/reference/data-types/array)."#,
    examples: r#"**Example 1**

```sql title=Query
SELECT array_sort([1, 3, 3, 0]);
```

```response title=Response
[0,1,3,3]
```

**Example 2**

```sql title=Query
SELECT array_sort(['hello', 'world', '!']);
```

```response title=Response
['!','hello','world']
```

**Example 3**

```sql title=Query
SELECT array_sort([1, nan, 2, NULL, 3, nan, -4, NULL, inf, -inf]);
```

```response title=Response
[-inf,-4,1,2,3,inf,nan,nan,NULL,NULL]
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(true),
};

pub static DOC_ARRAYUNION_DE60F62E: FunctionDocumentation = FunctionDocumentation {
    description: r#"Takes multiple arrays and returns an array which contains all elements that are present in one of the source arrays.The result contains only unique values."#,
    syntax: r#"array_union(arr1, arr2, ..., arrN)"#,
    arguments: r#"- `arrN` — N arrays from which to make the new array. [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"Returns an array with distinct elements from the source arrays [`Array(T)`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
array_union([-2, 1], [10, 1], [-2], []) as num_example,
array_union(['hi'], [], ['hello', 'hi']) as str_example,
array_union([1, 3, NULL], [2, 3, NULL]) as null_example
```

```response title=Response
┌─num_example─┬─str_example────┬─null_example─┐
│ [10,-2,1]   │ ['hello','hi'] │ [3,2,1,NULL] │
└─────────────┴────────────────┴──────────────┘
```
"#,
    introduced_in: r#"24.10.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ARRAYZIP_56615B88: FunctionDocumentation = FunctionDocumentation {
    description: r#"Combines multiple arrays into a single array. The resulting array contains the corresponding elements of the source arrays grouped into tuples in the listed order of arguments."#,
    syntax: r#"array_zip(arr1, arr2, ... , arrN)"#,
    arguments: r#"- `arr1, arr2, ... , arrN` — N arrays to combine into a single array. [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"Returns an array with elements from the source arrays grouped in tuples. Data types in the tuple are the same as types of the input arrays and in the same order as arrays are passed [`Array(T)`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT array_zip(['a', 'b', 'c'], [5, 2, 1]);
```

```response title=Response
[('a', 5), ('b', 2), ('c', 1)]
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_COUNTEQUAL_FBFE1ECB: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the number of elements in the array equal to `x`. Equivalent to `array_count(elem -> elem = x, arr)`.

`NULL` elements are handled as separate values."#,
    syntax: r#"array_count_equal(arr, x)"#,
    arguments: r#"- `arr` — Array to search. [`Array(T)`](/reference/data-types/array)
- `x` — Value in the array to count. Any type."#,
    parameters: r#""#,
    returned_value: r#"Returns the number of elements in the array equal to `x` [`UInt64`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT array_count_equal([1, 2, NULL, NULL], NULL)
```

```response title=Response
2
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_EMPTY_A2E4822A: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns 1 when the input contains no bytes or elements, otherwise 0. Accepts String, FixedString, Array, and Map values."#,
    syntax: r#"is_empty(arr)"#,
    arguments: r#"- `arr` — Input string, fixed string, array, or map."#,
    parameters: r#""#,
    returned_value: r#"Returns `1` for an empty array or `0` for a non-empty array [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT is_empty([]);
```

```response title=Response
1
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_HAS_3309A7A7: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns whether the array contains the specified element, the map contains the specified key, or the JSON object contains the specified path.

For JSON, nested paths are supported using dot notation (e.g., 'a.b.c').

When the first argument is a constant array and the second argument is a column or expression, `array_contains(constant_array, column)` behaves like `column IN (constant_array)` and can use primary key and data-skipping indexes for optimization. For example, `array_contains([1, 10, 100], id)` can leverage the primary key index if `id` is part of the `PRIMARY KEY`.

This optimization also applies when the column is wrapped in monotonic functions (e.g., `array_contains([...], to_date(ts))`)."#,
    syntax: r#"array_contains(haystack, needle)"#,
    arguments: r#"- `haystack` — The source array, map, or JSON. [`Array`](/reference/data-types/array) or [`Map`](/reference/data-types/map) or [`JSON`](/reference/data-types/newjson)
- `needle` — The value to search for (element in array, key in map, or path string in JSON)."#,
    parameters: r#""#,
    returned_value: r#"Returns `1` if the haystack contains the specified needle, otherwise `0`. [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"**Array basic usage**

```sql title=Query
SELECT array_contains([1, 2, 3], 2)
```

```response title=Response
1
```

**Array not found**

```sql title=Query
SELECT array_contains([1, 2, 3], 4)
```

```response title=Response
0
```

**Map basic usage**

```sql title=Query
SELECT array_contains(map('a', 1, 'b', 2), 'b')
```

```response title=Response
1
```

**JSON path**

```sql title=Query
SELECT array_contains('{"a": {"b": 1}}'::JSON, 'a.b')
```

```response title=Response
1
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_HASALL_5730423C: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Checks whether one array is a subset of another.

- An empty array is a subset of any array.
- `Null` is processed as a value.
- The order of values in both the arrays does not matter."#,
    syntax: r#"array_contains_all(set, subset)"#,
    arguments: r#"- `set` — Array of any type with a set of elements. [`Array(T)`](/reference/data-types/array)
- `subset` — Array of any type that shares a common supertype with `set` containing elements that should be tested to be a subset of `set`. [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"- `1`, if `set` contains all of the elements from `subset`.
- `0`, otherwise.

Raises a `NO_COMMON_TYPE` exception if the set and subset elements do not share a common supertype."#,
    examples: r#"**Empty arrays**

```sql title=Query
SELECT array_contains_all([], [])
```

```response title=Response
1
```

**Arrays containing NULL values**

```sql title=Query
SELECT array_contains_all([1, Null], [Null])
```

```response title=Response
1
```

**Arrays containing values of a different type**

```sql title=Query
SELECT array_contains_all([1.0, 2, 3, 4], [1, 3])
```

```response title=Response
1
```

**Arrays containing String values**

```sql title=Query
SELECT array_contains_all(['a', 'b'], ['a'])
```

```response title=Response
1
```

**Arrays without a common type**

```sql title=Query
SELECT array_contains_all([1], ['a'])
```

```response title=Response
Raises a NO_COMMON_TYPE exception
```

**Array of arrays**

```sql title=Query
SELECT array_contains_all([[1, 2], [3, 4]], [[1, 2], [3, 5]])
```

```response title=Response
0
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_HASANY_AED90F9B: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Checks whether two arrays have intersection by some elements.

- `Null` is processed as a value.
- The order of the values in both of the arrays does not matter."#,
    syntax: r#"array_contains_any(arr_x, arr_y)"#,
    arguments: r#"- `arr_x` — Array of any type with a set of elements. [`Array(T)`](/reference/data-types/array)
- `arr_y` — Array of any type that shares a common supertype with array `arr_x`. [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"- `1`, if `arr_x` and `arr_y` have one similar element at least.
- `0`, otherwise.

Raises a `NO_COMMON_TYPE` exception if any of the elements of the two arrays do not share a common supertype."#,
    examples: r#"**One array is empty**

```sql title=Query
SELECT array_contains_any([1], [])
```

```response title=Response
0
```

**Arrays containing NULL values**

```sql title=Query
SELECT array_contains_any([Null], [Null, 1])
```

```response title=Response
1
```

**Arrays containing values of a different type**

```sql title=Query
SELECT array_contains_any([-128, 1., 512], [1])
```

```response title=Response
1
```

**Arrays without a common type**

```sql title=Query
SELECT array_contains_any([[1, 2], [3, 4]], ['a', 'c'])
```

```response title=Response
Raises a `NO_COMMON_TYPE` exception
```

**Array of arrays**

```sql title=Query
SELECT array_contains_all([[1, 2], [3, 4]], [[1, 2], [1, 2]])
```

```response title=Response
1
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_HASSUBSTR_BD7FCCC9: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Checks whether all the elements of array2 appear in a array1 in the same exact order.
Therefore, the function will return `1`, if and only if array1 = prefix + array2 + suffix.

In other words, the functions will check whether all the elements of array2 are contained in array1 like the `array_contains_all` function.
In addition, it will check that the elements are observed in the same order in both array1 and array2.

- The function will return `1` if array2 is empty.
- `Null` is processed as a value. In other words `array_contains_sequence([1, 2, NULL, 3, 4], [2,3])` will return `0`. However, `array_contains_sequence([1, 2, NULL, 3, 4], [2,NULL,3])` will return `1`
- The order of values in both the arrays does matter.

Raises a `NO_COMMON_TYPE` exception if any of the elements of the two arrays do not share a common supertype."#,
    syntax: r#"array_contains_sequence(arr1, arr2)"#,
    arguments: r#"- `arr1` — Array of any type with a set of elements. [`Array(T)`](/reference/data-types/array)
- `arr2` — Array of any type with a set of elements. [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"Returns `1` if array `arr1` contains array `arr2`. Otherwise, returns `0`. [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"**Both arrays are empty**

```sql title=Query
SELECT array_contains_sequence([], [])
```

```response title=Response
1
```

**Arrays containing NULL values**

```sql title=Query
SELECT array_contains_sequence([1, Null], [Null])
```

```response title=Response
1
```

**Arrays containing values of a different type**

```sql title=Query
SELECT array_contains_sequence([1.0, 2, 3, 4], [1, 3])
```

```response title=Response
0
```

**Arrays containing strings**

```sql title=Query
SELECT array_contains_sequence(['a', 'b'], ['a'])
```

```response title=Response
1
```

**Arrays with valid ordering**

```sql title=Query
SELECT array_contains_sequence(['a', 'b' , 'c'], ['a', 'b'])
```

```response title=Response
1
```

**Arrays with invalid ordering**

```sql title=Query
SELECT array_contains_sequence(['a', 'b' , 'c'], ['a', 'c'])
```

```response title=Response
0
```

**Array of arrays**

```sql title=Query
SELECT array_contains_sequence([[1, 2], [3, 4], [5, 6]], [[1, 2], [3, 4]])
```

```response title=Response
1
```

**Arrays without a common type**

```sql title=Query
SELECT array_contains_sequence([1, 2, NULL, 3, 4], ['a'])
```

```response title=Response
Raises a `NO_COMMON_TYPE` exception
```
"#,
    introduced_in: r#"20.6.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_INDEXOF_9F2F0769: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the index of the first element with value 'x' (starting from 1) if it is in the array.
If the array does not contain the searched-for value, the function returns `0`.

Elements set to `NULL` are handled as normal values.

`NaN` elements do not follow the `NULL` rule above.
A scalar comparison of two `NaN` values (`NaN = NaN`) is `0`, but `array_index_of` may still report a `NaN` element as found.
Whether it does is an implementation detail. Do not rely on a specific behavior.
To find one, test for it: `array_first_index(x -> is_nan(x), arr)` returns its position, `array_any(x -> is_nan(x), arr)` a flag.
"#,
    syntax: r#"array_index_of(arr, x)"#,
    arguments: r#"- `arr` — An array to search in for `x`. [`Array(T)`](/reference/data-types/array)
- `x` — Value of the first matching element in `arr` for which to return an index. [`UInt64`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns the index (numbered from one) of the first `x` in `arr` if it exists. Otherwise, returns `0`. [`UInt64`](/reference/data-types/int-uint)"#,
    examples: r#"**Basic example**

```sql title=Query
SELECT array_index_of([5, 4, 1, 3], 3)
```

```response title=Response
4
```

**Array with nulls**

```sql title=Query
SELECT array_index_of([1, 3, NULL, NULL], NULL)
```

```response title=Response
3
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_LENGTH_2FA47F7C: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Calculates the length of a string or array.

- For String or FixedString arguments: calculates the number of bytes in the string.
- For Array arguments: calculates the number of elements in the array.
- For QBit arguments: calculates the dimension of the vector.
- If applied to a FixedString or QBit argument, the function is a constant expression.

Please note that the number of bytes in a string is not the same as the number of
Unicode "code points" and it is not the same as the number of Unicode "grapheme clusters"
(what we usually call "characters") and it is not the same as the visible string width.

It is ok to have ASCII NULL bytes in strings, and they will be counted as well.
"#,
    syntax: r#"length(x)"#,
    arguments: r#"- `x` — Value for which to calculate the number of bytes (for String/FixedString), elements (for Array), or the dimension (for QBit). [`String`](/reference/data-types/string) or [`FixedString`](/reference/data-types/fixedstring) or [`Array(T)`](/reference/data-types/array) or [`QBit`](/reference/data-types/qbit)"#,
    parameters: r#""#,
    returned_value: r#"Returns the number of bytes in the String/FixedString `x`, the number of elements in array `x`, or the dimension of the QBit `x` [`UInt64`](/reference/data-types/int-uint)"#,
    examples: r#"**String example**

```sql title=Query
SELECT length('Hello, world!')
```

```response title=Response
13
```

**Array example**

```sql title=Query
SELECT length(['Hello', 'world'])
```

```response title=Response
2
```

**QBit example**

```sql title=Query
SELECT length([0, 0, 0, 0, 0, 0, 0, 0]::QBit(Float32, 8))
```

```response title=Response
8
```

**constexpr example**

```sql title=Query
WITH 'hello' || to_string(number) AS str
SELECT str,
is_constant(length(str)) AS str_length_is_constant,
is_constant(length(str::FixedString(6))) AS fixed_str_length_is_constant
FROM numbers(3)
```

```response title=Response
┌─str────┬─str_length_is_constant─┬─fixed_str_length_is_constant─┐
│ hello0 │                      0 │                            1 │
│ hello1 │                      0 │                            1 │
│ hello2 │                      0 │                            1 │
└────────┴────────────────────────┴──────────────────────────────┘
```

**unicode example**

```sql title=Query
SELECT 'café' AS str1, length(str1), length_utf8(str1), normalizeUTF8NFKD(str1) AS str2, length(str2), length_utf8(str2)
```

```response title=Response
┌─str1─┬─length(str1)─┬─length_utf8(str1)─┬─str2─┬─length(str2)─┬─length_utf8(str2)─┐
│ café │            5 │                4 │ café │            6 │                5 │
└──────┴──────────────┴──────────────────┴──────┴──────────────┴──────────────────┘
```

**ascii_vs_utf8 example**

```sql title=Query
SELECT 'ábc' AS str, length(str), length_utf8(str)
```

```response title=Response
┌─str─┬─length(str)──┬─length_utf8(str)─┐
│ ábc │            4 │               3 │
└─────┴──────────────┴─────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_NOTEMPTY_4D495F50: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns 1 when the input contains at least one byte or element, otherwise 0. Accepts String, FixedString, Array, and Map values."#,
    syntax: r#"is_not_empty(arr)"#,
    arguments: r#"- `arr` — Input string, fixed string, array, or map."#,
    parameters: r#""#,
    returned_value: r#"Returns `1` for a non-empty array or `0` for an empty array [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT is_not_empty([1,2]);
```

```response title=Response
1
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_REVERSE_4D9C2073: FunctionDocumentation = FunctionDocumentation {
    description: r#"Reverses the order of the elements in the input array or the characters in the input string."#,
    syntax: r#"reverse(arr | str)"#,
    arguments: r#"- `arr | str` — The source array or string. [`Array(T)`](/reference/data-types/array) or [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns an array or string with the order of elements or characters reversed."#,
    examples: r#"**Reverse array**

```sql title=Query
SELECT reverse([1, 2, 3, 4]);
```

```response title=Response
[4, 3, 2, 1]
```

**Reverse string**

```sql title=Query
SELECT reverse('abcd');
```

```response title=Response
'dcba'
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};
