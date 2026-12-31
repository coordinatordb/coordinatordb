/*! Embedded documentation for higher-order and numeric array functions. */

use super::FunctionDocumentation;

pub static DOC_ARRAYALL_CBEADCB4: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns `1` if lambda `func(x [, y1, y2, ... yN])` returns true for all elements. Otherwise, it returns `0`."#,
    syntax: r#"array_all(func(x[, y1, ..., yN]), source_arr[, cond1_arr, ... , condN_arr])"#,
    arguments: r#"- `func(x[, y1, ..., yN])` — A lambda function which operates on elements of the source array (`x`) and condition arrays (`y`). [`Lambda function`](/reference/functions/regular-functions/overview#arrow-operator-and-lambda)
- `source_arr` — The source array to process. [`Array(T)`](/reference/data-types/array)
- `cond1_arr, ...` — Optional. N condition arrays providing additional arguments to the lambda function. [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"Returns `1` if the lambda function returns true for all elements, `0` otherwise [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"**All elements match**

```sql title=Query
SELECT array_all(x, y -> x=y, [1, 2, 3], [1, 2, 3])
```

```response title=Response
1
```

**Not all elements match**

```sql title=Query
SELECT array_all(x, y -> x=y, [1, 2, 3], [1, 1, 1])
```

```response title=Response
0
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(true),
};

pub static DOC_ARRAYAVG_5A841F96: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the average of elements in the source array.

If a lambda function `func` is specified, returns the average of elements of the lambda results.
"#,
    syntax: r#"array_avg([func(x[, y1, ..., yN])], source_arr[, cond1_arr, ... , condN_arr])"#,
    arguments: r#"- `func(x[, y1, ..., yN])` — Optional. A lambda function which operates on elements of the source array (`x`) and condition arrays (`y`). [`Lambda function`](/reference/functions/regular-functions/overview#arrow-operator-and-lambda)
- `source_arr` — The source array to process. [`Array(T)`](/reference/data-types/array)
- `[, cond1_arr, ... , condN_arr]` — Optional. N condition arrays providing additional arguments to the lambda function. [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"Returns the average of elements in the source array, or the average of elements of the lambda results if provided. [`Float64`](/reference/data-types/float)"#,
    examples: r#"**Basic example**

```sql title=Query
SELECT array_avg([1, 2, 3, 4]);
```

```response title=Response
2.5
```

**Usage with lambda function**

```sql title=Query
SELECT array_avg(x, y -> x*y, [2, 3], [2, 3]) AS res;
```

```response title=Response
6.5
```
"#,
    introduced_in: r#"21.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(true),
};

pub static DOC_ARRAYCOUNT_2AE5FAD3: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the number of elements for which `func(arr1[i], ..., arrN[i])` returns true.
If `func` is not specified, it returns the number of non-zero elements in the array.

`array_count` is a [higher-order function](/reference/functions/regular-functions/overview#higher-order-functions).
"#,
    syntax: r#"array_count([func, ] arr1, ...)"#,
    arguments: r#"- `func` — Optional. Function to apply to each element of the array(s). [`Lambda function`](/reference/functions/regular-functions/overview#arrow-operator-and-lambda)
- `arr1, ..., arrN` — N arrays. [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"Returns the number of elements for which `func` returns true. Otherwise, returns the number of non-zero elements in the array. [`UInt32`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT array_count(x -> (x % 2), groupArray(number)) FROM numbers(10)
```

```response title=Response
5
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(true),
};

pub static DOC_ARRAYCUMSUM_FE430972: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns an array of the partial (running) sums of the elements in the source array. If a lambda function is specified, the sum is computed from applying the lambda to the array elements at each position."#,
    syntax: r#"array_cumulative_sum([func,] arr1[, arr2, ... , arrN])"#,
    arguments: r#"- `func` — Optional. A lambda function to apply to the array elements at each position. [`Lambda function`](/reference/functions/regular-functions/overview#arrow-operator-and-lambda)
- `arr1` — The source array of numeric values. [`Array(T)`](/reference/data-types/array)
- `[arr2, ..., arrN]` — Optional. Additional arrays of the same size, passed as arguments to the lambda function if specified. [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"Returns an array of the partial sums of the elements in the source array. The result type matches the input array's numeric type. [`Array(T)`](/reference/data-types/array)"#,
    examples: r#"**Basic usage**

```sql title=Query
SELECT array_cumulative_sum([1, 1, 1, 1]) AS res
```

```response title=Response
[1, 2, 3, 4]
```

**With lambda**

```sql title=Query
SELECT array_cumulative_sum(x -> x * 2, [1, 2, 3]) AS res
```

```response title=Response
[2, 6, 12]
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(true),
};

pub static DOC_ARRAYDIFFERENCE_E2153005: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Calculates an array of differences between adjacent array elements.
The first element of the result array will be 0, the second `arr[1] - arr[0]`, the third `arr[2] - arr[1]`, etc.
The type of elements in the result array are determined by the type inference rules for subtraction (e.g. `UInt8` - `UInt8` = `Int16`).
"#,
    syntax: r#"array_adjacent_differences(arr)"#,
    arguments: r#"- `arr` — Array for which to calculate differences between adjacent elements. [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"Returns an array of differences between adjacent array elements [`UInt*`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT array_adjacent_differences([1, 2, 3, 4]);
```

```response title=Response
[0,1,1,1]
```

**Example of overflow due to result type Int64**

```sql title=Query
SELECT array_adjacent_differences([0, 10000000000000000000]);
```

```response title=Response
┌─array_adjacent_differences([0, 10000000000000000000])─┐
│ [0,-8446744073709551616]                   │
└────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(true),
};

pub static DOC_ARRAYENUMERATE_40EFFCAA: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the array `[1, 2, 3, ..., length (arr)]`

This function is normally used with the [`ARRAY JOIN`](/reference/statements/select/array-join) clause. It allows counting something just
once for each array after applying `ARRAY JOIN`.
This function can also be used in higher-order functions. For example, you can use it to get array indexes for elements that match a condition."#,
    syntax: r#"array_indices(arr)"#,
    arguments: r#"- `arr` — The array to enumerate. [`Array`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"Returns the array `[1, 2, 3, ..., length (arr)]`. [`Array(UInt32)`](/reference/data-types/array)"#,
    examples: r#"```sql
SELECT array_indices(['release-stable', 'dev', 'security']);
```

```text
[1,2,3]
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ARRAYEXISTS_4B16220C: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns `1` if there is at least one element in a source array for which `func(x[, y1, y2, ... yN])` returns true. Otherwise, it returns `0`."#,
    syntax: r#"array_any(func(x[, y1, ..., yN]), source_arr[, cond1_arr, ... , condN_arr])"#,
    arguments: r#"- `func(x[, y1, ..., yN])` — A lambda function which operates on elements of the source array (`x`) and condition arrays (`y`). [`Lambda function`](/reference/functions/regular-functions/overview#arrow-operator-and-lambda)
- `source_arr` — The source array to process. [`Array(T)`](/reference/data-types/array)
- `[, cond1_arr, ... , condN_arr]` — Optional. N condition arrays providing additional arguments to the lambda function. [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"Returns `1` if the lambda function returns true for at least one element, `0` otherwise [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT array_any(x, y -> x=y, [1, 2, 3], [0, 0, 0])
```

```response title=Response
0
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(true),
};

pub static DOC_ARRAYFILTER_2097B464: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns an array containing only the elements in the source array for which a lambda function returns true."#,
    syntax: r#"array_filter(func(x[, y1, ..., yN]), source_arr[, cond1_arr, ... , condN_arr])]"#,
    arguments: r#"- `func(x[, y1, ..., yN])` — A lambda function which operates on elements of the source array (`x`) and condition arrays (`y`). [`Lambda function`](/reference/functions/regular-functions/overview#arrow-operator-and-lambda)
- `source_arr` — The source array to process. [`Array(T)`](/reference/data-types/array)
- `[, cond1_arr, ... , condN_arr]` — Optional. N condition arrays providing additional arguments to the lambda function. [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"Returns a subset of the source array [`Array(T)`](/reference/data-types/array)"#,
    examples: r#"**Example 1**

```sql title=Query
SELECT array_filter(x -> x LIKE '%World%', ['Hello', 'abc World']) AS res
```

```response title=Response
['abc World']
```

**Example 2**

```sql title=Query
SELECT
    array_filter(
        (i, x) -> x LIKE '%World%',
        array_indices(arr),
        ['Hello', 'abc World'] AS arr)
    AS res
```

```response title=Response
[2]
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(true),
};

pub static DOC_ARRAYFIRST_63F72291: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the first element in the source array for which `func(x[, y1, y2, ... yN])` returns true, otherwise it returns a default value.
"#,
    syntax: r#"array_first(func(x[, y1, ..., yN]), source_arr[, cond1_arr, ... , condN_arr])"#,
    arguments: r#"- `func(x[, y1, ..., yN])` — A lambda function which operates on elements of the source array (`x`) and condition arrays (`y`). [Lambda function](/reference/functions/regular-functions/overview#arrow-operator-and-lambda). - `source_arr` — The source array to process. [`Array(T)`](/reference/data-types/array). - `[, cond1_arr, ... , condN_arr]` — Optional. N condition arrays providing additional arguments to the lambda function. [`Array(T)`](/reference/data-types/array)."#,
    parameters: r#""#,
    returned_value: r#"Returns the first element of the source array for which `λ` is true, otherwise returns the default value of `T`."#,
    examples: r#"**Usage example**

```sql title=Query
SELECT array_first(x, y -> x=y, ['a', 'b', 'c'], ['c', 'b', 'a'])
```

```response title=Response
b
```

**No match**

```sql title=Query
SELECT array_first(x, y -> x=y, [0, 1, 2], [3, 3, 3]) AS res, toTypeName(res)
```

```response title=Response
0 UInt8
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(true),
};

pub static DOC_ARRAYFIRSTINDEX_DD7F0ED6: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the index of the first element in the source array for which `func(x[, y1, y2, ... yN])` returns true, otherwise it returns '0'."#,
    syntax: r#"array_first_index(func(x[, y1, ..., yN]), source_arr[, cond1_arr, ... , condN_arr])"#,
    arguments: r#"- `func(x[, y1, ..., yN])` — A lambda function which operates on elements of the source array (`x`) and condition arrays (`y`). [Lambda function](/reference/functions/regular-functions/overview#arrow-operator-and-lambda). - `source_arr` — The source array to process. [`Array(T)`](/reference/data-types/array). - `[, cond1_arr, ... , condN_arr]` — Optional. N condition arrays providing additional arguments to the lambda function. [`Array(T)`](/reference/data-types/array)."#,
    parameters: r#""#,
    returned_value: r#"Returns the index of the first element of the source array for which `func` is true, otherwise returns `0` [`UInt32`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT array_first_index(x, y -> x=y, ['a', 'b', 'c'], ['c', 'b', 'a'])
```

```response title=Response
2
```

**No match**

```sql title=Query
SELECT array_first_index(x, y -> x=y, ['a', 'b', 'c'], ['d', 'e', 'f'])
```

```response title=Response
0
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(true),
};

pub static DOC_ARRAYFIRSTORNULL_9165A5B6: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the first element in the source array for which `func(x[, y1, y2, ... yN])` returns true, otherwise it returns `NULL`.
"#,
    syntax: r#"array_first_or_null(func(x[, y1, ..., yN]), source_arr[, cond1_arr, ... , condN_arr])"#,
    arguments: r#"- `func(x[, y1, ..., yN])` — A lambda function which operates on elements of the source array (`x`) and condition arrays (`y`). [`Lambda function`](/reference/functions/regular-functions/overview#arrow-operator-and-lambda)
- `source_arr` — The source array to process. [`Array(T)`](/reference/data-types/array)
- `[, cond1_arr, ... , condN_arr]` — Optional. N condition arrays providing additional arguments to the lambda function. [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"Returns the first element of the source array for which `func` is true, otherwise returns `NULL`."#,
    examples: r#"**Usage example**

```sql title=Query
SELECT array_first_or_null(x, y -> x=y, ['a', 'b', 'c'], ['c', 'b', 'a'])
```

```response title=Response
b
```

**No match**

```sql title=Query
SELECT array_first_or_null(x, y -> x=y, [0, 1, 2], [3, 3, 3]) AS res, toTypeName(res)
```

```response title=Response
NULL Nullable(UInt8)
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(true),
};

pub static DOC_ARRAYFOLD_6D88A1F3: FunctionDocumentation = FunctionDocumentation {
    description: r#"Applies a lambda function to one or more equally-sized arrays and collects the result in an accumulator."#,
    syntax: r#"array_fold(λ(acc, x1 [, x2, x3, ... xN]), arr1 [, arr2, arr3, ... arrN], acc)"#,
    arguments: r#"- `λ(x, x1 [, x2, x3, ... xN])` — A lambda function `λ(acc, x1 [, x2, x3, ... xN]) → F(acc, x1 [, x2, x3, ... xN])` where `F` is an operation applied to `acc` and array values from `x` with the result of `acc` re-used. [`Lambda function`](/reference/functions/regular-functions/overview#arrow-operator-and-lambda)
- `arr1 [, arr2, arr3, ... arrN]` — N arrays over which to operate. [`Array(T)`](/reference/data-types/array)
- `acc` — Accumulator value with the same type as the return type of the Lambda function."#,
    parameters: r#""#,
    returned_value: r#"Returns the final `acc` value."#,
    examples: r#"**Usage example**

```sql title=Query
SELECT array_fold(acc,x -> acc + x*2, [1, 2, 3, 4], 3::Int64) AS res;
```

```response title=Response
23
```

**Fibonacci sequence**

```sql title=Query
SELECT array_fold(acc, x -> (acc.2, acc.2 + acc.1),range(number),(1::Int64, 0::Int64)).1 AS fibonacci FROM numbers(1,10);
```

```response title=Response
┌─fibonacci─┐
│         0 │
│         1 │
│         1 │
│         2 │
│         3 │
│         5 │
│         8 │
│        13 │
│        21 │
│        34 │
└───────────┘
```

**Example using multiple arrays**

```sql title=Query
SELECT array_fold(
(acc, x, y) -> acc + (x * y),
[1, 2, 3, 4],
[10, 20, 30, 40],
0::Int64
) AS res;
```

```response title=Response
300
```
"#,
    introduced_in: r#"23.10.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(true),
};

pub static DOC_ARRAYLAST_A51CD29E: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the last element in the source array for which a lambda `func(x [, y1, y2, ... yN])` returns true, otherwise it returns a default value.
"#,
    syntax: r#"array_last(func(x[, y1, ..., yN]), source[, cond1, ... , condN_arr])"#,
    arguments: r#"- `func(x[, y1, ..., yN])` — A lambda function which operates on elements of the source array (`x`) and condition arrays (`y`). [Lambda function](/reference/functions/regular-functions/overview#arrow-operator-and-lambda). - `source` — The source array to process. [`Array(T)`](/reference/data-types/array). - `[, cond1, ... , condN]` — Optional. N condition arrays providing additional arguments to the lambda function. [`Array(T)`](/reference/data-types/array)."#,
    parameters: r#""#,
    returned_value: r#"Returns the last element of the source array for which `func` is true, otherwise returns the default value of `T`."#,
    examples: r#"**Usage example**

```sql title=Query
SELECT array_last(x, y -> x=y, ['a', 'b', 'c'], ['a', 'b', 'c'])
```

```response title=Response
c
```

**No match**

```sql title=Query
SELECT array_first(x, y -> x=y, [0, 1, 2], [3, 3, 3]) AS res, toTypeName(res)
```

```response title=Response
0 UInt8
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(true),
};

pub static DOC_ARRAYLASTINDEX_24CC11D6: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the index of the last element in the source array for which `func(x[, y1, y2, ... yN])` returns true, otherwise it returns '0'."#,
    syntax: r#"array_last_index(func(x[, y1, ..., yN]), source_arr[, cond1_arr, ... , condN_arr])"#,
    arguments: r#"- `func(x[, y1, ..., yN])` — A lambda function which operates on elements of the source array (`x`) and condition arrays (`y`). [`Lambda function`](/reference/functions/regular-functions/overview#arrow-operator-and-lambda)
- `source_arr` — The source array to process. [`Array(T)`](/reference/data-types/array)
- `[, cond1_arr, ... , condN_arr]` — Optional. N condition arrays providing additional arguments to the lambda function. [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"Returns the index of the last element of the source array for which `func` is true, otherwise returns `0` [`UInt32`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT array_last_index(x, y -> x=y, ['a', 'b', 'c'], ['a', 'b', 'c']);
```

```response title=Response
3
```

**No match**

```sql title=Query
SELECT array_last_index(x, y -> x=y, ['a', 'b', 'c'], ['d', 'e', 'f']);
```

```response title=Response
0
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(true),
};

pub static DOC_ARRAYLASTORNULL_9AF06379: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the last element in the source array for which a lambda `func(x [, y1, y2, ... yN])` returns true, otherwise it returns `NULL`.
"#,
    syntax: r#"array_last_or_null(func(x[, y1, ..., yN]), source_arr[, cond1_arr, ... , condN_arr])"#,
    arguments: r#"- `func(x [, y1, ..., yN])` — A lambda function which operates on elements of the source array (`x`) and condition arrays (`y`). [Lambda function](/reference/functions/regular-functions/overview#arrow-operator-and-lambda). - `source_arr` — The source array to process. [`Array(T)`](/reference/data-types/array). - `[, cond1_arr, ... , condN_arr]` — Optional. N condition arrays providing additional arguments to the lambda function. [`Array(T)`](/reference/data-types/array)."#,
    parameters: r#""#,
    returned_value: r#"Returns the last element of the source array for which `λ` is not true, otherwise returns `NULL`."#,
    examples: r#"**Usage example**

```sql title=Query
SELECT array_last_or_null(x, y -> x=y, ['a', 'b', 'c'], ['a', 'b', 'c'])
```

```response title=Response
c
```

**No match**

```sql title=Query
SELECT array_last_or_null(x, y -> x=y, [0, 1, 2], [3, 3, 3]) AS res, toTypeName(res)
```

```response title=Response
NULL Nullable(UInt8)
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(true),
};

pub static DOC_ARRAYMAP_3432CB8E: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns an array obtained from the original arrays by applying a lambda function to each element."#,
    syntax: r#"array_map(func, arr)"#,
    arguments: r#"- `func` — A lambda function which operates on elements of the source array (`x`) and condition arrays (`y`). [`Lambda function`](/reference/functions/regular-functions/overview#arrow-operator-and-lambda)
- `arr` — N arrays to process. [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"Returns an array from the lambda results [`Array(T)`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT array_map(x -> (x + 2), [1, 2, 3]) as res;
```

```response title=Response
[3, 4, 5]
```

**Creating a tuple of elements from different arrays**

```sql title=Query
SELECT array_map((x, y) -> (x, y), [1, 2, 3], [4, 5, 6]) AS res
```

```response title=Response
[(1, 4),(2, 5),(3, 6)]
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(true),
};

pub static DOC_ARRAYMAX_08719440: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the maximum element in the source array.

If a lambda function `func` is specified, returns the maximum element of the lambda results.
"#,
    syntax: r#"array_max([func(x[, y1, ..., yN])], source_arr[, cond1_arr, ... , condN_arr])"#,
    arguments: r#"- `func(x[, y1, ..., yN])` — Optional. A lambda function which operates on elements of the source array (`x`) and condition arrays (`y`). [`Lambda function`](/reference/functions/regular-functions/overview#arrow-operator-and-lambda)
- `source_arr` — The source array to process. [`Array(T)`](/reference/data-types/array)
- `[, cond1_arr, ... , condN_arr]` — Optional. N condition arrays providing additional arguments to the lambda function. [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"Returns the maximum element in the source array, or the maximum element of the lambda results if provided."#,
    examples: r#"**Basic example**

```sql title=Query
SELECT array_max([5, 3, 2, 7]);
```

```response title=Response
7
```

**Usage with lambda function**

```sql title=Query
SELECT array_max(x, y -> x/y, [4, 8, 12, 16], [1, 2, 1, 2]);
```

```response title=Response
12
```
"#,
    introduced_in: r#"21.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(true),
};

pub static DOC_ARRAYMIN_BFE6C71D: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the minimum element in the source array.

If a lambda function `func` is specified, returns the minimum element of the lambda results.
"#,
    syntax: r#"array_min([func(x[, y1, ..., yN])], source_arr[, cond1_arr, ... , condN_arr])"#,
    arguments: r#"- `func(x[, y1, ..., yN])` — Optional. A lambda function which operates on elements of the source array (`x`) and condition arrays (`y`). [`Lambda function`](/reference/functions/regular-functions/overview#arrow-operator-and-lambda)
- `source_arr` — The source array to process. [`Array(T)`](/reference/data-types/array)
- `cond1_arr, ...` — Optional. N condition arrays providing additional arguments to the lambda function. [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"Returns the minimum element in the source array, or the minimum element of the lambda results if provided."#,
    examples: r#"**Basic example**

```sql title=Query
SELECT array_min([5, 3, 2, 7]);
```

```response title=Response
2
```

**Usage with lambda function**

```sql title=Query
SELECT array_min(x, y -> x/y, [4, 8, 12, 16], [1, 2, 1, 2]);
```

```response title=Response
4
```
"#,
    introduced_in: r#"21.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(true),
};

pub static DOC_ARRAYPRODUCT_EDC209F7: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the product of elements in the source array.

If a lambda function `func` is specified, returns the product of elements of the lambda results.
"#,
    syntax: r#"array_product([func(x[, y1, ..., yN])], source_arr[, cond1_arr, ... , condN_arr])"#,
    arguments: r#"- `func(x[, y1, ..., yN])` — Optional. A lambda function which operates on elements of the source array (`x`) and condition arrays (`y`). [`Lambda function`](/reference/functions/regular-functions/overview#arrow-operator-and-lambda)
- `source_arr` — The source array to process. [`Array(T)`](/reference/data-types/array)
- `[, cond1_arr, ... , condN_arr]` — Optional. N condition arrays providing additional arguments to the lambda function. [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"Returns the product of elements in the source array, or the product of elements of the lambda results if provided. [`Float64`](/reference/data-types/float)"#,
    examples: r#"**Basic example**

```sql title=Query
SELECT array_product([1, 2, 3, 4]);
```

```response title=Response
24
```

**Usage with lambda function**

```sql title=Query
SELECT array_product(x, y -> x+y, [2, 2], [2, 2]) AS res;
```

```response title=Response
16
```
"#,
    introduced_in: r#"21.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(true),
};

pub static DOC_ARRAYSUM_17AD0DF2: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the sum of elements in the source array.

If a lambda function `func` is specified, returns the sum of elements of the lambda results.
"#,
    syntax: r#"array_sum([func(x[, y1, ..., yN])], source_arr[, cond1_arr, ... , condN_arr])"#,
    arguments: r#"- `func(x[, y1, ..., yN])` — Optional. A lambda function which operates on elements of the source array (`x`) and condition arrays (`y`). [`Lambda function`](/reference/functions/regular-functions/overview#arrow-operator-and-lambda)
- `source_arr` — The source array to process. [`Array(T)`](/reference/data-types/array)
- `, cond1_arr, ... , condN_arr]` — Optional. N condition arrays providing additional arguments to the lambda function. [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"Returns the sum of elements in the source array, or the sum of elements of the lambda results if provided."#,
    examples: r#"**Basic example**

```sql title=Query
SELECT array_sum([1, 2, 3, 4]);
```

```response title=Response
10
```

**Usage with lambda function**

```sql title=Query
SELECT array_sum(x, y -> x+y, [1, 1, 1, 1], [1, 1, 1, 1]);
```

```response title=Response
8
```
"#,
    introduced_in: r#"21.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(true),
};

pub static DOC_ARRAYUNIQ_8F6D08AA: FunctionDocumentation = FunctionDocumentation {
    description: r#"
For a single argument passed, counts the number of different elements in the array.
For multiple arguments passed, it counts the number of different **tuples** made of elements at matching positions across multiple arrays.

For example `SELECT array_count_distinct([1,2], [3,4], [5,6])` will form the following tuples:
* Position 1: (1,3,5)
* Position 2: (2,4,6)

It will then count the number of unique tuples. In this case `2`.

All arrays passed must have the same length.

:::tip
If you want to get a list of unique items in an array, you can use `arrayReduce('groupUniqArray', arr)`.
:::"#,
    syntax: r#"array_count_distinct(arr1[, arr2, ..., arrN])"#,
    arguments: r#"- `arr1` — Array for which to count the number of unique elements. [`Array(T)`](/reference/data-types/array)
- `[, arr2, ..., arrN]` — Optional. Additional arrays used to count the number of unique tuples of elements at corresponding positions in multiple arrays. [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"For a single argument returns the number of unique
elements. For multiple arguments returns the number of unique tuples made from
elements at corresponding positions across the arrays.
 [`UInt32`](/reference/data-types/int-uint)"#,
    examples: r#"**Single argument**

```sql title=Query
SELECT array_count_distinct([1, 1, 2, 2])
```

```response title=Response
2
```

**Multiple argument**

```sql title=Query
SELECT array_count_distinct([1, 2, 3, 1], [4, 5, 6, 4])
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
