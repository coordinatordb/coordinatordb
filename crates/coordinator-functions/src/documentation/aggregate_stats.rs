/*! Embedded documentation for statistical, quantile, and regression aggregate functions. */

use super::FunctionDocumentation;

pub static DOC_CORR_69112766: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Calculates the [Pearson correlation coefficient](https://en.wikipedia.org/wiki/Pearson_correlation_coefficient):

$$
\frac{\Sigma{(x - \bar{x})(y - \bar{y})}}{\sqrt{\Sigma{(x - \bar{x})^2} * \Sigma{(y - \bar{y})^2}}}
$$

<br/>

:::note
This function uses a numerically unstable algorithm. If you need [numerical stability](https://en.wikipedia.org/wiki/Numerical_stability) in calculations, use the [`corrStable`](/reference/functions/aggregate-functions/corrStable) function. It is slower but provides a more accurate result.
:::
"#,
    syntax: r#"corr(x, y)"#,
    arguments: r#"- `x` — First variable. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)
- `y` — Second variable. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)"#,
    parameters: r#""#,
    returned_value: r#"Returns the Pearson correlation coefficient. [`Float64`](/reference/data-types/float)"#,
    examples: r#"**Basic correlation calculation**

```sql title=Query
DROP TABLE IF EXISTS series;
CREATE TABLE series
(
    i UInt32,
    x_value Float64,
    y_value Float64
)
ENGINE = MemoryStore;
INSERT INTO series(i, x_value, y_value) VALUES (1, 5.6, -4.4),(2, -9.6, 3),(3, -1.3, -4),(4, 5.3, 9.7),(5, 4.4, 0.037),(6, -8.6, -7.8),(7, 5.1, 9.3),(8, 7.9, -3.6),(9, -8.2, 0.62),(10, -3, 7.3);

SELECT corr(x_value, y_value)
FROM series
```

```response title=Response
┌─corr(x_value, y_value)─┐
│     0.1730265755453256 │
└────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_COVARPOP_8D4446A9: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Calculates the population covariance:

$$
\frac{\Sigma{(x - \bar{x})(y - \bar{y})}}{n}
$$

<br/>

:::note
This function uses a numerically unstable algorithm. If you need [numerical stability](https://en.wikipedia.org/wiki/Numerical_stability) in calculations, use the [`covarPopStable`](/reference/functions/aggregate-functions/covarPopStable) function. It works slower but provides a lower computational error.
:::
"#,
    syntax: r#"covarPop(x, y)"#,
    arguments: r#"- `x` — First variable. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal`](/reference/data-types/decimal)
- `y` — Second variable. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns the population covariance between `x` and `y`. [`Float64`](/reference/data-types/float)"#,
    examples: r#"**Basic population covariance calculation**

```sql title=Query
DROP TABLE IF EXISTS series;
CREATE TABLE series(i UInt32, x_value Float64, y_value Float64) ENGINE = MemoryStore;
INSERT INTO series(i, x_value, y_value) VALUES (1, 5.6, -4.4),(2, -9.6, 3),(3, -1.3, -4),(4, 5.3, 9.7),(5, 4.4, 0.037),(6, -8.6, -7.8),(7, 5.1, 9.3),(8, 7.9, -3.6),(9, -8.2, 0.62),(10, -3, 7.3);

SELECT covarPop(x_value, y_value)
FROM series
```

```response title=Response
┌─covarPop(x_value, y_value)─┐
│                   6.485648 │
└────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_COVARSAMP_19F0A50D: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Calculates the sample covariance:

$$
\frac{\Sigma{(x - \bar{x})(y - \bar{y})}}{n - 1}
$$

:::note
This function uses a numerically unstable algorithm. If you need [numerical stability](https://en.wikipedia.org/wiki/Numerical_stability) in calculations, use the [`covarSampStable`](/reference/functions/aggregate-functions/covarSampStable) function.
It works slower but provides a lower computational error.
:::
"#,
    syntax: r#"covarSamp(x, y)"#,
    arguments: r#"- `x` — First variable. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal`](/reference/data-types/decimal)
- `y` — Second variable. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns the sample covariance between `x` and `y`. For `n <= 1`, `nan` is returned. [`Float64`](/reference/data-types/float)"#,
    examples: r#"**Basic sample covariance calculation**

```sql title=Query
DROP TABLE IF EXISTS series;
CREATE TABLE series(i UInt32, x_value Float64, y_value Float64) ENGINE = MemoryStore;
INSERT INTO series(i, x_value, y_value) VALUES (1, 5.6,-4.4),(2, -9.6,3),(3, -1.3,-4),(4, 5.3,9.7),(5, 4.4,0.037),(6, -8.6,-7.8),(7, 5.1,9.3),(8, 7.9,-3.6),(9, -8.2,0.62),(10, -3,7.3);

SELECT covarSamp(x_value, y_value)
FROM series
```

```response title=Response
┌─covarSamp(x_value, y_value)─┐
│           7.206275555555556 │
└─────────────────────────────┘
```

**Single value returns NaN**

```sql title=Query
SELECT covarSamp(x_value, y_value)
FROM series LIMIT 1
```

```response title=Response
┌─covarSamp(x_value, y_value)─┐
│                         nan │
└─────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_MEDIAN_E90A5C14: FunctionDocumentation = FunctionDocumentation {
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

pub static DOC_MEDIANDETERMINISTIC_F5197FDF: FunctionDocumentation = FunctionDocumentation {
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

pub static DOC_MEDIANEXACTWEIGHTED_6438E773: FunctionDocumentation = FunctionDocumentation {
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

pub static DOC_MEDIANTDIGEST_DEF95BB5: FunctionDocumentation = FunctionDocumentation {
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

pub static DOC_MEDIANTDIGESTWEIGHTED_6C5C5520: FunctionDocumentation = FunctionDocumentation {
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

pub static DOC_MEDIANTIMING_D4C7B01B: FunctionDocumentation = FunctionDocumentation {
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

pub static DOC_MEDIANTIMINGWEIGHTED_00843DFD: FunctionDocumentation = FunctionDocumentation {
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

pub static DOC_QUANTILE_2494662B: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Computes an approximate [`quantile`](https://en.wikipedia.org/wiki/Quantile) of a numeric data sequence.

This function applies [reservoir sampling](https://en.wikipedia.org/wiki/Reservoir_sampling) with a reservoir size up to 8192 and a random number generator for sampling.
The result is non-deterministic.
To get an exact quantile, use the [`quantileExact`](/reference/functions/aggregate-functions/quantileExact#quantileExact) function.

When using multiple `quantile*` functions with different levels in a query, the internal states are not combined (that is, the query works less efficiently than it could).
In this case, use the [`quantiles`](/reference/functions/aggregate-functions/quantiles#quantiles) function.

Note that for an empty numeric sequence, `quantile` will return NaN, but its `quantile*` variants will return either NaN or a default value for the sequence type, depending on the variant.
"#,
    syntax: r#"quantile(level)(expr)"#,
    arguments: r#"- `expr` — Expression over the column values resulting in numeric data types, `Date`, `DateTime` or `DateTime64`. [`(U)Int*`](/reference/data-types/int-uint) or [`Int128`](/reference/data-types/int-uint) or [`UInt128`](/reference/data-types/int-uint) or [`Int256`](/reference/data-types/int-uint) or [`UInt256`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    parameters: r#"- `level` — Optional. Level of quantile. Constant floating-point number from 0 to 1. We recommend using a `level` value in the range of `[0.01, 0.99]`. Default value: 0.5. At `level=0.5` the function calculates median. [`Float`](/reference/data-types/float)"#,
    returned_value: r#"Approximate quantile of the specified level. Numeric arguments produce `Float64`, while `Decimal`, `Date`, `DateTime` and `DateTime64` arguments keep their input format. [`Float64`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    examples: r#"**Computing quantile**

```sql title=Query
CREATE TABLE t (val UInt32) ENGINE = MemoryStore;
INSERT INTO t VALUES (1), (1), (2), (3);

SELECT quantile(val) FROM t;
```

```response title=Response
┌─quantile(val)─┐
│           1.5 │
└───────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_QUANTILEDETERMINISTIC_070889DA: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Computes an approximate [quantile](https://en.wikipedia.org/wiki/Quantile) of a numeric data sequence.

This function applies [reservoir sampling](https://en.wikipedia.org/wiki/Reservoir_sampling) with a reservoir size up to 8192 and deterministic algorithm of sampling.
The result is deterministic.
To get an exact quantile, use the [`quantileExact`](/reference/functions/aggregate-functions/quantileExact#quantileExact) function.

When using multiple `quantile*` functions with different levels in a query, the internal states are not combined (that is, the query works less efficiently than it could).
In this case, use the [`quantiles`](/reference/functions/aggregate-functions/quantiles#quantiles) function.
"#,
    syntax: r#"quantileDeterministic(level)(expr, determinator)"#,
    arguments: r#"- `expr` — Expression over the column values resulting in numeric data types, `Date` or `DateTime`. [`(U)Int*`](/reference/data-types/int-uint) or [`Int128`](/reference/data-types/int-uint) or [`UInt128`](/reference/data-types/int-uint) or [`Int256`](/reference/data-types/int-uint) or [`UInt256`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime)
- `determinator` — Number whose hash is used instead of a random number generator in the reservoir sampling algorithm to make the result of sampling deterministic. As a determinator you can use any deterministic positive number, for example, a user id or an event id. If the same determinator value occurs too often, the function works incorrectly. [`UInt*`](/reference/data-types/int-uint)"#,
    parameters: r#"- `level` — Optional. Level of quantile. Constant floating-point number from 0 to 1. We recommend using a `level` value in the range of `[0.01, 0.99]`. Default value: 0.5. At `level=0.5` the function calculates median. [`Float*`](/reference/data-types/float)"#,
    returned_value: r#"Returns an approximate quantile of the specified level. [`Float64`](/reference/data-types/float) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime)"#,
    examples: r#"**Computing deterministic quantile**

```sql title=Query
CREATE TABLE t (val UInt32) ENGINE = MemoryStore;
INSERT INTO t VALUES (1), (1), (2), (3);

SELECT quantileDeterministic(val, 1) FROM t;
```

```response title=Response
┌─quantileDeterministic(val, 1)─┐
│                           1.5 │
└───────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_QUANTILEEXACT_2CCBC8A9: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Exactly computes the [quantile](https://en.wikipedia.org/wiki/Quantile) of a numeric data sequence.

To get exact value, all the passed values are combined into an array, which is then partially sorted.
Therefore, the function consumes `O(n)` memory, where `n` is a number of values that were passed.
However, for a small number of values, the function is very effective.

When using multiple `quantile*` functions with different levels in a query, the internal states are not combined (that is, the query works less efficiently than it could).
In this case, use the [`quantiles`](/reference/functions/aggregate-functions/quantiles#quantiles) function.
"#,
    syntax: r#"quantileExact(level)(expr)"#,
    arguments: r#"- `expr` — Expression over the column values resulting in numeric data types, `Date`, `DateTime` or `DateTime64`. [`(U)Int*`](/reference/data-types/int-uint) or [`Int128`](/reference/data-types/int-uint) or [`UInt128`](/reference/data-types/int-uint) or [`Int256`](/reference/data-types/int-uint) or [`UInt256`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    parameters: r#"- `level` — Optional. Level of quantile. Constant floating-point number from 0 to 1. We recommend using a `level` value in the range of `[0.01, 0.99]`. Default value: 0.5. At `level=0.5` the function calculates median. [`Float*`](/reference/data-types/float)"#,
    returned_value: r#"Quantile of the specified level. For numeric data types the output format will be the same as the input format. [`(U)Int*`](/reference/data-types/int-uint) or [`Int128`](/reference/data-types/int-uint) or [`UInt128`](/reference/data-types/int-uint) or [`Int256`](/reference/data-types/int-uint) or [`UInt256`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    examples: r#"**Computing exact quantile**

```sql title=Query
SELECT quantileExact(number) FROM numbers(10);
```

```response title=Response
┌─quantileExact(number)─┐
│                     5 │
└───────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_QUANTILEEXACTWEIGHTED_2FE5D8B6: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Exactly computes the [quantile](https://en.wikipedia.org/wiki/Quantile) of a numeric data sequence, taking into account the weight of each element.

To get the exact value, all the passed values are combined into an array, which is then partially sorted.
Each value is counted with its weight, as if it is present `weight` times.
A hash table is used in the algorithm.
Because of this, if the passed values are frequently repeated, the function consumes less RAM than [`quantileExact`](/reference/functions/aggregate-functions/quantileExact#quantileExact).
You can use this function instead of `quantileExact` and specify the weight 1.

When using multiple `quantile*` functions with different levels in a query, the internal states are not combined (that is, the query works less efficiently than it could).
In this case, use the [quantiles](/reference/functions/aggregate-functions/quantiles#quantiles) function.
"#,
    syntax: r#"quantileExactWeighted(level)(expr, weight)"#,
    arguments: r#"- `expr` — Expression over the column values resulting in numeric data types, `Date`, `DateTime` or `DateTime64`. [`(U)Int*`](/reference/data-types/int-uint) or [`Int128`](/reference/data-types/int-uint) or [`UInt128`](/reference/data-types/int-uint) or [`Int256`](/reference/data-types/int-uint) or [`UInt256`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)
- `weight` — Column with weights of sequence members. Weight is a number of value occurrences. [`UInt*`](/reference/data-types/int-uint)"#,
    parameters: r#"- `level` — Optional. Level of quantile. Constant floating-point number from 0 to 1. We recommend using a `level` value in the range of `[0.01, 0.99]`. Default value: 0.5. At `level=0.5` the function calculates median. [`Float*`](/reference/data-types/float)"#,
    returned_value: r#"Quantile of the specified level. For numeric data types the output format matches the input format. [`(U)Int*`](/reference/data-types/int-uint) or [`Int128`](/reference/data-types/int-uint) or [`UInt128`](/reference/data-types/int-uint) or [`Int256`](/reference/data-types/int-uint) or [`UInt256`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    examples: r#"**Computing exact weighted quantile**

```sql title=Query
CREATE TABLE t (
    n Int32,
    val Int32
) ENGINE = MemoryStore;

-- Insert the sample data
INSERT INTO t VALUES
(0, 3),
(1, 2),
(2, 1),
(5, 4);

SELECT quantileExactWeighted(n, val) FROM t;
```

```response title=Response
┌─quantileExactWeighted(n, val)─┐
│                             1 │
└───────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_QUANTILES_6ED55BC8: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Computes multiple approximate [quantiles](https://en.wikipedia.org/wiki/Quantile) of a numeric data sequence at different levels simultaneously.

This function applies [reservoir sampling](https://en.wikipedia.org/wiki/Reservoir_sampling) with a reservoir size up to 8192 and a random number generator for sampling.
The result is non-deterministic.

Using `quantiles` is more efficient than calling multiple individual `quantile` functions when you need multiple quantile values, as all quantiles are calculated in a single pass through the data.
"#,
    syntax: r#"quantiles(level1, level2, ...)(expr)"#,
    arguments: r#"- `expr` — Expression over the column values resulting in numeric data types, `Date`, `DateTime` or `DateTime64`. [`(U)Int*`](/reference/data-types/int-uint) or [`Int128`](/reference/data-types/int-uint) or [`UInt128`](/reference/data-types/int-uint) or [`Int256`](/reference/data-types/int-uint) or [`UInt256`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    parameters: r#"- `level` — Levels of quantiles. One or more constant floating-point numbers from 0 to 1. We recommend using `level` values in the range of `[0.01, 0.99]`. [`Float*`](/reference/data-types/float)"#,
    returned_value: r#"Array of approximate quantiles of the specified levels in the same order as the levels were specified. Numeric arguments produce `Float64`, while `Decimal`, `Date`, `DateTime` and `DateTime64` arguments keep their input format. [`Array(Float64)`](/reference/data-types/array) or [`Array(Decimal*)`](/reference/data-types/array) or [`Array(Date)`](/reference/data-types/array) or [`Array(DateTime)`](/reference/data-types/array) or [`Array(DateTime64)`](/reference/data-types/array)"#,
    examples: r#"**Computing multiple quantiles efficiently**

```sql title=Query
CREATE TABLE t (val UInt32) ENGINE = MemoryStore;
INSERT INTO t VALUES (1), (1), (2), (3), (4), (5), (6), (7), (8), (9), (10);

SELECT quantiles(0.25, 0.5, 0.75, 0.9)(val) FROM t;
```

```response title=Response
┌─quantiles(0.25, 0.5, 0.75, 0.9)(val)─┐
│ [3, 5.5, 8, 9.5]                     │
└──────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_QUANTILESDETERMINISTIC_77641A16: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Computes multiple approximate [quantiles](https://en.wikipedia.org/wiki/Quantile) of a numeric data sequence at different levels simultaneously, using deterministic reservoir sampling.

This function is equivalent to [`quantileDeterministic`](/reference/functions/aggregate-functions/quantileDeterministic) but allows computing multiple quantile levels in a single pass, which is more efficient than calling individual quantile functions.
"#,
    syntax: r#"quantilesDeterministic(level1, level2, ...)(expr, determinator)"#,
    arguments: r#"- `expr` — Expression over the column values resulting in numeric data types, `Date` or `DateTime`. [`(U)Int*`](/reference/data-types/int-uint) or [`Int128`](/reference/data-types/int-uint) or [`UInt128`](/reference/data-types/int-uint) or [`Int256`](/reference/data-types/int-uint) or [`UInt256`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime)
- `determinator` — Number whose hash is used instead of a random number generator in the reservoir sampling algorithm to make the result of sampling deterministic. [`UInt*`](/reference/data-types/int-uint)"#,
    parameters: r#"- `level` — Levels of quantiles. One or more constant floating-point numbers from 0 to 1. We recommend using `level` values in the range of `[0.01, 0.99]`. [`Float*`](/reference/data-types/float)"#,
    returned_value: r#"Array of approximate quantiles of the specified levels in the same order as the levels were specified. [`Array(Float64)`](/reference/data-types/array) or [`Array(Date)`](/reference/data-types/array) or [`Array(DateTime)`](/reference/data-types/array)"#,
    examples: r#"**Computing multiple deterministic quantiles**

```sql title=Query
SELECT quantilesDeterministic(0.25, 0.5, 0.75)(number, number) FROM numbers(10)
```

```response title=Response
┌─quantilesDeterministic(0.25, 0.5, 0.75)(number, number)─┐
│ [2.25,4.5,6.75]                                         │
└─────────────────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_QUANTILESEXACT_9765530A: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Exactly computes multiple [quantiles](https://en.wikipedia.org/wiki/Quantile) of a numeric data sequence at different levels simultaneously.

This function is equivalent to [`quantileExact`](/reference/functions/aggregate-functions/quantileExact) but allows computing multiple quantile levels in a single pass, which is more efficient than calling individual quantile functions.

To get exact values, all the passed values are combined into an array, which is then partially sorted. Therefore, the function consumes `O(n)` memory, where `n` is the number of values passed.
"#,
    syntax: r#"quantilesExact(level1, level2, ...)(expr)"#,
    arguments: r#"- `expr` — Expression over the column values resulting in numeric data types, `Date`, `DateTime` or `DateTime64`. [`(U)Int*`](/reference/data-types/int-uint) or [`Int128`](/reference/data-types/int-uint) or [`UInt128`](/reference/data-types/int-uint) or [`Int256`](/reference/data-types/int-uint) or [`UInt256`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    parameters: r#"- `level` — Levels of quantiles. One or more constant floating-point numbers from 0 to 1. We recommend using `level` values in the range of `[0.01, 0.99]`. [`Float*`](/reference/data-types/float)"#,
    returned_value: r#"Array of quantiles of the specified levels in the same order as the levels were specified. For numeric data types the output format matches the input format. [`Array((U)Int*)`](/reference/data-types/array) or [`Array(Int128)`](/reference/data-types/array) or [`Array(UInt128)`](/reference/data-types/array) or [`Array(Int256)`](/reference/data-types/array) or [`Array(UInt256)`](/reference/data-types/array) or [`Array(Float*)`](/reference/data-types/array) or [`Array(Decimal*)`](/reference/data-types/array) or [`Array(Date)`](/reference/data-types/array) or [`Array(DateTime)`](/reference/data-types/array) or [`Array(DateTime64)`](/reference/data-types/array)"#,
    examples: r#"**Computing multiple exact quantiles**

```sql title=Query
SELECT quantilesExact(0.25, 0.5, 0.75)(number) FROM numbers(10)
```

```response title=Response
┌─quantilesExact(0.25, 0.5, 0.75)(number)─┐
│ [2,5,7]                                 │
└─────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_QUANTILESEXACTWEIGHTED_2FAF5505: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Exactly computes multiple [quantiles](https://en.wikipedia.org/wiki/Quantile) of a numeric data sequence at different levels simultaneously, taking into account the weight of each element.

This function is equivalent to [`quantileExactWeighted`](/reference/functions/aggregate-functions/quantileExactWeighted) but allows computing multiple quantile levels in a single pass, which is more efficient than calling individual quantile functions.
"#,
    syntax: r#"quantilesExactWeighted(level1, level2, ...)(expr, weight)"#,
    arguments: r#"- `expr` — Expression over the column values resulting in numeric data types, `Date`, `DateTime` or `DateTime64`. [`(U)Int*`](/reference/data-types/int-uint) or [`Int128`](/reference/data-types/int-uint) or [`UInt128`](/reference/data-types/int-uint) or [`Int256`](/reference/data-types/int-uint) or [`UInt256`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)
- `weight` — Column with weights of sequence members. Weight is a number of value occurrences. [`UInt*`](/reference/data-types/int-uint)"#,
    parameters: r#"- `level` — Levels of quantiles. One or more constant floating-point numbers from 0 to 1. We recommend using `level` values in the range of `[0.01, 0.99]`. [`Float*`](/reference/data-types/float)"#,
    returned_value: r#"Array of quantiles of the specified levels in the same order as the levels were specified. For numeric data types the output format matches the input format. [`Array((U)Int*)`](/reference/data-types/array) or [`Array(Int128)`](/reference/data-types/array) or [`Array(UInt128)`](/reference/data-types/array) or [`Array(Int256)`](/reference/data-types/array) or [`Array(UInt256)`](/reference/data-types/array) or [`Array(Float*)`](/reference/data-types/array) or [`Array(Decimal*)`](/reference/data-types/array) or [`Array(Date)`](/reference/data-types/array) or [`Array(DateTime)`](/reference/data-types/array) or [`Array(DateTime64)`](/reference/data-types/array)"#,
    examples: r#"**Computing multiple exact weighted quantiles**

```sql title=Query
SELECT quantilesExactWeighted(0.25, 0.5, 0.75)(number, 1) FROM numbers(10)
```

```response title=Response
┌─quantilesExactWeighted(0.25, 0.5, 0.75)(number, 1)─┐
│ [2,4,7]                                            │
└────────────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_QUANTILESTDIGEST_694B1044: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Computes multiple approximate [quantiles](https://en.wikipedia.org/wiki/Quantile) of a numeric data sequence at different levels simultaneously using the [t-digest](https://github.com/tdunning/t-digest/blob/master/docs/t-digest-paper/histo.pdf) algorithm.

This function is equivalent to [`quantileTDigest`](/reference/functions/aggregate-functions/quantileTDigest) but allows computing multiple quantile levels in a single pass, which is more efficient than calling individual quantile functions.

Memory consumption is `ln(n)`, where `n` is a number of values. The result depends on the order of running the query, and is nondeterministic.

The performance of the function is lower than performance of [`quantiles`](/reference/functions/aggregate-functions/quantiles) or [`quantilesTiming`](/reference/functions/aggregate-functions/quantilesTiming). In terms of the ratio of State size to precision, this function is much better than `quantiles`.
"#,
    syntax: r#"quantilesTDigest(level1, level2, ...)(expr)"#,
    arguments: r#"- `expr` — Expression over the column values resulting in numeric data types, `Date` or `DateTime`. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime)"#,
    parameters: r#"- `level` — Levels of quantiles. One or more constant floating-point numbers from 0 to 1. We recommend using `level` values in the range of `[0.01, 0.99]`. [`Float*`](/reference/data-types/float)"#,
    returned_value: r#"Array of approximate quantiles of the specified levels in the same order as the levels were specified. For `Date` and `DateTime` inputs the output format matches the input format. [`Array(Float32)`](/reference/data-types/array) or [`Array(Date)`](/reference/data-types/array) or [`Array(DateTime)`](/reference/data-types/array)"#,
    examples: r#"**Computing multiple quantiles with t-digest**

```sql title=Query
SELECT quantilesTDigest(0.25, 0.5, 0.75)(number) FROM numbers(100);
```

```response title=Response
┌─quantilesTDigest(0.25, 0.5, 0.75)(number)─┐
│ [24.75,49.5,74.25]                        │
└───────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_QUANTILESTDIGESTWEIGHTED_52C2A1EC: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Computes multiple approximate [quantiles](https://en.wikipedia.org/wiki/Quantile) of a numeric data sequence at different levels simultaneously using the [t-digest](https://github.com/tdunning/t-digest/blob/master/docs/t-digest-paper/histo.pdf) algorithm.
The function takes into account the weight of each sequence member.

This function is equivalent to [`quantileTDigestWeighted`](/reference/functions/aggregate-functions/quantileTDigestWeighted) but allows computing multiple quantile levels in a single pass, which is more efficient than calling individual quantile functions.

The maximum error is 1%. Memory consumption is `ln(n)`, where `n` is a number of values.

The performance of the function is lower than performance of [`quantiles`](/reference/functions/aggregate-functions/quantiles) or [`quantilesTiming`](/reference/functions/aggregate-functions/quantilesTiming).
In terms of the ratio of State size to precision, this function is much better than `quantiles`.

The result depends on the order of running the query, and is nondeterministic.

:::note
Using `quantilesTDigestWeighted` [is not recommended for tiny data sets](https://github.com/tdunning/t-digest/issues/167#issuecomment-828650275) and can lead to significant error.
In this case, consider possibility of using [`quantilesTDigest`](/reference/functions/aggregate-functions/quantilesTDigest) instead.
:::
"#,
    syntax: r#"quantilesTDigestWeighted(level1, level2, ...)(expr, weight)"#,
    arguments: r#"- `expr` — Expression over the column values resulting in numeric data types, `Date` or `DateTime`. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime)
- `weight` — Column with weights of sequence elements. Weight is a number of value occurrences. [`UInt*`](/reference/data-types/int-uint)"#,
    parameters: r#"- `level` — Levels of quantiles. One or more constant floating-point numbers from 0 to 1. We recommend using `level` values in the range of `[0.01, 0.99]`. [`Float*`](/reference/data-types/float)"#,
    returned_value: r#"Array of approximate quantiles of the specified levels in the same order as the levels were specified. For `Date` and `DateTime` inputs the output format matches the input format. [`Array(Float32)`](/reference/data-types/array) or [`Array(Date)`](/reference/data-types/array) or [`Array(DateTime)`](/reference/data-types/array)"#,
    examples: r#"**Computing multiple weighted quantiles with t-digest**

```sql title=Query
SELECT quantilesTDigestWeighted(0.25, 0.5, 0.75)(number, 1) FROM numbers(100);
```

```response title=Response
┌─quantilesTDigestWeighted(0.25, 0.5, 0.75)(number, 1)──┐
│ [24.75,49.5,74.25]                                    │
└───────────────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_QUANTILESTIMING_EEB27C7C: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Computes multiple [quantiles](https://en.wikipedia.org/wiki/Quantile) of a numeric data sequence at different levels simultaneously with determined precision.

This function is equivalent to [`quantileTiming`](/reference/functions/aggregate-functions/quantileTiming) but allows computing multiple quantile levels in a single pass, which is more efficient than calling individual quantile functions.

The result is deterministic (it does not depend on the query processing order). The function is optimized for working with sequences which describe distributions like loading web pages times or backend response times.

**Accuracy**

The calculation is accurate if:

- Total number of values does not exceed 5670.
- Total number of values exceeds 5670, but the page loading time is less than 1024ms.

Otherwise, the result of the calculation is rounded to the nearest multiple of 16 ms.

:::note
For calculating page loading time quantiles, this function is more effective and accurate than [`quantiles`](/reference/functions/aggregate-functions/quantiles).
:::
"#,
    syntax: r#"quantilesTiming(level1, level2, ...)(expr)"#,
    arguments: r#"- `expr` — Expression over the column values resulting in numeric data types, `Date` or `DateTime`. If negative values are passed to the function, the behavior is undefined. If the value is greater than 30,000 (a page loading time of more than 30 seconds), it is assumed to be 30,000. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime)"#,
    parameters: r#"- `level` — Levels of quantiles. One or more constant floating-point numbers from 0 to 1. We recommend using `level` values in the range of `[0.01, 0.99]`. [`Float*`](/reference/data-types/float)"#,
    returned_value: r#"Array of quantiles of the specified levels in the same order as the levels were specified. [`Array(Float32)`](/reference/data-types/array)"#,
    examples: r#"**Computing multiple timing quantiles**

```sql title=Query
CREATE TABLE t (response_time UInt32) ENGINE = MemoryStore;
INSERT INTO t VALUES (72), (112), (126), (145), (104), (242), (313), (168), (108);

SELECT quantilesTiming(0.25, 0.5, 0.75)(response_time) FROM t;
```

```response title=Response
┌─quantilesTiming(0.25, 0.5, 0.75)(response_time)─┐
│ [108,126,168]                                   │
└─────────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_QUANTILESTIMINGWEIGHTED_049184E0: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Computes multiple [quantiles](https://en.wikipedia.org/wiki/Quantile) of a numeric data sequence at different levels simultaneously with determined precision, taking into account the weight of each sequence member.

This function is equivalent to [`quantileTimingWeighted`](/reference/functions/aggregate-functions/quantileTimingWeighted) but allows computing multiple quantile levels in a single pass, which is more efficient than calling individual quantile functions.

The result is deterministic (it does not depend on the query processing order). The function is optimized for working with sequences which describe distributions like loading web pages times or backend response times.

**Accuracy**

The calculation is accurate if:

- Total number of values does not exceed 5670.
- Total number of values exceeds 5670, but the page loading time is less than 1024ms.

Otherwise, the result of the calculation is rounded to the nearest multiple of 16 ms.

:::note
For calculating page loading time quantiles, this function is more effective and accurate than [`quantiles`](/reference/functions/aggregate-functions/quantiles).
:::
"#,
    syntax: r#"quantilesTimingWeighted(level1, level2, ...)(expr, weight)"#,
    arguments: r#"- `expr` — Expression over the column values resulting in numeric data types, `Date` or `DateTime`. If negative values are passed to the function, the behavior is undefined. If the value is greater than 30,000 (a page loading time of more than 30 seconds), it is assumed to be 30,000. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime)
- `weight` — Column with weights of sequence elements. Weight is a number of value occurrences. [`UInt*`](/reference/data-types/int-uint)"#,
    parameters: r#"- `level` — Levels of quantiles. One or more constant floating-point numbers from 0 to 1. We recommend using `level` values in the range of `[0.01, 0.99]`. [`Float*`](/reference/data-types/float)"#,
    returned_value: r#"Array of quantiles of the specified levels in the same order as the levels were specified. [`Array(Float32)`](/reference/data-types/array)"#,
    examples: r#"**Computing multiple weighted timing quantiles**

```sql title=Query
SELECT quantilesTimingWeighted(0.5, 0.99)(response_time, weight) FROM t;
```

```response title=Response
┌─quantilesTimingWeighted(0.5, 0.99)(response_time, weight)─┐
│ [112, 162]                                                │
└───────────────────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_QUANTILETDIGEST_444CF2FC: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Computes an approximate [quantile](https://en.wikipedia.org/wiki/Quantile) of a numeric data sequence using the [t-digest](https://github.com/tdunning/t-digest/blob/master/docs/t-digest-paper/histo.pdf) algorithm.

Memory consumption is `ln(n)`, where `n` is a number of values. The result depends on the order of running the query, and is nondeterministic.

The performance of the function is lower than performance of [`quantile`](/reference/functions/aggregate-functions/quantile) or [`quantileTiming`](/reference/functions/aggregate-functions/quantileTiming). In terms of the ratio of State size to precision, this function is much better than `quantile`.

When using multiple `quantile*` functions with different levels in a query, the internal states are not combined (that is, the query works less efficiently than it could). In this case, use the [`quantiles`](/reference/functions/aggregate-functions/quantiles#quantiles) function.
"#,
    syntax: r#"quantileTDigest(level)(expr)"#,
    arguments: r#"- `expr` — Expression over the column values resulting in numeric data types, `Date` or `DateTime`. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime)"#,
    parameters: r#"- `level` — Optional. Level of quantile. Constant floating-point number from 0 to 1. We recommend using a `level` value in the range of `[0.01, 0.99]`. Default value: 0.5. At `level=0.5` the function calculates median. [`Float*`](/reference/data-types/float)"#,
    returned_value: r#"Approximate quantile of the specified level. For `Date` and `DateTime` inputs the output format matches the input format. [`Float32`](/reference/data-types/float) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime)"#,
    examples: r#"**Computing quantile with t-digest**

```sql title=Query
SELECT quantileTDigest(number) FROM numbers(10);
```

```response title=Response
┌─quantileTDigest(number)─┐
│                     4.5 │
└─────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_QUANTILETDIGESTWEIGHTED_34E1A06C: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Computes an approximate [quantile](https://en.wikipedia.org/wiki/Quantile) of a numeric data sequence using the [t-digest](https://github.com/tdunning/t-digest/blob/master/docs/t-digest-paper/histo.pdf) algorithm.
The function takes into account the weight of each sequence member.

The maximum error is 1%.
Memory consumption is `ln(n)`, where `n` is a number of values.

The performance of the function is lower than performance of [`quantile`](/reference/functions/aggregate-functions/quantile) or [`quantileTiming`](/reference/functions/aggregate-functions/quantileTiming).
In terms of the ratio of State size to precision, this function is much better than `quantile`.

The result depends on the order of running the query, and is nondeterministic.

When using multiple `quantile*` functions with different levels in a query, the internal states are not combined (that is, the query works less efficiently than it could).
In this case, use the [`quantiles`](/reference/functions/aggregate-functions/quantiles#quantiles) function.

:::note
Using `quantileTDigestWeighted` [is not recommended for tiny data sets](https://github.com/tdunning/t-digest/issues/167#issuecomment-828650275) and can lead to significant error.
In this case, consider possibility of using [`quantileTDigest`](/reference/functions/aggregate-functions/quantileTDigest) instead.
:::
"#,
    syntax: r#"quantileTDigestWeighted(level)(expr, weight)"#,
    arguments: r#"- `expr` — Expression over the column values resulting in numeric data types, `Date` or `DateTime`. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime)
- `weight` — Column with weights of sequence elements. Weight is a number of value occurrences. [`UInt*`](/reference/data-types/int-uint)"#,
    parameters: r#"- `level` — Optional. Level of quantile. Constant floating-point number from 0 to 1. We recommend using a `level` value in the range of `[0.01, 0.99]`. Default value: 0.5. At `level=0.5` the function calculates median. [`Float*`](/reference/data-types/float)"#,
    returned_value: r#"Approximate quantile of the specified level. For `Date` and `DateTime` inputs the output format matches the input format. [`Float32`](/reference/data-types/float) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime)"#,
    examples: r#"**Computing weighted quantile with t-digest**

```sql title=Query
SELECT quantileTDigestWeighted(number, 1) FROM numbers(10);
```

```response title=Response
┌─quantileTDigestWeighted(number, 1)─┐
│                                4.5 │
└────────────────────────────────────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_QUANTILETIMING_4AE9DF4F: FunctionDocumentation = FunctionDocumentation {
    description: r#"
With the determined precision computes the [quantile](https://en.wikipedia.org/wiki/Quantile) of a numeric data sequence.

The result is deterministic (it does not depend on the query processing order).
The function is optimized for working with sequences which describe distributions like loading web pages times or backend response times.

When using multiple `quantile*` functions with different levels in a query, the internal states are not combined (that is, the query works less efficiently than it could).
In this case, use the [`quantiles`](/reference/functions/aggregate-functions/quantiles#quantiles) function.

**Accuracy**

The calculation is accurate if:

- Total number of values does not exceed 5670.
- Total number of values exceeds 5670, but the page loading time is less than 1024ms.

Otherwise, the result of the calculation is rounded to the nearest multiple of 16 ms.

:::note
For calculating page loading time quantiles, this function is more effective and accurate than [`quantile`](/reference/functions/aggregate-functions/quantile).
:::

:::note
If no values are passed to the function (when using `quantileTimingIf`), [NaN](/reference/data-types/float#nan-and-inf) is returned. The purpose of this is to differentiate these cases from cases that result in zero. See [ORDER BY clause](/reference/statements/select/order-by) for notes on sorting `NaN` values.
:::
"#,
    syntax: r#"quantileTiming(level)(expr)"#,
    arguments: r#"- `expr` — Expression over the column values resulting in numeric data types, `Date` or `DateTime`. If negative values are passed to the function, the behavior is undefined. If the value is greater than 30,000 (a page loading time of more than 30 seconds), it is assumed to be 30,000. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime)"#,
    parameters: r#"- `level` — Optional. Level of quantile. Constant floating-point number from 0 to 1. We recommend using a `level` value in the range of `[0.01, 0.99]`. Default value: 0.5. At `level=0.5` the function calculates median. [`Float*`](/reference/data-types/float)"#,
    returned_value: r#"Quantile of the specified level. If no values are passed to the function (when using `quantileTimingIf`), NaN is returned. The purpose of this is to differentiate these cases from cases that result in zero. [`Float32`](/reference/data-types/float)"#,
    examples: r#"**Computing timing quantile**

```sql title=Query
CREATE TABLE t (response_time UInt32) ENGINE = MemoryStore;
INSERT INTO t VALUES (72), (112), (126), (145), (104), (242), (313), (168), (108);

SELECT quantileTiming(response_time) FROM t;
```

```response title=Response
┌─quantileTiming(response_time)─┐
│                           126 │
└───────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_QUANTILETIMINGWEIGHTED_847FD891: FunctionDocumentation = FunctionDocumentation {
    description: r#"
With the determined precision computes the [quantile](https://en.wikipedia.org/wiki/Quantile) of a numeric data sequence according to the weight of each sequence member.

The result is deterministic (it does not depend on the query processing order). The function is optimized for working with sequences which describe distributions like loading web pages times or backend response times.

When using multiple `quantile*` functions with different levels in a query, the internal states are not combined (that is, the query works less efficiently than it could). In this case, use the [`quantiles`](/reference/functions/aggregate-functions/quantiles#quantiles) function.

**Accuracy**

The calculation is accurate if:

- Total number of values does not exceed 5670.
- Total number of values exceeds 5670, but the page loading time is less than 1024ms.

Otherwise, the result of the calculation is rounded to the nearest multiple of 16 ms.

:::note
For calculating page loading time quantiles, this function is more effective and accurate than [`quantile`](/reference/functions/aggregate-functions/quantile).
:::

:::note
If no values are passed to the function (when using `quantileTimingIf`), [NaN](/reference/data-types/float#nan-and-inf) is returned. The purpose of this is to differentiate these cases from cases that result in zero. See [ORDER BY clause](/reference/statements/select/order-by) for notes on sorting `NaN` values.
:::
"#,
    syntax: r#"quantileTimingWeighted(level)(expr, weight)"#,
    arguments: r#"- `expr` — Expression over the column values resulting in numeric data types, `Date` or `DateTime`. If negative values are passed to the function, the behavior is undefined. If the value is greater than 30,000 (a page loading time of more than 30 seconds), it is assumed to be 30,000. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime)
- `weight` — Column with weights of sequence elements. Weight is a number of value occurrences. [`UInt*`](/reference/data-types/int-uint)"#,
    parameters: r#"- `level` — Optional. Level of quantile. Constant floating-point number from 0 to 1. We recommend using a `level` value in the range of `[0.01, 0.99]`. Default value: 0.5. At `level=0.5` the function calculates median. [`Float*`](/reference/data-types/float)"#,
    returned_value: r#"Quantile of the specified level. [`Float32`](/reference/data-types/float)"#,
    examples: r#"**Computing weighted timing quantile**

```sql title=Query
CREATE TABLE t (response_time UInt32, weight UInt32) ENGINE = MemoryStore;
INSERT INTO t VALUES (68, 1), (104, 2), (112, 3), (126, 2), (138, 1), (162, 1);

SELECT quantileTimingWeighted(response_time, weight) FROM t;
```

```response title=Response
┌─quantileTimingWeighted(response_time, weight)─┐
│                                           112 │
└───────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_STDDEVPOP_F6E0683D: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the population standard deviation of a numeric data sequence.
The result is equal to the square root of [`varPop`](/reference/functions/aggregate-functions/varPop).

:::note
This function uses a numerically unstable algorithm. If you need [numerical stability](https://en.wikipedia.org/wiki/Numerical_stability) in calculations, use the [`stddevPopStable`](/reference/functions/aggregate-functions/stddevPopStable) function. It works slower but provides a lower computational error.
:::
"#,
    syntax: r#"stddevPop(x)"#,
    arguments: r#"- `x` — Population of values to find the standard deviation of. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns the square root of population variance of `x`. [`Float64`](/reference/data-types/float)"#,
    examples: r#"**Computing population standard deviation**

```sql title=Query
CREATE TABLE test_data (population UInt8) ENGINE = Log;
INSERT INTO test_data VALUES (3),(3),(3),(4),(4),(5),(5),(7),(11),(15);

SELECT stddevPop(population) AS stddev FROM test_data;
```

```response title=Response
┌────────────stddev─┐
│ 3.794733192202055 │
└───────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_STDDEVSAMP_F942ECB3: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the sample standard deviation of a numeric data sequence.
The result is equal to the square root of [`varSamp`](/reference/functions/aggregate-functions/varSamp).

:::note
This function uses a numerically unstable algorithm.
If you need [numerical stability](https://en.wikipedia.org/wiki/Numerical_stability) in calculations, use the [`stddevSampStable`](/reference/functions/aggregate-functions/stddevSampStable) function. It works slower but provides a lower computational error.
:::
"#,
    syntax: r#"stddevSamp(x)"#,
    arguments: r#"- `x` — Values for which to find the square root of sample variance. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns the square root of sample variance of `x`. [`Float64`](/reference/data-types/float)"#,
    examples: r#"**Computing sample standard deviation**

```sql title=Query
DROP TABLE IF EXISTS test_data;
CREATE TABLE test_data
(
    population UInt8,
)
ENGINE = Log;

INSERT INTO test_data VALUES (3),(3),(3),(4),(4),(5),(5),(7),(11),(15);

SELECT
    stddevSamp(population)
FROM test_data;
```

```response title=Response
┌─stddevSamp(population)─┐
│                      4 │
└────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_VARPOP_E5527727: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Calculates the population variance.

The population variance is calculated using the formula:

$$
\frac{\Sigma{(x - \bar{x})^2}}{n}
$$

<br/>

Where:
- $x$ is each value in the population
- $\bar{x}$ is the population mean
- $n$ is the population size

:::note
This function uses a numerically unstable algorithm. If you need [numerical stability](https://en.wikipedia.org/wiki/Numerical_stability) in calculations, use the [`varPopStable`](/reference/functions/aggregate-functions/varPopStable) function. It works slower but provides a lower computational error.
:::
"#,
    syntax: r#"varPop(x)"#,
    arguments: r#"- `x` — Population of values to find the population variance of. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns the population variance of `x`. [`Float64`](/reference/data-types/float)"#,
    examples: r#"**Computing population variance**

```sql title=Query
DROP TABLE IF EXISTS test_data;
CREATE TABLE test_data
(
    x UInt8,
)
ENGINE = MemoryStore;

INSERT INTO test_data VALUES (3), (3), (3), (4), (4), (5), (5), (7), (11), (15);

SELECT
    varPop(x) AS var_pop
FROM test_data;
```

```response title=Response
┌─var_pop─┐
│    14.4 │
└─────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_VARSAMP_66ABE149: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Calculate the sample variance of a data set.

The sample variance is calculated using the formula:

$$
\frac{\Sigma{(x - \bar{x})^2}}{n-1}
$$

<br/>

Where:
- $x$ is each individual data point in the data set
- $\bar{x}$ is the arithmetic mean of the data set
- $n$ is the number of data points in the data set

The function assumes that the input data set represents a sample from a larger population. If you want to calculate the variance of the entire population (when you have the complete data set), you should use [`varPop`](/reference/functions/aggregate-functions/varPop) instead.

:::note
This function uses a numerically unstable algorithm. If you need [numerical stability](https://en.wikipedia.org/wiki/Numerical_stability) in calculations, use the [`varSampStable`](/reference/functions/aggregate-functions/varSampStable) function. It works slower but provides a lower computational error.
:::
"#,
    syntax: r#"varSamp(x)"#,
    arguments: r#"- `x` — The population for which you want to calculate the sample variance. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns the sample variance of the input data set `x`. [`Float64`](/reference/data-types/float)"#,
    examples: r#"**Computing sample variance**

```sql title=Query
DROP TABLE IF EXISTS test_data;
CREATE TABLE test_data
(
    x Float64
)
ENGINE = MemoryStore;

INSERT INTO test_data VALUES (10.5), (12.3), (9.8), (11.2), (10.7);

SELECT round(varSamp(x),3) AS var_samp FROM test_data;
```

```response title=Response
┌─var_samp─┐
│    0.865 │
└──────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_PERCENTILE_CONT: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes a continuous interpolated percentile over a group ordered by WITHIN GROUP (ORDER BY expr)."#,
    syntax: r#"percentile_cont(fraction) WITHIN GROUP (ORDER BY expr [ASC | DESC])"#,
    arguments: r#"- `fraction` — Constant number in `[0, 1]`."#,
    parameters: r#""#,
    returned_value: r#"`Nullable(Float64)` interpolated value, or `NULL` when the group has no non-NULL rows."#,
    examples: r#"SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY score) FROM t;"#,
    introduced_in: r#""#,
    categories: r#"Aggregate Functions"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_PERCENTILE_DISC: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes a discrete percentile over a group ordered by WITHIN GROUP (ORDER BY expr)."#,
    syntax: r#"percentile_disc(fraction) WITHIN GROUP (ORDER BY expr [ASC | DESC])"#,
    arguments: r#"- `fraction` — Constant number in `[0, 1]`."#,
    parameters: r#""#,
    returned_value: r#"The first ordered value whose cumulative distribution is at least `fraction`, or `NULL` when empty."#,
    examples: r#"SELECT percentile_disc(0.5) WITHIN GROUP (ORDER BY name) FROM t;"#,
    introduced_in: r#""#,
    categories: r#"Aggregate Functions"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_SKEWNESS: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes the adjusted Fisher-Pearson sample skewness of all non-NULL values (`NULL` when fewer than 3 values or zero variance)."#,
    syntax: r#"skewness(x)"#,
    arguments: r#"- `x` — Numeric value."#,
    parameters: r#""#,
    returned_value: r#"`Nullable(Float64)` sample skewness."#,
    examples: r#"SELECT skewness(x) FROM (VALUES (1), (2), (10)) AS t(x);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_KURTOSIS: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes the unbiased sample excess kurtosis of all non-NULL values (`NULL` when fewer than 4 values or zero variance)."#,
    syntax: r#"kurtosis(x)"#,
    arguments: r#"- `x` — Numeric value."#,
    parameters: r#""#,
    returned_value: r#"`Nullable(Float64)` sample excess kurtosis."#,
    examples: r#"SELECT kurtosis(x) FROM (VALUES (1), (2), (3), (4)) AS t(x);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_KURTOSIS_POP: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes the population excess kurtosis of all non-NULL values (`NULL` when empty or zero variance)."#,
    syntax: r#"kurtosis_pop(x)"#,
    arguments: r#"- `x` — Numeric value."#,
    parameters: r#""#,
    returned_value: r#"`Nullable(Float64)` population excess kurtosis."#,
    examples: r#"SELECT kurtosis_pop(x) FROM (VALUES (1), (2), (3), (4)) AS t(x);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_REGR_COUNT: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the number of non-NULL `(y, x)` pairs."#,
    syntax: r#"regr_count(y, x)"#,
    arguments: r#"- `y` — Dependent numeric variable.
- `x` — Independent numeric variable."#,
    parameters: r#""#,
    returned_value: r#"`UInt64` count of valid pairs."#,
    examples: r#"SELECT regr_count(y, x) FROM t;"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_REGR_AVGX: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the mean of `x` over all non-NULL `(y, x)` pairs."#,
    syntax: r#"regr_avgx(y, x)"#,
    arguments: r#"- `y` — Dependent numeric variable.
- `x` — Independent numeric variable."#,
    parameters: r#""#,
    returned_value: r#"`Nullable(Float64)` mean of `x`."#,
    examples: r#"SELECT regr_avgx(y, x) FROM t;"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_REGR_AVGY: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the mean of `y` over all non-NULL `(y, x)` pairs."#,
    syntax: r#"regr_avgy(y, x)"#,
    arguments: r#"- `y` — Dependent numeric variable.
- `x` — Independent numeric variable."#,
    parameters: r#""#,
    returned_value: r#"`Nullable(Float64)` mean of `y`."#,
    examples: r#"SELECT regr_avgy(y, x) FROM t;"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_REGR_SXX: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the sum of squares `Σ(x - avg(x))²` over non-NULL `(y, x)` pairs."#,
    syntax: r#"regr_sxx(y, x)"#,
    arguments: r#"- `y` — Dependent numeric variable.
- `x` — Independent numeric variable."#,
    parameters: r#""#,
    returned_value: r#"`Nullable(Float64)` sum of squared deviations of `x`."#,
    examples: r#"SELECT regr_sxx(y, x) FROM t;"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_REGR_SYY: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the sum of squares `Σ(y - avg(y))²` over non-NULL `(y, x)` pairs."#,
    syntax: r#"regr_syy(y, x)"#,
    arguments: r#"- `y` — Dependent numeric variable.
- `x` — Independent numeric variable."#,
    parameters: r#""#,
    returned_value: r#"`Nullable(Float64)` sum of squared deviations of `y`."#,
    examples: r#"SELECT regr_syy(y, x) FROM t;"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_REGR_SXY: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the sum of products `Σ(x - avg(x))(y - avg(y))` over non-NULL `(y, x)` pairs."#,
    syntax: r#"regr_sxy(y, x)"#,
    arguments: r#"- `y` — Dependent numeric variable.
- `x` — Independent numeric variable."#,
    parameters: r#""#,
    returned_value: r#"`Nullable(Float64)` cross-deviation sum."#,
    examples: r#"SELECT regr_sxy(y, x) FROM t;"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_REGR_SLOPE: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the slope of the ordinary least-squares line `y = slope * x + intercept` over non-NULL `(y, x)` pairs."#,
    syntax: r#"regr_slope(y, x)"#,
    arguments: r#"- `y` — Dependent numeric variable.
- `x` — Independent numeric variable."#,
    parameters: r#""#,
    returned_value: r#"`Nullable(Float64)` regression slope."#,
    examples: r#"SELECT regr_slope(y, x) FROM t;"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_REGR_INTERCEPT: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the y-intercept of the ordinary least-squares line `y = slope * x + intercept` over non-NULL `(y, x)` pairs."#,
    syntax: r#"regr_intercept(y, x)"#,
    arguments: r#"- `y` — Dependent numeric variable.
- `x` — Independent numeric variable."#,
    parameters: r#""#,
    returned_value: r#"`Nullable(Float64)` regression y-intercept."#,
    examples: r#"SELECT regr_intercept(y, x) FROM t;"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_REGR_R2: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the coefficient of determination (`R²`) of the linear regression of `y` on `x` over non-NULL `(y, x)` pairs."#,
    syntax: r#"regr_r2(y, x)"#,
    arguments: r#"- `y` — Dependent numeric variable.
- `x` — Independent numeric variable."#,
    parameters: r#""#,
    returned_value: r#"`Nullable(Float64)` coefficient of determination."#,
    examples: r#"SELECT regr_r2(y, x) FROM t;"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};
