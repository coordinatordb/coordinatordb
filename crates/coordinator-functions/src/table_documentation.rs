/*! Embedded table-function documentation generated from the project catalog. */
use crate::documentation::FunctionDocumentation;

pub static DOC_SQLSTANDARDVALUES_A818AE42_TABLE: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Internal table function used to implement SQL standard VALUES clause syntax.
Created automatically by the parser when it encounters (VALUES (row1), (row2), ...) in a FROM clause."#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#"Table Functions"#,
    deterministic: None,
    higher_order: Some(false),
};

pub static DOC_DICTIONARY_ABC20D7B_TABLE: FunctionDocumentation = FunctionDocumentation {
    description: r#"Resolves a named dictionary as a table. Dictionary providers are not implemented; calls currently fail because the dictionary is not found."#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#"Table Functions"#,
    deterministic: None,
    higher_order: Some(false),
};

pub static DOC_FILE_8C7DD922_TABLE: FunctionDocumentation = FunctionDocumentation {
    description: r#"Reads local files from the configured user-files directory.

Syntax: file(path [, format] [, structure] [, compression]).
Paths may contain supported globs. With no structure, the input format infers column names and types. An explicit structure supplies the column names and types. Formats use the shared formatted-input settings.

Example: SELECT * FROM file('events.csv', 'csv_with_column_names', 'id UInt64, name String');"#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#"Table Functions"#,
    deterministic: None,
    higher_order: Some(false),
};

pub static DOC_FILECLUSTER_8A2338CF_TABLE: FunctionDocumentation = FunctionDocumentation {
    description: r#"Reads local formatted files through the built-in default cluster.

Syntax: fileCluster('default', path, format, structure [, compression]).
Only the local default cluster is supported. File access uses the configured user-files directory."#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#"Table Functions"#,
    deterministic: None,
    higher_order: Some(false),
};

pub static DOC_FILESYSTEM_AF68CCF9_TABLE: FunctionDocumentation = FunctionDocumentation {
    description: r#"Lists filesystem metadata recursively below the configured user-files directory.

Syntax: filesystem([path]).
The requested path must remain inside that directory. The content column reads regular-file contents only when selected. Returns paths, names, file types, sizes, depth, modification times, symlink flags, and permission flags."#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#"Table Functions"#,
    deterministic: None,
    higher_order: Some(false),
};

pub static DOC_FORMAT_1DDCB92A_TABLE: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Parses data from arguments according to specified input format. If structure argument is not specified, it's extracted from the data.

## Syntax {#syntax}

```sql
format(format_name, [structure], data)
```

## Arguments {#arguments}

- `format_name` — The [format](/reference/formats/index) of the data.
- `structure` - Structure of the table. Optional. Format 'column1_name column1_type, column2_name column2_type, ...'.
- `data` — String literal or constant expression that returns a string containing data in specified format

## Returned value {#returned-value}

A table with data parsed from `data` argument according to specified format and specified or extracted structure.

## Examples {#examples}

Without `structure` argument:

```sql title="Query"
SELECT * FROM format(json_lines,
$$
{"a": "Hello", "b": 111}
{"a": "World", "b": 123}
{"a": "Hello", "b": 112}
{"a": "World", "b": 124}
$$)
```

```response title="Response"
┌───b─┬─a─────┐
│ 111 │ Hello │
│ 123 │ World │
│ 112 │ Hello │
│ 124 │ World │
└─────┴───────┘
```

```sql title="Query"
DESC format(json_lines,
$$
{"a": "Hello", "b": 111}
{"a": "World", "b": 123}
{"a": "Hello", "b": 112}
{"a": "World", "b": 124}
$$)
```

```response title="Response"
┌─name─┬─type──────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ b    │ Nullable(Float64) │              │                    │         │                  │                │
│ a    │ Nullable(String)  │              │                    │         │                  │                │
└──────┴───────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

With `structure` argument:

```sql title="Query"
SELECT * FROM format(json_lines, 'a String, b UInt32',
$$
{"a": "Hello", "b": 111}
{"a": "World", "b": 123}
{"a": "Hello", "b": 112}
{"a": "World", "b": 124}
$$)
```

```response title="Response"
┌─a─────┬───b─┐
│ Hello │ 111 │
│ World │ 123 │
│ Hello │ 112 │
│ World │ 124 │
└───────┴─────┘
```

## Related {#related}

- [Formats](/reference/formats/index)"#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#"Table Functions"#,
    deterministic: None,
    higher_order: Some(false),
};

pub static DOC_GENERATERANDOM_E5C7725B_TABLE: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Generates random data with a given schema.
Allows populating test tables with that data.
Not all types are supported.

## Syntax {#syntax}

```sql
generateRandom(['name TypeName[, name TypeName]...', [, 'random_seed'[, 'max_string_length'[, 'max_array_length']]]])
```

## Arguments {#arguments}

| Argument            | Description                                                                                     |
|---------------------|-------------------------------------------------------------------------------------------------|
| `name`              | Name of corresponding column.                                                                   |
| `TypeName`          | Type of corresponding column.                                                                   |
| `random_seed`       | Specify random seed manually to produce stable results. If `NULL` — seed is randomly generated. |
| `max_string_length` | Maximum string length for all generated strings. Defaults to `10`.                              |
| `max_array_length`  | Maximum elements for all generated arrays or maps. Defaults to `10`.                            |

## Returned value {#returned-value}

A table object with requested schema.

## Usage Example {#usage-example}

```sql
SELECT * FROM generateRandom('a Array(Int8), d Decimal32(4), c Tuple(DateTime64(3), UUID)', 1, 10, 2) LIMIT 3;
```

```text
┌─a────────┬────────────d─┬─c──────────────────────────────────────────────────────────────────┐
│ [77]     │ -124167.6723 │ ('2061-04-17 21:59:44.573','3f72f405-ec3e-13c8-44ca-66ef335f7835') │
│ [32,110] │ -141397.7312 │ ('1979-02-09 03:43:48.526','982486d1-5a5d-a308-e525-7bd8b80ffa73') │
│ [68]     │  -67417.0770 │ ('2080-03-12 14:17:31.269','110425e5-413f-10a6-05ba-fa6b3e929f15') │
└──────────┴──────────────┴────────────────────────────────────────────────────────────────────┘
```

```sql
CREATE TABLE random (a Array(Int8), d Decimal32(4), c Tuple(DateTime64(3), UUID)) ENGINE=MemoryStore;
INSERT INTO random SELECT * FROM generateRandom() LIMIT 2;
SELECT * FROM random;
```

```text
┌─a────────────────────────────┬────────────d─┬─c──────────────────────────────────────────────────────────────────┐
│ []                           │   68091.8197 │ ('2037-10-02 12:44:23.368','039ecab7-81c2-45ee-208c-844e5c6c5652') │
│ [8,-83,0,-22,65,9,-30,28,64] │ -186233.4909 │ ('2062-01-11 00:06:04.124','69563ea1-5ad1-f870-16d8-67061da0df25') │
└──────────────────────────────┴──────────────┴────────────────────────────────────────────────────────────────────┘
```

In combination with [generateRandomStructure](/reference/functions/regular-functions/other-functions#generateRandomStructure):

```sql
SELECT * FROM generateRandom(generateRandomStructure(4, 101), 101) LIMIT 3;
```

```text
┌──────────────────c1─┬──────────────────c2─┬─c3─────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┬─c4──────────────────────────────────────┐
│ 1996-04-15 06:40:05 │ 33954608387.2844801 │ ['232.78.216.176','9.244.59.211','211.21.80.152','44.49.94.109','165.77.195.182','68.167.134.239','212.13.24.185','1.197.255.35','192.55.131.232'] │ 45d9:2b52:ab6:1c59:185b:515:c5b6:b781   │
│ 2063-01-13 01:22:27 │ 36155064970.9514454 │ ['176.140.188.101']                                                                                                                                │ c65a:2626:41df:8dee:ec99:f68d:c6dd:6b30 │
│ 2090-02-28 14:50:56 │  3864327452.3901373 │ ['155.114.30.32']                                                                                                                                  │ 57e9:5229:93ab:fbf3:aae7:e0e4:d1eb:86b  │
└─────────────────────┴─────────────────────┴────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┴─────────────────────────────────────────┘
```

With missing `structure` argument (in this case the structure is random):

```sql
SELECT * FROM generateRandom() LIMIT 3;
```

```text
┌───c1─┬─────────c2─┬─────────────────────c3─┬──────────────────────c4─┬─c5───────┐
│ -128 │  317300854 │ 2030-08-16 08:22:20.65 │ 1994-08-16 12:08:56.745 │ R0qgiC46 │
│   40 │ -744906827 │ 2059-04-16 06:31:36.98 │ 1975-07-16 16:28:43.893 │ PuH4M*MZ │
│  -55 │  698652232 │ 2052-08-04 20:13:39.68 │ 1998-09-20 03:48:29.279 │          │
└──────┴────────────┴────────────────────────┴─────────────────────────┴──────────┘
```

With random seed both for random structure and random data:

```sql
SELECT * FROM generateRandom(11) LIMIT 3;
```

```text
┌───────────────────────────────────────c1─┬─────────────────────────────────────────────────────────────────────────────c2─┬─────────────────────────────────────────────────────────────────────────────c3─┬─────────c4─┬─────────────────────────────────────────────────────────────────────────────c5─┬──────────────────────c6─┬─c7──────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┬─c8──────────────────────────────────────┬─────────c9─┐
│  -77422512305044606600216318673365695785 │   636812099959807642229.503817849012019401335326013846687285151335352272727523 │ -34944452809785978175157829109276115789694605299387223845886143311647505037529 │  544473976 │ 111220388331710079615337037674887514156741572807049614590010583571763691328563 │       22016.22623506465 │ {'2052-01-31 20:25:33':4306400876908509081044405485378623663,'1993-04-16 15:58:49':164367354809499452887861212674772770279,'2101-08-19 03:07:18':-60676948945963385477105077735447194811,'2039-12-22 22:31:39':-59227773536703059515222628111999932330} │ a7b2:8f58:4d07:6707:4189:80cf:92f5:902d │ 1950-07-14 │
│ -159940486888657488786004075627859832441 │  629206527868163085099.8195700356331771569105231840157308480121506729741348442 │ -53203761250367440823323469081755775164053964440214841464405368882783634063735 │ 2187136525 │  94881662451116595672491944222189810087991610568040618106057495823910493624275 │ 1.3095786748458954e-104 │ {}                                                                                                                                                                                                                                                      │ a051:e3da:2e0a:c69:7835:aed6:e8b:3817   │ 1943-03-25 │
│   -5239084224358020595591895205940528518 │ -529937657954363597180.1709207212648004850138812370209091520162977548101577846 │  47490343304582536176125359129223180987770215457970451211489086575421345731671 │ 1637451978 │ 101899445785010192893461828129714741298630410942962837910400961787305271699002 │  2.4344456058391296e223 │ {'2013-12-22 17:42:43':80271108282641375975566414544777036006,'2041-03-08 10:28:17':169706054082247533128707458270535852845,'1986-08-31 23:07:38':-54371542820364299444195390357730624136,'2094-04-23 21:26:50':7944954483303909347454597499139023465}  │ 1293:a726:e899:9bfc:8c6f:2aa1:22c9:b635 │ 1924-11-20 │
└──────────────────────────────────────────┴────────────────────────────────────────────────────────────────────────────────┴────────────────────────────────────────────────────────────────────────────────┴────────────┴────────────────────────────────────────────────────────────────────────────────┴─────────────────────────┴─────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┴─────────────────────────────────────────┴────────────┘
```

<Note>
`generateRandom(generateRandomStructure(), [random seed], max_string_length, max_array_length)` with a large enough `max_array_length` can generate a really huge output due to possible big nesting depth (up to 16) of complex types (`Array`, `Tuple`, `Map`, `Nested`).
</Note>

## Related content {#related-content}
"#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#"Table Functions"#,
    deterministic: None,
    higher_order: Some(false),
};

pub static DOC_GENERATESERIES_3F3D9FEC_TABLE: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Alias: `generateSeries`

## Syntax {#syntax}

Returns a table with the single 'generate_series' column (`UInt64`) that contains integers from start to stop inclusively:

```sql
generate_series(START, STOP)
```

Returns a table with the single 'generate_series' column (`UInt64`) that contains integers from start to stop inclusively with spacing between values given by `STEP`:

```sql
generate_series(START, STOP, STEP)
```

`STEP` can be negative, in which case the series is generated in descending order from `START` down to `STOP`. If `STEP` is negative and `START < STOP`, the result is empty.

## Examples {#examples}

The following queries return tables with the same content but different column names:

```sql
SELECT * FROM numbers(10, 5);
```

```response
┌─number─┐
│     10 │
│     11 │
│     12 │
│     13 │
│     14 │
└────────┘
```

```sql
SELECT * FROM generate_series(10, 14);
```

```response
┌─generate_series─┐
│              10 │
│              11 │
│              12 │
│              13 │
│              14 │
└─────────────────┘
```

And the following queries return tables with the same content but different column names (but the second option is more efficient):

```sql
SELECT * FROM numbers(10, 11) WHERE number % 3 == (10 % 3);
```

```response
┌─number─┐
│     10 │
│     13 │
│     16 │
│     19 │
└────────┘
```

```sql
SELECT * FROM generate_series(10, 20, 3);
```

```response
┌─generate_series─┐
│              10 │
│              13 │
│              16 │
│              19 │
└─────────────────┘
```

Generate a descending series:

```sql
SELECT * FROM generate_series(9, 0, -1);
```

```response
┌─generate_series─┐
│               9 │
│               8 │
│               7 │
│               6 │
│               5 │
│               4 │
│               3 │
│               2 │
│               1 │
│               0 │
└─────────────────┘
```"#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#"Table Functions"#,
    deterministic: None,
    higher_order: Some(false),
};

pub static DOC_GENERATE_SERIES_71F6B380_TABLE: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns a table with a single 'generate_series' column of integers from a start value to a stop value inclusive; an optional third argument sets the step (default 1). Same as generateSeries."#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#"Table Functions"#,
    deterministic: None,
    higher_order: Some(false),
};

pub static DOC_INPUT_A43C1B0A_TABLE: FunctionDocumentation = FunctionDocumentation {
    description: r#"Exposes the INSERT input stream as a table with the supplied structure.

Syntax: input('name Type, ...').
Used in INSERT INTO target SELECT ... FROM input(...) FORMAT format_name. The input format decodes the supplied data using the declared structure."#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#"Table Functions"#,
    deterministic: None,
    higher_order: Some(false),
};

pub static DOC_LOOP_E48B981F_TABLE: FunctionDocumentation = FunctionDocumentation {
    description: r#"
## Syntax {#syntax}

```sql
SELECT ... FROM loop(database, table);
SELECT ... FROM loop(database.table);
SELECT ... FROM loop(table);
SELECT ... FROM loop(other_table_function(...));
```

## Arguments {#arguments}

| Argument                    | Description                                                                                                          |
|-----------------------------|----------------------------------------------------------------------------------------------------------------------|
| `database`                  | database name.                                                                                                       |
| `table`                     | table name.                                                                                                          |
| `other_table_function(...)` | other table function. Example: `SELECT * FROM loop(numbers(10));` `other_table_function(...)` here is `numbers(10)`. |

## Returned values {#returned-values}

Infinite loop to return query results.

## Examples {#examples}

Selecting data from the engine:

```sql
SELECT * FROM loop(test_database, test_table);
SELECT * FROM loop(test_database.test_table);
SELECT * FROM loop(test_table);
```

Or using other table functions:

```sql
SELECT * FROM loop(numbers(3)) LIMIT 7;
   ┌─number─┐
1. │      0 │
2. │      1 │
3. │      2 │
   └────────┘
   ┌─number─┐
4. │      0 │
5. │      1 │
6. │      2 │
   └────────┘
   ┌─number─┐
7. │      0 │
   └────────┘
```
```sql
SELECT * FROM loop(mysql('localhost:3306', 'test', 'test', 'user', 'password'));
...
```"#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#"Table Functions"#,
    deterministic: None,
    higher_order: Some(false),
};

pub static DOC_MERGE_65464C31_TABLE: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Creates a temporary [Merge](/reference/engines/table-engines/special/merge) table.
The table schema is derived from underlying tables by using a union of their columns and by deriving common types.
The same virtual columns are available as for the [Merge](/reference/engines/table-engines/special/merge) table engine.

## Syntax {#syntax}

```sql
merge(['db_name',] 'tables_regexp')
```
## Arguments {#arguments}

| Argument        | Description                                                                                                                                                                                                                                                                                     |
|-----------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `db_name`       | Possible values (optional, default is `current_database()`):<br/>    - database name,<br/>    - constant expression that returns a string with a database name, for example, `current_database()`,<br/>    - `REGEXP(expression)`, where `expression` is a regular expression to match the DB names. |
| `tables_regexp` | A regular expression to match the table names in the specified DB or DBs.                                                                                                                                                                                                                       |

## Related {#related}

- [Merge](/reference/engines/table-engines/special/merge) table engine"#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#"Table Functions"#,
    deterministic: None,
    higher_order: Some(false),
};

pub static DOC_NULL_37A6259C_TABLE: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Creates a temporary table of the specified structure with the [Null](/reference/engines/table-engines/special/null) table engine. According to the `Null`-engine properties, the table data is ignored and the table itself is immediately dropped right after the query execution. The function is used for the convenience of test writing and demonstrations.

## Syntax {#syntax}

```sql
null('structure')
```

## Argument {#argument}

- `structure` — A list of columns and column types. [String](/reference/data-types/string).

## Returned value {#returned-value}

A temporary `Null`-engine table with the specified structure.

## Example {#example}

Query with the `null` function:

```sql
INSERT INTO function null('x UInt64') SELECT * FROM numbers_mt(1000000000);
```
can replace three queries:

```sql
CREATE TABLE t (x UInt64) ENGINE = Null;
INSERT INTO t SELECT * FROM numbers_mt(1000000000);
DROP TABLE IF EXISTS t;
```

## Related {#related}

- [Null table engine](/reference/engines/table-engines/special/null)"#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#"Table Functions"#,
    deterministic: None,
    higher_order: Some(false),
};

pub static DOC_NUMBERS_EE5C35CE_TABLE: FunctionDocumentation = FunctionDocumentation {
    description: r#"
- `numbers()` – Returns an infinite table with a single `number` column (UInt64) that contains integers in ascending order, starting from 0. Use `LIMIT` (and optionally `OFFSET`) to restrict the number of rows.

- `numbers(N)` – Returns a table with a single `number` column (UInt64) that contains integers from 0 to `N - 1`.

- `numbers(N, M)` – Returns a table with a single `number` column (UInt64) that contains `M` integers from `N` to `N + M - 1`.

- `numbers(N, M, S)` – Returns a table with a single `number` column (UInt64) that contains values in `[N, N + M)` with step `S` (about `M / S` rows, rounded up). `S` must be `>= 1`.

This is similar to the [`system.numbers`](/reference/system-tables/numbers) system table. It can be used for testing and generating successive values.

The following queries are equivalent:

```sql
SELECT * FROM numbers(10);
SELECT * FROM numbers(0, 10);
SELECT * FROM numbers() LIMIT 10;
SELECT * FROM system.numbers LIMIT 10;
SELECT * FROM system.numbers WHERE number BETWEEN 0 AND 9;
SELECT * FROM system.numbers WHERE number IN (0, 1, 2, 3, 4, 5, 6, 7, 8, 9);
```

The following queries are also equivalent:

```sql
SELECT * FROM numbers(10, 10);
SELECT * FROM numbers() LIMIT 10 OFFSET 10;
SELECT * FROM system.numbers LIMIT 10 OFFSET 10;
```

The following queries are also equivalent:

```sql
SELECT number * 2 FROM numbers(10);
SELECT (number - 10) * 2 FROM numbers(10, 10);
SELECT * FROM numbers(0, 20, 2);
```

### Examples {#examples}

The first 10 numbers.
```sql
SELECT * FROM numbers(10);
```

```response
 ┌─number─┐
 │      0 │
 │      1 │
 │      2 │
 │      3 │
 │      4 │
 │      5 │
 │      6 │
 │      7 │
 │      8 │
 │      9 │
 └────────┘
```

Generate a sequence of dates from 2010-01-01 to 2010-12-31.

```sql
SELECT to_date('2010-01-01') + number AS d FROM numbers(365);
```

Find the first `UInt64` `>= 10^15` whose `siphash64(number)` has 20 trailing zero bits.

```sql
SELECT number
FROM numbers()
WHERE number >= 1e15
  AND bit_and(siphash64(number), 0xFFFFF) = 0
LIMIT 1;
```

```response
 ┌───────────number─┐
 │ 1000000000056095 │ -- 1.00 quadrillion
 └──────────────────┘
```

### Notes {#notes}
- For performance reasons, if you know how many rows you need, prefer bounded forms (`numbers(N)`, `numbers(N, M[, S])`) over unbounded `numbers()` / `system.numbers`.
- For parallel generation, use `numbers_mt(...)` or the [`system.numbers_mt`](/reference/system-tables/numbers_mt) table. Note that results may be returned in any order."#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#"Table Functions"#,
    deterministic: None,
    higher_order: Some(false),
};

pub static DOC_NUMBERS_MT_2B69EA59_TABLE: FunctionDocumentation = FunctionDocumentation {
    description: r#"The same as `numbers`, but generates the values using multiple threads (according to the `max_threads` setting), so the order of the rows is not deterministic. Returns a table with a single `number` column of type `UInt64`. When called with no arguments, it produces an unbounded stream of integers starting from 0."#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#"Table Functions"#,
    deterministic: None,
    higher_order: Some(false),
};

pub static DOC_VALUES_F09CC7EE_TABLE: FunctionDocumentation = FunctionDocumentation {
    description: r#"
The `Values` table function allows you to create temporary storage which fills
columns with values. It is useful for quick testing or generating sample data.

<Note>
Values is a case-insensitive function. I.e. `VALUES` or `values` are both valid.
</Note>

## Syntax {#syntax}

The basic syntax of the `VALUES` table function is:

```sql
VALUES([structure,] values...)
```

It is commonly used as:

```sql
VALUES(
    ['column1_name Type1, column2_name Type2, ...'],
    (value1_row1, value2_row1, ...),
    (value1_row2, value2_row2, ...),
    ...
)
```

## Arguments {#arguments}

- `column1_name Type1, ...` (optional). [String](/reference/data-types/string)
  specifying the column names and types. If this argument is omitted columns will
  be named as `c1`, `c2`, etc.
- `(value1_row1, value2_row1)`. [Tuples](/reference/data-types/tuple)
   containing values of any type.

<Note>
Comma separated tuples can be replaced by single values as well. In this case
each value is taken to be a new row. See the [examples](#examples) section for
details.
</Note>

## Returned value {#returned-value}

- Returns a temporary table containing the provided values.

## Examples {#examples}

```sql title="Query"
SELECT *
FROM VALUES(
    'person String, place String',
    ('Noah', 'Paris'),
    ('Emma', 'Tokyo'),
    ('Liam', 'Sydney'),
    ('Olivia', 'Berlin'),
    ('Ilya', 'London'),
    ('Sophia', 'London'),
    ('Jackson', 'Madrid'),
    ('Alexey', 'Amsterdam'),
    ('Mason', 'Venice'),
    ('Isabella', 'Prague')
)
```

```response title="Response"
    ┌─person───┬─place─────┐
 1. │ Noah     │ Paris     │
 2. │ Emma     │ Tokyo     │
 3. │ Liam     │ Sydney    │
 4. │ Olivia   │ Berlin    │
 5. │ Ilya     │ London    │
 6. │ Sophia   │ London    │
 7. │ Jackson  │ Madrid    │
 8. │ Alexey   │ Amsterdam │
 9. │ Mason    │ Venice    │
10. │ Isabella │ Prague    │
    └──────────┴───────────┘
```

`VALUES` can also be used with single values rather than tuples. For example:

```sql title="Query"
SELECT *
FROM VALUES(
    'person String',
    'Noah',
    'Emma',
    'Liam',
    'Olivia',
    'Ilya',
    'Sophia',
    'Jackson',
    'Alexey',
    'Mason',
    'Isabella'
)
```

```response title="Response"
    ┌─person───┐
 1. │ Noah     │
 2. │ Emma     │
 3. │ Liam     │
 4. │ Olivia   │
 5. │ Ilya     │
 6. │ Sophia   │
 7. │ Jackson  │
 8. │ Alexey   │
 9. │ Mason    │
10. │ Isabella │
    └──────────┘
```

Or without providing a row specification (`'column1_name Type1, column2_name Type2, ...'`
in the [syntax](#syntax)), in which case the columns are automatically named.

For example:

```sql title="Query"
-- tuples as values
SELECT *
FROM VALUES(
    ('Noah', 'Paris'),
    ('Emma', 'Tokyo'),
    ('Liam', 'Sydney'),
    ('Olivia', 'Berlin'),
    ('Ilya', 'London'),
    ('Sophia', 'London'),
    ('Jackson', 'Madrid'),
    ('Alexey', 'Amsterdam'),
    ('Mason', 'Venice'),
    ('Isabella', 'Prague')
)
```

```response title="Response"
    ┌─c1───────┬─c2────────┐
 1. │ Noah     │ Paris     │
 2. │ Emma     │ Tokyo     │
 3. │ Liam     │ Sydney    │
 4. │ Olivia   │ Berlin    │
 5. │ Ilya     │ London    │
 6. │ Sophia   │ London    │
 7. │ Jackson  │ Madrid    │
 8. │ Alexey   │ Amsterdam │
 9. │ Mason    │ Venice    │
10. │ Isabella │ Prague    │
    └──────────┴───────────┘
```

```sql title="Query"
-- single values
SELECT *
FROM VALUES(
    'Noah',
    'Emma',
    'Liam',
    'Olivia',
    'Ilya',
    'Sophia',
    'Jackson',
    'Alexey',
    'Mason',
    'Isabella'
)
```

```response title="Response"
    ┌─c1───────┐
 1. │ Noah     │
 2. │ Emma     │
 3. │ Liam     │
 4. │ Olivia   │
 5. │ Ilya     │
 6. │ Sophia   │
 7. │ Jackson  │
 8. │ Alexey   │
 9. │ Mason    │
10. │ Isabella │
    └──────────┘
```

## SQL Standard VALUES Clause {#sql-standard-values-clause}

The SQL parser supports the SQL standard `VALUES` clause as a table expression
in `FROM`, as used in PostgreSQL, MySQL, DuckDB, and SQL Server. This syntax is
rewritten internally to use the `values` table function described above.

```sql title="Query"
SELECT * FROM (VALUES (1, 'a'), (2, 'b'), (3, 'c')) AS t(id, val);
```

```response title="Response"
┌─id─┬─val─┐
│  1 │ a   │
│  2 │ b   │
│  3 │ c   │
└────┴─────┘
```

It can be used in CTEs:

```sql title="Query"
WITH cte AS (SELECT * FROM (VALUES (1, 'one'), (2, 'two')) AS t(id, name))
SELECT * FROM cte;
```

And in JOINs:

```sql title="Query"
SELECT t1.id, t1.val, t2.val2
FROM (VALUES (1, 'a'), (2, 'b')) AS t1(id, val)
JOIN (VALUES (1, 'x'), (2, 'y')) AS t2(id, val2) ON t1.id = t2.id;
```

<Note>
Column aliases after `AS t(col1, col2, ...)` follow the standard SQL syntax for
naming columns of derived tables. If omitted, columns are named `c1`, `c2`, etc.
</Note>

## See also {#see-also}

- [Values format](/reference/formats/Values)"#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#"Table Functions"#,
    deterministic: None,
    higher_order: Some(false),
};

pub static DOC_VIEW_1BDA80F2_TABLE: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns a subquery as a table without storing its rows.

Syntax: view(SELECT ...).
Example: SELECT * FROM view(SELECT 1 AS id);"#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#"Table Functions"#,
    deterministic: None,
    higher_order: Some(false),
};

pub static DOC_VIEWEXPLAIN_6ADBF869_TABLE: FunctionDocumentation = FunctionDocumentation {
    description: r#"
                Returns result of EXPLAIN query.
                The function should not be called directly but can be invoked via `SELECT * FROM (EXPLAIN <query>)`.
                You can use this query to process the result of EXPLAIN further using SQL (e.g., in tests).
                Example:
                [example:1]
"#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#"Table Functions"#,
    deterministic: None,
    higher_order: Some(false),
};

pub static DOC_VIEWIFPERMITTED_D022F9BC_TABLE: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the result of a SELECT query as a view, but only if the current user has the permissions required to run it; otherwise it returns the result of the ELSE table function."#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#"Table Functions"#,
    deterministic: None,
    higher_order: Some(false),
};

pub static DOC_ZEROS_077EFFB5_TABLE: FunctionDocumentation = FunctionDocumentation {
    description: r#"
* `zeros(N)` – Returns a table with the single 'zero' column (UInt8) that contains the integer 0 `N` times
* `zeros_mt(N)` – The same as `zeros`, but uses multiple threads.

This function is used for test purposes as the fastest method to generate many rows. Similar to the `system.zeros` and `system.zeros_mt` system tables.

The following queries are equivalent:

```sql
SELECT * FROM zeros(10);
SELECT * FROM system.zeros LIMIT 10;
SELECT * FROM zeros_mt(10);
SELECT * FROM system.zeros_mt LIMIT 10;
```

```response
┌─zero─┐
│    0 │
│    0 │
│    0 │
│    0 │
│    0 │
│    0 │
│    0 │
│    0 │
│    0 │
│    0 │
└──────┘
```"#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#"Table Functions"#,
    deterministic: None,
    higher_order: Some(false),
};

pub static DOC_ZEROS_MT_14112F65_TABLE: FunctionDocumentation = FunctionDocumentation {
    description: r#"
                Generates a stream of zeros (a table with one column 'zero' of type 'UInt8') of specified size.
                This table function is used in performance tests, where you want to spend as little time as possible to data generation while testing some other parts of queries.
                In contrast to the `zeros`, this table function is using multiple threads for data generation, according to the `max_threads` setting.
                Example:
                [example:1]
                This query will test the speed of `random_printable_ascii` function using multiple threads.
                See also the `system.zeros` table."#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#"Table Functions"#,
    deterministic: None,
    higher_order: Some(false),
};

pub static DOC_URL_TABLE: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Reads a table from an HTTP or HTTPS URL with optional format, structure, and compression arguments.

## Syntax {#syntax}

```sql
url(URL [, format] [, structure] [, compression])
```

Supports all built-in input formats, including streaming text and binary formats (`csv`, `tsv`, `json_lines`, `protobuf`, `message_pack`, `numpy`, `arrow_stream`) as well as random-access formats (`parquet`, `arrow_file`, `xlsx`). For random-access formats and seekable archives (`.zip`, `.7z`), `url()` probes HTTP byte-range support (`HEAD` / `Range: bytes=0-0`) and reads only the footer/central directory and needed byte ranges via `Range` requests with column projection pushdown, automatically falling back to a bounded temporary spool (`max_input_temp_file_bytes`) when the server does not support ranges or the payload is externally compressed.

Archives (`.zip`, `.tar`, `.tar.gz`/`.tgz`, `.tar.zst`/`.tzst`, `.7z`) can be queried directly via `archive_url :: member_glob` syntax (supporting `*`, `?`, `**`, `{a,b}`, `{1..10}`), or without `::` when the archive contains a single regular file.

With an explicit structure, binding performs no network I/O and execution opens a fresh HTTP request. Without a structure, one bounded preview infers and caches the schema for the statement, then execution opens a fresh request. HTTPS certificates are verified, redirects and timeouts are bounded, and SSRF protections validate every redirect and range hop.

Only SELECT input is supported. Custom headers, authentication, URL globs outside archive members, virtual columns, non-HTTP schemes, and INSERT INTO FUNCTION url are not supported."#,
    syntax: r#"url(URL [, format] [, structure] [, compression])"#,
    arguments: r#"- `URL` — Absolute HTTP(S) URL, optionally followed by `:: member_glob` for archives (`.zip`, `.tar`, `.tar.gz`, `.tar.zst`, `.7z`). - `format` — Optional input format (inferred from URL or archive member extension when omitted). - `structure` — Optional column names and types. - `compression` — Optional `'auto'`, `'none'`, `'gzip'`, or `'zstd'`."#,
    parameters: r#""#,
    returned_value: r#"A streaming or projected table decoded by the shared formatted-input pipeline."#,
    examples: r#"
SELECT * FROM url('https://example.com/events.csv.gz', 'csv_with_column_names') LIMIT 10;
SELECT id, amount FROM url('https://example.com/orders.parquet') WHERE amount > 100;
SELECT * FROM url('https://example.com/report.xlsx') SETTINGS xlsx_sheet = 'Sales', xlsx_range = 'A1:D50';
SELECT * FROM url('https://example.com/bundle.zip :: data/*.csv', 'csv_with_column_names');
SELECT * FROM url('https://example.com/logs.tar.gz :: 2026/*.jsonl');
"#,
    introduced_in: r#""#,
    categories: r#"Table Functions"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub(crate) static DOC_S3_TABLE: FunctionDocumentation = FunctionDocumentation {
    description: r#"Reads or writes files in Amazon S3 or S3-compatible object storage (MinIO, Ceph, Wasabi, Backblaze B2) directly from SQL.

Supports named connections declared under `<connections>` in `config.xml` (`s3('conn', 'path/*.parquet')`) as well as inline URLs (`s3('s3://bucket/path/*.parquet', SETTINGS ...)`). Supports Parquet and Arrow IPC with HTTP Range projection pushdown, streaming CSV/TSV/JSONLines/Protobuf/MessagePack/NumPy with automatic gzip/zstd compression, glob wildcards, hidden virtual columns `_file`, `_path`, `_size`, parallel multi-object reading, and `INSERT INTO FUNCTION s3(...)` exports."#,
    syntax: r#"s3(connection_name, path [, format [, structure [, compression]]] [, SETTINGS ...]) | s3(url [, format [, structure [, compression]]] [, SETTINGS ...])"#,
    arguments: r#"- `connection_name` or `url` — Named connection from `<connections>` or inline `s3://` / `https://` URL. - `path` — Object key, glob pattern, or array of keys (when using a named connection). - `format` — Optional input/output format. - `structure` — Optional SQL column schema. - `compression` — Optional `'auto'`, `'none'`, `'gzip'`, or `'zstd'`."#,
    parameters: r#""#,
    returned_value: r#"A streaming table with hidden `_file`, `_path`, and `_size` virtual columns."#,
    examples: r#"
SELECT _file, count() FROM s3('logs_s3', '2026/*.parquet') GROUP BY _file;
INSERT INTO FUNCTION s3('logs_s3', 'exports/out.parquet') SELECT * FROM orders;
"#,
    introduced_in: r#""#,
    categories: r#"Table Functions"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub(crate) static DOC_S3CLUSTER_TABLE: FunctionDocumentation = FunctionDocumentation {
    description: r#"Reads or writes S3 / S3-compatible objects in parallel across all live shards of a cluster (`'default'` on single-node servers). The coordinator lists matching objects once, balances them by byte size across shards, and gathers or merges the results."#,
    syntax: r#"s3Cluster(cluster_name, connection_or_url, ...)"#,
    arguments: r#"- `cluster_name` — Cluster name (`'default'` or configured cluster). Remaining arguments match `s3()`."#,
    parameters: r#""#,
    returned_value: r#"A distributed streaming table matching `s3()`."#,
    examples: r#"
SELECT count(), sum(amount) FROM s3Cluster('default', 'logs_s3', '2026/*.parquet');
"#,
    introduced_in: r#""#,
    categories: r#"Table Functions"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub(crate) static DOC_R2_TABLE: FunctionDocumentation = FunctionDocumentation {
    description: r#"Reads or writes files in Cloudflare R2 object storage directly from SQL.

Supports named R2 connections declared under `<connections>` in `config.xml` (`r2('analytics_r2', 'path/*.parquet')`) as well as inline `r2://` or `https://<account_id>.r2.cloudflarestorage.com/...` URLs with `SETTINGS`. Automatically configures R2 path-style addressing and `region = 'auto'`. Supports Parquet/Arrow HTTP Range reads with column projection, streaming formats with gzip/zstd, globs, hidden `_file`/`_path`/`_size` virtual columns, parallel multi-object reading, and `INSERT INTO FUNCTION r2(...)` exports."#,
    syntax: r#"r2(connection_name, path [, format [, structure [, compression]]] [, SETTINGS ...]) | r2(url [, format [, structure [, compression]]] [, SETTINGS ...])"#,
    arguments: r#"- `connection_name` or `url` — Named R2 connection from `<connections>` or inline `r2://` / `https://` URL. - `path` — Object key, glob pattern, or array of keys (when using a named connection). - `format` — Optional input/output format. - `structure` — Optional SQL column schema. - `compression` — Optional `'auto'`, `'none'`, `'gzip'`, or `'zstd'`."#,
    parameters: r#""#,
    returned_value: r#"A streaming table with hidden `_file`, `_path`, and `_size` virtual columns."#,
    examples: r#"
SELECT * FROM r2('analytics_r2', 'orders/2026/*.parquet') LIMIT 10;
INSERT INTO FUNCTION r2('analytics_r2', 'exports/report.parquet') SELECT * FROM orders;
"#,
    introduced_in: r#""#,
    categories: r#"Table Functions"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub(crate) static DOC_R2CLUSTER_TABLE: FunctionDocumentation = FunctionDocumentation {
    description: r#"Reads or writes Cloudflare R2 objects in parallel across all live shards of a cluster (`'default'` on single-node servers). The coordinator lists matching objects once, balances them by byte size across shards, and gathers or merges the results."#,
    syntax: r#"r2Cluster(cluster_name, connection_or_url, ...)"#,
    arguments: r#"- `cluster_name` — Cluster name (`'default'` or configured cluster). Remaining arguments match `r2()`."#,
    parameters: r#""#,
    returned_value: r#"A distributed streaming table matching `r2()`."#,
    examples: r#"
SELECT count(), sum(amount) FROM r2Cluster('default', 'analytics_r2', 'orders/2026/*.parquet');
"#,
    introduced_in: r#""#,
    categories: r#"Table Functions"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub(crate) static DOC_UNNEST_TABLE: FunctionDocumentation = FunctionDocumentation {
    description: r#"Expands one or more array expressions into rows. When multiple arrays are given, they are zipped up to the maximum length and shorter arrays are padded with `NULL` (or the element type's default for non-nullable composite elements)."#,
    syntax: r#"unnest(array1[, array2, ...])"#,
    arguments: r#"- `arrayN` — Array expression to expand into rows."#,
    parameters: r#""#,
    returned_value: r#"A table with column `unnest` (for a single array) or `unnest_1`, `unnest_2`, ... (for multiple arrays)."#,
    examples: r#"
SELECT * FROM unnest([10, 20, 30]) AS u(x);
"#,
    introduced_in: r#"0.1.41"#,
    categories: r#"Table Functions"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub(crate) static DOC_JSON_EACH_TABLE: FunctionDocumentation = FunctionDocumentation {
    description: r#"Expands the top-level key/value entries of a JSON object string into rows with `key` (`String`) and `value` (`String`, raw JSON representation) columns. Returns zero rows for `NULL` inputs."#,
    syntax: r#"json_each(json_object)"#,
    arguments: r#"- `json_object` — String containing a JSON object."#,
    parameters: r#""#,
    returned_value: r#"A table with columns `key String` and `value String`."#,
    examples: r#"
SELECT * FROM json_each('{"a": 1, "b": "hello"}');
"#,
    introduced_in: r#"0.1.41"#,
    categories: r#"Table Functions"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub(crate) static DOC_JSON_ARRAY_ELEMENTS_TABLE: FunctionDocumentation = FunctionDocumentation {
    description: r#"Expands the top-level elements of a JSON array string into rows with a single `value` (`String`, raw JSON representation) column. Returns zero rows for `NULL` inputs."#,
    syntax: r#"json_array_elements(json_array)"#,
    arguments: r#"- `json_array` — String containing a JSON array."#,
    parameters: r#""#,
    returned_value: r#"A table with a single column `value String`."#,
    examples: r#"
SELECT * FROM json_array_elements('[1, "two", {"three": 3}]');
"#,
    introduced_in: r#"0.1.41"#,
    categories: r#"Table Functions"#,
    deterministic: Some(true),
    higher_order: Some(false),
};
