/*! Embedded documentation for system, sequence, internal, and miscellaneous functions. */

use super::FunctionDocumentation;

pub static DOC_VERSION: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the running CoordinatorDB release version string."#,
    syntax: r#"version()"#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#"CoordinatorDB version string. [`String`](/reference/data-types/string)"#,
    examples: r#"```sql
SELECT version();
```"#,
    introduced_in: r#"0.1.22"#,
    categories: r#"Other"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_CURRENT_USER: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the authenticated user name of the current session (or `'default'` when authentication is not configured)."#,
    syntax: r#"current_user()"#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#"Current session user name. [`String`](/reference/data-types/string)"#,
    examples: r#"```sql
SELECT current_user();
```"#,
    introduced_in: r#"0.1.22"#,
    categories: r#"Other"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_CURRENT_ROLES: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the sorted list of role names currently active for the authenticated user in this session (reflecting `SET ROLE` and transitive role inheritance)."#,
    syntax: r#"current_roles()"#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#"Sorted array of active role names. [`Array(String)`](/reference/data-types/array)"#,
    examples: r#"```sql
SELECT current_roles();
```"#,
    introduced_in: r#"0.1.39"#,
    categories: r#"Other"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_UPTIME: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the number of whole seconds elapsed since the CoordinatorDB server or engine instance started, captured once per statement."#,
    syntax: r#"uptime()"#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#"Elapsed uptime in seconds. [`UInt64`](/reference/data-types/int-uint)"#,
    examples: r#"```sql
SELECT uptime();
```"#,
    introduced_in: r#"0.1.22"#,
    categories: r#"Other"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_HOST_NAME: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the operating-system hostname of the node executing the query."#,
    syntax: r#"host_name()"#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#"Server hostname string. [`String`](/reference/data-types/string)"#,
    examples: r#"```sql
SELECT host_name();
```"#,
    introduced_in: r#"0.1.22"#,
    categories: r#"Other"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_CURRENT_SCHEMA: FunctionDocumentation = FunctionDocumentation {
    description: r#"Alias for `current_database()`. Returns the active database name for the current session."#,
    syntax: r#"current_schema()"#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#"Current database name. [`String`](/reference/data-types/string)"#,
    examples: r#"```sql
SELECT current_schema();
```"#,
    introduced_in: r#"0.1.22"#,
    categories: r#"Other"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_DATABASE: FunctionDocumentation = FunctionDocumentation {
    description: r#"Alias for `current_database()`. Returns the active database name for the current session."#,
    syntax: r#"database()"#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#"Current database name. [`String`](/reference/data-types/string)"#,
    examples: r#"```sql
SELECT database();
```"#,
    introduced_in: r#"0.1.22"#,
    categories: r#"Other"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_CONNECTION_ID: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the unique UUIDv4 identifier of the active client connection (matching `system.client_connections.connection_id`) or embedded session."#,
    syntax: r#"connection_id()"#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#"Connection identifier. [`UUID`](/reference/data-types/uuid)"#,
    examples: r#"```sql
SELECT connection_id();
```"#,
    introduced_in: r#"0.1.22"#,
    categories: r#"Other"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_CURRVAL: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the value most recently obtained by `nextval` for the named sequence in the current session."#,
    syntax: r#"currval(sequence_name)"#,
    arguments: r#"- `sequence_name` — Sequence name (`'seq'` or `'db.seq'`)."#,
    parameters: r#""#,
    returned_value: r#"The most recent sequence value in this session."#,
    examples: r#"```sql
SELECT nextval('order_id_seq'), currval('order_id_seq');
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Sequences"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_LASTVAL: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the value most recently obtained by `nextval` from any sequence in the current session."#,
    syntax: r#"lastval()"#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#"The most recent sequence value returned by `nextval` in this session."#,
    examples: r#"```sql
SELECT nextval('order_id_seq');
SELECT lastval();
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Sequences"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_NEXTVAL: FunctionDocumentation = FunctionDocumentation {
    description: r#"Advances the named sequence and returns its next value. Sequence advances are durable and are not rolled back on transaction ROLLBACK."#,
    syntax: r#"nextval(sequence_name)"#,
    arguments: r#"- `sequence_name` — Sequence name (`'seq'` or `'db.seq'`)."#,
    parameters: r#""#,
    returned_value: r#"The next integer value generated by the sequence."#,
    examples: r#"```sql
CREATE SEQUENCE order_id_seq START WITH 100 INCREMENT BY 1;
SELECT nextval('order_id_seq');
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Sequences"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_SETVAL: FunctionDocumentation = FunctionDocumentation {
    description: r#"Sets the current counter value and optional `is_called` flag of the named sequence and returns the set value."#,
    syntax: r#"setval(sequence_name, value[, is_called])"#,
    arguments: r#"- `sequence_name` — Sequence name (`'seq'` or `'db.seq'`).
- `value` — New counter value within the sequence bounds.
- `is_called` — Optional boolean (default `true`): when `true`, the next `nextval` advances by `increment`; when `false`, the next `nextval` returns `value`."#,
    parameters: r#""#,
    returned_value: r#"The value that was set."#,
    examples: r#"```sql
SELECT setval('order_id_seq', 500, false);
SELECT nextval('order_id_seq');
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Sequences"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_CASEWITHEXPRESSION_B5E99DD2: FunctionDocumentation = FunctionDocumentation {
    description: r#"This function is used internally by the query engine (for example by the query planner or by other functions) and is not part of the public interface. It should not be used directly and may change or be removed at any time."#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#"Internal"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_CURRENTDATABASE_C29416A7: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the name of the current database.
Useful in table engine parameters of `CREATE TABLE` queries where you need to specify the database.

Also see the [`SET` statement](/reference/statements/use).
"#,
    syntax: r#"current_database()"#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#"Returns the current database name. [`String`](/reference/data-types/string)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT current_database()
```

```response title=Response
┌─current_database()─┐
│ default           │
└───────────────────┘
```

**SQL standard syntax without parentheses**

```sql title=Query
SELECT CURRENT_DATABASE
```

```response title=Response
┌─CURRENT_DATABASE─┐
│ default          │
└──────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Other"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_DEFAULTVALUEOFTYPENAME_A20ACDF6: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the default value for the given type name.
"#,
    syntax: r#"default_value_for_type(type)"#,
    arguments: r#"- `type` — A string representing a type name. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns the default value for the given type name: `0` for numbers, an empty string for strings, or `NULL` for Nullable [`UInt8`](/reference/data-types/int-uint) or [`String`](/reference/data-types/string) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT default_value_for_type('Int8');
```

```response title=Response
┌─default_value_for_type('Int8')─┐
│                              0 │
└────────────────────────────────┘
```

**Nullable example**

```sql title=Query
SELECT default_value_for_type('Nullable(Int8)');
```

```response title=Response
┌─default_value_for_type('Nullable(Int8)')─┐
│                                     ᴺᵁᴸᴸ │
└──────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Other"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

#[allow(dead_code)]
pub static DOC_FILE_8C7DD922: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Reads a file as a string and loads the data into the specified column.
The file content is not interpreted.

Also see the [`file`](/reference/functions/table-functions/file) table function.
"#,
    syntax: r#"file(path[, default])"#,
    arguments: r#"- `path` — The path of the file relative to the `user_files_path`. Supports wildcards `*`, `**`, `?`, `{abc,def}` and `{N..M}` where `N`, `M` are numbers and `'abc', 'def'` are strings. [`String`](/reference/data-types/string)
- `default` — The value returned if the file does not exist or cannot be accessed. [`String`](/reference/data-types/string) or [`NULL`](/reference/syntax#null)"#,
    parameters: r#""#,
    returned_value: r#"Returns the file content as a string. [`String`](/reference/data-types/string)"#,
    examples: r#"**Insert files into a table**

```sql title=Query
INSERT INTO table SELECT file('a.txt'), file('b.txt');
```
"#,
    introduced_in: r#"21.3.0"#,
    categories: r#"Other"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_FINALIZEAGGREGATION_09555B2E: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Given an aggregation state, this function returns the result of aggregation (or the finalized state when using a [-State](/reference/functions/aggregate-functions/combinators#-state) combinator)."#,
    syntax: r#"finalize_aggregation(state)"#,
    arguments: r#"- `state` — State of aggregation. [`AggregateFunction`](/reference/data-types/aggregatefunction)"#,
    parameters: r#""#,
    returned_value: r#"Returns the finalized result of aggregation. [`Any`](/reference/data-types)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT finalize_aggregation(arrayReduce('maxState', [1, 2, 3]));
```

```response title=Response
┌─finalize_aggregation(arrayReduce('maxState', [1, 2, 3]))─┐
│                                                       3 │
└─────────────────────────────────────────────────────────┘
```

**Combined with initializeAggregation**

```sql title=Query
SET allow_deprecated_error_prone_window_functions = 1;
WITH initializeAggregation('sumState', number) AS one_row_sum_state
SELECT
    number,
    finalize_aggregation(one_row_sum_state) AS one_row_sum,
    runningAccumulate(one_row_sum_state) AS cumulative_sum
FROM numbers(5);
```

```response title=Response
┌─number─┬─one_row_sum─┬─cumulative_sum─┐
│      0 │           0 │              0 │
│      1 │           1 │              1 │
│      2 │           2 │              3 │
│      3 │           3 │              6 │
│      4 │           4 │             10 │
└────────┴─────────────┴────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Other"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_IDENTITY_FF483D1F: FunctionDocumentation = FunctionDocumentation {
    description: r#"
This function returns the argument you pass to it, which is useful for debugging and testing. It lets you bypass index usage to see full scan performance instead. The query analyzer ignores anything inside identity functions when looking for indexes to use, and it also disables constant folding."#,
    syntax: r#"identity(x)"#,
    arguments: r#"- `x` — Input value. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns the input value unchanged. [`Any`](/reference/data-types)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT identity(42)
```

```response title=Response
42
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Other"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_IGNORE_567BC1D2: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Accepts arbitrary arguments and unconditionally returns `0`.
"#,
    syntax: r#"ignore(x)"#,
    arguments: r#"- `x` — An input value which is unused and passed only so as to avoid a syntax error. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Always returns `0`. [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"```sql
SELECT ignore(0, 'DataStream', NULL);
```

```text
0
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Other"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ISCONSTANT_82C2AB82: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns whether the argument is a constant expression.
A constant expression is an expression whose result is known during query analysis, i.e. before execution.
For example, expressions over [literals](/reference/syntax#literals) are constant expressions.
This function is mostly intended for development, debugging and demonstration.
"#,
    syntax: r#"is_constant(x)"#,
    arguments: r#"- `x` — An expression to check. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns `1` if `x` is constant, `0` if `x` is non-constant. [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"**Constant expression**

```sql title=Query
SELECT is_constant(x + 1)
FROM (SELECT 43 AS x)
```

```response title=Response
┌─is_constant(plus(x, 1))─┐
│                      1 │
└────────────────────────┘
```

**Constant with function**

```sql title=Query
WITH 3.14 AS pi
SELECT is_constant(cos(pi))
```

```response title=Response
┌─is_constant(cos(pi))─┐
│                   1 │
└─────────────────────┘
```

**Non-constant expression**

```sql title=Query
SELECT is_constant(number)
FROM numbers(1)
```

```response title=Response
┌─is_constant(number)─┐
│                  0 │
└────────────────────┘
```

**Behavior of the now() function**

```sql title=Query
SELECT is_constant(now())
```

```response title=Response
┌─is_constant(now())─┐
│                 1 │
└───────────────────┘
```
"#,
    introduced_in: r#"20.3.0"#,
    categories: r#"Other"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_REALIZE_84802970: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Turns a constant into a full column containing a single value.
Full columns and constants are represented differently in memory.
Functions usually execute different code for normal and constant arguments, although the result should typically be the same.
This function can be used to debug this behavior."#,
    syntax: r#"materialize(x)"#,
    arguments: r#"- `x` — A constant. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns a full column containing the constant value. [`Any`](/reference/data-types)"#,
    examples: r#"**Usage example**

```sql title=Query
-- In the example below the `countMatches` function expects a constant second argument.
-- This behaviour can be debugged by using the `materialize` function to turn a constant into a full column,
-- verifying that the function throws an error for a non-constant argument.

SELECT countMatches('foobarfoo', 'foo');
SELECT countMatches('foobarfoo', materialize('foo'));
```

```response title=Response
2
Code: 44. DB::Exception: Received from localhost:9000. DB::Exception: Illegal type of argument #2 'pattern' of function countMatches, expected constant String, got String
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Other"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_NESTED_83D3784E: FunctionDocumentation = FunctionDocumentation {
    description: r#"
This is a function used internally by the query engine and not meant to be used directly.

Returns the array of tuples from multiple arrays.

The first argument must be a constant array of Strings determining the names of the resulting Tuple.
The other arguments must be arrays of the same size."#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#"**nested**

```sql title=Query
SELECT nested(['keys', 'values'], ['key_1', 'key_2'], ['value_1','value_2'])
```
"#,
    introduced_in: r#"23.2.0"#,
    categories: r#"Internal"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_THROWIF_C6220ABF: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Throw an exception if argument x is true.
To use the `error_code` argument, configuration parameter `allow_custom_error_code_in_throw` must be enabled."#,
    syntax: r#"throw_if(x[, message[, error_code]])"#,
    arguments: r#"- `x` — The condition to check. [`Any`](/reference/data-types)
- `message` — Optional. Custom error message. [`const String`](/reference/data-types/string)
- `error_code` — Optional. Custom error code. [`const Int8/16/32`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns `0` if the condition is false, throws an exception if the condition is true. [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT throw_if(number = 3, 'Too many') FROM numbers(10);
```

```response title=Response
↙ Progress: 0.00 rows, 0.00 B (0.00 rows/s., 0.00 B/s.) Received exception from server (version 19.14.1):
Code: 395. DB::Exception: Received from localhost:9000. DB::Exception: Too many.
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Other"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOTYPENAME_554F088E: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the type name of the passed argument.
If `NULL` is passed, the function returns type `Nullable(Nothing)`, which corresponds to the engine's internal `NULL` representation.
"#,
    syntax: r#"toTypeName(x)"#,
    arguments: r#"- `x` — A value of arbitrary type. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns the data type name of the input value. [`String`](/reference/data-types/string)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT toTypeName(123)
```

```response title=Response
┌─toTypeName(123)─┐
│ UInt8           │
└─────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Other"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_VARIANTELEMENT_1D151468: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Extracts a column with specified type from a `Variant` column."#,
    syntax: r#"variant_element(variant, type_name[, default_value])"#,
    arguments: r#"- `variant` — Variant column. [`Variant`](/reference/data-types/variant)
- `type_name` — The name of the variant type to extract. [`String`](/reference/data-types/string)
- `default_value` — The default value that will be used if variant doesn't have variant with specified type. Can be any type. Optional. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns a column with the specified variant type extracted from the Variant column. [`Any`](/reference/data-types)"#,
    examples: r#"**Usage example**

```sql title=Query
CREATE TABLE test (v Variant(UInt64, String, Array(UInt64))) ENGINE = MemoryStore;
INSERT INTO test VALUES (NULL), (42), ('Hello, World!'), ([1, 2, 3]);
SELECT v, variant_element(v, 'String'), variant_element(v, 'UInt64'), variant_element(v, 'Array(UInt64)') FROM test;
```

```response title=Response
┌─v─────────────┬─variant_element(v, 'String')─┬─variant_element(v, 'UInt64')─┬─variant_element(v, 'Array(UInt64)')─┐
│ ᴺᵁᴸᴸ          │ ᴺᵁᴸᴸ                        │                        ᴺᵁᴸᴸ │ []                                 │
│ 42            │ ᴺᵁᴸᴸ                        │                          42 │ []                                 │
│ Hello, World! │ Hello, World!               │                        ᴺᵁᴸᴸ │ []                                 │
│ [1,2,3]       │ ᴺᵁᴸᴸ                        │                        ᴺᵁᴸᴸ │ [1,2,3]                            │
└───────────────┴─────────────────────────────┴─────────────────────────────┴────────────────────────────────────┘
```
"#,
    introduced_in: r#"25.2.0"#,
    categories: r#"Other"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_VARIANTTYPE_5DCD035B: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the variant type name for each row of `Variant` column. If row contains NULL, it returns 'None' for it."#,
    syntax: r#"variant_type(variant)"#,
    arguments: r#"- `variant` — Variant column. [`Variant`](/reference/data-types/variant)"#,
    parameters: r#""#,
    returned_value: r#"Returns an Enum column with variant type name for each row. [`Enum`](/reference/data-types/enum)"#,
    examples: r#"**Usage example**

```sql title=Query
CREATE TABLE test (v Variant(UInt64, String, Array(UInt64))) ENGINE = MemoryStore;
INSERT INTO test VALUES (NULL), (42), ('Hello, World!'), ([1, 2, 3]);
SELECT variant_type(v) FROM test;
```

```response title=Response
┌─variant_type(v)─┐
│ None           │
│ UInt64         │
│ String         │
│ Array(UInt64)  │
└────────────────┘
```
"#,
    introduced_in: r#"24.2.0"#,
    categories: r#"Other"#,
    deterministic: Some(true),
    higher_order: Some(false),
};
