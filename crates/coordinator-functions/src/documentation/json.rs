/*! Embedded documentation for JSON functions. */

use super::FunctionDocumentation;

pub static DOC_DYNAMICTYPE_82AAFD80: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the variant type name for each row of a `Dynamic` column.

For rows containing NULL, the function returns 'None'. For all other rows, it returns the actual data type
stored in that row of the Dynamic column (e.g., 'Int64', 'String', 'Array(Int64)')."#,
    syntax: r#"dynamic_type(dynamic)"#,
    arguments: r#"- `dynamic` — Dynamic column to inspect. [`Dynamic`](/reference/data-types/dynamic)"#,
    parameters: r#""#,
    returned_value: r#"Returns the type name of the value stored in each row, or 'None' for NULL values. [`String`](/reference/data-types/string)"#,
    examples: r#"**Inspecting types in Dynamic column**

```sql title=Query
CREATE TABLE test (d Dynamic) ENGINE = MemoryStore;
INSERT INTO test VALUES (NULL), (42), ('Hello, World!'), ([1, 2, 3]);
SELECT d, dynamic_type(d) FROM test;
```

```response title=Response
┌─d─────────────┬─dynamic_type(d)─┐
│ ᴺᵁᴸᴸ          │ None           │
│ 42            │ Int64          │
│ Hello, World! │ String         │
│ [1,2,3]       │ Array(Int64)   │
└───────────────┴────────────────┘
```
"#,
    introduced_in: r#"24.1.0"#,
    categories: r#"JSON"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ISVALIDJSON_2AD0E5DF: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Checks that the string passed is valid JSON.
"#,
    syntax: r#"is_valid_json(json)"#,
    arguments: r#"- `json` — JSON string to validate [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns `1` if the string is valid JSON, otherwise `0`. [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT is_valid_json('{"a": "hello", "b": [-100, 200.0, 300]}') = 1;
SELECT is_valid_json('not JSON') = 0;
```

```response title=Response
1
0
```

**Using integers to access both JSON arrays and JSON objects**

```sql title=Query
SELECT json_has_path('{"a": "hello", "b": [-100, 200.0, 300]}', 0);
SELECT json_has_path('{"a": "hello", "b": [-100, 200.0, 300]}', 1);
SELECT json_has_path('{"a": "hello", "b": [-100, 200.0, 300]}', 2);
SELECT json_has_path('{"a": "hello", "b": [-100, 200.0, 300]}', -1);
SELECT json_has_path('{"a": "hello", "b": [-100, 200.0, 300]}', -2);
SELECT json_has_path('{"a": "hello", "b": [-100, 200.0, 300]}', 3);
```

```response title=Response
0
1
1
1
1
1
0
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"JSON"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_JSONARRAYLENGTH_9AA0AE10: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the number of elements in the outermost JSON array.
The function returns `NULL` if input JSON string is invalid.
"#,
    syntax: r#"json_array_length(json)"#,
    arguments: r#"- `json` — String with valid JSON. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns the number of array elements if `json` is a valid JSON array string, otherwise returns `NULL`. [`Nullable(UInt64)`](/reference/data-types/nullable)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    json_array_length(''),
    json_array_length('[1,2,3]');
```

```response title=Response
┌─json_array_length('')─┬─json_array_length('[1,2,3]')─┐
│                ᴺᵁᴸᴸ │                          3 │
└─────────────────────┴────────────────────────────┘
```
"#,
    introduced_in: r#"23.2.0"#,
    categories: r#"JSON"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_JSONEXTRACT_B82FC22F: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Parses JSON and extracts a value with given data type.
"#,
    syntax: r#"json_extract(json[, indices_or_keys, ...], return_type)"#,
    arguments: r#"- `json` — JSON string to parse. [`String`](/reference/data-types/string)
- `indices_or_keys` — A list of zero or more arguments each of which can be either string or integer. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint)
- `return_type` — data type to return. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of specified data type if possible, otherwise returns the default value for that type."#,
    examples: r#"**Usage example**

```sql title=Query
SELECT json_extract('{"a": "hello", "b": [-100, 200.0, 300]}', 'Tuple(String, Array(Float64))') AS res;
```

```response title=Response
┌─res──────────────────────────────┐
│ ('hello',[-100,200,300])         │
└──────────────────────────────────┘
```
"#,
    introduced_in: r#"19.14.0"#,
    categories: r#"JSON"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_JSONEXTRACTARRAYRAW_2ED84E81: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns an array with elements of JSON array, each represented as unparsed string.
"#,
    syntax: r#"json_extract_array_raw(json[, indices_or_keys, ...])"#,
    arguments: r#"- `json` — JSON string to parse. [`String`](/reference/data-types/string)
- `indices_or_keys` — A list of zero or more arguments each of which can be either string or integer. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns an array of strings with JSON array elements. If the part is not an array or does not exist, an empty array will be returned. [`Array(String)`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT json_extract_array_raw('{"a": "hello", "b": [-100, 200.0, "hello"]}', 'b') AS res;
```

```response title=Response
┌─res──────────────────────────┐
│ ['-100','200.0','"hello"']   │
└──────────────────────────────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"JSON"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_JSONEXTRACTBOOL_32D71E4F: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Parses JSON and extracts a value of Bool type.
"#,
    syntax: r#"json_extract_bool(json[, indices_or_keys, ...])"#,
    arguments: r#"- `json` — JSON string to parse. [`String`](/reference/data-types/string)
- `indices_or_keys` — A list of zero or more arguments each of which can be either string or integer. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a Bool value if it exists, otherwise returns `0`. [`Bool`](/reference/data-types/boolean)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT json_extract_bool('{"passed": true}', 'passed') AS res;
```

```response title=Response
┌─res─┐
│   1 │
└─────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"JSON"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_JSONEXTRACTFLOAT_05DC9D8D: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Parses JSON and extracts a value of Float type.
"#,
    syntax: r#"json_extract_float(json[, indices_or_keys, ...])"#,
    arguments: r#"- `json` — JSON string to parse. [`String`](/reference/data-types/string)
- `indices_or_keys` — A list of zero or more arguments each of which can be either string or integer. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a Float value if it exists, otherwise returns `0`. [`Float64`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT json_extract_float('{"a": "hello", "b": [-100, 200.0, 300]}', 'b', 2) AS res;
```

```response title=Response
┌─res─┐
│ 200 │
└─────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"JSON"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_JSONEXTRACTINT_41583784: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Parses JSON and extracts a value of Int type.
"#,
    syntax: r#"json_extract_int(json[, indices_or_keys, ...])"#,
    arguments: r#"- `json` — JSON string to parse. [`String`](/reference/data-types/string)
- `indices_or_keys` — A list of zero or more arguments each of which can be either string or integer. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns an Int value if it exists, otherwise returns `0`. [`Int64`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT json_extract_int('{"a": "hello", "b": [-100, 200.0, 300]}', 'b', 1) AS res;
```

```response title=Response
┌──res─┐
│ -100 │
└──────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"JSON"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_JSONEXTRACTKEYS_B8C69002: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Parses a JSON string and extracts the keys.
"#,
    syntax: r#"json_extract_keys(json[, indices_or_keys, ...])"#,
    arguments: r#"- `json` — JSON string to parse. [`String`](/reference/data-types/string)
- `indices_or_keys` — A list of zero or more arguments each of which can be either string or integer. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns an array with the keys of the JSON object. [`Array(String)`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT json_extract_keys('{"a": "hello", "b": [-100, 200.0, 300]}') AS res;
```

```response title=Response
┌─res─────────┐
│ ['a','b']   │
└─────────────┘
```
"#,
    introduced_in: r#"21.11.0"#,
    categories: r#"JSON"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_JSONEXTRACTKEYSANDVALUES_B907A3BF: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Parses key-value pairs from a JSON where the values are of the given data type.
"#,
    syntax: r#"json_extract_keys_and_values(json[, indices_or_keys, ...], value_type)"#,
    arguments: r#"- `json` — JSON string to parse. [`String`](/reference/data-types/string)
- `indices_or_keys` — A list of zero or more arguments each of which can be either string or integer. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint)
- `value_type` — data type of the values. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns an array of tuples with the parsed key-value pairs. [`Array(Tuple(String, value_type))`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT json_extract_keys_and_values('{"x": {"a": 5, "b": 7, "c": 11}}', 'x', 'Int8') AS res
```

```response title=Response
┌─res────────────────────────┐
│ [('a',5),('b',7),('c',11)] │
└────────────────────────────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"JSON"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_JSONEXTRACTRAW_453C12CA: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns a part of JSON as unparsed string.
"#,
    syntax: r#"json_extract_raw(json[, indices_or_keys, ...])"#,
    arguments: r#"- `json` — JSON string to parse. [`String`](/reference/data-types/string)
- `indices_or_keys` — A list of zero or more arguments each of which can be either string or integer. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns the part of JSON as an unparsed string. If the part does not exist or has a wrong type, an empty string will be returned. [`String`](/reference/data-types/string)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT json_extract_raw('{"a": "hello", "b": [-100, 200.0, 300]}', 'b') AS res;
```

```response title=Response
┌─res──────────────┐
│ [-100,200.0,300] │
└──────────────────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"JSON"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_JSONEXTRACTSTRING_0F970CEA: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Parses JSON and extracts a value of String type.
"#,
    syntax: r#"json_extract_string(json[, indices_or_keys, ...])"#,
    arguments: r#"- `json` — JSON string to parse. [`String`](/reference/data-types/string)
- `indices_or_keys` — A list of zero or more arguments each of which can be either string or integer. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a String value if it exists, otherwise returns an empty string. [`String`](/reference/data-types/string)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT json_extract_string('{"a": "hello", "b": [-100, 200.0, 300]}', 'a') AS res;
```

```response title=Response
┌─res───┐
│ hello │
└───────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"JSON"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_JSONHAS_DB81890B: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Checks for the existence of the provided value(s) in the JSON document.
"#,
    syntax: r#"json_has_path(json[ ,indices_or_keys, ...])"#,
    arguments: r#"- `json` — JSON string to parse [`String`](/reference/data-types/string)
- `[ ,indices_or_keys, ...]` — A list of zero or more arguments. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns `1` if the value exists in `json`, otherwise `0` [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT json_has_path('{"a": "hello", "b": [-100, 200.0, 300]}', 'b') = 1;
SELECT json_has_path('{"a": "hello", "b": [-100, 200.0, 300]}', 'b', 4) = 0;
```

```response title=Response
1
0
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"JSON"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_JSONLENGTH_EB27AAF0: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Return the length of a JSON array or a JSON object.
If the value does not exist or has the wrong type, `0` will be returned.
"#,
    syntax: r#"json_length(json [, indices_or_keys, ...])"#,
    arguments: r#"- `json` — JSON string to parse [`String`](/reference/data-types/string)
- `[, indices_or_keys, ...]` — Optional. A list of zero or more arguments. [`String`](/reference/data-types/string) or [`(U)Int8/16/32/64`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns the length of the JSON array or JSON object, otherwise returns `0` if the value does not exist or has the wrong type. [`UInt64`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT json_length('{"a": "hello", "b": [-100, 200.0, 300]}', 'b') = 3;
SELECT json_length('{"a": "hello", "b": [-100, 200.0, 300]}') = 2;
```

```response title=Response
1
1
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"JSON"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_JSONMERGEPATCH_50E9AC82: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the merged JSON object string which is formed by merging multiple JSON objects.
"#,
    syntax: r#"json_merge_patch(json1[, json2, ...])"#,
    arguments: r#"- `json1[, json2, ...]` — One or more strings with valid JSON. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns the merged JSON object string, if the JSON object strings are valid. [`String`](/reference/data-types/string)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT json_merge_patch('{"a":1}', '{"name": "joey"}', '{"name": "tom"}', '{"name": "zoey"}') AS res;
```

```response title=Response
┌─res───────────────────┐
│ {"a":1,"name":"zoey"} │
└───────────────────────┘
```
"#,
    introduced_in: r#"23.10.0"#,
    categories: r#"JSON"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_JSONTYPE_477B28BE: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Return the type of a JSON value. If the value does not exist, `Null=0` will be returned.
"#,
    syntax: r#"json_type(json[, indices_or_keys, ...])"#,
    arguments: r#"- `json` — JSON string to parse [`String`](/reference/data-types/string)
- `json[, indices_or_keys, ...]` — A list of zero or more arguments, each of which can be either string or integer. [`String`](/reference/data-types/string) or [`(U)Int8/16/32/64`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns the type of a JSON value as a string, otherwise if the value doesn't exist it returns `Null=0` [`Enum`](/reference/data-types/enum)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT json_type('{"a": "hello", "b": [-100, 200.0, 300]}') = 'Object';
SELECT json_type('{"a": "hello", "b": [-100, 200.0, 300]}', 'a') = 'String';
SELECT json_type('{"a": "hello", "b": [-100, 200.0, 300]}', 'b') = 'Array';
```

```response title=Response
1
1
1
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"JSON"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOJSONSTRING_FF90F0B0: FunctionDocumentation = FunctionDocumentation {
    description: r#"Serializes a value to JSON text. Numbers are emitted without quotes. Non-finite floating-point values become null. Enum values are emitted as their names. Arrays, tuples, maps, and other supported values are serialized recursively."#,
    syntax: r#"to_json_string(value)"#,
    arguments: r#"- `value` — Value to serialize. Value may be of any data type. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns the JSON representation of the value. [`String`](/reference/data-types/string)"#,
    examples: r#"```sql
SELECT to_json_string(map('key1', 1, 'key2', 2));
```

```text
{"key1":1,"key2":2}
```

```sql
SELECT to_json_string(tuple(1.25, NULL, to_float64('nan'), to_float64('inf')));
```

```text
[1.25,null,null,null]
```
"#,
    introduced_in: r#"21.7.0"#,
    categories: r#"JSON"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_JSON_BUILD_OBJECT: FunctionDocumentation = FunctionDocumentation {
    description: r#"Constructs a JSON object string from an even number of alternating key and value arguments, encoding SQL `NULL` values as JSON `null`."#,
    syntax: r#"json_build_object([key1, val1, ...])"#,
    arguments: r#"- `keyN` — Non-NULL string key.
- `valN` — Value of any supported SQL type."#,
    parameters: r#""#,
    returned_value: r#"JSON object encoded as a [`String`](/reference/data-types/string)."#,
    examples: r#"```sql
SELECT json_build_object('id', 1, 'name', 'alice', 'active', true);
```"#,
    introduced_in: r#"0.1.41"#,
    categories: r#"JSON"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_JSON_BUILD_ARRAY: FunctionDocumentation = FunctionDocumentation {
    description: r#"Constructs a JSON array string from zero or more arguments of any SQL types, encoding SQL `NULL` values as JSON `null`."#,
    syntax: r#"json_build_array([val1, val2, ...])"#,
    arguments: r#"- `valN` — Value of any supported SQL type."#,
    parameters: r#""#,
    returned_value: r#"JSON array encoded as a [`String`](/reference/data-types/string)."#,
    examples: r#"```sql
SELECT json_build_array(1, 'two', true, NULL);
```"#,
    introduced_in: r#"0.1.41"#,
    categories: r#"JSON"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_JSON_SET: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns a modified copy of a JSON document after inserting or updating values at one or more JSONPath (`$.a.b[0]`) or path-array (`['a', 'b']`) locations."#,
    syntax: r#"json_set(doc, path1, val1[, path2, val2, ...])"#,
    arguments: r#"- `doc` — Input JSON string.
- `pathN` — JSONPath string or `Array(String)` path.
- `valN` — Value to insert or replace at `pathN`."#,
    parameters: r#""#,
    returned_value: r#"Updated JSON document string (or `NULL` if `doc` is `NULL`)."#,
    examples: r#"```sql
SELECT json_set('{"a": 1}', '$.b', 2);
```"#,
    introduced_in: r#"0.1.41"#,
    categories: r#"JSON"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_JSON_REMOVE: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns a modified copy of a JSON document after removing one or more JSONPath (`$.a.b[0]`) or path-array (`['a', 'b']`) locations if present."#,
    syntax: r#"json_remove(doc, path1[, path2, ...])"#,
    arguments: r#"- `doc` — Input JSON string.
- `pathN` — JSONPath string or `Array(String)` path to remove."#,
    parameters: r#""#,
    returned_value: r#"Updated JSON document string (or `NULL` if `doc` is `NULL`)."#,
    examples: r#"```sql
SELECT json_remove('{"a": 1, "b": 2}', '$.a');
```"#,
    introduced_in: r#"0.1.41"#,
    categories: r#"JSON"#,
    deterministic: Some(true),
    higher_order: Some(false),
};
