/*! Embedded documentation for map and tuple functions. */

use super::FunctionDocumentation;

pub static DOC_EXTRACTKEYVALUEPAIRS_A52894F4: FunctionDocumentation = FunctionDocumentation {
    description: r#"Extracts key-value pairs from any string. The string does not need to be 100% structured in a key value pair format;

It can contain noise (e.g. log files). The key-value pair format to be interpreted should be specified via function arguments.

A key-value pair consists of a key followed by a `key_value_delimiter` and a value. Quoted keys and values are also supported. Key value pairs must be separated by pair delimiters.

**Syntax**
```sql
map_from_string(data, [key_value_delimiter], [pair_delimiter], [quoting_character], [unexpected_quoting_character_strategy])
```

**Arguments**
- `data` - String to extract key-value pairs from. [String](/reference/data-types/string) or [FixedString](/reference/data-types/fixedstring).
- `key_value_delimiter` - Character to be used as delimiter between the key and the value. Defaults to `:`. [String](/reference/data-types/string) or [FixedString](/reference/data-types/fixedstring).
- `pair_delimiters` - Set of character to be used as delimiters between pairs. Defaults to `\space`, `,` and `;`. [String](/reference/data-types/string) or [FixedString](/reference/data-types/fixedstring).
- `quoting_character` - Character to be used as quoting character. Defaults to `"`. [String](/reference/data-types/string) or [FixedString](/reference/data-types/fixedstring).
- `unexpected_quoting_character_strategy` - Strategy to handle quoting characters in unexpected places during `read_key` and `read_value` phase. Possible values: `invalid`, `accept` and `promote`. Invalid will discard key/value and transition back to `WAITING_KEY` state. Accept will treat it as a normal character. Promote will transition to `READ_QUOTED_{KEY/VALUE}` state and start from next character. The default value is `PROMOTE`

**Returned values**
- The extracted key-value pairs in a Map(String, String).

**Examples**

Query:

**Simple case**
```sql
arthur :) select map_from_string('name:neymar, age:31 team:psg,nationality:brazil') as kv

SELECT map_from_string('name:neymar, age:31 team:psg,nationality:brazil') as kv

Query id: f9e0ca6f-3178-4ee2-aa2c-a5517abb9cee

┌─kv──────────────────────────────────────────────────────────────────────┐
│ {'name':'neymar','age':'31','team':'psg','nationality':'brazil'}        │
└─────────────────────────────────────────────────────────────────────────┘
```

**Single quote as quoting character**
```sql
arthur :) select map_from_string('name:\'neymar\';\'age\':31;team:psg;nationality:brazil,last_key:last_value', ':', ';,', '\'') as kv

SELECT map_from_string('name:\'neymar\';\'age\':31;team:psg;nationality:brazil,last_key:last_value', ':', ';,', '\'') as kv

Query id: 0e22bf6b-9844-414a-99dc-32bf647abd5e

┌─kv───────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┐
│ {'name':'neymar','age':'31','team':'psg','nationality':'brazil','last_key':'last_value'}                                 │
└──────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┘
```

unexpected_quoting_character_strategy examples:

unexpected_quoting_character_strategy=invalid

```sql
SELECT map_from_string('name"abc:5', ':', ' ,;', '\"', 'INVALID') as kv;
```

```text
┌─kv────────────────┐
│ {'abc':'5'}       │
└───────────────────┘
```

```sql
SELECT map_from_string('name"abc":5', ':', ' ,;', '\"', 'INVALID') as kv;
```

```text
┌─kv──┐
│ {}  │
└─────┘
```

unexpected_quoting_character_strategy=accept

```sql
SELECT map_from_string('name"abc:5', ':', ' ,;', '\"', 'ACCEPT') as kv;
```

```text
┌─kv────────────────┐
│ {'name"abc':'5'}  │
└───────────────────┘
```

```sql
SELECT map_from_string('name"abc":5', ':', ' ,;', '\"', 'ACCEPT') as kv;
```

```text
┌─kv─────────────────┐
│ {'name"abc"':'5'}  │
└────────────────────┘
```

unexpected_quoting_character_strategy=promote

```sql
SELECT map_from_string('name"abc:5', ':', ' ,;', '\"', 'PROMOTE') as kv;
```

```text
┌─kv──┐
│ {}  │
└─────┘
```

```sql
SELECT map_from_string('name"abc":5', ':', ' ,;', '\"', 'PROMOTE') as kv;
```

```text
┌─kv───────────┐
│ {'abc':'5'}  │
└──────────────┘
```

**Escape sequences without escape sequences support**
```sql
arthur :) select map_from_string('age:a\\x0A\\n\\0') as kv

SELECT map_from_string('age:a\\x0A\\n\\0') AS kv

Query id: e9fd26ee-b41f-4a11-b17f-25af6fd5d356

┌─kv─────────────────────┐
│ {'age':'a\\x0A\\n\\0'} │
└────────────────────────┘
```"#,
    syntax: r#"map_from_string(data, [key_value_delimiter], [pair_delimiter], [quoting_character], [unexpected_quoting_character_strategy])"#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#"23.4.0"#,
    categories: r#"Map"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_MAP_1D78DC8E: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Creates a value of type `Map(key, value)` from key-value pairs."#,
    syntax: r#"map(key1, value1[, key2, value2, ...])"#,
    arguments: r#"- `key_n` — The keys of the map entries. [`Any`](/reference/data-types)
- `value_n` — The values of the map entries. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns a map containing key:value pairs. [`Map(Any, Any)`](/reference/data-types/map)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT map('key1', number, 'key2', number * 2) FROM numbers(3)
```

```response title=Response
{'key1':0,'key2':0}
{'key1':1,'key2':2}
{'key1':2,'key2':4}
```
"#,
    introduced_in: r#"21.1.0"#,
    categories: r#"Map"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_MAPADD_425856B4: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Collect all the keys and sum corresponding values."#,
    syntax: r#"map_add(arg1[, arg2, ...])"#,
    arguments: r#"- `arg1[, arg2, ...]` — Maps or tuples of two arrays in which items in the first array represent keys, and the second array contains values for each key. [`Map(K, V)`](/reference/data-types/map) or [`Tuple(Array(T), Array(T))`](/reference/data-types/tuple)"#,
    parameters: r#""#,
    returned_value: r#"Returns a map or returns a tuple, where the first array contains the sorted keys and the second array contains values. [`Map(K, V)`](/reference/data-types/map) or [`Tuple(Array(T), Array(T))`](/reference/data-types/tuple)"#,
    examples: r#"**With Map type**

```sql title=Query
SELECT map_add(map(1, 1), map(1, 1))
```

```response title=Response
{1:2}
```

**With tuple**

```sql title=Query
SELECT map_add(([to_uint8(1), 2], [1, 1]), ([to_uint8(1), 2], [1, 1]))
```

```response title=Response
([1, 2], [2, 2])
```
"#,
    introduced_in: r#"20.7.0"#,
    categories: r#"Map"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_MAPAPPLY_186AC663: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Applies a function to each element of a map."#,
    syntax: r#"map_apply(func, map)"#,
    arguments: r#"- `func` — Lambda function. [`Lambda function`](/reference/functions/regular-functions/overview#arrow-operator-and-lambda)
- `map` — Map to apply function to. [`Map(K, V)`](/reference/data-types/map)"#,
    parameters: r#""#,
    returned_value: r#"Returns a new map obtained from the original map by application of `func` for each element. [`Map(K, V)`](/reference/data-types/map)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT map_apply((k, v) -> (k, v * 2), map('k1', 1, 'k2', 2))
```

```response title=Response
{'k1':2,'k2':4}
```
"#,
    introduced_in: r#"22.3.0"#,
    categories: r#"Map"#,
    deterministic: Some(true),
    higher_order: Some(true),
};

pub static DOC_MAPCONCAT_9BEED1E9: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Concatenates multiple maps based on the equality of their keys.
If elements with the same key exist in more than one input map, all elements are added to the result map, but only the first one is accessible via operator []."#,
    syntax: r#"map_concat(maps)"#,
    arguments: r#"- `maps` — Arbitrarily many maps. [`Map`](/reference/data-types/map)"#,
    parameters: r#""#,
    returned_value: r#"Returns a map with concatenated maps passed as arguments. [`Map`](/reference/data-types/map)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT map_concat(map('k1', 'v1'), map('k2', 'v2'))
```

```response title=Response
{'k1':'v1','k2':'v2'}
```
"#,
    introduced_in: r#"23.4.0"#,
    categories: r#"Map"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_MAPCONTAINSKEY_559AB2A6: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Determines if a key is contained in a map."#,
    syntax: r#"map_contains_key(map, key)"#,
    arguments: r#"- `map` — Map to search in. [`Map(K, V)`](/reference/data-types/map)
- `key` — Key to search for. Type must match the key type of the map. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns 1 if map contains key, 0 if not. [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT map_contains_key(map('k1', 'v1', 'k2', 'v2'), 'k1')
```

```response title=Response
1
```
"#,
    introduced_in: r#"21.2.0"#,
    categories: r#"Map"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_MAPEXTRACTKEYLIKE_5E7B7456: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Give a map with string keys and a `LIKE` pattern, this function returns a map with elements where the key matches the pattern."#,
    syntax: r#"map_filter_keys_like(map, pattern)"#,
    arguments: r#"- `map` — Map to extract from. [`Map(K, V)`](/reference/data-types/map)
- `pattern` — Pattern to match keys against. [`const String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a map containing elements the key matching the specified pattern. If no elements match the pattern, an empty map is returned. [`Map(K, V)`](/reference/data-types/map)"#,
    examples: r#"**Usage example**

```sql title=Query
CREATE TABLE tab (a Map(String, String))
ENGINE = ColumnStore
ORDER BY tuple();

INSERT INTO tab SELECT map('abc', 'abc', 'def', 'def') UNION ALL SELECT map('hij', 'hij', 'klm', 'klm');

SELECT map_filter_keys_like(a, 'a%') FROM tab;
```

```response title=Response
┌─map_filter_keys_like(a, 'a%')─┐
│ {'abc':'abc'}              │
│ {}                         │
└────────────────────────────┘
```
"#,
    introduced_in: r#"23.4.0"#,
    categories: r#"Map"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_MAPFILTER_FB21CD8D: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Filters a map by applying a function to each map element."#,
    syntax: r#"map_filter(func, map)"#,
    arguments: r#"- `func` — Lambda function. [`Lambda function`](/reference/functions/regular-functions/overview#arrow-operator-and-lambda)
- `map` — Map to filter. [`Map(K, V)`](/reference/data-types/map)"#,
    parameters: r#""#,
    returned_value: r#"Returns a map containing only the elements in the map for which `func` returns something other than `0`. [`Map(K, V)`](/reference/data-types/map)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT map_filter((k, v) -> v > 1, map('k1', 1, 'k2', 2))
```

```response title=Response
{'k2':2}
```
"#,
    introduced_in: r#"22.3.0"#,
    categories: r#"Map"#,
    deterministic: Some(true),
    higher_order: Some(true),
};

pub static DOC_MAPFROMARRAYS_FB4B6F81: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Creates a map from an array or map of keys and an array or map of values.
The function is a convenient alternative to syntax `CAST([...], 'Map(key_type, value_type)')`."#,
    syntax: r#"map_from_arrays(keys, values)"#,
    arguments: r#"- `keys` — Array or map of keys to create the map from. [`Array`](/reference/data-types/array) or [`Map`](/reference/data-types/map)
- `values` — Array or map of values to create the map from. [`Array`](/reference/data-types/array) or [`Map`](/reference/data-types/map)"#,
    parameters: r#""#,
    returned_value: r#"Returns a map with keys and values constructed from the key array and value array/map. [`Map`](/reference/data-types/map)"#,
    examples: r#"**Basic usage**

```sql title=Query
SELECT map_from_arrays(['a', 'b', 'c'], [1, 2, 3])
```

```response title=Response
{'a':1,'b':2,'c':3}
```

**With map inputs**

```sql title=Query
SELECT map_from_arrays([1, 2, 3], map('a', 1, 'b', 2, 'c', 3))
```

```response title=Response
{1:('a', 1), 2:('b', 2), 3:('c', 3)}
```
"#,
    introduced_in: r#"23.3.0"#,
    categories: r#"Map"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_MAPKEYS_E20E4908: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns an array containing the keys of a map, in their stored order."#,
    syntax: r#"map_keys(map)"#,
    arguments: r#"- `map` — Map to extract keys from. [`Map(K, V)`](/reference/data-types/map)"#,
    parameters: r#""#,
    returned_value: r#"Returns array containing all keys from the map. [`Array(T)`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT map_keys(map('k1', 'v1', 'k2', 'v2'))
```

```response title=Response
['k1','k2']
```
"#,
    introduced_in: r#"21.2.0"#,
    categories: r#"Map"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_MAPSUBTRACT_33294491: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Collect all the keys and subtract corresponding values."#,
    syntax: r#"map_subtract(arg1[, arg2, ...])"#,
    arguments: r#"- `arg1[, arg2, ...]` — Maps or tuples of two arrays in which items in the first array represent keys, and the second array contains values for each key. [`Map(K, V)`](/reference/data-types/map) or [`Tuple(Array(T), Array(T))`](/reference/data-types/tuple)"#,
    parameters: r#""#,
    returned_value: r#"Returns one map or tuple, where the first array contains the sorted keys and the second array contains values. [`Map(K, V)`](/reference/data-types/map) or [`Tuple(Array(T), Array(T))`](/reference/data-types/tuple)"#,
    examples: r#"**With Map type**

```sql title=Query
SELECT map_subtract(map(1, 1), map(1, 1))
```

```response title=Response
{1:0}
```

**With tuple map**

```sql title=Query
SELECT map_subtract(([to_uint8(1), 2], [to_int32(1), 1]), ([to_uint8(1), 2], [to_int32(2), 1]))
```

```response title=Response
([1, 2], [-1, 0])
```
"#,
    introduced_in: r#"20.7.0"#,
    categories: r#"Map"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_MAPUPDATE_A1081308: FunctionDocumentation = FunctionDocumentation {
    description: r#"
For two maps, returns the first map with values updated on the values for the corresponding keys in the second map."#,
    syntax: r#"map_update(map1, map2)"#,
    arguments: r#"- `map1` — The map to update. [`Map(K, V)`](/reference/data-types/map)
- `map2` — The map to use for updating. [`Map(K, V)`](/reference/data-types/map)"#,
    parameters: r#""#,
    returned_value: r#"Returns `map1` with values updated from values for the corresponding keys in `map2`. [`Map(K, V)`](/reference/data-types/map)"#,
    examples: r#"**Basic usage**

```sql title=Query
SELECT map_update(map('key1', 0, 'key3', 0), map('key1', 10, 'key2', 10))
```

```response title=Response
{'key3':0,'key1':10,'key2':10}
```
"#,
    introduced_in: r#"22.3.0"#,
    categories: r#"Map"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_MAPVALUES_132089B0: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns an array containing the values of a map, in their stored order."#,
    syntax: r#"map_values(map)"#,
    arguments: r#"- `map` — Map to extract values from. [`Map(K, V)`](/reference/data-types/map)"#,
    parameters: r#""#,
    returned_value: r#"Returns an array containing all the values from the map. [`Array(T)`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT map_values(map('k1', 'v1', 'k2', 'v2'))
```

```response title=Response
['v1','v2']
```
"#,
    introduced_in: r#"21.2.0"#,
    categories: r#"Map"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TUPLE_0636F7C1: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns a tuple by grouping input arguments.

For columns C1, C2, ... with the types T1, T2, ..., it returns a named Tuple(C1 T1, C2 T2, ...) type tuple containing these columns if their names are unique and can be treated as unquoted identifiers, otherwise a Tuple(T1, T2, ...) is returned. There is no cost to execute the function.
Tuples are normally used as intermediate values for an argument of IN operators, or for creating a list of formal parameters of lambda functions. Tuples can't be written to a table.

The function implements the operator `(x, y, ...)`."#,
    syntax: r#"tuple([t1[, t2[ ...]])"#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#"**typical**

```sql title=Query
SELECT tuple(1, 2)
```

```response title=Response
(1,2)
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Tuple"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TUPLEELEMENT_D1C5A01D: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Extracts an element from a tuple by index or name.

For access by index, an 1-based numeric index is expected.
For access by name, the element name can be provided as a string (works only for named tuples).

Negative indexes are supported. In this case, the corresponding element is selected, numbered from the end. For example, `tuple.-1` is the last element in the tuple.

An optional third argument specifies a default value which is returned instead of throwing an exception when the accessed element does not exist.
All arguments must be constants.

This function has zero runtime cost and implements the operators `x.index` and `x.name`."#,
    syntax: r#"tuple_element(tuple, index|name[, default_value])"#,
    arguments: r#"- `tuple` — A tuple or array of tuples. [`Tuple(T)`](/reference/data-types/tuple) or [`Array(Tuple(T))`](/reference/data-types/array)
- `index` — Column index, starting from 1. [`const UInt8/16/32/64`](/reference/data-types/int-uint)
- `name` — Name of the element. [`const String`](/reference/data-types/string)
- `default_value` — Default value returned when index is out of bounds or element doesn't exist. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns the element at the specified index or name. [`Any`](/reference/data-types)"#,
    examples: r#"**Index access**

```sql title=Query
SELECT tuple_element((1, 'hello'), 2)
```

```response title=Response
hello
```

**Negative indexing**

```sql title=Query
SELECT tuple_element((1, 'hello'), -1)
```

```response title=Response
hello
```

**Named tuple with table**

```sql title=Query
CREATE TABLE example (values Tuple(name String, age UInt32)) ENGINE = MemoryStore;
INSERT INTO example VALUES (('Alice', 30));
SELECT tuple_element(values, 'name') FROM example;
```

```response title=Response
Alice
```

**With default value**

```sql title=Query
SELECT tuple_element((1, 2), 5, 'not_found')
```

```response title=Response
not_found
```

**Operator syntax**

```sql title=Query
SELECT (1, 'hello').2
```

```response title=Response
hello
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Tuple"#,
    deterministic: Some(true),
    higher_order: Some(false),
};
