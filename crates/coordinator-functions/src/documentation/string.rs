/*! Embedded documentation for string, search, splitting, regex, and encoding functions. */

use super::FunctionDocumentation;

pub static DOC_BM25: FunctionDocumentation = FunctionDocumentation {
    description: r#"Ranks String documents with BM25 over the table snapshot. Use as the single ORDER BY key with DESC and LIMIT over a column carrying a full_text index."#,
    syntax: r#"bm25(column, query)"#,
    arguments: r#"- `column` — Indexed String column.
- `query` — Statement-constant full-text query."#,
    parameters: r#""#,
    returned_value: r#"A nonnegative Float64 relevance score; larger scores rank first."#,
    examples: r#"```sql
SELECT id, content
FROM documents
ORDER BY bm25(content, 'columnar database') DESC
LIMIT 10;
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Search"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_RRF_SCORE: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes one result's contribution to reciprocal-rank fusion: 1 / (rank_constant + rank). Sum contributions from independent ranked sources grouped by their shared row identity."#,
    syntax: r#"rrf_score(rank[, rank_constant])"#,
    arguments: r#"- `rank` — One-based positive rank in one source.
- `rank_constant` — Nonnegative fusion constant, 60 by default."#,
    parameters: r#""#,
    returned_value: r#"The source's Float64 contribution to the fused score."#,
    examples: r#"```sql
SELECT id, sum(rrf_score(rank, 60)) AS score
FROM ranked_sources
GROUP BY id
ORDER BY score DESC
LIMIT 10;
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Search"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ARRAYSTRINGCONCAT_CAA50898: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Concatenates string representations of values listed in the array with the provided separator, which is an optional parameter set to an empty string by default."#,
    syntax: r#"array_join_to_string(arr[, separator])"#,
    arguments: r#"- `arr` — The array to concatenate. [`Array(T)`](/reference/data-types/array)
- `separator` — Optional. Separator string. By default an empty string. [`const String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns the concatenated string. [`String`](/reference/data-types/string)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT array_join_to_string(['12/05/2021', '12:50:00'], ' ') AS DateString;
```

```response title=Response
┌─DateString──────────┐
│ 12/05/2021 12:50:00 │
└─────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"String Splitting"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ASCII_5B7F33BE: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the ASCII code point of the first character of string `s` as an `Int32`."#,
    syntax: r#"ascii(s)"#,
    arguments: r#"- `s` — String input. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns the ASCII code point of the first character. If `s` is empty, the result is `0`. If the first character is not an ASCII character or not part of the Latin-1 supplement range of UTF-16, the result is undefined. [`Int32`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT ascii('234')
```

```response title=Response
┌─ascii('234')─┐
│           50 │
└──────────────┘
```
"#,
    introduced_in: r#"22.11.0"#,
    categories: r#"String"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BASE64DECODE_72855BFA: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Decodes a string from [Base64](https://en.wikipedia.org/wiki/Base64) representation, according to RFC 4648.
The whitespace characters space, tab (`\t`), line feed (`\n`), carriage return (`\r`), and form feed (`\f`) in the input are ignored. Vertical tab (`\v`) and any other characters outside the Base64 alphabet are rejected.
Throws an exception in case of error.
"#,
    syntax: r#"base64_decode(encoded)"#,
    arguments: r#"- `encoded` — String column or constant to decode. If the string is not valid Base64-encoded, an exception is thrown. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns the decoded string. [`String`](/reference/data-types/string)"#,
    examples: r#"```sql
SELECT base64_decode('ZGF0YXN0cmVhbQ==');
```

```text
datastream
```
"#,
    introduced_in: r#"18.16.0"#,
    categories: r#"String"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BASE64ENCODE_D1F559EB: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Encodes a string using [Base64](https://en.wikipedia.org/wiki/Base64) representation, according to RFC 4648."#,
    syntax: r#"base64_encode(plaintext)"#,
    arguments: r#"- `plaintext` — Plaintext column or constant to decode. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a string containing the encoded value of the argument. [`String`](/reference/data-types/string)"#,
    examples: r#"```sql
SELECT base64_encode('datastream');
```

```text
ZGF0YXN0cmVhbQ==
```
"#,
    introduced_in: r#"18.16.0"#,
    categories: r#"String"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_CHAR_A87DEB01: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns a string with length equal to the number of arguments passed where each byte
has the value of the corresponding argument. Accepts multiple arguments of numeric types.

If the value of the argument is out of range of the `UInt8` data type, then it is converted
to `UInt8` with potential rounding and overflow.
"#,
    syntax: r#"char(num1[, num2[, ...]])"#,
    arguments: r#"- `num1[, num2[, num3 ...]]` — Numerical arguments interpreted as integers. [`(U)Int8/16/32/64`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)"#,
    parameters: r#""#,
    returned_value: r#"Returns a string of the given bytes. [`String`](/reference/data-types/string)"#,
    examples: r#"**Basic example**

```sql title=Query
SELECT char(104.1, 101, 108.9, 108.9, 111) AS hello;
```

```response title=Response
┌─hello─┐
│ hello │
└───────┘
```

**Constructing arbitrary encodings**

```sql title=Query
-- You can construct a string of arbitrary encoding by passing the corresponding bytes.
-- for example UTF8
SELECT char(0x63, 0x61, 0x66, 0xC3, 0xA9) AS word;
```

```response title=Response
┌─word─┐
│ café │
└──────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"Encoding"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_CONCAT_414E7C8E: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Concatenates the given arguments.

Arguments which are not of types [`String`](/reference/data-types/string) or [`FixedString`](/reference/data-types/fixedstring) are converted to strings using their default serialization.
As this decreases performance, it is not recommended to use non-String/FixedString arguments."#,
    syntax: r#"concat([s1, s2, ...])"#,
    arguments: r#"- `s1, s2, ...` — Any number of values of arbitrary type. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns the String created by concatenating the arguments. If any of arguments is `NULL`, the function returns `NULL`. If there are no arguments, it returns an empty string. [`Nullable(String)`](/reference/data-types/nullable)"#,
    examples: r#"**String concatenation**

```sql title=Query
SELECT concat('Hello, ', 'World!')
```

```response title=Response
┌─concat('Hello, ', 'World!')─┐
│ Hello, World!               │
└─────────────────────────────┘
```

**Number concatenation**

```sql title=Query
SELECT concat(42, 144)
```

```response title=Response
┌─concat(42, 144)─┐
│ 42144           │
└─────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"String"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ENDSWITH_268FFFC7: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Checks whether a string ends with the provided suffix."#,
    syntax: r#"ends_with(s, suffix)"#,
    arguments: r#"- `s` — String to check. [`String`](/reference/data-types/string)
- `suffix` — Suffix to check for. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns `1` if `s` ends with `suffix`, otherwise `0`. [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"```sql
SELECT ends_with('DataStream', 'Stream');
```

```text
1
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"String"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_EXTRACT_3E40063E: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Extracts the first match of a regular expression in a string.
If 'haystack' doesn't match 'pattern', an empty string is returned.

This function uses the RE2 regular expression library. Please refer to [re2](https://github.com/google/re2/wiki/Syntax) for supported syntax.

If the regular expression has capturing groups (sub-patterns), the function matches the input string against the first capturing group.
"#,
    syntax: r#"regex_extract(haystack, pattern)"#,
    arguments: r#"- `haystack` — String from which to extract. [`String`](/reference/data-types/string)
- `pattern` — Regular expression, typically containing a capturing group. [`const String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns extracted fragment as a string. [`String`](/reference/data-types/string)"#,
    examples: r#"```sql
SELECT regex_extract('test@datastream.com', '.*@(.*)$');
```

```text
datastream.com
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"String Search"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_EXTRACTALL_EFBF5430: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`regex_extract`](#regex_extract), but returns an array of all matches of a regular expression in a string.
If 'haystack' doesn't match the 'pattern' regex, an empty array is returned.

If the regular expression has capturing groups (sub-patterns), the function matches the input string against the first capturing group.
"#,
    syntax: r#"regex_extract_all(haystack, pattern)"#,
    arguments: r#"- `haystack` — String from which to extract fragments. [`String`](/reference/data-types/string)
- `pattern` — Regular expression, optionally containing capturing groups. [`const String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns array of extracted fragments. [`Array(String)`](/reference/data-types/array)"#,
    examples: r#"**Extract all numbers**

```sql title=Query
SELECT regex_extract_all('hello 123 world 456', '[0-9]+')
```

```response title=Response
┌─regex_extract_all('hello 123 world 456', '[0-9]+')─┐
│ ['123','456']                               │
└─────────────────────────────────────────────┘
```

**Extract using capturing group**

```sql title=Query
SELECT regex_extract_all('test@example.com, user@domain.org', '([a-zA-Z0-9]+)@')
```

```response title=Response
┌─regex_extract_all('test@example.com, user@domain.org', '([a-zA-Z0-9]+)@')─┐
│ ['test','user']                                                    │
└────────────────────────────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"String Search"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_EXTRACTGROUPS_4C521CCA: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Extracts the capturing groups from the first substring matched by a regular expression. To extract groups from all matches, use [`extractAllGroupsHorizontal`](#extractAllGroupsHorizontal) or [`extractAllGroupsVertical`](/reference/functions/regular-functions/splitting-merging-functions#extractAllGroupsVertical).
"#,
    syntax: r#"regex_extract_groups(s, regexp)"#,
    arguments: r#"- `s` — Input string to extract from. [`String`](/reference/data-types/string) or [`FixedString`](/reference/data-types/fixedstring)
- `regexp` — Regular expression. Must contain at least one capturing group. Constant. [`const String`](/reference/data-types/string) or [`const FixedString`](/reference/data-types/fixedstring)"#,
    parameters: r#""#,
    returned_value: r#"If the regular expression matches, returns an array containing the captured groups (`1` to `N`, where `N` is the number of capturing groups in `regexp`) of the first match. If there is no match, returns an empty array. [`Array(String)`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
WITH '< Server: nginx
< Date: Tue, 22 Jan 2019 00:26:14 GMT
< Content-Type: text/html; charset=UTF-8
< Connection: keep-alive
' AS s
SELECT regex_extract_groups(s, '< ([\\w\\-]+): ([^\\r\\n]+)');
```

```response title=Response
['Server','nginx']
```
"#,
    introduced_in: r#"20.5.0"#,
    categories: r#"String Search"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_FORMAT_1DDCB92A: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Format the `pattern` string with the values (strings, integers, etc.) listed in the arguments, similar to formatting in Python.
The pattern string can contain replacement fields surrounded by curly braces `{}`.
Anything not contained in braces is considered literal text and copied verbatim into the output.
Literal brace character can be escaped by two braces: `{{` and `}}`.
Field names can be numbers (starting from zero) or empty (then they are implicitly given monotonically increasing numbers)."#,
    syntax: r#"format_string(pattern, s0[, s1, ...])"#,
    arguments: r#"- `pattern` — The format string containing placeholders. [`String`](/reference/data-types/string)
- `s0[, s1, ...]` — One or more values to substitute into the pattern. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns a formatted string. [`String`](/reference/data-types/string)"#,
    examples: r#"**Numbered placeholders**

```sql title=Query
SELECT format_string('{1} {0} {1}', 'World', 'Hello')
```

```response title=Response
┌─format_string('{1} {0} {1}', 'World', 'Hello')─┐
│ Hello World Hello                       │
└─────────────────────────────────────────┘
```

**Implicit numbering**

```sql title=Query
SELECT format_string('{} {}', 'Hello', 'World')
```

```response title=Response
┌─format_string('{} {}', 'Hello', 'World')─┐
│ Hello World                       │
└───────────────────────────────────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"String Replacement"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_HEX_B8D1B43E: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns a string containing the argument's hexadecimal representation according
to the following logic for different types:

| Type                       | Description                                                                                                                                                                                                                                                                            |
|----------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `(U)Int*`                  | Prints hex digits ("nibbles") from the most significant to least significant (big-endian or "human-readable" order). It starts with the most significant non-zero byte (leading zero bytes are omitted) but always prints both digits of every byte even if the leading digit is zero. |
| `Date` and `DateTime`      | Formatted as corresponding integers (the number of days since epoch for Date and the value of unix timestamp for DateTime).                                                                                                                                                            |
| `String` and `FixedString` | All bytes are simply encoded as two hexadecimal numbers. Zero bytes are not omitted.                                                                                                                                                                                                   |
| `Float*` and `Decimal`     | Encoded as their representation in memory. Values are encoded in little-endian byte order. Zero leading/trailing bytes are not omitted.                                                                                                                   |
| `UUID`                     | Encoded as big-endian order string.                                                                                                                                                                                                                                                    |

The function uses uppercase letters `A-F` and not using any prefixes (like `0x`) or suffixes (like `h`).
"#,
    syntax: r#"hex_encode(arg)"#,
    arguments: r#"- `arg` — A value to convert to hexadecimal. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal`](/reference/data-types/decimal) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime)"#,
    parameters: r#""#,
    returned_value: r#"Returns a string with the hexadecimal representation of the argument. [`String`](/reference/data-types/string)"#,
    examples: r#"**Simple integer**

```sql title=Query
SELECT hex_encode(1)
```

```response title=Response
01
```

**Float32 numbers**

```sql title=Query
SELECT hex_encode(to_float32(number)) AS hex_presentation FROM numbers(15, 2)
```

```response title=Response
┌─hex_presentation─┐
│ 00007041         │
│ 00008041         │
└──────────────────┘
```

**Float64 numbers**

```sql title=Query
SELECT hex_encode(to_float64(number)) AS hex_presentation FROM numbers(15, 2)
```

```response title=Response
┌─hex_presentation─┐
│ 0000000000002E40 │
│ 0000000000003040 │
└──────────────────┘
```

**UUID conversion**

```sql title=Query
SELECT lower(hex_encode(to_uuid('61f0c404-5cb3-11e7-907b-a6006ad3dba0'))) AS uuid_hex
```

```response title=Response
┌─uuid_hex─────────────────────────┐
│ 61f0c4045cb311e7907ba6006ad3dba0 │
└──────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Encoding"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_LEFT_811882FE: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns a substring of string `s` with a specified `offset` starting from the left."#,
    syntax: r#"left(s, offset)"#,
    arguments: r#"- `s` — The string to calculate a substring from. [`String`](/reference/data-types/string) or [`FixedString`](/reference/data-types/fixedstring)
- `offset` — The number of bytes of the offset. [`(U)Int*`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns:
- For positive `offset`, a substring of `s` with `offset` many bytes, starting from the left of the string.
- For negative `offset`, a substring of `s` with `length(s) - |offset|` bytes, starting from the left of the string.
- An empty string if `length` is `0`.
     [`String`](/reference/data-types/string)"#,
    examples: r#"**Positive offset**

```sql title=Query
SELECT left('Hello World', 5)
```

```response title=Response
Hello
```

**Negative offset**

```sql title=Query
SELECT left('Hello World', -6)
```

```response title=Response
Hello
```
"#,
    introduced_in: r#"22.1.0"#,
    categories: r#"String"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_LEFTPAD_F7B6F954: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Pads a string from the left with spaces or with a specified string (multiple times, if needed) until the resulting string reaches the specified `length`."#,
    syntax: r#"left_pad(string, length[, pad_string])"#,
    arguments: r#"- `string` — Input string that should be padded. [`String`](/reference/data-types/string)
- `length` — The length of the resulting string. If the value is smaller than the input string length, then the input string is shortened to `length` characters. [`(U)Int*`](/reference/data-types/int-uint)
- `pad_string` — Optional. The string to pad the input string with. If not specified, then the input string is padded with spaces. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a left-padded string of the given length. [`String`](/reference/data-types/string)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT left_pad('abc', 7, '*'), left_pad('def', 7)
```

```response title=Response
┌─left_pad('abc', 7, '*')─┬─left_pad('def', 7)─┐
│ ****abc                │     def           │
└────────────────────────┴───────────────────┘
```
"#,
    introduced_in: r#"21.8.0"#,
    categories: r#"String"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_LENGTHUTF8_BA1515BF: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the length of a string in Unicode code points rather than in bytes or characters.
To calculate the length of a string in bytes, use the [`length`](/reference/functions/regular-functions/array-functions#length) function.
It assumes that the string contains valid UTF-8 encoded text.
If this assumption is violated, no exception is thrown and the result is undefined.
"#,
    syntax: r#"length_utf8(s)"#,
    arguments: r#"- `s` — String containing valid UTF-8 encoded text. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Length of the string `s` in Unicode code points. [`UInt64`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT length_utf8('Hello, café!')
```

```response title=Response
┌─length_utf8('Hello, café!')─┐
│                         12 │
└────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"String"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_LIKE_BE1AB163: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns whether string `haystack` matches the `LIKE` expression `pattern`.

A `LIKE` expression can contain normal characters and the following metasymbols:

- `%` indicates an arbitrary number of arbitrary characters (including zero characters).
- `_` indicates a single arbitrary character.
- `\` is for escaping literals `%`, `_` and `\`.

Matching is based on UTF-8, e.g. `_` matches the Unicode code point `¥` which is represented in UTF-8 using two bytes.

If the haystack or the `LIKE` expression are not valid UTF-8, the behavior is undefined.

No automatic Unicode normalization is performed, you can use the `normalizeUTF8*` functions for that.

To match against literal `%`, `_` and `\` (which are `LIKE` metacharacters), prepend them with a backslash: `\%`, `\_` and `\\`.
The backslash loses its special meaning (i.e. is interpreted literally) if it prepends a character different than `%`, `_` or `\`.

:::note
The engine requires backslashes in strings [to be quoted as well](/reference/syntax#string), so you would actually need to write `\\%`, `\\_` and `\\\\`.
:::

For `LIKE` expressions of the form `%needle%`, the function is as fast as the `position` function.
All other LIKE expressions are internally converted to a regular expression and executed with a performance similar to function `match`.

## ESCAPE clause

The optional `ESCAPE` clause specifies a custom escape character (must be a single ASCII character).
When provided, the custom escape character replaces the default backslash for escaping `%` and `_` metacharacters.
The escape character can escape three things: `%` (literal percent), `_` (literal underscore), and itself (literal escape character).
When a custom escape character is used, the backslash has no special meaning and is treated as a literal character.
"#,
    syntax: r#"like(haystack, pattern[, escape_character])
-- haystack LIKE pattern [ESCAPE 'escape_character']"#,
    arguments: r#"- `haystack` — String in which the search is performed. [`String`](/reference/data-types/string) or [`FixedString`](/reference/data-types/fixedstring)
- `pattern` — `LIKE` pattern to match against. Can contain `%` (matches any number of characters), `_` (matches single character), and `\` for escaping. [`String`](/reference/data-types/string)
- `escape_character` — Optional single-character string to use as the escape character instead of `\`. Default: `\`. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns `1` if the string matches the `LIKE` pattern, otherwise `0`. [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"```sql
SELECT like('DataStream', '%Stream'), like('DataStream', 'Data_tream'), like('DataStream', '%SQL%');
```

```text
1	1	0
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"String Search"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_LOWER_81E073B4: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an ASCII string to lowercase."#,
    syntax: r#"lower(s)"#,
    arguments: r#"- `s` — A string to convert to lowercase. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a lowercase string from `s`. [`String`](/reference/data-types/string)"#,
    examples: r#"```sql
SELECT lower('DATASTREAM');
```

```text
datastream
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"String"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_LOWERUTF8_80E481FE: FunctionDocumentation = FunctionDocumentation {
    description: r#"Converts a string to lowercase, assuming that the string contains valid UTF-8 encoded text. If this assumption is violated, no exception is thrown and the result is undefined."#,
    syntax: r#"lower_utf8(input)"#,
    arguments: r#"- `input` — Input string to convert to lowercase. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a lowercase string. [`String`](/reference/data-types/string)"#,
    examples: r#"**first**

```sql title=Query
SELECT lower_utf8('München') as Lowerutf8;
```

```response title=Response
münchen
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"String"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_MATCH_E3CC92C1: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Checks if a provided string matches the provided regular expression pattern.

This function uses the RE2 regular expression library. Please refer to [re2](https://github.com/google/re2/wiki/Syntax) for supported syntax.

Matching works under UTF-8 assumptions, e.g. `¥` uses two bytes internally but matching treats it as a single codepoint.
The regular expression must not contain NULL bytes.
If the haystack or the pattern are not valid UTF-8, the behavior is undefined.

Unlike re2's default behavior, `.` matches line breaks. To disable this, prepend the pattern with `(?-s)`.

The pattern is not anchored. To match the entire string, anchor the pattern yourself using `^` and `$`.

If you just want to search for substrings, you can use functions [`like`](#like) or [`position`](#position) instead, which work much faster than this function.

Alternative operator syntax: `haystack REGEXP pattern` or `haystack ~ pattern` (PostgreSQL-style).
"#,
    syntax: r#"regex_matches(haystack, pattern)"#,
    arguments: r#"- `haystack` — String in which the pattern is searched. [`String`](/reference/data-types/string)
- `pattern` — Regular expression pattern. Can be a constant or come from a column. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns `1` if the pattern matches, `0` otherwise. [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"**Basic pattern matching**

```sql title=Query
SELECT regex_matches('Hello World', 'Hello.*')
```

```response title=Response
┌─regex_matches('Hello World', 'Hello.*')─┐
│                               1 │
└─────────────────────────────────┘
```

**Pattern not matching**

```sql title=Query
SELECT regex_matches('Hello World', 'goodbye.*')
```

```response title=Response
┌─regex_matches('Hello World', 'goodbye.*')─┐
│                                 0 │
└───────────────────────────────────┘
```

**Matching a substring**

```sql title=Query
SELECT regex_matches('abcde', 'b.*d'), regex_matches('abcde', '^b.*d$')
```

```response title=Response
┌─regex_matches('abcde', 'b.*d')─┬─regex_matches('abcde', '^b.*d$')─┐
│                      1 │                        0 │
└────────────────────────┴──────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"String Search"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_POSITION_4757FE07: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the position (in bytes, starting at 1) of a substring `needle` in a string `haystack`.

If substring `needle` is empty, these rules apply:
- if no `start_pos` was specified: return `1`
- if `start_pos = 0`: return `1`
- if `start_pos >= 1` and `start_pos <= length(haystack) + 1`: return `start_pos`
- otherwise: return `0`

The same rules also apply to functions [`locate`](#locate), [`position_case_insensitive`](#position_case_insensitive), [`position_utf8`](#position_utf8) and [`positionCaseInsensitiveUTF8`](#positionCaseInsensitiveUTF8).
"#,
    syntax: r#"position(haystack, needle[, start_pos])"#,
    arguments: r#"- `haystack` — String in which the search is performed. [`String`](/reference/data-types/string) or [`Enum`](/reference/data-types/enum)
- `needle` — Substring to be searched. [`String`](/reference/data-types/string)
- `start_pos` — Position (1-based) in `haystack` at which the search starts. Optional. [`UInt`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns starting position in bytes and counting from 1, if the substring was found, otherwise `0`, if the substring was not found. [`UInt64`](/reference/data-types/int-uint)"#,
    examples: r#"**Basic usage**

```sql title=Query
SELECT position('Hello, world!', '!')
```

```response title=Response
┌─position('Hello, world!', '!')─┐
│                             13 │
└────────────────────────────────┘
```

**With start_pos argument**

```sql title=Query
SELECT position('Hello, world!', 'o', 1), position('Hello, world!', 'o', 7)
```

```response title=Response
┌─position('Hello, world!', 'o', 1)─┬─position('Hello, world!', 'o', 7)─┐
│                                 5 │                                 9 │
└───────────────────────────────────┴───────────────────────────────────┘
```

**Needle IN haystack syntax**

```sql title=Query
SELECT 6 = position('/' IN s) FROM (SELECT 'Hello/World' AS s)
```

```response title=Response
┌─equals(6, position(s, '/'))─┐
│                           1 │
└─────────────────────────────┘
```

**Empty needle substring**

```sql title=Query
SELECT position('abc', ''), position('abc', '', 0), position('abc', '', 1), position('abc', '', 2), position('abc', '', 3), position('abc', '', 4), position('abc', '', 5)
```

```response title=Response
┌─position('abc', '')─┬─position('abc', '', 0)─┬─position('abc', '', 1)─┬─position('abc', '', 2)─┬─position('abc', '', 3)─┬─position('abc', '', 4)─┬─position('abc', '', 5)─┐
│                   1 │                      1 │                      1 │                      2 │                      3 │                      4 │                      0 │
└─────────────────────┴────────────────────────┴────────────────────────┴────────────────────────┴────────────────────────┴────────────────────────┴────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"String Search"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_POSITIONCASEINSENSITIVE_1A9908D4: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`position`](#position) but case-insensitive.
"#,
    syntax: r#"position_case_insensitive(haystack, needle[, start_pos])"#,
    arguments: r#"- `haystack` — String in which the search is performed. [`String`](/reference/data-types/string) or [`Enum`](/reference/data-types/enum)
- `needle` — Substring to be searched. [`String`](/reference/data-types/string)
- `start_pos` — Optional. Position (1-based) in `haystack` at which the search starts. [`UInt*`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns starting position in bytes and counting from 1, if the substring was found, otherwise `0`, if the substring was not found. [`UInt64`](/reference/data-types/int-uint)"#,
    examples: r#"**Case insensitive search**

```sql title=Query
SELECT position_case_insensitive('Hello, world!', 'hello')
```

```response title=Response
┌─position_case_insensitive('Hello, world!', 'hello')─┐
│                                                 1 │
└───────────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"String Search"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_POSITIONUTF8_46EE72CA: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`position`](#position) but assumes `haystack` and `needle` are UTF-8 encoded strings.
"#,
    syntax: r#"position_utf8(haystack, needle[, start_pos])"#,
    arguments: r#"- `haystack` — String in which the search is performed. [`String`](/reference/data-types/string) or [`Enum`](/reference/data-types/enum)
- `needle` — Substring to be searched. [`String`](/reference/data-types/string)
- `start_pos` — Optional. Position (1-based) in `haystack` at which the search starts. [`UInt*`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns starting position in bytes and counting from 1, if the substring was found, otherwise `0`, if the substring was not found. [`UInt64`](/reference/data-types/int-uint)"#,
    examples: r#"**UTF-8 character counting**

```sql title=Query
SELECT position_utf8('Motörhead', 'r')
```

```response title=Response
┌─position('Motörhead', 'r')─┐
│                          5 │
└────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"String Search"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_PRINTF_AFA0FF8B: FunctionDocumentation = FunctionDocumentation {
    description: r#"
The `printf` function formats the given string with the values (strings, integers, floating-points etc.) listed in the arguments, similar to printf function in C++.
The format string can contain format specifiers starting with `%` character.
Anything not contained in `%` and the following format specifier is considered literal text and copied verbatim into the output.
Literal `%` character can be escaped by `%%`.
The format string can be either a constant or a column expression, allowing different format patterns per row."#,
    syntax: r#"printf(format[, sub1, sub2, ...])"#,
    arguments: r#"- `format` — The format string with `%` specifiers. [`String`](/reference/data-types/string)
- `sub1, sub2, ...` — Optional. Zero or more values to substitute into the format string. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns a formatted string. [`String`](/reference/data-types/string)"#,
    examples: r#"**C++-style formatting**

```sql title=Query
SELECT printf('%%%s %s %d', 'Hello', 'World', 2024);
```

```response title=Response
┌─printf('%%%s %s %d', 'Hello', 'World', 2024)─┐
│ %Hello World 2024                            │
└──────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"24.8.0"#,
    categories: r#"String Replacement"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_REPEAT_32CF6DA1: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Concatenates a string as many times with itself as specified.
"#,
    syntax: r#"repeat(s, n)"#,
    arguments: r#"- `s` — The string to repeat. [`String`](/reference/data-types/string)
- `n` — The number of times to repeat the string. [`(U)Int*`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"A string containing string `s` repeated `n` times. If `n` is negative, the function returns the empty string. [`String`](/reference/data-types/string)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT repeat('abc', 10)
```

```response title=Response
┌─repeat('abc', 10)──────────────┐
│ abcabcabcabcabcabcabcabcabcabc │
└────────────────────────────────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"String"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_REVERSEUTF8_486B4E5A: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Reverses a sequence of Unicode code points in a string.
Assumes that the string contains valid UTF-8 encoded text.
If this assumption is violated, no exception is thrown and the result is undefined."#,
    syntax: r#"reverse_utf8(s)"#,
    arguments: r#"- `s` — String containing valid UTF-8 encoded text. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a string with the sequence of Unicode code points reversed. [`String`](/reference/data-types/string)"#,
    examples: r#"```sql
SELECT reverse_utf8('DataStream');
```

```text
maertSataD
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"String"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_RIGHT_7C4F2940: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns a substring of string `s` with a specified `offset` starting from the right."#,
    syntax: r#"right(s, offset)"#,
    arguments: r#"- `s` — The string to calculate a substring from. [`String`](/reference/data-types/string) or [`FixedString`](/reference/data-types/fixedstring)
- `offset` — The number of bytes of the offset. [`(U)Int*`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns:
- For positive `offset`, a substring of `s` with `offset` many bytes, starting from the right of the string.
- For negative `offset`, a substring of `s` with `length(s) - |offset|` bytes, starting from the right of the string.
- An empty string if `length` is `0`.
     [`String`](/reference/data-types/string)"#,
    examples: r#"**Positive offset**

```sql title=Query
SELECT right('Hello', 3)
```

```response title=Response
llo
```

**Negative offset**

```sql title=Query
SELECT right('Hello', -3)
```

```response title=Response
lo
```
"#,
    introduced_in: r#"22.1.0"#,
    categories: r#"String"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_RIGHTPAD_09AD287D: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Pads a string from the right with spaces or with a specified string (multiple times, if needed) until the resulting string reaches the specified `length`."#,
    syntax: r#"right_pad(string, length[, pad_string])"#,
    arguments: r#"- `string` — Input string that should be padded. [`String`](/reference/data-types/string)
- `length` — The length of the resulting string. If the value is smaller than the input string length, then the input string is shortened to `length` characters. [`(U)Int*`](/reference/data-types/int-uint)
- `pad_string` — Optional. The string to pad the input string with. If not specified, then the input string is padded with spaces. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a right-padded string of the given length. [`String`](/reference/data-types/string)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT right_pad('abc', 7, '*'), right_pad('abc', 7)
```

```response title=Response
┌─right_pad('abc', 7, '*')─┬─right_pad('abc', 7)─┐
│ abc****                 │ abc                │
└─────────────────────────┴────────────────────┘
```
"#,
    introduced_in: r#"21.8.0"#,
    categories: r#"String"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_SPLITBYCHAR_69DF7648: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Splits a string separated by a specified constant string `separator` of exactly one character into an array of substrings.
Empty substrings may be selected if the separator occurs at the beginning or end of the string, or if there are multiple consecutive separators.

:::note
A positive `max_substrings` limits the number of returned elements; the remaining input is discarded. Zero leaves the number of elements unlimited.
:::

Empty substrings may be selected when:
- A separator occurs at the beginning or end of the string
- There are multiple consecutive separators
- The original string `s` is empty"#,
    syntax: r#"split_by_char(separator, s[, max_substrings])"#,
    arguments: r#"- `separator` — The separator must be a single-byte character. [`String`](/reference/data-types/string)
- `s` — The string to split. [`String`](/reference/data-types/string)
- `max_substrings` — Optional. If `max_substrings > 0`, the returned array will contain at most `max_substrings` substrings, otherwise the function will return as many substrings as possible. The default value is `0`.  [`Int64`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns an array of selected substrings. [`Array(String)`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT split_by_char(',', '1,2,3,abcde');
```

```response title=Response
┌─split_by_char(⋯2,3,abcde')─┐
│ ['1','2','3','abcde']    │
└──────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"String Splitting"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_SPLITBYREGEXP_97F523B4: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Splits a string which is separated by the provided regular expression into an array of substrings.
If the provided regular expression is empty, it will split the string into an array of single characters.
If no match is found for the regular expression, the string won't be split.

Empty substrings may be selected when:
- a non-empty regular expression match occurs at the beginning or end of the string
- there are multiple consecutive non-empty regular expression matches
- the original string string is empty while the regular expression is not empty.

:::note
A positive `max_substrings` limits the number of returned elements; the remaining input is discarded. Zero leaves the number of elements unlimited.
:::"#,
    syntax: r#"split_by_regex(regexp, s[, max_substrings])"#,
    arguments: r#"- `regexp` — Regular expression. Constant. [`String`](/reference/data-types/string) or [`FixedString`](/reference/data-types/fixedstring)
- `s` — The string to split. [`String`](/reference/data-types/string)
- `max_substrings` — Optional. When `max_substrings > 0`, the returned substrings will be no more than `max_substrings`, otherwise the function will return as many substrings as possible. Default value: `0`. [`Int64`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns an array of the selected substrings of `s`. [`Array(String)`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT split_by_regex('\\d+', 'a12bc23de345f');
```

```response title=Response
┌─splitByRegex⋯c23de345f')─┐
│ ['a12bc23de345f']        │
└──────────────────────────┘
```

**Empty regexp**

```sql title=Query
SELECT split_by_regex('', 'abcde');
```

```response title=Response
┌─split_by_regex('', 'abcde')─┐
│ ['a','b','c','d','e']      │
└────────────────────────────┘
```
"#,
    introduced_in: r#"21.6.0"#,
    categories: r#"String Splitting"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_SPLITBYSTRING_4B8AFD25: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Splits a string with a constant `separator` consisting of multiple characters into an array of substrings.
If the string `separator` is empty, it will split the string `s` into an array of single characters.

Empty substrings may be selected when:
- A non-empty separator occurs at the beginning or end of the string
- There are multiple consecutive non-empty separators
- The original string `s` is empty while the separator is not empty

:::note
A positive `max_substrings` limits the number of returned elements; the remaining input is discarded. Zero leaves the number of elements unlimited.
:::"#,
    syntax: r#"split_by_string(separator, s[, max_substrings])"#,
    arguments: r#"- `separator` — The separator. [`String`](/reference/data-types/string)
- `s` — The string to split. [`String`](/reference/data-types/string)
- `max_substrings` — Optional. When `max_substrings > 0`, the returned substrings will be no more than `max_substrings`, otherwise the function will return as many substrings as possible. Default value: `0`. [`Int64`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns an array of selected substrings of `s` [`Array(String)`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT split_by_string(', ', '1, 2 3, 4,5, abcde');
```

```response title=Response
┌─splitByStrin⋯4,5, abcde')─┐
│ ['1','2 3','4,5','abcde'] │
└───────────────────────────┘
```

**Empty separator**

```sql title=Query
SELECT split_by_string('', 'abcde');
```

```response title=Response
┌─split_by_string('', 'abcde')─┐
│ ['a','b','c','d','e']      │
└────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"String Splitting"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_SPLITBYWHITESPACE_50748E3F: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Splits a string which is separated by whitespace characters into an array of substrings.

:::note
A positive `max_substrings` limits the number of returned elements; the remaining input is discarded. Zero leaves the number of elements unlimited.
:::"#,
    syntax: r#"split_by_whitespace(s[, max_substrings])"#,
    arguments: r#"- `s` — The string to split. [`String`](/reference/data-types/string)
- `max_substrings` — Optional. When `max_substrings > 0`, the returned substrings will be no more than `max_substrings`, otherwise the function will return as many substrings as possible. Default value: `0`. [`Int64`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns an array of the selected substrings of `s`. [`Array(String)`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT split_by_whitespace('  1!  a,  b.  ');
```

```response title=Response
['1!','a,','b.']
```
"#,
    introduced_in: r#"21.9.0"#,
    categories: r#"String Splitting"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_STARTSWITH_A2D3455B: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Checks whether a string begins with the provided string."#,
    syntax: r#"starts_with(s, prefix)"#,
    arguments: r#"- `s` — String to check. [`String`](/reference/data-types/string)
- `prefix` — Prefix to check for. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns `1` if `s` starts with `prefix`, otherwise `0`. [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"```sql
SELECT starts_with('DataStream', 'Data');
```

```text
1
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"String"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_SUBSTRING_E83AED3D: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the substring of a string `s` which starts at the specified byte index `offset`.
Byte counting starts from 1 with the following logic:
- If `offset` is `0`, an empty string is returned.
- If `offset` is negative, the substring starts `offset` characters from the end of the string, rather than from the beginning.

An optional argument `length` specifies the maximum number of bytes the returned substring may have.

See also the [`digits`](/reference/functions/regular-functions/other-functions#digits) function, which performs the analogous operation on the digits of a number."#,
    syntax: r#"substring(s, offset[, length])"#,
    arguments: r#"- `s` — The string to calculate a substring from. [`String`](/reference/data-types/string) or [`FixedString`](/reference/data-types/fixedstring) or [`Enum`](/reference/data-types/enum)
- `offset` — The starting position of the substring in `s`. [`(U)Int*`](/reference/data-types/int-uint)
- `length` — Optional. The maximum length of the substring. [`(U)Int*`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a substring of `s` with `length` many bytes, starting at index `offset`. [`String`](/reference/data-types/string)"#,
    examples: r#"**Basic usage**

```sql title=Query
SELECT 'database' AS db, substring(db, 5), substring(db, 5, 1)
```

```response title=Response
┌─db───────┬─substring('database', 5)─┬─substring('database', 5, 1)─┐
│ database │ base                     │ b                           │
└──────────┴──────────────────────────┴─────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"String"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TRYBASE64DECODE_483EEB16: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`base64_decode`](#base64_decode), but returns an empty string in case of error."#,
    syntax: r#"base64_decode_or_empty(encoded)"#,
    arguments: r#"- `encoded` — String column or constant to decode. If the string is not valid Base64-encoded, returns an empty string in case of error. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a string containing the decoded value of the argument. [`String`](/reference/data-types/string)"#,
    examples: r#"```sql
SELECT base64_decode_or_empty('ZGF0YXN0cmVhbQ==');
```

```text
datastream
```
"#,
    introduced_in: r#"18.16.0"#,
    categories: r#"String"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_UNHEX_DEF8EC5C: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Performs the opposite operation of [`hex_encode`](#hex_encode). It interprets each pair of hexadecimal digits (in the argument) as a number and converts
it to the byte represented by the number. The returned value is a binary string (BLOB).

If you want to convert the result to a number, you can use the `reverse` and `reinterpretAs<Type>` functions.

:::note
The console interprets strings as UTF-8.
This may cause that values returned by `hex_encode` to be displayed surprisingly.
:::

Supports both uppercase and lowercase letters `A-F`.
The number of hexadecimal digits does not have to be even.
If it is odd, the last digit is interpreted as the least significant half of the `00-0F` byte.
If the argument string contains anything other than hexadecimal digits, some implementation-defined result is returned (an exception isn't thrown).
For a numeric argument the inverse of hex_encode(N) is not performed by hex_decode()."#,
    syntax: r#"hex_decode(arg)"#,
    arguments: r#"- `arg` — A string containing any number of hexadecimal digits. [`String`](/reference/data-types/string) or [`FixedString`](/reference/data-types/fixedstring)"#,
    parameters: r#""#,
    returned_value: r#"Returns a binary string (BLOB). [`String`](/reference/data-types/string)"#,
    examples: r#"**Basic usage**

```sql title=Query
SELECT hex_decode('303132'), hex_decode('4D7953514C')
```

```response title=Response
┌─hex_decode('303132')─┬─hex_decode('4D7953514C')─┐
│ 012             │ MySQL               │
└─────────────────┴─────────────────────┘
```

**Convert to number**

```sql title=Query
SELECT reinterpretAsUInt64(reverse(hex_decode('FFF'))) AS num
```

```response title=Response
┌──num─┐
│ 4095 │
└──────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Encoding"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_UPPER_0122B4C2: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts the ASCII Latin symbols in a string to uppercase."#,
    syntax: r#"upper(s)"#,
    arguments: r#"- `s` — The string to convert to uppercase. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns an uppercase string from `s`. [`String`](/reference/data-types/string)"#,
    examples: r#"```sql
SELECT upper('datastream');
```

```text
DATASTREAM
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"String"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_UPPERUTF8_75A618ED: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts a string to uppercase, assuming that the string contains valid UTF-8 encoded text.
If this assumption is violated, no exception is thrown and the result is undefined.

:::note
This function doesn't detect the language, e.g. for Turkish the result might not be exactly correct (i/İ vs. i/I).
If the length of the UTF-8 byte sequence is different for upper and lower case of a code point (such as `ẞ` and `ß`), the result may be incorrect for that code point.
:::"#,
    syntax: r#"upper_utf8(s)"#,
    arguments: r#"- `s` — A string type. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"A String data type value. [`String`](/reference/data-types/string)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT upper_utf8('München') AS Upperutf8
```

```response title=Response
┌─Upperutf8─┐
│ MÜNCHEN   │
└───────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"String"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_CONCAT_WS_CB2F566D: FunctionDocumentation = FunctionDocumentation {
    description: r#"Joins strings using the supplied separator."#,
    syntax: r#"concat_with_separator(separator[, value, ...])"#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#"String"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_EXTRACTALLGROUPS_7954B078: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the captured groups for each match of the regular expression."#,
    syntax: r#"regex_extract_all_groups(text, pattern)"#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#"Regular Expressions"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_INSTR_E1403D6E: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the one-based byte position of the first match, ignoring ASCII case, or zero when absent."#,
    syntax: r#"instr(text, needle)"#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#"String"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_LTRIM_FB85FB78: FunctionDocumentation = FunctionDocumentation {
    description: r#"Removes matching characters from the beginning of a string."#,
    syntax: r#"trim_left(text[, characters])"#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#"String"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_REPLACE_9DDE3601: FunctionDocumentation = FunctionDocumentation {
    description: r#"Replaces every occurrence of a substring."#,
    syntax: r#"replace_all(text, needle, replacement)"#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#"String"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_RTRIM_65A28B9C: FunctionDocumentation = FunctionDocumentation {
    description: r#"Removes matching characters from the end of a string."#,
    syntax: r#"trim_right(text[, characters])"#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#"String"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TRIM_9E2CD3A4: FunctionDocumentation = FunctionDocumentation {
    description: r#"Removes matching characters from both ends of a string."#,
    syntax: r#"trim(text[, characters])"#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#"String"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_REGEX_REPLACE: FunctionDocumentation = FunctionDocumentation {
    description: r#"Replaces matches of a regular expression in a string with a replacement template, supporting capture references (`\1`..`\9`, `$1`..`$9`, `\0`, `$0`, `$&`) and optional flags (`g`, `i`, `m`, `s`, `c`)."#,
    syntax: r#"regex_replace(haystack, pattern, replacement[, flags])"#,
    arguments: r#"- `haystack` — Input string.
- `pattern` — Regular expression pattern.
- `replacement` — Replacement template string.
- `flags` — Optional flag string (`g` for global, `i` for case-insensitive, `m` for multi-line, `s` for dot-matches-newline, `c` for case-sensitive)."#,
    parameters: r#""#,
    returned_value: r#"The transformed string. [`String`](/reference/data-types/string)"#,
    examples: r#"```sql
SELECT regex_replace('foo-123-bar-456', '[0-9]+', 'X', 'g');
```"#,
    introduced_in: r#"0.1.41"#,
    categories: r#"Strings"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_SPLIT_PART: FunctionDocumentation = FunctionDocumentation {
    description: r#"Splits a string on a delimiter and returns the requested 1-based field (or negative index counting from the end), returning an empty string when the index is out of range."#,
    syntax: r#"split_part(str, delimiter, n)"#,
    arguments: r#"- `str` — Input string.
- `delimiter` — Separator string.
- `n` — 1-based field index (negative values count from the right; `0` raises an error)."#,
    parameters: r#""#,
    returned_value: r#"The selected field or an empty string if out of range. [`String`](/reference/data-types/string)"#,
    examples: r#"```sql
SELECT split_part('a.b.c', '.', 2);
```"#,
    introduced_in: r#"0.1.41"#,
    categories: r#"Strings"#,
    deterministic: Some(true),
    higher_order: Some(false),
};
