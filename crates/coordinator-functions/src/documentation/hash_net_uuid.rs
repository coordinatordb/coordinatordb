/*! Embedded documentation for hashing, IP address, UUID, and vector functions. */

use super::FunctionDocumentation;

pub static DOC_CITYHASH64_57A59E94: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Produces a 64-bit [CityHash](https://github.com/google/cityhash) hash value.

This is a fast non-cryptographic hash function.
It uses the CityHash algorithm for string parameters and implementation-specific fast non-cryptographic hash function for parameters with other data types.
The function uses the CityHash combinator to get the final results.

:::info
The cityhash64 function uses CityHash v1.0.2. Its output can differ from later versions of the algorithm.
:::

:::note
The calculated hash values may be equal for the same input values of different argument types.
This affects for example integer types of different size, named and unnamed `Tuple` with the same data, `Map` and the corresponding `Array(Tuple(key, value))` type with the same data.
:::"#,
    syntax: r#"cityhash64(arg1[, arg2, ...])"#,
    arguments: r#"- `arg1[, arg2, ...]` — A variable number of input arguments for which to compute the hash. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns the computed hash of the input arguments. [`UInt64`](/reference/data-types/int-uint)"#,
    examples: r#"```sql
SELECT cityhash64('example');
```

```text
16922891387378773504
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Hash"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_GENERATEUUIDV4_509AE0F7: FunctionDocumentation = FunctionDocumentation {
    description: r#"Generates a [version 4](https://tools.ietf.org/html/rfc4122#section-4.4) [UUID](/reference/data-types/uuid)."#,
    syntax: r#"generate_uuid_v4([expr])"#,
    arguments: r#"- `expr` — Optional. An arbitrary expression used to bypass [common subexpression elimination](/reference/functions/regular-functions/overview#common-subexpression-elimination) if the function is called multiple times in a query. The value of the expression has no effect on the returned UUID."#,
    parameters: r#""#,
    returned_value: r#"Returns a UUIDv4. [`UUID`](/reference/data-types/uuid)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT generate_uuid_v4(number) FROM numbers(3);
```

```response title=Response
┌─generate_uuid_v4(number)───────────────┐
│ fcf19b77-a610-42c5-b3f5-a13c122f65b6 │
│ 07700d36-cb6b-4189-af1d-0972f23dc3bc │
│ 68838947-1583-48b0-b9b7-cf8268dd343d │
└──────────────────────────────────────┘
```

**Common subexpression elimination**

```sql title=Query
SELECT generate_uuid_v4(1), generate_uuid_v4(1);
```

```response title=Response
┌─generate_uuid_v4(1)────────────────────┬─generate_uuid_v4(2)────────────────────┐
│ 2d49dc6e-ddce-4cd0-afb8-790956df54c1 │ 2d49dc6e-ddce-4cd0-afb8-790956df54c1 │
└──────────────────────────────────────┴──────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"UUID"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_MD5_7F138A09: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Calculates the MD5 hash of the given string.
"#,
    syntax: r#"md5(s)"#,
    arguments: r#"- `s` — The input string to hash. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns the MD5 hash of the given input string as a fixed-length string. [`FixedString(16)`](/reference/data-types/fixedstring)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT hex_encode(md5('abc'));
```

```response title=Response
┌─hex_encode(md5('abc'))──────────────────┐
│ 900150983CD24FB0D6963F7D28E17F72 │
└──────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Hash"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_SHA1_9A9F4EB6: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Calculates the SHA1 hash of the given string.
"#,
    syntax: r#"sha1(s)"#,
    arguments: r#"- `s` — The input string to hash [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns the SHA1 hash of the given input string as a fixed-length string. [`FixedString(20)`](/reference/data-types/fixedstring)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT hex_encode(sha1('abc'));
```

```response title=Response
┌─hex_encode(sha1('abc'))─────────────────────────┐
│ A9993E364706816ABA3E25717850C26C9CD0D89D │
└──────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Hash"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_SHA256_B505DF5A: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Calculates the SHA256 hash of the given string.
"#,
    syntax: r#"sha256(s)"#,
    arguments: r#"- `s` — The input string to hash. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns the SHA256 hash of the given input string as a fixed-length string. [`FixedString(32)`](/reference/data-types/fixedstring)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT hex_encode(sha256('abc'));
```

```response title=Response
┌─hex_encode(sha256('abc'))───────────────────────────────────────────────┐
│ BA7816BF8F01CFEA414140DE5DAE2223B00361A396177A9CB410FF61F20015AD │
└──────────────────────────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Hash"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_SHA512_DB6C5A35: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Calculates the SHA512 hash of the given string.
"#,
    syntax: r#"sha512(s)"#,
    arguments: r#"- `s` — The input string to hash [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns the SHA512 hash of the given input string as a fixed-length string. [`FixedString(64)`](/reference/data-types/fixedstring)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT hex_encode(sha512('abc'));
```

```response title=Response
┌─hex_encode(sha512('abc'))───────────────────────────────────────────────────────────────────────────────────────────────────────────────┐
│ DDAF35A193617ABACC417349AE20413112E6FA4E89A97EA20A9EEEE64B55D39A2192992A274FC1A836BA3C23A3FEEBBD454D4423643CE80E2A9AC94FA54CA49F │
└──────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Hash"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_SIPHASH64_EE5428BD: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Produces a 64-bit [SipHash](https://en.wikipedia.org/wiki/SipHash) hash value.

This is a cryptographic hash function. It works at least three times faster than the [`md5`](#md5) hash function.

The function [interprets](/reference/functions/regular-functions/type-conversion-functions#reinterpretAsString) all the input parameters as strings and calculates the hash value for each of them.
It then combines the hashes using the following algorithm:

1. The first and the second hash value are concatenated to an array which is hashed.
2. The previously calculated hash value and the hash of the third input parameter are hashed in a similar way.
3. This calculation is repeated for all remaining hash values of the original input.

:::note
the calculated hash values may be equal for the same input values of different argument types.
This affects for example integer types of different size, named and unnamed `Tuple` with the same data, `Map` and the corresponding `Array(Tuple(key, value))` type with the same data.
:::"#,
    syntax: r#"siphash64(arg1[, arg2, ...])"#,
    arguments: r#"- `arg1[, arg2, ...]` — A variable number of input arguments. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns a computed hash value of the input arguments. [`UInt64`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT siphash64(array('e','x','a'), 'mple', 10, to_datetime('2019-06-15 23:00:00')) AS SipHash, toTypeName(SipHash) AS type;
```

```response title=Response
┌──────────────SipHash─┬─type───┐
│ 11400366955626497465 │ UInt64 │
└──────────────────────┴────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Hash"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOIPV4_F097DFAD: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts a string or a UInt32 form of IPv4 address to type IPv4.
It is similar to [`IPv4StringToNum`](/reference/functions/regular-functions/ip-address-functions#IPv4StringToNum) and [`IPv4NumToString`](/reference/functions/regular-functions/ip-address-functions#IPv4NumToString) functions but it supports both string and unsigned integer data types as input arguments."#,
    syntax: r#"to_ipv4(x)"#,
    arguments: r#"- `x` — An IPv4 address [`String`](/reference/data-types/string) or [`UInt8/16/32`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns an IPv4 address. [`IPv4`](/reference/data-types/ipv4)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_ipv4('171.225.130.45');
```

```response title=Response
┌─to_ipv4('171.225.130.45')─┐
│ 171.225.130.45           │
└──────────────────────────┘
```

**Comparison with IPv4StringToNum and IPv4NumToString functions.**

```sql title=Query
WITH
    '171.225.130.45' AS IPv4_string
SELECT
    hex_encode(IPv4StringToNum(IPv4_string)),
    hex_encode(to_ipv4(IPv4_string))
```

```response title=Response
┌─hex_encode(IPv4StringToNum(IPv4_string))─┬─hex_encode(to_ipv4(IPv4_string))─┐
│ ABE1822D                          │ ABE1822D                 │
└───────────────────────────────────┴──────────────────────────┘
```

**Conversion from an integer**

```sql title=Query
SELECT to_ipv4(2130706433);
```

```response title=Response
┌─to_ipv4(2130706433)─┐
│ 127.0.0.1          │
└────────────────────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"IP Address"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOIPV4ORDEFAULT_4BDE19A9: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts a string or a UInt32 form of an IPv4 address to [`IPv4`](/reference/data-types/ipv4) type.
If the IPv4 address has an invalid format, it returns `0.0.0.0` (0 IPv4), or the provided IPv4 default.
"#,
    syntax: r#"to_ipv4_or_default(string[, default])"#,
    arguments: r#"- `string` — IP address string to convert. [`String`](/reference/data-types/string)
- `default` — Optional. The value to return if string is an invalid IPv4 address. [`IPv4`](/reference/data-types/ipv4)"#,
    parameters: r#""#,
    returned_value: r#"Returns a string converted to the current IPv4 address, or the default value if conversion fails. [`IPv4`](/reference/data-types/ipv4)"#,
    examples: r#"**Valid and invalid IPv4 strings**

```sql title=Query
WITH
    '192.168.1.1' AS valid_IPv4_string,
    '999.999.999.999' AS invalid_IPv4_string,
    'not_an_ip' AS malformed_string
SELECT
    to_ipv4_or_default(valid_IPv4_string) AS valid,
    to_ipv4_or_default(invalid_IPv4_string) AS default_value,
    to_ipv4_or_default(malformed_string, to_ipv4('8.8.8.8')) AS provided_default;
```

```response title=Response
┌─valid─────────┬─default_value─┬─provided_default─┐
│ 192.168.1.1   │ 0.0.0.0       │ 8.8.8.8          │
└───────────────┴───────────────┴──────────────────┘
```
"#,
    introduced_in: r#"22.3.0"#,
    categories: r#"IP Address"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOIPV4ORNULL_74C36953: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type `IPv4` but returns `NULL` in case of an error.
Like [`to_ipv4`](#to_ipv4) but returns `NULL` instead of throwing an exception on conversion errors.

Supported arguments:
- String representations of IPv4 addresses in dotted decimal notation.
- Integer representations of IPv4 addresses.

Unsupported arguments (return `NULL`):
- Invalid IP address formats.
- IPv6 addresses.
- Out-of-range values.
- Malformed addresses.
"#,
    syntax: r#"to_ipv4_or_null(x)"#,
    arguments: r#"- `x` — A string or integer representation of an IPv4 address. [`String`](/reference/data-types/string) or [`Integer`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns an IPv4 address if successful, otherwise `NULL`. [`IPv4`](/reference/data-types/ipv4) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_ipv4_or_null('192.168.1.1') AS valid_ip,
    to_ipv4_or_null('invalid.ip') AS invalid_ip
```

```response title=Response
┌─valid_ip────┬─invalid_ip─┐
│ 192.168.1.1 │       ᴺᵁᴸᴸ │
└─────────────┴────────────┘
```
"#,
    introduced_in: r#"22.3.0"#,
    categories: r#"IP Address"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOIPV4ORZERO_468187FE: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [IPv4](/reference/data-types/ipv4) but returns zero IPv4 address in case of an error.
Like [`to_ipv4`](#to_ipv4) but returns zero IPv4 address (`0.0.0.0`) instead of throwing an exception on conversion errors.

Supported arguments:
- String representations of IPv4 addresses in dotted decimal notation.
- Integer representations of IPv4 addresses.

Unsupported arguments (return zero IPv4):
- Invalid IP address formats.
- IPv6 addresses.
- Out-of-range values.
"#,
    syntax: r#"to_ipv4_or_zero(x)"#,
    arguments: r#"- `x` — A string or integer representation of an IPv4 address. [`String`](/reference/data-types/string) or [`Integer`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns an IPv4 address if successful, otherwise zero IPv4 address (`0.0.0.0`). [`IPv4`](/reference/data-types/ipv4)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_ipv4_or_zero('192.168.1.1') AS valid_ip,
    to_ipv4_or_zero('invalid.ip') AS invalid_ip
```

```response title=Response
┌─valid_ip────┬─invalid_ip─┐
│ 192.168.1.1 │ 0.0.0.0    │
└─────────────┴────────────┘
```
"#,
    introduced_in: r#"23.1.0"#,
    categories: r#"IP Address"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOIPV6_F6B6116C: FunctionDocumentation = FunctionDocumentation {
    description: r#"
onverts a string or a `UInt128` form of IPv6 address to [`IPv6`](/reference/data-types/ipv6) type.
For strings, if the IPv6 address has an invalid format, returns an empty value.
Similar to [`IPv6StringToNum`](/reference/functions/regular-functions/ip-address-functions#IPv6StringToNum) and [`IPv6NumToString`](/reference/functions/regular-functions/ip-address-functions#IPv6NumToString) functions, which convert IPv6 address to and from binary format (i.e. `FixedString(16)`).

If the input string contains a valid IPv4 address, then the IPv6 equivalent of the IPv4 address is returned."#,
    syntax: r#"to_ipv6(x)"#,
    arguments: r#"- `x` — An IP address. [`String`](/reference/data-types/string) or [`UInt128`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns an IPv6 address. [`IPv6`](/reference/data-types/ipv6)"#,
    examples: r#"**Usage example**

```sql title=Query
WITH '2001:438:ffff::407d:1bc1' AS IPv6_string
SELECT
    hex_encode(IPv6StringToNum(IPv6_string)),
    hex_encode(to_ipv6(IPv6_string));
```

```response title=Response
┌─hex_encode(IPv6StringToNum(IPv6_string))─┬─hex_encode(to_ipv6(IPv6_string))─────────┐
│ 20010438FFFF000000000000407D1BC1  │ 20010438FFFF000000000000407D1BC1 │
└───────────────────────────────────┴──────────────────────────────────┘
```

**IPv4-to-IPv6 mapping**

```sql title=Query
SELECT to_ipv6('127.0.0.1');
```

```response title=Response
┌─to_ipv6('127.0.0.1')─┐
│ ::ffff:127.0.0.1    │
└─────────────────────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"IP Address"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOIPV6ORDEFAULT_1FD60A5D: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts a string or a UInt128 form of IPv6 address to [`IPv6`](/reference/data-types/ipv6) type.
If the IPv6 address has an invalid format, it returns `::` (0 IPv6) or the provided IPv6 default.
"#,
    syntax: r#"to_ipv6_or_default(string[, default])"#,
    arguments: r#"- `string` — IP address string to convert. - `default` — Optional. The value to return if string has an invalid format."#,
    parameters: r#""#,
    returned_value: r#"Returns the IPv6 address, otherwise `::` or the provided optional default if argument `string` has an invalid format. [`IPv6`](/reference/data-types/ipv6)"#,
    examples: r#"**Valid and invalid IPv6 strings**

```sql title=Query
WITH
    '2001:0db8:85a3:0000:0000:8a2e:0370:7334' AS valid_IPv6_string,
    '2001:0db8:85a3::8a2e:370g:7334' AS invalid_IPv6_string,
    'not_an_ipv6' AS malformed_string
SELECT
    to_ipv6_or_default(valid_IPv6_string) AS valid,
    to_ipv6_or_default(invalid_IPv6_string) AS default_value,
    to_ipv6_or_default(malformed_string, to_ipv6('::1')) AS provided_default;
```

```response title=Response
┌─valid──────────────────────────────────┬─default_value─┬─provided_default─┐
│ 2001:db8:85a3::8a2e:370:7334           │ ::            │ ::1              │
└────────────────────────────────────────┴───────────────┴──────────────────┘
```
"#,
    introduced_in: r#"22.3.0"#,
    categories: r#"IP Address"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOIPV6ORNULL_1AAE09BD: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type `IPv6` but returns `NULL` in case of an error.
Like [`to_ipv6`](#to_ipv6) but returns `NULL` instead of throwing an exception on conversion errors.

Supported arguments:
- String representations of IPv6 addresses in standard notation.
- String representations of IPv4 addresses (converted to IPv4-mapped IPv6).
- Binary representations of IPv6 addresses.

Unsupported arguments (return `NULL`):
- Invalid IP address formats.
- Malformed IPv6 addresses.
- Out-of-range values.
- Invalid notation.
"#,
    syntax: r#"to_ipv6_or_null(x)"#,
    arguments: r#"- `x` — A string representation of an IPv6 or IPv4 address. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns an IPv6 address if successful, otherwise `NULL`. [`IPv6`](/reference/data-types/ipv6) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_ipv6_or_null('2001:0db8:85a3:0000:0000:8a2e:0370:7334') AS valid_ipv6,
    to_ipv6_or_null('invalid::ip') AS invalid_ipv6
```

```response title=Response
┌─valid_ipv6──────────────────────────┬─invalid_ipv6─┐
│ 2001:db8:85a3::8a2e:370:7334        │         ᴺᵁᴸᴸ │
└─────────────────────────────────────┴──────────────┘
```
"#,
    introduced_in: r#"22.3.0"#,
    categories: r#"IP Address"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOIPV6ORZERO_04D92A6F: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [IPv6](/reference/data-types/ipv6) but returns zero IPv6 address in case of an error.
Like [`to_ipv6`](#to_ipv6) but returns zero IPv6 address (`::`) instead of throwing an exception on conversion errors.

Supported arguments:
- String representations of IPv6 addresses in standard notation.
- String representations of IPv4 addresses (converted to IPv4-mapped IPv6).
- Binary representations of IPv6 addresses.

Unsupported arguments (return zero IPv6):
- Invalid IP address formats.
- Malformed IPv6 addresses.
- Out-of-range values.
"#,
    syntax: r#"to_ipv6_or_zero(x)"#,
    arguments: r#"- `x` — A string representation of an IPv6 or IPv4 address. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns an IPv6 address if successful, otherwise zero IPv6 address (`::`).  [`IPv6`](/reference/data-types/ipv6)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_ipv6_or_zero('2001:0db8:85a3:0000:0000:8a2e:0370:7334') AS valid_ipv6,
    to_ipv6_or_zero('invalid::ip') AS invalid_ipv6
```

```response title=Response
┌─valid_ipv6──────────────────────────┬─invalid_ipv6─┐
│ 2001:db8:85a3::8a2e:370:7334        │ ::           │
└─────────────────────────────────────┴──────────────┘
```
"#,
    introduced_in: r#"23.1.0"#,
    categories: r#"IP Address"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOUUIDORDEFAULT_D9619964: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts a String value to UUID type. If the conversion fails, returns a default UUID value instead of throwing an error.

This function attempts to parse a string of 36 characters in the standard UUID format (xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx).
If the string cannot be converted to a valid UUID, the function returns the provided default UUID value.
"#,
    syntax: r#"to_uuid_or_default(string, default)"#,
    arguments: r#"- `string` — String of 36 characters or FixedString(36) to be converted to UUID. - `default` — UUID value to be returned if the first argument cannot be converted to UUID type."#,
    parameters: r#""#,
    returned_value: r#"Returns the converted UUID if successful, or the default UUID if conversion fails. [`UUID`](/reference/data-types/uuid)"#,
    examples: r#"**Successful conversion returns the parsed UUID**

```sql title=Query
SELECT to_uuid_or_default('61f0c404-5cb3-11e7-907b-a6006ad3dba0', to_uuid('59f0c404-5cb3-11e7-907b-a6006ad3dba0'));
```

```response title=Response
┌─to_uuid_or_default('61f0c404-5cb3-11e7-907b-a6006ad3dba0', to_uuid('59f0c404-5cb3-11e7-907b-a6006ad3dba0'))─┐
│ 61f0c404-5cb3-11e7-907b-a6006ad3dba0                                                                    │
└─────────────────────────────────────────────────────────────────────────────────────────────────────────┘
```

**Failed conversion returns the default UUID**

```sql title=Query
SELECT to_uuid_or_default('-----61f0c404-5cb3-11e7-907b-a6006ad3dba0', to_uuid('59f0c404-5cb3-11e7-907b-a6006ad3dba0'));
```

```response title=Response
┌─to_uuid_or_default('-----61f0c404-5cb3-11e7-907b-a6006ad3dba0', to_uuid('59f0c404-5cb3-11e7-907b-a6006ad3dba0'))─┐
│ 59f0c404-5cb3-11e7-907b-a6006ad3dba0                                                                         │
└──────────────────────────────────────────────────────────────────────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"21.1.0"#,
    categories: r#"UUID"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOUUIDORNULL_AA2ADD7A: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type `UUID` but returns `NULL` in case of an error.

Like [`to_uuid`](/reference/functions/regular-functions/type-conversion-functions#to_uuid) but returns `NULL` instead of throwing an exception on conversion errors.

Supported arguments:
- String representations of UUID in standard format (8-4-4-4-12 hexadecimal digits).
- String representations of UUID without hyphens (32 hexadecimal digits).

Unsupported arguments (return `NULL`):
- Invalid string formats.
- Non-string types.
- Malformed UUIDs.
"#,
    syntax: r#"to_uuid_or_null(x)"#,
    arguments: r#"- `x` — A string representation of a UUID. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a UUID value if successful, otherwise `NULL`. [`UUID`](/reference/data-types/uuid) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage examples**

```sql title=Query
SELECT
    to_uuid_or_null('550e8400-e29b-41d4-a716-446655440000') AS valid_uuid,
    to_uuid_or_null('invalid-uuid') AS invalid_uuid
```

```response title=Response
┌─valid_uuid───────────────────────────┬─invalid_uuid─┐
│ 550e8400-e29b-41d4-a716-446655440000 │         ᴺᵁᴸᴸ │
└──────────────────────────────────────┴──────────────┘
```
"#,
    introduced_in: r#"20.12.0"#,
    categories: r#"UUID"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_XXHASH64_7BBAACD9: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Calculates a [xxHash](http://cyan4973.github.io/xxHash/) from a string.

For the 32-bit version see [`xxHash32`](#xxHash32)"#,
    syntax: r#"xxhash64(arg)"#,
    arguments: r#"- `arg` — Input string to hash. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns the computed 64-bit hash of the input string. [`UInt64`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT xxhash64('Hello, world!');
```

```response title=Response
┌─xxhash64('Hello, world!')─┐
│      17691043854468224118 │
└───────────────────────────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"Hash"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_L2DISTANCE_VECTOR: FunctionDocumentation = FunctionDocumentation {
    description: r#"Calculates the Euclidean distance between two numeric vectors."#,
    syntax: r#"l2_distance(vector1, vector2)"#,
    arguments: r#"- `vector1` — First vector. `Array(T)` or `Tuple(T)`.
- `vector2` — Second vector with the same number of elements. `Array(T)` or `Tuple(T)`."#,
    parameters: r#""#,
    returned_value: r#"The Euclidean distance. `Float32` when the common array element type is `Float16`, `Float32`, or `BFloat16`, otherwise `Float64`."#,
    examples: r#"```sql
SELECT l2_distance([1, 2], [4, 6])
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Vector"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_COSINEDISTANCE_VECTOR: FunctionDocumentation = FunctionDocumentation {
    description: r#"Calculates one minus the cosine similarity of two numeric vectors. Smaller values mean greater similarity."#,
    syntax: r#"cosine_distance(vector1, vector2)"#,
    arguments: r#"- `vector1` — First vector. `Array(T)` or `Tuple(T)`.
- `vector2` — Second vector with the same number of elements. `Array(T)` or `Tuple(T)`."#,
    parameters: r#""#,
    returned_value: r#"The cosine distance. `Float32` when the common array element type is `Float16`, `Float32`, or `BFloat16`, otherwise `Float64`."#,
    examples: r#"```sql
SELECT cosine_distance([1, 0], [0, 1])
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Vector"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_DOTPRODUCT_VECTOR: FunctionDocumentation = FunctionDocumentation {
    description: r#"Calculates the sum of products of corresponding vector elements. Greater values mean greater similarity when used for nearest-neighbor search."#,
    syntax: r#"dot_product(vector1, vector2)"#,
    arguments: r#"- `vector1` — First vector. `Array(T)` or `Tuple(T)`.
- `vector2` — Second vector with the same number of elements. `Array(T)` or `Tuple(T)`."#,
    parameters: r#""#,
    returned_value: r#"The dot product. Its numeric type follows the element-wise multiplication and addition result types."#,
    examples: r#"```sql
SELECT dot_product((1, 2), (3, 4))
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Vector"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_L2DISTANCETRANSPOSED_VECTOR: FunctionDocumentation = FunctionDocumentation {
    description: r#"Calculates Euclidean distance from selected leading QBit planes. Lower precision reduces I/O at the cost of accuracy."#,
    syntax: r#"l2_distance_transposed(vector, reference, precision[, used_dims])"#,
    arguments: r#"- `vector` — Stored vector. `QBit(T, N[, stride])`.
- `reference` — Numeric reference array with at least `used_dims` elements.
- `precision` — Constant number of leading bits per coordinate, from 1 to the element width.
- `used_dims` — Optional constant number of leading dimensions; it must be a multiple of the QBit stride."#,
    parameters: r#""#,
    returned_value: r#"The approximate Euclidean distance. `Float64`."#,
    examples: r#"```sql
SELECT l2_distance_transposed(vec, [0.1, 0.2, 0.3], 16)
FROM embeddings
ORDER BY 1
LIMIT 10
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Vector"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_COSINEDISTANCETRANSPOSED_VECTOR: FunctionDocumentation = FunctionDocumentation {
    description: r#"Calculates cosine distance from selected leading QBit planes. Lower precision reduces I/O at the cost of accuracy."#,
    syntax: r#"cosine_distance_transposed(vector, reference, precision[, used_dims])"#,
    arguments: r#"- `vector` — Stored vector. `QBit(T, N[, stride])`.
- `reference` — Numeric reference array with at least `used_dims` elements.
- `precision` — Constant number of leading bits per coordinate, from 1 to the element width.
- `used_dims` — Optional constant number of leading dimensions; it must be a multiple of the QBit stride."#,
    parameters: r#""#,
    returned_value: r#"The approximate cosine distance. `Float64`."#,
    examples: r#"```sql
SELECT cosine_distance_transposed(vec, [0.1, 0.2, 0.3], 16)
FROM embeddings
ORDER BY 1
LIMIT 10
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Vector"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_DOTPRODUCTTRANSPOSED_VECTOR: FunctionDocumentation = FunctionDocumentation {
    description: r#"Calculates dot product from selected leading QBit planes. Sort by it in descending order for nearest-neighbor search."#,
    syntax: r#"dot_product_transposed(vector, reference, precision[, used_dims])"#,
    arguments: r#"- `vector` — Stored vector. `QBit(T, N[, stride])`.
- `reference` — Numeric reference array with at least `used_dims` elements.
- `precision` — Constant number of leading bits per coordinate, from 1 to the element width.
- `used_dims` — Optional constant number of leading dimensions; it must be a multiple of the QBit stride."#,
    parameters: r#""#,
    returned_value: r#"The approximate dot product. `Float64`."#,
    examples: r#"```sql
SELECT dot_product_transposed(vec, [0.1, 0.2, 0.3], 16)
FROM embeddings
ORDER BY 1 DESC
LIMIT 10
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Vector"#,
    deterministic: Some(true),
    higher_order: Some(false),
};
