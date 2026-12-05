/*! Native string functions checked against the reference engine (26.8). Strings and offsets are bytes; format uses braces and printf uses percent conversions. */

mod conformance;

use conformance::*;
use coordinator::ErrorCode;

/** `SELECT <expr>` must fail with `code`. */
fn eval_error(expr: &str, code: ErrorCode) {
    let mut db = mem();
    assert_query_error(&mut db, &format!("SELECT {expr}"), code);
}

// ===========================================================================
// length(X): the number of bytes of the string X, a UInt64; NULL for NULL. A number
// is no string, so its length is ILLEGAL_TYPE_OF_ARGUMENT.
// ===========================================================================

#[test]
fn length_of_text() {
    eval_eq("length('abc')", int(3));
    eval_eq("length('')", int(0));
    eval_eq("length('hello world')", int(11));
}

#[test]
fn length_of_null_is_null() {
    eval_eq("length(NULL)", null());
}

#[test]
fn length_of_number_is_an_error() {
    eval_error("length(123)", ErrorCode::IllegalTypeOfArgument);
    eval_error("length(12.5)", ErrorCode::IllegalTypeOfArgument);
}

#[test]
fn length_is_uint64() {
    assert_eq!(eval_type("length('abc')"), "UInt64");
}

#[test]
fn length_of_blob_counts_bytes() {
    eval_eq("length(x'0102')", int(2));
    eval_eq("length(x'00ff10')", int(3));
}

#[test]
fn length_of_text_counts_bytes_not_code_points() {
    // "café" is 4 code points but 5 UTF-8 bytes ('é' is 2 bytes): length counts bytes.
    eval_eq("length('café')", int(5));
    eval_eq("length('áéíóú')", int(10));
}

// ===========================================================================
// length(X) counts bytes.
// ===========================================================================

#[test]
fn byte_length_basic() {
    eval_eq("length('abc')", int(3));
    eval_eq("length('')", int(0));
}

#[test]
fn byte_length_of_null_is_null() {
    eval_eq("length(NULL)", null());
}

#[test]
fn byte_length_counts_bytes_of_the_utf8_encoding() {
    // Byte count, not character count: 'é' is 2 bytes in UTF-8, so "café" is 5 bytes.
    eval_eq("length('café')", int(5));
}

#[test]
fn byte_length_of_hex_string_and_number() {
    eval_eq("length(x'0102')", int(2));
    eval_error("length(123)", ErrorCode::IllegalTypeOfArgument);
}

// ===========================================================================
// substring(X,Y,Z) / substring(X,Y): the bytes of X from the Y-th, Z long.
// The left-most byte is number 1; Y = 0 is an empty result; a negative Y counts from
// the right. Z omitted runs to the end; a negative Z leaves abs(Z) bytes off the end.
// ===========================================================================

#[test]
fn substr_three_arg_positive() {
    eval_eq("substring('abcdef',2,3)", text("bcd"));
    eval_eq("substring('abcdef',1,3)", text("abc")); // left-most char is 1
    eval_eq("substring('abcdef',4,2)", text("de"));
}

#[test]
fn substr_two_arg_runs_to_end() {
    eval_eq("substring('abcdef',2)", text("bcdef"));
    eval_eq("substring('abcdef',3)", text("cdef"));
    eval_eq("substring('abcdef',1)", text("abcdef"));
}

#[test]
fn substr_negative_y_counts_from_the_right() {
    eval_eq("substring('abcdef',-2,2)", text("ef"));
    eval_eq("substring('abcdef',-2)", text("ef")); // to the end, from 2nd-from-right
    eval_eq("substring('abcdef',-3,2)", text("de"));
}

#[test]
fn substr_negative_z_leaves_bytes_off_the_end() {
    // From the Y-th byte to abs(Z) bytes before the end.
    eval_eq("substring('abcdef',3,-2)", text("cd"));
    eval_eq("substring('abcdef',2,-1)", text("bcde"));
}

#[test]
fn substr_boundary_positions() {
    eval_eq("substring('abc',0)", text("")); // Y=0: no byte is number 0
    eval_eq("substring('abcdef',2,100)", text("bcdef")); // Z past the end clamps
    eval_eq("substring('abcdef',10)", text("")); // Y past the end is empty
}

#[test]
fn substr_null_arguments_yield_null() {
    eval_eq("substring(NULL,1,1)", null());
    eval_eq("substring('abc',NULL)", null());
    eval_eq("substring('abc',1,NULL)", null());
}

#[test]
fn substr_of_text_indexes_bytes() {
    // Multi-byte characters are indexed by byte: 'á' is C3 A1, 'é' C3 A9, 'ú' C3 BA.
    eval_eq("substring('áéíóú',2,2)", blob(&[0xA1, 0xC3]));
    eval_eq("substring('áéíóú',-1)", blob(&[0xBA]));
}

#[test]
fn substr_of_hex_string_indexes_bytes() {
    eval_eq("substring(x'00112233',2,2)", blob(&[0x11, 0x22]));
    eval_eq("substring(x'00112233',2)", blob(&[0x11, 0x22, 0x33]));
    eval_eq("substring(x'0102030405',-2,2)", blob(&[0x04, 0x05]));
}

// ===========================================================================
// upper(X) / lower(X): the ASCII letters of X converted to upper / lower case; every
// other byte is left as-is.
// ===========================================================================

#[test]
fn upper_and_lower_basic() {
    eval_eq("upper('abcXYZ')", text("ABCXYZ"));
    eval_eq("lower('abcXYZ')", text("abcxyz"));
    eval_eq("upper('abc123')", text("ABC123")); // digits unchanged
}

#[test]
fn upper_and_lower_are_ascii_only() {
    // Non-ASCII letters are left as-is.
    eval_eq("upper('café')", text("CAFé"));
    eval_eq("lower('CAFÉ')", text("cafÉ"));
}

#[test]
fn upper_and_lower_of_null_is_null() {
    eval_eq("upper(NULL)", null());
    eval_eq("lower(NULL)", null());
}

// ===========================================================================
// trim(X[,Y]) / ltrim / rtrim: X without any of the bytes of Y at both ends (spaces
// when Y is omitted); ltrim and rtrim trim one side.
// ===========================================================================

#[test]
fn trim_family_default_removes_spaces() {
    eval_eq("trim('  ab  ')", text("ab"));
    eval_eq("trim_left('  ab')", text("ab"));
    eval_eq("trim_right('ab  ')", text("ab"));
    // Each one-sided form leaves the other side alone.
    eval_eq("trim_left('  ab  ')", text("ab  "));
    eval_eq("trim_right('  ab  ')", text("  ab"));
}

#[test]
fn trim_family_two_arg_uses_char_set() {
    // Y is a SET of characters; any of them is stripped, greedily.
    eval_eq("trim('xxabxx','x')", text("ab"));
    eval_eq("trim_left('xxab','x')", text("ab"));
    eval_eq("trim_right('abxx','x')", text("ab"));
    eval_eq("trim('xyzabczyx','xyz')", text("abc"));
    eval_eq("trim('abacaba','ab')", text("c"));
}

#[test]
fn trim_only_touches_the_ends() {
    // Interior members of the set are preserved.
    eval_eq("trim('xaxbx','x')", text("axb"));
    eval_eq("trim('   ')", text("")); // all spaces removed
}

#[test]
fn trim_family_null_yields_null() {
    eval_eq("trim(NULL)", null());
    eval_eq("trim(NULL,'x')", null());
    eval_eq("trim_left(NULL)", null());
    eval_eq("trim_right(NULL)", null());
}

// ===========================================================================
// replace_all(X,Y,Z): X with Z substituted for every occurrence of Y, matched byte for
// byte; an empty Y leaves X unchanged. A NULL argument gives NULL.
// ===========================================================================

#[test]
fn replace_basic() {
    eval_eq("replace_all('abcabc','b','X')", text("aXcaXc"));
    eval_eq("replace_all('abc','x','y')", text("abc")); // no occurrence -> unchanged
    eval_eq("replace_all('aaa','a','bb')", text("bbbbbb"));
    eval_eq("replace_all('abcabc','abc','X')", text("XX"));
}

#[test]
fn replace_empty_pattern_returns_x_unchanged() {
    eval_eq("replace_all('abcabc','','X')", text("abcabc"));
    // A NULL argument gives NULL even with an empty Y.
    eval_eq("replace_all('abc','',NULL)", null());
}

#[test]
fn replace_uses_binary_case_sensitive_matching() {
    // Byte matching is case-sensitive: only lowercase 'a' matches.
    eval_eq("replace_all('aAaA','a','X')", text("XAXA"));
}

#[test]
fn replace_null_arguments_yield_null() {
    eval_eq("replace_all(NULL,'a','b')", null());
    eval_eq("replace_all('abc',NULL,'b')", null());
    eval_eq("replace_all('abc','a',NULL)", null());
}

// ===========================================================================
// instr(X,Y): the number of bytes before the first occurrence
// of Y in X plus 1, or 0 when Y is nowhere in X, a UInt64; NULL for a NULL argument.
// ===========================================================================

#[test]
fn instr_finds_first_occurrence() {
    eval_eq("instr('abcabc','c')", int(3));
    eval_eq("instr('abcabc','bc')", int(2));
    eval_eq("instr('abcabc','abc')", int(1));
    eval_eq("instr('hello world','world')", int(7));
}

#[test]
fn instr_not_found_is_zero() {
    eval_eq("instr('abc','x')", int(0));
    eval_eq("instr('abc','abcd')", int(0)); // needle longer than haystack
}

#[test]
fn instr_empty_needle_is_one() {
    eval_eq("instr('abc','')", int(1));
}

#[test]
fn instr_null_argument_yields_null() {
    eval_eq("instr(NULL,'a')", null());
    eval_eq("instr('abc',NULL)", null());
}

#[test]
fn instr_counts_bytes_for_text() {
    // 'b' is the 4th byte of "aébc" ('é' is 2 bytes).
    eval_eq("instr('aébc','b')", int(4));
    assert_eq!(eval_type("instr('aébc','b')"), "UInt64");
}

#[test]
fn instr_of_two_hex_strings_counts_bytes() {
    eval_eq("instr(x'0102030405',x'0304')", int(3));
    eval_eq("instr(x'0102030405',x'0909')", int(0));
}

// ===========================================================================
// concat(...) / concat_with_separator(SEP,...): the text of every argument, joined (by SEP for
// concat_ws); a number contributes its text. A NULL argument gives NULL.
// ===========================================================================

#[test]
fn concat_joins_its_arguments() {
    eval_eq("concat('a','b','c')", text("abc"));
    eval_eq("concat(1,2,3)", text("123")); // the text of each number
}

#[test]
fn concat_with_a_null_argument_is_null() {
    eval_eq("concat('a',NULL,'c')", null());
    eval_eq("concat(NULL,NULL)", null());
}

#[test]
fn concat_ws_joins_with_separator() {
    eval_eq("concat_with_separator('-','a','b')", text("a-b"));
    eval_eq("concat_with_separator('-','a')", text("a"));
    eval_eq("concat_with_separator(',',1,2,3)", text("1,2,3"));
}

#[test]
fn concat_ws_with_a_null_value_is_null() {
    eval_eq("concat_with_separator(',','a',NULL,'c')", null());
}

#[test]
fn concat_ws_null_separator_is_null() {
    eval_eq("concat_with_separator(NULL,'a','b')", null());
}

#[test]
fn concat_ws_all_values_null_is_null() {
    eval_eq("concat_with_separator('-',NULL,NULL)", null());
}

// ===========================================================================
// hex_encode(X): the upper-case hexadecimal digits of the bytes of a string X, or of the
// value of an integer X (big-endian, without leading zero bytes).
// ===========================================================================

#[test]
fn hex_of_text_and_blob() {
    eval_eq("hex_encode('abc')", text("616263")); // 'a'=0x61 'b'=0x62 'c'=0x63
    eval_eq("hex_encode(x'0f10')", text("0F10")); // upper-case output
    eval_eq("hex_encode(x'00ff')", text("00FF"));
    eval_eq("hex_encode('')", text(""));
}

#[test]
fn hex_of_number_is_its_binary_value() {
    // 12345678 is 0xBC614E: the integer's bytes, not the digits of its text.
    eval_eq("hex_encode(12345678)", text("BC614E"));
}

// ===========================================================================
// char(X1,...,XN): the string of the bytes X1 through XN.
// ===========================================================================

#[test]
fn char_builds_a_string_from_code_points() {
    eval_eq("char(72,73)", text("HI"));
    eval_eq("char(65)", text("A"));
    eval_eq("char(104,105)", text("hi"));
    eval_eq("char(65,66,67)", text("ABC"));
}

#[test]
fn char_of_a_byte_above_ascii_is_that_byte() {
    // 233 is the single byte E9, not the two UTF-8 bytes of 'é'.
    eval_eq("char(233)", blob(&[0xE9]));
}

// Native printf conversions; brace-based format has its own cases below.

#[test]
fn format_pinned_examples() {
    eval_eq("printf('%d-%s',5,'x')", text("5-x"));
    eval_eq("printf('%d',42)", text("42"));
    eval_eq("printf('%.2f',3.14159)", text("3.14"));
    eval_eq("printf('%5d',3)", text("    3")); // width 5, right-justified
    eval_eq("printf('%x',255)", text("ff")); // lower-case hex
}

#[test]
fn format_integer_specifiers() {
    eval_eq("printf('%i',42)", text("42")); // %i is an alias for %d
    eval_eq("printf('%u',5)", text("5"));
    eval_eq("printf('%X',255)", text("FF")); // upper-case hex
    eval_eq("printf('%o',8)", text("10")); // octal
    eval_eq("printf('%u',-1)", text("18446744073709551615"));
}

#[test]
fn format_integer_sign_flags() {
    eval_eq("printf('%+d',5)", text("+5"));
    eval_eq("printf('%+d',-5)", text("-5"));
    eval_eq("printf('% d',5)", text(" 5")); // space flag
}

#[test]
fn format_integer_width_and_precision() {
    eval_eq("printf('%-5d',3)", text("3    ")); // left-justified
    eval_eq("printf('%05d',42)", text("00042")); // zero-padded
    eval_eq("printf('%05d',-42)", text("-0042"));
    eval_eq("printf('%.4d',42)", text("0042")); // precision = min digits
}

#[test]
fn format_alternate_form_prefixes() {
    // "#" prepends 0/0x/0X for octal/hex.
    eval_eq("printf('%#x',255)", text("0xff"));
    eval_eq("printf('%#X',255)", text("0XFF"));
    eval_eq("printf('%#o',8)", text("010"));
}

#[test]
fn format_string_specifier() {
    eval_eq("printf('%s','hello')", text("hello"));
    eval_eq("printf('%.2s','hello')", text("he")); // precision = leading bytes
    eval_eq("printf('%5s','hi')", text("   hi"));
    eval_eq("printf('%-5s','hi')", text("hi   "));
    eval_eq("printf('[%s]',NULL)", null());
}

#[test]
fn format_percent_and_literals() {
    eval_eq("printf('%%')", text("%"));
    eval_eq("printf('100%%')", text("100%"));
    eval_eq("printf('no substitutions')", text("no substitutions"));
}

#[test]
fn format_float_specifiers() {
    eval_eq("printf('%f',3.5)", text("3.500000")); // default precision 6
    eval_eq("printf('%.0f',3.7)", text("4")); // rounds
    eval_eq("printf('%.3f',2.0)", text("2.000"));
    eval_eq("printf('%e',1000.0)", text("1.000000e+03"));
    eval_eq("printf('%E',1000.0)", text("1.000000E+03"));
}

#[test]
fn format_general_float() {
    eval_eq("printf('%g',100000.0)", text("100000"));
    eval_eq("printf('%g',1000000.0)", text("1e+06"));
}

#[test]
fn format_null_format_string_is_null() {
    eval_eq("printf(NULL)", null());
    eval_eq("printf(NULL)", null());
}

#[test]
fn brace_format_and_printf_have_distinct_native_contracts() {
    eval_eq("format_string('{0}-{1}-{{}}', 5, 'x')", text("5-x-{}"));
    eval_eq("format_string('{1}/{0}', 5, 'x')", text("x/5"));
    eval_eq("format_string('{}', NULL)", null());
    eval_eq("printf('%c', 65)", text("A"));
    eval_eq("printf('%hhd:%hd:%1$d',257,65537,2)", text("1:1:2"));
    eval_eq("printf('%d',to_uint64(4294967297))", text("4294967297"));
    eval_error("printf('%d',1.5)", ErrorCode::InvalidArgument);
    eval_error("printf('%f',1)", ErrorCode::InvalidArgument);
    eval_error("printf('%x',1.5)", ErrorCode::InvalidArgument);
    eval_eq("instr('AbCd', 'bc')", int(2));
    eval_error("printf('%d')", ErrorCode::WrongArgumentCount);
    eval_error("printf('%s', 1)", ErrorCode::InvalidArgument);
    eval_error("format_string('{2}', 1)", ErrorCode::InvalidArgument);
    eval_error("format_string('{}-{1}', 1, 2)", ErrorCode::InvalidArgument);
    eval_error("format_string('{{{}}}', 1)", ErrorCode::InvalidArgument);
    eval_error("printf('%*d', 3, 1)", ErrorCode::WrongArgumentCount);
    eval_error("printf('%*d', 3)", ErrorCode::InvalidArgument);
}
