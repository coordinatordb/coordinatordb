/*! Case-sensitive native LIKE, Unicode wildcards, escaping, and wrapper types. */

mod conformance;

use conformance::*;

// ---- LIKE: the `%` wildcard (any run, including empty) -----------------------

#[test]
fn like_percent_prefix_suffix_and_middle() {
    eval_eq("'abc' LIKE 'a%'", int(1));
    eval_eq("'abc' LIKE '%c'", int(1));
    eval_eq("'abc' LIKE '%b%'", int(1));
    eval_eq("'abc' LIKE 'a%c'", int(1));
}

#[test]
fn like_percent_matches_empty_run() {
    // `%` matches zero characters, so the interior `%` spans nothing here.
    eval_eq("'ac' LIKE 'a%c'", int(1));
    // A lone `%` matches any whole string, including the empty string.
    eval_eq("'abc' LIKE '%'", int(1));
    eval_eq("'' LIKE '%'", int(1));
    // Adjacent `%` collapse to the same "any run" meaning.
    eval_eq("'abc' LIKE '%%'", int(1));
}

#[test]
fn like_percent_interior_does_not_overmatch() {
    // An interior `%` matches a run, but the literals around it must still line up:
    // the trailing `d` has nothing to match in "abc", so the whole pattern fails.
    eval_eq("'abc' LIKE 'a%d'", int(0));
    // ...and it succeeds when a real `d` follows the spanned run.
    eval_eq("'abcd' LIKE 'a%d'", int(1));
}

// ---- LIKE: the `_` wildcard (exactly one character) --------------------------

#[test]
fn like_underscore_matches_exactly_one() {
    eval_eq("'abc' LIKE 'a_c'", int(1));
    eval_eq("'abc' LIKE 'a__'", int(1));
    eval_eq("'abc' LIKE '___'", int(1));
    eval_eq("'a' LIKE '_'", int(1));
}

#[test]
fn like_underscore_wrong_length_fails() {
    // `_` consumes one character and no more/less than one.
    eval_eq("'abc' LIKE 'a_'", int(0));
    eval_eq("'abc' LIKE '____'", int(0));
    eval_eq("'' LIKE '_'", int(0));
}

// ---- LIKE: literal / exact and empty-pattern matching ------------------------

#[test]
fn like_exact_literal_match() {
    eval_eq("'abc' LIKE 'abc'", int(1));
    eval_eq("'abc' LIKE 'abd'", int(0));
    eval_eq("'abc' LIKE 'abcd'", int(0));
}

#[test]
fn like_empty_pattern_matches_only_empty_string() {
    eval_eq("'' LIKE ''", int(1));
    eval_eq("'a' LIKE ''", int(0));
}

// ---- LIKE: ASCII case-insensitivity ------------------------------------------

#[test]
fn like_is_case_sensitive_both_directions() {
    eval_eq("'a' LIKE 'A'", int(0));
    eval_eq("'A' LIKE 'a'", int(0));
    eval_eq("'ABC' LIKE 'abc'", int(0));
    eval_eq("'abc' LIKE 'ABC'", int(0));
}

#[test]
fn like_case_sensitivity_combines_with_wildcards() {
    eval_eq("'abc' LIKE 'AB%'", int(0));
    eval_eq("'abc' LIKE 'A_C'", int(0));
    eval_eq("'Hello' LIKE 'h_llo'", int(0));
}

#[test]
fn like_non_ascii_is_case_sensitive() {
    // Matching preserves case for non-ASCII characters as well as ASCII.
    eval_eq("'æ' LIKE 'Æ'", int(0));
    // The identical non-ASCII character still matches itself.
    eval_eq("'æ' LIKE 'æ'", int(1));
}

// ---- NOT LIKE ----------------------------------------------------------------

#[test]
fn not_like_inverts_the_match() {
    eval_eq("'abc' NOT LIKE 'x%'", int(1));
    eval_eq("'abc' NOT LIKE 'a%'", int(0));
    eval_eq("'abc' NOT LIKE 'abc'", int(0));
    eval_eq("'abc' NOT LIKE 'abd'", int(1));
}

// ---- LIKE with NULL operands -------------------------------------------------
// A NULL operand makes the result NULL (three-valued logic), not 0 or 1.

#[test]
fn like_with_null_operand_is_null() {
    eval_eq("NULL LIKE 'a'", null());
    eval_eq("'a' LIKE NULL", null());
    eval_eq("NULL LIKE NULL", null());
}

#[test]
fn not_like_with_null_operand_is_null() {
    // NULL propagates through the NOT as well.
    eval_eq("NULL NOT LIKE 'a'", null());
    eval_eq("'a' NOT LIKE NULL", null());
}

// ---- LIKE ... ESCAPE ---------------------------------------------------------

#[test]
fn like_escape_makes_percent_literal() {
    // Pattern `a\%c` with ESCAPE `\` means the literal string "a%c".
    eval_eq("'a%c' LIKE 'a\\%c' ESCAPE '\\\\'", int(1));
    // ...so a real character where the literal `%` is expected does NOT match.
    eval_eq("'axc' LIKE 'a\\%c' ESCAPE '\\\\'", int(0));
}

#[test]
fn like_escape_makes_underscore_literal() {
    // Pattern `a\_c` with ESCAPE `\` means the literal string "a_c".
    eval_eq("'a_c' LIKE 'a\\_c' ESCAPE '\\\\'", int(1));
    eval_eq("'axc' LIKE 'a\\_c' ESCAPE '\\\\'", int(0));
}

#[test]
fn like_escape_makes_escape_char_literal() {
    eval_eq(r"'a\\c' LIKE 'a\\\\c' ESCAPE '\\'", int(1));
}

#[test]
fn like_escape_realistic_percent_suffix() {
    // A common real-world use: match a value that literally ends in '%'.
    // SQL: '100%' LIKE '100\%' ESCAPE '\'
    eval_eq("'100%' LIKE '100\\%' ESCAPE '\\\\'", int(1));
    eval_eq("'100x' LIKE '100\\%' ESCAPE '\\\\'", int(0));
}

#[test]
fn like_escape_character_is_not_hardcoded_to_backslash() {
    // ESCAPE takes any single character; here '#' escapes the '%'.
    // SQL: 'a%c' LIKE 'a#%c' ESCAPE '#'
    eval_eq("'a%c' LIKE 'a#%c' ESCAPE '#'", int(1));
    eval_eq("'axc' LIKE 'a#%c' ESCAPE '#'", int(0));
}

#[test]
fn like_without_escape_treats_percent_as_wildcard() {
    // Contrast with the ESCAPE cases above: unescaped `%` is still a wildcard.
    eval_eq("'axc' LIKE 'a%c'", int(1));
}

// ---- Star and question mark are literal characters --------------------------

#[test]
fn like_treats_star_and_question_mark_as_literals() {
    eval_eq("'a*c' LIKE 'a*c'", int(1));
    eval_eq("'axc' LIKE 'a*c'", int(0));
    eval_eq("'a?c' LIKE 'a?c'", int(1));
    eval_eq("'axc' LIKE 'a?c'", int(0));
}

#[test]
fn like_function_form_uses_subject_then_pattern() {
    eval_eq("like('abc', 'a%')", int(1));
    eval_eq("like('abc', '%c')", int(1));
    eval_eq("like('abc', 'A%')", int(0));
    eval_eq("like('a%', 'abc')", int(0));
    eval_eq("like(NULL, 'abc')", null());
    eval_eq("like('abc', NULL)", null());
    assert_query_error(
        &mut mem(),
        "SELECT like('a', 'a', '#')",
        coordinator::ErrorCode::WrongArgumentCount,
    );
}

#[test]
fn single_char_wildcards_match_one_unicode_character() {
    eval_eq("'æ' LIKE '_'", int(1));
    eval_eq("'café' LIKE 'ca__'", int(1));
}

// ---- Subjects of the wrapper types (`like`) ---------------------
// An Enum is matched by its element name; a Variant or Dynamic value by the string it
// holds, and a row holding another type fails with ILLEGAL_TYPE_OF_ARGUMENT. Every
// expectation was checked against the local runner 26.8.

#[test]
fn enum_subject_matches_its_element_name() {
    eval_eq(
        "CAST('blue' AS Enum8('red' = 1, 'blue' = 2)) LIKE 'bl%'",
        int(1),
    );
}

#[test]
fn dynamic_and_variant_subjects_match_the_string_they_hold() {
    eval_eq("CAST('704-1' AS Dynamic) LIKE '704-%'", int(1));
    eval_eq("CAST('212-1' AS Dynamic) LIKE '704-%'", int(0));
    eval_eq("CAST('ab' AS Variant(String, UInt8)) LIKE 'a%'", int(1));
    assert_types(
        &mut mem(),
        "SELECT CAST('704-1' AS Dynamic) LIKE '704-%'",
        &["Nullable(UInt8)"],
    );
}

#[test]
fn dynamic_or_variant_row_of_another_type_is_an_illegal_type() {
    assert_query_error(
        &mut mem(),
        "SELECT CAST(5 AS Dynamic) LIKE '704-%'",
        coordinator::ErrorCode::IllegalTypeOfArgument,
    );
    assert_query_error(
        &mut mem(),
        "SELECT CAST(5 AS Variant(String, UInt8)) LIKE 'a%'",
        coordinator::ErrorCode::IllegalTypeOfArgument,
    );
}
