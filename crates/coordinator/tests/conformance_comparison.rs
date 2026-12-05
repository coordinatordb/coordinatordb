/*! Native comparisons, null tests, literal conversions, and byte ordering. */

mod conformance;

use conformance::*;
use coordinator::ErrorCode;

#[test]
fn eq_numeric_integer() {
    eval_eq("1=1", int(1));
    eval_eq("1=2", int(0));
    eval_eq("2=2", int(1));
    eval_eq("0=0", int(1));
    eval_eq("42=42", int(1));
    eval_eq("42=43", int(0));
    eval_eq("-1=-1", int(1));
    eval_eq("-1=1", int(0));
}

#[test]
fn eq_double_equals_is_synonym_for_equals() {
    eval_eq("1==1", int(1));
    eval_eq("1==2", int(0));
    eval_eq("2==2", int(1));
    eval_eq("'a'=='a'", int(1));
    eval_eq("'a'=='b'", int(0));
}

#[test]
fn eq_numeric_real_and_mixed() {
    eval_eq("2.0=2", int(1));
    eval_eq("2=2.0", int(1));
    eval_eq("2.5=2.5", int(1));
    eval_eq("2.5=2", int(0));
    eval_eq("1.0==1", int(1));
    eval_eq("3.14=3.14", int(1));
    eval_eq("0.0=0", int(1));
}

#[test]
fn eq_text_binary_collation() {
    eval_eq("'abc'='abc'", int(1));
    eval_eq("'abc'='abd'", int(0));
    eval_eq("'a'='a'", int(1));
    eval_eq("'a'='b'", int(0));
    eval_eq("''=''", int(1));
    eval_eq("'A'='a'", int(0));
}

#[test]
fn eq_with_null_yields_null() {
    eval_eq("1=NULL", null());
    eval_eq("NULL=1", null());
    eval_eq("NULL=NULL", null());
    eval_eq("1==NULL", null());
    eval_eq("NULL==NULL", null());
    eval_eq("'a'=NULL", null());
    eval_eq("NULL='a'", null());
}

#[test]
fn eq_string_literal_reads_as_the_number_type() {
    eval_eq("1='1'", int(1));
    eval_eq("'1'=1", int(1));
    eval_eq("2.0='2.0'", int(1));

    eval_eq("1='300'", int(0));
}

#[test]
fn eq_hex_string_literal_is_a_string() {
    eval_eq("'a'=x'61'", int(1));
}

#[test]
fn eq_string_literal_that_is_no_number_is_a_type_mismatch() {
    let mut db = mem();
    assert_query_error(&mut db, "SELECT 1=x'01'", ErrorCode::TypeMismatch);
}

#[test]
fn ne_angle_numeric() {
    eval_eq("1<>2", int(1));
    eval_eq("1<>1", int(0));
    eval_eq("2<>2", int(0));
    eval_eq("2<>3", int(1));
    eval_eq("-1<>1", int(1));
}

#[test]
fn ne_bang_is_synonym() {
    eval_eq("1!=1", int(0));
    eval_eq("1!=2", int(1));
    eval_eq("2!=2", int(0));
}

#[test]
fn ne_numeric_real() {
    eval_eq("2.0<>2", int(0));
    eval_eq("2.5<>2", int(1));
    eval_eq("2.5!=2.5", int(0));
}

#[test]
fn ne_text() {
    eval_eq("'a'<>'b'", int(1));
    eval_eq("'a'<>'a'", int(0));
    eval_eq("'a'!='b'", int(1));
    eval_eq("'a'!='a'", int(0));
    eval_eq("'abc'<>'abd'", int(1));
}

#[test]
fn ne_with_null_yields_null() {
    eval_eq("1<>NULL", null());
    eval_eq("NULL<>1", null());
    eval_eq("NULL<>NULL", null());
    eval_eq("1!=NULL", null());
    eval_eq("NULL!=NULL", null());
}

#[test]
fn ne_string_literal_reads_as_the_number_type() {
    eval_eq("1<>'1'", int(0));
    eval_eq("1!='1'", int(0));
    eval_eq("'a'<>x'61'", int(0));
}

#[test]
fn lt_numeric() {
    eval_eq("1<2", int(1));
    eval_eq("2<1", int(0));
    eval_eq("2<2", int(0));
    eval_eq("-1<0", int(1));
    eval_eq("0<-1", int(0));
}

#[test]
fn le_numeric() {
    eval_eq("2<=2", int(1));
    eval_eq("1<=2", int(1));
    eval_eq("2<=1", int(0));
    eval_eq("-1<=-1", int(1));
}

#[test]
fn gt_numeric() {
    eval_eq("3>2", int(1));
    eval_eq("2>3", int(0));
    eval_eq("3>3", int(0));
    eval_eq("0>-1", int(1));
}

#[test]
fn ge_numeric() {
    eval_eq("2>=3", int(0));
    eval_eq("3>=3", int(1));
    eval_eq("3>=2", int(1));
    eval_eq("-1>=0", int(0));
}

#[test]
fn ordering_is_numeric_not_lexicographic() {
    eval_eq("2<10", int(1));
    eval_eq("10>2", int(1));
    eval_eq("10<=2", int(0));
    eval_eq("100>=20", int(1));
    eval_eq("9<10", int(1));
}

#[test]
fn ordering_real() {
    eval_eq("2.0<2.5", int(1));
    eval_eq("2.5>2.0", int(1));
    eval_eq("2.5>=2.5", int(1));
    eval_eq("2.5<=2.5", int(1));
    eval_eq("1.5<2", int(1));
    eval_eq("2<1.5", int(0));
    eval_eq("-1.0<0", int(1));
}

#[test]
fn ordering_text_binary() {
    eval_eq("'a'<'b'", int(1));
    eval_eq("'b'<'a'", int(0));
    eval_eq("'a'<='a'", int(1));
    eval_eq("'a'<='b'", int(1));
    eval_eq("'b'>'a'", int(1));
    eval_eq("'a'>'b'", int(0));
    eval_eq("'a'>='b'", int(0));
    eval_eq("'b'>='a'", int(1));
    eval_eq("'abc'<'abd'", int(1));
}

#[test]
fn ordering_text_prefix_shorter_sorts_first() {
    eval_eq("'ab'<'abc'", int(1));
    eval_eq("'abc'<'ab'", int(0));
    eval_eq("'abc'>'ab'", int(1));
}

#[test]
fn ordering_text_case_sensitive_binary() {
    eval_eq("'A'<'a'", int(1));
    eval_eq("'Z'<'a'", int(1));
    eval_eq("'a'<'A'", int(0));
}

#[test]
fn ordering_with_null_yields_null() {
    eval_eq("NULL<1", null());
    eval_eq("1<NULL", null());
    eval_eq("NULL<=1", null());
    eval_eq("1<=NULL", null());
    eval_eq("NULL>1", null());
    eval_eq("1>NULL", null());
    eval_eq("NULL>=1", null());
    eval_eq("1>=NULL", null());
    eval_eq("NULL<NULL", null());
    eval_eq("NULL<'a'", null());
    eval_eq("NULL>x'00'", null());
}

#[test]
fn is_operator_with_null() {
    eval_eq("NULL IS NULL", int(1));
    eval_eq("1 IS NULL", int(0));
    eval_eq("'a' IS NULL", int(0));
}

#[test]
fn is_not_operator_with_null() {
    eval_eq("NULL IS NOT NULL", int(0));
    eval_eq("1 IS NOT NULL", int(1));
    eval_eq("'a' IS NOT NULL", int(1));
}

#[test]
fn ordering_string_literal_reads_as_the_number_type() {
    eval_eq("100 < '5'", int(0));
    eval_eq("'5' > 100", int(0));
    eval_eq("2.5 < '3'", int(1));
}

#[test]
fn ordering_string_literal_that_is_no_number_fails() {
    let mut db = mem();
    assert_query_error(&mut db, "SELECT 1 < 'a'", ErrorCode::TypeMismatch);
    assert_query_error(&mut db, "SELECT 1 < x'00'", ErrorCode::TypeMismatch);

    assert_query_error(&mut db, "SELECT 9e99 < 'a'", ErrorCode::CannotParseNumber);
}

#[test]
fn ordering_string_against_hex_string_compares_bytes() {
    eval_eq("'a' < x'00'", int(0));
    eval_eq("'z' < x'00'", int(0));
    eval_eq("x'00' > 'z'", int(0));
    eval_eq("x'00' < 'z'", int(1));
    eval_eq("'a' <= x'00'", int(0));
    eval_eq("x'ff' >= 'z'", int(1));
}

#[test]
fn cross_class_null_operator_still_null() {
    eval_eq("NULL < x'00'", null());
    eval_eq("NULL < 'a'", null());
    eval_eq("x'00' > NULL", null());
    eval_eq("'a' >= NULL", null());
}

#[test]
fn blob_vs_blob_equality() {
    eval_eq("x'01'=x'01'", int(1));
    eval_eq("x'01'=x'02'", int(0));
    eval_eq("x'0102'=x'0102'", int(1));
    eval_eq("x'0102'=x'0103'", int(0));
    eval_eq("x'01'<>x'02'", int(1));
    eval_eq("x'01'<>x'01'", int(0));
    eval_eq("x'01'!=x'02'", int(1));
    eval_eq("x'01'!=x'01'", int(0));
}

#[test]
fn blob_vs_blob_ordering_memcmp() {
    eval_eq("x'00'<x'01'", int(1));
    eval_eq("x'01'>x'00'", int(1));
    eval_eq("x'01'<x'00'", int(0));
    eval_eq("x'01'<=x'01'", int(1));
    eval_eq("x'01'>=x'01'", int(1));
    eval_eq("x'0100'>x'00'", int(1));
    eval_eq("x'00'<x'0000'", int(1));
    eval_eq("x'0000'>x'00'", int(1));
    eval_eq("x'ff'>x'01'", int(1));
    eval_eq("x'80'>x'7f'", int(1));
}

#[test]
fn blob_with_null_operand_yields_null() {
    eval_eq("x'00'=NULL", null());
    eval_eq("x'00'<>NULL", null());
    eval_eq("x'00'<NULL", null());
}
