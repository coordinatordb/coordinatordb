/** Native date conversion and second differences, checked against the reference engine (26.8). */
mod conformance;
use conformance::*;
use coordinator::ErrorCode;

#[test]
fn date_is_the_native_date_conversion() {
    eval_eq("to_string(date('2024-02-29'))", text("2024-02-29"));
    eval_eq("to_string(date(1))", text("1970-01-02"));
    eval_eq("to_string(date(1700000000))", text("2023-11-14"));
    assert_eq!(eval_type("date('2024-02-29')"), "Date");
    eval_eq("date(NULL)", null());
    assert_query_error(
        &mut mem(),
        "SELECT date('not a date')",
        ErrorCode::CannotParseDate,
    );
    assert_query_error(
        &mut mem(),
        "SELECT date('2024-01-01', '+1 day')",
        ErrorCode::UnknownTimezone,
    );
}

#[test]
fn timediff_compares_native_seconds_and_fractional_boundaries() {
    eval_eq(
        "time_diff_seconds(to_date('2024-01-01'), to_date('2024-01-03'))",
        int(172800),
    );
    eval_eq("time_diff_seconds(to_datetime(5), to_datetime(2))", int(-3));
    eval_eq(
        "time_diff_seconds(to_datetime64('2024-01-01 00:00:00.900', 3), to_datetime64('2024-01-01 00:00:01.100', 3))",
        int(1),
    );
    eval_eq("time_diff_seconds(NULL, to_datetime(1))", null());
    assert_eq!(
        eval_type("time_diff_seconds(to_datetime(0), to_datetime(1))"),
        "Int64"
    );
    assert_query_error(
        &mut mem(),
        "SELECT time_diff_seconds('2024-01-01', '2024-01-02')",
        ErrorCode::IllegalTypeOfArgument,
    );
    assert_query_error(
        &mut mem(),
        "SELECT time_diff_seconds(to_datetime(0), to_datetime(1), 'UTC')",
        ErrorCode::WrongArgumentCount,
    );
}
