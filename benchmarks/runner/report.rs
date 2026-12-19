/*! Result equivalence, robust statistics, and terminal comparison tables. */

use crate::json::{JsonNumber, JsonValue};
use crate::model::{DatabaseReport, RunReport};
use coordinator_types::{DataType, TupleDef};
use std::collections::BTreeMap;

/** Per-value comparison strategy derived from column types. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ValueRule {
    /** Exact comparison for integers, `Decimal`, strings, booleans, dates, etc. */
    Exact,
    /** Floating-point comparison using a relative tolerance of `1e-9`. */
    Float,
    /** Homogeneous array whose elements follow the inner rule. */
    Array(Box<ValueRule>),
    /** Positional tuple serialized as a JSON array. */
    Tuple(Vec<ValueRule>),
    /** Named tuple serialized as a JSON object with field-specific rules. */
    NamedTuple(BTreeMap<String, ValueRule>),
    /** Map serialized as a JSON object whose values follow the inner rule. */
    Map(Box<ValueRule>),
    /**
     * Fallback when schema metadata is absent or the column is dynamically typed
     * (`JSON`, `Dynamic`, `Variant`): integer-syntax JSON numbers are compared strictly,
     * while floating-point syntax uses the `1e-9` relative tolerance.
     */
    Inferred,
}

impl ValueRule {
    /** Derive a comparison rule from a SQL column `DataType`. */
    pub fn from_data_type(ty: &DataType) -> Self {
        match ty {
            DataType::Float16 | DataType::BFloat16 | DataType::Float32 | DataType::Float64 => {
                Self::Float
            }
            DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Int128
            | DataType::Int256
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::UInt128
            | DataType::UInt256
            | DataType::Decimal { .. } => Self::Exact,
            DataType::Nullable(inner) | DataType::LowCardinality(inner) => {
                Self::from_data_type(inner)
            }
            DataType::Array(inner) => Self::Array(Box::new(Self::from_data_type(inner))),
            DataType::Map(def) => Self::Map(Box::new(Self::from_data_type(&def.value))),
            DataType::Tuple(def) => Self::from_tuple_def(def),
            DataType::Nested(def) => Self::Array(Box::new(Self::from_tuple_def(def))),
            DataType::SimpleAggregateFunction(sig) => sig
                .args
                .first()
                .map(Self::from_data_type)
                .unwrap_or(Self::Inferred),
            DataType::Json(_) | DataType::Dynamic { .. } | DataType::Variant(_) => Self::Inferred,
            _ => Self::Exact,
        }
    }

    fn from_tuple_def(def: &TupleDef) -> Self {
        match &def.names {
            Some(names) => {
                let fields = names
                    .iter()
                    .zip(def.elements.iter())
                    .map(|(name, element)| (name.to_string(), Self::from_data_type(element)))
                    .collect();
                Self::NamedTuple(fields)
            }
            None => Self::Tuple(def.elements.iter().map(Self::from_data_type).collect()),
        }
    }
}

/** Column name to comparison rule mapping for one query result. */
pub type ResultSchema = BTreeMap<String, ValueRule>;

#[derive(Clone, Copy)]
struct Stats {
    median: f64,
    min: f64,
    max: f64,
}

pub fn print(report: &RunReport) {
    println!("\nMemory: observed peak tracked query memory, not process RSS.");
    println!(
        "Cells: median [min-max]; N/A means the live query was not observed by a memory sample."
    );
    for scale in &report.scales {
        println!("\nRows: {}", scale.rows);
        let Some(first) = scale.scenarios.first() else {
            continue;
        };
        let mut header = vec!["Scenario".to_owned(), "Query".to_owned()];
        for database in &first.databases {
            header.push(format!("{} time ms", database.database));
            header.push(format!("{} memory MiB", database.database));
        }
        for database in first.databases.iter().skip(1) {
            header.push(format!(
                "{}/{} time",
                first.databases[0].database, database.database
            ));
        }
        let mut rows = vec![header];
        for scenario in &scale.scenarios {
            let mut row = vec![
                scenario.name.clone(),
                scenario
                    .sql
                    .split_whitespace()
                    .collect::<Vec<_>>()
                    .join(" "),
            ];
            for database in &scenario.databases {
                row.push(time_cell(database));
                row.push(memory_cell(database));
            }
            for database in scenario.databases.iter().skip(1) {
                row.push(ratio_cell(&scenario.databases[0], database));
            }
            rows.push(row);
        }
        print_table(&rows);
        for scenario in &scale.scenarios {
            for database in &scenario.databases {
                if let Some(error) = &database.error {
                    println!(
                        "{} / {} / {}: {error}",
                        scale.rows, scenario.name, database.database
                    );
                }
            }
        }
    }
}

fn time_cell(report: &DatabaseReport) -> String {
    if report.status != "OK" {
        return report.status.clone();
    }
    stats(
        report
            .attempts
            .iter()
            .map(|attempt| attempt.elapsed_ms)
            .collect(),
    )
    .map(format_stats)
    .unwrap_or_else(|| "N/A".into())
}

fn memory_cell(report: &DatabaseReport) -> String {
    if report.status != "OK" {
        return report.status.clone();
    }
    stats(
        report
            .attempts
            .iter()
            .filter_map(|attempt| attempt.memory_bytes)
            .map(|bytes| bytes as f64 / (1024.0 * 1024.0))
            .collect(),
    )
    .map(format_stats)
    .unwrap_or_else(|| "N/A".into())
}

fn ratio_cell(coordinator: &DatabaseReport, other: &DatabaseReport) -> String {
    if coordinator.status != "OK" || other.status != "OK" {
        return "N/A".into();
    }
    let Some(coordinator) = stats(
        coordinator
            .attempts
            .iter()
            .map(|attempt| attempt.elapsed_ms)
            .collect(),
    ) else {
        return "N/A".into();
    };
    let Some(other) = stats(
        other
            .attempts
            .iter()
            .map(|attempt| attempt.elapsed_ms)
            .collect(),
    ) else {
        return "N/A".into();
    };
    if other.median == 0.0 {
        "N/A".into()
    } else {
        format!("{:.2}x", coordinator.median / other.median)
    }
}

fn stats(mut values: Vec<f64>) -> Option<Stats> {
    if values.is_empty() {
        return None;
    }
    values.sort_by(f64::total_cmp);
    let middle = values.len() / 2;
    let median = if values.len().is_multiple_of(2) {
        (values[middle - 1] + values[middle]) / 2.0
    } else {
        values[middle]
    };
    Some(Stats {
        median,
        min: values[0],
        max: values[values.len() - 1],
    })
}

fn format_stats(stats: Stats) -> String {
    format!("{:.2} [{:.2}-{:.2}]", stats.median, stats.min, stats.max)
}

pub fn print_table(rows: &[Vec<String>]) {
    let columns = rows.first().map(Vec::len).unwrap_or(0);
    let widths: Vec<usize> = (0..columns)
        .map(|column| rows.iter().map(|row| row[column].len()).max().unwrap_or(0))
        .collect();
    for (index, row) in rows.iter().enumerate() {
        let cells: Vec<String> = row
            .iter()
            .zip(&widths)
            .enumerate()
            .map(|(column, (cell, width))| {
                if column <= 1 {
                    format!("{cell:<width$}")
                } else {
                    format!("{cell:>width$}")
                }
            })
            .collect();
        println!("| {} |", cells.join(" | "));
        if index == 0 {
            let separator: Vec<String> = widths.iter().map(|width| "-".repeat(*width)).collect();
            println!("| {} |", separator.join(" | "));
        }
    }
}

pub fn equivalent(
    left: &[JsonValue],
    right: &[JsonValue],
    ordered: bool,
    schema: Option<&ResultSchema>,
) -> bool {
    if left.len() != right.len() {
        return false;
    }
    if ordered {
        return left
            .iter()
            .zip(right)
            .all(|(left, right)| row_equal(left, right, schema));
    }
    let mut matched = vec![false; right.len()];
    left.iter().all(|left| {
        right
            .iter()
            .enumerate()
            .position(|(index, right)| !matched[index] && row_equal(left, right, schema))
            .inspect(|index| matched[*index] = true)
            .is_some()
    })
}

fn row_equal(left: &JsonValue, right: &JsonValue, schema: Option<&ResultSchema>) -> bool {
    match (left, right, schema) {
        (JsonValue::Object(left), JsonValue::Object(right), Some(schema)) => {
            left.len() == right.len()
                && left.iter().all(|(key, left_value)| {
                    right.get(key).is_some_and(|right_value| {
                        let rule = schema.get(key).unwrap_or(&ValueRule::Inferred);
                        value_equal(left_value, right_value, rule)
                    })
                })
        }
        _ => value_equal(left, right, &ValueRule::Inferred),
    }
}

fn value_equal(left: &JsonValue, right: &JsonValue, rule: &ValueRule) -> bool {
    match (left, right) {
        (JsonValue::Number(left), JsonValue::Number(right)) => match rule {
            ValueRule::Float => float_equal(left, right),
            ValueRule::Exact => exact_number_equal(left, right),
            _ => {
                if left.is_integer_syntax() && right.is_integer_syntax() {
                    exact_number_equal(left, right)
                } else {
                    float_equal(left, right)
                }
            }
        },
        (JsonValue::Array(left), JsonValue::Array(right)) => {
            if left.len() != right.len() {
                return false;
            }
            match rule {
                ValueRule::Array(inner) => left
                    .iter()
                    .zip(right)
                    .all(|(left, right)| value_equal(left, right, inner)),
                ValueRule::Tuple(elements) if elements.len() == left.len() => left
                    .iter()
                    .zip(right)
                    .zip(elements)
                    .all(|((left, right), element_rule)| value_equal(left, right, element_rule)),
                _ => left
                    .iter()
                    .zip(right)
                    .all(|(left, right)| value_equal(left, right, &ValueRule::Inferred)),
            }
        }
        (JsonValue::Object(left), JsonValue::Object(right)) => {
            left.len() == right.len()
                && left.iter().all(|(key, left_value)| {
                    right.get(key).is_some_and(|right_value| {
                        let child_rule = match rule {
                            ValueRule::NamedTuple(fields) => {
                                fields.get(key).unwrap_or(&ValueRule::Inferred)
                            }
                            ValueRule::Map(value_rule) => value_rule.as_ref(),
                            _ => &ValueRule::Inferred,
                        };
                        value_equal(left_value, right_value, child_rule)
                    })
                })
        }
        _ => left == right,
    }
}

fn exact_number_equal(left: &JsonNumber, right: &JsonNumber) -> bool {
    let (Some(left), Some(right)) = (left.exact_decimal(), right.exact_decimal()) else {
        return false;
    };
    left == right
}

fn float_equal(left: &JsonNumber, right: &JsonNumber) -> bool {
    let (Some(left), Some(right)) = (left.as_f64(), right.as_f64()) else {
        return false;
    };
    let tolerance = 1e-9 * left.abs().max(right.abs()).max(1.0);
    (left - right).abs() <= tolerance
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::json::parse_str;

    fn rows(items: &[&str]) -> Vec<JsonValue> {
        items
            .iter()
            .map(|item| parse_str(item).expect("valid test JSON"))
            .collect()
    }

    fn schema(columns: &[(&str, &str)]) -> ResultSchema {
        columns
            .iter()
            .map(|(name, ty)| {
                let data_type = DataType::from_name(ty).expect("valid DataType");
                ((*name).to_owned(), ValueRule::from_data_type(&data_type))
            })
            .collect()
    }

    #[test]
    fn unordered_rows_and_float_rounding_are_equivalent() {
        let left = rows(&[r#"{"v": 1.0}"#, r#"{"v": 2.0}"#]);
        let right = rows(&[r#"{"v": 2.0}"#, r#"{"v": 1.000000000001}"#]);
        let types = schema(&[("v", "Float64")]);
        assert!(equivalent(&left, &right, false, Some(&types)));
        assert!(!equivalent(&left, &right, true, Some(&types)));
        assert!(equivalent(&left, &right, false, None));
    }

    #[test]
    fn integers_are_compared_strictly_with_and_without_schema() {
        let left = rows(&[r#"{"id": 1000000000}"#]);
        let right = rows(&[r#"{"id": 1000000001}"#]);
        let types = schema(&[("id", "UInt64")]);
        assert!(!equivalent(&left, &right, true, Some(&types)));
        assert!(!equivalent(&left, &right, true, None));

        let max_left = rows(&[r#"{"id": 18446744073709551615}"#]);
        let max_right = rows(&[r#"{"id": 18446744073709551614}"#]);
        assert!(!equivalent(&max_left, &max_right, true, Some(&types)));
        assert!(!equivalent(&max_left, &max_right, true, None));
        assert!(equivalent(&max_left, &max_left, true, Some(&types)));

        let i128_left = rows(&[r#"{"n": -170141183460469231731687303715884105728}"#]);
        let i128_right = rows(&[r#"{"n": -170141183460469231731687303715884105727}"#]);
        let i128_types = schema(&[("n", "Int128")]);
        assert!(!equivalent(
            &i128_left,
            &i128_right,
            true,
            Some(&i128_types)
        ));
        assert!(!equivalent(&i128_left, &i128_right, true, None));
    }

    #[test]
    fn decimals_are_compared_exactly_while_floats_keep_tolerance() {
        let types = schema(&[
            ("amount", "Decimal(18, 2)"),
            ("big_dec", "Decimal(38, 10)"),
            ("approx", "Float64"),
        ]);

        // Equivalent decimal formatting (trailing zeros / whole numbers) matches exactly.
        let left = rows(&[r#"{"amount": 123.40, "big_dec": 42, "approx": 1}"#]);
        let right = rows(&[r#"{"amount": 123.4, "big_dec": 42.00, "approx": 1.000000000001}"#]);
        assert!(equivalent(&left, &right, true, Some(&types)));

        // Within 1e-9 relative float tolerance (0.01 / 1e8 = 1e-10), but MUST fail for Decimal.
        let dec_left = rows(&[r#"{"amount": 100000000.01, "big_dec": 1, "approx": 1.0}"#]);
        let dec_right = rows(&[r#"{"amount": 100000000.02, "big_dec": 1, "approx": 1.0}"#]);
        assert!(!equivalent(&dec_left, &dec_right, true, Some(&types)));

        // Exceeds f64 53-bit significand precision, MUST fail for Decimal128.
        let big_left =
            rows(&[r#"{"amount": 0, "big_dec": 99999999999999999999.0000000001, "approx": 1.0}"#]);
        let big_right =
            rows(&[r#"{"amount": 0, "big_dec": 99999999999999999999.0000000002, "approx": 1.0}"#]);
        assert!(!equivalent(&big_left, &big_right, true, Some(&types)));
    }

    #[test]
    fn nested_arrays_maps_tuples_and_nullables_preserve_per_element_rules() {
        let types = schema(&[
            ("ids", "Array(UInt64)"),
            ("counts", "Map(String, UInt64)"),
            ("pair", "Tuple(UInt64, Float64)"),
            ("named", "Tuple(total Decimal(18, 2), ratio Float64)"),
            ("opt", "Nullable(Decimal(18, 2))"),
        ]);

        let base = rows(&[concat!(
            r#"{"ids":[1000000000,1000000002],"#,
            r#""counts":{"a":1000000000},"#,
            r#""pair":[1000000000,1.0],"#,
            r#""named":{"total":100000000.01,"ratio":2.0},"#,
            r#""opt":100000000.01}"#,
        )]);
        let float_diff_ok = rows(&[concat!(
            r#"{"ids":[1000000000,1000000002],"#,
            r#""counts":{"a":1000000000},"#,
            r#""pair":[1000000000,1.000000000001],"#,
            r#""named":{"total":100000000.010,"ratio":2.000000000001},"#,
            r#""opt":100000000.01}"#,
        )]);
        assert!(equivalent(&base, &float_diff_ok, true, Some(&types)));

        let bad_map = rows(&[concat!(
            r#"{"ids":[1000000000,1000000002],"#,
            r#""counts":{"a":1000000001},"#,
            r#""pair":[1000000000,1.0],"#,
            r#""named":{"total":100000000.01,"ratio":2.0},"#,
            r#""opt":100000000.01}"#,
        )]);
        assert!(!equivalent(&base, &bad_map, true, Some(&types)));

        let bad_named = rows(&[concat!(
            r#"{"ids":[1000000000,1000000002],"#,
            r#""counts":{"a":1000000000},"#,
            r#""pair":[1000000000,1.0],"#,
            r#""named":{"total":100000000.02,"ratio":2.0},"#,
            r#""opt":100000000.01}"#,
        )]);
        assert!(!equivalent(&base, &bad_named, true, Some(&types)));
    }

    #[test]
    fn even_statistics_use_the_middle_average() {
        let stats = stats(vec![4.0, 1.0, 2.0, 3.0]).expect("stats");
        assert_eq!(stats.median, 2.5);
        assert_eq!(stats.min, 1.0);
        assert_eq!(stats.max, 4.0);
    }
}
