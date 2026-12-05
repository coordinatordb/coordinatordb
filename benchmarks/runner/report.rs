/*! Result equivalence, robust statistics, and terminal comparison tables. */

use crate::model::{DatabaseReport, RunReport};
use serde_json::Value;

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

pub fn equivalent(left: &[Value], right: &[Value], ordered: bool) -> bool {
    if left.len() != right.len() {
        return false;
    }
    if ordered {
        return left
            .iter()
            .zip(right)
            .all(|(left, right)| value_equal(left, right));
    }
    let mut matched = vec![false; right.len()];
    left.iter().all(|left| {
        right
            .iter()
            .enumerate()
            .position(|(index, right)| !matched[index] && value_equal(left, right))
            .inspect(|index| matched[*index] = true)
            .is_some()
    })
}

fn value_equal(left: &Value, right: &Value) -> bool {
    match (left, right) {
        (Value::Number(left), Value::Number(right)) => {
            let (Some(left), Some(right)) = (left.as_f64(), right.as_f64()) else {
                return false;
            };
            let tolerance = 1e-9 * left.abs().max(right.abs()).max(1.0);
            (left - right).abs() <= tolerance
        }
        (Value::Array(left), Value::Array(right)) => {
            left.len() == right.len()
                && left
                    .iter()
                    .zip(right)
                    .all(|(left, right)| value_equal(left, right))
        }
        (Value::Object(left), Value::Object(right)) => {
            left.len() == right.len()
                && left
                    .iter()
                    .all(|(key, left)| right.get(key).is_some_and(|right| value_equal(left, right)))
        }
        _ => left == right,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn unordered_rows_and_float_rounding_are_equivalent() {
        let left = vec![json!({"v": 1.0}), json!({"v": 2.0})];
        let right = vec![json!({"v": 2.0}), json!({"v": 1.0 + 1e-12})];
        assert!(equivalent(&left, &right, false));
        assert!(!equivalent(&left, &right, true));
    }

    #[test]
    fn even_statistics_use_the_middle_average() {
        let stats = stats(vec![4.0, 1.0, 2.0, 3.0]).expect("stats");
        assert_eq!(stats.median, 2.5);
        assert_eq!(stats.min, 1.0);
        assert_eq!(stats.max, 4.0);
    }
}
