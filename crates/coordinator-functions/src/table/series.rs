/*! Streaming `numbers` and `generate_series` relations over one `UInt64` column. */

use std::sync::Arc;

use coordinator_types::{CastMode, Caster, DataType, Error, ErrorCode, Result, Row, Value};

use super::{
    BoundTableFunction, TableFunction, TableFunctionArgument, TableFunctionColumn,
    TableFunctionCursor, TableFunctionSource,
};
use crate::registry::{Arity, FunctionRegistry};

/** Register the two series APIs and the camel-case alias of `generate_series`. */
pub(super) fn register(reg: &mut FunctionRegistry) {
    super::add(reg, "numbers", Arity::Range(0, 3), Numbers);
    super::add(reg, "numbers_mt", Arity::Range(0, 3), Numbers);
    for name in ["generate_series", "generateSeries"] {
        super::add(reg, name, Arity::Range(2, 3), GenerateSeries);
    }
}

#[derive(Debug)]
struct Numbers;

impl TableFunction for Numbers {
    fn bind(
        &self,
        name: &str,
        args: &[TableFunctionArgument],
        _: &dyn super::TableFunctionBindContext,
    ) -> Result<BoundTableFunction> {
        let (start, count, step) = match args {
            [] => (0, None, 1),
            [count] => (0, Some(u128::from(unsigned_arg(name, 0, count)?)), 1),
            [start, count] => (
                unsigned_arg(name, 0, start)?,
                Some(u128::from(unsigned_arg(name, 1, count)?)),
                1,
            ),
            [start, count, step] => {
                let start = unsigned_arg(name, 0, start)?;
                let count = u128::from(unsigned_arg(name, 1, count)?);
                let step = unsigned_arg(name, 2, step)?;
                if step == 0 {
                    return Err(invalid_step(name));
                }
                (start, Some(count.div_ceil(u128::from(step))), step)
            }
            _ => return Err(crate::registry::wrong_arg_count(name)),
        };
        Ok(bound(
            "number",
            SeriesSource {
                next: start,
                remaining: count,
                step,
                descending: false,
                parallel: name == "numbers_mt",
            },
        ))
    }
}

#[derive(Debug)]
struct GenerateSeries;

impl TableFunction for GenerateSeries {
    fn bind(
        &self,
        name: &str,
        args: &[TableFunctionArgument],
        _: &dyn super::TableFunctionBindContext,
    ) -> Result<BoundTableFunction> {
        let start = unsigned_arg(name, 0, &args[0])?;
        let stop = unsigned_arg(name, 1, &args[1])?;
        let (step, descending) = match args.get(2) {
            Some(step) => signed_step(name, step)?,
            None => (1, false),
        };
        let empty = if descending {
            start < stop
        } else {
            start > stop
        };
        let distance = if empty {
            0
        } else if descending {
            u128::from(start - stop) + 1
        } else {
            u128::from(stop - start) + 1
        };
        let remaining = if empty {
            0
        } else {
            distance.div_ceil(u128::from(step))
        };
        if remaining > u128::from(u64::MAX) {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!(
                    "Table function '{name}' would generate more values than can be represented in UInt64"
                ),
            ));
        }
        Ok(bound(
            "generate_series",
            SeriesSource {
                next: start,
                remaining: Some(remaining),
                step,
                descending,
                parallel: false,
            },
        ))
    }
}

/** Bind a one-column UInt64 relation to its range source. */
fn bound(column: &str, source: SeriesSource) -> BoundTableFunction {
    BoundTableFunction::stream(
        vec![TableFunctionColumn::new(column, DataType::UInt64)],
        Arc::new(source),
    )
}

/** Read a required constant native number exactly as a UInt64. */
pub(super) fn unsigned_count(name: &str, arg: &TableFunctionArgument) -> Result<u64> {
    unsigned_arg(name, 0, arg)
}

fn unsigned_arg(name: &str, index: usize, arg: &TableFunctionArgument) -> Result<u64> {
    let value = constant_number(name, arg)?;
    convert_number(name, index, arg, value, &DataType::UInt64)?
        .as_u64()
        .ok_or_else(|| not_uint64(name, index, arg))
}

/** Parse a series step as Int64 first, falling back to a large positive UInt64. */
fn signed_step(name: &str, arg: &TableFunctionArgument) -> Result<(u64, bool)> {
    let value = constant_number(name, arg)?;
    if let Ok(converted) = convert_number(name, 2, arg, value.clone(), &DataType::Int64)
        && let Some(step) = converted.as_i64()
    {
        if step == 0 {
            return Err(invalid_step(name));
        }
        if step < 0 {
            return Ok((0u64.wrapping_sub(step as u64), true));
        }
        return Ok((step as u64, false));
    }
    let step = convert_number(name, 2, arg, value, &DataType::UInt64)?
        .as_u64()
        .ok_or_else(|| not_uint64(name, 2, arg))?;
    if step == 0 {
        return Err(invalid_step(name));
    }
    Ok((step, false))
}

/** Return a known constant and reject non-numeric or non-constant table arguments. */
fn constant_number(name: &str, arg: &TableFunctionArgument) -> Result<Value> {
    if !arg.data_type.base().is_number() && arg.data_type.base() != &DataType::Bool {
        return Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            format!(
                "Illegal type {} expression, must be numeric type",
                arg.data_type
            ),
        ));
    }
    if !arg.constant {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!("Table function '{name}' requires constant numeric arguments"),
        ));
    }
    arg.value.clone().ok_or_else(|| {
        Error::new(
            ErrorCode::InvalidArgument,
            format!("Table function '{name}' requires constant numeric arguments"),
        )
    })
}

/** Convert exactly, mapping every failed representability check to the argument's native cause. */
fn convert_number(
    name: &str,
    index: usize,
    arg: &TableFunctionArgument,
    value: Value,
    target: &DataType,
) -> Result<Value> {
    Caster::new(&arg.data_type, target, CastMode::Accurate)
        .and_then(|caster| caster.cast(value))
        .map_err(|_| not_uint64(name, index, arg))
}

fn not_uint64(name: &str, index: usize, arg: &TableFunctionArgument) -> Error {
    let _ = name;
    Error::new(
        ErrorCode::IllegalTypeOfArgument,
        format!(
            "The value of argument {} of type {} is not representable as UInt64",
            index + 1,
            arg.data_type
        ),
    )
}

fn invalid_step(name: &str) -> Error {
    Error::new(
        ErrorCode::InvalidArgument,
        format!("Table function '{name}' requires step to be a non-zero number"),
    )
}

/** A bounded or unbounded arithmetic progression; no sequence is materialized. */
#[derive(Debug)]
struct SeriesSource {
    next: u64,
    remaining: Option<u128>,
    step: u64,
    descending: bool,
    parallel: bool,
}

impl TableFunctionSource for SeriesSource {
    fn is_deterministic(&self) -> bool {
        true
    }

    fn supports_parallel(&self) -> bool {
        self.parallel
    }

    fn morsels(&self, min_rows: u64) -> Option<Arc<dyn super::TableFunctionMorsels>> {
        self.parallel.then(|| {
            Arc::new(SeriesMorsels {
                start: self.next,
                remaining: self.remaining,
                step: self.step,
                descending: self.descending,
                chunk: min_rows.max(1),
                unbounded_next: std::sync::atomic::AtomicU64::new(0),
            }) as Arc<dyn super::TableFunctionMorsels>
        })
    }

    fn open(&self) -> Result<Box<dyn TableFunctionCursor>> {
        Ok(Box::new(SeriesCursor {
            next: self.next,
            remaining: self.remaining,
            step: self.step,
            descending: self.descending,
        }))
    }
}

#[derive(Debug)]
struct SeriesMorsels {
    start: u64,
    remaining: Option<u128>,
    step: u64,
    descending: bool,
    chunk: u64,
    unbounded_next: std::sync::atomic::AtomicU64,
}

impl SeriesMorsels {
    fn value_at(&self, index: u128) -> u64 {
        let offset = (index as u64).wrapping_mul(self.step);
        if self.descending {
            self.start.wrapping_sub(offset)
        } else {
            self.start.wrapping_add(offset)
        }
    }
}

impl super::TableFunctionMorsels for SeriesMorsels {
    fn len(&self) -> usize {
        self.remaining.map_or(usize::MAX, |remaining| {
            remaining
                .div_ceil(u128::from(self.chunk))
                .min(usize::MAX as u128) as usize
        })
    }

    fn total_rows(&self) -> Option<u64> {
        self.remaining
            .map(|remaining| remaining.min(u128::from(u64::MAX)) as u64)
    }

    fn open(
        &self,
        morsel: usize,
        _columns: Option<&[usize]>,
        _block_size: Option<usize>,
    ) -> Result<Box<dyn TableFunctionCursor + Send>> {
        let (next, remaining) = match self.remaining {
            Some(total) => {
                let index = (morsel as u128) * u128::from(self.chunk);
                let remaining = total.saturating_sub(index).min(u128::from(self.chunk));
                (self.value_at(index), Some(remaining))
            }
            None => {
                let block = self
                    .unbounded_next
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let index = u128::from(block) * u128::from(self.chunk);
                (self.value_at(index), Some(u128::from(self.chunk)))
            }
        };
        Ok(Box::new(SeriesCursor {
            next,
            remaining,
            step: self.step,
            descending: self.descending,
        }))
    }
}

struct SeriesCursor {
    next: u64,
    remaining: Option<u128>,
    step: u64,
    descending: bool,
}

impl TableFunctionCursor for SeriesCursor {
    fn next_row(&mut self, _: &mut dyn super::TableFunctionContext) -> Result<Option<Row>> {
        if self.remaining == Some(0) {
            return Ok(None);
        }
        let current = self.next;
        if let Some(remaining) = &mut self.remaining {
            *remaining -= 1;
        }
        if self.remaining != Some(0) {
            self.next = if self.descending {
                self.next.wrapping_sub(self.step)
            } else {
                self.next.wrapping_add(self.step)
            };
        }
        Ok(Some(vec![Value::UInt64(current)]))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::FunctionRegistry;
    use coordinator_expr::FnContext;

    #[derive(Default)]
    struct Ctx;
    impl FnContext for Ctx {
        fn now_unix_millis(&self) -> i64 {
            0
        }
        fn random_i64(&mut self) -> i64 {
            0
        }
        fn fill_random(&mut self, buf: &mut [u8]) {
            buf.fill(0);
        }
    }
    impl crate::TableFunctionContext for Ctx {}

    fn arg(value: Value, ty: &str) -> TableFunctionArgument {
        TableFunctionArgument {
            data_type: DataType::from_name(ty).unwrap(),
            constant: true,
            value: Some(value),
            kind: crate::TableFunctionArgumentKind::Expression,
        }
    }

    fn rows(name: &str, args: &[TableFunctionArgument], limit: usize) -> Vec<u64> {
        let registry = FunctionRegistry::builtins();
        let function = registry.resolve_table(name, args.len()).unwrap();
        let bound = function
            .bind(name, args, &crate::DefaultTableFunctionBindContext)
            .unwrap();
        let mut cursor = bound.native_source().unwrap().open().unwrap();
        let mut out = Vec::new();
        while out.len() < limit {
            match cursor.next_row(&mut Ctx).unwrap() {
                Some(row) => out.push(row[0].as_u64().unwrap()),
                None => break,
            }
        }
        out
    }

    #[test]
    fn numbers_supports_every_bounded_and_unbounded_form() {
        assert_eq!(rows("numbers", &[], 4), [0, 1, 2, 3]);
        assert_eq!(
            rows("numbers", &[arg(Value::UInt64(3), "UInt8")], 5),
            [0, 1, 2]
        );
        assert_eq!(
            rows(
                "numbers",
                &[
                    arg(Value::UInt64(10), "UInt8"),
                    arg(Value::UInt64(3), "UInt8")
                ],
                5
            ),
            [10, 11, 12]
        );
        assert_eq!(
            rows(
                "numbers",
                &[
                    arg(Value::UInt64(10), "UInt8"),
                    arg(Value::UInt64(10), "UInt8"),
                    arg(Value::UInt64(3), "UInt8"),
                ],
                8,
            ),
            [10, 13, 16, 19]
        );
    }

    #[test]
    fn generate_series_streams_both_directions_and_empty_ranges() {
        let args = [
            arg(Value::UInt64(9), "UInt8"),
            arg(Value::UInt64(0), "UInt8"),
            arg(Value::Int64(-2), "Int8"),
        ];
        assert_eq!(rows("generateSeries", &args, 10), [9, 7, 5, 3, 1]);
        assert!(rows("generate_series", &args[..2], 10).is_empty());
        let error = FunctionRegistry::builtins()
            .resolve_table("generate_series", 3)
            .unwrap()
            .bind(
                "generate_series",
                &args,
                &crate::DefaultTableFunctionBindContext,
            )
            .err();
        assert!(error.is_none());
        let zero = [
            arg(Value::UInt64(1), "UInt8"),
            arg(Value::UInt64(2), "UInt8"),
            arg(Value::UInt64(0), "UInt8"),
        ];
        let error = FunctionRegistry::builtins()
            .resolve_table("generate_series", 3)
            .unwrap()
            .bind(
                "generate_series",
                &zero,
                &crate::DefaultTableFunctionBindContext,
            )
            .unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::InvalidArgument);
    }
}
