/*! Constant relations, zero generators, query views, and repeated local sources. */

use std::sync::Arc;

use coordinator_sql::QualifiedName;
use coordinator_types::{
    CastMode, Caster, DataType, Error, ErrorCode, Result, Row, SupertypeMode, Value,
    least_supertype,
};

use super::{
    BoundTableFunction, TableFunction, TableFunctionArgument, TableFunctionArgumentKind,
    TableFunctionColumn, TableFunctionCursor, TableFunctionSource, TableFunctionSourceSpec,
};
use crate::registry::{Arity, FunctionRegistry};

pub(super) fn register(reg: &mut FunctionRegistry) {
    for name in ["values", "SQLStandardValues"] {
        super::add(reg, name, Arity::AtLeast(1), Values);
    }
    super::add(reg, "null", Arity::Exact(1), Null);
    super::add(reg, "view", Arity::Exact(1), View);
    super::add(reg, "viewExplain", Arity::AtLeast(1), ViewExplain);
    super::add(reg, "viewIfPermitted", Arity::Exact(1), ViewIfPermitted);
    super::add(reg, "loop", Arity::Range(1, 2), Loop);
    for name in ["zeros", "zeros_mt"] {
        super::add(reg, name, Arity::Exact(1), Zeros);
    }
}

#[derive(Debug)]
struct Values;

impl TableFunction for Values {
    fn bind(
        &self,
        name: &str,
        args: &[TableFunctionArgument],
        _: &dyn super::TableFunctionBindContext,
    ) -> Result<BoundTableFunction> {
        let structure = args.first().filter(|arg| {
            arg.data_type.base() == &DataType::String
                && matches!(arg.kind, TableFunctionArgumentKind::Expression)
        });
        let explicit = structure
            .and_then(|arg| constant_string(arg).ok())
            .and_then(|text| super::structure::parse(&text).ok());
        let row_args = if explicit.is_some() { &args[1..] } else { args };
        let single_tuple_column = explicit.as_ref().is_some_and(|columns| {
            columns.len() == 1 && matches!(columns[0].data_type.base(), DataType::Tuple(_))
        });
        let tuple_rows = row_args
            .first()
            .is_some_and(|arg| match arg.data_type.base() {
                DataType::Tuple(def) if single_tuple_column => {
                    def.elements.len() == 1 && matches!(def.elements[0].base(), DataType::Tuple(_))
                }
                DataType::Tuple(_) => true,
                _ => false,
            });
        let mut rows = Vec::with_capacity(row_args.len());
        for arg in row_args {
            let (_, constant, value) = arg.expression().ok_or_else(|| {
                Error::new(
                    ErrorCode::IllegalTypeOfArgument,
                    format!("Table function '{name}' requires constant values"),
                )
            })?;
            if !constant {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    format!("Table function '{name}' requires constant values"),
                ));
            }
            let value = value.cloned().ok_or_else(|| {
                Error::new(
                    ErrorCode::InvalidArgument,
                    format!("Table function '{name}' requires constant values"),
                )
            })?;
            match (tuple_rows, value) {
                (true, Value::Tuple(values)) => {
                    let DataType::Tuple(def) = arg.data_type.base() else {
                        return Err(type_mismatch());
                    };
                    if values.len() != def.elements.len() {
                        return Err(type_mismatch());
                    }
                    rows.push(
                        values
                            .into_vec()
                            .into_iter()
                            .zip(&def.elements)
                            .map(|(value, ty)| (value, ty.clone()))
                            .collect(),
                    );
                }
                (false, value) => rows.push(vec![(value, arg.data_type.clone())]),
                (true, _) => return Err(type_mismatch()),
            }
        }
        let width = explicit
            .as_ref()
            .map_or_else(|| rows.first().map_or(0, Vec::len), Vec::len);
        if rows.iter().any(|row| row.len() != width) {
            return Err(Error::new(
                ErrorCode::ColumnCountMismatch,
                "VALUES rows have different numbers of columns",
            ));
        }
        let mut columns = if let Some(columns) = explicit {
            columns
        } else {
            let mut types = Vec::with_capacity(width);
            for index in 0..width {
                types.push(least_supertype(
                    &rows
                        .iter()
                        .map(|row| row[index].1.clone())
                        .collect::<Vec<_>>(),
                    SupertypeMode::Strict,
                )?);
            }
            types
                .into_iter()
                .enumerate()
                .map(|(index, data_type)| {
                    TableFunctionColumn::new(format!("c{}", index + 1), data_type)
                })
                .collect()
        };
        if columns.len() != width {
            return Err(Error::new(
                ErrorCode::ColumnCountMismatch,
                "VALUES structure and row widths differ",
            ));
        }
        let mut typed_rows = Vec::with_capacity(rows.len());
        for row in rows {
            let mut typed = Vec::with_capacity(width);
            for (index, (value, source)) in row.into_iter().enumerate() {
                let target = &columns[index].data_type;
                let caster = Caster::new(&source, target, CastMode::Accurate)?;
                typed.push(caster.cast(value)?);
            }
            typed_rows.push(typed);
        }
        Ok(BoundTableFunction::stream(
            std::mem::take(&mut columns),
            Arc::new(RowsSource::new(typed_rows)),
        ))
    }
}

fn type_mismatch() -> Error {
    Error::new(ErrorCode::TypeMismatch, "Type mismatch in VALUES section")
}

#[derive(Debug)]
struct RowsSource {
    rows: Arc<[Row]>,
}

impl RowsSource {
    fn new(rows: Vec<Row>) -> Self {
        Self { rows: rows.into() }
    }
}

impl TableFunctionSource for RowsSource {
    fn is_deterministic(&self) -> bool {
        true
    }

    fn open(&self) -> Result<Box<dyn TableFunctionCursor>> {
        Ok(Box::new(RowsCursor {
            rows: Arc::clone(&self.rows),
            index: 0,
        }))
    }
}

struct RowsCursor {
    rows: Arc<[Row]>,
    index: usize,
}

impl TableFunctionCursor for RowsCursor {
    fn next_row(&mut self, _: &mut dyn super::TableFunctionContext) -> Result<Option<Row>> {
        let row = self.rows.get(self.index).cloned();
        self.index += usize::from(row.is_some());
        Ok(row)
    }
}

#[derive(Debug)]
struct Null;

impl TableFunction for Null {
    fn bind(
        &self,
        _: &str,
        args: &[TableFunctionArgument],
        _: &dyn super::TableFunctionBindContext,
    ) -> Result<BoundTableFunction> {
        let columns = super::structure::parse(&constant_string(&args[0])?)?;
        Ok(BoundTableFunction::stream(
            columns,
            Arc::new(RowsSource::new(Vec::new())),
        ))
    }
}

#[derive(Debug)]
struct View;

impl TableFunction for View {
    fn bind(
        &self,
        _: &str,
        args: &[TableFunctionArgument],
        _: &dyn super::TableFunctionBindContext,
    ) -> Result<BoundTableFunction> {
        query_bound(&args[0], false)
    }
}

#[derive(Debug)]
struct ViewExplain;

impl TableFunction for ViewExplain {
    fn bind(
        &self,
        name: &str,
        args: &[TableFunctionArgument],
        _: &dyn super::TableFunctionBindContext,
    ) -> Result<BoundTableFunction> {
        let (options, select) = match args {
            [arg] => match &arg.kind {
                TableFunctionArgumentKind::ExplainQuery { options, select } => {
                    (*options, select.clone())
                }
                _ => {
                    return Err(Error::new(
                        ErrorCode::IllegalTypeOfArgument,
                        "viewExplain is available through FROM (EXPLAIN SELECT ...)",
                    ));
                }
            },
            [kind, query] => direct_explain(kind, "", query)?,
            [kind, settings, query] => {
                let settings = constant_string(settings)?;
                direct_explain(kind, &settings, query)?
            }
            _ => return Err(crate::registry::wrong_arg_count(name)),
        };
        Ok(BoundTableFunction {
            columns: Vec::new(),
            source: TableFunctionSourceSpec::Query {
                select,
                explain: Some(options),
                fallback: None,
            },
        })
    }
}

fn direct_explain(
    kind: &TableFunctionArgument,
    settings: &str,
    query: &TableFunctionArgument,
) -> Result<(coordinator_sql::ExplainOptions, coordinator_sql::Select)> {
    let kind = constant_string(kind)?;
    let options =
        if kind.eq_ignore_ascii_case("EXPLAIN") || kind.eq_ignore_ascii_case("EXPLAIN PLAN") {
            coordinator_sql::ExplainOptions::default()
        } else if kind.eq_ignore_ascii_case("EXPLAIN ANALYZE") {
            coordinator_sql::ExplainOptions {
                analyze: true,
                format: None,
                io: true,
            }
        } else {
            return Err(Error::new(
                ErrorCode::UnsupportedFeature,
                format!("EXPLAIN kind {kind} is not implemented"),
            ));
        };
    if !settings.is_empty() {
        return Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "Serialized settings in viewExplain are not implemented",
        ));
    }
    let TableFunctionArgumentKind::Query(select) = &query.kind else {
        return Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            "viewExplain requires a subquery argument",
        ));
    };
    Ok((options, select.clone()))
}

fn query_bound(arg: &TableFunctionArgument, explain: bool) -> Result<BoundTableFunction> {
    let TableFunctionArgumentKind::Query(select) = &arg.kind else {
        return Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            "Expected a SELECT query",
        ));
    };
    Ok(BoundTableFunction {
        columns: Vec::new(),
        source: TableFunctionSourceSpec::Query {
            select: select.clone(),
            explain: explain.then(coordinator_sql::ExplainOptions::default),
            fallback: None,
        },
    })
}

#[derive(Debug)]
struct ViewIfPermitted;

impl TableFunction for ViewIfPermitted {
    fn bind(
        &self,
        _: &str,
        args: &[TableFunctionArgument],
        _: &dyn super::TableFunctionBindContext,
    ) -> Result<BoundTableFunction> {
        let TableFunctionArgumentKind::PermittedQuery { select, fallback } = &args[0].kind else {
            return Err(Error::new(
                ErrorCode::IllegalTypeOfArgument,
                "Expected SELECT ... ELSE table_function(...)",
            ));
        };
        Ok(BoundTableFunction {
            columns: Vec::new(),
            source: TableFunctionSourceSpec::Query {
                select: select.clone(),
                explain: None,
                fallback: Some(fallback.clone()),
            },
        })
    }
}

#[derive(Debug)]
struct Loop;

impl TableFunction for Loop {
    fn bind(
        &self,
        name: &str,
        args: &[TableFunctionArgument],
        _: &dyn super::TableFunctionBindContext,
    ) -> Result<BoundTableFunction> {
        let repeat = true;
        let source = match args {
            [arg] => match &arg.kind {
                TableFunctionArgumentKind::Identifier(name) => TableFunctionSourceSpec::Table {
                    name: name.clone(),
                    repeat,
                },
                TableFunctionArgumentKind::Source { name, args } => {
                    TableFunctionSourceSpec::Nested {
                        name: name.clone(),
                        args: args.clone(),
                        repeat,
                    }
                }
                _ => return Err(invalid_loop(name)),
            },
            [database, table] => match (&database.kind, &table.kind) {
                (
                    TableFunctionArgumentKind::Identifier(database),
                    TableFunctionArgumentKind::Identifier(table),
                ) if database.schema.is_none() && table.schema.is_none() => {
                    TableFunctionSourceSpec::Table {
                        name: QualifiedName {
                            schema: Some(database.name.clone()),
                            name: table.name.clone(),
                        },
                        repeat,
                    }
                }
                _ => return Err(invalid_loop(name)),
            },
            _ => return Err(invalid_loop(name)),
        };
        Ok(BoundTableFunction {
            columns: Vec::new(),
            source,
        })
    }
}

fn invalid_loop(name: &str) -> Error {
    Error::new(
        ErrorCode::InvalidArgument,
        format!("Table function '{name}' expects a table or another table function"),
    )
}

#[derive(Debug)]
struct Zeros;

impl TableFunction for Zeros {
    fn bind(
        &self,
        name: &str,
        args: &[TableFunctionArgument],
        _: &dyn super::TableFunctionBindContext,
    ) -> Result<BoundTableFunction> {
        let count = super::series::unsigned_count(name, &args[0])?;
        Ok(BoundTableFunction::stream(
            vec![TableFunctionColumn::new("zero", DataType::UInt8)],
            Arc::new(ZerosSource {
                remaining: count,
                parallel: name == "zeros_mt",
            }),
        ))
    }
}

#[derive(Debug)]
struct ZerosSource {
    remaining: u64,
    parallel: bool,
}

impl TableFunctionSource for ZerosSource {
    fn is_deterministic(&self) -> bool {
        true
    }

    fn supports_parallel(&self) -> bool {
        self.parallel
    }

    fn morsels(&self, min_rows: u64) -> Option<Arc<dyn super::TableFunctionMorsels>> {
        self.parallel.then(|| {
            Arc::new(ZeroMorsels {
                remaining: self.remaining,
                chunk: min_rows.max(1),
            }) as Arc<dyn super::TableFunctionMorsels>
        })
    }

    fn open(&self) -> Result<Box<dyn TableFunctionCursor>> {
        Ok(Box::new(ZerosCursor {
            remaining: self.remaining,
        }))
    }
}

#[derive(Debug)]
struct ZeroMorsels {
    remaining: u64,
    chunk: u64,
}

impl super::TableFunctionMorsels for ZeroMorsels {
    fn len(&self) -> usize {
        self.remaining.div_ceil(self.chunk) as usize
    }

    fn total_rows(&self) -> Option<u64> {
        Some(self.remaining)
    }

    fn open(
        &self,
        morsel: usize,
        _columns: Option<&[usize]>,
        _block_size: Option<usize>,
    ) -> Result<Box<dyn TableFunctionCursor + Send>> {
        let start = (morsel as u64).saturating_mul(self.chunk);
        Ok(Box::new(ZerosCursor {
            remaining: self.remaining.saturating_sub(start).min(self.chunk),
        }))
    }
}

struct ZerosCursor {
    remaining: u64,
}

impl TableFunctionCursor for ZerosCursor {
    fn next_row(&mut self, _: &mut dyn super::TableFunctionContext) -> Result<Option<Row>> {
        if self.remaining == 0 {
            return Ok(None);
        }
        self.remaining -= 1;
        Ok(Some(vec![Value::UInt64(0)]))
    }
}

fn constant_string(arg: &TableFunctionArgument) -> Result<String> {
    let (_, constant, value) = arg.expression().ok_or_else(|| {
        Error::new(
            ErrorCode::IllegalTypeOfArgument,
            "Expected a constant String structure",
        )
    })?;
    if !constant {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "Expected a constant String structure",
        ));
    }
    let bytes = value
        .and_then(Value::as_bytes)
        .ok_or_else(|| Error::new(ErrorCode::IllegalTypeOfArgument, "Expected a String"))?;
    std::str::from_utf8(bytes)
        .map(str::to_owned)
        .map_err(|_| Error::new(ErrorCode::IncorrectData, "Structure is not valid UTF-8"))
}
