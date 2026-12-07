/*! Catalog-backed table source descriptions. */

use coordinator_types::{Error, ErrorCode, Result, Value};

use super::{
    BoundTableFunction, TableFunction, TableFunctionArgument, TableFunctionBindContext,
    TableFunctionSourceSpec,
};
use crate::registry::{Arity, FunctionRegistry};

pub(super) fn register(reg: &mut FunctionRegistry) {
    super::add(reg, "merge", Arity::Range(1, 2), Merge);
    super::add(reg, "dictionary", Arity::Exact(1), Dictionary);
    super::add(reg, "input", Arity::Exact(1), Input);
}

#[derive(Debug)]
struct Merge;

impl TableFunction for Merge {
    fn bind(
        &self,
        _: &str,
        args: &[TableFunctionArgument],
        _: &dyn TableFunctionBindContext,
    ) -> Result<BoundTableFunction> {
        let (database, pattern) = match args {
            [pattern] => (None, constant_string(pattern)?),
            [database, pattern] => (Some(constant_string(database)?), constant_string(pattern)?),
            _ => unreachable!("registry checked merge arity"),
        };
        Ok(BoundTableFunction {
            columns: Vec::new(),
            source: TableFunctionSourceSpec::Merge { database, pattern },
        })
    }
}

#[derive(Debug)]
struct Dictionary;

impl TableFunction for Dictionary {
    fn bind(
        &self,
        _: &str,
        args: &[TableFunctionArgument],
        _: &dyn TableFunctionBindContext,
    ) -> Result<BoundTableFunction> {
        Ok(BoundTableFunction {
            columns: Vec::new(),
            source: TableFunctionSourceSpec::Dictionary {
                name: coordinator_sql::parse_qualified_name_text(&constant_string(&args[0])?)
                    .map_err(|error| {
                        Error::new(ErrorCode::InvalidArgument, error.message().to_string())
                    })?,
            },
        })
    }
}

#[derive(Debug)]
struct Input;

impl TableFunction for Input {
    fn bind(
        &self,
        _: &str,
        args: &[TableFunctionArgument],
        host: &dyn TableFunctionBindContext,
    ) -> Result<BoundTableFunction> {
        if !host.insert_source() {
            return Err(Error::new(
                ErrorCode::FunctionMisuse,
                "Table function input can be used only in INSERT SELECT",
            ));
        }
        Ok(BoundTableFunction {
            columns: super::structure::parse(&constant_string(&args[0])?)?,
            source: TableFunctionSourceSpec::Input,
        })
    }
}

fn constant_string(arg: &TableFunctionArgument) -> Result<String> {
    let (_, constant, value) = arg.expression().ok_or_else(|| {
        Error::new(
            ErrorCode::IllegalTypeOfArgument,
            "Expected a constant String",
        )
    })?;
    if !constant {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "Expected a constant String",
        ));
    }
    value
        .and_then(Value::as_bytes)
        .ok_or_else(|| Error::new(ErrorCode::IllegalTypeOfArgument, "Expected a String"))
        .and_then(|bytes| {
            std::str::from_utf8(bytes)
                .map(str::to_owned)
                .map_err(|_| Error::new(ErrorCode::IncorrectData, "Expected UTF-8 text"))
        })
}
