/*!
 * Table-valued expansion functions: `unnest`, `json_each`, and `json_array_elements`.
 *
 * - `unnest(arr1[, arr2, ...])` expands one or more constant `Array` arguments into rows.
 *   A single argument outputs one column named `unnest`; multiple arguments output
 *   `unnest_1`, `unnest_2`, ..., `unnest_N`, padding shorter arrays with `NULL` (or the
 *   element type's default when the element type cannot hold `NULL`).
 * - `json_each(doc)` expands a JSON object into `(key String, value String)` rows.
 * - `json_array_elements(doc)` expands a JSON array into `(value String)` rows.
 *
 * Both JSON table functions defer parsing from `bind()` to `TableFunctionSource::open()` so
 * `LATERAL` schema probing (which passes a default empty-string sample value) binds cleanly
 * while runtime execution validates each row's actual JSON payload.
 */

use std::sync::Arc;

use coordinator_types::{
    DataType, Error, ErrorCode, JsonNode, Result, Row, TextStyle, Value, json_node_text,
    parse_json, write_text,
};

use super::{
    BoundTableFunction, TableFunction, TableFunctionArgument, TableFunctionBindContext,
    TableFunctionColumn, TableFunctionContext, TableFunctionCursor, TableFunctionSource,
};
use crate::registry::{Arity, FunctionRegistry};

/** Register `unnest`, `json_each`, and `json_array_elements`. */
pub(super) fn register(reg: &mut FunctionRegistry) {
    super::add(reg, "unnest", Arity::AtLeast(1), Unnest);
    super::add(reg, "json_each", Arity::Exact(1), JsonEach);
    super::add(
        reg,
        "json_array_elements",
        Arity::Exact(1),
        JsonArrayElements,
    );
}

/** `unnest(arr1[, arr2, ...])`: zip one or more arrays into table rows. */
#[derive(Debug)]
struct Unnest;

impl TableFunction for Unnest {
    fn bind(
        &self,
        name: &str,
        args: &[TableFunctionArgument],
        _: &dyn TableFunctionBindContext,
    ) -> Result<BoundTableFunction> {
        let mut elem_types = Vec::with_capacity(args.len());
        let mut arrays: Vec<Arc<[Value]>> = Vec::with_capacity(args.len());

        for arg in args {
            let (data_type, constant, value) = arg.expression().ok_or_else(|| {
                Error::new(
                    ErrorCode::IllegalTypeOfArgument,
                    format!(
                        "Table function '{name}' expects Array arguments, got {}",
                        arg.data_type
                    ),
                )
            })?;
            let elem_ty = match data_type.base() {
                DataType::Array(elem) => (**elem).clone(),
                DataType::Nothing => DataType::Nothing.make_nullable(),
                _ => {
                    return Err(Error::new(
                        ErrorCode::IllegalTypeOfArgument,
                        format!(
                            "Table function '{name}' expects Array arguments, got {}",
                            arg.data_type
                        ),
                    ));
                }
            };
            if !constant {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    format!("Table function '{name}' requires constant Array arguments"),
                ));
            }
            let value = value.ok_or_else(|| {
                Error::new(
                    ErrorCode::InvalidArgument,
                    format!("Table function '{name}' requires constant Array arguments"),
                )
            })?;
            let items: Arc<[Value]> = match value {
                Value::Null => Arc::from([]),
                Value::Array(items) => Arc::from(items.as_ref()),
                _ => {
                    return Err(Error::new(
                        ErrorCode::IllegalTypeOfArgument,
                        format!(
                            "Table function '{name}' expects Array arguments, got {}",
                            arg.data_type
                        ),
                    ));
                }
            };
            elem_types.push(elem_ty);
            arrays.push(items);
        }

        let row_count = arrays.iter().map(|items| items.len()).max().unwrap_or(0);
        let (columns, pad_values) = if elem_types.len() == 1 {
            let col_ty = elem_types.pop().expect("checked single element");
            let pad = pad_value(&col_ty);
            (vec![TableFunctionColumn::new("unnest", col_ty)], vec![pad])
        } else {
            let mut columns = Vec::with_capacity(elem_types.len());
            let mut pad_values = Vec::with_capacity(elem_types.len());
            for (index, elem_ty) in elem_types.into_iter().enumerate() {
                let col_ty = elem_ty.make_nullable();
                let pad = pad_value(&col_ty);
                columns.push(TableFunctionColumn::new(
                    format!("unnest_{}", index + 1),
                    col_ty,
                ));
                pad_values.push(pad);
            }
            (columns, pad_values)
        };

        Ok(BoundTableFunction::stream(
            columns,
            Arc::new(UnnestSource {
                arrays,
                pad_values,
                row_count,
            }),
        ))
    }
}

/** Value used to pad shorter arrays in multi-argument `unnest`. */
fn pad_value(col_ty: &DataType) -> Value {
    if col_ty.holds_null() {
        Value::Null
    } else {
        col_ty.default_value()
    }
}

/** Streaming source for one bound `unnest(...)` call. */
#[derive(Debug)]
struct UnnestSource {
    arrays: Vec<Arc<[Value]>>,
    pad_values: Vec<Value>,
    row_count: usize,
}

impl TableFunctionSource for UnnestSource {
    fn is_deterministic(&self) -> bool {
        true
    }

    fn open(&self) -> Result<Box<dyn TableFunctionCursor>> {
        Ok(Box::new(UnnestCursor {
            arrays: self.arrays.clone(),
            pad_values: self.pad_values.clone(),
            row_count: self.row_count,
            index: 0,
        }))
    }
}

/** Pull cursor yielding zipped rows of `UnnestSource`. */
struct UnnestCursor {
    arrays: Vec<Arc<[Value]>>,
    pad_values: Vec<Value>,
    row_count: usize,
    index: usize,
}

impl TableFunctionCursor for UnnestCursor {
    fn next_row(&mut self, ctx: &mut dyn TableFunctionContext) -> Result<Option<Row>> {
        if self.index >= self.row_count {
            return Ok(None);
        }
        if self.index & 4095 == 0 {
            ctx.check_deadline()?;
        }
        let i = self.index;
        self.index += 1;
        let mut row = Vec::with_capacity(self.arrays.len());
        for (items, pad) in self.arrays.iter().zip(&self.pad_values) {
            row.push(items.get(i).cloned().unwrap_or_else(|| pad.clone()));
        }
        Ok(Some(row))
    }
}

/** Which JSON container shape a JSON expansion table function expects. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum JsonExpandMode {
    /** `json_each(doc)`: expects a JSON object and emits `(key, value)`. */
    Each,
    /** `json_array_elements(doc)`: expects a JSON array and emits `(value)`. */
    ArrayElements,
}

/** Validate the single JSON document argument without parsing its text during planning. */
fn bind_json_expand(
    name: &str,
    args: &[TableFunctionArgument],
    mode: JsonExpandMode,
) -> Result<BoundTableFunction> {
    let arg = &args[0];
    let (data_type, constant, value) = arg.expression().ok_or_else(|| {
        Error::new(
            ErrorCode::IllegalTypeOfArgument,
            format!(
                "Table function '{name}' expects a String or JSON argument, got {}",
                arg.data_type
            ),
        )
    })?;
    if !matches!(
        data_type.base(),
        DataType::String | DataType::FixedString(_) | DataType::Json(_) | DataType::Nothing
    ) {
        return Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            format!(
                "Table function '{name}' expects a String or JSON argument, got {}",
                arg.data_type
            ),
        ));
    }
    if !constant {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!("Table function '{name}' requires a constant argument"),
        ));
    }
    let value = value.cloned().ok_or_else(|| {
        Error::new(
            ErrorCode::InvalidArgument,
            format!("Table function '{name}' requires a constant argument"),
        )
    })?;

    let columns = match mode {
        JsonExpandMode::Each => vec![
            TableFunctionColumn::new("key", DataType::String),
            TableFunctionColumn::new("value", DataType::String),
        ],
        JsonExpandMode::ArrayElements => vec![TableFunctionColumn::new("value", DataType::String)],
    };

    Ok(BoundTableFunction::stream(
        columns,
        Arc::new(JsonExpandSource {
            data_type: data_type.clone(),
            value,
            mode,
        }),
    ))
}

/** `json_each(doc)`: expand a JSON object into `(key, value)` rows. */
#[derive(Debug)]
struct JsonEach;

impl TableFunction for JsonEach {
    fn bind(
        &self,
        name: &str,
        args: &[TableFunctionArgument],
        _: &dyn TableFunctionBindContext,
    ) -> Result<BoundTableFunction> {
        bind_json_expand(name, args, JsonExpandMode::Each)
    }
}

/** `json_array_elements(doc)`: expand a JSON array into `(value)` rows. */
#[derive(Debug)]
struct JsonArrayElements;

impl TableFunction for JsonArrayElements {
    fn bind(
        &self,
        name: &str,
        args: &[TableFunctionArgument],
        _: &dyn TableFunctionBindContext,
    ) -> Result<BoundTableFunction> {
        bind_json_expand(name, args, JsonExpandMode::ArrayElements)
    }
}

/** Deferred JSON expansion source; parses inside `open()` for `LATERAL` compatibility. */
#[derive(Debug)]
struct JsonExpandSource {
    data_type: DataType,
    value: Value,
    mode: JsonExpandMode,
}

impl TableFunctionSource for JsonExpandSource {
    fn is_deterministic(&self) -> bool {
        true
    }

    fn open(&self) -> Result<Box<dyn TableFunctionCursor>> {
        if self.value.is_null() {
            return Ok(Box::new(EmptyCursor));
        }
        let parsed = match self.data_type.base() {
            DataType::Json(_) => {
                let mut buf = Vec::new();
                write_text(&self.data_type, &self.value, TextStyle::Json, &mut buf);
                parse_json(&buf)
            }
            DataType::FixedString(_) => {
                let bytes = self.value.as_bytes().unwrap_or_default();
                let end = bytes.iter().rposition(|&b| b != 0).map_or(0, |i| i + 1);
                parse_json(&bytes[..end])
            }
            DataType::String => {
                let bytes = self.value.as_bytes().unwrap_or_default();
                parse_json(bytes)
            }
            DataType::Nothing => return Ok(Box::new(EmptyCursor)),
            _ => {
                return Err(Error::internal(format!(
                    "unexpected argument type {} in JSON table function",
                    self.data_type
                )));
            }
        };
        match self.mode {
            JsonExpandMode::Each => match parsed {
                Ok(JsonNode::Object(entries)) => Ok(Box::new(JsonEachCursor {
                    entries: entries.into_iter(),
                })),
                _ => Err(Error::new(
                    ErrorCode::IncorrectData,
                    "json_each requires a valid JSON object",
                )),
            },
            JsonExpandMode::ArrayElements => match parsed {
                Ok(JsonNode::Array(items)) => Ok(Box::new(JsonArrayElementsCursor {
                    items: items.into_iter(),
                })),
                _ => Err(Error::new(
                    ErrorCode::IncorrectData,
                    "json_array_elements requires a valid JSON array",
                )),
            },
        }
    }
}

/** Cursor yielding zero rows (used for `NULL` JSON inputs). */
struct EmptyCursor;

impl TableFunctionCursor for EmptyCursor {
    fn next_row(&mut self, _: &mut dyn TableFunctionContext) -> Result<Option<Row>> {
        Ok(None)
    }
}

/** Cursor streaming `(key, value)` pairs from a parsed JSON object. */
struct JsonEachCursor {
    entries: std::vec::IntoIter<(String, JsonNode)>,
}

impl TableFunctionCursor for JsonEachCursor {
    fn next_row(&mut self, _: &mut dyn TableFunctionContext) -> Result<Option<Row>> {
        Ok(self
            .entries
            .next()
            .map(|(key, value)| vec![Value::string(key), Value::string(json_node_text(&value))]))
    }
}

/** Cursor streaming `(value)` rows from a parsed JSON array. */
struct JsonArrayElementsCursor {
    items: std::vec::IntoIter<JsonNode>,
}

impl TableFunctionCursor for JsonArrayElementsCursor {
    fn next_row(&mut self, _: &mut dyn TableFunctionContext) -> Result<Option<Row>> {
        Ok(self
            .items
            .next()
            .map(|item| vec![Value::string(json_node_text(&item))]))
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
    impl TableFunctionContext for Ctx {}

    fn arg(value: Value, ty: &str) -> TableFunctionArgument {
        TableFunctionArgument {
            data_type: DataType::from_name(ty).unwrap(),
            constant: true,
            value: Some(value),
            kind: crate::TableFunctionArgumentKind::Expression,
        }
    }

    fn run(
        name: &str,
        args: &[TableFunctionArgument],
    ) -> Result<(Vec<TableFunctionColumn>, Vec<Row>)> {
        let registry = FunctionRegistry::builtins();
        let function = registry.resolve_table(name, args.len())?;
        let bound = function.bind(name, args, &crate::DefaultTableFunctionBindContext)?;
        let mut cursor = bound.native_source()?.open()?;
        let mut rows = Vec::new();
        while let Some(row) = cursor.next_row(&mut Ctx)? {
            rows.push(row);
        }
        Ok((bound.columns, rows))
    }

    #[test]
    fn unnest_single_and_multi_array() {
        let a1 = arg(
            Value::Array(Box::new([Value::Int64(10), Value::Int64(20)])),
            "Array(Int64)",
        );
        let (cols, rows) = run("unnest", std::slice::from_ref(&a1)).unwrap();
        assert_eq!(
            cols,
            vec![TableFunctionColumn::new("unnest", DataType::Int64)]
        );
        assert_eq!(rows, vec![vec![Value::Int64(10)], vec![Value::Int64(20)]]);

        let a2 = arg(
            Value::Array(Box::new([Value::string("x")])),
            "Array(String)",
        );
        let (cols, rows) = run("unnest", &[a1, a2]).unwrap();
        assert_eq!(
            cols,
            vec![
                TableFunctionColumn::new("unnest_1", DataType::Int64.make_nullable()),
                TableFunctionColumn::new("unnest_2", DataType::String.make_nullable()),
            ]
        );
        assert_eq!(
            rows,
            vec![
                vec![Value::Int64(10), Value::string("x")],
                vec![Value::Int64(20), Value::Null],
            ]
        );

        let null_arg = arg(Value::Null, "Nullable(Nothing)");
        let (_, rows) = run("unnest", &[null_arg]).unwrap();
        assert!(rows.is_empty());

        let bad = arg(Value::Int64(1), "Int64");
        let err = run("unnest", &[bad]).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::IllegalTypeOfArgument);
    }

    #[test]
    fn json_each_and_json_array_elements_expand_and_defer_parse_to_open() {
        let doc = arg(Value::string(r#"{"a":1,"b":"hi","c":null}"#), "String");
        let (cols, rows) = run("json_each", &[doc]).unwrap();
        assert_eq!(
            cols,
            vec![
                TableFunctionColumn::new("key", DataType::String),
                TableFunctionColumn::new("value", DataType::String),
            ]
        );
        assert_eq!(
            rows,
            vec![
                vec![Value::string("a"), Value::string("1")],
                vec![Value::string("b"), Value::string("\"hi\"")],
                vec![Value::string("c"), Value::string("null")],
            ]
        );

        let arr = arg(Value::string(r#"[1,"two",true,null]"#), "String");
        let (cols, rows) = run("json_array_elements", &[arr]).unwrap();
        assert_eq!(
            cols,
            vec![TableFunctionColumn::new("value", DataType::String)]
        );
        assert_eq!(
            rows,
            vec![
                vec![Value::string("1")],
                vec![Value::string("\"two\"")],
                vec![Value::string("true")],
                vec![Value::string("null")],
            ]
        );

        // NULL returns 0 rows.
        assert!(
            run("json_each", &[arg(Value::Null, "Nullable(String)")])
                .unwrap()
                .1
                .is_empty()
        );
        assert!(
            run(
                "json_array_elements",
                &[arg(Value::Null, "Nullable(Nothing)")]
            )
            .unwrap()
            .1
            .is_empty()
        );

        // LATERAL compatibility: empty string binds cleanly and fails only on open().
        let registry = FunctionRegistry::builtins();
        let empty = arg(Value::string(""), "String");
        for name in ["json_each", "json_array_elements"] {
            let func = registry.resolve_table(name, 1).unwrap();
            let bound = func
                .bind(
                    name,
                    std::slice::from_ref(&empty),
                    &crate::DefaultTableFunctionBindContext,
                )
                .expect("empty sample must succeed in bind() for LATERAL probing");
            let err = bound.native_source().unwrap().open().err().unwrap();
            assert_eq!(err.error_code(), ErrorCode::IncorrectData, "{name}");
        }

        // Wrong JSON root container type fails in open() with IncorrectData.
        assert_eq!(
            run("json_each", &[arg(Value::string("[1,2]"), "String")])
                .unwrap_err()
                .error_code(),
            ErrorCode::IncorrectData
        );
        assert_eq!(
            run("json_array_elements", &[arg(Value::string("{}"), "String")])
                .unwrap_err()
                .error_code(),
            ErrorCode::IncorrectData
        );
    }
}
