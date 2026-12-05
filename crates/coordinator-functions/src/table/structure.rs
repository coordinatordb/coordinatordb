/*! Shared parsing of the `name Type, ...` structure accepted by local table sources. */

use std::collections::HashSet;

use coordinator_sql::{CreateTableBody, Statement};
use coordinator_types::{DataType, Error, ErrorCode, Result, flatten_nested_column};

use super::TableFunctionColumn;

/** Parse and validate one table-function structure without creating a catalog object. */
pub(super) fn parse(text: &str) -> Result<Vec<TableFunctionColumn>> {
    let ast = coordinator_sql::parse(&format!("CREATE TABLE t ({text})"))?;
    let [Statement::CreateTable(create)] = ast.statements.as_slice() else {
        return Err(invalid_structure());
    };
    if create.storage.is_some() {
        return Err(invalid_structure());
    }
    let CreateTableBody::Columns {
        columns,
        constraints,
    } = &create.body
    else {
        return Err(invalid_structure());
    };
    if !constraints.is_empty() || columns.is_empty() {
        return Err(invalid_structure());
    }
    let mut names = HashSet::new();
    let mut out = Vec::new();
    for column in columns {
        if !column.constraints.is_empty() {
            return Err(invalid_structure());
        }
        let type_name = column.type_name.as_deref().ok_or_else(invalid_structure)?;
        let data_type = DataType::from_name(type_name)?;
        for (name, data_type) in flatten_nested_column(&column.name, &data_type)? {
            if !names.insert(name.to_lowercase()) {
                return Err(Error::new(
                    ErrorCode::DuplicateColumn,
                    format!("Duplicate column {name} in table-function structure"),
                ));
            }
            out.push(TableFunctionColumn::new(name, data_type));
        }
    }
    Ok(out)
}

fn invalid_structure() -> Error {
    Error::new(
        ErrorCode::InvalidDefinition,
        "Expected a comma-separated list of column names and data types",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_types_nested_columns_and_quoted_names() {
        let columns = parse("n Nested(a UInt8, b String), `select` Nullable(UInt16)").unwrap();
        assert_eq!(columns.len(), 3);
        assert_eq!(columns[0].name, "n.a");
        assert_eq!(
            columns[0].data_type,
            DataType::from_name("Array(UInt8)").unwrap()
        );
        assert_eq!(columns[2].name, "select");
    }

    #[test]
    fn rejects_constraints_and_duplicate_columns() {
        assert_eq!(
            parse("a UInt8, a UInt16").unwrap_err().error_code(),
            ErrorCode::DuplicateColumn
        );
        assert_eq!(
            parse("a UInt8 DEFAULT 1").unwrap_err().error_code(),
            ErrorCode::InvalidDefinition
        );
    }
}
