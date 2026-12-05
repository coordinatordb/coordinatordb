/*!
 * [`SystemColumn`], one column of a system table's fixed schema, and
 * [`column_position`], which names a column's position at compile time.
 */

use coordinator_types::DataType;

/**
 * One column of a system table: its name, its type, its comment
 * (the engine's, shown by `DESCRIBE` and `system.column_catalog`), and, for an `ALIAS` column,
 * the source and computation that produce its value.
 *
 * An `ALIAS` column (`system.table_catalog.table_name` repeats `object_name`) is listed by `DESCRIBE` and
 * found by name, but `SELECT *` skips it. The tables keep their
 * `ALIAS` columns after the others, in the engine's order.
 *
 * # Examples
 *
 * ```
 * use coordinator_system::SystemColumn;
 * use coordinator_types::DataType;
 *
 * let column = SystemColumn::alias("table_name", "String", "object_name");
 * assert_eq!(column.data_type(), DataType::String);
 * assert_eq!(column.alias_of, Some("object_name"));
 * assert_eq!(column.comment, "");
 * ```
 */
/** How a hidden system-table alias derives its value from its source column. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SystemAliasKind {
    /** Repeat the source value. */
    Column,
    /** Return `map_keys(source)`. */
    MapKeys,
    /** Return `map_values(source)`. */
    MapValues,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SystemColumn {
    /** The column's name. */
    pub name: &'static str,
    /** The column's type (`Nullable(UInt64)`). */
    pub type_name: &'static str,
    /** The column's comment; empty for an `ALIAS` column. */
    pub comment: &'static str,
    /** The source column an `ALIAS` column reads; `None` for an ordinary column. */
    pub alias_of: Option<&'static str>,
    /** The computation an alias applies to its source. */
    pub alias_kind: SystemAliasKind,
}

impl SystemColumn {
    /** An ordinary column `name` of type `type_name` with `comment`. */
    pub const fn new(
        name: &'static str,
        type_name: &'static str,
        comment: &'static str,
    ) -> SystemColumn {
        SystemColumn {
            name,
            type_name,
            comment,
            alias_of: None,
            alias_kind: SystemAliasKind::Column,
        }
    }

    /** An `ALIAS` column that repeats `target`, without a comment. */
    pub const fn alias(
        name: &'static str,
        type_name: &'static str,
        target: &'static str,
    ) -> SystemColumn {
        SystemColumn {
            name,
            type_name,
            comment: "",
            alias_of: Some(target),
            alias_kind: SystemAliasKind::Column,
        }
    }

    /** An `ALIAS map_keys(target)` column. */
    pub const fn map_keys(
        name: &'static str,
        type_name: &'static str,
        target: &'static str,
    ) -> SystemColumn {
        SystemColumn {
            name,
            type_name,
            comment: "",
            alias_of: Some(target),
            alias_kind: SystemAliasKind::MapKeys,
        }
    }

    /** An `ALIAS map_values(target)` column. */
    pub const fn map_values(
        name: &'static str,
        type_name: &'static str,
        target: &'static str,
    ) -> SystemColumn {
        SystemColumn {
            name,
            type_name,
            comment: "",
            alias_of: Some(target),
            alias_kind: SystemAliasKind::MapValues,
        }
    }

    /**
     * The column's type, parsed from its name.
     *
     * # Panics
     *
     * When the name is not a type: the schemas are fixed, and a unit test parses every
     * one.
     */
    pub fn data_type(&self) -> DataType {
        match DataType::from_name(self.type_name) {
            Ok(ty) => ty,
            Err(e) => panic!(
                "system column {} has the malformed type {}: {}",
                self.name,
                self.type_name,
                e.message()
            ),
        }
    }
}

/**
 * The position of the column `name` in `columns`, evaluated at compile time where the
 * tables name the columns they look at, so a renamed or missing column fails the build
 * rather than a query.
 *
 * # Panics
 *
 * When no column has the name (a compile error in a `const`).
 *
 * # Examples
 *
 * ```
 * use coordinator_system::{column_position, SystemColumn};
 *
 * const COLUMNS: &[SystemColumn] = &[SystemColumn::new("a", "String", ""), SystemColumn::new("b", "UInt8", "")];
 * const B: usize = column_position(COLUMNS, "b");
 * assert_eq!(B, 1);
 * ```
 */
pub const fn column_position(columns: &[SystemColumn], name: &str) -> usize {
    let mut i = 0;
    while i < columns.len() {
        if str_eq(columns[i].name, name) {
            return i;
        }
        i += 1;
    }
    panic!("no system column has the name");
}

/** `a == b`, usable in a `const fn`. */
const fn str_eq(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    if a.len() != b.len() {
        return false;
    }
    let mut i = 0;
    while i < a.len() {
        if a[i] != b[i] {
            return false;
        }
        i += 1;
    }
    true
}
