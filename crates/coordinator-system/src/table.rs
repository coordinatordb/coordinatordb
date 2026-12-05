/*!
 * [`SystemTable`], the interface of one system table, and what its implementations
 * share: the columns a query reads ([`Need`]), the row being built ([`Cells`]), and the
 * text of the table's definition ([`create_query`]).
 */

use coordinator_sql::{Layout, back_quote, quote_identifier, quote_string};
use coordinator_types::{Result, Row, Value};

use crate::column::{SystemAliasKind, SystemColumn};
use crate::context::SystemContext;
use crate::filter::SystemFilter;
use crate::objects::Object;
use crate::registry::DATABASE;

/**
 * One table of the `system` database: a fixed
 * schema and the rows it computes from the connection when a query reads it. The rows
 * are produced object by object (a database, a table, ...), so a scan holds one
 * object's rows at a time, and only for the objects the filter on the key columns lets
 * through.
 *
 * # Examples
 *
 * ```
 * use coordinator_system::lookup;
 *
 * let tables = lookup("table_catalog").expect("system.table_catalog").table();
 * assert_eq!(tables.engine(), "SystemTables");
 * assert_eq!(tables.columns()[0].name, "database_name");
 * ```
 */
pub trait SystemTable: Sync {
    /** The table's name in the `system` database (`table_catalog`). */
    fn name(&self) -> &'static str;

    /** The table's engine (`SystemTables`). */
    fn engine(&self) -> &'static str;

    /** The table's comment, the engine's description of it. */
    fn comment(&self) -> &'static str;

    /** The table's columns, its `ALIAS` columns last. */
    fn columns(&self) -> &'static [SystemColumn];

    /**
     * The positions of the columns a query's `WHERE` can narrow the listing by (the
     * `database_name` and the table name): a [`SystemFilter`] restricts only these. An
     * `ALIAS` column of one of them narrows it too (the planner reads a term on
     * `system.table_catalog.table_name` as one on `object_name`).
     */
    fn key_columns(&self) -> &'static [usize];

    /**
     * The objects whose rows the table shows that `filter` lets through, in the order
     * the rows come: databases or tables by database name, then name.
     *
     * # Errors
     *
     * The catalog's errors.
     */
    fn objects<'c>(
        &self,
        ctx: &dyn SystemContext<'c>,
        filter: &SystemFilter,
    ) -> Result<Vec<Object<'c>>>;

    /**
     * Append the rows of `object`, one of [`objects`](SystemTable::objects), to `out`.
     * A column `need` does not ask for holds `NULL`, never computed.
     *
     * # Errors
     *
     * The errors of the context methods the read columns need (opening a table, reading
     * its parts) and of writing a definition's text (a corrupt stored `DEFAULT`).
     */
    fn rows<'c>(
        &self,
        ctx: &dyn SystemContext<'c>,
        object: &Object<'c>,
        need: &Need,
        out: &mut Vec<Row>,
    ) -> Result<()>;
}

/**
 * The columns of a system table a query reads: those it names, and the columns an
 * `ALIAS` column it names repeats, which hold the `ALIAS` column's value.
 *
 * # Examples
 *
 * ```
 * use coordinator_system::{lookup, Need};
 *
 * let databases = lookup("database_catalog").unwrap().table();
 * // `database_name` (position 8) is an ALIAS of `object_name` (position 0).
 * let need = Need::new(databases.columns(), Some(&[8]));
 * assert!(need.get(0) && need.get(8) && !need.get(1));
 * ```
 */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Need {
    /** One flag per column. */
    mask: Vec<bool>,
    /** How many columns are not `ALIAS` columns (they come first). */
    ordinary: usize,
    /** Each read alias, its source position, and the computation to apply. */
    aliases: Vec<(usize, usize, SystemAliasKind)>,
}

impl Need {
    /**
     * The columns of `columns` a query reads when it names `projection` (positions);
     * `None` reads every column.
     *
     * # Panics
     *
     * When an `ALIAS` column names no column of `columns` (the schemas are fixed, and a
     * unit test checks every alias).
     */
    pub fn new(columns: &[SystemColumn], projection: Option<&[usize]>) -> Need {
        let mut mask = match projection {
            Some(positions) => {
                let mut mask = vec![false; columns.len()];
                for &i in positions {
                    if let Some(flag) = mask.get_mut(i) {
                        *flag = true;
                    }
                }
                mask
            }
            None => vec![true; columns.len()],
        };
        let mut aliases = Vec::new();
        for (i, column) in columns.iter().enumerate() {
            let Some(target) = column.alias_of else {
                continue;
            };
            if !mask[i] {
                continue;
            }
            let Some(t) = columns.iter().position(|c| c.name == target) else {
                panic!(
                    "system column {} is an ALIAS of the missing column {target}",
                    column.name
                );
            };
            mask[t] = true;
            aliases.push((i, t, column.alias_kind));
        }
        let ordinary = columns.iter().filter(|c| c.alias_of.is_none()).count();
        Need {
            mask,
            ordinary,
            aliases,
        }
    }

    /** Whether the column at `i` is read. */
    pub fn get(&self, i: usize) -> bool {
        self.mask.get(i).copied().unwrap_or(false)
    }

    /** Whether any column of `columns` is read. */
    pub fn any(&self, columns: &[usize]) -> bool {
        columns.iter().any(|&i| self.get(i))
    }
}

/**
 * One row of a system table being built in column order: [`put`](Cells::put) computes
 * the next column's value only when the query reads it, and [`finish`](Cells::finish)
 * fills the `ALIAS` columns.
 */
pub(crate) struct Cells<'n> {
    /** The columns the query reads. */
    need: &'n Need,
    /** The values so far, one per column before the next. */
    row: Row,
}

impl<'n> Cells<'n> {
    /** An empty row of the table whose columns `need` describes. */
    pub(crate) fn new(need: &'n Need) -> Cells<'n> {
        Cells {
            need,
            row: Vec::with_capacity(need.mask.len()),
        }
    }

    /** The next column: `value()` when the query reads it, else `NULL`. */
    pub(crate) fn put(&mut self, value: impl FnOnce() -> Value) -> &mut Cells<'n> {
        let read = self.need.get(self.row.len());
        self.row.push(if read { value() } else { Value::Null });
        self
    }

    /**
     * The next column, from a computation that may fail.
     *
     * # Errors
     *
     * The error of `value()`, evaluated only when the query reads the column.
     */
    pub(crate) fn try_put(
        &mut self,
        value: impl FnOnce() -> Result<Value>,
    ) -> Result<&mut Cells<'n>> {
        let read = self.need.get(self.row.len());
        self.row.push(if read { value()? } else { Value::Null });
        Ok(self)
    }

    /** Fill every requested alias from its computed source value. */
    pub(crate) fn finish(mut self) -> Row {
        debug_assert_eq!(
            self.row.len(),
            self.need.ordinary,
            "a system table row must put every ordinary column"
        );
        let width = self.need.mask.len();
        self.row.resize(width, Value::Null);
        for &(alias, target, kind) in &self.need.aliases {
            self.row[alias] = match (kind, &self.row[target]) {
                (SystemAliasKind::Column, value) => value.clone(),
                (SystemAliasKind::MapKeys, Value::Map(entries)) => {
                    Value::Array(entries.iter().map(|(key, _)| key.clone()).collect())
                }
                (SystemAliasKind::MapValues, Value::Map(entries)) => {
                    Value::Array(entries.iter().map(|(_, value)| value.clone()).collect())
                }
                _ => Value::Null,
            };
        }
        self.row
    }
}

/**
 * The `CREATE TABLE` statement of a system table, as the engine shows it: multi-line for
 * `SHOW CREATE TABLE`, one line for `system.table_catalog.create_statement`.
 *
 * # Examples
 *
 * ```
 * use coordinator_system::{create_query, lookup};
 * use coordinator_sql::Layout;
 *
 * let databases = lookup("database_catalog").unwrap().table();
 * let one_line = create_query(databases, Layout::OneLine);
 * assert!(one_line.starts_with("CREATE TABLE system.database_catalog (`object_name` String, `engine_name` String,"));
 * assert!(one_line.ends_with(
 *     "`database_name` String ALIAS object_name) ENGINE = SystemDatabases COMMENT 'Lists all databases of the current server.'"
 * ));
 * assert!(create_query(databases, Layout::MultiLine).starts_with("CREATE TABLE system.database_catalog\n(\n    `object_name` String,\n"));
 * ```
 */
pub fn create_query(table: &dyn SystemTable, layout: Layout) -> String {
    let columns: Vec<String> = table
        .columns()
        .iter()
        .map(|c| {
            let mut text = format!("{} {}", back_quote(c.name), c.type_name);
            if let Some(target) = c.alias_of {
                text.push_str(" ALIAS ");
                match c.alias_kind {
                    SystemAliasKind::Column => text.push_str(&quote_identifier(target)),
                    SystemAliasKind::MapKeys => {
                        text.push_str(&format!("map_keys({})", quote_identifier(target)));
                    }
                    SystemAliasKind::MapValues => {
                        text.push_str(&format!("map_values({})", quote_identifier(target)));
                    }
                }
            }
            text
        })
        .collect();
    let name = format!("{DATABASE}.{}", quote_identifier(table.name()));
    let comment = quote_string(table.comment().as_bytes());
    match layout {
        Layout::OneLine => {
            format!(
                "CREATE TABLE {name} ({}) ENGINE = {} COMMENT {comment}",
                columns.join(", "),
                table.engine()
            )
        }
        Layout::MultiLine => format!(
            "CREATE TABLE {name}\n(\n    {}\n)\nENGINE = {}\nCOMMENT {comment}",
            columns.join(",\n    "),
            table.engine()
        ),
    }
}
