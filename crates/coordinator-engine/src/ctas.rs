/*! Create a typed table from a query, then stream its input through the ordinary INSERT. */
use crate::engine::SqlEngine;
use coordinator_catalog::Catalog;
use coordinator_plan::{CtasColumn, ctas_columns_with_access};
use coordinator_sql::{
    CreateTable, CreateTableBody, Insert, InsertSource, Select, Statement, StorageClause, parse,
};
use coordinator_types::{Error, ErrorCode, QueryResult, Result};
impl SqlEngine {
    pub(crate) fn exec_ctas(
        &mut self,
        create: &CreateTable,
        select: &Select,
        _source: &str,
    ) -> Result<Option<QueryResult>> {
        let db = self.create_target_db(create.temp, &create.name)?;
        if create.if_not_exists
            && (self.snapshot.table_in(db, &create.name.name)?.is_some()
                || self.snapshot.view_in(db, &create.name.name)?.is_some()
                || self
                    .snapshot
                    .materialized_view_in(db, &create.name.name)?
                    .is_some())
        {
            return Ok(None);
        }
        let columns = ctas_columns_with_access(
            select,
            &self.snapshot,
            self.statement_input_resources(),
            self.statement_access(),
        )?;
        let sql = render_ctas_ddl(&create.name.name, &columns, create.storage.as_ref());
        let mut typed = create.clone();
        typed.body = parse_ctas_body(&sql)?;
        self.create_table(&typed)?;
        let target_name = if !create.temp && create.name.schema.is_none() {
            let db_name = self
                .snapshot
                .database(db)
                .map(|d| d.name.clone())
                .unwrap_or_else(|| self.current_name.to_string());
            coordinator_sql::QualifiedName {
                schema: Some(db_name),
                name: create.name.name.clone(),
            }
        } else {
            create.name.clone()
        };
        let insert = Statement::Insert(Box::new(Insert {
            with: None,
            target: coordinator_sql::InsertTarget::Table(target_name.clone()),
            columns: None,
            overriding: None,
            source: InsertSource::Select(Box::new(select.clone())),
            on_conflict: None,
            replace: false,
            returning: None,
            settings: Vec::new(),
        }));
        if let Err(error) = self.plan_and_collect(&insert) {
            self.session.abort_statement();
            let drop = coordinator_sql::Drop {
                temporary: create.temp,
                table: None,
                sync: true,
                kind: coordinator_sql::DropKind::Table,
                if_exists: true,
                name: target_name,
            };
            if let Err(cleanup) = self.exec_drop(&drop) {
                return Err(error.with_context(format!(
                    "Failed to remove the incomplete CTAS table: {cleanup}"
                )));
            }
            return Err(error);
        }
        Ok(None)
    }
}
fn render_ctas_ddl(name: &str, cols: &[CtasColumn], storage: Option<&StorageClause>) -> String {
    let mut sql = String::from("CREATE TABLE ");
    push_quoted_ident(&mut sql, name);
    sql.push('(');
    for (i, col) in cols.iter().enumerate() {
        if i > 0 {
            sql.push_str(", ");
        }
        push_quoted_ident(&mut sql, &col.name);
        sql.push(' ');
        sql.push_str(&col.data_type.to_string());
    }
    sql.push(')');
    if let Some(storage) = storage {
        sql.push(' ');
        sql.push_str(&storage.source);
    }
    sql
}

/**
 * The column-list body of the CTAS DDL `sql` that [`render_ctas_ddl`] rendered.
 *
 * # Errors
 *
 * * `INTERNAL_ERROR` - `sql` does not parse to one plain-columns `CREATE TABLE`, which
 *   a rendered DDL always does.
 * * The parser's errors, which a rendered DDL never has.
 */
fn parse_ctas_body(sql: &str) -> Result<CreateTableBody> {
    let mut statements = parse(sql)?.statements;
    match (statements.pop(), statements.is_empty()) {
        (Some(Statement::CreateTable(ct)), true)
            if matches!(ct.body, CreateTableBody::Columns { .. }) =>
        {
            Ok(ct.body)
        }
        _ => Err(Error::new(
            ErrorCode::InternalError,
            format!("the CTAS DDL {sql} is not a plain CREATE TABLE"),
        )),
    }
}

/**
 * Append `ident` to `out` as a double-quoted SQL identifier, doubling any embedded `"`
 * so the tokenizer decodes it back to the exact original (the standard SQL quoting rule
 * the lexer's `quoted_ident` reverses).
 */
fn push_quoted_ident(out: &mut String, ident: &str) {
    out.push('"');
    for ch in ident.chars() {
        if ch == '"' {
            out.push('"');
        }
        out.push(ch);
    }
    out.push('"');
}
