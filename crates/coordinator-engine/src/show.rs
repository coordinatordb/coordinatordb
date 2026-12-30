/*!
 * The introspection statements, answered from the `system` database as the engine
 * answers them.
 *
 * `SHOW TABLES`, `SHOW DATABASES`, and `DESCRIBE` are rewritten into a `SELECT` over
 * `system.table_catalog`, `system.database_catalog`, and `system.column_catalog` (the engine's
 * `InterpreterShowTablesQuery` and `InterpreterDescribeQuery` do the same), after the
 * database or table they name is checked, so a missing one is an error rather than an
 * empty result. `SHOW CREATE` and `EXISTS` are answered directly: one row each.
 *
 * Every statement here reads the snapshot the engine took for it
 * ([`StatementAccess::Read`](crate::engine)), as a `SELECT` does.
 */

use coordinator_catalog::{Catalog, CatalogSnapshot};
use coordinator_exec::StorageSystem;
use coordinator_sql::{
    Expr, Layout, LikeFilter, Limit, ObjectKind, ObjectRef, QualifiedName, Select, SelectBody,
    SelectCore, ShowDatabases, ShowTables, Statement, parse,
};
use coordinator_storage::StorageView;
use coordinator_system::{Database, Lookup, Object, create_query_of, database_named, find_object};
use coordinator_types::{DataType, Error, ErrorCode, QueryResult, Result, Value};

use crate::engine::SqlEngine;

impl SqlEngine {
    /**
     * `SHOW [TEMPORARY] TABLES ...`: the names of the tables and views of a database (the
     * current one when none is named), or of the temporary objects, in name order, as
     * `SELECT object_name AS name FROM system.table_catalog WHERE database_name = 'd' [AND object_name [NOT] LIKE 'p']
     * ORDER BY object_name [LIMIT n]` (`database_name = '' AND is_session_scoped` for `TEMPORARY`).
     *
     * # Errors
     *
     * * `UNKNOWN_DATABASE` `unknown database <name>` - `FROM` names no database.
     * * The errors of the `SELECT` (an invalid `LIMIT`).
     */
    pub(crate) fn exec_show_tables(&mut self, show: &ShowTables) -> Result<Option<QueryResult>> {
        let filter = match show.temporary {
            // The temporary objects are the database `''`: the key term lists only them.
            true => "database_name = '' AND is_session_scoped".to_string(),
            false => {
                let name = show.database.as_deref().unwrap_or(self.current_name());
                format!(
                    "database_name = {}",
                    sql_string(&self.listed_database(name)?)
                )
            }
        };
        let sql = format!(
            "SELECT object_name AS name FROM system.table_catalog WHERE {filter}{} ORDER BY object_name",
            like_term(show.like.as_ref())
        );
        self.run_rewritten(&sql, show.limit.as_ref())
    }

    /**
     * `SHOW DATABASES ...`: the names of the databases in name order, as `SELECT object_name AS name
     * FROM system.database_catalog [WHERE object_name [NOT] LIKE 'p'] ORDER BY object_name [LIMIT n]`.
     *
     * # Errors
     *
     * The errors of the `SELECT` (an invalid `LIMIT`).
     */
    pub(crate) fn exec_show_databases(
        &mut self,
        show: &ShowDatabases,
    ) -> Result<Option<QueryResult>> {
        let filter = match &show.like {
            Some(like) => format!(" WHERE {}", like_condition(like)),
            None => String::new(),
        };
        let sql = format!(
            "SELECT object_name AS name FROM system.database_catalog{filter} ORDER BY object_name"
        );
        self.run_rewritten(&sql, show.limit.as_ref())
    }

    /**
     * `DESCRIBE name`: the columns of a table, view, or system table in position order,
     * with the engine's columns `name`, `type`, `default_type`, `default_expression`,
     * `comment`, `codec_expression`, `ttl_expression`, read from `system.column_catalog`. The
     * name resolves as in a query: a temporary object first.
     *
     * # Errors
     *
     * * `UNKNOWN_TABLE` `Unknown table <name>` - nothing has the name.
     * * `UNKNOWN_DATABASE` `unknown database <name>` - the qualifier names no database.
     * * The error of compiling a view's query, for a view that no longer compiles (a
     *   table it reads was dropped), which `system.column_catalog` shows no columns of.
     */
    pub(crate) fn exec_describe(&mut self, name: &QualifiedName) -> Result<Option<QueryResult>> {
        let (database, table) = {
            let catalog = self.snapshot.clone();
            let Some(object) = find_object(&catalog, name, Lookup::Any)? else {
                return Err(no_such_table(name));
            };
            let (database, table, check_access) = match object {
                Object::Table { database, def } => {
                    let db_name = database.name().to_string();
                    let persistent = !db_name.is_empty();
                    (db_name, def.name.clone(), persistent)
                }
                Object::View { database, def } => {
                    let db_name = database.name().to_string();
                    let persistent = !db_name.is_empty();
                    (db_name, def.name.clone(), persistent)
                }
                Object::MaterializedView { database, def } => {
                    let db_name = database.name().to_string();
                    (db_name, def.name.clone(), true)
                }
                Object::SystemTable(id) => (
                    coordinator_system::DATABASE.to_string(),
                    id.table().name().to_string(),
                    true,
                ),
                Object::Database(_)
                | Object::AsyncInsert(_)
                | Object::Backup(_)
                | Object::User(_)
                | Object::Role(_)
                | Object::RoleGrant(_)
                | Object::Grant(_)
                | Object::RowPolicy(_)
                | Object::SettingsProfile(_)
                | Object::Quota(_)
                | Object::QuotaUsage(_)
                | Object::Connection(_)
                | Object::Disk(_)
                | Object::StorageCache(_)
                | Object::StorageConnection(_)
                | Object::Error(_)
                | Object::Node(_)
                | Object::Metastore(_)
                | Object::Replication(_)
                | Object::Sequence(_)
                | Object::Transaction(_)
                | Object::DistributedTransaction(_)
                | Object::MvRefresh(_)
                | Object::Process(_)
                | Object::Format(_)
                | Object::Function(_)
                | Object::UserFunction(_)
                | Object::Trigger(_)
                | Object::Procedure(_) => {
                    unreachable!("a name finds a table, a view, or a system table")
                }
            };
            if check_access {
                self.statement_access().check_table(&database, &table)?;
            }
            if let Object::View { def, .. } = object {
                self.planner.view_columns_with_access(
                    &catalog,
                    def,
                    self.statement_input_resources(),
                    self.statement_access(),
                )?;
            }
            (database, table)
        };
        let sql = format!(
            "SELECT column_name AS name, data_type AS type, default_clause_kind AS default_type, \
             default_sql AS default_expression, column_comment AS comment, \
             codec_name AS codec_expression, expiry_expression AS ttl_expression \
             FROM system.column_catalog WHERE database_name = {} AND table_name = {} ORDER BY ordinal",
            sql_string(&database),
            sql_string(&table),
        );
        self.run_rewritten(&sql, None)
    }

    /**
     * `SHOW CREATE ...`: the statement that creates the object, multi-line, in one
     * column `statement`. `SHOW CREATE TABLE` shows a view too; a name
     * resolves as in a query, or only to a temporary object with `TEMPORARY`.
     *
     * # Errors
     *
     * * `UNKNOWN_TABLE` `Unknown table <name>` - no table or view has the name.
     * * `UNKNOWN_VIEW` `no such view: <name>` - `SHOW CREATE VIEW` names no view.
     * * `UNKNOWN_DATABASE` `unknown database <name>` - the qualifier, or
     *   `SHOW CREATE DATABASE`, names no database.
     * * The errors of reading the engine's recorded settings, and `FORMAT_ERROR` for a
     *   corrupt stored definition.
     */
    pub(crate) fn exec_show_create(&mut self, object: &ObjectRef) -> Result<Option<QueryResult>> {
        let catalog = self.snapshot.clone();
        if object.kind == ObjectKind::User {
            return self.exec_show_create_user(&object.name.name);
        }
        if object.kind == ObjectKind::Role {
            return self.exec_show_create_role(&object.name.name);
        }
        if object.kind == ObjectKind::Function {
            let definition = if object.temporary {
                self.temporary.function(&object.name.name)
            } else {
                catalog.user_function(&object.name.name)?
            }
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::UnknownFunction,
                    format!("Unknown function {}", object.name.name),
                )
            })?;
            return Ok(Some(single_value(
                "statement",
                DataType::String,
                Value::string(&definition.sql),
            )));
        }
        if object.kind == ObjectKind::Dictionary {
            let db = match &object.name.schema {
                Some(schema) => catalog.resolve_database(schema).ok_or_else(|| {
                    Error::new(
                        ErrorCode::UnknownDatabase,
                        format!("unknown database {schema}"),
                    )
                })?,
                None => self.current,
            };
            let db_name = object
                .name
                .schema
                .as_deref()
                .or_else(|| catalog.database_name(db))
                .unwrap_or(&self.current_name);
            self.statement_access()
                .check_dictionary(db_name, &object.name.name)?;
            let definition = catalog
                .dictionary_in(db, &object.name.name)?
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::UnknownDictionary,
                        format!("Unknown dictionary {}", qualified(&object.name)),
                    )
                })?;
            let create = coordinator_sql::CreateDictionary {
                uuid: None,
                if_not_exists: false,
                name: coordinator_sql::QualifiedName {
                    schema: Some(db_name.to_owned()),
                    name: definition.name.clone(),
                },
                source: definition.source.clone(),
                source_uuid: None,
                key: definition.key.clone(),
            };
            let text = coordinator_sql::format_create_dictionary(&create, Layout::MultiLine);
            return Ok(Some(single_value(
                "statement",
                DataType::String,
                Value::string(&text),
            )));
        }
        if object.kind == ObjectKind::Sequence {
            let (def, db_opt, is_temp) = if object.temporary {
                if object.name.schema.is_some() {
                    return Err(Error::new(
                        ErrorCode::InvalidDefinition,
                        "Temporary sequence name cannot be qualified with a database",
                    ));
                }
                let def = catalog
                    .sequence_in(coordinator_types::DatabaseId::TEMPORARY, &object.name.name)?
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::UnknownTable,
                            format!("Unknown temporary sequence {}", object.name.name),
                        )
                    })?;
                (def, None, true)
            } else if object.name.schema.is_none()
                && let Some(def) = catalog
                    .sequence_in(coordinator_types::DatabaseId::TEMPORARY, &object.name.name)?
            {
                (def, None, true)
            } else {
                let db = match &object.name.schema {
                    Some(schema) => catalog.resolve_database(schema).ok_or_else(|| {
                        Error::new(
                            ErrorCode::UnknownDatabase,
                            format!("unknown database {schema}"),
                        )
                    })?,
                    None => self.current,
                };
                let db_name = object
                    .name
                    .schema
                    .as_deref()
                    .or_else(|| catalog.database_name(db))
                    .unwrap_or(&self.current_name);
                self.statement_access()
                    .check_table(db_name, &object.name.name)?;
                let def = catalog.sequence_in(db, &object.name.name)?.ok_or_else(|| {
                    Error::new(
                        ErrorCode::UnknownTable,
                        format!("Unknown sequence {}", qualified(&object.name)),
                    )
                })?;
                (def, Some(db_name), false)
            };
            let create = def.to_create_ast(db_opt, is_temp, false);
            let text = coordinator_sql::format_create_sequence(&create, Layout::OneLine);
            return Ok(Some(single_value(
                "statement",
                DataType::String,
                Value::string(&text),
            )));
        }
        if object.kind == ObjectKind::Trigger {
            let (def, db_opt) = if let Some(tbl) = &object.table {
                let db = if tbl.schema.is_none()
                    && catalog
                        .table_in(coordinator_types::DatabaseId::TEMPORARY, &tbl.name)?
                        .is_some()
                {
                    coordinator_types::DatabaseId::TEMPORARY
                } else {
                    match tbl.schema.as_deref().or(object.name.schema.as_deref()) {
                        Some(schema) => catalog.resolve_database(schema).ok_or_else(|| {
                            Error::new(
                                ErrorCode::UnknownDatabase,
                                format!("unknown database {schema}"),
                            )
                        })?,
                        None => self.current,
                    }
                };
                let db_opt = (db != coordinator_types::DatabaseId::TEMPORARY).then(|| {
                    tbl.schema
                        .as_deref()
                        .or_else(|| catalog.database_name(db))
                        .unwrap_or(&self.current_name)
                });
                if let Some(db_name) = db_opt {
                    self.statement_access().check_table(db_name, &tbl.name)?;
                }
                let def = catalog.trigger_in(db, &object.name.name)?.ok_or_else(|| {
                    Error::new(
                        ErrorCode::UnknownTable,
                        format!("Unknown trigger {} ON {}", object.name.name, tbl.name),
                    )
                })?;
                if !def.table_name.eq_ignore_ascii_case(&tbl.name) {
                    return Err(Error::new(
                        ErrorCode::UnknownTable,
                        format!(
                            "Trigger {} does not belong to table {}",
                            object.name.name, tbl.name
                        ),
                    ));
                }
                (def, db_opt)
            } else if object.name.schema.is_none()
                && let Some(def) = catalog
                    .trigger_in(coordinator_types::DatabaseId::TEMPORARY, &object.name.name)?
            {
                (def, None)
            } else {
                let db = match &object.name.schema {
                    Some(schema) => catalog.resolve_database(schema).ok_or_else(|| {
                        Error::new(
                            ErrorCode::UnknownDatabase,
                            format!("unknown database {schema}"),
                        )
                    })?,
                    None => self.current,
                };
                let db_name = object
                    .name
                    .schema
                    .as_deref()
                    .or_else(|| catalog.database_name(db))
                    .unwrap_or(&self.current_name);
                let def = catalog.trigger_in(db, &object.name.name)?.ok_or_else(|| {
                    Error::new(
                        ErrorCode::UnknownTable,
                        format!("Unknown trigger {}", qualified(&object.name)),
                    )
                })?;
                self.statement_access()
                    .check_table(db_name, &def.table_name)?;
                (def, Some(db_name))
            };
            let text = def.show_create_sql(db_opt)?;
            return Ok(Some(single_value(
                "statement",
                DataType::String,
                Value::string(&text),
            )));
        }
        if object.kind == ObjectKind::Procedure {
            let db = match &object.name.schema {
                Some(schema) => catalog.resolve_database(schema).ok_or_else(|| {
                    Error::new(
                        ErrorCode::UnknownDatabase,
                        format!("unknown database {schema}"),
                    )
                })?,
                None => self.current,
            };
            let db_name = object
                .name
                .schema
                .as_deref()
                .or_else(|| catalog.database_name(db))
                .unwrap_or(&self.current_name);
            self.statement_access().check_procedure(
                coordinator_types::Privilege::Execute,
                db_name,
                &object.name.name,
            )?;
            let def = catalog
                .procedure_in(db, &object.name.name)?
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::UnknownFunction,
                        format!("Unknown procedure {}", qualified(&object.name)),
                    )
                })?;
            let text = def.show_create_sql(Some(db_name))?;
            return Ok(Some(single_value(
                "statement",
                DataType::String,
                Value::string(&text),
            )));
        }
        let found = match object.kind {
            ObjectKind::Dictionary
            | ObjectKind::Function
            | ObjectKind::Sequence
            | ObjectKind::Trigger
            | ObjectKind::Procedure
            | ObjectKind::User
            | ObjectKind::Role => {
                unreachable!("handled above")
            }
            ObjectKind::Database => Object::Database(listed_database(&catalog, &object.name.name)?),
            ObjectKind::Table | ObjectKind::View | ObjectKind::MaterializedView => {
                let lookup = if object.temporary {
                    Lookup::Temporary
                } else {
                    Lookup::Any
                };
                match (find_object(&catalog, &object.name, lookup)?, object.kind) {
                    (Some(found @ Object::View { .. }), ObjectKind::View) => found,
                    (
                        Some(found @ Object::MaterializedView { .. }),
                        ObjectKind::MaterializedView,
                    ) => found,
                    (_, ObjectKind::View) => {
                        return Err(Error::new(
                            ErrorCode::UnknownView,
                            format!("no such view: {}", qualified(&object.name)),
                        ));
                    }
                    (_, ObjectKind::MaterializedView) => {
                        return Err(Error::new(
                            ErrorCode::UnknownView,
                            format!("no such materialized view: {}", qualified(&object.name)),
                        ));
                    }
                    (Some(found), _) => found,
                    (None, _) => return Err(no_such_table(&object.name)),
                }
            }
        };
        match &found {
            Object::Table { database, def } if !database.name().is_empty() => {
                self.statement_access()
                    .check_table(database.name(), &def.name)?;
            }
            Object::View { database, def } if !database.name().is_empty() => {
                self.statement_access()
                    .check_table(database.name(), &def.name)?;
            }
            Object::MaterializedView { database, def } if !database.name().is_empty() => {
                self.statement_access()
                    .check_table(database.name(), &def.name)?;
            }
            Object::SystemTable(id) => {
                self.statement_access()
                    .check_table(coordinator_system::DATABASE, id.table().name())?;
            }
            _ => {}
        }
        let storage = StorageView {
            session: &self.session,
        };
        let text = create_query_of(
            &StorageSystem::new(&catalog, storage)
                .with_table_function_resources(self.statement_input_resources()),
            &found,
            Layout::MultiLine,
        )?;
        Ok(Some(single_value(
            "statement",
            DataType::String,
            Value::string(&text),
        )))
    }

    /**
     * `EXISTS ...`: 1 when the object exists, else 0, in one column `result` of type
     * `UInt8`. a name without `TEMPORARY` never finds a temporary
     * object, `TEMPORARY` finds only one, `EXISTS TABLE` finds a view too, and a
     * qualifier that names no database is 0, not an error.
     *
     * # Errors
     *
     * The catalog's errors.
     */
    pub(crate) fn exec_exists(&mut self, object: &ObjectRef) -> Result<Option<QueryResult>> {
        let catalog = self.snapshot.clone();
        let exists = match object.kind {
            ObjectKind::User => self
                .access_store
                .snapshot()
                .users
                .contains_key(&object.name.name),
            ObjectKind::Role => self
                .access_store
                .snapshot()
                .roles
                .contains_key(&object.name.name),
            ObjectKind::Function => {
                if object.temporary {
                    self.temporary.function(&object.name.name).is_some()
                } else {
                    catalog.user_function(&object.name.name)?.is_some()
                }
            }
            ObjectKind::Dictionary => {
                let db = match &object.name.schema {
                    Some(schema) => catalog.resolve_database(schema),
                    None => Some(self.current),
                };
                let db_name = object
                    .name
                    .schema
                    .as_deref()
                    .or_else(|| db.and_then(|id| catalog.database_name(id)))
                    .unwrap_or(&self.current_name);
                self.statement_access()
                    .check_dictionary(db_name, &object.name.name)?;
                db.is_some_and(|db| {
                    catalog
                        .dictionary_in(db, &object.name.name)
                        .is_ok_and(|definition| definition.is_some())
                })
            }
            ObjectKind::Sequence => {
                if object.temporary {
                    object.name.schema.is_none()
                        && catalog
                            .sequence_in(
                                coordinator_types::DatabaseId::TEMPORARY,
                                &object.name.name,
                            )?
                            .is_some()
                } else {
                    let db = match &object.name.schema {
                        Some(schema) => catalog.resolve_database(schema),
                        None => Some(self.current),
                    };
                    let db_name = object
                        .name
                        .schema
                        .as_deref()
                        .or_else(|| db.and_then(|id| catalog.database_name(id)))
                        .unwrap_or(&self.current_name);
                    self.statement_access()
                        .check_table(db_name, &object.name.name)?;
                    db.is_some_and(|db| {
                        catalog
                            .sequence_in(db, &object.name.name)
                            .is_ok_and(|s| s.is_some())
                    })
                }
            }
            ObjectKind::Trigger => {
                if let Some(tbl) = &object.table {
                    let db = if tbl.schema.is_none()
                        && catalog
                            .table_in(coordinator_types::DatabaseId::TEMPORARY, &tbl.name)?
                            .is_some()
                    {
                        Some(coordinator_types::DatabaseId::TEMPORARY)
                    } else {
                        match tbl.schema.as_deref().or(object.name.schema.as_deref()) {
                            Some(schema) => catalog.resolve_database(schema),
                            None => Some(self.current),
                        }
                    };
                    if db != Some(coordinator_types::DatabaseId::TEMPORARY) {
                        let db_name = tbl
                            .schema
                            .as_deref()
                            .or_else(|| db.and_then(|id| catalog.database_name(id)))
                            .unwrap_or(&self.current_name);
                        self.statement_access().check_table(db_name, &tbl.name)?;
                    }
                    db.is_some_and(|db| {
                        catalog
                            .trigger_in(db, &object.name.name)
                            .ok()
                            .flatten()
                            .is_some_and(|t| t.table_name.eq_ignore_ascii_case(&tbl.name))
                    })
                } else if object.name.schema.is_none()
                    && catalog
                        .trigger_in(coordinator_types::DatabaseId::TEMPORARY, &object.name.name)?
                        .is_some()
                {
                    true
                } else {
                    let db = match &object.name.schema {
                        Some(schema) => catalog.resolve_database(schema),
                        None => Some(self.current),
                    };
                    let db_name = object
                        .name
                        .schema
                        .as_deref()
                        .or_else(|| db.and_then(|id| catalog.database_name(id)))
                        .unwrap_or(&self.current_name);
                    if let Some(def) =
                        db.and_then(|id| catalog.trigger_in(id, &object.name.name).ok().flatten())
                    {
                        self.statement_access()
                            .check_table(db_name, &def.table_name)?;
                        true
                    } else {
                        self.statement_access()
                            .check_table(db_name, &object.name.name)?;
                        false
                    }
                }
            }
            ObjectKind::Procedure => {
                let db = match &object.name.schema {
                    Some(schema) => catalog.resolve_database(schema),
                    None => Some(self.current),
                };
                let db_name = object
                    .name
                    .schema
                    .as_deref()
                    .or_else(|| db.and_then(|id| catalog.database_name(id)))
                    .unwrap_or(&self.current_name);
                self.statement_access().check_procedure(
                    coordinator_types::Privilege::Execute,
                    db_name,
                    &object.name.name,
                )?;
                db.is_some_and(|db| {
                    catalog
                        .procedure_in(db, &object.name.name)
                        .is_ok_and(|p| p.is_some())
                })
            }
            ObjectKind::Database => listed_database(&catalog, &object.name.name).is_ok(),
            ObjectKind::Table | ObjectKind::View | ObjectKind::MaterializedView => {
                if !object.temporary {
                    let db_name = object.name.schema.as_deref().unwrap_or(&self.current_name);
                    self.statement_access()
                        .check_table(db_name, &object.name.name)?;
                }
                let lookup = if object.temporary {
                    Lookup::Temporary
                } else {
                    Lookup::Persistent
                };
                let known_database = match (&object.name.schema, lookup) {
                    (Some(schema), Lookup::Persistent) => {
                        database_named(&catalog, schema)?.is_some()
                    }
                    _ => true,
                };
                let found = if known_database {
                    find_object(&catalog, &object.name, lookup)?
                } else {
                    None
                };
                match object.kind {
                    ObjectKind::Dictionary
                    | ObjectKind::Function
                    | ObjectKind::Sequence
                    | ObjectKind::Trigger
                    | ObjectKind::Procedure
                    | ObjectKind::User
                    | ObjectKind::Role => {
                        unreachable!("handled above")
                    }
                    ObjectKind::View => matches!(found, Some(Object::View { .. })),
                    ObjectKind::MaterializedView => {
                        matches!(found, Some(Object::MaterializedView { .. }))
                    }
                    _ => found.is_some(),
                }
            }
        };
        Ok(Some(single_value(
            "result",
            DataType::UInt8,
            Value::UInt64(u64::from(exists)),
        )))
    }

    /**
     * The name `system.database_catalog` shows for the database `name` names.
     *
     * # Errors
     *
     * `UNKNOWN_DATABASE` `unknown database <name>` - it names none.
     */
    fn listed_database(&self, name: &str) -> Result<String> {
        let catalog = self.snapshot.clone();
        Ok(listed_database(&catalog, name)?.name().to_string())
    }

    /**
     * Parse the rewritten query `sql`, give it `limit`, and run it as a `SELECT`.
     *
     * # Errors
     *
     * The errors of planning and running the query.
     */
    fn run_rewritten(&mut self, sql: &str, limit: Option<&Expr>) -> Result<Option<QueryResult>> {
        let mut select = rewritten_select(sql)?;
        if let Some(limit) = limit {
            let SelectBody::Select(SelectCore::Query { limit: slot, .. }) = &mut select.body else {
                return Err(Error::internal("a rewritten SHOW query is not one SELECT"));
            };
            *slot = Some(Box::new(Limit {
                limit: Some(limit.clone()),
                offset: None,
                with_ties: false,
            }));
        }
        self.run_statement(&Statement::Select(Box::new(select)), sql)
    }
}

fn listed_database<'c>(catalog: &'c CatalogSnapshot, name: &str) -> Result<Database<'c>> {
    match database_named(catalog, name)? {
        Some(database) if !database.is_temporary() => Ok(database),
        _ => Err(Error::new(
            ErrorCode::UnknownDatabase,
            format!("unknown database {name}"),
        )),
    }
}

/**
 * The `SELECT` of the rewritten query `sql`.
 *
 * # Errors
 *
 * `INTERNAL_ERROR` when it does not parse to one `SELECT`: the text is built here.
 */
fn rewritten_select(sql: &str) -> Result<Select> {
    let ast = parse(sql).map_err(|e| {
        Error::internal(format!(
            "a rewritten SHOW query does not parse: {}",
            e.message()
        ))
    })?;
    match ast.statements.into_iter().next() {
        Some(Statement::Select(select)) => Ok(*select),
        _ => Err(Error::internal("a rewritten SHOW query is not a SELECT")),
    }
}

/** ` AND object_name [NOT] LIKE 'p'`, or nothing. */
fn like_term(like: Option<&LikeFilter>) -> String {
    like.map(|l| format!(" AND {}", like_condition(l)))
        .unwrap_or_default()
}

/** `object_name [NOT] LIKE 'p'`. */
fn like_condition(like: &LikeFilter) -> String {
    let not = if like.negated { "NOT " } else { "" };
    format!("object_name {not}LIKE {}", sql_string(&like.pattern))
}

/** `text` as a properly escaped SQL string literal of the rewritten query. */
fn sql_string(text: &str) -> String {
    coordinator_sql::quote_string(text.as_bytes())
}

/** `UNKNOWN_TABLE` `Unknown table <name>`, the name as written. */
fn no_such_table(name: &QualifiedName) -> Error {
    Error::new(
        ErrorCode::UnknownTable,
        format!("Unknown table {}", qualified(name)),
    )
}

/** `name` as written: `schema.name` or `name`. */
fn qualified(name: &QualifiedName) -> String {
    match &name.schema {
        Some(schema) => format!("{schema}.{}", name.name),
        None => name.name.clone(),
    }
}

/** A result of one row and one column `column` of type `ty` holding `value`. */
fn single_value(column: &str, ty: DataType, value: Value) -> QueryResult {
    QueryResult {
        columns: vec![column.to_string()],
        types: vec![ty],
        rows: vec![vec![value]],
    }
}
