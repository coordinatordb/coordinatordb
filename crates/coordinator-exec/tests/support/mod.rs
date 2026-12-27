#![allow(dead_code)]
/*! Executor fixtures use real MemoryStore tables and statement publication. */

use std::sync::Arc;

use coordinator_catalog::{
    BindPurpose, Catalog, CatalogSnapshot, StorageBinder, required_capabilities, table_def_from_ast,
};
use coordinator_exec::{Executor, Runtime, StreamingExecutor};
use coordinator_files::MemFiles;
use coordinator_plan::QueryPlanner;
use coordinator_sql::{Statement, parse};
use coordinator_storage::{EngineRegistry, StorageEngine, StorageSession, StorageSet};
use coordinator_storage_memorystore::MemoryStoreEngine;
use coordinator_types::{DatabaseId, Error, Result, Row, new_uuid};

/**
 * Create the tables named by a SQL program in one Memory session.
 *
 * The normal parser, type inference, storage binder and engine creation hooks run;
 * no data is substituted by a mock implementation.
 */
pub fn database(sql: &str) -> (StorageSession, CatalogSnapshot) {
    let memory = Arc::new(MemoryStoreEngine::new());
    let mut registry = EngineRegistry::new();
    registry.register(memory.clone()).unwrap();
    registry.set_default("MemoryStore").unwrap();
    let registry = Arc::new(registry);
    let session = StorageSession::new(registry.clone(), Arc::new(MemFiles::new()));
    let planner = QueryPlanner::new();
    let inference = planner.column_type_inference();
    let tables = parse(sql)
        .unwrap()
        .statements
        .into_iter()
        .map(|statement| {
            let Statement::CreateTable(create) = statement else {
                panic!("expected CREATE TABLE")
            };
            let mut table = table_def_from_ast(&create, Some(&*inference)).unwrap();
            table.storage = registry
                .bind(
                    &table,
                    create.storage.as_ref(),
                    BindPurpose::Create {
                        needs: required_capabilities(&create),
                    },
                )
                .unwrap();
            table.storage.table_id = new_uuid().unwrap();
            memory.create_table(&mut session.write(), &table).unwrap();
            table
        })
        .collect();
    (
        session,
        CatalogSnapshot::single(DatabaseId::DEFAULT, tables),
    )
}

/** Append typed rows through the same statement hooks an INSERT uses. */
pub fn seed(
    session: &mut StorageSession,
    catalog: &CatalogSnapshot,
    name: &str,
    rows: impl IntoIterator<Item = Row>,
) {
    session.pin_snapshot();
    {
        let table = catalog.table(name).unwrap().unwrap();
        let target = session
            .writable(catalog, DatabaseId::DEFAULT, table)
            .unwrap();
        for row in rows {
            target.append(session.read(), row).unwrap();
        }
    }
    session.finish_statement().unwrap();
    session.unpin_snapshot();
    session.end_statement();
}

/** Execute a hand-built plan, drain it, and publish or abort its Memory statement. */
pub fn execute(
    session: &mut StorageSession,
    catalog: &dyn Catalog,
    plan: &coordinator_plan::Plan,
    runtime: &mut Runtime,
) -> Result<Vec<Row>> {
    session.pin_snapshot();
    let result = (|| {
        let mut executor = StreamingExecutor;
        let mut cursor = executor.execute(plan, catalog, StorageSet { session })?;
        let mut rows = Vec::new();
        while let Some(row) = cursor.next_row(runtime)? {
            rows.push(row);
        }
        Ok::<_, Error>(rows)
    })();
    let result = match result {
        Ok(rows) => session.finish_statement().map(|()| rows),
        Err(error) => {
            session.abort_statement();
            Err(error)
        }
    };
    session.unpin_snapshot();
    session.end_statement();
    result
}

/** Read a table through the engine's scan contract. */
pub fn scan(session: &mut StorageSession, catalog: &CatalogSnapshot, name: &str) -> Vec<Row> {
    session.pin_snapshot();
    let rows = {
        let table = catalog.table(name).unwrap().unwrap();
        let opened = session.table(catalog, DatabaseId::DEFAULT, table).unwrap();
        let mut cursor = opened.scan(session.read(), &Default::default()).unwrap();
        let mut rows = Vec::new();
        while let Some(row) = cursor.next_row().unwrap() {
            rows.push(row);
        }
        rows
    };
    session.unpin_snapshot();
    session.end_statement();
    rows
}

/** Add another real MemoryStore table to an existing test catalog. */
pub fn create_table(session: &StorageSession, catalog: &mut CatalogSnapshot, sql: &str) {
    let statement = parse(sql).unwrap().statements.remove(0);
    let Statement::CreateTable(create) = statement else {
        panic!("expected CREATE TABLE")
    };
    let inference = QueryPlanner::new().column_type_inference();
    let mut table = table_def_from_ast(&create, Some(&*inference)).unwrap();
    table.storage = session
        .registry()
        .bind(
            &table,
            create.storage.as_ref(),
            BindPurpose::Create {
                needs: required_capabilities(&create),
            },
        )
        .unwrap();
    table.storage.table_id = new_uuid().unwrap();
    session
        .registry()
        .engine_of(&table.storage)
        .unwrap()
        .create_table(&mut session.write(), &table)
        .unwrap();
    let mut tables: Vec<_> = catalog.tables().unwrap().into_iter().cloned().collect();
    tables.push(table);
    *catalog = CatalogSnapshot::single(DatabaseId::DEFAULT, tables);
}
