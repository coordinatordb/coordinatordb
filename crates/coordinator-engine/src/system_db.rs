use coordinator_catalog::{Catalog, CatalogSnapshot};
use coordinator_sql::{DropKind, QualifiedName, Statement, SystemAction};
use coordinator_system::{DATABASE, SystemWrite, lookup, read_only_database, write_refusal};
use coordinator_types::{DatabaseId, Error, ErrorCode, Result};

/**
 * What the `system` database makes of the DDL statement `stmt`.
 *
 * # Returns
 *
 * * `None` - `stmt` does not name the `system` database; it runs as usual.
 * * `Some(Ok(()))` - `stmt` does nothing there and succeeds: `CREATE
 *   TABLE|VIEW IF NOT EXISTS` of a name a system table has, `DROP ... IF EXISTS` of an
 *   object `system` does not have, or `SYSTEM {STOP | START} MERGES` of a system table
 *   (which has no merges).
 * * `Some(Err(_))` - `stmt` is refused (see Errors).
 *
 * # Errors
 *
 * * `READ_ONLY` - a write to a built-in system table, with the engine's text
 *   ([`write_refusal`]), or `Database system is read-only` for a dropped built-in.
 * * `UNKNOWN_TABLE` `Unknown table system.<name>` - the statement names a table the
 *   `system` database does not have.
 * * `UNKNOWN_VIEW` / `UNKNOWN_INDEX` - the built-in is not an object of that kind.
 *
 * # Examples
 *
 * ```ignore
 * let ast = coordinator_sql::parse("ALTER TABLE system.data_parts ADD COLUMN q UInt8")?;
 * let refused = system_ddl(&ast.statements[0], &snapshot).unwrap().unwrap_err();
 * assert_eq!(refused.message(), "Alter of type 'ADD_COLUMN' is not supported by storage SystemParts");
 * ```
 */
pub(crate) fn system_ddl(stmt: &Statement, catalog: &CatalogSnapshot) -> Option<Result<()>> {
    let system_target = |name: &QualifiedName| match name.schema.as_deref() {
        Some(database) => database == DATABASE,
        None => catalog.current_database() == DatabaseId::SYSTEM,
    };
    let in_system = |name: &QualifiedName| {
        system_target(name) && (name.schema.is_some() || !catalog.owns_temporary_name(&name.name))
    };
    let refused = |name: &QualifiedName, write| Some(Err(write_refusal(&name.name, write)));
    // Catalog object names within a database are ASCII-case-insensitive, so object-creation
    // and rename guards match built-in system table names case-insensitively to prevent
    // case-variant objects (e.g. `system.TABLE_CATALOG`) from shadowing built-ins.
    let has_builtin_ci = |name: &str| {
        lookup(name).is_some()
            || (name.bytes().any(|b| b.is_ascii_uppercase())
                && lookup(&name.to_ascii_lowercase()).is_some())
    };
    // `CREATE ... IF NOT EXISTS` of a name a system table has finds it there: nothing to do.
    let exists_ci =
        |if_not_exists: bool, name: &QualifiedName| if_not_exists && has_builtin_ci(&name.name);
    match stmt {
        Statement::Truncate { table, .. } if in_system(table) && lookup(&table.name).is_some() => {
            refused(table, SystemWrite::Alter("TRUNCATE"))
        }
        Statement::Update(update)
            if in_system(&update.table) && lookup(&update.table.name).is_some() =>
        {
            refused(&update.table, SystemWrite::Alter("UPDATE"))
        }
        Statement::Delete(delete)
            if in_system(&delete.table) && lookup(&delete.table.name).is_some() =>
        {
            refused(&delete.table, SystemWrite::Delete)
        }
        Statement::Merge(merge)
            if in_system(&merge.target) && lookup(&merge.target.name).is_some() =>
        {
            refused(&merge.target, SystemWrite::Alter("MERGE"))
        }
        Statement::CreateTable(ct)
            if !ct.temp && system_target(&ct.name) && exists_ci(ct.if_not_exists, &ct.name) =>
        {
            Some(Ok(()))
        }
        Statement::CreateView(cv)
            if !cv.temp && system_target(&cv.name) && exists_ci(cv.if_not_exists, &cv.name) =>
        {
            Some(Ok(()))
        }
        Statement::CreateMaterializedView(mv)
            if system_target(&mv.name) && exists_ci(mv.if_not_exists, &mv.name) =>
        {
            Some(Ok(()))
        }
        Statement::CreateDictionary(cd)
            if system_target(&cd.name) && exists_ci(cd.if_not_exists, &cd.name) =>
        {
            Some(Ok(()))
        }
        Statement::CreateTable(ct)
            if !ct.temp && system_target(&ct.name) && has_builtin_ci(&ct.name.name) =>
        {
            Some(Err(Error::new(
                ErrorCode::ObjectAlreadyExists,
                "System table already exists",
            )))
        }
        Statement::CreateView(cv)
            if !cv.temp && system_target(&cv.name) && has_builtin_ci(&cv.name.name) =>
        {
            Some(Err(Error::new(
                ErrorCode::ObjectAlreadyExists,
                "System table already exists",
            )))
        }
        Statement::CreateMaterializedView(mv)
            if system_target(&mv.name) && has_builtin_ci(&mv.name.name) =>
        {
            Some(Err(Error::new(
                ErrorCode::ObjectAlreadyExists,
                "System table already exists",
            )))
        }
        Statement::CreateDictionary(cd)
            if system_target(&cd.name) && has_builtin_ci(&cd.name.name) =>
        {
            Some(Err(Error::new(
                ErrorCode::ObjectAlreadyExists,
                "System table already exists",
            )))
        }
        Statement::RefreshMaterializedView(rmv)
            if in_system(&rmv.name) && lookup(&rmv.name.name).is_some() =>
        {
            refused(&rmv.name, SystemWrite::Alter("REFRESH"))
        }
        Statement::CreateSequence(cs)
            if !cs.temp && system_target(&cs.name) && exists_ci(cs.if_not_exists, &cs.name) =>
        {
            Some(Ok(()))
        }
        Statement::CreateSequence(cs)
            if !cs.temp && system_target(&cs.name) && has_builtin_ci(&cs.name.name) =>
        {
            Some(Err(Error::new(
                ErrorCode::ObjectAlreadyExists,
                "System table already exists",
            )))
        }
        // An index lives in its table's database, so `system.i` would index a system table.
        Statement::CreateIndex(ci) if in_system(&ci.table) && lookup(&ci.table.name).is_some() => {
            Some(Err(write_refusal(
                &ci.table.name,
                SystemWrite::Alter("ADD_INDEX"),
            )))
        }
        Statement::RenameTable { from, .. } if in_system(from) && lookup(&from.name).is_some() => {
            refused(from, SystemWrite::Rename)
        }
        Statement::RenameTable { to, .. } if system_target(to) && has_builtin_ci(&to.name) => {
            Some(Err(Error::new(
                ErrorCode::ObjectAlreadyExists,
                "System table already exists",
            )))
        }
        Statement::CreateTrigger(ct) if in_system(&ct.table) => Some(Err(read_only_database())),
        Statement::CreateProcedure(cp) if in_system(&cp.name) => Some(Err(read_only_database())),
        Statement::Drop(drop)
            if drop.kind == DropKind::Index
                && let Some(table) = &drop.table
                && in_system(table)
                && lookup(&table.name).is_some() =>
        {
            refused(table, SystemWrite::Alter("DROP_INDEX"))
        }
        Statement::Drop(drop)
            if !drop.temporary
                && !matches!(drop.kind, DropKind::Index | DropKind::Function)
                && in_system(&drop.name)
                && lookup(&drop.name.name).is_some() =>
        {
            let name = &drop.name.name;
            let missing =
                |code, kind: &str| Error::new(code, format!("no such {kind}: {DATABASE}.{name}"));
            match drop.kind {
                DropKind::Table if lookup(name).is_some() => Some(Err(read_only_database())),
                _ if drop.if_exists => Some(Ok(())),
                DropKind::Table => Some(Err(missing(ErrorCode::UnknownTable, "table"))),
                DropKind::View => Some(Err(missing(ErrorCode::UnknownView, "view"))),
                DropKind::MaterializedView => {
                    Some(Err(missing(ErrorCode::UnknownView, "materialized view")))
                }
                DropKind::Index => Some(Err(missing(ErrorCode::UnknownIndex, "index"))),
                DropKind::Dictionary => {
                    Some(Err(missing(ErrorCode::UnknownDictionary, "dictionary")))
                }
                DropKind::Sequence => Some(Err(missing(ErrorCode::UnknownTable, "sequence"))),
                DropKind::Trigger => Some(Err(missing(ErrorCode::UnknownTable, "trigger"))),
                DropKind::Procedure => Some(Err(missing(ErrorCode::UnknownFunction, "procedure"))),
                DropKind::Function => None,
            }
        }
        Statement::AlterTable(at) if in_system(&at.name) && lookup(&at.name.name).is_some() => {
            // The first command is the one a storage refuses.
            let write = match at.commands.first() {
                Some(command) if command.changes_rows() => SystemWrite::Mutation,
                Some(command) => SystemWrite::Alter(command.kind()),
                None => return None,
            };
            refused(&at.name, write)
        }
        Statement::Optimize { table, .. } if in_system(table) && lookup(&table.name).is_some() => {
            refused(table, SystemWrite::Optimize)
        }
        Statement::System {
            action: SystemAction::StopMerges | SystemAction::StartMerges,
            table: Some(table),
        } if in_system(table) && lookup(&table.name).is_some() => Some(Ok(())),
        Statement::Backup(backup) => match &backup.target {
            coordinator_sql::BackupTarget::Table { name, .. } if in_system(name) => {
                Some(Err(read_only_database()))
            }
            coordinator_sql::BackupTarget::Database { name }
                if name.eq_ignore_ascii_case(DATABASE) =>
            {
                Some(Err(read_only_database()))
            }
            _ => None,
        },
        Statement::Restore(restore) => match &restore.target {
            coordinator_sql::RestoreTarget::Table { name, target, .. }
                if system_target(target.as_ref().unwrap_or(name)) =>
            {
                Some(Err(read_only_database()))
            }
            coordinator_sql::RestoreTarget::Database { name, target }
                if target
                    .as_deref()
                    .unwrap_or(name)
                    .eq_ignore_ascii_case(DATABASE) =>
            {
                Some(Err(read_only_database()))
            }
            _ => None,
        },
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::system_ddl;
    use coordinator_catalog::CatalogSnapshot;
    use coordinator_sql::parse;
    use coordinator_types::{DatabaseId, ErrorCode};

    fn parse_one(sql: &str) -> coordinator_sql::Statement {
        parse(sql)
            .unwrap_or_else(|e| panic!("failed to parse `{sql}`: {e}"))
            .statements
            .pop()
            .expect("one statement")
    }

    fn snapshot() -> CatalogSnapshot {
        CatalogSnapshot::single(DatabaseId::DEFAULT, Vec::new())
    }

    #[test]
    fn non_merge_system_actions_on_builtin_tables_are_not_swallowed() {
        let snap = snapshot();
        for sql in [
            "SYSTEM STOP MERGES system.data_parts",
            "SYSTEM START MERGES system.data_parts",
        ] {
            let outcome = system_ddl(&parse_one(sql), &snap);
            assert!(matches!(outcome, Some(Ok(()))), "expected Ok for `{sql}`");
        }
        for sql in [
            "SYSTEM FLUSH LOGS system.table_catalog",
            "SYSTEM PAUSE REFRESH system.table_catalog",
            "SYSTEM RESUME REFRESH system.table_catalog",
            "SYSTEM FLUSH ASYNC INSERT QUEUE system.async_inserts",
        ] {
            assert!(
                system_ddl(&parse_one(sql), &snap).is_none(),
                "must not short-circuit `{sql}` before authorization and validation"
            );
        }
    }

    #[test]
    fn case_variant_and_dictionary_ddl_cannot_shadow_builtin_system_tables() {
        let snap = snapshot();
        for sql in [
            "CREATE TABLE system.TABLE_CATALOG (id Int64) ENGINE = MemoryStore",
            "CREATE VIEW system.Users AS SELECT 1",
            "CREATE MATERIALIZED VIEW system.Data_Parts AS SELECT 1",
            "CREATE SEQUENCE system.Errors",
            "CREATE DICTIONARY system.table_catalog SOURCE default.t KEY (id)",
            "CREATE DICTIONARY system.TABLE_CATALOG SOURCE default.t KEY (id)",
            "RENAME TABLE default.t TO system.TABLE_CATALOG",
        ] {
            let err = system_ddl(&parse_one(sql), &snap)
                .unwrap_or_else(|| panic!("expected refusal for `{sql}`"))
                .unwrap_err();
            assert_eq!(err.error_code(), ErrorCode::ObjectAlreadyExists, "{sql}");
        }
        for sql in [
            "CREATE TABLE IF NOT EXISTS system.TABLE_CATALOG (id Int64) ENGINE = MemoryStore",
            "CREATE DICTIONARY IF NOT EXISTS system.table_catalog SOURCE default.t KEY (id)",
        ] {
            assert!(
                matches!(system_ddl(&parse_one(sql), &snap), Some(Ok(()))),
                "expected IF NOT EXISTS no-op for `{sql}`"
            );
        }
    }

    #[test]
    fn create_trigger_on_any_system_table_returns_read_only() {
        let snap = snapshot();
        for sql in [
            "CREATE TRIGGER tr1 AFTER INSERT ON system.table_catalog FOR EACH ROW EXECUTE RETURN",
            "CREATE TRIGGER tr2 AFTER INSERT ON system.query_log FOR EACH ROW EXECUTE RETURN",
        ] {
            let err = system_ddl(&parse_one(sql), &snap)
                .unwrap_or_else(|| panic!("expected refusal for `{sql}`"))
                .unwrap_err();
            assert_eq!(err.error_code(), ErrorCode::ReadOnly, "{sql}");
        }
    }
}
