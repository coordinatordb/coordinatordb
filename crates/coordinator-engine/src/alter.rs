/*! Row and column mutations, compiled against the statement catalog snapshot. */
use std::sync::Arc;

use coordinator_catalog::{Capability, Catalog, ColumnChange, TableDef};
use coordinator_exec::compile_data_commands;
use coordinator_sql::{
    AlterCommand, AlterTable, Delete, Expr, KillMode, PartitionTarget, QualifiedName, Statement,
    Update, format_alter_command, format_expr, parse,
};
use coordinator_storage::{
    ColumnCommand, DataProgram, MutationBody, NewMutation, PartitionCompilerSlot, StorageSet,
    StorageTable, TtlCompilerSlot,
};
use coordinator_types::{
    CastMode, Caster, DataType, DatabaseId, Error, ErrorCode, QueryParams, QueryResult, Result,
    Value,
};

use crate::engine::SqlEngine;

/** `DEPENDENT_OBJECTS_EXIST`: a column an unfinished mutation reads or changes cannot go. */
fn affected_by_mutation(verb: &str, column: &str, mutation_id: &str) -> Error {
    Error::new(
        ErrorCode::DependentObjectsExist,
        format!(
            "Cannot {verb} column {column} because it's affected by mutation with ID '{mutation_id}' which is not finished yet. \
             Wait this mutation, or KILL it with command \"KILL MUTATION WHERE mutation_id = '{mutation_id}'\"."
        ),
    )
}

/** What a change of columns asks of the parts, as the table takes it. */
fn column_commands(changes: &[ColumnChange]) -> Vec<ColumnCommand> {
    changes
        .iter()
        .map(|change| match change {
            ColumnChange::DropIndex(id) => ColumnCommand::DropIndex(*id),
            ColumnChange::BuildIndex(id) => ColumnCommand::BuildIndex(*id),
            ColumnChange::Drop(name) => ColumnCommand::Drop(name.clone()),
            ColumnChange::Rename { from, to } => ColumnCommand::Rename {
                from: from.clone(),
                to: to.clone(),
            },
            ColumnChange::Modify { name, ty } => ColumnCommand::Modify {
                name: name.clone(),
                ty: ty.clone(),
            },
        })
        .collect()
}

impl SqlEngine {
    /**
     * The table `name` in database `db` as the catalog holds it now.
     *
     * # Errors
     *
     * `UNKNOWN_TABLE` `Unknown table X` when it is gone; the catalog's errors.
     */
    fn table_now(&self, db: DatabaseId, name: &QualifiedName) -> Result<TableDef> {
        match self.snapshot.table_in(db, &name.name)? {
            Some(def) => Ok(def.clone()),
            None => Err(Error::new(
                ErrorCode::UnknownTable,
                format!("Unknown table {}", name.name),
            )),
        }
    }

    /**
     * Refuse `at` when it names a view, reporting its first command. Renaming a view
     * is handled by the catalog.
     *
     * # Errors
     *
     * * `UNSUPPORTED_FEATURE` `Table engine View doesn't support mutations.` or
     *   `Alter of type 'X' is not supported by storage View.`
     * * The catalog's errors.
     */
    pub(crate) fn refuse_view_alter(&self, db: DatabaseId, at: &AlterTable) -> Result<()> {
        let catalog = &self.snapshot;
        let is_view = catalog.view_in(db, &at.name.name)?.is_some();
        let is_mv = catalog.materialized_view_in(db, &at.name.name)?.is_some();
        if catalog.table_in(db, &at.name.name)?.is_some() || (!is_view && !is_mv) {
            return Ok(());
        }
        let engine = if is_mv { "MaterializedView" } else { "View" };
        let message = match at.commands.first() {
            None => return Ok(()),
            Some(command) if command.changes_rows() => {
                format!("Table engine {engine} doesn't support mutations.")
            }
            Some(command) => format!(
                "Alter of type '{}' is not supported by storage {engine}.",
                command.kind()
            ),
        };
        Err(Error::new(ErrorCode::UnsupportedFeature, message))
    }

    /**
     * Run `ALTER TABLE` on a table that changes through mutations, batch by batch (see the
     * [module documentation](self)).
     *
     * # Errors
     *
     * Those of the batches' commands, once a batch before it has taken effect. A batch of rows
     * and of columns fail as [`alter_rows`](SqlEngine::alter_rows) and
     * [`alter_columns`](SqlEngine::alter_columns) say.
     */
    pub(crate) fn exec_alter(&mut self, db: DatabaseId, at: &AlterTable) -> Result<()> {
        self.exec_alter_with_params(db, at, &QueryParams::empty())
    }

    pub(crate) fn exec_alter_with_params(
        &mut self,
        db: DatabaseId,
        at: &AlterTable,
        params: &QueryParams,
    ) -> Result<()> {
        let initial = self.table_now(db, &at.name)?;
        if db != DatabaseId::TEMPORARY && db != DatabaseId::SYSTEM {
            let db_name = self
                .snapshot
                .database(db)
                .map(|d| d.name.as_str())
                .unwrap_or(&self.current_name);
            if at.commands.iter().any(alter_command_bypasses_rls)
                && self
                    .statement_access()
                    .has_row_policies(db_name, &initial.name)
            {
                return Err(Error::new(
                    ErrorCode::RowPolicyViolation,
                    format!(
                        "ALTER TABLE data, partition, TTL, or column mutations are not permitted on table '{}' while row-level security policies apply",
                        initial.name
                    ),
                ));
            }
            self.flush_async_insert_table_barrier(initial.storage.table_id)?;
        }
        let mut first = true;
        let index_maintenance = |command: &AlterCommand| {
            matches!(
                command,
                AlterCommand::RealizeIndex { .. }
                    | AlterCommand::ClearIndex { .. }
                    | AlterCommand::RealizeProjection { .. }
            )
        };
        let trigger_toggle = |command: &AlterCommand| {
            matches!(
                command,
                AlterCommand::EnableTrigger { .. } | AlterCommand::DisableTrigger { .. }
            )
        };
        for batch in at.commands.chunk_by(|a, b| {
            !index_maintenance(a)
                && !index_maintenance(b)
                && !trigger_toggle(a)
                && !trigger_toggle(b)
                && !a.is_partition_command()
                && !b.is_partition_command()
                && a.changes_rows() == b.changes_rows()
        }) {
            // The batch before let its snapshot go when it waited.
            if !first {
                self.begin_statement_read()?;
            }
            if trigger_toggle(&batch[0]) {
                let (name, enabled) = match &batch[0] {
                    AlterCommand::EnableTrigger { name } => (name.as_deref(), true),
                    AlterCommand::DisableTrigger { name } => (name.as_deref(), false),
                    _ => unreachable!(),
                };
                if db == DatabaseId::TEMPORARY {
                    self.temporary
                        .set_triggers_enabled(&at.name.name, name, enabled)?;
                } else if let Some(overlay) = self.tx.overlay_mut() {
                    self.catalog.stage_set_triggers_enabled(
                        overlay,
                        db,
                        &at.name.name,
                        name,
                        enabled,
                    )?;
                } else {
                    self.catalog
                        .set_triggers_enabled(db, &at.name.name, name, enabled)?;
                }
                self.refresh_snapshot();
                self.sync_tx_registry();
            } else if batch[0].is_partition_command() {
                self.alter_partition(db, at, &batch[0], params)?;
            } else if batch[0].changes_rows() {
                self.alter_rows(db, at, &initial, !first, batch, params)?;
            } else {
                self.alter_columns(db, at, batch, self.rt.query_settings().wait_for_alter)?;
            }
            first = false;
        }
        Ok(())
    }

    /**
     * Resolve a SQL `PARTITION <expr>` or `PARTITION ID '<id>'` target into the storage engine's
     * canonical `partition_id`.
     */
    pub(crate) fn resolve_partition_target(
        &self,
        def: &TableDef,
        opened: &dyn StorageTable,
        target: &PartitionTarget,
        params: &QueryParams,
    ) -> Result<String> {
        def.require(Capability::Partitioning)?;
        match target {
            PartitionTarget::Id(id) => Ok(id.clone()),
            PartitionTarget::Expr(expr) => {
                let mut owned;
                let expr_ref = if params.is_empty() {
                    expr
                } else {
                    owned = expr.clone();
                    crate::prepared::substitute_expr(&mut owned, params)?;
                    &owned
                };
                let values = self
                    .session
                    .files()
                    .caches()
                    .get::<PartitionCompilerSlot>()
                    .eval_target(def, expr_ref)?;
                opened.format_partition_id(&values)
            }
        }
    }

    /** Execute a single synchronous partition maintenance command on `at.name`. */
    fn alter_partition(
        &mut self,
        db: DatabaseId,
        at: &AlterTable,
        command: &AlterCommand,
        params: &QueryParams,
    ) -> Result<()> {
        let def = self.table_now(db, &at.name)?;
        def.require(Capability::Partitioning)?;
        if db != DatabaseId::TEMPORARY
            && db != DatabaseId::SYSTEM
            && matches!(
                command,
                AlterCommand::DropPartition { .. }
                    | AlterCommand::DetachPartition { .. }
                    | AlterCommand::AttachPartition { .. }
                    | AlterCommand::AttachPart { .. }
            )
        {
            let db_name = self
                .snapshot
                .database(db)
                .map(|d| d.name.as_str())
                .unwrap_or(&self.current_name);
            if self.statement_access().has_row_policies(db_name, &def.name) {
                return Err(Error::new(
                    ErrorCode::RowPolicyViolation,
                    format!(
                        "ALTER TABLE partition commands are not permitted on table '{}' while row-level security policies apply",
                        def.name
                    ),
                ));
            }
        }
        let table_id = def.storage.table_id;
        let opened = self.session.table(&self.snapshot, db, &def)?;
        crate::background::cancel_table_maintenance(&self.session, table_id);
        let outcome = match command {
            AlterCommand::DropPartition { partition } => {
                let pid = self.resolve_partition_target(&def, opened, partition, params)?;
                opened.drop_partition(self.session.read(), &pid)
            }
            AlterCommand::DetachPartition { partition } => {
                let pid = self.resolve_partition_target(&def, opened, partition, params)?;
                opened.detach_partition(self.session.read(), &pid)
            }
            AlterCommand::AttachPartition { partition } => {
                let pid = self.resolve_partition_target(&def, opened, partition, params)?;
                opened.attach_partition(self.session.read(), &pid)
            }
            AlterCommand::AttachPart { name } => opened.attach_part(self.session.read(), name),
            AlterCommand::MovePartition {
                partition,
                destination,
            } => {
                let pid = self.resolve_partition_target(&def, opened, partition, params)?;
                opened.move_partition(self.session.read(), &pid, destination)
            }
            _ => unreachable!("non-partition command routed to alter_partition"),
        };
        self.session.queue_maintenance(table_id);
        outcome
    }

    /**
     * Run one batch of commands that change rows: compile them, run their subqueries, and hand
     * them to the table. the engine validates the commands of a statement against the columns it
     * began with, so when an earlier batch changed the columns (`later`) they must make sense
     * against `initial` as well as against the columns now.
     *
     * # Errors
     *
     * The errors of [`QueryPlanner::mutation`](coordinator_plan::QueryPlanner::mutation) and of
     * [`compile_data_commands`], then those of the table taking and waiting for the mutation.
     */
    fn alter_rows(
        &mut self,
        db: DatabaseId,
        at: &AlterTable,
        initial: &TableDef,
        later: bool,
        commands: &[AlterCommand],
        params: &QueryParams,
    ) -> Result<()> {
        if let [
            command @ (AlterCommand::RealizeIndex { name, if_exists }
            | AlterCommand::ClearIndex { name, if_exists }
            | AlterCommand::RealizeProjection { name, if_exists }),
        ] = commands
        {
            let def = self.table_now(db, &at.name)?;
            let (id, code, label) = if matches!(command, AlterCommand::RealizeProjection { .. }) {
                def.require(Capability::Projection)?;
                (
                    def.projections()
                        .iter()
                        .find(|p| p.name.eq_ignore_ascii_case(name))
                        .map(|p| p.id),
                    ErrorCode::UnknownProjection,
                    "Projection",
                )
            } else {
                def.require(Capability::DataSkippingIndex)?;
                (
                    def.skipping_indexes()
                        .iter()
                        .find(|i| i.name.eq_ignore_ascii_case(name))
                        .map(|i| i.id),
                    ErrorCode::UnknownIndex,
                    "Index",
                )
            };
            let Some(id) = id else {
                return if *if_exists {
                    Ok(())
                } else {
                    Err(Error::new(code, format!("{label} {name} does not exist")))
                };
            };
            let materialize = !matches!(command, AlterCommand::ClearIndex { .. });
            let mutation = NewMutation {
                commands: vec![format_alter_command(command)],
                body: MutationBody::Index { id, materialize },
                catalog_version: None,
            };
            return self.submit_mutation(
                db,
                &def,
                mutation,
                self.rt.query_settings().wait_for_mutations,
            );
        }
        if commands
            .iter()
            .any(|command| matches!(command, AlterCommand::RealizeTtl))
        {
            if commands.len() != 1 {
                return Err(Error::new(
                    ErrorCode::UnsupportedFeature,
                    "REALIZE TTL cannot be combined with row mutations",
                ));
            }
            let def = self.table_now(db, &at.name)?;
            def.require(Capability::Ttl)?;
            let program = self
                .session
                .files()
                .caches()
                .get::<TtlCompilerSlot>()
                .compile(&def)?;
            let sync = self.rt.query_settings().wait_for_mutations;
            return self.submit_mutation(
                db,
                &def,
                NewMutation {
                    commands: vec![format_alter_command(&AlterCommand::RealizeTtl)],
                    body: MutationBody::Ttl(program),
                    catalog_version: None,
                },
                sync,
            );
        }
        if later {
            let catalog = self.snapshot.clone();
            self.planner.mutation_with_access_and_params(
                &catalog,
                db,
                initial,
                commands,
                self.statement_access(),
                params,
            )?;
        }
        let def = self.table_now(db, &at.name)?;
        let program = self.compile_commands(db, &def, commands, params)?;
        if self.tx.is_active() {
            return self.stage_tx_data_mutation(db, &def, &program);
        }
        let texts = commands.iter().map(format_alter_command).collect();
        let sync = self.rt.query_settings().wait_for_mutations;
        self.submit_mutation(
            db,
            &def,
            NewMutation {
                commands: texts,
                body: MutationBody::Data(Arc::new(program)),
                catalog_version: None,
            },
            sync,
        )
    }

    /**
     * Compile `commands`, which change rows of `def`, and run their subqueries once.
     *
     * # Errors
     *
     * As [`alter_rows`](SqlEngine::alter_rows).
     */
    fn compile_commands(
        &mut self,
        db: DatabaseId,
        def: &TableDef,
        commands: &[AlterCommand],
        params: &QueryParams,
    ) -> Result<DataProgram> {
        let catalog = self.snapshot.clone();
        let plan = self.planner.mutation_with_access_and_params(
            &catalog,
            db,
            def,
            commands,
            self.statement_access(),
            params,
        )?;
        let storage = StorageSet {
            session: &self.session,
        };
        let commands = compile_data_commands(&plan, &catalog, storage, &mut self.rt)?;
        Ok(DataProgram {
            current_database: self.rt.current_database().into(),
            def: Arc::new(def.clone()),
            commands,
        })
    }

    /**
     * Hand `mutation`, which goes with nothing else, to the table `def`, and wait for it when
     * `sync` says to.
     *
     * # Errors
     *
     * The errors of [`StorageTable::add_mutation`] and of
     * [`wait`](SqlEngine::start_and_wait).
     */
    fn submit_mutation(
        &mut self,
        db: DatabaseId,
        def: &TableDef,
        mutation: NewMutation,
        sync: u64,
    ) -> Result<()> {
        let version = {
            let table = self.session.writable(&self.snapshot, db, def)?;
            // A file's rename may commit the mutation before a directory-sync error is
            // returned. settle_statement also runs on errors and must schedule that work.
            self.session.queue_maintenance(def.storage.table_id);
            let version = table.add_mutation(self.session.read(), mutation, None)?;
            table.commit_mutation(self.session.read(), version)?;
            version
        };
        self.session.finish_statement()?;
        self.session.queue_maintenance(def.storage.table_id);
        self.settle_maintenance();
        if sync == 0 || version == 0 {
            return Ok(());
        }
        let table = self.session.reopen(&self.snapshot, db, def)?;
        table.wait_mutation(self.session.read(), version)
    }

    /**
     * Have the table's maintenance take up what a statement gave it, let the statement's
     * snapshot go, and wait for mutation `version` when `sync` says to. A table that applied
     * its mutation already gave it the number 0.
     *
     * # Errors
     *
     * The errors of [`StorageTable::wait_mutation`]: `UNFINISHED` when the mutation failed or
     * was killed, `UNKNOWN_TABLE` when the table went.
     */
    fn start_and_wait(
        &mut self,
        _db: DatabaseId,
        table_id: u128,
        table: &dyn StorageTable,
        version: u64,
        sync: u64,
    ) -> Result<()> {
        self.session.queue_maintenance(table_id);
        self.settle_maintenance();

        if sync == 0 || version == 0 {
            return Ok(());
        }
        table.wait_mutation(self.session.read(), version)
    }

    /**
     * Run one batch of commands that change columns, in the engine's order: check them, wait
     * for the mutations they must not overtake, write the mutation's file, change the catalog,
     * and only then let the mutation run.
     *
     * `RENAME COLUMN` waits for every mutation before it, and any change of columns for a
     * rename not finished: a part must know which of two names a column has. A change of
     * settings alone waits for nothing.
     *
     * # Errors
     *
     * * The errors of [`plan_column_commands`](coordinator_catalog::AtomicCatalog::plan_column_commands).
     * * `DEPENDENT_OBJECTS_EXIST` - a `DROP` or a `RENAME` of a column an unfinished mutation
     *   reads or changes.
     * * The errors of binding the expressions of the new definition.
     * * `CANNOT_CONVERT_TYPE` - a `MODIFY COLUMN` to a type the old one has no conversion to.
     * * `UNFINISHED` - a mutation waited for failed; nothing changes then.
     * * The begin's and the commit's errors, and those of the table taking the mutation.
     */
    pub(crate) fn alter_columns(
        &mut self,
        db: DatabaseId,
        at: &AlterTable,
        commands: &[AlterCommand],
        sync: u64,
    ) -> Result<()> {
        if self.tx.is_active() {
            if db == DatabaseId::TEMPORARY {
                return Err(Error::new(
                    ErrorCode::UnsupportedFeature,
                    "ALTER TABLE on a TEMPORARY table is not supported inside an active transaction",
                ));
            }
            return self.alter_columns_tx(db, at, commands);
        }
        loop {
            self.refresh_snapshot();
            if self.alter_columns_attempt(db, at, commands, sync)? {
                return Ok(());
            }
        }
    }

    /** Stage a column/index/projection/TTL/setting `ALTER TABLE` privately inside a transaction. */
    fn alter_columns_tx(
        &mut self,
        db: DatabaseId,
        at: &AlterTable,
        commands: &[AlterCommand],
    ) -> Result<()> {
        self.refresh_snapshot();
        let before = self.table_now(db, &at.name)?;
        if commands.iter().any(|command| {
            matches!(
                command,
                AlterCommand::AddIndex { .. } | AlterCommand::DropIndex { .. }
            )
        }) {
            before.require(Capability::DataSkippingIndex)?;
        }
        if commands.iter().any(|command| {
            matches!(
                command,
                AlterCommand::AddProjection { .. } | AlterCommand::DropProjection { .. }
            )
        }) {
            before.require(Capability::Projection)?;
        }
        let has_projection = |name: &str| {
            before
                .projections()
                .iter()
                .any(|p| p.name.eq_ignore_ascii_case(name))
        };
        let exists = |name: &str| {
            before
                .skipping_indexes()
                .iter()
                .any(|i| i.name.eq_ignore_ascii_case(name))
        };
        if commands.iter().all(|command| match command {
            AlterCommand::AddProjection {
                projection,
                if_not_exists,
            } => *if_not_exists && has_projection(&projection.name),
            AlterCommand::DropProjection { name, if_exists } => *if_exists && !has_projection(name),
            AlterCommand::AddIndex {
                index,
                if_not_exists,
            } => *if_not_exists && exists(&index.name),
            AlterCommand::DropIndex { name, if_exists } => *if_exists && !exists(name),
            _ => false,
        }) {
            return Ok(());
        }
        let plan = self.catalog.plan_column_commands_in_snapshot(
            &self.snapshot,
            db,
            &at.name.name,
            commands,
        )?;
        let validate_snap = self.snapshot.without_temporary();
        self.planner
            .computed_columns_in(&validate_snap, &plan.def)?;
        self.planner.ttl_in(&validate_snap, &plan.def)?;
        for change in &plan.changes {
            if let ColumnChange::Modify { name, ty } = change
                && let Some(old) = before.columns.iter().find(|c| c.name == *name)
            {
                Caster::new(&old.data_type, ty, CastMode::Cast)?;
            }
        }
        let is_tx_created = self
            .tx
            .overlay()
            .is_some_and(|o| o.is_tx_created_table(before.storage.table_id));
        if !is_tx_created && !plan.changes.is_empty() {
            let table = self.session.reopen(&self.snapshot, db, &before)?;
            let pending = table.pending_mutations(self.session.read())?;
            for change in &plan.changes {
                let (verb, column) = match change {
                    ColumnChange::Drop(name) => ("drop", name),
                    ColumnChange::Rename { from, .. } => ("rename", from),
                    ColumnChange::Modify { .. }
                    | ColumnChange::DropIndex(_)
                    | ColumnChange::BuildIndex(_) => continue,
                };
                if let Some(mutation) = pending.iter().find(|m| m.touches.contains(column)) {
                    return Err(affected_by_mutation(verb, column, &mutation.mutation_id));
                }
            }
        }
        let overlay = self.tx.overlay_mut().expect("active tx has overlay");
        let staged_plan = self
            .catalog
            .stage_alter_columns(overlay, db, &at.name.name, commands)?;
        self.session.tx_altered_table(&before, &staged_plan)?;
        self.refresh_snapshot();
        self.sync_tx_registry();
        Ok(())
    }
    fn alter_columns_attempt(
        &mut self,
        db: DatabaseId,
        at: &AlterTable,
        commands: &[AlterCommand],
        sync: u64,
    ) -> Result<bool> {
        let before = self.table_now(db, &at.name)?;
        let table_id = before.storage.table_id;
        if commands.iter().any(|command| {
            matches!(
                command,
                AlterCommand::AddIndex { .. } | AlterCommand::DropIndex { .. }
            )
        }) {
            before.require(Capability::DataSkippingIndex)?;
        }
        if commands.iter().any(|command| {
            matches!(
                command,
                AlterCommand::AddProjection { .. } | AlterCommand::DropProjection { .. }
            )
        }) {
            before.require(Capability::Projection)?;
        }
        let has_projection = |name: &str| {
            before
                .projections()
                .iter()
                .any(|p| p.name.eq_ignore_ascii_case(name))
        };
        let exists = |name: &str| {
            before
                .skipping_indexes()
                .iter()
                .any(|i| i.name.eq_ignore_ascii_case(name))
        };
        if commands.iter().all(|command| match command {
            AlterCommand::AddProjection {
                projection,
                if_not_exists,
            } => *if_not_exists && has_projection(&projection.name),
            AlterCommand::DropProjection { name, if_exists } => *if_exists && !has_projection(name),
            AlterCommand::AddIndex {
                index,
                if_not_exists,
            } => *if_not_exists && exists(&index.name),
            AlterCommand::DropIndex { name, if_exists } => *if_exists && !exists(name),
            _ => false,
        }) {
            return Ok(true);
        }
        let plan = if db == DatabaseId::TEMPORARY {
            self.temporary.plan_column_commands(
                &self.catalog,
                self.current,
                &at.name.name,
                commands,
            )?
        } else {
            self.catalog
                .plan_column_commands(db, &at.name.name, commands)?
        };
        // The checks of the new definition, so nothing is waited for what cannot be done.
        let validate_snap;
        let table_snap = if db == DatabaseId::TEMPORARY {
            &self.snapshot
        } else {
            validate_snap = self.snapshot.without_temporary();
            &validate_snap
        };
        self.planner.computed_columns_in(table_snap, &plan.def)?;
        self.planner.ttl_in(table_snap, &plan.def)?;
        for change in &plan.changes {
            if let ColumnChange::Modify { name, ty } = change
                && let Some(old) = before.columns.iter().find(|c| c.name == *name)
            {
                Caster::new(&old.data_type, ty, CastMode::Cast)?;
            }
        }
        self.registry
            .engine_of(&before.storage)?
            .before_column_change(&before);
        let table = self.session.reopen(&self.snapshot, db, &before)?;
        // A change of settings alone looks at no part: it may be what lets a table refused for
        // its broken parts load again.
        let pending = if plan.changes.is_empty() {
            Vec::new()
        } else {
            table.pending_mutations(self.session.read())?
        };
        for change in &plan.changes {
            let (verb, column) = match change {
                ColumnChange::Drop(name) => ("drop", name),
                ColumnChange::Rename { from, .. } => ("rename", from),
                ColumnChange::Modify { .. }
                | ColumnChange::DropIndex(_)
                | ColumnChange::BuildIndex(_) => continue,
            };
            if let Some(mutation) = pending.iter().find(|m| m.touches.contains(column)) {
                return Err(affected_by_mutation(verb, column, &mutation.mutation_id));
            }
        }
        let renames = plan
            .changes
            .iter()
            .any(|change| matches!(change, ColumnChange::Rename { .. }));
        let changes_columns = commands
            .iter()
            .any(|command| !matches!(command, AlterCommand::ModifySetting(_)));

        for mutation in &pending {
            if renames || (changes_columns && mutation.renames) {
                table.wait_mutation(self.session.read(), mutation.version)?;
            }
        }
        drop(plan);

        let expected = (before.storage.table_id, before.storage.metadata_revision);
        let mut retry = false;
        let mut version = 0;
        let mut handle: Option<Box<dyn StorageTable>> = None;
        let session = &self.session;
        let snapshot = &self.snapshot;
        // Waiting above holds no catalog lock. The callback validates the definition again
        // under the DDL lock and publishes the intent before the replacement metadata.
        let prepare =
            |before: &TableDef, plan: &coordinator_catalog::ColumnCommandsPlan| -> Result<()> {
                if (before.storage.table_id, before.storage.metadata_revision) != expected {
                    retry = true;
                    return Err(Error::internal(
                        "Retry column definition after concurrent DDL",
                    ));
                }
                let table = session.reopen(snapshot, db, before)?;
                session.queue_maintenance(before.storage.table_id);
                if !plan.changes.is_empty() {
                    let mutation = NewMutation {
                        commands: plan.texts.clone(),
                        body: MutationBody::Columns(column_commands(&plan.changes)),
                        catalog_version: (db != DatabaseId::TEMPORARY).then_some((
                            before.storage.metadata_revision,
                            plan.def.storage.metadata_revision,
                        )),
                    };
                    version = table.add_mutation(session.read(), mutation, Some(&plan.def))?;
                }
                handle = Some(table);
                Ok(())
            };
        let changed = if db == DatabaseId::TEMPORARY {
            self.temporary.alter_columns(
                &self.catalog,
                self.current,
                &at.name.name,
                commands,
                prepare,
            )
        } else {
            self.catalog
                .alter_columns(db, &at.name.name, commands, prepare)
        };
        self.refresh_snapshot();
        if retry {
            return Ok(false);
        }
        let Some(table) = handle else {
            return changed.map(|_| true);
        };
        if let Some(current) = self.snapshot.table_in(db, &at.name.name)? {
            table.schema_changed(current, &[])?;
        }
        let after = changed?;
        if before.storage.clause != after.storage.clause {
            table.settings_changed(&mut self.session.write(), &before, &after)?;
        }
        table.commit_mutation(self.session.read(), version)?;
        self.start_and_wait(db, table_id, &*table, version, sync)
            .map(|_| true)
    }

    /** Remove every row of `name` without changing its catalog definition. */
    pub(crate) fn exec_truncate(&mut self, name: &QualifiedName, if_exists: bool) -> Result<()> {
        let db = self.alter_target_db(name)?;
        let def = match self.table_now(db, name) {
            Ok(def) => def,
            Err(error)
                if if_exists
                    && error.error_code() == ErrorCode::UnknownTable
                    && self.snapshot.view_in(db, &name.name)?.is_none() =>
            {
                return Ok(());
            }
            Err(error) => return Err(error),
        };
        if db != DatabaseId::TEMPORARY && db != DatabaseId::SYSTEM {
            let db_name = self
                .snapshot
                .database(db)
                .map(|d| d.name.as_str())
                .unwrap_or(&self.current_name);
            if self.statement_access().has_row_policies(db_name, &def.name) {
                return Err(Error::new(
                    ErrorCode::RowPolicyViolation,
                    format!(
                        "TRUNCATE TABLE is not permitted on table '{}' while row-level security policies apply; use DELETE FROM instead",
                        def.name
                    ),
                ));
            }
            self.flush_async_insert_table_barrier(def.storage.table_id)?;
        }
        if self.tx.is_active() {
            self.note_tx_dml(db, &def);
            let table = self.session.reopen(&self.snapshot, db, &def)?;
            table.stage_truncate(self.session.read())?;
            self.sync_tx_registry();
            return Ok(());
        }
        let table = self.session.writable(&self.snapshot, db, &def)?;
        crate::background::cancel_table_maintenance(&self.session, def.storage.table_id);
        table.truncate(self.session.read())?;
        self.session.finish_statement()?;
        self.session.queue_maintenance(def.storage.table_id);
        Ok(())
    }

    /**
     * Run `UPDATE t SET ... WHERE ...` as a sparse patch mutation. The statement waits until
     * every affected part has its patch, so subsequent statements see the new values.
     *
     * # Errors
     *
     * `SYNTAX_ERROR` for `WITH`, `UPDATE_DELETE_NOT_SUPPORTED_BY_ENGINE` for an engine without
     * lightweight updates, and the errors of compiling and submitting the mutation.
     */
    pub(crate) fn exec_lightweight_update_with_params(
        &mut self,
        update: &Update,
        params: &QueryParams,
    ) -> Result<()> {
        if update.with.is_some() {
            return Err(Error::new(
                ErrorCode::SyntaxError,
                "UPDATE does not take WITH",
            ));
        }
        let db = self.alter_target_db(&update.table)?;
        let def = self.table_now(db, &update.table)?;
        if db != DatabaseId::TEMPORARY {
            self.flush_async_insert_table_barrier(def.storage.table_id)?;
        }
        if !def
            .storage
            .capabilities
            .contains(Capability::LightweightUpdate)
        {
            return Err(def
                .storage
                .refusal(Capability::LightweightUpdate, &def.name));
        }
        let Some(selection) = &update.selection else {
            return Err(Error::new(ErrorCode::SyntaxError, "UPDATE requires WHERE"));
        };
        let command = AlterCommand::Update {
            assignments: update.assignments.clone(),
            selection: selection.clone(),
            lightweight: true,
        };
        let commands = std::slice::from_ref(&command);
        let program = self.compile_commands(db, &def, commands, params)?;
        if self.tx.is_active() {
            return self.stage_tx_data_mutation(db, &def, &program);
        }
        self.submit_mutation(
            db,
            &def,
            NewMutation {
                commands: vec![format_alter_command(&command)],
                body: MutationBody::Data(Arc::new(program)),
                catalog_version: None,
            },
            2,
        )
    }

    /**
     * Run `DELETE FROM t WHERE e`: a mutation that only marks the rows removed
     * (`UPDATE _row_exists = 0 WHERE e`), waited for by `wait_for_deletes`.
     *
     * # Errors
     *
     * * `SYNTAX_ERROR` - a form the engine does not have: no `WHERE`, `RETURNING`, an alias, an
     *   index hint, or `WITH`.
     * * `UPDATE_DELETE_NOT_SUPPORTED_BY_ENGINE` - an engine without
     *   [`Capability::LightweightDelete`].
     * * As [`alter_rows`](SqlEngine::alter_rows).
     */
    pub(crate) fn exec_lightweight_delete_with_params(
        &mut self,
        delete: &Delete,
        params: &QueryParams,
    ) -> Result<()> {
        let db = self.alter_target_db(&delete.table)?;
        let form = |what: &str| {
            Error::new(
                ErrorCode::SyntaxError,
                format!("DELETE FROM does not take {what}"),
            )
        };
        if delete.with.is_some() {
            return Err(form("WITH"));
        }
        if delete.alias.is_some() {
            return Err(form("an alias"));
        }
        let Some(selection) = &delete.where_clause else {
            return Err(Error::new(
                ErrorCode::SyntaxError,
                "DELETE FROM requires WHERE",
            ));
        };
        let def = self.table_now(db, &delete.table)?;
        if db != DatabaseId::TEMPORARY {
            self.flush_async_insert_table_barrier(def.storage.table_id)?;
        }
        if !def
            .storage
            .capabilities
            .contains(Capability::LightweightDelete)
        {
            let database = self
                .snapshot
                .database(db)
                .map_or("", |database| database.name.as_str());
            let message = format!(
                "DELETE query is not supported for table {database}.{}.",
                def.name
            );
            return Err(Error::new(
                ErrorCode::UpdateDeleteNotSupportedByEngine,
                message,
            ));
        }
        let command = AlterCommand::lightweight_delete(selection.clone());
        let commands = std::slice::from_ref(&command);
        let program = self.compile_commands(db, &def, commands, params)?;
        if self.tx.is_active() {
            return self.stage_tx_data_mutation(db, &def, &program);
        }
        let mutation = NewMutation {
            commands: vec![format_alter_command(&command)],
            body: MutationBody::Data(Arc::new(program)),
            catalog_version: None,
        };
        let sync = self.rt.query_settings().wait_for_deletes;
        self.submit_mutation(db, &def, mutation, sync)
    }

    /**
     * Run `KILL MUTATION WHERE selection`: one row per mutation `system.table_changes` finds, each
     * saying what became of it. `TEST` kills nothing.
     *
     * # Returns
     *
     * The columns `kill_status`, `database`, `table`, `mutation_id`, `command`, or no columns
     * when no mutation was found. A status is `waiting` for a mutation told to stop, `finished`
     * for one no longer there, `unknown_status` under `TEST`, in schema order.
     *
     * # Errors
     *
     * The errors of the search, `UNKNOWN_COLUMN` among them; the errors of removing a mutation's
     * file.
     */
    pub(crate) fn exec_kill_mutation(
        &mut self,
        selection: &Expr,
        mode: KillMode,
        params: &QueryParams,
    ) -> Result<QueryResult> {
        let sql = format!(
            "SELECT database_name, table_name, mutation_id, change_command FROM system.table_changes WHERE {}",
            format_expr(selection)
        );
        let ast = parse(&sql)?;
        let found = self.run_statement_with_params(&ast.statements[0], &sql, params)?;
        let mut rows = Vec::new();
        for row in found.map(|result| result.rows).unwrap_or_default() {
            let status = match mode {
                KillMode::Test => "unknown_status",
                KillMode::Sync | KillMode::Async => self.kill_one_mutation(&row)?,
            };
            let mut out = Vec::with_capacity(row.len() + 1);
            out.push(Value::string(status));
            out.extend(row);
            rows.push(out);
        }
        // No mutation found: no columns either, as the engine answers.
        if rows.is_empty() {
            return Ok(QueryResult {
                columns: Vec::new(),
                types: Vec::new(),
                rows,
            });
        }
        let columns = ["kill_status", "database", "table", "mutation_id", "command"]
            .map(String::from)
            .to_vec();
        Ok(QueryResult {
            types: vec![DataType::String; columns.len()],
            columns,
            rows,
        })
    }

    /**
     * Kill the mutation of `row`, a row of the search of
     * [`exec_kill_mutation`](SqlEngine::exec_kill_mutation), and have the table go on with the
     * ones after it.
     *
     * # Returns
     *
     * `waiting`, or `finished` when the table or the mutation is no longer there.
     *
     * # Errors
     *
     * The table's errors.
     */
    fn kill_one_mutation(&mut self, row: &[Value]) -> Result<&'static str> {
        let text = |value: &Value| {
            value
                .as_bytes()
                .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
                .unwrap_or_default()
        };
        let (database, name, mutation_id) = (text(&row[0]), text(&row[1]), text(&row[2]));
        let db = if database.is_empty() {
            Some(DatabaseId::TEMPORARY)
        } else {
            self.db_of_schema(&database)
        };
        let Some(db) = db else {
            return Ok("finished");
        };
        let Some(def) = self.snapshot.table_in(db, &name)?.cloned() else {
            return Ok("finished");
        };
        let table = self.session.reopen(&self.snapshot, db, &def)?;
        let killed = table.kill_mutation(self.session.read(), &mutation_id)?;
        self.session.queue_maintenance(def.storage.table_id);
        Ok(if killed { "waiting" } else { "finished" })
    }

    /**
     * Compile the mutations of rows of the table `def` a restart found in their files, and give
     * them to it, so they run: a table engine compiles no SQL. A mutation that no longer compiles
     * (a column it reads went) gets its error, which `system.table_changes` shows.
     *
     * # Errors
     *
     * The errors of opening the table and of listing its mutations.
     */
    pub(crate) fn install_stored_mutations(
        &mut self,
        db: DatabaseId,
        def: &TableDef,
    ) -> Result<()> {
        let table = self.session.reopen(&self.snapshot, db, def)?;
        let stored = table.uncompiled_mutations(self.session.read())?;
        for mutation in stored {
            let body = self.compile_stored_commands(
                db,
                def,
                &mutation.commands,
                &mutation.current_database,
            );
            table.install_mutation(self.session.read(), mutation.version, body);
        }
        Ok(())
    }

    /**
     * Compile the commands whose texts a mutation's file holds.
     *
     * # Errors
     *
     * The parser's errors for a text that does not read back, and as
     * [`compile_commands`](SqlEngine::compile_commands).
     */
    fn compile_stored_commands(
        &mut self,
        db: DatabaseId,
        def: &TableDef,
        commands: &[String],
        current_database: &str,
    ) -> Result<MutationBody> {
        let ast = parse(&format!("ALTER TABLE t {}", commands.join(", ")))?;
        let [Statement::AlterTable(alter)] = ast.statements.as_slice() else {
            return Err(Error::internal(
                "a mutation's commands read back as another statement",
            ));
        };
        if matches!(alter.commands.as_slice(), [AlterCommand::RealizeTtl]) {
            let program = self
                .session
                .files()
                .caches()
                .get::<TtlCompilerSlot>()
                .compile(def)?;
            return Ok(MutationBody::Ttl(program));
        }
        let original = self
            .snapshot
            .db_of_schema(current_database)?
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::UnknownDatabase,
                    format!("Unknown database {current_database}"),
                )
            })?;
        let snapshot = self.snapshot.clone();
        let current = self.rt.current_database().to_owned();
        self.snapshot = self.catalog.snapshot(original, &self.temporary);
        self.rt.set_current_database(current_database);
        let compiled = self
            .compile_commands(db, def, &alter.commands, &QueryParams::empty())
            .map(|program| MutationBody::Data(Arc::new(program)));
        self.snapshot = snapshot;
        self.rt.set_current_database(&current);
        compiled
    }
}

/**
 * Whether an `ALTER TABLE` subcommand could destroy, inject, or forge rows hidden by
 * row-level security (row mutations, partition drop/detach/attach, TTL lifecycle changes,
 * or column schema changes).
 */
pub(crate) fn alter_command_bypasses_rls(command: &AlterCommand) -> bool {
    matches!(
        command,
        AlterCommand::Delete { .. }
            | AlterCommand::Update { .. }
            | AlterCommand::DropPartition { .. }
            | AlterCommand::DetachPartition { .. }
            | AlterCommand::AttachPartition { .. }
            | AlterCommand::AttachPart { .. }
            | AlterCommand::ModifyTtl(_)
            | AlterCommand::RealizeTtl
            | AlterCommand::DropColumn { .. }
            | AlterCommand::RenameColumn { .. }
            | AlterCommand::ModifyColumn { .. }
            | AlterCommand::AddColumn { .. }
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn alter_columns_validates_computed_and_ttl_udfs_against_catalog() {
        let mut db = SqlEngine::open_in_memory().unwrap();
        db.run_program(
            "CREATE FUNCTION double_it AS (x) -> x * 2;
             CREATE TABLE t (
                 a Int64,
                 b Int64 REALIZED double_it(a)
             ) ENGINE = ColumnStore ORDER BY a;
             ALTER TABLE t ADD COLUMN c Int64;
             BEGIN;
             ALTER TABLE t ADD COLUMN d Int64;
             COMMIT;",
        )
        .unwrap();
    }

    #[test]
    fn rls_blocks_non_admin_rename_and_partition_bypass_commands() {
        let mut db = SqlEngine::open_in_memory().unwrap();
        db.run_program("CREATE USER admin WITH PASSWORD 'admin123' ADMIN;")
            .unwrap();
        db.set_user("admin");
        db.run_program(
            "CREATE TABLE secrets (
                 p UInt64,
                 tenant String,
                 val String
             ) ENGINE = ColumnStore PARTITION BY p ORDER BY (p, tenant);
             INSERT INTO secrets VALUES (1, 'alice', 'a1'), (1, 'bob', 'b1');
             CREATE USER alice WITH PASSWORD 'secret123';
             GRANT SELECT, ALTER, CREATE ON default.* TO alice;
             CREATE ROW POLICY alice_only ON default.secrets FOR ALL USING tenant = 'alice' TO alice;",
        )
        .unwrap();

        db.set_user("alice");
        for sql in [
            "RENAME TABLE secrets TO secrets_exposed",
            "ALTER TABLE secrets DROP PARTITION 1",
            "ALTER TABLE secrets DETACH PARTITION 1",
            "ALTER TABLE secrets ATTACH PARTITION 1",
        ] {
            let err = db
                .run_program(sql)
                .expect_err(&format!("expected `{sql}` to be rejected under RLS"));
            assert_eq!(err.error_code(), ErrorCode::RowPolicyViolation, "`{sql}`");
        }
    }
}
