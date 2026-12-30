/*!
 * Temporal TTL validation, execution, and background maintenance for `MemoryStore` tables.
 *
 * `MemoryStore` supports row deletion (`TTL expr [DELETE] [WHERE ...]`) and column expiration
 * (`col TYPE TTL expr`). Disk/volume moves, codec recompression, and primary-key rollups are
 * refused during validation, and TTL cannot be combined with `UNIQUE` or `FOREIGN KEY`
 * constraints.
 */

use std::collections::HashSet;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use coordinator_catalog::TableDef;
use coordinator_columns::ColumnBuffer;
use coordinator_files::FileStore;
use coordinator_sql::{StorageClause, TtlAction};
use coordinator_storage::{
    Cancel, MaintenanceBudget, MaintenanceTask, Ran, TtlActionProgram, TtlProgram, ttl_expiration,
    ttl_unix_nanos,
};
use coordinator_types::{CastMode, Caster, Error, ErrorCode, Result, Value};

use crate::ENGINE_NAME;
use crate::block::{Block, BlockRef};
use crate::columns::ColumnSource;
use crate::compact::{CompactTask, Compacting};
use crate::mutate::Mutated;
use crate::observer::Observer;
use crate::store::{MemTable, Prepared};
use crate::version::{Version, VersionChange};

/** Whether `table` or `clause` declares any table-level or column-level TTL rule. */
pub fn has_ttl(table: &TableDef, clause: Option<&StorageClause>) -> bool {
    clause.is_some_and(|clause| !clause.ttl.is_empty())
        || table.columns.iter().any(|column| column.ttl.is_some())
}

/**
 * Validate `MemoryStore` TTL restrictions for `CREATE TABLE` and `ALTER TABLE`.
 *
 * # Errors
 *
 * * `UNSUPPORTED_FEATURE` - a table rule uses `GROUP BY`, `TO DISK`, `TO VOLUME`, or
 *   `RECOMPRESS`, or the table combines TTL with `UNIQUE` or `FOREIGN KEY` constraints.
 */
pub fn validate(table: &TableDef, clause: Option<&StorageClause>) -> Result<()> {
    for rule in clause.map_or(&[][..], |clause| &clause.ttl[..]) {
        let unsupported = match &rule.action {
            TtlAction::Delete { .. } => continue,
            TtlAction::Rollup { .. } => "TTL GROUP BY",
            TtlAction::MoveDisk(_) => "TTL TO DISK",
            TtlAction::MoveVolume(_) => "TTL TO VOLUME",
            TtlAction::Recompress(_) => "TTL RECOMPRESS",
        };
        return Err(Error::new(
            ErrorCode::UnsupportedFeature,
            format!(
                "table engine {ENGINE_NAME} does not support {unsupported}: {}",
                table.name
            ),
        ));
    }
    if has_ttl(table, clause)
        && (!table.constraints.uniques.is_empty() || !table.constraints.foreign_keys.is_empty())
    {
        return Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "MemoryStore tables with UNIQUE or FOREIGN KEY constraints cannot use TTL",
        ));
    }
    Ok(())
}

/**
 * Apply `program` to every block of `version` as of `now` (Unix nanoseconds).
 *
 * # Returns
 *
 * `Ok(None)` when `cancelled` requested a stop between blocks; otherwise `Ok(Some(mutated))`
 * containing only blocks with at least one expired row or changed column value.
 *
 * # Errors
 *
 * Expression evaluation, column conversion, or temporal decoding errors.
 */
pub fn run_version(
    table: &MemTable,
    def: &TableDef,
    version: &Version,
    program: &TtlProgram,
    now: i128,
    cancelled: impl Fn() -> bool,
) -> Result<Option<Vec<Mutated>>> {
    if program.is_empty() || version.rows == 0 {
        return Ok(Some(Vec::new()));
    }
    let mut out = Vec::new();
    for block in version.blocks.iter() {
        if cancelled() {
            return Ok(None);
        }
        if let Some(mutated) = run_block(table, def, block, program, now)? {
            out.push(mutated);
        }
    }
    Ok(Some(out))
}

/**
 * Apply table `DELETE` rules and column expiration rules of `program` to one `block`.
 *
 * # Returns
 *
 * `Ok(None)` when no live row is deleted and no column value changes; otherwise the block
 * mutation to commit.
 *
 * # Errors
 *
 * Expression evaluation, column conversion, or temporal decoding errors.
 */
fn run_block(
    table: &MemTable,
    def: &TableDef,
    block: &BlockRef,
    program: &TtlProgram,
    now: i128,
) -> Result<Option<Mutated>> {
    if block.live() == 0 {
        return Ok(None);
    }

    let mut schema = Arc::clone(&block.block.schema);
    let mut columns = block.block.columns.clone();
    let rows = block.block.rows;
    let mut removed = block.removed.as_deref().cloned().unwrap_or_default();
    let mut deleted_any = false;
    let mut changed_any = false;

    let delete_rules: Vec<_> = program
        .rules
        .iter()
        .filter_map(|rule| match &rule.action {
            TtlActionProgram::Delete { predicate } => Some((rule, predicate.as_deref())),
            _ => None,
        })
        .collect();

    let mut row = vec![Value::Null; def.columns.len()];

    if !delete_rules.is_empty() {
        let mut reads = Vec::new();
        for (rule, predicate) in &delete_rules {
            reads.extend_from_slice(rule.expr.reads());
            if let Some(predicate) = predicate {
                reads.extend_from_slice(predicate.reads());
            }
        }
        reads.sort_unstable();
        reads.dedup();
        let sources = block_sources(&schema, def, &reads)?;
        for at in 0..rows {
            if removed.contains(at) {
                continue;
            }
            read_row(&sources, &columns, at as usize, &mut row)?;
            for (rule, predicate) in &delete_rules {
                let value = rule.expr.eval(&row)?;
                if ttl_expiration(&rule.ty, &value)?.is_none_or(|instant| instant > now) {
                    continue;
                }
                let holds = match predicate {
                    Some(predicate) => predicate.holds(&row)?,
                    None => true,
                };
                if holds {
                    removed.insert(at);
                    deleted_any = true;
                    break;
                }
            }
        }
    }

    if removed.len() >= rows {
        return Ok(Some(Mutated {
            old: block.clone(),
            block: None,
            removed,
        }));
    }

    // Evaluate every column TTL rule against the pre-expiration block snapshot so an
    // earlier column resetting to NULL or epoch 0 cannot alter a later column's expiration.
    let original_schema = &block.block.schema;
    let original_columns = &block.block.columns;
    for rule in &program.columns {
        let target = &def.columns[rule.position];
        let Some(target_index) = original_schema.index_of(&target.name) else {
            // A column absent from an older block already reads as its data-type default.
            continue;
        };
        let mut reads = rule.expr.reads().to_vec();
        reads.sort_unstable();
        reads.dedup();
        let sources = block_sources(original_schema, def, &reads)?;
        let ty = &target.data_type;
        let default = ty.default_value();
        let cast = if original_schema.types[target_index] == *ty {
            None
        } else {
            Some(Caster::new(
                &original_schema.types[target_index],
                ty,
                CastMode::Cast,
            )?)
        };

        let mut expired = Vec::with_capacity(rows as usize);
        let mut needs_rewrite = false;
        for at in 0..rows {
            if removed.contains(at) {
                expired.push(false);
                continue;
            }
            read_row(&sources, original_columns, at as usize, &mut row)?;
            let value = rule.expr.eval(&row)?;
            let is_expired =
                ttl_expiration(&rule.ty, &value)?.is_some_and(|instant| instant <= now);
            if is_expired
                && (cast.is_some() || original_columns[target_index].value(at as usize)? != default)
            {
                needs_rewrite = true;
            }
            expired.push(is_expired);
        }
        if !needs_rewrite {
            continue;
        }

        let mut buffer = ColumnBuffer::new(ty);
        for (at, is_expired) in expired.into_iter().enumerate() {
            if is_expired || removed.contains(at as u64) {
                buffer.push(default.clone())?;
            } else {
                match &cast {
                    None => buffer.push_from(&original_columns[target_index], at)?,
                    Some(cast) => {
                        buffer.push(cast.cast(original_columns[target_index].value(at)?)?)?
                    }
                }
            }
        }
        buffer.shrink_to_fit();
        columns[target_index] = Arc::new(buffer);
        if schema.types[target_index] != *ty {
            let mut types = schema.types.clone();
            types[target_index] = ty.clone();
            schema = table.schema(&schema.names, &types);
        }
        changed_any = true;
    }

    if !deleted_any && !changed_any {
        return Ok(None);
    }
    let new = changed_any.then(|| Block::of_shared(block.id(), schema, columns));
    Ok(Some(Mutated {
        old: block.clone(),
        block: new,
        removed,
    }))
}

/** Resolve block column sources for the logical positions in `reads`. */
fn block_sources(
    schema: &crate::block::BlockSchema,
    def: &TableDef,
    reads: &[usize],
) -> Result<Vec<(usize, ColumnSource)>> {
    reads
        .iter()
        .map(|&position| {
            let column = &def.columns[position];
            Ok((
                position,
                ColumnSource::of(schema, &column.name, &column.data_type)?,
            ))
        })
        .collect()
}

/** Populate `out` with the block values of `sources` at row `row`. */
fn read_row(
    sources: &[(usize, ColumnSource)],
    columns: &[Arc<ColumnBuffer>],
    row: usize,
    out: &mut [Value],
) -> Result<()> {
    for (position, source) in sources {
        out[*position] = source.value(columns, row)?;
    }
    Ok(())
}

/**
 * Commit TTL-mutated blocks to `table`, keeping only blocks unchanged since they were read.
 * The caller holds the table's DML lock.
 *
 * # Returns
 *
 * `Ok(true)` if at least one block changed in the committed version.
 *
 * # Errors
 *
 * `UNKNOWN_TABLE` when the table is gone, or persistence I/O errors.
 */
pub fn publish(
    table: &MemTable,
    name: &str,
    mutated: Vec<Mutated>,
    observer: &Option<Arc<dyn Observer>>,
) -> Result<bool> {
    if mutated.is_empty() {
        return Ok(false);
    }
    let (applied, _) = table.commit(name, observer, |base| {
        let mut version = base.clone();
        let mut change = VersionChange::new(base);
        let mut applied = false;
        for block in mutated {
            if !version.holds(&block.old) {
                continue;
            }
            let id = block.old.id();
            version.apply_mutated(block);
            if let Some(new) = version.blocks.get(id) {
                change.replacements.push(new.clone());
            } else {
                change.removals.push(id);
            }
            applied = true;
        }
        Ok(Prepared {
            version,
            change,
            value: applied,
        })
    })?;
    Ok(applied)
}

/**
 * Evaluate and publish `program` synchronously while the caller holds the table's DML lock.
 *
 * # Errors
 *
 * Evaluation errors from [`run_version`] or commit errors from [`publish`].
 */
pub fn apply_locked(
    table: &MemTable,
    def: &TableDef,
    program: &TtlProgram,
    observer: &Option<Arc<dyn Observer>>,
) -> Result<bool> {
    let version = table.current();
    let Some(mutated) = run_version(table, def, &version, program, ttl_unix_nanos(), || false)?
    else {
        return Ok(false);
    };
    publish(table, &def.name, mutated, observer)
}

/** Per-database set of `MemoryStore` tables with an active background TTL task. */
#[derive(Default)]
pub struct TtlRunning {
    tables: Mutex<HashSet<u128>>,
}

impl TtlRunning {
    fn tables(&self) -> MutexGuard<'_, HashSet<u128>> {
        self.tables.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /** Claim `table_id` unless another background TTL task already holds it. */
    pub fn claim(self: &Arc<Self>, table_id: u128) -> Option<TtlClaim> {
        self.tables().insert(table_id).then(|| TtlClaim {
            running: Arc::clone(self),
            table_id,
        })
    }
}

/** Background TTL claim for one `MemoryStore` table; released on drop. */
pub struct TtlClaim {
    running: Arc<TtlRunning>,
    table_id: u128,
}

impl Drop for TtlClaim {
    fn drop(&mut self) {
        self.running.tables().remove(&self.table_id);
    }
}

/** Background maintenance task applying a `MemoryStore` table's compiled TTL program. */
pub struct TtlTask {
    files: Arc<dyn FileStore>,
    table: Arc<MemTable>,
    def: TableDef,
    program: Arc<TtlProgram>,
    generation: u64,
    claim: TtlClaim,
    observer: Option<Arc<dyn Observer>>,
}

impl TtlTask {
    /** Plan a background TTL pass for `table`, or `None` when it has no work. */
    pub fn plan(
        files: Arc<dyn FileStore>,
        table: Arc<MemTable>,
        def: TableDef,
        program: Arc<TtlProgram>,
        claim: TtlClaim,
        observer: Option<Arc<dyn Observer>>,
    ) -> Option<TtlTask> {
        if program.is_empty() || table.current().rows == 0 {
            return None;
        }
        let generation = table.schema_generation();
        Some(TtlTask {
            files,
            table,
            def,
            program,
            generation,
            claim,
            observer,
        })
    }
}

impl MaintenanceTask for TtlTask {
    fn run(&mut self, cancel: &Cancel) -> Result<Ran> {
        if self.table.schema_generation() != self.generation {
            return Ok(Ran::Cancelled);
        }
        let version = self.table.current();
        let Some(mutated) = run_version(
            &self.table,
            &self.def,
            &version,
            &self.program,
            ttl_unix_nanos(),
            || cancel.is_cancelled(),
        )?
        else {
            return Ok(Ran::Cancelled);
        };
        if mutated.is_empty() {
            return Ok(Ran::Done);
        }
        let Some(_dml) = self.table.lock_dml_unless(|| cancel.is_cancelled()) else {
            return Ok(Ran::Cancelled);
        };
        if self.table.schema_generation() != self.generation {
            return Ok(Ran::Cancelled);
        }
        let _ = publish(&self.table, &self.def.name, mutated, &self.observer)?;
        Ok(Ran::Done)
    }

    fn discard(self: Box<Self>) {}

    /** Follow TTL deletions with sparse-block compaction or snapshot replacement when due. */
    fn next(self: Box<Self>, budget: MaintenanceBudget) -> Vec<Box<dyn MaintenanceTask>> {
        let TtlTask {
            files,
            table,
            def,
            claim,
            observer,
            ..
        } = *self;
        drop(claim);
        let free = budget.free();
        if free == 0 {
            return Vec::new();
        }
        let table_id = def.storage.table_id;
        let mut tasks: Vec<Box<dyn MaintenanceTask>> = Vec::new();
        if table.current().sparse != 0
            && let Some(compact_claim) = files.caches().get::<Compacting>().claim(table_id)
            && let Some(task) = CompactTask::plan(
                Arc::clone(&files),
                Arc::clone(&table),
                def.name.clone(),
                table_id,
                compact_claim,
                observer.clone(),
            )
        {
            tasks.push(Box::new(task));
        }
        if tasks.len() < free
            && let Some(snapshot) = crate::snapshot::SnapshotTask::plan(
                files, table, def.name, table_id, false, observer,
            )
        {
            tasks.push(Box::new(snapshot));
        }
        tasks
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::block::BlockSchema;
    use coordinator_catalog::{Capabilities, ColumnDef, ConstraintDefs, StorageBinding};
    use coordinator_storage::{RowExpr, TtlColumnProgram};
    use coordinator_types::DataType;

    struct OffsetSeconds {
        reads: [usize; 1],
        delta_secs: u64,
    }

    impl RowExpr for OffsetSeconds {
        fn is_deterministic(&self) -> bool {
            true
        }

        fn eval(&self, row: &[Value]) -> Result<Value> {
            match &row[self.reads[0]] {
                Value::Null => Ok(Value::Null),
                Value::UInt64(secs) => Ok(Value::UInt64(secs.saturating_add(self.delta_secs))),
                other => Err(Error::internal(format!("unexpected test value {other:?}"))),
            }
        }

        fn holds(&self, _row: &[Value]) -> Result<bool> {
            Ok(true)
        }

        fn reads(&self) -> &[usize] {
            &self.reads
        }
    }

    fn test_def(columns: Vec<ColumnDef>) -> TableDef {
        TableDef {
            name: "t".into(),
            columns,
            checks: Vec::new(),
            constraints: ConstraintDefs::default(),
            storage: StorageBinding {
                database_name: Arc::from("default"),
                metadata_revision: 1,
                engine: ENGINE_NAME.into(),
                capabilities: Capabilities::EMPTY,
                own_files: false,
                relational_constraints: false,
                merges_rows: false,
                table_id: 1,
                clause: None,
                partition_key: None,
                sorting_key: None,
                sample_key: None,
                key_error: None,
                skipping_indexes: Vec::new(),
                projections: None,
            },
        }
    }

    #[test]
    fn column_ttl_rules_evaluate_against_pre_expiration_values() {
        const DAY: u64 = 86_400;
        const SECOND_NS: i128 = 1_000_000_000;
        let now_secs = 2_000_000_000u64;
        let now_ns = i128::from(now_secs) * SECOND_NS;
        let two_days_ago = now_secs - 2 * DAY;

        // Case 1: Non-null DateTime expires after 1 day (resets to epoch 0), while payload
        // retains for 30 days. Evaluating payload against the pre-expiration timestamp must
        // keep payload intact instead of prematurely wiping it via `0 + 30 days <= now`.
        let dt = DataType::DateTime(None);
        let def = test_def(vec![
            ColumnDef::new("ts", dt.clone()),
            ColumnDef::new("payload", DataType::String),
        ]);
        let table = MemTable::default();
        let schema = Arc::new(BlockSchema {
            names: vec!["ts".into(), "payload".into()],
            types: vec![dt.clone(), DataType::String],
        });
        let mut ts_col = ColumnBuffer::new(&dt);
        ts_col.push(Value::UInt64(two_days_ago)).unwrap();
        let mut payload_col = ColumnBuffer::new(&DataType::String);
        payload_col.push(Value::string("keep")).unwrap();
        let block = BlockRef::whole(Block::new(1, schema, vec![ts_col, payload_col]));
        let program = TtlProgram {
            current_database: Arc::from("default"),
            rules: Vec::new(),
            columns: vec![
                TtlColumnProgram {
                    id: Arc::from("ts"),
                    position: 0,
                    expr: Arc::new(OffsetSeconds {
                        reads: [0],
                        delta_secs: DAY,
                    }),
                    ty: dt.clone(),
                },
                TtlColumnProgram {
                    id: Arc::from("payload"),
                    position: 1,
                    expr: Arc::new(OffsetSeconds {
                        reads: [0],
                        delta_secs: 30 * DAY,
                    }),
                    ty: dt.clone(),
                },
            ],
        };
        let mutated = run_block(&table, &def, &block, &program, now_ns)
            .unwrap()
            .expect("ts should expire");
        let rewritten = mutated.block.expect("block kept");
        assert_eq!(rewritten.value(0, 0).unwrap(), Value::UInt64(0));
        assert_eq!(rewritten.value(1, 0).unwrap(), Value::string("keep"));

        // Case 2: Nullable(DateTime) expires to NULL in the same pass as a secret column
        // referencing it; secret must still expire instead of observing ts = NULL.
        let nullable_dt = DataType::Nullable(Arc::new(dt));
        let def_null = test_def(vec![
            ColumnDef::new("ts", nullable_dt.clone()),
            ColumnDef::new("secret", DataType::String),
        ]);
        let schema_null = Arc::new(BlockSchema {
            names: vec!["ts".into(), "secret".into()],
            types: vec![nullable_dt.clone(), DataType::String],
        });
        let mut ts_null_col = ColumnBuffer::new(&nullable_dt);
        ts_null_col.push(Value::UInt64(two_days_ago)).unwrap();
        let mut secret_col = ColumnBuffer::new(&DataType::String);
        secret_col.push(Value::string("top-secret")).unwrap();
        let block_null = BlockRef::whole(Block::new(2, schema_null, vec![ts_null_col, secret_col]));
        let program_null = TtlProgram {
            current_database: Arc::from("default"),
            rules: Vec::new(),
            columns: vec![
                TtlColumnProgram {
                    id: Arc::from("ts"),
                    position: 0,
                    expr: Arc::new(OffsetSeconds {
                        reads: [0],
                        delta_secs: DAY,
                    }),
                    ty: nullable_dt.clone(),
                },
                TtlColumnProgram {
                    id: Arc::from("secret"),
                    position: 1,
                    expr: Arc::new(OffsetSeconds {
                        reads: [0],
                        delta_secs: DAY,
                    }),
                    ty: nullable_dt,
                },
            ],
        };
        let mutated_null = run_block(&table, &def_null, &block_null, &program_null, now_ns)
            .unwrap()
            .expect("both columns should expire");
        let rewritten_null = mutated_null.block.expect("block kept");
        assert_eq!(rewritten_null.value(0, 0).unwrap(), Value::Null);
        assert_eq!(rewritten_null.value(1, 0).unwrap(), Value::string(""));
    }
}
