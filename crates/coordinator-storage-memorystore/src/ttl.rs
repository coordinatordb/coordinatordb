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

    for rule in &program.columns {
        let target = &def.columns[rule.position];
        let Some(target_index) = schema.index_of(&target.name) else {
            // A column absent from an older block already reads as its data-type default.
            continue;
        };
        let mut reads = rule.expr.reads().to_vec();
        reads.sort_unstable();
        reads.dedup();
        let sources = block_sources(&schema, def, &reads)?;
        let ty = &target.data_type;
        let default = ty.default_value();
        let cast = if schema.types[target_index] == *ty {
            None
        } else {
            Some(Caster::new(
                &schema.types[target_index],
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
            read_row(&sources, &columns, at as usize, &mut row)?;
            let value = rule.expr.eval(&row)?;
            let is_expired =
                ttl_expiration(&rule.ty, &value)?.is_some_and(|instant| instant <= now);
            if is_expired
                && (cast.is_some() || columns[target_index].value(at as usize)? != default)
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
                    None => buffer.push_from(&columns[target_index], at)?,
                    Some(cast) => buffer.push(cast.cast(columns[target_index].value(at)?)?)?,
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
