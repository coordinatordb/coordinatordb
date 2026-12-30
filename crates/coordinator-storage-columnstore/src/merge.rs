/*!
 * [`merge_parts`]: the rows of adjacent parts, each sorted by the table's key, written
 * as one part sorted by the key — a k-way merge for a plain `MergeTree`. The rows the inputs' delete
 * masks remove are left out, so the merged part holds only the rows a scan returns, and
 * has no mask.
 *
 * The merge holds one granule of every stored column of every input, and one granule of
 * output, each in its column's own encoding ([`ColumnBuffer`]), and moves a row by
 * copying its bytes: its memory grows with the number of parts it merges and the width of
 * a row, never with the rows it merges (an input's mask is held whole, a few bytes per
 * run of removed rows).
 *
 * The merged part holds the table's columns as they are now, whatever columns its inputs hold
 * ([`crate::columns`]): a column an input lacks comes out with its default, and a column of
 * another type is converted, so a merge takes a part past the column changes pending on it.
 *
 * A background merge runs on a thread of the maintenance pool and checks its cancel after
 * every granule it writes, so a cancel stops it within a granule.
 */

use std::cmp::Ordering;
use std::collections::HashSet;
use std::sync::Arc;

use coordinator_columns::ColumnBuffer;
use coordinator_expr::{AggregateAccumulator, eval};
use coordinator_files::FileStore;
use coordinator_memory::{MemoryTracker, Reservation};
use coordinator_sql::CodecSpec;
use coordinator_storage::{Cancel, TtlActionProgram, TtlAssignment, TtlProgram};
use coordinator_types::{DataType, Error, Result, Value, truth};
use roaring::RoaringTreemap;

use crate::cache::PartSource;
use crate::columns::{ColumnView, PartColumns, PendingCommand, read_into};
use crate::key::compare_key_rows;
use crate::mask::{GranuleSkips, removed_in};
use crate::merge_mode::{FoldedRow, MergeFolder};
use crate::observer::Point;
use crate::part::meta::PartTtl;
use crate::part::reader::{PartReader, ReadAhead};
use crate::part::writer::{FinishedPart, PartWriter};
use crate::part::{PartName, part_dir};
use crate::parts::PartEntry;
use crate::write::{TableWriter, notify};

/** One input part, read a granule at a time. */
struct Input<'f> {
    reader: PartReader<'f>,
    /** The rows its mask removes, which the merge leaves out. */
    mask: Option<Arc<RoaringTreemap>>,
    /** Where the merged part's columns come from in this part. */
    columns: PartColumns<'f>,
    /** For each of `columns.stored`, its index among the table's stored columns. */
    targets: Vec<usize>,
    /** For each of `columns.constants`, the same. */
    constant_targets: Vec<usize>,
    /** The table's stored columns the computed columns read: the index and the position. */
    computed_reads: Vec<(usize, usize)>,
    /** Scratch for a row of a computed column, and for a column it converts. */
    row: Vec<Value>,
    scratch: Vec<Value>,
    /** The stored positions of the table, to place a computed column in `values`. */
    stored: Arc<[usize]>,
    /** The granule to load next. */
    next_granule: u64,
    /** The loaded granule's rows, per stored column. */
    values: Vec<ColumnBuffer>,
    /** Process-memory reservation for the loaded column buffers. */
    held: Reservation,
    /** The number in the part of the loaded granule's first row. */
    first: u64,
    /** The loaded granule's next row, and its rows. */
    at: usize,
    rows: usize,
    /** The rows of the loaded granule the mask removes. */
    skips: GranuleSkips,
}

impl Input<'_> {
    /**
     * Move to the next row the mask leaves: past the removed rows of the loaded granule,
     * and on to the next granule with such a row once the loaded one is used up (a
     * granule whose every row is removed is not read).
     *
     * # Returns
     *
     * `false` when every row of the part is used up.
     *
     * # Errors
     *
     * The errors of reading a granule.
     */
    fn ready(&mut self) -> Result<bool> {
        loop {
            self.at = self.skips.next_kept(self.at);
            if self.at < self.rows {
                return Ok(true);
            }
            let granules = self.reader.meta().granules;
            let layout = self.reader.meta().layout();
            while self.next_granule < granules
                && self.mask.as_ref().is_some_and(|mask| {
                    let rows = self.reader.granule_rows(self.next_granule) as u64;
                    removed_in(mask, layout.first(self.next_granule), rows) == rows
                })
            {
                self.next_granule += 1;
            }
            if self.next_granule == granules {
                return Ok(false);
            }
            let first = layout.first(self.next_granule);
            self.load(self.next_granule)?;
            self.first = first;
            self.at = 0;
            self.skips.load(self.mask.as_deref(), self.first, self.rows);
            self.next_granule += 1;
        }
    }

    /**
     * Load granule `granule` into `values`: what the part holds, converted when it holds
     * another type; then what it lacks, one value for every row or computed row by row.
     *
     * # Errors
     *
     * The errors of reading the granule, of a conversion, and of a computed column.
     */
    fn load(&mut self, granule: u64) -> Result<()> {
        self.rows = self.reader.granule_rows(granule);
        self.values.iter_mut().for_each(ColumnBuffer::clear);
        for (column, &target) in self.columns.stored.iter_mut().zip(&self.targets) {
            read_into(column, granule, &mut self.values[target], &mut self.scratch)?;
        }
        for ((_, value), &target) in self.columns.constants.iter().zip(&self.constant_targets) {
            for _ in 0..self.rows {
                self.values[target].push(value.clone())?;
            }
        }
        if !self.columns.computed.is_empty() {
            // A computed column may read another one, or one no part stores.
            for at in 0..self.rows {
                for &(index, position) in &self.computed_reads {
                    self.row[position] = self.values[index].value(at)?;
                }
                for (position, expr) in &self.columns.computed {
                    let value = expr.eval(&self.row)?;
                    if let Ok(index) = self.stored.binary_search(position) {
                        self.values[index].push(value.clone())?;
                    }
                    self.row[*position] = value;
                }
            }
        }
        let allocated = self
            .values
            .iter()
            .map(ColumnBuffer::allocated_bytes)
            .sum::<u64>();
        if allocated > self.held.bytes() {
            self.held.grow(allocated - self.held.bytes())?;
        } else {
            self.held.shrink(self.held.bytes() - allocated);
        }
        Ok(())
    }
}

/** The row-level decision of the first matching lifecycle rule. */
enum RowAction {
    Keep,
    Delete,
    Rollup(usize),
}

/** One aggregate and optional DISTINCT state of the current rollup group. */
struct AggregateState {
    assignment: TtlAssignment,
    accumulator: Box<dyn AggregateAccumulator>,
    distinct: Option<HashSet<Vec<Value>>>,
}

/** Bounded state of the single rollup group currently crossing the merge stream. */
struct RollupState {
    program: Arc<TtlProgram>,
    rule: usize,
    group_by: Vec<usize>,
    order_key: Vec<usize>,
    set: Vec<TtlAssignment>,
    key: Vec<Value>,
    first: Vec<Value>,
    last: Vec<Value>,
    states: Vec<AggregateState>,
    seen: bool,
    now: i128,
    held: Reservation,
}

impl RollupState {
    /** Find the table's single validated rollup rule. */
    fn new(
        w: &TableWriter<'_>,
        program: Arc<TtlProgram>,
        server: &MemoryTracker,
        now: i128,
    ) -> Option<RollupState> {
        program
            .rules
            .iter()
            .enumerate()
            .find_map(|(rule, candidate)| {
                let TtlActionProgram::Rollup(rollup) = &candidate.action else {
                    return None;
                };
                Some(RollupState {
                    program: Arc::clone(&program),
                    rule,
                    group_by: rollup.group_by.clone(),
                    order_key: w.key.columns.clone(),
                    set: rollup.set.clone(),
                    key: Vec::new(),
                    first: Vec::new(),
                    last: Vec::new(),
                    states: Vec::new(),
                    seen: false,
                    now,
                    held: Reservation::new(server),
                })
            })
    }

    /** Return a completed row when `row` starts another group. */
    fn boundary(&mut self, row: &[Value]) -> Result<Option<Vec<Value>>> {
        if self.seen && self.key(row) != self.key {
            return self.finish();
        }
        Ok(None)
    }

    /** Fold one expired row into the current group. */
    fn fold(&mut self, row: &[Value]) -> Result<()> {
        if !self.seen {
            self.seen = true;
            self.key = self.key(row);
            self.first = row.to_vec();
            self.states = self
                .set
                .iter()
                .cloned()
                .map(|assignment| {
                    let distinct = assignment.call.distinct.then(HashSet::new);
                    AggregateState {
                        accumulator: assignment.call.bound.kernel.new_accumulator(),
                        assignment,
                        distinct,
                    }
                })
                .collect();
        }
        let now = self.program_now();
        let mut ctx = crate::ttl::LifecycleContext::new(&self.program, now);
        for state in &mut self.states {
            if let Some(filter) = &state.assignment.call.filter
                && truth(&eval(filter, row, &mut ctx)?) != Some(true)
            {
                continue;
            }
            let args = state
                .assignment
                .call
                .args
                .iter()
                .map(|expr| eval(expr, row, &mut ctx))
                .collect::<Result<Vec<_>>>()?;
            if state
                .distinct
                .as_mut()
                .is_some_and(|distinct| !distinct.insert(args.clone()))
            {
                continue;
            }
            state.accumulator.step(&args, &mut ctx)?;
        }
        self.account()
    }

    /** Remember the last row of an active group for a sorted key suffix. */
    fn note(&mut self, row: &[Value]) {
        if self.seen {
            self.last = row.to_vec();
        }
    }

    /** Finalize the active group, or return none when no row expired in it. */
    fn finish(&mut self) -> Result<Option<Vec<Value>>> {
        if !self.seen {
            return Ok(None);
        }
        let now = self.program_now();
        let mut ctx = crate::ttl::LifecycleContext::new(&self.program, now);
        let mut output = self.first.clone();
        for &position in &self.order_key {
            if !self.group_by.contains(&position) {
                output[position] = self.last[position].clone();
            }
        }
        for state in &mut self.states {
            let value = state.accumulator.finalize(&mut ctx)?;
            output[state.assignment.position] = state.assignment.cast.cast(value)?;
        }
        self.seen = false;
        self.key.clear();
        self.first.clear();
        self.last.clear();
        self.states.clear();
        self.account()?;
        Ok(Some(output))
    }

    /** Adjust the reservation for accumulator and DISTINCT state of the current group. */
    fn account(&mut self) -> Result<()> {
        let bytes = self
            .states
            .iter()
            .map(|state| {
                state.accumulator.heap_bytes()
                    + state
                        .distinct
                        .as_ref()
                        .map_or(0, |distinct| distinct.len() * std::mem::size_of::<Value>())
            })
            .sum::<usize>() as u64;
        if bytes > self.held.bytes() {
            self.held.grow(bytes - self.held.bytes())
        } else {
            self.held.shrink(self.held.bytes() - bytes);
            Ok(())
        }
    }

    /** Evaluate a grouping key of `row`. */
    fn key(&self, row: &[Value]) -> Vec<Value> {
        self.group_by
            .iter()
            .map(|&position| row[position].clone())
            .collect()
    }

    /** The merge timestamp in nanoseconds. */
    fn program_now(&self) -> i128 {
        self.now
    }
}

/** Lifecycle expressions evaluated over the merge's combined input stream. */
struct LifecycleMerge {
    program: Arc<TtlProgram>,
    stored: Arc<[usize]>,
    types: Vec<DataType>,
    row: Vec<Value>,
    now: i128,
    row_rules: bool,
    rollup: Option<RollupState>,
}

impl LifecycleMerge {
    /** Capture one timestamp and the columns needed to form logical input rows. */
    fn new(
        w: &TableWriter<'_>,
        files: &dyn FileStore,
        server: &MemoryTracker,
    ) -> Result<LifecycleMerge> {
        let program = w.ttl.get(files, w.table)?;
        let row_rules = program.rules.iter().any(|rule| {
            matches!(
                rule.action,
                TtlActionProgram::Delete { .. } | TtlActionProgram::Rollup(_)
            )
        });
        let now = crate::ttl::unix_nanos();
        let rollup = RollupState::new(w, Arc::clone(&program), server, now);
        Ok(LifecycleMerge {
            program,
            stored: w.stored.into(),
            types: w
                .table
                .columns
                .iter()
                .map(|column| column.data_type.clone())
                .collect(),
            row: vec![Value::Null; w.table.columns.len()],
            now,
            row_rules,
            rollup,
        })
    }

    /** Decide one row from column buffers and return any group completed before it. */
    fn action(
        &mut self,
        values: &[ColumnBuffer],
        at: usize,
    ) -> Result<(Option<Vec<Value>>, RowAction)> {
        if !self.row_rules {
            return Ok((None, RowAction::Keep));
        }
        for (index, &position) in self.stored.iter().enumerate() {
            self.row[position] = values[index].value(at)?;
        }
        self.action_on_loaded_row()
    }

    /** Decide one folded stored-layout row and return any group completed before it. */
    fn action_on_stored(
        &mut self,
        stored_values: &[Value],
    ) -> Result<(Option<Vec<Value>>, RowAction)> {
        if !self.row_rules {
            return Ok((None, RowAction::Keep));
        }
        for (index, &position) in self.stored.iter().enumerate() {
            self.row[position] = stored_values[index].clone();
        }
        self.action_on_loaded_row()
    }

    /** Flush any active rollup group before emitting a preserved tombstone row. */
    fn flush_active_rollup(&mut self) -> Result<Option<Vec<Value>>> {
        match &mut self.rollup {
            Some(rollup) if rollup.seen => rollup.finish(),
            _ => Ok(None),
        }
    }

    /** Evaluate row-level lifecycle rules against `self.row`. */
    fn action_on_loaded_row(&mut self) -> Result<(Option<Vec<Value>>, RowAction)> {
        let boundary = match &mut self.rollup {
            Some(rollup) => rollup.boundary(&self.row)?,
            None => None,
        };
        let mut matched = RowAction::Keep;
        for (index, rule) in self.program.rules.iter().enumerate() {
            let action = match &rule.action {
                TtlActionProgram::Delete { .. } | TtlActionProgram::Rollup(_) => &rule.action,
                _ => continue,
            };
            let value = rule.expr.eval(&self.row)?;
            if crate::ttl::expiration(&rule.ty, &value)?.is_none_or(|at| at > self.now) {
                continue;
            }
            match action {
                TtlActionProgram::Delete { predicate } => {
                    let holds = match predicate {
                        Some(predicate) => predicate.holds(&self.row)?,
                        None => true,
                    };
                    if holds {
                        matched = RowAction::Delete;
                        break;
                    }
                }
                TtlActionProgram::Rollup(_) => {
                    matched = RowAction::Rollup(index);
                    break;
                }
                _ => unreachable!(),
            }
        }
        self.complete(matched, boundary)
    }

    /** Fold the matched row and note its position in the active group. */
    fn complete(
        &mut self,
        action: RowAction,
        mut boundary: Option<Vec<Value>>,
    ) -> Result<(Option<Vec<Value>>, RowAction)> {
        match &action {
            RowAction::Rollup(index) => {
                let rollup = self
                    .rollup
                    .as_mut()
                    .ok_or_else(|| Error::internal("a rollup rule has no streaming state"))?;
                if rollup.rule != *index {
                    return Err(Error::internal("rollup rule index changed during merge"));
                }
                rollup.fold(&self.row)?;
                rollup.note(&self.row);
            }
            RowAction::Keep => {
                // Flush any active rollup group BEFORE emitting an unexpired kept row from
                // the same `group_by` prefix so sorting-key order is preserved without
                // overwriting the rolled-up rows' timestamp with an unrelated future row.
                if boundary.is_none()
                    && let Some(rollup) = &mut self.rollup
                    && rollup.seen
                {
                    boundary = rollup.finish()?;
                }
            }
            RowAction::Delete => {}
        }
        Ok((boundary, action))
    }

    /** Finalize the last group after every input is exhausted. */
    fn finish_rollup(&mut self) -> Result<Option<Vec<Value>>> {
        match &mut self.rollup {
            Some(rollup) => rollup.finish(),
            None => Ok(None),
        }
    }

    /** Replace expired column values in the current output granule, preserving retained tombstone rows. */
    fn apply_columns(
        &mut self,
        out: &mut [ColumnBuffer],
        rows: usize,
        tombstone_rows: &[bool],
    ) -> Result<()> {
        if self.program.columns.is_empty() || rows == 0 {
            return Ok(());
        }
        let targets = self
            .program
            .columns
            .iter()
            .map(|rule| {
                self.stored.binary_search(&rule.position).map_err(|_| {
                    Error::internal(format!(
                        "TTL column position {} is not stored",
                        rule.position
                    ))
                })
            })
            .collect::<Result<Vec<_>>>()?;
        // Evaluate every column TTL rule against the pre-expiration granule before replacing
        // any column buffer, so an earlier column resetting to NULL or epoch 0 cannot alter a
        // later column's expiration decision.
        let mut expired_masks = vec![vec![false; rows]; self.program.columns.len()];
        let mut any_expired = vec![false; self.program.columns.len()];
        for at in 0..rows {
            if tombstone_rows.get(at) == Some(&true) {
                continue;
            }
            for (index, &position) in self.stored.iter().enumerate() {
                self.row[position] = out[index].value(at)?;
            }
            for ((rule, mask), changed) in self
                .program
                .columns
                .iter()
                .zip(&mut expired_masks)
                .zip(&mut any_expired)
            {
                let value = rule.expr.eval(&self.row)?;
                if crate::ttl::expiration(&rule.ty, &value)?.is_some_and(|at| at <= self.now) {
                    mask[at] = true;
                    *changed = true;
                }
            }
        }
        for ((rule, target), (expired, changed)) in self
            .program
            .columns
            .iter()
            .zip(targets)
            .zip(expired_masks.into_iter().zip(any_expired))
        {
            if !changed {
                continue;
            }
            let column = &self.types[rule.position];
            let mut replacement = ColumnBuffer::new(column);
            let default = column.default_value();
            for (at, is_expired) in expired.into_iter().enumerate() {
                if is_expired {
                    replacement.push(default.clone())?;
                } else {
                    replacement.push_from(&out[target], at)?;
                }
            }
            out[target] = replacement;
        }
        Ok(())
    }
}

/**
 * Open the part read by `reader` for the merge of `w`.
 *
 * # Errors
 *
 * The errors of [`PartColumns::open`].
 */
fn open_input<'f>(
    w: &TableWriter<'_>,
    files: &dyn FileStore,
    pending: &[PendingCommand],
    reader: PartReader<'f>,
    name: PartName,
    mask: Option<Arc<RoaringTreemap>>,
    server: &MemoryTracker,
) -> Result<Input<'f>> {
    let view = ColumnView {
        def: w.table,
        fills: w.fills,
        pending,
        upto: u64::MAX,
    };
    let columns = PartColumns::open(files, &reader, &view, name, w.stored)?;
    let target = |position: usize| {
        w.stored.binary_search(&position).map_err(|_| {
            Error::internal(format!(
                "column {position} of table {} is not stored",
                w.table.name
            ))
        })
    };
    let targets = columns
        .stored
        .iter()
        .map(|column| target(column.position))
        .collect::<Result<Vec<_>>>()?;
    let constant_targets = columns
        .constants
        .iter()
        .map(|(position, _)| target(*position))
        .collect::<Result<Vec<_>>>()?;
    let mut computed_reads = Vec::new();
    for (_, expr) in &columns.computed {
        for &position in expr.reads() {
            if let Ok(index) = w.stored.binary_search(&position)
                && !columns
                    .computed
                    .iter()
                    .any(|(computed, _)| *computed == position)
                && !computed_reads.contains(&(index, position))
            {
                computed_reads.push((index, position));
            }
        }
    }
    let values = w
        .stored
        .iter()
        .map(|&position| ColumnBuffer::new(&w.table.columns[position].data_type))
        .collect();
    Ok(Input {
        reader,
        mask,
        columns,
        targets,
        constant_targets,
        computed_reads,
        row: vec![Value::Null; w.table.columns.len()],
        scratch: Vec::new(),
        stored: w.stored.into(),
        next_granule: 0,
        values,
        held: Reservation::new(server),
        first: 0,
        at: 0,
        rows: 0,
        skips: GranuleSkips::default(),
    })
}

/** Select the first fully due recompression rule that changes an input codec. */
fn recompression(
    w: &TableWriter<'_>,
    files: &dyn FileStore,
    parts: &[&PartTtl],
) -> Result<Option<CodecSpec>> {
    if parts.is_empty() {
        return Ok(None);
    }
    let program = w.ttl.get(files, w.table)?;
    let now = crate::ttl::unix_nanos();
    for rule in &program.rules {
        let TtlActionProgram::Recompress(spec) = &rule.action else {
            continue;
        };
        let target = crate::ttl::codec(spec)?.name;
        let fully_due = parts.iter().all(|part| {
            crate::ttl::table_range(part, &rule.id)
                .and_then(|range| range.max)
                .is_some_and(|expiration| expiration <= now)
        });
        if fully_due && parts.iter().any(|part| part.codec != target) {
            return Ok(Some(spec.clone()));
        }
    }
    Ok(None)
}

/**
 * Merge the parts `inputs` of the table `w` writes (adjacent, oldest first), read from
 * `source` through the column changes `pending`, into a new part in the directory
 * `<table id>/<dir>` of the source's files, leaving out the rows their masks remove. When none
 * is left, the merged part has no rows: it stays to cover its inputs until they are removed.
 *
 * Rows come out in key order; rows with equal keys keep the order of their parts, and
 * within a part their own order, so a merge never reorders what an `INSERT` wrote. A
 * table without a key gets its inputs' rows one part after another. A single input is
 * rewritten without its removed rows (`OPTIMIZE TABLE ... FINAL`).
 *
 * The observer hears [`Point::MergeStarted`] first and [`Point::MergeGranuleWritten`]
 * after each granule written; after each, the merge stops when `cancel` is set.
 *
 * # Returns
 *
 * The part written, not yet durable, or `None` when the merge stopped at `cancel`; the
 * directory then holds a partial part, which the caller removes.
 *
 * # Errors
 *
 * * `FORMAT_ERROR` - an input holds other rows than its entry says, or its mask is
 *   damaged.
 * * The errors of reading the inputs ([`PartReader`]) and of writing the part
 *   ([`PartWriter`]); the directory then holds a partial part, which the caller removes.
 *
 * # Examples
 *
 * ```ignore
 * let merged = merge_parts(&writer, &source, &[], &parts[2..7], "tmp_merge_all_3_9_1_1", None)?.expect("no cancel");
 * assert_eq!(merged.part.rows, parts[2..7].iter().map(|p| p.rows - p.deleted).sum::<u64>());
 * ```
 */
#[allow(clippy::too_many_arguments)]
pub fn merge_parts<'f>(
    w: &TableWriter<'_>,
    source: &PartSource<'f>,
    pending: &[PendingCommand],
    inputs: &[Arc<PartEntry>],
    dir: &str,
    cancel: Option<&Cancel>,
    drop_tombstones: bool,
) -> Result<Option<FinishedPart<'f>>> {
    notify(w, Point::MergeStarted);
    let lifecycle_parts: Vec<&PartTtl> = inputs.iter().map(|part| &part.ttl).collect();
    let codec = recompression(w, source.files(), &lifecycle_parts)?;
    let mut parts = Vec::with_capacity(inputs.len());
    for record in inputs {
        let reader = source
            .open(record.name, w.table, w.key)?
            .with_read_ahead(ReadAhead::Selected);
        if reader.meta().rows != record.rows {
            return Err(Error::format(format!(
                "part {} of table {} holds {} rows, its entry {}",
                record.name,
                w.table.name,
                reader.meta().rows,
                record.rows
            )));
        }
        let mask = source.mask(record)?;
        parts.push(open_input(
            w,
            source.files(),
            pending,
            reader,
            record.name,
            mask,
            &source.memory(),
        )?);
    }
    let partition = crate::partition::PartPartitionMeta::merge_inputs(inputs);
    write_merged(
        w,
        source.files(),
        parts,
        dir,
        cancel,
        &source.memory(),
        codec,
        partition,
        drop_tombstones,
    )
}

/**
 * Write the one part `reader` reads, named `name` as far as its columns go, in the directory
 * `<table id>/<dir>`, without the rows `mask` removes: what a mutation does to a part it took
 * rows out of, on the way to its name.
 *
 * Single-part rewrites always preserve tombstones (`drop_tombstones = false`) because other
 * active parts may still exist in the same partition.
 *
 * # Returns
 *
 * As [`merge_parts`].
 *
 * # Errors
 *
 * As [`merge_parts`].
 */
#[allow(clippy::too_many_arguments)]
pub fn rewrite_part<'f>(
    w: &TableWriter<'_>,
    files: &'f dyn FileStore,
    pending: &[PendingCommand],
    reader: PartReader<'f>,
    name: PartName,
    mask: Option<Arc<RoaringTreemap>>,
    dir: &str,
    cancel: Option<&Cancel>,
) -> Result<Option<FinishedPart<'f>>> {
    let server = files.caches().get::<MemoryTracker>();
    let codec = recompression(w, files, &[&reader.meta().ttl])?;
    let partition = reader.meta().partition.clone();
    let input = open_input(w, files, pending, reader, name, mask, &server)?;
    write_merged(
        w,
        files,
        vec![input],
        dir,
        cancel,
        &server,
        codec,
        partition,
        false,
    )
}

/** The merge itself, of `parts`, opened (see [`merge_parts`]). */
#[allow(clippy::too_many_arguments)]
fn write_merged<'f>(
    w: &TableWriter<'_>,
    files: &'f dyn FileStore,
    mut parts: Vec<Input<'f>>,
    dir: &str,
    cancel: Option<&Cancel>,
    server: &MemoryTracker,
    codec: Option<CodecSpec>,
    partition: crate::partition::PartPartitionMeta,
    drop_tombstones: bool,
) -> Result<Option<FinishedPart<'f>>> {
    let cancelled = || cancel.is_some_and(Cancel::is_cancelled);
    let id = w.table.storage.table_id;
    // The key columns as indexes into the stored columns.
    let key: Vec<usize> = w
        .key
        .columns
        .iter()
        .filter_map(|c| w.stored.iter().position(|s| s == c))
        .collect();
    let mut heap: Vec<usize> = Vec::with_capacity(parts.len());
    for (i, part) in parts.iter_mut().enumerate() {
        if part.ready()? {
            heap.push(i);
        }
    }
    for at in (0..heap.len() / 2).rev() {
        sift_down(&mut heap, at, &parts, &key);
    }

    let granularity = w.settings.index_step;
    let ttl = w.ttl.get(files, w.table)?;
    let disk = files.disk_for_policy(&w.settings.storage_policy)?;
    let mut writer = PartWriter::create(
        files,
        &part_dir(id, dir),
        w.table,
        w.key,
        &w.settings,
        &disk,
    )?
    .with_ttl(ttl, w.table)
    .with_partition(partition)
    .with_indexes(w.indexes.get(files, w.table)?)?;
    if let Some(codec) = codec {
        writer = writer.with_codec(&codec)?;
    }
    let mut out: Vec<ColumnBuffer> = w
        .stored
        .iter()
        .map(|&position| ColumnBuffer::new(&w.table.columns[position].data_type))
        .collect();
    // The rows of a full output granule, in order: every flush writes a prefix of them.
    let in_order: Vec<u32> = (0..granularity as u32).collect();
    let mut output_held = Reservation::new(server);
    let mut lifecycle = LifecycleMerge::new(w, files, server)?;
    let mut buffered = 0usize;
    let mut granule_tombstones: Vec<bool> = Vec::new();
    if !w.merge_mode.is_active() {
        while let Some(&top) = heap.first() {
            let part = &mut parts[top];
            let (boundary, action) = lifecycle.action(&part.values, part.at)?;
            if let Some(row) = boundary {
                push_row(&mut out, w.stored, &row)?;
                buffered += 1;
            }
            if buffered == granularity {
                let allocated = out.iter().map(ColumnBuffer::allocated_bytes).sum::<u64>();
                output_held.grow(allocated)?;
                flush(
                    &mut writer,
                    &mut out,
                    &in_order[..buffered],
                    &mut lifecycle,
                    &[],
                )?;
                output_held.shrink(allocated);
                buffered = 0;
                notify(w, Point::MergeGranuleWritten);
                if cancelled() {
                    return Ok(None);
                }
            }
            let keep = match action {
                RowAction::Keep => true,
                RowAction::Delete | RowAction::Rollup(_) => false,
            };
            if keep {
                for (column, values) in out.iter_mut().zip(&part.values) {
                    column.push_from(values, part.at)?;
                }
                buffered += 1;
            }
            part.at += 1;
            if buffered == granularity {
                let allocated = out.iter().map(ColumnBuffer::allocated_bytes).sum::<u64>();
                output_held.grow(allocated)?;
                flush(
                    &mut writer,
                    &mut out,
                    &in_order[..buffered],
                    &mut lifecycle,
                    &[],
                )?;
                output_held.shrink(allocated);
                buffered = 0;
                notify(w, Point::MergeGranuleWritten);
                if cancelled() {
                    return Ok(None);
                }
            }
            if !part.ready()? {
                let last = heap.pop().expect("the heap has its top");
                if heap.is_empty() {
                    break;
                }
                heap[0] = last;
            }
            sift_down(&mut heap, 0, &parts, &key);
        }
    } else {
        let mut folder = MergeFolder::new(w.merge_mode, w.key, w.stored, drop_tombstones, server);
        let mut consumed_rows: usize = 0;
        let track_tombstones = !drop_tombstones && !lifecycle.program.columns.is_empty();
        while let Some(&top) = heap.first() {
            let part = &mut parts[top];
            let emitted = folder.push_from_buffers(&part.values, part.at)?;
            part.at += 1;
            consumed_rows += 1;
            if let Some(folded) = emitted
                && !emit_folded_row(
                    w,
                    folded,
                    drop_tombstones,
                    track_tombstones,
                    granularity,
                    &in_order,
                    &mut writer,
                    &mut out,
                    &mut buffered,
                    &mut granule_tombstones,
                    &mut output_held,
                    &mut lifecycle,
                    &cancelled,
                )?
            {
                return Ok(None);
            }
            if consumed_rows.is_multiple_of(4096) && cancelled() {
                return Ok(None);
            }
            if !part.ready()? {
                let last = heap.pop().expect("the heap has its top");
                if heap.is_empty() {
                    break;
                }
                heap[0] = last;
            }
            sift_down(&mut heap, 0, &parts, &key);
        }
        if let Some(folded) = folder.finish()
            && !emit_folded_row(
                w,
                folded,
                drop_tombstones,
                track_tombstones,
                granularity,
                &in_order,
                &mut writer,
                &mut out,
                &mut buffered,
                &mut granule_tombstones,
                &mut output_held,
                &mut lifecycle,
                &cancelled,
            )?
        {
            return Ok(None);
        }
    }
    if let Some(row) = lifecycle.finish_rollup()? {
        push_row(&mut out, w.stored, &row)?;
        if !granule_tombstones.is_empty() {
            granule_tombstones.push(false);
        }
        buffered += 1;
    }
    if buffered > 0 {
        let allocated = out.iter().map(ColumnBuffer::allocated_bytes).sum::<u64>();
        output_held.grow(allocated)?;
        flush(
            &mut writer,
            &mut out,
            &in_order[..buffered],
            &mut lifecycle,
            &granule_tombstones,
        )?;
        output_held.shrink(allocated);
        granule_tombstones.clear();
        notify(w, Point::MergeGranuleWritten);
        if cancelled() {
            return Ok(None);
        }
    }
    let finished = writer.finish()?;
    finished.sync_merged()?;
    Ok(Some(finished))
}

/**
 * Emit one folded row into `out`, respecting retained-tombstone TTL exemption and flushing
 * granules whenever `buffered == granularity`. Returns `Ok(false)` if cancelled.
 */
#[allow(clippy::too_many_arguments)]
fn emit_folded_row(
    w: &TableWriter<'_>,
    folded: FoldedRow,
    drop_tombstones: bool,
    track_tombstones: bool,
    granularity: usize,
    in_order: &[u32],
    writer: &mut PartWriter<'_>,
    out: &mut [ColumnBuffer],
    buffered: &mut usize,
    granule_tombstones: &mut Vec<bool>,
    output_held: &mut Reservation,
    lifecycle: &mut LifecycleMerge,
    cancelled: &impl Fn() -> bool,
) -> Result<bool> {
    let flush_if_full = |writer: &mut PartWriter<'_>,
                         out: &mut [ColumnBuffer],
                         buffered: &mut usize,
                         granule_tombstones: &mut Vec<bool>,
                         output_held: &mut Reservation,
                         lifecycle: &mut LifecycleMerge|
     -> Result<bool> {
        if *buffered < granularity {
            return Ok(true);
        }
        let allocated = out.iter().map(ColumnBuffer::allocated_bytes).sum::<u64>();
        output_held.grow(allocated)?;
        let res = flush(
            writer,
            out,
            &in_order[..*buffered],
            lifecycle,
            granule_tombstones,
        );
        output_held.shrink(allocated);
        res?;
        *buffered = 0;
        granule_tombstones.clear();
        notify(w, Point::MergeGranuleWritten);
        Ok(!cancelled())
    };

    if folded.is_tombstone && !drop_tombstones {
        // Preserved tombstones in partial merges must NEVER be purged by TTL deletion or
        // rollup so they continue to suppress older parts in the same partition.
        if let Some(row) = lifecycle.flush_active_rollup()? {
            push_row(out, w.stored, &row)?;
            if track_tombstones {
                granule_tombstones.push(false);
            }
            *buffered += 1;
            if !flush_if_full(
                writer,
                out,
                buffered,
                granule_tombstones,
                output_held,
                lifecycle,
            )? {
                return Ok(false);
            }
        }
        push_stored_row(out, folded.values)?;
        if track_tombstones {
            granule_tombstones.push(true);
        }
        *buffered += 1;
        return flush_if_full(
            writer,
            out,
            buffered,
            granule_tombstones,
            output_held,
            lifecycle,
        );
    }

    let (boundary, action) = lifecycle.action_on_stored(&folded.values)?;
    if let Some(row) = boundary {
        push_row(out, w.stored, &row)?;
        if track_tombstones {
            granule_tombstones.push(false);
        }
        *buffered += 1;
        if !flush_if_full(
            writer,
            out,
            buffered,
            granule_tombstones,
            output_held,
            lifecycle,
        )? {
            return Ok(false);
        }
    }
    if matches!(action, RowAction::Keep) {
        push_stored_row(out, folded.values)?;
        if track_tombstones {
            granule_tombstones.push(false);
        }
        *buffered += 1;
        return flush_if_full(
            writer,
            out,
            buffered,
            granule_tombstones,
            output_held,
            lifecycle,
        );
    }
    Ok(true)
}

/** Apply column expiration, then write and empty one output granule. */
fn flush(
    writer: &mut PartWriter<'_>,
    out: &mut [ColumnBuffer],
    rows: &[u32],
    lifecycle: &mut LifecycleMerge,
    tombstone_rows: &[bool],
) -> Result<()> {
    lifecycle.apply_columns(out, rows.len(), tombstone_rows)?;
    writer.write_granule(out, rows)?;
    out.iter_mut().for_each(ColumnBuffer::clear);
    Ok(())
}

/** Append one logical row to stored output column buffers. */
fn push_row(out: &mut [ColumnBuffer], stored: &[usize], row: &[Value]) -> Result<()> {
    for (index, &position) in stored.iter().enumerate() {
        out[index].push(row[position].clone())?;
    }
    Ok(())
}

/** Append one already stored-aligned row to stored output column buffers. */
fn push_stored_row(out: &mut [ColumnBuffer], values: Vec<Value>) -> Result<()> {
    for (buf, value) in out.iter_mut().zip(values) {
        buf.push(value)?;
    }
    Ok(())
}

/**
 * Whether the next row of input `a` comes before that of input `b`: a lesser key, or an
 * equal key in an older part.
 */
fn before(parts: &[Input<'_>], key: &[usize], a: usize, b: usize) -> bool {
    let (x, y) = (&parts[a], &parts[b]);
    for &column in key {
        match compare_key_rows(&x.values[column], x.at, &y.values[column], y.at) {
            Ordering::Less => return true,
            Ordering::Greater => return false,
            Ordering::Equal => {}
        }
    }
    a < b
}

/** Restore the heap order of `heap` (a min-heap by [`before`]) below `at`. */
fn sift_down(heap: &mut [usize], mut at: usize, parts: &[Input<'_>], key: &[usize]) {
    loop {
        let (left, right) = (2 * at + 1, 2 * at + 2);
        let mut first = at;
        if left < heap.len() && before(parts, key, heap[left], heap[first]) {
            first = left;
        }
        if right < heap.len() && before(parts, key, heap[right], heap[first]) {
            first = right;
        }
        if first == at {
            return;
        }
        heap.swap(at, first);
        at = first;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_storage::{RowExpr, TtlColumnProgram};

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

    #[test]
    fn column_ttl_rules_evaluate_against_pre_expiration_granule() {
        const DAY: u64 = 86_400;
        const SECOND_NS: i128 = 1_000_000_000;
        let now_secs = 2_000_000_000u64;
        let now_ns = i128::from(now_secs) * SECOND_NS;
        let two_days_ago = now_secs - 2 * DAY;

        // Case 1: Non-null DateTime expires after 1 day (resets to epoch 0), while payload
        // retains for 30 days. Payload must stay intact instead of seeing epoch 0 + 30 days.
        let dt = DataType::DateTime(None);
        let mut lifecycle = LifecycleMerge {
            program: Arc::new(TtlProgram {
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
            }),
            stored: Arc::from([0usize, 1usize]),
            types: vec![dt.clone(), DataType::String],
            row: vec![Value::Null; 2],
            now: now_ns,
            row_rules: false,
            rollup: None,
        };
        let mut out = vec![ColumnBuffer::new(&dt), ColumnBuffer::new(&DataType::String)];
        out[0].push(Value::UInt64(two_days_ago)).unwrap();
        out[1].push(Value::string("keep")).unwrap();
        lifecycle.apply_columns(&mut out, 1, &[]).unwrap();
        assert_eq!(out[0].value(0).unwrap(), Value::UInt64(0));
        assert_eq!(out[1].value(0).unwrap(), Value::string("keep"));

        // Case 2: Nullable(DateTime) expires to NULL in the same pass as a secret column
        // referencing it; secret must still expire instead of observing ts = NULL.
        let nullable_dt = DataType::Nullable(Arc::new(dt));
        let mut lifecycle_null = LifecycleMerge {
            program: Arc::new(TtlProgram {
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
                        ty: nullable_dt.clone(),
                    },
                ],
            }),
            stored: Arc::from([0usize, 1usize]),
            types: vec![nullable_dt.clone(), DataType::String],
            row: vec![Value::Null; 2],
            now: now_ns,
            row_rules: false,
            rollup: None,
        };
        let mut out_null = vec![
            ColumnBuffer::new(&nullable_dt),
            ColumnBuffer::new(&DataType::String),
        ];
        out_null[0].push(Value::UInt64(two_days_ago)).unwrap();
        out_null[1].push(Value::string("top-secret")).unwrap();
        lifecycle_null.apply_columns(&mut out_null, 1, &[]).unwrap();
        assert_eq!(out_null[0].value(0).unwrap(), Value::Null);
        assert_eq!(out_null[1].value(0).unwrap(), Value::string(""));
    }
}
