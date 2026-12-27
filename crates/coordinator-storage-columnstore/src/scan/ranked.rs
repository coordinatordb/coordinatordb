use super::*;
use coordinator_expr::{EvalExpr, SortKey};
use coordinator_storage::{RankTraversal, RankVisitor, RankedScan, RowAddress, ScanRequest};
use coordinator_types::Collation;
use std::borrow::Cow;
use std::sync::OnceLock;

struct ProjectedPart {
    id: u128,
    rows: Arc<RoaringTreemap>,
    granules: Vec<Range<u64>>,
}

pub(crate) struct RankedParts {
    snapshot: AddressSnapshot,
    ranges: Vec<OwnedRange>,
    read: Vec<usize>,
    prewhere: Option<coordinator_expr::EvalExpr>,
    /** Exact matching rows per part; absent parts keep their normal ranked traversal. */
    projection_rows: Vec<Option<ProjectedPart>>,
    order: Option<(bool, Arc<[DataType]>)>,
    keys: Vec<usize>,
    leading_stage_col: Option<usize>,
    threshold_index: Option<(usize, bool)>,
    filtered: bool,
    granules: u64,
    granules_precounted: bool,
    shared_files: OnceLock<Arc<SharedFiles>>,
}

impl RankedParts {
    pub(crate) fn new(
        snapshot: AddressSnapshot,
        req: &ScanRequest<'_>,
        keys: &[SortKey],
        filter: Option<&EvalExpr>,
        early_stop: bool,
    ) -> Option<Self> {
        let positions = keys
            .iter()
            .map(|k| match k.expr {
                EvalExpr::Column(i) => Some(i),
                _ => None,
            })
            .collect::<Option<Vec<_>>>();
        let desc = keys.first()?.desc;
        let physical = &snapshot.schema.shape.key;
        let ordered = early_stop
            && positions
                .as_ref()
                .is_some_and(|cols| physical.columns.starts_with(cols))
            && keys.iter().all(|k| {
                let ty = k.ty.remove_low_cardinality();
                let plain = ty.is_integer()
                    || ty.is_decimal()
                    || ty.is_string_or_fixed_string()
                    || ty.is_enum()
                    || ty.is_date_or_date_time()
                    || matches!(
                        ty,
                        DataType::Bool
                            | DataType::Time
                            | DataType::Time64(_)
                            | DataType::Interval(_)
                            | DataType::Uuid
                            | DataType::IPv4
                            | DataType::IPv6
                    );
                k.desc == desc
                    && k.collation == Collation::Binary
                    && (plain || k.order().null_order() == coordinator_types::NullOrder::Greatest)
            });
        // MinMax and ranked sorting must compare the same physical values.
        let leading = &keys[0];
        let ty = &leading.ty;
        let threshold_index = if early_stop
            && !ordered
            && !ty.holds_null()
            && leading.collation == Collation::Binary
            && (ty.is_integer()
                || ty.is_date_or_date_time()
                || ty.is_string_or_fixed_string()
                || matches!(ty, DataType::Time | DataType::Time64(_)))
            && let EvalExpr::Column(column) = leading.expr
            && let Some(stored) = snapshot.schema.shape.def.columns.get(column)
            && stored.data_type == *ty
        {
            snapshot
                .schema
                .shape
                .def
                .skipping_indexes()
                .iter()
                .position(|index| {
                    matches!(index.kind, SkippingIndexKind::MinMax)
                        && index.data_type == *ty
                        && index.dependencies == [column]
                        && matches!(&index.expr, coordinator_sql::Expr::Column { name, .. }
                        if name.eq_ignore_ascii_case(&stored.name))
                })
                .map(|i| (i, desc))
        } else {
            None
        };
        let mut read = keys
            .iter()
            .flat_map(|k| coordinator_expr::column_refs(&k.expr))
            .collect::<Vec<_>>();
        if let Some(filter) = filter {
            read.extend(coordinator_expr::column_refs(filter));
        }
        if let Some(expr) = req.prewhere {
            read.extend(coordinator_expr::column_refs(expr));
        }
        read.sort_unstable();
        read.dedup();
        let ranges = req
            .key_ranges
            .iter()
            .map(|r| OwnedRange::of(r, physical.primary_len))
            .collect();
        let granules = snapshot.parts.iter().map(|p| p.marks).sum();
        let binary_columns =
            positions.is_some() && keys.iter().all(|key| key.collation == Collation::Binary);
        // Enable key-first stage-0 pruning either on unfiltered scans or when PREWHERE
        // touches only the leading sort column (and `early_stop` proves safe deferral).
        let leading_stage_col = if binary_columns
            && read.len() > 1
            && req.runtime_filters.is_empty()
            && let Some(&leading) = positions.as_ref().and_then(|cols| cols.first())
        {
            let stage0_is_leading = match req.prewhere {
                None => filter.is_none(),
                Some(expr) if early_stop => {
                    let refs = coordinator_expr::column_refs(expr);
                    !refs.is_empty() && refs.iter().all(|&c| c == leading)
                }
                Some(_) => false,
            };
            stage0_is_leading.then_some(leading)
        } else {
            None
        };
        Some(Self {
            ranges,
            read,
            prewhere: req.prewhere.cloned(),
            projection_rows: Vec::new(),
            threshold_index,
            filtered: filter.is_some() || req.prewhere.is_some(),
            order: ordered.then(|| (desc, keys.iter().map(|k| k.ty.clone()).collect())),
            leading_stage_col,
            keys: positions.unwrap_or_default(),
            snapshot,
            granules,
            granules_precounted: false,
            shared_files: OnceLock::new(),
        })
    }

    /** Record planned part/granule totals once `RankedParts` is accepted for execution. */
    pub(crate) fn record_planned_metrics(&mut self, part_counts: Option<(u64, u64, u64)>) {
        if let Some(m) = &self.snapshot.metrics {
            if let Some((total, pruned_part, pruned_pk)) = part_counts {
                m.add_parts_total(total);
                m.add_parts_pruned_partition(pruned_part);
                m.add_parts_pruned_pk(pruned_pk);
            }
            if self.order.is_none() {
                let granules_total: u64 = self
                    .snapshot
                    .parts
                    .iter()
                    .filter(|p| may_hold(&self.snapshot.schema.shape.key, &self.ranges, p))
                    .map(|p| p.marks)
                    .sum();
                m.add_granules_total(granules_total);
                self.granules_precounted = true;
            }
        }
    }

    pub(crate) fn use_projections(
        &mut self,
        req: &ScanRequest<'_>,
        columns: &[usize],
        keys: &[SortKey],
        filter: Option<&EvalExpr>,
        retain: usize,
    ) -> Result<()> {
        let shape = &self.snapshot.schema.shape;
        if shape.def.projections().is_empty() {
            return Ok(());
        }
        let ordered = req.projection_ranges.is_empty()
            && self.order.is_none()
            && filter.is_none()
            && req.prewhere.is_none()
            && self.ranges.is_empty()
            && req.indexes.is_empty()
            && retain != 0
            && self.keys.len() == keys.len()
            && keys.iter().all(|k| {
                k.desc == keys[0].desc && k.collation == Collation::Binary && !k.ty.holds_null()
            })
            && shape
                .def
                .projections()
                .iter()
                .any(|p| p.aggregates.is_empty() && p.keys.starts_with(&self.keys));
        if req.projection_ranges.is_empty() && !ordered {
            return Ok(());
        }
        let source = PartSource::with_overlay(
            &*self.snapshot.files,
            self.snapshot.table_id,
            self.snapshot.overlay.clone(),
        )
        .with_metrics(self.snapshot.metrics.clone());
        for part in self.snapshot.parts.iter() {
            let selection =
                if !source.has_tx_changes(part.name) && may_hold(&shape.key, &self.ranges, part) {
                    let reader = source.open(part.name, &shape.def, &shape.key)?;
                    if ordered {
                        crate::part::projection::ranked_addresses(
                            &reader,
                            &shape.def,
                            &self.keys,
                            keys[0].desc,
                            0..reader.meta().granules,
                            retain,
                        )
                    } else {
                        let primary = primary_ranges(&shape.key, &self.ranges, &reader, part)?;
                        crate::part::projection::addresses(
                            &reader,
                            &shape.def,
                            columns,
                            req.projection_ranges,
                            &primary,
                        )
                    }
                } else {
                    None
                };
            if let Some((id, _)) = &selection {
                record_projection_used(self.snapshot.metrics.as_deref(), &shape.def, *id);
            }
            self.projection_rows
                .push(selection.map(|(id, rows)| ProjectedPart {
                    id,
                    granules: row_granule_ranges(&rows, part.layout()),
                    rows: Arc::new(rows),
                }));
        }
        Ok(())
    }

    /** Return the leading sort column when two-stage reading can skip non-leading columns. */
    fn leading_stage(&self) -> Option<usize> {
        self.leading_stage_col
    }

    fn cursor(
        &self,
        part: usize,
        range: Option<Range<u64>>,
        reverse: bool,
        task: Option<Arc<TaskLease>>,
        leading: Option<usize>,
    ) -> Result<PartsCursor<'_>> {
        let snapshot = &self.snapshot;
        let p = &snapshot.parts[part];
        let mut cursor = PartsCursor::new(
            PartSource::with_overlay(
                &*snapshot.files,
                snapshot.table_id,
                snapshot.overlay.clone(),
            ),
            snapshot.schema.clone(),
            snapshot.observer.as_deref(),
            self.read.clone(),
            self.ranges.clone(),
            &snapshot.indexes,
            self.prewhere.as_ref(),
            std::slice::from_ref(p),
        );
        cursor.with_metrics(snapshot.metrics.clone(), snapshot.part_tracker.clone());
        if self.granules_precounted {
            cursor.mark_granules_precounted();
        }
        let selected = self.projection_rows.get(part).and_then(Option::as_ref);
        if let Some(range) = range {
            let ranges = if let Some(selected) = selected {
                let spans = &selected.granules;
                let start = spans.partition_point(|span| span.end <= range.start);
                let end = spans.partition_point(|span| span.start < range.end);
                Cow::Borrowed(&spans[start..end])
            } else if self.ranges.is_empty() || snapshot.schema.shape.key.primary_len == 0 {
                Cow::Borrowed(std::slice::from_ref(&range))
            } else {
                let reader = cursor.source.open(
                    p.name,
                    &snapshot.schema.shape.def,
                    &snapshot.schema.shape.key,
                )?;
                Cow::Owned(primary_ranges(
                    &snapshot.schema.shape.key,
                    &self.ranges,
                    &reader,
                    p,
                )?)
            };
            cursor.parts = ranges
                .iter()
                .filter_map(|r| {
                    let slice = range.start.max(r.start)..range.end.min(r.end);
                    if slice.is_empty() {
                        return None;
                    }
                    let selection = if task.is_some() || selected.is_some() {
                        PartSelection::TaskGranules {
                            span: part,
                            range: slice,
                            rows: selected.map(|selection| selection.rows.clone()),
                        }
                    } else {
                        PartSelection::Granules(Some(slice))
                    };
                    Some((p.clone(), selection))
                })
                .collect::<Vec<_>>()
                .into_iter();
        } else if let Some(selected) = selected {
            cursor.parts =
                vec![(p.clone(), PartSelection::Rows((*selected.rows).clone()))].into_iter();
        }
        cursor.shared_files = task;
        cursor.open_part_with_leading(reverse, leading)?;
        Ok(cursor)
    }
}

/** One frontier per sorted part. Its bound is inclusive, so duplicate keys remain eligible. */
struct Frontier<'a> {
    bound: Cow<'a, [Value]>,
    address: RowAddress,
    cursor: Option<Box<PartsCursor<'a>>>,
    desc: bool,
    types: Arc<[DataType]>,
}
impl Frontier<'_> {
    fn key_bytes(&self) -> u64 {
        match &self.bound {
            Cow::Borrowed(_) => 0,
            Cow::Owned(values) => values
                .iter()
                .map(coordinator_types::value_bytes)
                .sum::<usize>() as u64,
        }
    }
}
impl Ord for Frontier<'_> {
    fn cmp(&self, other: &Self) -> Ordering {
        let cmp = compare_keys(&self.types, &self.bound, &other.bound);
        (if self.desc { cmp } else { cmp.reverse() })
            .then_with(|| other.bound.len().cmp(&self.bound.len()))
            .then_with(|| other.address.cmp(&self.address))
    }
}
impl PartialOrd for Frontier<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl PartialEq for Frontier<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}
impl Eq for Frontier<'_> {}

impl RankedScan for RankedParts {
    fn projection_layouts(&self) -> Vec<(Option<u128>, u64)> {
        let mut counts = std::collections::BTreeMap::new();
        for (index, part) in self.snapshot.parts.iter().enumerate() {
            if part.rows > part.deleted
                && may_hold(&self.snapshot.schema.shape.key, &self.ranges, part)
            {
                let id = self
                    .projection_rows
                    .get(index)
                    .and_then(Option::as_ref)
                    .map(|selected| selected.id);
                *counts.entry(id).or_insert(0) += 1;
            }
        }
        counts.into_iter().collect()
    }

    fn lanes(&self, workers: usize) -> usize {
        if self.order.is_some() {
            1
        } else {
            workers.min(self.granules as usize).max(1)
        }
    }

    fn uses_threshold(&self) -> bool {
        self.order.is_some() || self.threshold_index.is_some() || self.leading_stage().is_some()
    }

    fn visit(
        &self,
        lane: usize,
        lanes: usize,
        memory: &MemoryTracker,
        visitor: &mut dyn RankVisitor,
    ) -> Result<()> {
        let parts = &self.snapshot.parts;
        let schema = table_block_schema(&self.snapshot.schema);
        if let Some((desc, types)) = &self.order {
            let primary = self.snapshot.schema.shape.key.primary_types();
            let mut pending = BinaryHeap::new();
            let mut held = Reservation::new(memory);
            for (part, p) in parts.iter().enumerate() {
                if p.is_empty() || !may_hold(&self.snapshot.schema.shape.key, &self.ranges, p) {
                    continue;
                }
                let bound = if *desc { &p.max_key } else { &p.min_key };
                held.grow(size_of::<Frontier>() as u64)?;
                pending.push(Frontier {
                    bound: Cow::Borrowed(&bound[..bound.len().min(types.len())]),
                    address: RowAddress { part, row: 0 },
                    cursor: None,
                    types: types.clone(),
                    desc: *desc,
                });
            }
            while let Some(mut head) = pending.pop() {
                if visitor.stopped() {
                    break;
                }
                visitor.check()?;
                if !visitor.competitive(&head.bound, head.address) {
                    break;
                }
                held.shrink(head.key_bytes());
                let part = head.address.part;
                if head.cursor.is_none() {
                    head.cursor = Some(Box::new(self.cursor(part, None, *desc, None, None)?));
                }
                let cursor = head.cursor.as_mut().unwrap();
                let ready = if self.filtered && !primary.is_empty() {
                    cursor.reach_filtered_granule(true, None, |scan, granule| {
                        if visitor.threshold().is_none() {
                            return Ok(GranuleDecision::Read);
                        }
                        let row = if *desc {
                            0
                        } else {
                            scan.reader.meta().layout().first(granule)
                        };
                        scan.reader.with_primary_mark(
                            granule + u64::from(*desc),
                            primary,
                            |bound| {
                                if visitor.competitive(
                                    &bound[..bound.len().min(types.len())],
                                    RowAddress { part, row },
                                ) {
                                    GranuleDecision::Read
                                } else {
                                    GranuleDecision::End
                                }
                            },
                        )
                    })?
                } else {
                    cursor.reach_visible_granule(true)?
                };
                if !ready {
                    continue;
                }
                let scan = cursor.current.as_mut().unwrap();
                let block = scan_block(
                    scan,
                    &self.snapshot.schema.shape.def,
                    &schema,
                    scan.visible.clone(),
                    scan.rows,
                    false,
                )?;
                visitor.block(
                    &block,
                    part,
                    scan.first,
                    &scan.visible,
                    if *desc {
                        RankTraversal::Reverse
                    } else {
                        RankTraversal::Forward
                    },
                )?;
                let visible_edge = if *desc { 0 } else { block.rows() - 1 };
                let physical_edge = |key| {
                    let index = scan
                        .columns
                        .stored
                        .iter()
                        .position(|col| col.position == key)?;
                    if scan.compact.get(index) == Some(&true) {
                        return None;
                    }
                    let values = &scan.values[index];
                    let edge = if *desc { 0 } else { values.len() - 1 };
                    Some(values.value(edge))
                };
                let physical = self
                    .keys
                    .iter()
                    .copied()
                    .map(physical_edge)
                    .collect::<Option<Result<Vec<_>>>>();
                // All components must come from the same row. If sparse reads
                // omitted the physical edge, the visible edge is also conservative.
                head.bound = Cow::Owned(match physical {
                    Some(bound) => bound?,
                    None => self
                        .keys
                        .iter()
                        .map(|&k| block.column(k)?.value(visible_edge))
                        .collect::<Result<_>>()?,
                });
                head.address.row = if *desc {
                    0
                } else {
                    scan.reader
                        .meta()
                        .layout()
                        .first(scan.reader.meta().layout().granule(scan.first) + 1)
                };
                scan.row = scan.rows;
                if visitor.competitive(&head.bound, head.address) {
                    held.grow(head.key_bytes())?;
                    pending.push(head);
                }
            }
        } else {
            let size = self.granules.div_ceil(lanes as u64);
            let task = (lanes > 1).then(|| {
                let shared = self.shared_files.get_or_init(|| {
                    let mut base = 0;
                    let starts = parts
                        .iter()
                        .map(|p| {
                            let start = base;
                            base += p.marks;
                            start
                        })
                        .collect::<Vec<_>>();
                    let files = SharedFiles::new(
                        self.snapshot.observer.clone(),
                        parts.len(),
                        move |part, granule| ((starts[part] + granule) / size) as usize,
                    );
                    let _ = files.memory.set(memory.clone());
                    Arc::new(files)
                });
                Arc::new(TaskLease {
                    shared: shared.clone(),
                    id: lane,
                })
            });
            let start = size.saturating_mul(lane as u64);
            let end = start.saturating_add(size);
            let mut base = 0;
            for (part, p) in parts.iter().enumerate() {
                let lo = start.saturating_sub(base);
                let hi = end.saturating_sub(base).min(p.marks);
                base += p.marks;
                if lo >= hi || !may_hold(&self.snapshot.schema.shape.key, &self.ranges, p) {
                    continue;
                }
                let threshold_schedule = !self.filtered
                    && self.ranges.is_empty()
                    && self.snapshot.indexes.is_empty()
                    && self
                        .projection_rows
                        .get(part)
                        .is_none_or(|rows| rows.is_none())
                    && self.threshold_index.is_some();
                let leading = self.leading_stage();
                let mut cursor = self.cursor(part, Some(lo..hi), false, task.clone(), leading)?;
                if threshold_schedule && let Some((index, desc)) = self.threshold_index {
                    let def = &self.snapshot.schema.shape.def;
                    let index = &def.skipping_indexes()[index];
                    let mut held = Reservation::new(memory);
                    if let Some(scan) = &mut cursor.current
                        && let Some(schedule) = crate::part::skipping::ranked_granules(
                            &scan.reader,
                            index,
                            def.storage.metadata_revision,
                            lo..hi,
                            desc,
                            &mut held,
                        )?
                    {
                        for (granule, bound) in schedule {
                            if visitor.stopped() {
                                return Ok(());
                            }
                            let threshold = visitor.threshold();
                            if let Some(value) = &threshold {
                                let cmp =
                                    crate::key::compare_key_values(&index.data_type, &bound, value);
                                if if desc { cmp.is_lt() } else { cmp.is_gt() } {
                                    if let Some(m) = &self.snapshot.metrics {
                                        m.add_granules_pruned_index(1);
                                    }
                                    continue;
                                }
                            }
                            visitor.check()?;
                            prepare_granule(
                                &cursor.source,
                                &cursor.schema,
                                &schema,
                                true,
                                cursor.observer,
                                self.snapshot.metrics.as_deref(),
                                self.prewhere.is_some(),
                                scan,
                                granule,
                                leading.zip(threshold.as_ref()).map(|(leading, threshold)| {
                                    RankSelection {
                                        leading,
                                        threshold,
                                        visitor,
                                    }
                                }),
                            )?;
                            if scan.rows > 0 {
                                let block = scan_block(
                                    scan,
                                    def,
                                    &schema,
                                    scan.visible.clone(),
                                    scan.rows,
                                    false,
                                )?;
                                visitor.block(
                                    &block,
                                    part,
                                    scan.first,
                                    &scan.visible,
                                    RankTraversal::Unordered,
                                )?;
                            }
                        }
                        continue;
                    }
                }
                let mut checked_end = 0;
                let mut retained = Vec::new();
                loop {
                    if visitor.stopped() {
                        return Ok(());
                    }
                    let ready = if let Some((index, desc)) = self.threshold_index {
                        let def = &self.snapshot.schema.shape.def;
                        let rank = leading.map(|leading| (leading, &*visitor));
                        cursor.reach_filtered_granule(true, rank, |scan, granule| {
                            if granule >= checked_end {
                                let Some(value) = visitor.threshold() else {
                                    return Ok(GranuleDecision::Read);
                                };
                                let pending = &scan.granules.selected[scan.granules.next..];
                                retained.clear();
                                retained.push(granule);
                                retained.extend(pending.iter().take(31).copied());
                                checked_end = retained.last().copied().unwrap() + 1;
                                // Equal leading keys can still win on the remaining sort keys.
                                let predicate = coordinator_storage::SkipPredicate::Compare {
                                    component: None,
                                    op: if desc {
                                        coordinator_types::ComparisonOp::GreaterOrEquals
                                    } else {
                                        coordinator_types::ComparisonOp::LessOrEquals
                                    },
                                    value,
                                };
                                crate::part::skipping::prune(
                                    &scan.reader,
                                    &def.skipping_indexes()[index],
                                    &predicate,
                                    def.storage.metadata_revision,
                                    &mut retained,
                                )?;
                            }
                            Ok(if retained.binary_search(&granule).is_ok() {
                                GranuleDecision::Read
                            } else {
                                if let Some(m) = &self.snapshot.metrics {
                                    m.add_granules_pruned_index(1);
                                }
                                GranuleDecision::Skip
                            })
                        })?
                    } else if let Some(leading) = leading {
                        cursor.reach_filtered_granule(
                            true,
                            Some((leading, &*visitor)),
                            |_, _| {
                                if visitor.stopped() {
                                    return Ok(GranuleDecision::End);
                                }
                                visitor.check()?;
                                Ok(GranuleDecision::Read)
                            },
                        )?
                    } else {
                        cursor.reach_visible_granule(true)?
                    };
                    if !ready {
                        break;
                    }
                    visitor.check()?;
                    let scan = cursor.current.as_mut().unwrap();
                    let block = scan_block(
                        scan,
                        &self.snapshot.schema.shape.def,
                        &schema,
                        scan.visible.clone(),
                        scan.rows,
                        false,
                    )?;
                    visitor.block(
                        &block,
                        part,
                        scan.first,
                        &scan.visible,
                        RankTraversal::Unordered,
                    )?;
                    scan.row = scan.rows;
                }
            }
        }
        Ok(())
    }

    fn fetch_block(
        &self,
        addresses: &[RowAddress],
        columns: &[usize],
        schema: Arc<ColumnBlockSchema>,
        memory: &MemoryTracker,
        check: &dyn Fn() -> Result<()>,
    ) -> Result<ColumnBlock> {
        self.snapshot
            .fetch_block(addresses, columns, schema, memory, check)
    }
}
