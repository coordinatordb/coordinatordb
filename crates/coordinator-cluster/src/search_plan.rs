/*!
 * SQL classifier and query rewriter for distributed Vector, Full-Text BM25, and Hybrid RRF
 * search (`RoutePlan::SelectSearch`).
 *
 * Inspects parsed [`Select`] ASTs to detect single-table Top-K vector/BM25/weighted searches
 * and canonical multi-branch CTE `rrf_score(...)` hybrid queries targeting one distributed
 * user table. Any unsupported SQL shape returns `Ok(None)` so the router falls back cleanly
 * to standard scatter-merge or multi-stage distributed DAG execution.
 */

use std::collections::{HashMap, HashSet};

use coordinator_catalog::TableDef;
use coordinator_sql::{
    BinaryOp, CompoundOp, Distinct, Expr, FromClause, FunctionArgs, GroupByModifiers, InRhs,
    JoinConstraint, JoinKind, JoinTree, Layout, Limit, Literal, NullsOrder, NumberValue,
    OrderingTerm, OverClause, ResultColumn, Select, SelectBody, SelectCore, Setting,
    SortOrder as SqlSortOrder, TableOrSubquery, UnaryOp, format_expr, format_select,
};
use coordinator_types::{AGGREGATE_SPELLINGS, Collation, DataType, Result, SortOrder};

use crate::router::{is_system_database, resolve_table};
use crate::search_rpc::{
    Bm25TermStatsProbe, EffectiveSearchSettings, MAX_DISTRIBUTED_SEARCH_CANDIDATES_PER_SHARD,
    MAX_SEARCH_BRANCHES, MAX_TWO_PHASE_FETCH_ROWS, SearchScatterBranch,
};

/** Hidden column prefix for single-branch `ORDER BY` expressions absent from the `SELECT` list. */
const HIDDEN_SEARCH_SORT_PREFIX: &str = "__cdb_search_sort_";
/** Canonical alias for the raw branch signal score in Phase-1 Hybrid RRF queries. */
const RRF_SCORE_ALIAS: &str = "__cdb_rrf_score";
/** Hidden alias prefix for additional branch tie-breaker keys in Phase-1 Hybrid RRF queries. */
const RRF_TIE_PREFIX: &str = "__cdb_rrf_tie_";
/** Minimum number of deferrable non-key columns that activates Two-Phase Fetch even for narrow types. */
const WIDE_PROJECTION_TWO_PHASE_THRESHOLD: usize = 8;

/** High-level distributed search category reported in `EXPLAIN` and `EXPLAIN ANALYZE`. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SearchKind {
    /** Single-table vector distance / similarity Top-K search. */
    Vector,
    /** Single-table full-text `bm25(...)` Top-K search. */
    Bm25,
    /** Multi-branch CTE Reciprocal Rank Fusion (`rrf_score(...)`) hybrid search. */
    HybridRrf,
    /** Single-table scalar weighted expression combining `bm25(...)` and/or vector signals. */
    HybridWeighted,
}

impl SearchKind {
    /** Machine-readable kind string used in `EXPLAIN` / `EXPLAIN ANALYZE` JSON output. */
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Vector => "vector",
            Self::Bm25 => "bm25",
            Self::HybridRrf => "hybrid_rrf",
            Self::HybridWeighted => "hybrid_weighted",
        }
    }

    /** Human-readable display title used in `EXPLAIN` TREE / TEXT headers. */
    pub const fn title(self) -> &'static str {
        match self {
            Self::Vector => "Vector Top-K",
            Self::Bm25 => "BM25 Top-K",
            Self::HybridRrf => "Hybrid RRF",
            Self::HybridWeighted => "Hybrid Weighted",
        }
    }
}

/** Signal type of one search branch. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SignalKind {
    /** Vector similarity / distance function (canonical metric name). */
    Vector { metric: &'static str },
    /** Full-text `bm25(column, query)` call. */
    Bm25 { column: String, query: String },
    /** Scalar arithmetic combination containing at least one `bm25(...)` call. */
    WeightedHybrid {
        bm25_probes: Vec<Bm25TermStatsProbe>,
    },
}

impl SignalKind {
    /** Short label used in `EXPLAIN` branch descriptions. */
    pub const fn label(&self) -> &'static str {
        match self {
            Self::Vector { .. } => "Vector",
            Self::Bm25 { .. } => "BM25",
            Self::WeightedHybrid { .. } => "Weighted",
        }
    }
}

/** Where a single-branch `ORDER BY` sort key resides in the Phase-1 projection. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SearchSortTarget {
    VisibleIndex(usize),
    ByName(String),
    Hidden(usize),
}

/** One resolved sort key for single-branch coordinator merge. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SearchSortKey {
    pub target: SearchSortTarget,
    pub order: SortOrder,
}

/** Single-branch distributed search plan (`Vector`, `Bm25`, or `HybridWeighted`). */
#[derive(Debug, Clone)]
pub(crate) struct SingleBranchPlan {
    pub signal: SignalKind,
    pub from: FromClause,
    pub table_alias: Option<String>,
    pub where_clause: Option<Expr>,
    pub columns: Vec<ResultColumn>,
    pub order_by: Vec<OrderingTerm>,
    pub sort_keys: Vec<SearchSortKey>,
    pub hidden_sort_exprs: Vec<Expr>,
    pub has_star: bool,
    pub signal_description: String,
}

/** One signal branch inside a multi-branch distributed `HybridRrf` plan. */
#[derive(Debug, Clone)]
pub(crate) struct RrfBranchPlan {
    pub branch_id: u16,
    pub signal: SignalKind,
    pub from: FromClause,
    pub where_clause: Option<Expr>,
    /** Base-table expressions corresponding 1-to-1 with outer `GROUP BY` keys. */
    pub group_key_exprs: Vec<Expr>,
    /** Primary raw signal score expression (`bm25(...)` or vector distance). */
    pub score_expr: Expr,
    /** Sort order for `score_expr` (`DESC` for BM25/dot_product, `ASC` for cosine/L2). */
    pub score_order: SortOrder,
    /** Additional tie-breaker `(expr, order)` terms after `score_expr`. */
    pub tie_breakers: Vec<(Expr, SortOrder)>,
    /** Extra passthrough expressions matching outer extra columns (for 1-phase). */
    pub extra_col_exprs: Vec<Expr>,
    /** Logical branch candidate limit (`LIMIT K_b` from the hits CTE). */
    pub branch_limit: usize,
    /** Reciprocal-rank constant `k` (`rrf_score(rank, k)`, default `60`). */
    pub rrf_k: u64,
    /** Multiplicative branch weight in outer `sum(w * rrf_score(...))` (default `1.0`). */
    pub weight: f64,
    /** Human-readable branch expression summary for `EXPLAIN`. */
    pub description: String,
}

/** One output column specification for the outer `HybridRrf` projection. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RrfOuterOutput {
    /** Value from `FusionKey[key_idx]`. */
    GroupKey { name: String, key_idx: usize },
    /** Coordinator-computed global `sum(w * rrf_score(rank, k))` (`Float64`). */
    RrfScore { name: String },
    /** Base-table column carried via Phase-1 branch passthrough or Phase-2 locator fetch. */
    ExtraColumn {
        name: String,
        source_column: String,
        extra_idx: usize,
    },
}

impl RrfOuterOutput {
    pub(crate) fn output_name(&self) -> &str {
        match self {
            Self::GroupKey { name, .. }
            | Self::RrfScore { name }
            | Self::ExtraColumn { name, .. } => name,
        }
    }
}

/** Multi-branch CTE Reciprocal Rank Fusion (`rrf_score`) distributed search plan. */
#[derive(Debug, Clone)]
pub(crate) struct HybridRrfPlan {
    pub branches: Vec<RrfBranchPlan>,
    /** Logical output columns of the outer `SELECT` in exact projection order. */
    pub outer_outputs: Vec<RrfOuterOutput>,
    /** Outer `ORDER BY` terms as `(outer_output_idx, SortOrder)`. */
    pub outer_sort_keys: Vec<(usize, SortOrder)>,
}

/** Execution mode payload of [`DistributedSearchPlan`]. */
#[derive(Debug, Clone)]
pub(crate) enum SearchPlanMode {
    SingleBranch(Box<SingleBranchPlan>),
    HybridRrf(Box<HybridRrfPlan>),
}

/**
 * Classified distributed Top-K search plan stored inside `RoutePlan::SelectSearch` and
 * `RoutePlan::ExplainSearchDistributed`.
 */
#[derive(Debug, Clone)]
pub(crate) struct DistributedSearchPlan {
    pub kind: SearchKind,
    pub db: String,
    pub table: String,
    pub limit: usize,
    pub offset: usize,
    pub original_sql: String,
    pub select_settings: Vec<Setting>,
    /** Deduplicated `(column, query)` probes for optional Step-A global BM25 IDF. */
    pub bm25_probes: Vec<Bm25TermStatsProbe>,
    pub mode: SearchPlanMode,
}

/**
 * Concrete how-to-stitch mapping for one final output column after Phase 1 (+ optional Phase 2).
 */
#[derive(Debug, Clone)]
pub(crate) enum OutputColumnSource {
    /** Taken directly from Phase-1 row column `phase1_idx`. */
    Phase1 { phase1_idx: usize },
    /** Taken from Phase-2 fetched payload block column `payload_pos` (`table_col_idx` in `TableDef`). */
    Phase2 {
        payload_pos: usize,
        name: String,
        data_type: DataType,
    },
    /** For `HybridRrf`: taken from `FusionKey[key_idx]`. */
    RrfGroupKey { key_idx: usize, name: String },
    /** For `HybridRrf`: coordinator-computed `Float64` global RRF score. */
    RrfScore { name: String },
    /** For `HybridRrf` 1-phase: taken from winning hit's extra value slot `extra_idx`. */
    RrfExtraPhase1 { extra_idx: usize, name: String },
}

/**
 * Concrete Phase-1 / Phase-2 execution plan derived from [`DistributedSearchPlan`],
 * `TableDef`, and [`EffectiveSearchSettings`].
 */
#[derive(Debug, Clone)]
pub(crate) struct ResolvedSearchExecution {
    /** Whether Two-Phase Fetch is active for this attempt. */
    pub two_phase: bool,
    /** Rewritten Phase-1 branch requests to send to local and remote shards. */
    pub branches: Vec<SearchScatterBranch>,
    /** Per-branch effective `shard_limit` (after `oversample` and safety cap). */
    pub shard_limits: Vec<usize>,
    /** Per-branch original logical limit (`K + M` for single-branch, `K_b` for RRF). */
    pub logical_limits: Vec<usize>,
    /** Zero-based `TableDef` column indices to materialize in Phase 2 (empty if 1-phase). */
    pub phase2_table_columns: Vec<usize>,
    /** Column names of `phase2_table_columns` (for `EXPLAIN` rendering). */
    pub phase2_column_names: Vec<String>,
    /** Final output assembly plan in exact visible `SELECT` order. */
    pub output_sources: Vec<OutputColumnSource>,
    /** Resolved Phase-1 sort keys for single-branch queries (`(phase1_col_idx, SortOrder)`). */
    pub single_sort_keys: Vec<(SearchSortTarget, SortOrder)>,
    /** Number of hidden trailing sort columns (excluding `_row_locator`) in single-branch Phase 1. */
    pub single_hidden_sort_count: usize,
    /** For `HybridRrf`: number of group key columns at the front of each branch's Phase-1 row. */
    pub rrf_group_key_count: usize,
    /** For `HybridRrf`: per-branch `extra_col_phase1_start` index when `!two_phase`. */
    pub rrf_branch_extra_start: Vec<usize>,
}

/**
 * Return whether `ty` is considered a heavy payload column that benefits from Two-Phase Fetch
 * late materialization by [`RowLocator`](coordinator_storage::RowLocator).
 */
pub(crate) fn is_heavy_payload_type(ty: &DataType) -> bool {
    match ty {
        DataType::Nullable(inner) | DataType::LowCardinality(inner) => is_heavy_payload_type(inner),
        DataType::String
        | DataType::Array(_)
        | DataType::Json(_)
        | DataType::Map(_)
        | DataType::Tuple(_)
        | DataType::Nested(_)
        | DataType::Variant(_)
        | DataType::Dynamic { .. }
        | DataType::QBit(_)
        | DataType::Geo(_)
        | DataType::Bitmap => true,
        DataType::FixedString(n) => *n > 64,
        _ => false,
    }
}

/**
 * Compute per-shard candidate fetch limit for a branch with logical limit `base_limit` and
 * `oversample` factor, clamped to [`MAX_DISTRIBUTED_SEARCH_CANDIDATES_PER_SHARD`].
 */
pub(crate) fn compute_shard_limit(base_limit: usize, oversample: u64) -> usize {
    if base_limit == 0 {
        return 0;
    }
    let mult = usize::try_from(oversample.max(1)).unwrap_or(1);
    base_limit
        .saturating_mul(mult)
        .min(MAX_DISTRIBUTED_SEARCH_CANDIDATES_PER_SHARD)
}

impl DistributedSearchPlan {
    /**
     * Resolve this AST-level search plan into concrete Phase-1 shard branch queries and
     * optional Phase-2 `FetchByLocator` payload column bindings.
     *
     * Two-Phase Fetch activates only when `allow_two_phase` is `true`, `eff.two_phase` is
     * `true`, `remote_shard_count > 0`, `limit > 0`, `limit + offset <= MAX_TWO_PHASE_FETCH_ROWS`,
     * `table_def` is available, and the projection includes at least one deferrable heavy
     * payload column (or at least 8 deferrable non-key columns).
     */
    pub(crate) fn resolve_execution(
        &self,
        table_def: Option<&TableDef>,
        eff: &EffectiveSearchSettings,
        remote_shard_count: usize,
        allow_two_phase: bool,
    ) -> ResolvedSearchExecution {
        let two_phase_eligible = allow_two_phase
            && eff.two_phase
            && remote_shard_count > 0
            && self.limit > 0
            && self.limit.saturating_add(self.offset) <= MAX_TWO_PHASE_FETCH_ROWS
            && table_def.is_some();

        match &self.mode {
            SearchPlanMode::SingleBranch(sb) => {
                self.resolve_single_branch(sb, table_def, eff, two_phase_eligible)
            }
            SearchPlanMode::HybridRrf(rrf) => {
                self.resolve_hybrid_rrf(rrf, table_def, eff, two_phase_eligible)
            }
        }
    }

    fn resolve_single_branch(
        &self,
        sb: &SingleBranchPlan,
        table_def: Option<&TableDef>,
        eff: &EffectiveSearchSettings,
        two_phase_eligible: bool,
    ) -> ResolvedSearchExecution {
        let logical_limit = self.limit.saturating_add(self.offset);
        // For single-branch Vector / Weighted queries, oversample helps compensate for
        // approximate HNSW graphs across shards; exact BM25 with global IDF only needs
        // `limit + offset` (oversample=1 is already exact), though respecting `oversample`
        // for Vector/HybridWeighted and `limit + offset` for pure BM25 keeps traffic minimal.
        let shard_limit = match self.kind {
            SearchKind::Bm25 => logical_limit.min(MAX_DISTRIBUTED_SEARCH_CANDIDATES_PER_SHARD),
            SearchKind::Vector | SearchKind::HybridWeighted | SearchKind::HybridRrf => {
                compute_shard_limit(logical_limit, eff.oversample)
            }
        };

        // Expand `SELECT *` / `SELECT t.*` into explicit base columns when TableDef is known
        // and two-phase is eligible so heavy columns can be deferred cleanly.
        let expanded_cols: Vec<ResultColumn> = if two_phase_eligible && sb.has_star {
            if let Some(def) = table_def {
                expand_star_columns(&sb.columns, def, sb.table_alias.as_deref())
            } else {
                sb.columns.clone()
            }
        } else {
            sb.columns.clone()
        };

        // Identify visible column indices used in ORDER BY so they remain in Phase 1.
        let mut sort_visible_indices: HashSet<usize> = HashSet::new();
        let mut sort_names: HashSet<String> = HashSet::new();
        for key in &sb.sort_keys {
            match &key.target {
                SearchSortTarget::VisibleIndex(i) => {
                    sort_visible_indices.insert(*i);
                }
                SearchSortTarget::ByName(n) => {
                    sort_names.insert(n.to_ascii_lowercase());
                }
                SearchSortTarget::Hidden(_) => {}
            }
        }

        // Collect bare unqualified identifiers referenced by ORDER BY expressions or by any
        // non-direct-column SELECT expression so we never defer an aliased column that Phase-1
        // expressions still reference by its SELECT alias (e.g. `title AS t, length(t)` or
        // `ORDER BY score DESC, lower(t)`).
        let mut referenced_aliases: HashSet<String> = HashSet::new();
        for term in &sb.order_by {
            collect_bare_column_refs(&term.expr, &mut referenced_aliases);
        }
        if let Some(def) = table_def {
            for col in &expanded_cols {
                if let ResultColumn::Expr { expr, .. } = col
                    && match_direct_table_column(expr, def, sb.table_alias.as_deref()).is_none()
                {
                    collect_bare_column_refs(expr, &mut referenced_aliases);
                }
            }
        }

        // Candidate deferrable columns when two-phase is eligible.
        let mut defer_info: Vec<Option<(usize, String, DataType)>> =
            vec![None; expanded_cols.len()];
        let mut defer_count = 0usize;
        let mut has_heavy_defer = false;

        if two_phase_eligible
            && let Some(def) = table_def
            && !expanded_cols
                .iter()
                .any(|c| matches!(c, ResultColumn::Star(_) | ResultColumn::TableStar(_, _)))
        {
            for (vis_idx, col) in expanded_cols.iter().enumerate() {
                if sort_visible_indices.contains(&vis_idx) {
                    continue;
                }
                let ResultColumn::Expr { expr, alias } = col else {
                    continue;
                };
                if let Some(a) = alias {
                    let lower = a.to_ascii_lowercase();
                    if sort_names.contains(&lower) || referenced_aliases.contains(&lower) {
                        continue;
                    }
                }
                let Some((col_idx, col_def)) =
                    match_direct_table_column(expr, def, sb.table_alias.as_deref())
                else {
                    continue;
                };
                // Virtual `ALIAS` columns and computed-default columns cannot be fetched
                // directly by `RowLocator` in Phase 2; keep them evaluated in Phase 1.
                if !def.stores_column(col_idx) || col_def.has_computed_default() {
                    continue;
                }
                if alias.is_none() && sort_names.contains(&col_def.name.to_ascii_lowercase()) {
                    continue;
                }
                let out_name = alias.clone().unwrap_or_else(|| col_def.name.clone());
                let heavy = is_heavy_payload_type(&col_def.data_type);
                if heavy {
                    has_heavy_defer = true;
                }
                defer_count += 1;
                defer_info[vis_idx] = Some((col_idx, out_name, col_def.data_type.clone()));
            }
        }

        let use_two_phase = two_phase_eligible
            && (has_heavy_defer || defer_count >= WIDE_PROJECTION_TWO_PHASE_THRESHOLD);

        let mut phase1_columns: Vec<ResultColumn> = Vec::new();
        let mut output_sources: Vec<OutputColumnSource> = Vec::with_capacity(expanded_cols.len());
        let mut phase2_table_columns: Vec<usize> = Vec::new();
        let mut phase2_column_names: Vec<String> = Vec::new();
        let mut table_col_to_payload_pos: HashMap<usize, usize> = HashMap::new();
        let mut visible_to_phase1: Vec<Option<usize>> = vec![None; expanded_cols.len()];

        if use_two_phase {
            for (vis_idx, col) in expanded_cols.iter().enumerate() {
                if let Some((table_col_idx, ref out_name, ref data_type)) = defer_info[vis_idx] {
                    // Defer heavy columns, or all deferrable columns when wide projection triggers.
                    let should_defer = is_heavy_payload_type(data_type)
                        || defer_count >= WIDE_PROJECTION_TWO_PHASE_THRESHOLD;
                    if should_defer {
                        let payload_pos = match table_col_to_payload_pos.get(&table_col_idx) {
                            Some(&pos) => pos,
                            None => {
                                let pos = phase2_table_columns.len();
                                phase2_table_columns.push(table_col_idx);
                                phase2_column_names.push(
                                    table_def
                                        .and_then(|d| d.columns.get(table_col_idx))
                                        .map_or_else(|| out_name.clone(), |c| c.name.clone()),
                                );
                                table_col_to_payload_pos.insert(table_col_idx, pos);
                                pos
                            }
                        };
                        output_sources.push(OutputColumnSource::Phase2 {
                            payload_pos,
                            name: out_name.clone(),
                            data_type: data_type.clone(),
                        });
                        continue;
                    }
                }
                let p1_idx = phase1_columns.len();
                phase1_columns.push(col.clone());
                visible_to_phase1[vis_idx] = Some(p1_idx);
                output_sources.push(OutputColumnSource::Phase1 { phase1_idx: p1_idx });
            }
        } else {
            for (vis_idx, col) in sb.columns.iter().enumerate() {
                let p1_idx = phase1_columns.len();
                phase1_columns.push(col.clone());
                visible_to_phase1[vis_idx] = Some(p1_idx);
                output_sources.push(OutputColumnSource::Phase1 { phase1_idx: p1_idx });
            }
        }

        // Append hidden sort expressions after Phase-1 visible columns.
        let hidden_start = phase1_columns.len();
        for (h_idx, expr) in sb.hidden_sort_exprs.iter().enumerate() {
            phase1_columns.push(ResultColumn::Expr {
                expr: expr.clone(),
                alias: Some(format!("{HIDDEN_SEARCH_SORT_PREFIX}{h_idx}")),
            });
        }

        // Remap sort targets into Phase-1 column coordinates.
        let mut resolved_sort_keys = Vec::with_capacity(sb.sort_keys.len());
        let mut rewritten_order_by = sb.order_by.clone();
        for (term_idx, key) in sb.sort_keys.iter().enumerate() {
            let remapped_target = match &key.target {
                SearchSortTarget::VisibleIndex(orig_vis) => {
                    let p1_idx = visible_to_phase1
                        .get(*orig_vis)
                        .and_then(|v| *v)
                        .unwrap_or(*orig_vis);
                    // Rewrite bare 1-based ordinal in ORDER BY when earlier columns were deferred.
                    if let Some(term) = rewritten_order_by.get_mut(term_idx)
                        && matches!(
                            term.expr,
                            Expr::Literal(Literal::Number(ref n))
                                if matches!(n.value, NumberValue::UInt64(_))
                        )
                    {
                        term.expr = Expr::Literal(Literal::number((p1_idx + 1) as u64));
                    }
                    SearchSortTarget::VisibleIndex(p1_idx)
                }
                SearchSortTarget::ByName(name) => SearchSortTarget::ByName(name.clone()),
                SearchSortTarget::Hidden(h) => SearchSortTarget::VisibleIndex(hidden_start + *h),
            };
            resolved_sort_keys.push((remapped_target, key.order));
        }

        // Ensure Phase-1 SELECT always projects at least one column (e.g. if all visible columns
        // were deferred and ORDER BY referenced a hidden expression, hidden_sort_exprs already
        // populated phase1_columns; otherwise project a constant 1).
        if phase1_columns.is_empty() {
            phase1_columns.push(ResultColumn::Expr {
                expr: Expr::Literal(Literal::number(1u64)),
                alias: Some("__cdb_search_dummy".to_owned()),
            });
        }

        let phase1_select = Select {
            with: None,
            body: SelectBody::Select(SelectCore::Query {
                distinct: Distinct::All,
                columns: phase1_columns,
                from: Some(sb.from.clone()),
                array_joins: Vec::new(),
                where_clause: sb.where_clause.clone(),
                group_by: Vec::new(),
                group_by_modifiers: GroupByModifiers::default(),
                having: None,
                windows: Vec::new(),
                qualify: None,
                order_by: rewritten_order_by,
                interpolate: None,
                limit_by: None,
                limit: Some(Box::new(Limit {
                    limit: Some(Expr::Literal(Literal::number(shard_limit as u64))),
                    offset: None,
                    with_ties: false,
                })),
            }),
            settings: Vec::new(),
        };

        let branch_sql = format_select(&phase1_select, Layout::OneLine);
        let branch = SearchScatterBranch {
            branch_id: 0,
            sql: branch_sql,
            include_row_locator: use_two_phase,
        };

        ResolvedSearchExecution {
            two_phase: use_two_phase,
            branches: vec![branch],
            shard_limits: vec![shard_limit],
            logical_limits: vec![logical_limit],
            phase2_table_columns,
            phase2_column_names,
            output_sources,
            single_sort_keys: resolved_sort_keys,
            single_hidden_sort_count: sb.hidden_sort_exprs.len(),
            rrf_group_key_count: 0,
            rrf_branch_extra_start: Vec::new(),
        }
    }

    fn resolve_hybrid_rrf(
        &self,
        rrf: &HybridRrfPlan,
        table_def: Option<&TableDef>,
        eff: &EffectiveSearchSettings,
        two_phase_eligible: bool,
    ) -> ResolvedSearchExecution {
        // Identify which outer `ExtraColumn` entries are NOT used in outer `ORDER BY`
        // and map to base-table columns eligible for Phase-2 deferred fetch.
        let sort_output_indices: HashSet<usize> =
            rrf.outer_sort_keys.iter().map(|(idx, _)| *idx).collect();

        let mut defer_extra: Vec<Option<(usize, String, DataType)>> =
            vec![None; rrf.outer_outputs.len()];
        let mut defer_count = 0usize;
        let mut has_heavy_defer = false;

        if two_phase_eligible && let Some(def) = table_def {
            for (out_idx, out_spec) in rrf.outer_outputs.iter().enumerate() {
                if sort_output_indices.contains(&out_idx) {
                    continue;
                }
                let RrfOuterOutput::ExtraColumn {
                    name,
                    source_column,
                    ..
                } = out_spec
                else {
                    continue;
                };
                if let Some((col_idx, col_def)) = lookup_table_column(def, source_column)
                    && def.stores_column(col_idx)
                    && !col_def.has_computed_default()
                {
                    if is_heavy_payload_type(&col_def.data_type) {
                        has_heavy_defer = true;
                    }
                    defer_count += 1;
                    defer_extra[out_idx] = Some((col_idx, name.clone(), col_def.data_type.clone()));
                }
            }
        }

        let use_two_phase = two_phase_eligible
            && (has_heavy_defer || defer_count >= WIDE_PROJECTION_TWO_PHASE_THRESHOLD);

        // Build output sources and track which `extra_idx` values still need Phase-1 transport.
        let mut phase2_table_columns: Vec<usize> = Vec::new();
        let mut phase2_column_names: Vec<String> = Vec::new();
        let mut table_col_to_payload_pos: HashMap<usize, usize> = HashMap::new();
        let mut phase1_extra_indices: Vec<usize> = Vec::new();
        let mut orig_extra_to_phase1_slot: HashMap<usize, usize> = HashMap::new();
        let mut output_sources: Vec<OutputColumnSource> =
            Vec::with_capacity(rrf.outer_outputs.len());

        for (out_idx, out_spec) in rrf.outer_outputs.iter().enumerate() {
            match out_spec {
                RrfOuterOutput::GroupKey { name, key_idx } => {
                    output_sources.push(OutputColumnSource::RrfGroupKey {
                        key_idx: *key_idx,
                        name: name.clone(),
                    });
                }
                RrfOuterOutput::RrfScore { name } => {
                    output_sources.push(OutputColumnSource::RrfScore { name: name.clone() });
                }
                RrfOuterOutput::ExtraColumn {
                    name, extra_idx, ..
                } => {
                    if use_two_phase
                        && let Some((table_col_idx, ref out_name, ref data_type)) =
                            defer_extra[out_idx]
                        && (is_heavy_payload_type(data_type)
                            || defer_count >= WIDE_PROJECTION_TWO_PHASE_THRESHOLD)
                    {
                        let payload_pos = match table_col_to_payload_pos.get(&table_col_idx) {
                            Some(&pos) => pos,
                            None => {
                                let pos = phase2_table_columns.len();
                                phase2_table_columns.push(table_col_idx);
                                phase2_column_names.push(
                                    table_def
                                        .and_then(|d| d.columns.get(table_col_idx))
                                        .map_or_else(|| out_name.clone(), |c| c.name.clone()),
                                );
                                table_col_to_payload_pos.insert(table_col_idx, pos);
                                pos
                            }
                        };
                        output_sources.push(OutputColumnSource::Phase2 {
                            payload_pos,
                            name: out_name.clone(),
                            data_type: data_type.clone(),
                        });
                        continue;
                    }
                    let slot = match orig_extra_to_phase1_slot.get(extra_idx) {
                        Some(&s) => s,
                        None => {
                            let s = phase1_extra_indices.len();
                            phase1_extra_indices.push(*extra_idx);
                            orig_extra_to_phase1_slot.insert(*extra_idx, s);
                            s
                        }
                    };
                    output_sources.push(OutputColumnSource::RrfExtraPhase1 {
                        extra_idx: slot,
                        name: name.clone(),
                    });
                }
            }
        }

        let group_key_count = rrf.branches.first().map_or(0, |b| b.group_key_exprs.len());

        let mut branches = Vec::with_capacity(rrf.branches.len());
        let mut shard_limits = Vec::with_capacity(rrf.branches.len());
        let mut logical_limits = Vec::with_capacity(rrf.branches.len());
        let mut rrf_branch_extra_start = Vec::with_capacity(rrf.branches.len());

        for branch in &rrf.branches {
            let shard_limit = compute_shard_limit(branch.branch_limit, eff.oversample);
            shard_limits.push(shard_limit);
            logical_limits.push(branch.branch_limit);

            // Phase-1 layout per RRF branch:
            // [0..group_key_count]: group key expressions
            // [group_key_count]: raw signal score AS __cdb_rrf_score
            // [group_key_count+1 .. +tie_count]: branch tie-breaker expressions
            // [..]: non-deferred extra columns (if any)
            // [trailing]: _row_locator (if use_two_phase)
            let mut cols: Vec<ResultColumn> = Vec::with_capacity(
                group_key_count + 1 + branch.tie_breakers.len() + phase1_extra_indices.len(),
            );
            for (k_idx, expr) in branch.group_key_exprs.iter().enumerate() {
                cols.push(ResultColumn::Expr {
                    expr: expr.clone(),
                    alias: Some(format!("__cdb_rrf_k{k_idx}")),
                });
            }
            cols.push(ResultColumn::Expr {
                expr: branch.score_expr.clone(),
                alias: Some(RRF_SCORE_ALIAS.to_owned()),
            });
            for (t_idx, (tie_expr, _)) in branch.tie_breakers.iter().enumerate() {
                cols.push(ResultColumn::Expr {
                    expr: tie_expr.clone(),
                    alias: Some(format!("{RRF_TIE_PREFIX}{t_idx}")),
                });
            }
            let extra_start = cols.len();
            rrf_branch_extra_start.push(extra_start);
            for &orig_extra_idx in &phase1_extra_indices {
                if let Some(expr) = branch.extra_col_exprs.get(orig_extra_idx) {
                    cols.push(ResultColumn::Expr {
                        expr: expr.clone(),
                        alias: Some(format!("__cdb_rrf_x{orig_extra_idx}")),
                    });
                }
            }

            // Build shard ORDER BY referencing __cdb_rrf_score and tie-breaker aliases so
            // local `SortingKeyScan` (ANN / BM25) activates cleanly on every shard.
            let mut order_by = Vec::with_capacity(1 + branch.tie_breakers.len());
            order_by.push(OrderingTerm {
                expr: Expr::Column {
                    schema: None,
                    table: None,
                    name: RRF_SCORE_ALIAS.to_owned(),
                },
                order: Some(if branch.score_order.descending {
                    SqlSortOrder::Desc
                } else {
                    SqlSortOrder::Asc
                }),
                nulls: Some(if branch.score_order.nulls_first {
                    NullsOrder::First
                } else {
                    NullsOrder::Last
                }),
                locale: None,
                with_fill: None,
            });
            for (t_idx, (_, tie_order)) in branch.tie_breakers.iter().enumerate() {
                order_by.push(OrderingTerm {
                    expr: Expr::Column {
                        schema: None,
                        table: None,
                        name: format!("{RRF_TIE_PREFIX}{t_idx}"),
                    },
                    order: Some(if tie_order.descending {
                        SqlSortOrder::Desc
                    } else {
                        SqlSortOrder::Asc
                    }),
                    nulls: Some(if tie_order.nulls_first {
                        NullsOrder::First
                    } else {
                        NullsOrder::Last
                    }),
                    locale: None,
                    with_fill: None,
                });
            }

            let branch_select = Select {
                with: None,
                body: SelectBody::Select(SelectCore::Query {
                    distinct: Distinct::All,
                    columns: cols,
                    from: Some(branch.from.clone()),
                    array_joins: Vec::new(),
                    where_clause: branch.where_clause.clone(),
                    group_by: Vec::new(),
                    group_by_modifiers: GroupByModifiers::default(),
                    having: None,
                    windows: Vec::new(),
                    qualify: None,
                    order_by,
                    interpolate: None,
                    limit_by: None,
                    limit: Some(Box::new(Limit {
                        limit: Some(Expr::Literal(Literal::number(shard_limit as u64))),
                        offset: None,
                        with_ties: false,
                    })),
                }),
                settings: Vec::new(),
            };

            branches.push(SearchScatterBranch {
                branch_id: branch.branch_id,
                sql: format_select(&branch_select, Layout::OneLine),
                include_row_locator: use_two_phase,
            });
        }

        ResolvedSearchExecution {
            two_phase: use_two_phase,
            branches,
            shard_limits,
            logical_limits,
            phase2_table_columns,
            phase2_column_names,
            output_sources,
            single_sort_keys: Vec::new(),
            single_hidden_sort_count: 0,
            rrf_group_key_count: group_key_count,
            rrf_branch_extra_start,
        }
    }
}

/**
 * Attempt to classify `select` as a single-table distributed Top-K search
 * (Vector ANN, Full-Text BM25, scalar weighted hybrid, or multi-branch CTE Hybrid RRF).
 *
 * # Returns
 *
 * `Ok(Some(plan))` when `select` matches a supported distributed search shape over one
 * sharded user table, or `Ok(None)` when the query should fall back to standard
 * scatter-merge (`MergePlan`) or multi-stage DAG (`SelectDistributed`) execution.
 *
 * # Errors
 *
 * Never fails on unsupported SQL shapes (returns `Ok(None)`); reserves `Err` strictly for
 * unexpected internal planning errors.
 */
pub(crate) fn try_plan_distributed_search(
    select: &Select,
    current_db: &str,
    is_temp: &dyn Fn(&str) -> bool,
    is_view: &dyn Fn(&str, &str) -> bool,
) -> Result<Option<DistributedSearchPlan>> {
    let original_sql = format_select(select, Layout::OneLine);

    // 1. Check multi-branch CTE Hybrid RRF first when `WITH` is present.
    if let Some(with) = &select.with {
        if with.recursive {
            return Ok(None);
        }
        return Ok(try_plan_hybrid_rrf(
            select,
            with,
            current_db,
            is_temp,
            is_view,
            original_sql,
        ));
    }

    // 2. Otherwise unwrap parenthesized single-table SELECT and check Vector / BM25 / Weighted.
    let Some(core) = unwrap_single_core(&select.body) else {
        return Ok(None);
    };
    Ok(try_plan_single_branch(
        core,
        select.settings.clone(),
        current_db,
        is_temp,
        is_view,
        original_sql,
    ))
}

fn unwrap_single_core(mut body: &SelectBody) -> Option<&SelectCore> {
    loop {
        match body {
            SelectBody::Select(core) => return Some(core),
            SelectBody::Paren(inner) if inner.with.is_none() => body = &inner.body,
            _ => return None,
        }
    }
}

fn try_plan_single_branch(
    core: &SelectCore,
    select_settings: Vec<Setting>,
    current_db: &str,
    is_temp: &dyn Fn(&str) -> bool,
    is_view: &dyn Fn(&str, &str) -> bool,
    original_sql: String,
) -> Option<DistributedSearchPlan> {
    let SelectCore::Query {
        distinct,
        columns,
        from,
        array_joins,
        where_clause,
        group_by,
        group_by_modifiers,
        having,
        windows,
        qualify,
        order_by,
        interpolate,
        limit_by,
        limit,
    } = core
    else {
        return None;
    };

    if !matches!(distinct, Distinct::All)
        || !array_joins.is_empty()
        || !group_by.is_empty()
        || group_by_modifiers.any()
        || having.is_some()
        || !windows.is_empty()
        || qualify.is_some()
        || interpolate.is_some()
        || limit_by.is_some()
        || order_by.is_empty()
        || order_by
            .iter()
            .any(|t| t.with_fill.is_some() || t.locale.is_some())
    {
        return None;
    }

    // Disallow star modifiers, aggregates, window calls, and subqueries.
    if columns.iter().any(|c| match c {
        ResultColumn::Star(mods) | ResultColumn::TableStar(_, mods) => !mods.is_empty(),
        ResultColumn::Expr { expr, .. } => {
            expr_has_aggregate_or_window(expr) || expr_has_subquery(expr)
        }
    }) || where_clause
        .as_ref()
        .is_some_and(|e| expr_has_aggregate_or_window(e) || expr_has_subquery(e))
        || order_by
            .iter()
            .any(|t| expr_has_aggregate_or_window(&t.expr) || expr_has_subquery(&t.expr))
    {
        return None;
    }

    // Must have a finite constant integer LIMIT without WITH TIES, bounded so shard scatter
    // never truncates valid user slices or bypasses the per-shard candidate safety cap.
    let (limit_val, offset_val) = parse_finite_limit_offset(limit.as_deref())?;
    if limit_val.saturating_add(offset_val) > MAX_DISTRIBUTED_SEARCH_CANDIDATES_PER_SHARD {
        return None;
    }

    // Must read a single distributed user table (not system/temp/view/join/subquery/sample).
    let from_clause = from.as_ref()?;
    let (db, table, table_alias) =
        extract_single_user_table(from_clause, current_db, is_temp, is_view)?;

    // Resolve the primary ORDER BY expression (through SELECT aliases or 1-based ordinals)
    // to detect Vector, BM25, or scalar Weighted Hybrid search.
    let primary_expr = resolve_order_expr(&order_by[0].expr, columns)?;
    let (kind, signal, mut bm25_probes) = classify_primary_signal_expr(primary_expr)?;

    // Also harvest any additional bm25(...) calls from SELECT / WHERE / other ORDER BY terms
    // so `bm25_global_idf = 1` supplies global statistics for every probe in the statement.
    for col in columns {
        if let ResultColumn::Expr { expr, .. } = col {
            collect_bm25_probes_from_expr(expr, &mut bm25_probes);
        }
    }
    if let Some(w) = where_clause {
        collect_bm25_probes_from_expr(w, &mut bm25_probes);
    }
    for term in order_by {
        collect_bm25_probes_from_expr(&term.expr, &mut bm25_probes);
    }
    dedup_bm25_probes(&mut bm25_probes);

    // Resolve ORDER BY targets into visible columns or appended hidden sort expressions.
    let has_star = columns
        .iter()
        .any(|c| matches!(c, ResultColumn::Star(_) | ResultColumn::TableStar(_, _)));
    let mut sort_keys = Vec::with_capacity(order_by.len());
    let mut hidden_sort_exprs = Vec::new();
    for term in order_by {
        let sort_order = term_to_sort_order(term)?;
        let target = match resolve_single_sort_target(&term.expr, columns, has_star) {
            Some(found) => found,
            None => {
                let h = hidden_sort_exprs.len();
                hidden_sort_exprs.push(term.expr.clone());
                SearchSortTarget::Hidden(h)
            }
        };
        sort_keys.push(SearchSortKey {
            target,
            order: sort_order,
        });
    }

    let signal_description = format!(
        "{} {}",
        format_expr(primary_expr),
        if sort_keys[0].order.descending {
            "DESC"
        } else {
            "ASC"
        }
    );

    Some(DistributedSearchPlan {
        kind,
        db,
        table,
        limit: limit_val,
        offset: offset_val,
        original_sql,
        select_settings,
        bm25_probes,
        mode: SearchPlanMode::SingleBranch(Box::new(SingleBranchPlan {
            signal,
            from: from_clause.clone(),
            table_alias,
            where_clause: where_clause.clone(),
            columns: columns.clone(),
            order_by: order_by.clone(),
            sort_keys,
            hidden_sort_exprs,
            has_star,
            signal_description,
        })),
    })
}

/**
 * Attempt to recognize a multi-branch CTE Reciprocal Rank Fusion (`rrf_score(...)`) query.
 */
fn try_plan_hybrid_rrf(
    select: &Select,
    with: &coordinator_sql::With,
    current_db: &str,
    is_temp: &dyn Fn(&str) -> bool,
    is_view: &dyn Fn(&str, &str) -> bool,
    original_sql: String,
) -> Option<DistributedSearchPlan> {
    let mut cte_map: HashMap<String, &Select> = HashMap::with_capacity(with.ctes.len());
    for cte in &with.ctes {
        if cte.columns.as_ref().is_some_and(|cols| !cols.is_empty()) {
            return None;
        }
        cte_map.insert(cte.name.to_ascii_lowercase(), &cte.select);
    }

    let outer_core = unwrap_single_core(&select.body)?;
    let SelectCore::Query {
        distinct,
        columns,
        from,
        array_joins,
        where_clause,
        group_by,
        group_by_modifiers,
        having,
        windows,
        qualify,
        order_by,
        interpolate,
        limit_by,
        limit,
    } = outer_core
    else {
        return None;
    };

    if !matches!(distinct, Distinct::All)
        || !array_joins.is_empty()
        || group_by_modifiers.any()
        || having.is_some()
        || !windows.is_empty()
        || qualify.is_some()
        || interpolate.is_some()
        || limit_by.is_some()
        || order_by.is_empty()
        || order_by
            .iter()
            .any(|t| t.with_fill.is_some() || t.locale.is_some())
    {
        return None;
    }

    let (outer_limit, outer_offset) = parse_finite_limit_offset(limit.as_deref())?;
    if outer_limit.saturating_add(outer_offset) > MAX_DISTRIBUTED_SEARCH_CANDIDATES_PER_SHARD {
        return None;
    }
    let from_clause = from.as_ref()?;

    // Support two outer shapes:
    // Shape 1: Direct aggregation over ranked CTE/subquery (no outer WHERE, GROUP BY keys).
    // Shape 2: Outer INNER JOIN of an RRF-aggregated CTE with the same base table for payload columns.
    if let JoinTree::Join {
        left,
        op,
        right,
        constraint,
    } = from_clause
    {
        if op.natural
            || op.kind != JoinKind::Inner
            || where_clause.is_some()
            || !group_by.is_empty()
        {
            return None;
        }
        return try_plan_hybrid_rrf_with_outer_self_join(
            left,
            right,
            constraint.as_ref(),
            columns,
            order_by,
            outer_limit,
            outer_offset,
            select.settings.clone(),
            &cte_map,
            current_db,
            is_temp,
            is_view,
            original_sql,
        );
    }

    if where_clause.is_some() || group_by.is_empty() {
        return None;
    }

    let ranked_source = match from_clause {
        JoinTree::Table(src) => src,
        JoinTree::Join { .. } => return None,
    };

    build_rrf_plan_from_aggregation(
        ranked_source,
        columns,
        group_by,
        order_by,
        outer_limit,
        outer_offset,
        select.settings.clone(),
        &cte_map,
        current_db,
        is_temp,
        is_view,
        original_sql,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
fn try_plan_hybrid_rrf_with_outer_self_join(
    left: &JoinTree,
    right: &TableOrSubquery,
    constraint: Option<&JoinConstraint>,
    outer_columns: &[ResultColumn],
    outer_order_by: &[OrderingTerm],
    outer_limit: usize,
    outer_offset: usize,
    select_settings: Vec<Setting>,
    cte_map: &HashMap<String, &Select>,
    current_db: &str,
    is_temp: &dyn Fn(&str) -> bool,
    is_view: &dyn Fn(&str, &str) -> bool,
    original_sql: String,
) -> Option<DistributedSearchPlan> {
    let JoinTree::Table(left_src) = left else {
        return None;
    };
    // Identify which side is the RRF CTE and which side is the base table.
    let (rrf_cte_name, rrf_alias, base_table_name, base_alias) = match (left_src, right) {
        (
            TableOrSubquery::Table {
                name: l_name,
                alias: l_alias,
                sample: None,
                final_: false,
            },
            TableOrSubquery::Table {
                name: r_name,
                alias: r_alias,
                sample: None,
                final_: false,
            },
        ) => {
            if l_name.schema.is_none() && cte_map.contains_key(&l_name.name.to_ascii_lowercase()) {
                (
                    l_name.name.clone(),
                    l_alias.clone().unwrap_or_else(|| l_name.name.clone()),
                    r_name,
                    r_alias.clone().unwrap_or_else(|| r_name.name.clone()),
                )
            } else if r_name.schema.is_none()
                && cte_map.contains_key(&r_name.name.to_ascii_lowercase())
            {
                (
                    r_name.name.clone(),
                    r_alias.clone().unwrap_or_else(|| r_name.name.clone()),
                    l_name,
                    l_alias.clone().unwrap_or_else(|| l_name.name.clone()),
                )
            } else {
                return None;
            }
        }
        _ => return None,
    };

    let (base_db, base_tbl) = resolve_table(base_table_name, current_db);
    if is_system_database(&base_db)
        || (base_table_name.schema.is_none() && is_temp(&base_tbl))
        || is_view(&base_db, &base_tbl)
    {
        return None;
    }

    // Parse the inner RRF CTE (must itself be a direct RRF aggregation over `base_db.base_tbl`).
    let rrf_cte_select = cte_map.get(&rrf_cte_name.to_ascii_lowercase())?;
    let rrf_core = unwrap_single_core(&rrf_cte_select.body)?;
    let SelectCore::Query {
        distinct: inner_distinct,
        columns: inner_columns,
        from: inner_from,
        array_joins: inner_aj,
        where_clause: inner_where,
        group_by: inner_group_by,
        group_by_modifiers: inner_gb_mods,
        having: inner_having,
        windows: inner_windows,
        qualify: inner_qualify,
        order_by: _,
        interpolate: inner_interp,
        limit_by: inner_limit_by,
        limit: inner_limit,
    } = rrf_core
    else {
        return None;
    };

    if !matches!(inner_distinct, Distinct::All)
        || !inner_aj.is_empty()
        || inner_where.is_some()
        || inner_group_by.is_empty()
        || inner_gb_mods.any()
        || inner_having.is_some()
        || !inner_windows.is_empty()
        || inner_qualify.is_some()
        || inner_interp.is_some()
        || inner_limit_by.is_some()
        || inner_limit.is_some()
    {
        return None;
    }

    // Verify equi-join ON / USING matches the single RRF group key column.
    if inner_group_by.len() != 1 {
        return None;
    }
    let inner_gk_expr = inner_group_by[0].as_plain_expr()?;
    let gk_name = bare_column_name(inner_gk_expr)?;

    let join_matches_key = match constraint? {
        JoinConstraint::Using(cols) => cols.len() == 1 && cols[0].eq_ignore_ascii_case(&gk_name),
        JoinConstraint::On(Expr::Binary {
            op: BinaryOp::Eq,
            left: lhs,
            right: rhs,
        }) => {
            let l_col = column_table_and_name(lhs)?;
            let r_col = column_table_and_name(rhs)?;
            l_col.1.eq_ignore_ascii_case(&gk_name)
                && r_col.1.eq_ignore_ascii_case(&gk_name)
                && ((l_col.0.is_some_and(|t| t.eq_ignore_ascii_case(&rrf_alias))
                    && r_col.0.is_some_and(|t| t.eq_ignore_ascii_case(&base_alias)))
                    || (r_col.0.is_some_and(|t| t.eq_ignore_ascii_case(&rrf_alias))
                        && l_col.0.is_some_and(|t| t.eq_ignore_ascii_case(&base_alias))))
        }
        _ => false,
    };
    if !join_matches_key {
        return None;
    }

    let JoinTree::Table(ranked_source) = inner_from.as_ref()? else {
        return None;
    };

    build_rrf_plan_from_aggregation(
        ranked_source,
        inner_columns,
        inner_group_by,
        outer_order_by,
        outer_limit,
        outer_offset,
        select_settings,
        cte_map,
        current_db,
        is_temp,
        is_view,
        original_sql,
        Some(OuterSelfJoinProjection {
            expected_db: base_db,
            expected_table: base_tbl,
            rrf_alias,
            base_alias,
            outer_columns,
        }),
    )
}

struct OuterSelfJoinProjection<'a> {
    expected_db: String,
    expected_table: String,
    rrf_alias: String,
    base_alias: String,
    outer_columns: &'a [ResultColumn],
}

#[allow(clippy::too_many_arguments)]
fn build_rrf_plan_from_aggregation(
    ranked_source: &TableOrSubquery,
    agg_columns: &[ResultColumn],
    group_by: &[coordinator_sql::GroupingElement],
    outer_order_by: &[OrderingTerm],
    outer_limit: usize,
    outer_offset: usize,
    select_settings: Vec<Setting>,
    cte_map: &HashMap<String, &Select>,
    current_db: &str,
    is_temp: &dyn Fn(&str) -> bool,
    is_view: &dyn Fn(&str, &str) -> bool,
    original_sql: String,
    outer_self_join: Option<OuterSelfJoinProjection<'_>>,
) -> Option<DistributedSearchPlan> {
    // 1. Resolve GROUP BY expressions (must be plain column references into `ranked`).
    let mut group_key_names: Vec<String> = Vec::with_capacity(group_by.len());
    for elem in group_by {
        let expr = elem.as_plain_expr()?;
        let col = bare_column_name(expr)?;
        group_key_names.push(col);
    }

    // 2. Inspect aggregate SELECT list to find:
    //    - the single RRF aggregate `sum([w *] rrf_score(rank [, k]))`,
    //    - group key outputs,
    //    - optional extra passthrough columns (from GROUP BY or `any(col)` / `any_value(col)`).
    let mut rrf_agg: Option<RrfAggSpec> = None;
    let mut agg_outputs: Vec<RrfOuterOutput> = Vec::with_capacity(agg_columns.len());
    let mut extra_columns: Vec<String> = Vec::new();
    let mut extra_col_map: HashMap<String, usize> = HashMap::new();
    let mut rrf_score_alias: Option<String> = None;

    for col in agg_columns {
        let ResultColumn::Expr { expr, alias } = col else {
            return None;
        };
        if let Some(parsed_rrf) = parse_rrf_sum_expr(expr) {
            if rrf_agg.is_some() {
                return None;
            }
            let out_name = alias.clone().unwrap_or_else(|| format_expr(expr));
            rrf_score_alias = Some(out_name.clone());
            rrf_agg = Some(parsed_rrf);
            agg_outputs.push(RrfOuterOutput::RrfScore { name: out_name });
            continue;
        }
        if let Some(col_name) = bare_column_name(expr) {
            let out_name = alias.clone().unwrap_or_else(|| col_name.clone());
            if let Some(key_idx) = group_key_names
                .iter()
                .position(|k| k.eq_ignore_ascii_case(&col_name))
            {
                agg_outputs.push(RrfOuterOutput::GroupKey {
                    name: out_name,
                    key_idx,
                });
            } else {
                let extra_idx = intern_extra_col(&mut extra_columns, &mut extra_col_map, &col_name);
                agg_outputs.push(RrfOuterOutput::ExtraColumn {
                    name: out_name,
                    source_column: col_name,
                    extra_idx,
                });
            }
            continue;
        }
        // Support `any(col)` / `any_value(col)` passthrough for payload columns.
        if let Some(col_name) = parse_any_passthrough_col(expr) {
            let out_name = alias.clone().unwrap_or_else(|| format_expr(expr));
            let extra_idx = intern_extra_col(&mut extra_columns, &mut extra_col_map, &col_name);
            agg_outputs.push(RrfOuterOutput::ExtraColumn {
                name: out_name,
                source_column: col_name,
                extra_idx,
            });
            continue;
        }
        return None;
    }

    let rrf_agg = rrf_agg?;
    let rrf_score_name = rrf_score_alias?;

    // If an outer self-join wraps the RRF aggregation, remap the outer SELECT list into
    // `outer_outputs` and collect all requested base-table columns into `extra_columns`.
    let final_outputs: Vec<RrfOuterOutput> = if let Some(ref sj) = outer_self_join {
        let mut out = Vec::with_capacity(sj.outer_columns.len());
        for col in sj.outer_columns {
            let ResultColumn::Expr { expr, alias } = col else {
                return None;
            };
            let (tbl_opt, col_name) = column_table_and_name(expr)?;
            let out_name = alias.clone().unwrap_or_else(|| col_name.clone());
            let from_rrf = tbl_opt.is_some_and(|t| t.eq_ignore_ascii_case(&sj.rrf_alias));
            let from_base = tbl_opt.is_some_and(|t| t.eq_ignore_ascii_case(&sj.base_alias));

            if (from_rrf || !from_base) && col_name.eq_ignore_ascii_case(&rrf_score_name) {
                out.push(RrfOuterOutput::RrfScore { name: out_name });
            } else if let Some(key_idx) = group_key_names
                .iter()
                .position(|k| k.eq_ignore_ascii_case(&col_name))
            {
                out.push(RrfOuterOutput::GroupKey {
                    name: out_name,
                    key_idx,
                });
            } else if from_base || tbl_opt.is_none() {
                let extra_idx = intern_extra_col(&mut extra_columns, &mut extra_col_map, &col_name);
                out.push(RrfOuterOutput::ExtraColumn {
                    name: out_name,
                    source_column: col_name,
                    extra_idx,
                });
            } else {
                // Reference to an already-projected column from the inner RRF CTE.
                let inner_extra = agg_outputs.iter().find_map(|o| match o {
                    RrfOuterOutput::ExtraColumn {
                        name,
                        source_column,
                        extra_idx,
                    } if name.eq_ignore_ascii_case(&col_name) => {
                        Some((source_column.clone(), *extra_idx))
                    }
                    _ => None,
                })?;
                out.push(RrfOuterOutput::ExtraColumn {
                    name: out_name,
                    source_column: inner_extra.0,
                    extra_idx: inner_extra.1,
                });
            }
        }
        out
    } else {
        agg_outputs
    };

    // 3. Resolve `ranked_source` into `B >= 2` UNION ALL arms.
    let ranked_select = resolve_cte_or_subquery(ranked_source, cte_map)?;
    let mut union_arms: Vec<&SelectCore> = Vec::new();
    if !collect_union_all_cores(&ranked_select.body, &mut union_arms) {
        return None;
    }
    if union_arms.len() < 2 || union_arms.len() > MAX_SEARCH_BRANCHES {
        return None;
    }

    // 4. Trace every UNION ALL arm back to its single-table hits CTE / subquery.
    let mut common_target: Option<(String, String)> = outer_self_join
        .as_ref()
        .map(|sj| (sj.expected_db.clone(), sj.expected_table.clone()));
    let mut branches: Vec<RrfBranchPlan> = Vec::with_capacity(union_arms.len());
    let mut bm25_probes: Vec<Bm25TermStatsProbe> = Vec::new();

    for (b_idx, arm_core) in union_arms.iter().enumerate() {
        let branch = parse_rrf_union_arm(
            b_idx as u16,
            arm_core,
            &group_key_names,
            &extra_columns,
            &rrf_agg,
            cte_map,
            current_db,
            is_temp,
            is_view,
        )?;
        match &common_target {
            Some((exp_db, exp_tbl)) => {
                if !exp_db.eq_ignore_ascii_case(&branch.db)
                    || !exp_tbl.eq_ignore_ascii_case(&branch.table)
                {
                    return None;
                }
            }
            None => {
                common_target = Some((branch.db.clone(), branch.table.clone()));
            }
        }
        match &branch.plan.signal {
            SignalKind::Bm25 { column, query } => {
                bm25_probes.push(Bm25TermStatsProbe {
                    column: column.clone(),
                    query: query.clone(),
                });
            }
            SignalKind::WeightedHybrid {
                bm25_probes: sub_probes,
            } => {
                bm25_probes.extend(sub_probes.iter().cloned());
            }
            SignalKind::Vector { .. } => {}
        }
        if let Some(ref w) = branch.plan.where_clause {
            collect_bm25_probes_from_expr(w, &mut bm25_probes);
        }
        branches.push(branch.plan);
    }
    dedup_bm25_probes(&mut bm25_probes);
    let (db, table) = common_target?;

    // 5. Resolve outer ORDER BY terms against `final_outputs`.
    let mut outer_sort_keys: Vec<(usize, SortOrder)> = Vec::with_capacity(outer_order_by.len());
    for term in outer_order_by {
        let sort_order = term_to_sort_order(term)?;
        let out_idx = resolve_rrf_outer_sort_target(&term.expr, &final_outputs)?;
        outer_sort_keys.push((out_idx, sort_order));
    }

    Some(DistributedSearchPlan {
        kind: SearchKind::HybridRrf,
        db,
        table,
        limit: outer_limit,
        offset: outer_offset,
        original_sql,
        select_settings,
        bm25_probes,
        mode: SearchPlanMode::HybridRrf(Box::new(HybridRrfPlan {
            branches,
            outer_outputs: final_outputs,
            outer_sort_keys,
        })),
    })
}

struct ParsedRrfBranch {
    db: String,
    table: String,
    plan: RrfBranchPlan,
}

#[derive(Debug, Clone)]
struct RrfAggSpec {
    rank_col_name: String,
    rank_constant: u64,
    weight_literal: f64,
    weight_col_name: Option<String>,
}

#[allow(clippy::too_many_arguments)]
fn parse_rrf_union_arm(
    branch_id: u16,
    arm_core: &SelectCore,
    group_key_names: &[String],
    extra_columns: &[String],
    rrf_agg: &RrfAggSpec,
    cte_map: &HashMap<String, &Select>,
    current_db: &str,
    is_temp: &dyn Fn(&str) -> bool,
    is_view: &dyn Fn(&str, &str) -> bool,
) -> Option<ParsedRrfBranch> {
    let SelectCore::Query {
        distinct,
        columns: arm_cols,
        from: arm_from,
        array_joins,
        where_clause,
        group_by,
        having,
        windows,
        qualify,
        order_by: _,
        limit_by,
        limit,
        ..
    } = arm_core
    else {
        return None;
    };

    if !matches!(distinct, Distinct::All)
        || !array_joins.is_empty()
        || where_clause.is_some()
        || !group_by.is_empty()
        || having.is_some()
        || !windows.is_empty()
        || qualify.is_some()
        || limit_by.is_some()
        || limit.is_some()
    {
        return None;
    }

    let JoinTree::Table(arm_src) = arm_from.as_ref()? else {
        return None;
    };

    // Map the arm's projected output column names to expressions from its source CTE.
    let arm_col_map = map_projected_columns(arm_cols)?;

    // Resolve optional per-branch constant weight expression on the arm or ranked CTE.
    // A non-constant weight column must fall back cleanly to general DAG execution.
    let mut branch_weight = rrf_agg.weight_literal;
    let arm_weight_const = rrf_agg
        .weight_col_name
        .as_ref()
        .and_then(|w_col| arm_col_map.get(&w_col.to_ascii_lowercase()))
        .and_then(eval_constant_f64);

    // Two supported arm shapes:
    // (a) `arm_cols` directly contains `row_number() OVER (...) AS rank` reading `hits_cte`, OR
    // (b) `arm_src` is a `*_ranked` CTE that contains `row_number() OVER (...) AS rank` reading `hits_cte`.
    let rank_expr_in_arm = arm_col_map.get(&rrf_agg.rank_col_name.to_ascii_lowercase())?;
    let (ranked_core_cols, hits_source, ranked_window_order, ranked_weight_opt) =
        if let Some(win_order) = parse_row_number_over(rank_expr_in_arm) {
            (arm_col_map, arm_src, win_order, None)
        } else {
            let ranked_col_in_cte = bare_column_name(rank_expr_in_arm)?;
            let ranked_cte = resolve_cte_or_subquery(arm_src, cte_map)?;
            let ranked_core = unwrap_single_core(&ranked_cte.body)?;
            let SelectCore::Query {
                distinct: r_dist,
                columns: r_cols,
                from: r_from,
                array_joins: r_aj,
                where_clause: r_where,
                group_by: r_gb,
                having: r_hav,
                windows: r_wins,
                qualify: r_qual,
                limit_by: r_lb,
                limit: r_lim,
                ..
            } = ranked_core
            else {
                return None;
            };
            if !matches!(r_dist, Distinct::All)
                || !r_aj.is_empty()
                || r_where.is_some()
                || !r_gb.is_empty()
                || r_hav.is_some()
                || !r_wins.is_empty()
                || r_qual.is_some()
                || r_lb.is_some()
                || r_lim.is_some()
            {
                return None;
            }
            let JoinTree::Table(hits_src) = r_from.as_ref()? else {
                return None;
            };
            let r_map = map_projected_columns(r_cols)?;
            let win_expr = r_map.get(&ranked_col_in_cte.to_ascii_lowercase())?;
            let win_order = parse_row_number_over(win_expr)?;

            let r_weight = if arm_weight_const.is_some() {
                None
            } else {
                rrf_agg.weight_col_name.as_ref().and_then(|w_col| {
                    let mapped_w = arm_col_map
                        .get(&w_col.to_ascii_lowercase())
                        .and_then(bare_column_name)?;
                    r_map
                        .get(&mapped_w.to_ascii_lowercase())
                        .and_then(eval_constant_f64)
                })
            };

            // Compose arm column mapping through ranked CTE column mapping.
            let mut composed = HashMap::new();
            for (out_k, arm_expr) in &arm_col_map {
                if let Some(src_name) = bare_column_name(arm_expr)
                    && let Some(inner_expr) = r_map.get(&src_name.to_ascii_lowercase())
                {
                    composed.insert(out_k.clone(), inner_expr.clone());
                } else {
                    composed.insert(out_k.clone(), arm_expr.clone());
                }
            }
            (composed, hits_src, win_order, r_weight)
        };

    if rrf_agg.weight_col_name.is_some() {
        let w = arm_weight_const.or(ranked_weight_opt)?;
        branch_weight *= w;
    }
    if !branch_weight.is_finite() {
        return None;
    }

    // Resolve `hits_source` -> single-table hits CTE/subquery.
    let hits_select = resolve_cte_or_subquery(hits_source, cte_map)?;
    let hits_core = unwrap_single_core(&hits_select.body)?;
    let SelectCore::Query {
        distinct: h_dist,
        columns: h_cols,
        from: h_from,
        array_joins: h_aj,
        where_clause: h_where,
        group_by: h_gb,
        group_by_modifiers: h_gb_mods,
        having: h_hav,
        windows: h_wins,
        qualify: h_qual,
        order_by: h_order_by,
        interpolate: h_interp,
        limit_by: h_lb,
        limit: h_limit,
    } = hits_core
    else {
        return None;
    };

    if !matches!(h_dist, Distinct::All)
        || !h_aj.is_empty()
        || !h_gb.is_empty()
        || h_gb_mods.any()
        || h_hav.is_some()
        || !h_wins.is_empty()
        || h_qual.is_some()
        || h_interp.is_some()
        || h_lb.is_some()
        || h_order_by.is_empty()
        || h_order_by
            .iter()
            .any(|t| t.with_fill.is_some() || t.locale.is_some())
    {
        return None;
    }

    let (branch_limit, branch_offset) = parse_finite_limit_offset(h_limit.as_deref())?;
    if branch_offset != 0 || branch_limit > MAX_DISTRIBUTED_SEARCH_CANDIDATES_PER_SHARD {
        return None;
    }

    let hits_from = h_from.as_ref()?;
    let (db, table, _) = extract_single_user_table(hits_from, current_db, is_temp, is_view)?;

    // Verify no aggregates/windows/subqueries inside the hits CTE.
    if h_cols.iter().any(|c| match c {
        ResultColumn::Star(m) | ResultColumn::TableStar(_, m) => !m.is_empty(),
        ResultColumn::Expr { expr, .. } => {
            expr_has_aggregate_or_window(expr) || expr_has_subquery(expr)
        }
    }) || h_where
        .as_ref()
        .is_some_and(|e| expr_has_aggregate_or_window(e) || expr_has_subquery(e))
        || h_order_by
            .iter()
            .any(|t| expr_has_aggregate_or_window(&t.expr) || expr_has_subquery(&t.expr))
    {
        return None;
    }

    let hits_col_map = map_projected_columns(h_cols)?;

    // Resolve the primary signal expression from `hits_core`'s ORDER BY[0] and verify that
    // `row_number() OVER (ORDER BY ...)` agrees on the primary ranking direction.
    let primary_hits_expr = resolve_order_expr(&h_order_by[0].expr, h_cols)?;
    let (_, signal, _) = classify_primary_signal_expr(primary_hits_expr)?;
    let hits_primary_order = term_to_sort_order(&h_order_by[0])?;

    if ranked_window_order.is_empty() {
        return None;
    }
    let win_primary_order = term_to_sort_order(&ranked_window_order[0])?;
    if win_primary_order.descending != hits_primary_order.descending {
        return None;
    }
    // Check that window ORDER BY[0] refers to the same score expression/column as hits ORDER BY[0].
    let win_primary_resolved =
        resolve_expr_through_map(&ranked_window_order[0].expr, &hits_col_map);
    if win_primary_resolved != *primary_hits_expr {
        return None;
    }

    // Collect branch tie-breakers (from `row_number() OVER (ORDER BY ...)` after term 0,
    // falling back to `hits_core`'s `ORDER BY` after term 0 if the window didn't repeat them).
    let tie_source_terms = if ranked_window_order.len() > 1 {
        &ranked_window_order[1..]
    } else {
        &h_order_by[1..]
    };
    let mut tie_breakers = Vec::with_capacity(tie_source_terms.len());
    for term in tie_source_terms {
        let ord = term_to_sort_order(term)?;
        let resolved = resolve_expr_through_map(&term.expr, &hits_col_map);
        tie_breakers.push((resolved, ord));
    }

    // Resolve group key expressions against `hits_core`.
    let mut group_key_exprs = Vec::with_capacity(group_key_names.len());
    for gk in group_key_names {
        let mapped = ranked_core_cols
            .get(&gk.to_ascii_lowercase())
            .cloned()
            .unwrap_or_else(|| Expr::Column {
                schema: None,
                table: None,
                name: gk.clone(),
            });
        let base_expr = resolve_expr_through_map(&mapped, &hits_col_map);
        group_key_exprs.push(base_expr);
    }

    // Resolve any extra base-table passthrough columns (for 1-phase execution or fallback).
    let mut extra_col_exprs = Vec::with_capacity(extra_columns.len());
    for extra in extra_columns {
        let expr = ranked_core_cols
            .get(&extra.to_ascii_lowercase())
            .map(|e| resolve_expr_through_map(e, &hits_col_map))
            .unwrap_or_else(|| Expr::Column {
                schema: None,
                table: None,
                name: extra.clone(),
            });
        extra_col_exprs.push(expr);
    }

    let description = format!(
        "{} {}",
        format_expr(primary_hits_expr),
        if hits_primary_order.descending {
            "DESC"
        } else {
            "ASC"
        }
    );

    Some(ParsedRrfBranch {
        db,
        table,
        plan: RrfBranchPlan {
            branch_id,
            signal,
            from: hits_from.clone(),
            where_clause: h_where.clone(),
            group_key_exprs,
            score_expr: primary_hits_expr.clone(),
            score_order: hits_primary_order,
            tie_breakers,
            extra_col_exprs,
            branch_limit,
            rrf_k: rrf_agg.rank_constant,
            weight: branch_weight,
            description,
        },
    })
}

fn intern_extra_col(
    extra_columns: &mut Vec<String>,
    extra_col_map: &mut HashMap<String, usize>,
    col_name: &str,
) -> usize {
    let key = col_name.to_ascii_lowercase();
    if let Some(&idx) = extra_col_map.get(&key) {
        idx
    } else {
        let idx = extra_columns.len();
        extra_columns.push(col_name.to_owned());
        extra_col_map.insert(key, idx);
        idx
    }
}

fn resolve_cte_or_subquery<'a>(
    src: &'a TableOrSubquery,
    cte_map: &HashMap<String, &'a Select>,
) -> Option<&'a Select> {
    match src {
        TableOrSubquery::Table {
            name,
            sample: None,
            final_: false,
            ..
        } if name.schema.is_none() => cte_map.get(&name.name.to_ascii_lowercase()).copied(),
        TableOrSubquery::Subquery { select, .. } => Some(select.as_ref()),
        _ => None,
    }
}

fn collect_union_all_cores<'a>(body: &'a SelectBody, out: &mut Vec<&'a SelectCore>) -> bool {
    match body {
        SelectBody::Select(core) => {
            out.push(core);
            true
        }
        SelectBody::Paren(inner) if inner.with.is_none() => {
            collect_union_all_cores(&inner.body, out)
        }
        SelectBody::Compound {
            op: CompoundOp::UnionAll,
            left,
            right,
        } => collect_union_all_cores(left, out) && collect_union_all_cores(right, out),
        _ => false,
    }
}

fn map_projected_columns(cols: &[ResultColumn]) -> Option<HashMap<String, Expr>> {
    let mut map = HashMap::with_capacity(cols.len());
    for col in cols {
        let ResultColumn::Expr { expr, alias } = col else {
            return None;
        };
        let key = if let Some(a) = alias {
            a.to_ascii_lowercase()
        } else if let Some(c) = bare_column_name(expr) {
            c.to_ascii_lowercase()
        } else {
            format_expr(expr).to_ascii_lowercase()
        };
        map.insert(key, expr.clone());
    }
    Some(map)
}

fn resolve_expr_through_map(expr: &Expr, map: &HashMap<String, Expr>) -> Expr {
    if let Some(col_name) = bare_column_name(expr)
        && let Some(found) = map.get(&col_name.to_ascii_lowercase())
    {
        return found.clone();
    }
    expr.clone()
}

fn parse_row_number_over(expr: &Expr) -> Option<Vec<OrderingTerm>> {
    let expr = unwrap_parens(expr);
    let Expr::Function {
        name,
        distinct: false,
        args,
        filter: None,
        over: Some(OverClause::Spec(spec)),
        ..
    } = expr
    else {
        return None;
    };
    if !name.eq_ignore_ascii_case("row_number") {
        return None;
    }
    if !matches!(args, FunctionArgs::Empty) {
        return None;
    }
    if spec.base.is_some()
        || !spec.partition_by.is_empty()
        || spec.order_by.is_empty()
        || spec
            .order_by
            .iter()
            .any(|t| t.locale.is_some() || t.with_fill.is_some())
    {
        return None;
    }
    Some(spec.order_by.clone())
}

fn parse_rrf_sum_expr(expr: &Expr) -> Option<RrfAggSpec> {
    let expr = unwrap_parens(expr);
    let Expr::Function {
        name,
        distinct: false,
        args: FunctionArgs::List(args),
        order_by,
        filter: None,
        over: None,
        ..
    } = expr
    else {
        return None;
    };
    if !name.eq_ignore_ascii_case("sum") || args.len() != 1 || !order_by.is_empty() {
        return None;
    }
    let arg = unwrap_parens(&args[0]);
    if let Some((rank_col, k)) = parse_rrf_score_call(arg) {
        return Some(RrfAggSpec {
            rank_col_name: rank_col,
            rank_constant: k,
            weight_literal: 1.0,
            weight_col_name: None,
        });
    }
    // Weighted form: `sum(w * rrf_score(rank, k))` or `sum(rrf_score(rank, k) * w)`.
    if let Expr::Binary {
        op: BinaryOp::Mul,
        left,
        right,
    } = arg
    {
        let (rrf_part, weight_part) = if let Some(parsed) = parse_rrf_score_call(left) {
            (parsed, unwrap_parens(right))
        } else {
            let parsed = parse_rrf_score_call(right)?;
            (parsed, unwrap_parens(left))
        };
        if let Some(w) = eval_constant_f64(weight_part) {
            return Some(RrfAggSpec {
                rank_col_name: rrf_part.0,
                rank_constant: rrf_part.1,
                weight_literal: w,
                weight_col_name: None,
            });
        }
        if let Some(w_col) = bare_column_name(weight_part) {
            return Some(RrfAggSpec {
                rank_col_name: rrf_part.0,
                rank_constant: rrf_part.1,
                weight_literal: 1.0,
                weight_col_name: Some(w_col),
            });
        }
    }
    None
}

fn parse_rrf_score_call(expr: &Expr) -> Option<(String, u64)> {
    let expr = unwrap_parens(expr);
    let Expr::Function {
        name,
        distinct: false,
        args: FunctionArgs::List(args),
        order_by,
        filter: None,
        over: None,
        ..
    } = expr
    else {
        return None;
    };
    if !name.eq_ignore_ascii_case("rrf_score") || !order_by.is_empty() {
        return None;
    }
    if args.is_empty() || args.len() > 2 {
        return None;
    }
    let rank_col = bare_column_name(&args[0])?;
    let rank_constant = if args.len() == 2 {
        eval_non_negative_u64(&args[1])?
    } else {
        60
    };
    Some((rank_col, rank_constant))
}

fn parse_any_passthrough_col(expr: &Expr) -> Option<String> {
    let expr = unwrap_parens(expr);
    let Expr::Function {
        name,
        distinct: false,
        args: FunctionArgs::List(args),
        order_by,
        filter: None,
        over: None,
        ..
    } = expr
    else {
        return None;
    };
    if !(name.eq_ignore_ascii_case("any")
        || name.eq_ignore_ascii_case("any_value")
        || name.eq_ignore_ascii_case("anyValue")
        || name.eq_ignore_ascii_case("anyLast")
        || name.eq_ignore_ascii_case("any_last"))
        || args.len() != 1
        || !order_by.is_empty()
    {
        return None;
    }
    bare_column_name(&args[0])
}

fn resolve_rrf_outer_sort_target(expr: &Expr, outputs: &[RrfOuterOutput]) -> Option<usize> {
    let expr = unwrap_parens(expr);
    if let Expr::Literal(Literal::Number(num)) = expr
        && let NumberValue::UInt64(pos) = num.value
        && let Ok(pos) = usize::try_from(pos)
        && pos >= 1
        && pos <= outputs.len()
    {
        return Some(pos - 1);
    }
    if let Some(col_name) = bare_column_name(expr) {
        return outputs
            .iter()
            .position(|o| o.output_name().eq_ignore_ascii_case(&col_name));
    }
    if parse_rrf_sum_expr(expr).is_some() {
        return outputs
            .iter()
            .position(|o| matches!(o, RrfOuterOutput::RrfScore { .. }));
    }
    None
}

/**
 * Match a single-table `FROM [db.]table [[AS] alias]` referring to a sharded user table.
 */
fn extract_single_user_table(
    from: &FromClause,
    current_db: &str,
    is_temp: &dyn Fn(&str) -> bool,
    is_view: &dyn Fn(&str, &str) -> bool,
) -> Option<(String, String, Option<String>)> {
    let JoinTree::Table(TableOrSubquery::Table {
        name,
        alias,
        sample: None,
        final_: false,
    }) = from
    else {
        return None;
    };
    if name.schema.is_none() && is_temp(&name.name) {
        return None;
    }
    let (db, table) = resolve_table(name, current_db);
    if is_system_database(&db) || is_view(&db, &table) {
        return None;
    }
    Some((db, table, alias.clone()))
}

/**
 * Classify a single-branch primary `ORDER BY` expression as Vector, BM25, or Weighted Hybrid.
 */
fn classify_primary_signal_expr(
    expr: &Expr,
) -> Option<(SearchKind, SignalKind, Vec<Bm25TermStatsProbe>)> {
    let expr = unwrap_parens(expr);
    if let Some((col, query)) = parse_bm25_call(expr) {
        let probe = Bm25TermStatsProbe {
            column: col.clone(),
            query: query.clone(),
        };
        return Some((
            SearchKind::Bm25,
            SignalKind::Bm25 { column: col, query },
            vec![probe],
        ));
    }
    if let Some(metric) = classify_vector_fn_call(expr) {
        return Some((
            SearchKind::Vector,
            SignalKind::Vector { metric },
            Vec::new(),
        ));
    }

    // Check composite scalar expressions (e.g. `0.4 * bm25(...) + 0.6 * (1 - cosine_distance(...))`
    // or `1.0 - cosine_distance(vec, [...])`).
    let mut probes = Vec::new();
    collect_bm25_probes_from_expr(expr, &mut probes);
    let mut vec_metric: Option<&'static str> = None;
    find_first_vector_fn(expr, &mut vec_metric);

    if !probes.is_empty() {
        dedup_bm25_probes(&mut probes);
        return Some((
            SearchKind::HybridWeighted,
            SignalKind::WeightedHybrid {
                bm25_probes: probes.clone(),
            },
            probes,
        ));
    }
    if let Some(metric) = vec_metric {
        return Some((
            SearchKind::Vector,
            SignalKind::Vector { metric },
            Vec::new(),
        ));
    }
    None
}

/**
 * Return the canonical vector metric name if `expr` is a supported vector distance/similarity
 * function call (canonical snake_case or supported camelCase alias).
 */
pub(crate) fn classify_vector_fn_call(expr: &Expr) -> Option<&'static str> {
    let Expr::Function {
        name,
        distinct: false,
        args: FunctionArgs::List(args),
        order_by,
        filter: None,
        over: None,
        ..
    } = unwrap_parens(expr)
    else {
        return None;
    };
    if !order_by.is_empty() {
        return None;
    }
    match name.as_str() {
        "l2_distance" | "L2Distance" | "distanceL2" if args.len() == 2 => Some("l2_distance"),
        "cosine_distance" | "cosineDistance" | "distanceCosine" if args.len() == 2 => {
            Some("cosine_distance")
        }
        "dot_product" | "dotProduct" | "scalarProduct" if args.len() == 2 => Some("dot_product"),
        "l2_distance_transposed" | "L2DistanceTransposed" | "distanceL2Transposed"
            if (3..=4).contains(&args.len()) =>
        {
            Some("l2_distance_transposed")
        }
        "cosine_distance_transposed" | "cosineDistanceTransposed" | "distanceCosineTransposed"
            if (3..=4).contains(&args.len()) =>
        {
            Some("cosine_distance_transposed")
        }
        "dot_product_transposed" | "dotProductTransposed" | "scalarProductTransposed"
            if (3..=4).contains(&args.len()) =>
        {
            Some("dot_product_transposed")
        }
        "vector_distance" if args.len() >= 2 => Some("vector_distance"),
        _ => {
            // Also accept case-insensitive spellings of canonical names.
            if name.eq_ignore_ascii_case("l2_distance") && args.len() == 2 {
                Some("l2_distance")
            } else if name.eq_ignore_ascii_case("cosine_distance") && args.len() == 2 {
                Some("cosine_distance")
            } else if name.eq_ignore_ascii_case("dot_product") && args.len() == 2 {
                Some("dot_product")
            } else if name.eq_ignore_ascii_case("l2_distance_transposed")
                && (3..=4).contains(&args.len())
            {
                Some("l2_distance_transposed")
            } else if name.eq_ignore_ascii_case("cosine_distance_transposed")
                && (3..=4).contains(&args.len())
            {
                Some("cosine_distance_transposed")
            } else if name.eq_ignore_ascii_case("dot_product_transposed")
                && (3..=4).contains(&args.len())
            {
                Some("dot_product_transposed")
            } else if name.eq_ignore_ascii_case("vector_distance") && args.len() >= 2 {
                Some("vector_distance")
            } else {
                None
            }
        }
    }
}

/**
 * Parse a `bm25(column, 'query')` call and return `(column_name, query_text)`.
 */
pub(crate) fn parse_bm25_call(expr: &Expr) -> Option<(String, String)> {
    let Expr::Function {
        name,
        distinct: false,
        args: FunctionArgs::List(args),
        order_by,
        filter: None,
        over: None,
        ..
    } = unwrap_parens(expr)
    else {
        return None;
    };
    if !name.eq_ignore_ascii_case("bm25") || args.len() != 2 || !order_by.is_empty() {
        return None;
    }
    let col = bare_column_name(&args[0])?;
    let Expr::Literal(Literal::Text(query)) = unwrap_parens(&args[1]) else {
        return None;
    };
    Some((col, query.clone()))
}

fn collect_bm25_probes_from_expr(expr: &Expr, out: &mut Vec<Bm25TermStatsProbe>) {
    if let Some((column, query)) = parse_bm25_call(expr) {
        out.push(Bm25TermStatsProbe { column, query });
        return;
    }
    visit_expr_children(expr, &mut |child| {
        collect_bm25_probes_from_expr(child, out);
    });
}

fn find_first_vector_fn(expr: &Expr, found: &mut Option<&'static str>) {
    if found.is_some() {
        return;
    }
    if let Some(metric) = classify_vector_fn_call(expr) {
        *found = Some(metric);
        return;
    }
    visit_expr_children(expr, &mut |child| {
        find_first_vector_fn(child, found);
    });
}

fn dedup_bm25_probes(probes: &mut Vec<Bm25TermStatsProbe>) {
    let mut seen: HashSet<(String, String)> = HashSet::with_capacity(probes.len());
    probes.retain(|p| seen.insert((p.column.to_ascii_lowercase(), p.query.clone())));
}

fn resolve_order_expr<'a>(sort_expr: &'a Expr, columns: &'a [ResultColumn]) -> Option<&'a Expr> {
    let unwrapped = unwrap_parens(sort_expr);
    if let Expr::Literal(Literal::Number(num)) = unwrapped
        && let NumberValue::UInt64(pos) = num.value
        && let Ok(pos) = usize::try_from(pos)
        && pos >= 1
        && pos <= columns.len()
        && let ResultColumn::Expr { expr, .. } = &columns[pos - 1]
    {
        return Some(expr);
    }
    if let Expr::Column {
        schema: None,
        table: None,
        name,
    } = unwrapped
    {
        for col in columns {
            if let ResultColumn::Expr {
                expr,
                alias: Some(alias),
            } = col
                && alias.eq_ignore_ascii_case(name)
            {
                return Some(expr);
            }
        }
    }
    Some(unwrapped)
}

fn resolve_single_sort_target(
    sort_expr: &Expr,
    columns: &[ResultColumn],
    has_star: bool,
) -> Option<SearchSortTarget> {
    let unwrapped = unwrap_parens(sort_expr);
    if let Expr::Literal(Literal::Number(num)) = unwrapped
        && let NumberValue::UInt64(pos) = num.value
        && let Ok(pos) = usize::try_from(pos)
        && pos >= 1
        && (has_star || pos <= columns.len())
    {
        return Some(SearchSortTarget::VisibleIndex(pos - 1));
    }

    if !has_star {
        if let Expr::Column {
            schema: None,
            table: None,
            name,
        } = unwrapped
        {
            for (idx, col) in columns.iter().enumerate() {
                if let ResultColumn::Expr {
                    alias: Some(alias), ..
                } = col
                    && alias.eq_ignore_ascii_case(name)
                {
                    return Some(SearchSortTarget::VisibleIndex(idx));
                }
            }
        }
        for (idx, col) in columns.iter().enumerate() {
            if let ResultColumn::Expr { expr, .. } = col
                && expr == unwrapped
            {
                return Some(SearchSortTarget::VisibleIndex(idx));
            }
        }
    } else if let Expr::Column {
        schema: None,
        table: None,
        name,
    } = unwrapped
    {
        return Some(SearchSortTarget::ByName(name.clone()));
    }
    None
}

fn expand_star_columns(
    columns: &[ResultColumn],
    def: &TableDef,
    table_alias: Option<&str>,
) -> Vec<ResultColumn> {
    let mut out = Vec::with_capacity(columns.len() + def.columns.len());
    for col in columns {
        match col {
            ResultColumn::Star(mods) if mods.is_empty() => {
                for c in &def.columns {
                    if c.generated.is_some() {
                        continue;
                    }
                    out.push(ResultColumn::Expr {
                        expr: Expr::Column {
                            schema: None,
                            table: table_alias.map(str::to_owned),
                            name: c.name.clone(),
                        },
                        alias: None,
                    });
                }
            }
            ResultColumn::TableStar(tbl, mods)
                if mods.is_empty()
                    && (tbl.eq_ignore_ascii_case(&def.name)
                        || table_alias.is_some_and(|a| tbl.eq_ignore_ascii_case(a))) =>
            {
                for c in &def.columns {
                    if c.generated.is_some() {
                        continue;
                    }
                    out.push(ResultColumn::Expr {
                        expr: Expr::Column {
                            schema: None,
                            table: Some(tbl.clone()),
                            name: c.name.clone(),
                        },
                        alias: None,
                    });
                }
            }
            other => out.push(other.clone()),
        }
    }
    out
}

fn match_direct_table_column<'a>(
    expr: &Expr,
    def: &'a TableDef,
    table_alias: Option<&str>,
) -> Option<(usize, &'a coordinator_catalog::ColumnDef)> {
    let Expr::Column {
        schema: None,
        table,
        name,
    } = unwrap_parens(expr)
    else {
        return None;
    };
    if let Some(tbl) = table
        && !tbl.eq_ignore_ascii_case(&def.name)
        && !table_alias.is_some_and(|a| tbl.eq_ignore_ascii_case(a))
    {
        return None;
    }
    lookup_table_column(def, name)
}

fn lookup_table_column<'a>(
    def: &'a TableDef,
    name: &str,
) -> Option<(usize, &'a coordinator_catalog::ColumnDef)> {
    def.columns
        .iter()
        .enumerate()
        .find(|(_, c)| c.name == name)
        .or_else(|| {
            def.columns
                .iter()
                .enumerate()
                .find(|(_, c)| c.name.eq_ignore_ascii_case(name))
        })
}

fn unwrap_parens(mut expr: &Expr) -> &Expr {
    while let Expr::Parenthesized(items) = expr {
        if items.len() == 1 {
            expr = &items[0];
        } else {
            break;
        }
    }
    expr
}

fn bare_column_name(expr: &Expr) -> Option<String> {
    match unwrap_parens(expr) {
        Expr::Column { name, .. } => Some(name.clone()),
        _ => None,
    }
}

fn column_table_and_name(expr: &Expr) -> Option<(Option<&str>, String)> {
    match unwrap_parens(expr) {
        Expr::Column { table, name, .. } => Some((table.as_deref(), name.clone())),
        _ => None,
    }
}

fn parse_finite_limit_offset(limit: Option<&Limit>) -> Option<(usize, usize)> {
    let lim = limit?;
    if lim.with_ties {
        return None;
    }
    let take_expr = lim.limit.as_ref()?;
    let take = usize::try_from(eval_non_negative_u64(take_expr)?).ok()?;
    let skip = match &lim.offset {
        Some(expr) => usize::try_from(eval_non_negative_u64(expr)?).ok()?,
        None => 0,
    };
    Some((take, skip))
}

fn eval_non_negative_u64(expr: &Expr) -> Option<u64> {
    match unwrap_parens(expr) {
        Expr::Literal(Literal::Number(num)) => match num.value {
            NumberValue::UInt64(v) => Some(v),
            _ => None,
        },
        Expr::Unary {
            op: UnaryOp::Positive,
            expr,
        } => eval_non_negative_u64(expr),
        _ => None,
    }
}

fn eval_constant_f64(expr: &Expr) -> Option<f64> {
    match unwrap_parens(expr) {
        Expr::Literal(Literal::Number(num)) => match num.value {
            NumberValue::UInt64(v) => Some(v as f64),
            NumberValue::Int64(v) => Some(v as f64),
            NumberValue::Float64(v) => Some(v),
        },
        Expr::Unary {
            op: UnaryOp::Positive,
            expr,
        } => eval_constant_f64(expr),
        Expr::Unary {
            op: UnaryOp::Negative,
            expr,
        } => eval_constant_f64(expr).map(|v| -v),
        _ => None,
    }
}

fn term_to_sort_order(term: &OrderingTerm) -> Option<SortOrder> {
    if term.locale.is_some() || term.with_fill.is_some() {
        return None;
    }
    let descending = matches!(term.order, Some(SqlSortOrder::Desc));
    let nulls_first = matches!(term.nulls, Some(NullsOrder::First));
    Some(SortOrder {
        descending,
        nulls_first,
        collation: Collation::Binary,
    })
}

fn expr_has_aggregate_or_window(expr: &Expr) -> bool {
    match expr {
        Expr::Function {
            name,
            over,
            args,
            order_by,
            filter,
            ..
        } => {
            if over.is_some()
                || AGGREGATE_SPELLINGS.iter().any(|(alias, canonical)| {
                    alias.eq_ignore_ascii_case(name) || canonical.eq_ignore_ascii_case(name)
                })
            {
                return true;
            }
            let args_match = match args {
                FunctionArgs::List(v) => v.iter().any(expr_has_aggregate_or_window),
                FunctionArgs::Star | FunctionArgs::Empty => false,
            };
            args_match
                || order_by
                    .iter()
                    .any(|t| expr_has_aggregate_or_window(&t.expr))
                || filter.as_deref().is_some_and(expr_has_aggregate_or_window)
        }
        _ => {
            let mut found = false;
            visit_expr_children(expr, &mut |child| {
                if !found && expr_has_aggregate_or_window(child) {
                    found = true;
                }
            });
            found
        }
    }
}

fn expr_has_subquery(expr: &Expr) -> bool {
    match expr {
        Expr::Subquery(_) | Expr::Exists { .. } => true,
        Expr::In { expr, rhs, .. } => {
            expr_has_subquery(expr)
                || match rhs {
                    InRhs::Select(_) | InRhs::Table { .. } => true,
                    InRhs::List(v) => v.iter().any(expr_has_subquery),
                }
        }
        _ => {
            let mut found = false;
            visit_expr_children(expr, &mut |child| {
                if !found && expr_has_subquery(child) {
                    found = true;
                }
            });
            found
        }
    }
}

fn visit_expr_children(expr: &Expr, f: &mut dyn FnMut(&Expr)) {
    match expr {
        Expr::Unary { expr, .. }
        | Expr::Cast { expr, .. }
        | Expr::Element { expr, .. }
        | Expr::Interval { expr, .. }
        | Expr::IsNull(expr)
        | Expr::NotNull(expr) => f(expr),
        Expr::Lambda { body, .. } => f(body),
        Expr::Binary { left, right, .. } => {
            f(left);
            f(right);
        }
        Expr::Subscript { expr, index } => {
            f(expr);
            f(index);
        }
        Expr::Like {
            lhs, rhs, escape, ..
        } => {
            f(lhs);
            f(rhs);
            if let Some(e) = escape.as_deref() {
                f(e);
            }
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            f(expr);
            f(low);
            f(high);
        }
        Expr::Case {
            operand,
            whens,
            else_expr,
        } => {
            if let Some(op) = operand.as_deref() {
                f(op);
            }
            for (w, t) in whens {
                f(w);
                f(t);
            }
            if let Some(el) = else_expr.as_deref() {
                f(el);
            }
        }
        Expr::Function {
            args,
            order_by,
            filter,
            ..
        } => {
            if let FunctionArgs::List(v) = args {
                for a in v {
                    f(a);
                }
            }
            for term in order_by {
                f(&term.expr);
            }
            if let Some(flt) = filter.as_deref() {
                f(flt);
            }
        }
        Expr::Parenthesized(v) | Expr::Array(v) => {
            for e in v {
                f(e);
            }
        }
        Expr::In { expr, rhs, .. } => {
            f(expr);
            if let InRhs::List(v) = rhs {
                for e in v {
                    f(e);
                }
            }
        }
        Expr::Literal(_)
        | Expr::Param(_)
        | Expr::Column { .. }
        | Expr::Default
        | Expr::Subquery(_)
        | Expr::Exists { .. } => {}
    }
}

fn collect_bare_column_refs(expr: &Expr, out: &mut HashSet<String>) {
    if let Expr::Column {
        schema: None,
        table: None,
        name,
    } = expr
    {
        out.insert(name.to_ascii_lowercase());
        return;
    }
    visit_expr_children(expr, &mut |child| {
        collect_bare_column_refs(child, out);
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_catalog::{ColumnDef, ConstraintDefs, GeneratedColumn, StorageBinding};
    use coordinator_sql::{Statement, parse};

    fn sample_docs_table() -> TableDef {
        let mut realized_col = ColumnDef::new("body_len_stored", DataType::UInt64);
        realized_col.generated = Some(GeneratedColumn {
            expr: Expr::Literal(Literal::number(0u64)),
            stored: true,
        });
        let mut alias_col = ColumnDef::new("summary_alias", DataType::String);
        alias_col.generated = Some(GeneratedColumn {
            expr: Expr::Column {
                schema: None,
                table: None,
                name: "body".to_owned(),
            },
            stored: false,
        });
        TableDef {
            name: "docs".to_owned(),
            columns: vec![
                ColumnDef::new("id", DataType::UInt64),
                ColumnDef::new("title", DataType::String),
                ColumnDef::new("body", DataType::String),
                realized_col,
                alias_col,
            ],
            checks: Vec::new(),
            constraints: ConstraintDefs::default(),
            storage: StorageBinding::default(),
        }
    }

    fn plan_select(sql: &str) -> DistributedSearchPlan {
        let ast = parse(sql).unwrap();
        let Statement::Select(sel) = &ast.statements[0] else {
            panic!("expected SELECT");
        };
        try_plan_distributed_search(sel, "default", &|_| false, &|_, _| false)
            .unwrap()
            .expect("expected distributed search plan")
    }

    #[test]
    fn two_phase_star_expansion_omits_generated_columns_and_never_defers_virtual_aliases() {
        let def = sample_docs_table();
        let eff = EffectiveSearchSettings {
            two_phase: true,
            ..EffectiveSearchSettings::default()
        };

        // `SELECT *, bm25(...) AS score` must only project the 3 non-generated columns + score.
        let star_plan = plan_select(
            "SELECT *, bm25(body, 'rust') AS score FROM docs ORDER BY score DESC LIMIT 5",
        );
        let star_exec = star_plan.resolve_execution(Some(&def), &eff, 2, true);
        assert!(star_exec.two_phase);
        assert_eq!(star_exec.output_sources.len(), 4);
        assert!(
            !star_exec
                .phase2_column_names
                .iter()
                .any(|n| n == "body_len_stored" || n == "summary_alias"),
            "generated columns must not leak into star expansion: {:?}",
            star_exec.phase2_column_names
        );

        // Explicit virtual `ALIAS` column must stay in Phase 1 (cannot be fetched by RowLocator).
        let alias_plan = plan_select(
            "SELECT id, summary_alias, body, bm25(body, 'rust') AS score FROM docs ORDER BY score DESC LIMIT 5",
        );
        let alias_exec = alias_plan.resolve_execution(Some(&def), &eff, 2, true);
        assert!(alias_exec.two_phase);
        assert_eq!(alias_exec.phase2_column_names, vec!["body".to_owned()]);
        assert!(
            alias_exec.branches[0].sql.contains("summary_alias"),
            "virtual ALIAS column must stay in Phase-1 SQL: {}",
            alias_exec.branches[0].sql
        );
    }

    #[test]
    fn two_phase_keeps_aliased_columns_referenced_by_phase1_expressions_or_order_by() {
        let def = sample_docs_table();
        let eff = EffectiveSearchSettings {
            two_phase: true,
            ..EffectiveSearchSettings::default()
        };

        // Alias `t` used in another SELECT expression `length(t)`.
        let sel_ref = plan_select(
            "SELECT id, title AS t, length(t) AS t_len, body, bm25(body, 'rust') AS score FROM docs ORDER BY score DESC LIMIT 5",
        );
        let sel_exec = sel_ref.resolve_execution(Some(&def), &eff, 2, true);
        assert!(sel_exec.two_phase);
        assert_eq!(sel_exec.phase2_column_names, vec!["body".to_owned()]);
        assert!(
            sel_exec.branches[0].sql.contains("title AS t"),
            "aliased column referenced by SELECT expression must stay in Phase-1 SQL: {}",
            sel_exec.branches[0].sql
        );

        // Alias `t` used inside a compound ORDER BY expression `lower(t)`.
        let ord_ref = plan_select(
            "SELECT id, title AS t, body, bm25(body, 'rust') AS score FROM docs ORDER BY score DESC, lower(t) ASC LIMIT 5",
        );
        let ord_exec = ord_ref.resolve_execution(Some(&def), &eff, 2, true);
        assert!(ord_exec.two_phase);
        assert_eq!(ord_exec.phase2_column_names, vec!["body".to_owned()]);
        assert!(
            ord_exec.branches[0].sql.contains("title AS t"),
            "aliased column referenced by ORDER BY expression must stay in Phase-1 SQL: {}",
            ord_exec.branches[0].sql
        );
    }

    #[test]
    fn two_phase_skips_computed_default_columns() {
        let mut def = sample_docs_table();
        let mut comp_def_col = ColumnDef::new("tag_def", DataType::String);
        comp_def_col.default = Some("concat('t:', body)".into());
        comp_def_col.default_value = None;
        def.columns.push(comp_def_col);

        let eff = EffectiveSearchSettings {
            two_phase: true,
            ..EffectiveSearchSettings::default()
        };
        let explicit_plan = plan_select(
            "SELECT id, summary_alias, tag_def, body FROM docs ORDER BY bm25(body, 'rust') DESC LIMIT 5",
        );
        let explicit_exec = explicit_plan.resolve_execution(Some(&def), &eff, 2, true);
        assert!(explicit_exec.two_phase);
        assert_eq!(explicit_exec.phase2_column_names, vec!["body"]);
        assert!(matches!(
            explicit_exec.output_sources[1],
            OutputColumnSource::Phase1 { .. }
        ));
        assert!(matches!(
            explicit_exec.output_sources[2],
            OutputColumnSource::Phase1 { .. }
        ));
        assert!(matches!(
            explicit_exec.output_sources[3],
            OutputColumnSource::Phase2 { .. }
        ));
    }
}
