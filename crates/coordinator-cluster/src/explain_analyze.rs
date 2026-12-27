/*!
 * Distributed `EXPLAIN ANALYZE` telemetry collection and `TREE` / `TEXT` / `JSON`
 * rendering for multi-shard queries.
 *
 * All timing wrappers ([`MeasuredLocalStream`], [`MeasuredRemoteStream`], and
 * [`ProfiledShardOpener`]) are instantiated strictly on the `EXPLAIN ANALYZE` path so
 * normal distributed query execution incurs zero overhead.
 */

use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use coordinator_columns::Block;
use coordinator_plan::{
    AggregatePhase, DistributedDag, ExchangeRouting, JoinStrategy, PlanNode, StageOutput,
};
use coordinator_sql::{ExplainFormat, Setting};
use coordinator_types::{DataType, Error, QueryResult, Value};

use crate::distributed_table::ShardStreamOpener;
use crate::search_plan::{DistributedSearchPlan, ResolvedSearchExecution, SearchPlanMode};
use crate::search_rpc::EffectiveSearchSettings;
use crate::topology::OnNodeError;
use crate::transport::{LocalBlockStream, RemoteResultStream};

/** Per-shard runtime telemetry captured for one distributed stage or fan-out. */
#[derive(Debug, Clone, PartialEq)]
pub struct ShardStageMetrics {
    /** Shard identifier (local node ID or remote shard ID). */
    pub shard_id: String,
    /** Wall-clock execution time for this shard in milliseconds. */
    pub wall_ms: f64,
    /** Rows produced or streamed by this shard. */
    pub rows: u64,
    /** Network wire bytes transferred by or from this shard (`0` for local in-memory streams). */
    pub wire_bytes: u64,
}

/** Aggregated cross-shard latency distribution and skew indicator for one stage. */
#[derive(Debug, Clone, PartialEq)]
pub struct StageSkewSummary {
    /** Number of participating shards recorded in this stage. */
    pub shards: usize,
    /** Minimum shard wall-clock time in milliseconds. */
    pub min_ms: f64,
    /** Median shard wall-clock time in milliseconds. */
    pub median_ms: f64,
    /** Maximum shard wall-clock time in milliseconds. */
    pub max_ms: f64,
    /** True when `shards >= 2 && max_ms > 2.0 * median_ms && max_ms >= 5.0`. */
    pub skew_warning: bool,
}

impl StageSkewSummary {
    /** Compute min, median, max, and skew warning from per-shard metrics. */
    pub fn compute(shards: &[ShardStageMetrics]) -> Self {
        let count = shards.len();
        if count == 0 {
            return Self {
                shards: 0,
                min_ms: 0.0,
                median_ms: 0.0,
                max_ms: 0.0,
                skew_warning: false,
            };
        }
        let mut times: Vec<f64> = shards.iter().map(|s| s.wall_ms).collect();
        times.sort_by(f64::total_cmp);
        let min_ms = times[0];
        let max_ms = times[count - 1];
        let median_ms = if count % 2 == 1 {
            times[count / 2]
        } else {
            (times[count / 2 - 1] + times[count / 2]) / 2.0
        };
        let skew_warning = count >= 2 && max_ms > 2.0 * median_ms && max_ms >= 5.0;
        Self {
            shards: count,
            min_ms,
            median_ms,
            max_ms,
            skew_warning,
        }
    }
}

/** Per-stage runtime telemetry for distributed `EXPLAIN ANALYZE`. */
#[derive(Debug, Clone, PartialEq)]
pub struct DistributedStageProfile {
    /** Zero-based stage identifier. */
    pub stage_id: u16,
    /** Topological wave depth (`0` = leaves). */
    pub wave: u16,
    /** Stage execution placement (`"AllShards"` or `"CoordinatorOnly"`). */
    pub placement: String,
    /** Output exchange routing (`"Broadcast"`, `"HashPartition"`, or `"Gather"`). */
    pub routing: String,
    /** Concise operator chain summary for this stage. */
    pub description: String,
    /** Total stage wall-clock time in milliseconds. */
    pub wall_ms: f64,
    /** Total rows produced or streamed across participating shards. */
    pub rows: u64,
    /** Total exchange/wire bytes transferred in this stage. */
    pub exchange_bytes: u64,
    /** Per-shard latency, row, and wire-byte breakdown. */
    pub shard_metrics: Vec<ShardStageMetrics>,
    /** Aggregated latency skew summary across `shard_metrics`. */
    pub skew: StageSkewSummary,
}

impl DistributedStageProfile {
    /** Build a stage profile and compute its [`StageSkewSummary`] automatically. */
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        stage_id: u16,
        wave: u16,
        placement: impl Into<String>,
        routing: impl Into<String>,
        description: impl Into<String>,
        wall_ms: f64,
        rows: u64,
        exchange_bytes: u64,
        shard_metrics: Vec<ShardStageMetrics>,
    ) -> Self {
        let skew = StageSkewSummary::compute(&shard_metrics);
        Self {
            stage_id,
            wave,
            placement: placement.into(),
            routing: routing.into(),
            description: description.into(),
            wall_ms,
            rows,
            exchange_bytes,
            shard_metrics,
            skew,
        }
    }
}

/** Per-phase wall-clock breakdown in milliseconds for distributed search `EXPLAIN ANALYZE`. */
#[derive(Debug, Clone, Default, PartialEq)]
pub struct SearchStageTimingMs {
    /** Step A: global BM25 corpus statistics collection latency (`0.0` when disabled). */
    pub stats_ms: f64,
    /** Step B / Phase 1: parallel top-K candidate scatter across shards. */
    pub scatter_ms: f64,
    /** Step C: coordinator-side global merge / global RRF fusion and slicing. */
    pub merge_ms: f64,
    /** Step D / Phase 2: batch payload fetch by `RowLocator` (`0.0` in 1-phase mode). */
    pub fetch_ms: f64,
}

/** Search-specific runtime telemetry recorded exclusively during `EXPLAIN ANALYZE`. */
#[derive(Debug, Clone, PartialEq)]
pub struct DistributedSearchAnalyzeMetrics {
    /** `"vector"`, `"bm25"`, `"hybrid_rrf"`, or `"hybrid_weighted"`. */
    pub search_kind: &'static str,
    /** Total candidate rows collected across all shards and branches before coordinator fusion. */
    pub search_candidates: u64,
    /** Per-phase wall-clock breakdown in milliseconds. */
    pub search_stage_ms: SearchStageTimingMs,
    /** Whether two-phase late payload fetch actually executed (`false` if skipped or fell back). */
    pub two_phase_fetch: bool,
    /** Whether a Phase-2 lease miss or transport failure triggered automatic 1-phase fallback. */
    pub two_phase_fallback: bool,
    /** Whether cluster-wide BM25 IDF (`bm25_global_idf = 1`) executed. */
    pub bm25_global_idf: bool,
    /** Effective oversample factor applied to per-shard candidate limits. */
    pub oversample: u64,
}

/** Complete distributed `EXPLAIN ANALYZE` execution profile. */
#[derive(Debug, Clone, PartialEq)]
pub struct DistributedAnalyzeProfile {
    /** Execution path taken: `"distributed_level1"`, `"distributed_dag"`, `"distributed_search"`, or `"distributed_coordinator"`. */
    pub execution_mode: &'static str,
    /** Coordinator planning time in milliseconds. */
    pub planning_ms: f64,
    /** End-to-end execution time in milliseconds. */
    pub execution_ms: f64,
    /** Total output rows emitted by the final stream. */
    pub output_rows: u64,
    /** Output column names of the profiled inner query. */
    pub output_columns: Vec<String>,
    /** Optional 64-bit structural DAG plan fingerprint (`distributed_dag` only). */
    pub plan_fingerprint: Option<u64>,
    /** Ordered stage / wave execution profiles. */
    pub stages: Vec<DistributedStageProfile>,
    /** Optional distributed search telemetry (`distributed_search` only; `None` for all other modes). */
    pub search_metrics: Option<DistributedSearchAnalyzeMetrics>,
}

impl DistributedAnalyzeProfile {
    /** Total exchange/wire bytes across all recorded stages. */
    pub fn total_exchange_bytes(&self) -> u64 {
        self.stages
            .iter()
            .fold(0u64, |acc, s| acc.saturating_add(s.exchange_bytes))
    }

    /**
     * Render the distributed execution profile as a Unicode tree (`├─`, `└─`, `│`).
     */
    pub fn format_tree(&self) -> String {
        let mut out = String::with_capacity(512);
        let _ = writeln!(
            out,
            "Distributed Execution ({}) | Planning: {:.2} ms | Execution: {:.2} ms | Rows: {} | Exchange: {}",
            self.execution_mode,
            self.planning_ms,
            self.execution_ms,
            self.output_rows,
            format_bytes(self.total_exchange_bytes()),
        );
        if let Some(ref sm) = self.search_metrics {
            let fallback_tag = if sm.two_phase_fallback {
                " | two_phase_fallback=true"
            } else {
                ""
            };
            let _ = writeln!(
                out,
                "Search: kind={} | candidates={} | bm25_global_idf={} | two_phase_fetch={} | oversample={}{} | stages(ms): stats={:.2}, scatter={:.2}, merge={:.2}, fetch={:.2}",
                sm.search_kind,
                sm.search_candidates,
                if sm.bm25_global_idf { "on" } else { "off" },
                if sm.two_phase_fetch { "on" } else { "off" },
                sm.oversample,
                fallback_tag,
                sm.search_stage_ms.stats_ms,
                sm.search_stage_ms.scatter_ms,
                sm.search_stage_ms.merge_ms,
                sm.search_stage_ms.fetch_ms,
            );
        }
        let count = self.stages.len();
        for (idx, stage) in self.stages.iter().enumerate() {
            let is_last = idx + 1 == count;
            let connector = if is_last { "└─ " } else { "├─ " };
            let branch = if is_last { "   " } else { "│  " };
            let _ = writeln!(
                out,
                "{connector}Stage #{} [wave {}, {} -> {}] (wall={:.2} ms, rows={}, exchange={})",
                stage.stage_id,
                stage.wave,
                stage.placement,
                stage.routing,
                stage.wall_ms,
                stage.rows,
                format_bytes(stage.exchange_bytes),
            );
            if !stage.description.is_empty() {
                let _ = writeln!(out, "{branch}│  Operators: {}", stage.description);
            }
            if stage.skew.shards > 0 {
                let skew_tag = if stage.skew.skew_warning {
                    " [SKEW WARNING]"
                } else {
                    ""
                };
                let _ = writeln!(
                    out,
                    "{branch}│  Shards: {} (min={:.2} ms, median={:.2} ms, max={:.2} ms){skew_tag}",
                    stage.skew.shards, stage.skew.min_ms, stage.skew.median_ms, stage.skew.max_ms,
                );
                for shard in &stage.shard_metrics {
                    let _ = writeln!(
                        out,
                        "{branch}│    • {}: {:.2} ms | {} rows | {}",
                        shard.shard_id,
                        shard.wall_ms,
                        shard.rows,
                        format_bytes(shard.wire_bytes),
                    );
                }
            }
        }
        if out.ends_with('\n') {
            out.pop();
        }
        out
    }

    /**
     * Render the distributed execution profile as plain ASCII indented text
     * (no Unicode box-drawing glyphs).
     */
    pub fn format_text(&self) -> String {
        let mut out = String::with_capacity(512);
        let _ = writeln!(
            out,
            "Distributed Execution ({}) | Planning: {:.2} ms | Execution: {:.2} ms | Rows: {} | Exchange: {}",
            self.execution_mode,
            self.planning_ms,
            self.execution_ms,
            self.output_rows,
            format_bytes(self.total_exchange_bytes()),
        );
        if let Some(ref sm) = self.search_metrics {
            let fallback_tag = if sm.two_phase_fallback {
                " | two_phase_fallback=true"
            } else {
                ""
            };
            let _ = writeln!(
                out,
                "Search: kind={} | candidates={} | bm25_global_idf={} | two_phase_fetch={} | oversample={}{} | stages(ms): stats={:.2}, scatter={:.2}, merge={:.2}, fetch={:.2}",
                sm.search_kind,
                sm.search_candidates,
                if sm.bm25_global_idf { "on" } else { "off" },
                if sm.two_phase_fetch { "on" } else { "off" },
                sm.oversample,
                fallback_tag,
                sm.search_stage_ms.stats_ms,
                sm.search_stage_ms.scatter_ms,
                sm.search_stage_ms.merge_ms,
                sm.search_stage_ms.fetch_ms,
            );
        }
        for stage in &self.stages {
            let _ = writeln!(
                out,
                "  Stage #{} [wave {}, {} -> {}] (wall={:.2} ms, rows={}, exchange={})",
                stage.stage_id,
                stage.wave,
                stage.placement,
                stage.routing,
                stage.wall_ms,
                stage.rows,
                format_bytes(stage.exchange_bytes),
            );
            if !stage.description.is_empty() {
                let _ = writeln!(out, "    Operators: {}", stage.description);
            }
            if stage.skew.shards > 0 {
                let skew_tag = if stage.skew.skew_warning {
                    " [SKEW WARNING]"
                } else {
                    ""
                };
                let _ = writeln!(
                    out,
                    "    Shards: {} (min={:.2} ms, median={:.2} ms, max={:.2} ms){skew_tag}",
                    stage.skew.shards, stage.skew.min_ms, stage.skew.median_ms, stage.skew.max_ms,
                );
                for shard in &stage.shard_metrics {
                    let _ = writeln!(
                        out,
                        "      - {}: {:.2} ms | {} rows | {}",
                        shard.shard_id,
                        shard.wall_ms,
                        shard.rows,
                        format_bytes(shard.wire_bytes),
                    );
                }
            }
        }
        if out.ends_with('\n') {
            out.pop();
        }
        out
    }

    /**
     * Render the distributed execution profile as a single self-contained JSON document
     * (`version: 1`, `mode: "distributed"`).
     */
    pub fn format_json(&self) -> String {
        let mut out = String::with_capacity(768);
        out.push_str("{\"version\":1,\"mode\":\"distributed\",\"execution_mode\":");
        json_escape_into(&mut out, self.execution_mode);
        let _ = write!(
            out,
            ",\"planning_ms\":{:.3},\"execution_ms\":{:.3},\"output_rows\":{},\"exchange_bytes\":{},\"plan_fingerprint\":",
            self.planning_ms,
            self.execution_ms,
            self.output_rows,
            self.total_exchange_bytes(),
        );
        match self.plan_fingerprint {
            Some(fp) => {
                let _ = write!(out, "\"{fp:016x}\"");
            }
            None => out.push_str("null"),
        }
        out.push_str(",\"output_columns\":[");
        for (idx, col) in self.output_columns.iter().enumerate() {
            if idx > 0 {
                out.push(',');
            }
            json_escape_into(&mut out, col);
        }
        out.push_str("],\"stages\":[");
        for (idx, stage) in self.stages.iter().enumerate() {
            if idx > 0 {
                out.push(',');
            }
            let _ = write!(
                out,
                "{{\"stage_id\":{},\"wave\":{},\"placement\":",
                stage.stage_id, stage.wave
            );
            json_escape_into(&mut out, &stage.placement);
            out.push_str(",\"routing\":");
            json_escape_into(&mut out, &stage.routing);
            out.push_str(",\"description\":");
            json_escape_into(&mut out, &stage.description);
            let _ = write!(
                out,
                ",\"wall_ms\":{:.3},\"rows\":{},\"exchange_bytes\":{},\"shards\":{},\"min_ms\":{:.3},\"median_ms\":{:.3},\"max_ms\":{:.3},\"skew_warning\":{},\"shard_metrics\":[",
                stage.wall_ms,
                stage.rows,
                stage.exchange_bytes,
                stage.skew.shards,
                stage.skew.min_ms,
                stage.skew.median_ms,
                stage.skew.max_ms,
                stage.skew.skew_warning,
            );
            for (sidx, shard) in stage.shard_metrics.iter().enumerate() {
                if sidx > 0 {
                    out.push(',');
                }
                out.push_str("{\"shard_id\":");
                json_escape_into(&mut out, &shard.shard_id);
                let _ = write!(
                    out,
                    ",\"wall_ms\":{:.3},\"rows\":{},\"wire_bytes\":{}}}",
                    shard.wall_ms, shard.rows, shard.wire_bytes,
                );
            }
            out.push_str("]}");
        }
        out.push(']');
        if let Some(ref sm) = self.search_metrics {
            out.push_str(",\"search\":{\"kind\":");
            json_escape_into(&mut out, sm.search_kind);
            let _ = write!(
                out,
                ",\"search_candidates\":{},\"search_stage_ms\":{{\"stats_ms\":{:.3},\"scatter_ms\":{:.3},\"merge_ms\":{:.3},\"fetch_ms\":{:.3}}},\"two_phase_fetch\":{},\"two_phase_fallback\":{},\"bm25_global_idf\":{},\"oversample\":{}}}",
                sm.search_candidates,
                sm.search_stage_ms.stats_ms,
                sm.search_stage_ms.scatter_ms,
                sm.search_stage_ms.merge_ms,
                sm.search_stage_ms.fetch_ms,
                sm.two_phase_fetch,
                sm.two_phase_fallback,
                sm.bm25_global_idf,
                sm.oversample,
            );
        }
        out.push('}');
        out
    }

    /**
     * Convert this profile into a single-column `"explain"` [`QueryResult`] formatted
     * according to `format`.
     *
     * `ExplainFormat::Json` always emits a single row containing the complete JSON object;
     * `TREE` and `TEXT` emit one row per formatted line, matching local `EXPLAIN ANALYZE`.
     */
    pub fn into_query_result(&self, format: Option<ExplainFormat>) -> QueryResult {
        let rows = match format {
            Some(ExplainFormat::Json) => vec![vec![Value::string(self.format_json())]],
            Some(ExplainFormat::Text) => self
                .format_text()
                .lines()
                .map(|line| vec![Value::string(line)])
                .collect(),
            None | Some(ExplainFormat::Tree) => self
                .format_tree()
                .lines()
                .map(|line| vec![Value::string(line)])
                .collect(),
        };
        QueryResult {
            columns: vec!["explain".to_owned()],
            types: vec![DataType::String],
            rows,
        }
    }
}

/**
 * Render a static [`DistributedDag`] as a single self-contained JSON document for
 * `EXPLAIN (FORMAT JSON) SELECT ...` over distributed user tables.
 */
pub(crate) fn format_distributed_dag_json(dag: &DistributedDag) -> String {
    let mut out = String::with_capacity(512);
    let _ = write!(
        out,
        "{{\"version\":1,\"mode\":\"explain_distributed\",\"execution_mode\":\"distributed_dag\",\"plan_fingerprint\":\"{:016x}\",\"total_waves\":{},\"root_stage\":{},\"output_columns\":[",
        dag.plan_fingerprint, dag.total_waves, dag.root_stage,
    );
    for (idx, col) in dag.result_columns.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        json_escape_into(&mut out, col);
    }
    out.push_str("],\"stages\":[");
    for (idx, stage) in dag.stages.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        let routing = stage_routing_label(&stage.output);
        let desc = describe_dag_stage(&stage.root);
        let _ = write!(
            out,
            "{{\"stage_id\":{},\"wave\":{},\"placement\":",
            stage.id, stage.wave
        );
        json_escape_into(&mut out, stage.placement.as_str());
        out.push_str(",\"routing\":");
        json_escape_into(&mut out, &routing);
        out.push_str(",\"description\":");
        json_escape_into(&mut out, &desc);
        out.push_str(",\"inputs\":[");
        for (iidx, inp) in stage.inputs.iter().enumerate() {
            if iidx > 0 {
                out.push(',');
            }
            let _ = write!(
                out,
                "{{\"input_idx\":{},\"upstream_stage\":{},\"upstream_placement\":",
                inp.input_idx, inp.upstream_stage
            );
            json_escape_into(&mut out, inp.upstream_placement.as_str());
            out.push('}');
        }
        out.push_str("],\"plan\":");
        write_dag_plan_node_json(&mut out, &stage.root);
        out.push('}');
    }
    out.push_str("]}");
    out
}

/**
 * Render a static `EXPLAIN [(FORMAT TREE | TEXT | JSON)]` plan for a distributed search query.
 */
pub(crate) fn format_distributed_search_explain(
    plan: &DistributedSearchPlan,
    eff: &EffectiveSearchSettings,
    resolved: &ResolvedSearchExecution,
    shard_count: usize,
    format: Option<ExplainFormat>,
) -> QueryResult {
    let need_global_idf = eff.bm25_global_idf && !plan.bm25_probes.is_empty();
    let rows = match format {
        Some(ExplainFormat::Json) => {
            let json = format_distributed_search_explain_json(
                plan,
                eff,
                resolved,
                shard_count,
                need_global_idf,
            );
            vec![vec![Value::string(json)]]
        }
        Some(ExplainFormat::Text) => format_distributed_search_explain_lines(
            plan,
            eff,
            resolved,
            shard_count,
            need_global_idf,
            false,
        )
        .into_iter()
        .map(|line| vec![Value::string(line)])
        .collect(),
        None | Some(ExplainFormat::Tree) => format_distributed_search_explain_lines(
            plan,
            eff,
            resolved,
            shard_count,
            need_global_idf,
            true,
        )
        .into_iter()
        .map(|line| vec![Value::string(line)])
        .collect(),
    };
    QueryResult {
        columns: vec!["explain".to_owned()],
        types: vec![DataType::String],
        rows,
    }
}

fn format_distributed_search_explain_lines(
    plan: &DistributedSearchPlan,
    eff: &EffectiveSearchSettings,
    resolved: &ResolvedSearchExecution,
    shard_count: usize,
    need_global_idf: bool,
    tree: bool,
) -> Vec<String> {
    let mut lines = Vec::new();
    let mid = if tree { "├─ " } else { "  " };
    let last = if tree { "└─ " } else { "  " };
    let sub_mid = if tree { "│  ├─ " } else { "    - " };
    let sub_last = if tree { "│  └─ " } else { "    - " };

    lines.push(format!("Distributed Search Plan ({})", plan.kind.title()));
    lines.push(format!(
        "{mid}Table: {}.{} (shards: {shard_count})",
        plan.db, plan.table
    ));
    let payload_suffix = if resolved.two_phase && !resolved.phase2_column_names.is_empty() {
        format!(
            " (payload cols: {})",
            resolved.phase2_column_names.join(", ")
        )
    } else {
        String::new()
    };
    lines.push(format!(
        "{mid}Settings: bm25_global_idf={}, oversample={}, two_phase_fetch={}{payload_suffix}",
        if need_global_idf { "on" } else { "off" },
        eff.oversample,
        if resolved.two_phase { "on" } else { "off" },
    ));
    if need_global_idf {
        lines.push(format!(
            "{mid}Step A: CollectBm25TermStats [AllShards -> Coordinator] (probes: {})",
            plan.bm25_probes.len()
        ));
    }
    lines.push(format!(
        "{mid}Phase 1: ScatterTopK [AllShards -> Coordinator]"
    ));
    match &plan.mode {
        SearchPlanMode::SingleBranch(sb) => {
            let shard_lim = resolved.shard_limits.first().copied().unwrap_or(plan.limit);
            lines.push(format!(
                "{sub_last}Branch #0 ({}): {}, shard_limit={shard_lim}, global_limit={}",
                sb.signal.label(),
                sb.signal_description,
                plan.limit.saturating_add(plan.offset),
            ));
        }
        SearchPlanMode::HybridRrf(rrf) => {
            let b_count = rrf.branches.len();
            for (idx, b) in rrf.branches.iter().enumerate() {
                let prefix = if idx + 1 == b_count {
                    sub_last
                } else {
                    sub_mid
                };
                let shard_lim = resolved
                    .shard_limits
                    .get(idx)
                    .copied()
                    .unwrap_or(b.branch_limit);
                lines.push(format!(
                    "{prefix}Branch #{} ({}): {}, shard_limit={shard_lim}, global_limit={}, rrf_k={}",
                    b.branch_id,
                    b.signal.label(),
                    b.description,
                    b.branch_limit,
                    b.rrf_k,
                ));
            }
        }
    }
    let merge_prefix = if resolved.two_phase { mid } else { last };
    match &plan.mode {
        SearchPlanMode::HybridRrf(rrf) => {
            lines.push(format!(
                "{merge_prefix}Coordinator: GlobalRrfMerge (branches={}, offset={}, limit={})",
                rrf.branches.len(),
                plan.offset,
                plan.limit,
            ));
        }
        SearchPlanMode::SingleBranch(_) => {
            lines.push(format!(
                "{merge_prefix}Coordinator: TopKMerge (offset={}, limit={})",
                plan.offset, plan.limit,
            ));
        }
    }
    if resolved.two_phase {
        lines.push(format!(
            "{last}Phase 2: FetchByLocator [WinningShards -> Coordinator] (columns: {})",
            resolved.phase2_column_names.join(", "),
        ));
    }
    lines
}

fn format_distributed_search_explain_json(
    plan: &DistributedSearchPlan,
    eff: &EffectiveSearchSettings,
    resolved: &ResolvedSearchExecution,
    shard_count: usize,
    need_global_idf: bool,
) -> String {
    let mut out = String::with_capacity(512);
    out.push_str(
        "{\"version\":1,\"mode\":\"explain_distributed\",\"execution_mode\":\"distributed_search\",\"search_kind\":",
    );
    json_escape_into(&mut out, plan.kind.as_str());
    out.push_str(",\"table\":");
    json_escape_into(&mut out, &format!("{}.{}", plan.db, plan.table));
    let _ = write!(
        out,
        ",\"shards\":{shard_count},\"bm25_global_idf\":{need_global_idf},\"oversample\":{},\"two_phase_fetch\":{},\"payload_columns\":[",
        eff.oversample, resolved.two_phase
    );
    for (idx, col) in resolved.phase2_column_names.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        json_escape_into(&mut out, col);
    }
    out.push_str("],\"branches\":[");
    match &plan.mode {
        SearchPlanMode::SingleBranch(sb) => {
            let shard_lim = resolved.shard_limits.first().copied().unwrap_or(plan.limit);
            out.push_str("{\"branch_id\":0,\"signal\":");
            json_escape_into(&mut out, sb.signal.label());
            out.push_str(",\"description\":");
            json_escape_into(&mut out, &sb.signal_description);
            let _ = write!(
                out,
                ",\"shard_limit\":{shard_lim},\"global_limit\":{}}}",
                plan.limit.saturating_add(plan.offset)
            );
        }
        SearchPlanMode::HybridRrf(rrf) => {
            for (idx, b) in rrf.branches.iter().enumerate() {
                if idx > 0 {
                    out.push(',');
                }
                let shard_lim = resolved
                    .shard_limits
                    .get(idx)
                    .copied()
                    .unwrap_or(b.branch_limit);
                let _ = write!(out, "{{\"branch_id\":{},\"signal\":", b.branch_id);
                json_escape_into(&mut out, b.signal.label());
                out.push_str(",\"description\":");
                json_escape_into(&mut out, &b.description);
                let _ = write!(
                    out,
                    ",\"shard_limit\":{shard_lim},\"global_limit\":{},\"rrf_k\":{},\"weight\":{}}}",
                    b.branch_limit, b.rrf_k, b.weight
                );
            }
        }
    }
    let _ = write!(
        out,
        "],\"limit\":{},\"offset\":{}}}",
        plan.limit, plan.offset
    );
    out
}

/**
 * Render a static Level-2 coordinator fallback plan as JSON for `EXPLAIN (FORMAT JSON)`.
 */
pub(crate) fn format_distributed_coordinator_explain_json(reason: &str) -> String {
    let mut out = String::with_capacity(256);
    out.push_str(
        "{\"version\":1,\"mode\":\"explain_distributed\",\"execution_mode\":\"distributed_coordinator\",\"plan_fingerprint\":null,\"total_waves\":1,\"root_stage\":0,\"output_columns\":[],\"stages\":[{\"stage_id\":0,\"wave\":0,\"placement\":\"CoordinatorOnly\",\"routing\":\"Gather\",\"description\":",
    );
    json_escape_into(&mut out, reason);
    out.push_str(",\"inputs\":[],\"plan\":{\"operator\":\"CoordinatorStreaming\",\"detail\":");
    json_escape_into(&mut out, reason);
    out.push_str(",\"children\":[]}}]}");
    out
}

/** Extract a concise routing label (`"Broadcast"`, `"HashPartition"`, or `"Gather"`) for a stage. */
pub(crate) fn stage_routing_label(output: &StageOutput) -> String {
    match output {
        StageOutput::Gather { .. } => "Gather".to_owned(),
        StageOutput::Distribute(channels) => {
            let mut has_broadcast = false;
            let mut has_hash = false;
            for ch in channels {
                match ch.routing {
                    ExchangeRouting::Broadcast => has_broadcast = true,
                    ExchangeRouting::HashPartition { .. } => has_hash = true,
                }
            }
            match (has_broadcast, has_hash) {
                (true, true) => "Broadcast+HashPartition".to_owned(),
                (true, false) => "Broadcast".to_owned(),
                (false, true) => "HashPartition".to_owned(),
                (false, false) => "Distribute".to_owned(),
            }
        }
    }
}

/** Build a single-line summary of the main operators inside a [`PlanNode`] stage tree. */
pub(crate) fn describe_dag_stage(node: &PlanNode) -> String {
    let mut parts = Vec::new();
    collect_stage_ops(node, &mut parts, 6);
    parts.join(" -> ")
}

fn collect_stage_ops(node: &PlanNode, out: &mut Vec<String>, limit: usize) {
    if out.len() >= limit {
        return;
    }
    match node {
        PlanNode::Parallel { input } => collect_stage_ops(input, out, limit),
        PlanNode::SeqScan(s) => out.push(format!("SeqScan({})", s.table)),
        PlanNode::SortingKeyScan(s) => out.push(if s.final_merge {
            format!("SortingKeyScan({}) FINAL", s.table)
        } else {
            format!("SortingKeyScan({})", s.table)
        }),
        PlanNode::ExchangeScan { input_idx, .. } => {
            out.push(format!("ExchangeScan(inbox #{input_idx})"))
        }
        PlanNode::SystemTableScan(s) => {
            out.push(format!("SystemTableScan({})", s.table.table().name()))
        }
        PlanNode::TableFunctionScan(_) => out.push("TableFunctionScan".to_owned()),
        PlanNode::Filter { input, .. } => {
            out.push("Filter".to_owned());
            collect_stage_ops(input, out, limit);
        }
        PlanNode::Project { input, .. } => {
            collect_stage_ops(input, out, limit);
        }
        PlanNode::Expand { input, .. } => {
            out.push("Expand".to_owned());
            collect_stage_ops(input, out, limit);
        }
        PlanNode::Sort {
            input, limit: lim, ..
        } => {
            if let Some(l) = lim {
                out.push(format!("TopN(retain={})", l.retain));
            } else {
                out.push("Sort".to_owned());
            }
            collect_stage_ops(input, out, limit);
        }
        PlanNode::Limit { input, .. } => {
            out.push("Limit".to_owned());
            collect_stage_ops(input, out, limit);
        }
        PlanNode::Distinct { input, .. } => {
            out.push("Distinct".to_owned());
            collect_stage_ops(input, out, limit);
        }
        PlanNode::DistinctOn(d) => {
            out.push("DistinctOn".to_owned());
            collect_stage_ops(&d.input, out, limit);
        }
        PlanNode::LimitBy(lb) => {
            out.push("LimitBy".to_owned());
            collect_stage_ops(&lb.input, out, limit);
        }
        PlanNode::Fill(f) => {
            out.push("Fill".to_owned());
            collect_stage_ops(&f.input, out, limit);
        }
        PlanNode::Unpivot(u) => {
            out.push("Unpivot".to_owned());
            collect_stage_ops(&u.input, out, limit);
        }
        PlanNode::Aggregate(a) => {
            let phase = match a.phase {
                AggregatePhase::Single => "Single",
                AggregatePhase::Partial => "Partial",
                AggregatePhase::Final => "Final",
            };
            out.push(format!("Aggregate({phase})"));
            collect_stage_ops(&a.input, out, limit);
        }
        PlanNode::Window(w) => {
            out.push(format!("Window({})", w.functions.len()));
            collect_stage_ops(&w.input, out, limit);
        }
        PlanNode::Join(j) => {
            let strat = match &j.strategy {
                JoinStrategy::Hash { .. } => "Hash",
                JoinStrategy::Asof { .. } => "Asof",
                JoinStrategy::NestedLoop => "NestedLoop",
            };
            out.push(format!("Join({:?}, {strat})", j.join_type));
            collect_stage_ops(&j.left, out, limit);
            collect_stage_ops(&j.right, out, limit);
        }
        PlanNode::LateralJoin(lj) => {
            out.push(format!("LateralJoin({:?})", lj.join_type));
            collect_stage_ops(&lj.left, out, limit);
        }
        PlanNode::SetOp(s) => {
            out.push(format!("SetOp({:?})", s.op));
            collect_stage_ops(&s.left, out, limit);
            collect_stage_ops(&s.right, out, limit);
        }
        PlanNode::CteScan { id, .. } => out.push(format!("CteScan(#{id})")),
        PlanNode::Values { .. } => out.push("Values".to_owned()),
        PlanNode::SingleRow => out.push("SingleRow".to_owned()),
        _ => out.push("Operator".to_owned()),
    }
}

fn write_dag_plan_node_json(out: &mut String, node: &PlanNode) {
    let (op, detail, children): (&str, String, Vec<&PlanNode>) = match node {
        PlanNode::Parallel { input } => ("Parallel", String::new(), vec![input.as_ref()]),
        PlanNode::SeqScan(s) => ("SeqScan", s.table.clone(), vec![]),
        PlanNode::SortingKeyScan(s) => (
            "SortingKeyScan",
            if s.final_merge {
                format!("{} (FINAL)", s.table)
            } else {
                s.table.clone()
            },
            vec![],
        ),
        PlanNode::ExchangeScan { input_idx, .. } => {
            ("ExchangeScan", format!("inbox #{input_idx}"), vec![])
        }
        PlanNode::SystemTableScan(s) => (
            "SystemTableScan",
            format!("system.{}", s.table.table().name()),
            vec![],
        ),
        PlanNode::TableFunctionScan(_) => ("TableFunctionScan", String::new(), vec![]),
        PlanNode::Filter { input, .. } => ("Filter", String::new(), vec![input.as_ref()]),
        PlanNode::Project { input, types, .. } => (
            "Project",
            format!("{} cols", types.len()),
            vec![input.as_ref()],
        ),
        PlanNode::Expand { input, .. } => ("Expand", String::new(), vec![input.as_ref()]),
        PlanNode::Sort { input, limit, .. } => match limit {
            Some(l) => ("TopN", format!("retain={}", l.retain), vec![input.as_ref()]),
            None => ("Sort", String::new(), vec![input.as_ref()]),
        },
        PlanNode::Limit { input, .. } => ("Limit", String::new(), vec![input.as_ref()]),
        PlanNode::Distinct { input, .. } => ("Distinct", String::new(), vec![input.as_ref()]),
        PlanNode::DistinctOn(d) => ("DistinctOn", String::new(), vec![d.input.as_ref()]),
        PlanNode::LimitBy(lb) => ("LimitBy", String::new(), vec![lb.input.as_ref()]),
        PlanNode::Fill(f) => ("Fill", String::new(), vec![f.input.as_ref()]),
        PlanNode::Unpivot(u) => ("Unpivot", String::new(), vec![u.input.as_ref()]),
        PlanNode::Aggregate(a) => {
            let phase = match a.phase {
                AggregatePhase::Single => "Single",
                AggregatePhase::Partial => "Partial",
                AggregatePhase::Final => "Final",
            };
            (
                "Aggregate",
                format!(
                    "{phase}, keys={}, aggs={}",
                    a.group_by.len(),
                    a.aggregates.len()
                ),
                vec![a.input.as_ref()],
            )
        }
        PlanNode::Window(w) => (
            "Window",
            format!("{} funcs", w.functions.len()),
            vec![w.input.as_ref()],
        ),
        PlanNode::Join(j) => {
            let strat = match &j.strategy {
                JoinStrategy::Hash { .. } => "Hash",
                JoinStrategy::Asof { .. } => "Asof",
                JoinStrategy::NestedLoop => "NestedLoop",
            };
            (
                "Join",
                format!("{:?}, {strat}", j.join_type),
                vec![j.left.as_ref(), j.right.as_ref()],
            )
        }
        PlanNode::LateralJoin(lj) => {
            let mut children = vec![&lj.left];
            if let coordinator_plan::LateralRight::Subquery(sub) = &lj.right {
                children.push(sub.as_ref());
            }
            ("LateralJoin", format!("{:?}", lj.join_type), children)
        }
        PlanNode::SetOp(s) => (
            "SetOp",
            format!("{:?}", s.op),
            vec![s.left.as_ref(), s.right.as_ref()],
        ),
        PlanNode::CteScan { id, .. } => ("CteScan", format!("#{id}"), vec![]),
        PlanNode::Values { rows } => ("Values", format!("{} rows", rows.len()), vec![]),
        PlanNode::SingleRow => ("SingleRow", String::new(), vec![]),
        _ => ("Operator", String::new(), vec![]),
    };

    out.push_str("{\"operator\":");
    json_escape_into(out, op);
    out.push_str(",\"detail\":");
    json_escape_into(out, &detail);
    out.push_str(",\"children\":[");
    for (idx, child) in children.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        write_dag_plan_node_json(out, child);
    }
    out.push_str("]}");
}

/** Shared lock-free per-shard counters updated by `EXPLAIN ANALYZE` stream wrappers. */
pub(crate) struct SharedShardCounters {
    pub shard_id: String,
    open_ns: AtomicU64,
    pull_ns: AtomicU64,
    rows: AtomicU64,
    wire_bytes: AtomicU64,
    /** Set when at least one stream was opened against this shard. */
    touched: AtomicU64,
}

impl SharedShardCounters {
    pub(crate) fn new(shard_id: String, initial_open_ns: u64) -> Arc<Self> {
        Arc::new(Self {
            shard_id,
            open_ns: AtomicU64::new(initial_open_ns),
            pull_ns: AtomicU64::new(0),
            rows: AtomicU64::new(0),
            wire_bytes: AtomicU64::new(0),
            touched: AtomicU64::new(0),
        })
    }

    pub(crate) fn add_open_ns(&self, ns: u64) {
        self.touched.fetch_add(1, Ordering::Relaxed);
        self.open_ns.fetch_add(ns, Ordering::Relaxed);
    }

    pub(crate) fn add_pull_ns(&self, ns: u64) {
        self.pull_ns.fetch_add(ns, Ordering::Relaxed);
    }

    pub(crate) fn add_rows(&self, rows: u64) {
        self.rows.fetch_add(rows, Ordering::Relaxed);
    }

    pub(crate) fn add_wire_bytes(&self, bytes: u64) {
        self.wire_bytes.fetch_add(bytes, Ordering::Relaxed);
    }

    pub(crate) fn was_touched(&self) -> bool {
        self.touched.load(Ordering::Relaxed) > 0
    }

    pub(crate) fn snapshot(&self) -> ShardStageMetrics {
        let total_ns = self
            .open_ns
            .load(Ordering::Relaxed)
            .saturating_add(self.pull_ns.load(Ordering::Relaxed));
        ShardStageMetrics {
            shard_id: self.shard_id.clone(),
            wall_ms: ns_to_ms(total_ns),
            rows: self.rows.load(Ordering::Relaxed),
            wire_bytes: self.wire_bytes.load(Ordering::Relaxed),
        }
    }
}

/**
 * Pull wrapper for a local shard [`LocalBlockStream`] used solely during `EXPLAIN ANALYZE`.
 *
 * Records cumulative `next_block()` wall time and rows while keeping `wire_bytes = 0`.
 */
pub(crate) struct MeasuredLocalStream<'a> {
    inner: Box<dyn LocalBlockStream + 'a>,
    counters: Arc<SharedShardCounters>,
}

impl<'a> MeasuredLocalStream<'a> {
    pub(crate) fn new(
        inner: Box<dyn LocalBlockStream + 'a>,
        counters: Arc<SharedShardCounters>,
    ) -> Self {
        Self { inner, counters }
    }
}

impl LocalBlockStream for MeasuredLocalStream<'_> {
    fn columns(&self) -> &[String] {
        self.inner.columns()
    }

    fn types(&self) -> &[DataType] {
        self.inner.types()
    }

    fn next_block(&mut self) -> Result<Option<Block>, Error> {
        let t0 = Instant::now();
        let res = self.inner.next_block();
        self.counters.add_pull_ns(elapsed_ns(t0));
        if let Ok(Some(ref block)) = res {
            self.counters.add_rows(block.rows() as u64);
        }
        res
    }
}

/**
 * Pull wrapper for a remote shard [`RemoteResultStream`] used solely during `EXPLAIN ANALYZE`.
 *
 * Measures `next_block()` latency, row count, and wire bytes (using exact transport
 * [`RemoteResultStream::wire_bytes_read`] when available, falling back to
 * [`Block::estimated_bytes`]).
 */
pub(crate) struct MeasuredRemoteStream {
    inner: Box<dyn RemoteResultStream>,
    counters: Arc<SharedShardCounters>,
    last_wire_snapshot: u64,
}

impl MeasuredRemoteStream {
    pub(crate) fn new(
        inner: Box<dyn RemoteResultStream>,
        counters: Arc<SharedShardCounters>,
    ) -> Self {
        Self {
            inner,
            counters,
            last_wire_snapshot: 0,
        }
    }

    fn sync_wire_bytes(&mut self, fallback_block_bytes: u64) {
        if let Some(exact) = self.inner.wire_bytes_read() {
            let delta = exact.saturating_sub(self.last_wire_snapshot);
            if delta > 0 {
                self.counters.add_wire_bytes(delta);
                self.last_wire_snapshot = exact;
            }
        } else if fallback_block_bytes > 0 {
            self.counters.add_wire_bytes(fallback_block_bytes);
        }
    }
}

impl Drop for MeasuredRemoteStream {
    fn drop(&mut self) {
        self.sync_wire_bytes(0);
    }
}

impl RemoteResultStream for MeasuredRemoteStream {
    fn columns(&self) -> &[String] {
        self.inner.columns()
    }

    fn types(&self) -> &[DataType] {
        self.inner.types()
    }

    fn schema(&self) -> Arc<coordinator_columns::BlockSchema> {
        self.inner.schema()
    }

    fn next_block(&mut self) -> Result<Option<Block>, Error> {
        let t0 = Instant::now();
        let res = self.inner.next_block();
        self.counters.add_pull_ns(elapsed_ns(t0));
        match &res {
            Ok(Some(block)) => {
                self.counters.add_rows(block.rows() as u64);
                self.sync_wire_bytes(block.estimated_bytes());
            }
            Ok(None) => {
                self.sync_wire_bytes(0);
            }
            Err(_) => {
                self.sync_wire_bytes(0);
            }
        }
        res
    }

    fn wire_bytes_read(&self) -> Option<u64> {
        self.inner.wire_bytes_read()
    }
}

/**
 * [`ShardStreamOpener`] decorator used solely during Level-2 `EXPLAIN ANALYZE` to record
 * per-shard scan latency, rows, and wire bytes without modifying normal Level-2 scans.
 */
pub(crate) struct ProfiledShardOpener {
    inner: Arc<dyn ShardStreamOpener>,
    counters: Arc<Vec<Arc<SharedShardCounters>>>,
}

impl ProfiledShardOpener {
    pub(crate) fn new(
        inner: Arc<dyn ShardStreamOpener>,
        shard_ids: Vec<String>,
    ) -> (Arc<Self>, Arc<Vec<Arc<SharedShardCounters>>>) {
        let counters: Arc<Vec<Arc<SharedShardCounters>>> = Arc::new(
            shard_ids
                .into_iter()
                .map(|id| SharedShardCounters::new(id, 0))
                .collect(),
        );
        let opener = Arc::new(Self {
            inner,
            counters: Arc::clone(&counters),
        });
        (opener, counters)
    }
}

impl ShardStreamOpener for ProfiledShardOpener {
    fn shard_count(&self) -> usize {
        self.inner.shard_count()
    }

    fn open_shard_stream(
        &self,
        shard_index: usize,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
    ) -> Result<Option<Box<dyn RemoteResultStream>>, Error> {
        let t0 = Instant::now();
        let res = self
            .inner
            .open_shard_stream(shard_index, current_db, sql, settings);
        let open_ns = elapsed_ns(t0);
        if let Some(counter) = self.counters.get(shard_index) {
            counter.add_open_ns(open_ns);
            return res.map(|opt| {
                opt.map(|stream| {
                    Box::new(MeasuredRemoteStream::new(stream, Arc::clone(counter)))
                        as Box<dyn RemoteResultStream>
                })
            });
        }
        res
    }

    fn on_node_error(&self) -> OnNodeError {
        self.inner.on_node_error()
    }

    fn warn(&self, message: &str) {
        self.inner.warn(message);
    }
}

/** Convert nanoseconds to milliseconds as `f64`. */
#[inline]
pub(crate) fn ns_to_ms(ns: u64) -> f64 {
    ns as f64 / 1_000_000.0
}

/** Saturating elapsed nanoseconds since `started`. */
#[inline]
pub(crate) fn elapsed_ns(started: Instant) -> u64 {
    started.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64
}

/** Human-readable binary byte size matching `coordinator-exec`'s profile formatter. */
pub(crate) fn format_bytes(bytes: u64) -> String {
    const KIB: f64 = 1024.0;
    const MIB: f64 = 1024.0 * 1024.0;
    const GIB: f64 = 1024.0 * 1024.0 * 1024.0;
    if bytes < 1024 {
        format!("{bytes} B")
    } else if (bytes as f64) < MIB {
        format!("{:.1} KiB", bytes as f64 / KIB)
    } else if (bytes as f64) < GIB {
        format!("{:.1} MiB", bytes as f64 / MIB)
    } else {
        format!("{:.2} GiB", bytes as f64 / GIB)
    }
}

/** Escape `s` as a quoted JSON string literal into `out`. */
pub(crate) fn json_escape_into(out: &mut String, s: &str) {
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

#[cfg(test)]
mod tests {
    use super::*;

    fn shard(id: &str, wall_ms: f64, rows: u64, wire_bytes: u64) -> ShardStageMetrics {
        ShardStageMetrics {
            shard_id: id.to_owned(),
            wall_ms,
            rows,
            wire_bytes,
        }
    }

    #[test]
    fn skew_summary_flags_skew_only_when_thresholds_met() {
        // Balanced shards -> no warning
        let balanced = StageSkewSummary::compute(&[
            shard("s1", 10.0, 100, 0),
            shard("s2", 12.0, 100, 1024),
            shard("s3", 14.0, 100, 1024),
        ]);
        assert_eq!(balanced.shards, 3);
        assert_eq!(balanced.min_ms, 10.0);
        assert_eq!(balanced.median_ms, 12.0);
        assert_eq!(balanced.max_ms, 14.0);
        assert!(!balanced.skew_warning);

        // Ratio > 2x but max_ms < 5.0 ms -> no noisy warning on tiny queries
        let tiny = StageSkewSummary::compute(&[shard("s1", 0.5, 10, 0), shard("s2", 4.5, 10, 512)]);
        assert!(!tiny.skew_warning);

        // Single shard -> never skewed
        let single = StageSkewSummary::compute(&[shard("s1", 50.0, 100, 0)]);
        assert!(!single.skew_warning);

        // Real skew: 3 shards, median 4.0 ms, max 25.0 ms (> 2 * 4.0 && >= 5.0)
        let skewed = StageSkewSummary::compute(&[
            shard("s1", 3.0, 100, 0),
            shard("s2", 4.0, 100, 1024),
            shard("s3", 25.0, 10_000, 65536),
        ]);
        assert!(skewed.skew_warning);
        assert_eq!(skewed.median_ms, 4.0);
        assert_eq!(skewed.max_ms, 25.0);
    }

    #[test]
    fn tree_text_and_json_formats_render_expected_fields() {
        let stage0 = DistributedStageProfile::new(
            0,
            0,
            "AllShards",
            "HashPartition",
            "Aggregate(Partial) -> SortingKeyScan(orders)",
            25.1,
            10_200,
            66_560,
            vec![
                shard("node-1", 3.0, 100, 0),
                shard("node-2", 4.0, 100, 1024),
                shard("node-3", 25.0, 10_000, 65_536),
            ],
        );
        let stage1 = DistributedStageProfile::new(
            1,
            1,
            "AllShards",
            "Gather",
            "Aggregate(Final) -> ExchangeScan(inbox #0)",
            2.5,
            50,
            2048,
            vec![
                shard("node-1", 2.0, 20, 0),
                shard("node-2", 2.1, 15, 1024),
                shard("node-3", 2.4, 15, 1024),
            ],
        );
        let profile = DistributedAnalyzeProfile {
            execution_mode: "distributed_dag",
            planning_ms: 0.45,
            execution_ms: 28.0,
            output_rows: 50,
            output_columns: vec!["region".to_owned(), "cnt".to_owned()],
            plan_fingerprint: Some(0x0123_4567_89ab_cdef),
            stages: vec![stage0, stage1],
            search_metrics: None,
        };

        let tree = profile.format_tree();
        assert!(tree.contains("Distributed Execution (distributed_dag)"));
        assert!(tree.contains("├─ Stage #0 [wave 0, AllShards -> HashPartition]"));
        assert!(tree.contains("└─ Stage #1 [wave 1, AllShards -> Gather]"));
        assert!(tree.contains("[SKEW WARNING]"));

        let text = profile.format_text();
        assert!(!text.contains('├'));
        assert!(!text.contains('└'));
        assert!(!text.contains('│'));
        assert!(text.contains("Stage #0 [wave 0, AllShards -> HashPartition]"));
        assert!(text.contains("[SKEW WARNING]"));

        let json_qr = profile.into_query_result(Some(ExplainFormat::Json));
        assert_eq!(json_qr.columns, vec!["explain"]);
        assert_eq!(json_qr.rows.len(), 1, "JSON format must emit a single row");
        let json = String::from_utf8(json_qr.rows[0][0].as_bytes().unwrap().to_vec()).unwrap();
        assert!(json.contains("\"version\":1"));
        assert!(json.contains("\"mode\":\"distributed\""));
        assert!(json.contains("\"execution_mode\":\"distributed_dag\""));
        assert!(json.contains("\"planning_ms\":0.450"));
        assert!(json.contains("\"execution_ms\":28.000"));
        assert!(json.contains("\"output_rows\":50"));
        assert!(json.contains("\"plan_fingerprint\":\"0123456789abcdef\""));
        assert!(json.contains("\"skew_warning\":true"));
        assert!(json.contains("\"shard_id\":\"node-3\""));
    }
}
