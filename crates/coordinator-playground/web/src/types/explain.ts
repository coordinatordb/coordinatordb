/**
 * Strict TypeScript types and runtime validation for CoordinatorDB
 * `EXPLAIN (ANALYZE, FORMAT JSON)` and `EXPLAIN (FORMAT JSON)` payloads,
 * covering both single-node and distributed execution plans.
 */

/** Top-level remote storage I/O summary emitted by single-node `EXPLAIN ANALYZE`. */
export interface ExplainRemoteIoSummary {
  requests: number;
  bytes_read: number;
  cache_hits: number;
  cache_misses: number;
  cache_hit_pct: number | null;
}

/** Per-scan storage, pruning, cache, remote I/O, and search metrics snapshot. */
export interface ExplainScanIo {
  parts_total: number;
  parts_read: number;
  parts_pruned_partition: number;
  parts_pruned_pk: number;
  parts_pruned_index: number;
  parts_pruned_runtime_filter: number;
  granules_total: number;
  granules_read: number;
  granules_pruned_pk: number;
  granules_pruned_index: number;
  granules_pruned_runtime_filter: number;
  granules_pruned_prewhere: number;
  rows_scanned: number;
  rows_after_prewhere: number;
  rows_pruned_runtime_filter: number;
  bytes_compressed: number;
  bytes_uncompressed: number;
  cache_hits: number;
  cache_misses: number;
  remote_requests: number;
  remote_bytes_read: number;
  remote_cache_hits: number;
  remote_cache_misses: number;
  remote_cache_hit_pct: number | null;
  search_candidates: number;
  search_rescored: number;
  search_after_filter: number;
  search_rounds: number;
  projection_used: string | null;
  search_strategy: string | null;
}

/** One profiled physical operator node in a single-node `EXPLAIN (ANALYZE, FORMAT JSON)` tree. */
export interface LocalAnalyzeNode {
  id: number;
  operator: string;
  detail: string;
  fast_path: boolean;
  actual_rows: number;
  actual_blocks: number;
  calls: number;
  estimated_rows: number | null;
  misestimate: boolean;
  total_ms: number;
  self_ms: number;
  self_pct: number;
  first_block_ms: number | null;
  cpu_ms: number;
  worker_count: number;
  peak_memory_bytes: number;
  spill_bytes: number;
  spill_runs: number;
  runtime_notes: string[];
  io: ExplainScanIo | null;
  children: LocalAnalyzeNode[];
}

/** Single-node `EXPLAIN (ANALYZE, FORMAT JSON)` payload (`mode: "local"`). */
export interface LocalAnalyzePlan {
  version: 1;
  mode: "local";
  planning_ms: number;
  execution_ms: number;
  peak_memory_bytes: number;
  spill_bytes: number;
  spill_runs: number;
  remote_io?: ExplainRemoteIoSummary | null;
  output_columns: string[];
  plan: LocalAnalyzeNode | null;
}

/** One logical/physical operator node in a static `EXPLAIN (FORMAT JSON)` tree. */
export interface StaticExplainNode {
  operator: string;
  detail: string;
  estimated_rows?: number | null;
  children: StaticExplainNode[];
}

/** Single-node static `EXPLAIN (FORMAT JSON)` payload (`mode: "explain"`). */
export interface StaticExplainPlan {
  version: 1;
  mode: "explain";
  output_columns: string[];
  plan: StaticExplainNode;
  subqueries?: StaticExplainNode[];
}

/** Placement of a distributed execution stage. */
export type DistributedPlacement = "AllShards" | "CoordinatorOnly" | (string & {});

/** Output routing strategy of a distributed execution stage. */
export type DistributedRouting =
  | "Broadcast"
  | "HashPartition"
  | "Broadcast+HashPartition"
  | "Gather"
  | "Distribute"
  | (string & {});

/** Per-shard runtime metrics inside a distributed analyze stage. */
export interface DistributedShardMetric {
  shard_id: string;
  wall_ms: number;
  rows: number;
  wire_bytes: number;
}

/** One executed stage in a distributed `EXPLAIN (ANALYZE, FORMAT JSON)` payload. */
export interface DistributedAnalyzeStage {
  stage_id: number;
  wave: number;
  placement: DistributedPlacement;
  routing: DistributedRouting;
  description: string;
  wall_ms: number;
  rows: number;
  exchange_bytes: number;
  shards: number;
  min_ms: number;
  median_ms: number;
  max_ms: number;
  skew_warning: boolean;
  shard_metrics: DistributedShardMetric[];
}

/** Distributed `EXPLAIN (ANALYZE, FORMAT JSON)` payload (`mode: "distributed"`). */
export interface DistributedAnalyzePlan {
  version: 1;
  mode: "distributed";
  execution_mode:
    | "distributed_level1"
    | "distributed_dag"
    | "distributed_coordinator"
    | (string & {});
  planning_ms: number;
  execution_ms: number;
  output_rows: number;
  exchange_bytes: number;
  plan_fingerprint: string | null;
  output_columns: string[];
  stages: DistributedAnalyzeStage[];
}

/** Upstream stage dependency for a static distributed stage. */
export interface DistributedStageInput {
  input_idx: number;
  upstream_stage: number;
  upstream_placement: DistributedPlacement;
}

/** One stage in a static distributed `EXPLAIN (FORMAT JSON)` payload. */
export interface DistributedStaticStage {
  stage_id: number;
  wave: number;
  placement: DistributedPlacement;
  routing: DistributedRouting;
  description: string;
  inputs: DistributedStageInput[];
  plan: StaticExplainNode;
}

/** Static distributed `EXPLAIN (FORMAT JSON)` payload (`mode: "explain_distributed"`). */
export interface DistributedStaticPlan {
  version: 1;
  mode: "explain_distributed";
  execution_mode: "distributed_dag" | "distributed_coordinator" | (string & {});
  plan_fingerprint: string | null;
  total_waves: number;
  root_stage: number;
  output_columns: string[];
  stages: DistributedStaticStage[];
}

/** Discriminated union of all supported JSON explain payloads. */
export type ExplainPlanPayload =
  | LocalAnalyzePlan
  | StaticExplainPlan
  | DistributedAnalyzePlan
  | DistributedStaticPlan;

/** Type guard for single-node analyze plans. */
export function isLocalAnalyzePlan(plan: ExplainPlanPayload): plan is LocalAnalyzePlan {
  return plan.mode === "local";
}

/** Type guard for single-node static plans. */
export function isStaticExplainPlan(plan: ExplainPlanPayload): plan is StaticExplainPlan {
  return plan.mode === "explain";
}

/** Type guard for distributed analyze plans. */
export function isDistributedAnalyzePlan(plan: ExplainPlanPayload): plan is DistributedAnalyzePlan {
  return plan.mode === "distributed";
}

/** Type guard for distributed static plans. */
export function isDistributedStaticPlan(plan: ExplainPlanPayload): plan is DistributedStaticPlan {
  return plan.mode === "explain_distributed";
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/**
 * Parse and validate a JSON string emitted by `EXPLAIN (FORMAT JSON)` or
 * `EXPLAIN (ANALYZE, FORMAT JSON)`.
 */
export function parseExplainPayload(raw: string): ExplainPlanPayload {
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch (err) {
    throw new Error(
      `Failed to parse explain JSON: ${err instanceof Error ? err.message : String(err)}`,
    );
  }
  if (!isRecord(parsed) || typeof parsed.mode !== "string") {
    throw new Error("Explain response did not contain a valid plan object.");
  }
  switch (parsed.mode) {
    case "local":
      if (typeof parsed.execution_ms !== "number" || !Array.isArray(parsed.output_columns)) {
        throw new Error("Malformed local EXPLAIN ANALYZE payload.");
      }
      return parsed as unknown as LocalAnalyzePlan;
    case "explain":
      if (!isRecord(parsed.plan) || !Array.isArray(parsed.output_columns)) {
        throw new Error("Malformed static EXPLAIN payload.");
      }
      return parsed as unknown as StaticExplainPlan;
    case "distributed":
      if (typeof parsed.execution_ms !== "number" || !Array.isArray(parsed.stages)) {
        throw new Error("Malformed distributed EXPLAIN ANALYZE payload.");
      }
      return parsed as unknown as DistributedAnalyzePlan;
    case "explain_distributed":
      if (!Array.isArray(parsed.stages) || typeof parsed.total_waves !== "number") {
        throw new Error("Malformed static distributed EXPLAIN payload.");
      }
      return parsed as unknown as DistributedStaticPlan;
    default:
      throw new Error(`Unsupported explain plan mode "${parsed.mode}".`);
  }
}
