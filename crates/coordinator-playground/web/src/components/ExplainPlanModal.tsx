import {
  useCallback,
  useEffect,
  useMemo,
  useRef,
  useState,
  type KeyboardEvent as ReactKeyboardEvent,
  type MouseEvent as ReactMouseEvent,
} from "react";
import {
  AlertTriangleIcon,
  CheckIcon,
  ChevronRightIcon,
  CloseIcon,
  CopyIcon,
  PlanTreeIcon,
  PlayIcon,
} from "./icons";
import { runExplainQuery } from "../lib/playground-api";
import {
  isDistributedAnalyzePlan,
  isDistributedStaticPlan,
  isLocalAnalyzePlan,
  isStaticExplainPlan,
  type DistributedAnalyzePlan,
  type DistributedAnalyzeStage,
  type DistributedStaticPlan,
  type DistributedStaticStage,
  type ExplainPlanPayload,
  type ExplainScanIo,
  type LocalAnalyzeNode,
  type LocalAnalyzePlan,
  type StaticExplainNode,
  type StaticExplainPlan,
} from "../types/explain";
import styles from "./ExplainPlanModal.module.css";

interface ExplainPlanModalProps {
  open: boolean;
  initialQuery: string;
  database: string | null;
  onClose: () => void;
}

type ViewTab = "visual" | "json";
type HeatLevel = "low" | "medium" | "high" | "none";

const SAMPLE_QUERIES: ReadonlyArray<{ label: string; sql: string }> = [
  {
    label: "Numbers aggregation",
    sql: "SELECT number % 5 AS bucket, count() AS rows, sum(number) AS total FROM numbers(100000) GROUP BY bucket ORDER BY bucket",
  },
  {
    label: "System functions top-25",
    sql: "SELECT function_name, summary FROM system.sql_functions ORDER BY function_name LIMIT 25",
  },
];

const NUMBER_FORMAT = new Intl.NumberFormat("en-US");

/** Format an integer count with thousands separators. */
function formatInt(value: number): string {
  return NUMBER_FORMAT.format(Math.round(value));
}

/** Format a millisecond duration cleanly across sub-ms, ms, and second ranges. */
function formatMs(ms: number): string {
  if (!Number.isFinite(ms)) return "0 ms";
  if (ms >= 1000) return `${(ms / 1000).toFixed(2)} s`;
  if (ms >= 100) return `${ms.toFixed(1)} ms`;
  if (ms >= 10) return `${ms.toFixed(2)} ms`;
  return `${ms.toFixed(3)} ms`;
}

/** Format a byte count into human-readable binary units. */
function formatBytes(bytes: number): string {
  if (!Number.isFinite(bytes) || bytes <= 0) return "0 B";
  const units = ["B", "KiB", "MiB", "GiB", "TiB"];
  let value = bytes;
  let idx = 0;
  while (value >= 1024 && idx < units.length - 1) {
    value /= 1024;
    idx++;
  }
  return idx === 0 ? `${Math.round(value)} B` : `${value.toFixed(value >= 100 ? 0 : 1)} ${units[idx]}`;
}

/** Classify self-time share into green (<20%), amber (20-50%), or red (>=50%). */
function heatLevel(selfPct: number): HeatLevel {
  if (!Number.isFinite(selfPct) || selfPct < 0) return "none";
  if (selfPct >= 50) return "high";
  if (selfPct >= 20) return "medium";
  return "low";
}

/** Determine whether actual vs. estimated cardinality is off by at least 10x. */
function estimateMismatchInfo(
  actual: number,
  estimated: number | null,
  serverFlag: boolean,
): { mismatch: boolean; label: string } {
  if (estimated === null) return { mismatch: false, label: "" };
  if (estimated === 0) {
    const mismatch = serverFlag || actual >= 100;
    return { mismatch, label: mismatch ? "est 0" : "" };
  }
  if (actual === 0) {
    const mismatch = serverFlag || estimated >= 100;
    return { mismatch, label: mismatch ? "0 actual" : "" };
  }
  const ratio = actual >= estimated ? actual / estimated : estimated / actual;
  const mismatch = serverFlag || ratio >= 10;
  if (!mismatch) return { mismatch: false, label: "" };
  const dir = actual > estimated ? "over" : "under";
  const rounded = ratio >= 100 ? `${Math.round(ratio)}x` : `${ratio.toFixed(1)}x`;
  return { mismatch: true, label: `${rounded} ${dir}` };
}

/** Extract table and engine/scan tags from operator metadata for clean header badges. */
function extractOperatorBadges(
  operator: string,
  detail: string,
  io: ExplainScanIo | null,
): { table: string | null; tags: string[]; remainingDetail: string } {
  const tags: string[] = [];
  let table: string | null = null;
  let remainingDetail = detail.trim();

  if (operator === "SortingKeyScan" || operator === "SeqScan" || operator === "SystemTableScan") {
    const parts = remainingDetail.split(",").map((s) => s.trim()).filter(Boolean);
    if (parts.length > 0) {
      table = parts[0];
      if (parts.length > 1) {
        for (const segment of parts.slice(1)) {
          for (const tag of segment.split("+").map((s) => s.trim()).filter(Boolean)) {
            tags.push(tag);
          }
        }
      }
      remainingDetail = "";
    }
  } else if (operator === "Parallel") {
    const parallelMatch = /^([A-Za-z0-9_]+)\s*\((.+)\)$/.exec(remainingDetail);
    if (parallelMatch) {
      tags.push(parallelMatch[1]);
      const innerParts = parallelMatch[2].split(",").map((s) => s.trim()).filter(Boolean);
      if (innerParts.length > 0 && /Scan$/i.test(parallelMatch[1])) {
        table = innerParts[0];
        if (innerParts.length > 1) {
          for (const tag of innerParts.slice(1).join("+").split("+").map((s) => s.trim()).filter(Boolean)) {
            tags.push(tag);
          }
        }
        remainingDetail = "";
      }
    }
  } else if (operator.endsWith("Join") && remainingDetail) {
    tags.push(remainingDetail);
    remainingDetail = "";
  }

  if (io?.search_strategy) {
    tags.push(`search:${io.search_strategy}`);
  }

  return { table, tags, remainingDetail };
}

/** Count all descendants of a local or static operator node. */
function countDescendants(node: { children: ReadonlyArray<{ children: ReadonlyArray<unknown> }> }): number {
  let count = 0;
  const stack = [...node.children];
  while (stack.length > 0) {
    const next = stack.pop()!;
    count++;
    for (const child of next.children) {
      stack.push(child as { children: ReadonlyArray<unknown> });
    }
  }
  return count;
}

/** Collect every collapsible node key in a local analyze tree. */
function collectLocalNodeKeys(root: LocalAnalyzeNode | null): {
  branchKeys: string[];
  detailKeys: string[];
} {
  const branchKeys: string[] = [];
  const detailKeys: string[] = [];
  if (!root) return { branchKeys, detailKeys };
  const walk = (node: LocalAnalyzeNode, path: string) => {
    if (node.children.length > 0) branchKeys.push(path);
    detailKeys.push(path);
    node.children.forEach((child, idx) => walk(child, `${path}.${idx}`));
  };
  walk(root, "0");
  return { branchKeys, detailKeys };
}

/** Collect every collapsible node key in a static tree. */
function collectStaticNodeKeys(roots: StaticExplainNode[]): string[] {
  const keys: string[] = [];
  const walk = (node: StaticExplainNode, path: string) => {
    if (node.children.length > 0) keys.push(path);
    node.children.forEach((child, idx) => walk(child, `${path}.${idx}`));
  };
  roots.forEach((root, idx) => walk(root, `s${idx}`));
  return keys;
}

/** Check whether an IO snapshot has non-zero remote storage activity. */
function hasRemoteIo(io: ExplainScanIo): boolean {
  return (
    io.remote_requests > 0 ||
    io.remote_bytes_read > 0 ||
    io.remote_cache_hits > 0 ||
    io.remote_cache_misses > 0
  );
}

/** Check whether an IO snapshot has vector or BM25 search activity. */
function hasSearchMetrics(io: ExplainScanIo): boolean {
  return (
    io.search_strategy !== null ||
    io.search_candidates > 0 ||
    io.search_rescored > 0 ||
    io.search_after_filter > 0 ||
    io.search_rounds > 0
  );
}

/** Render the IO & pruning breakdown panel for a scan operator. */
function ScanIoDetails({ io }: { io: ExplainScanIo }) {
  const partsPruned =
    io.parts_pruned_partition +
    io.parts_pruned_pk +
    io.parts_pruned_index +
    io.parts_pruned_runtime_filter;
  const partsPrunedPct = io.parts_total > 0 ? Math.min(100, (partsPruned / io.parts_total) * 100) : 0;

  const granulesPruned =
    io.granules_pruned_pk +
    io.granules_pruned_index +
    io.granules_pruned_runtime_filter +
    io.granules_pruned_prewhere;
  const granulesPrunedPct =
    io.granules_total > 0 ? Math.min(100, (granulesPruned / io.granules_total) * 100) : 0;

  const cacheTotal = io.cache_hits + io.cache_misses;
  const cacheHitPct = cacheTotal > 0 ? (io.cache_hits / cacheTotal) * 100 : null;

  const compressionRatio =
    io.bytes_compressed > 0 && io.bytes_uncompressed > 0
      ? io.bytes_uncompressed / io.bytes_compressed
      : null;

  return (
    <div className={styles.detailSection}>
      <div className={styles.detailHeading}>
        I/O &amp; Pruning
        {io.projection_used ? ` · Projection: ${io.projection_used}` : ""}
      </div>
      <div className={styles.ioGrid}>
        {io.parts_total > 0 && (
          <div className={styles.ioBox}>
            <div className={styles.ioBoxHeader}>
              <span>Parts</span>
              <span className={styles.ioBoxMeta}>
                {formatInt(io.parts_read)} / {formatInt(io.parts_total)} read ({partsPrunedPct.toFixed(0)}% pruned)
              </span>
            </div>
            <div className={styles.pruneBar}>
              <div
                className={styles.pruneBarFill}
                style={{ width: `${Math.min(100, (io.parts_read / io.parts_total) * 100)}%` }}
              />
            </div>
            <div className={styles.ioBreakdown}>
              <span>partition: {formatInt(io.parts_pruned_partition)}</span>
              <span>pk: {formatInt(io.parts_pruned_pk)}</span>
              <span>index: {formatInt(io.parts_pruned_index)}</span>
              <span>rf: {formatInt(io.parts_pruned_runtime_filter)}</span>
            </div>
          </div>
        )}

        {io.granules_total > 0 && (
          <div className={styles.ioBox}>
            <div className={styles.ioBoxHeader}>
              <span>Granules</span>
              <span className={styles.ioBoxMeta}>
                {formatInt(io.granules_read)} / {formatInt(io.granules_total)} read ({granulesPrunedPct.toFixed(0)}% pruned)
              </span>
            </div>
            <div className={styles.pruneBar}>
              <div
                className={styles.pruneBarFill}
                style={{ width: `${Math.min(100, (io.granules_read / io.granules_total) * 100)}%` }}
              />
            </div>
            <div className={styles.ioBreakdown}>
              <span>pk: {formatInt(io.granules_pruned_pk)}</span>
              <span>index: {formatInt(io.granules_pruned_index)}</span>
              <span>prewhere: {formatInt(io.granules_pruned_prewhere)}</span>
              <span>rf: {formatInt(io.granules_pruned_runtime_filter)}</span>
            </div>
          </div>
        )}

        {(io.bytes_compressed > 0 || io.bytes_uncompressed > 0 || io.rows_scanned > 0) && (
          <div className={styles.ioBox}>
            <div className={styles.ioBoxHeader}>
              <span>Volume &amp; Rows</span>
              {compressionRatio !== null && (
                <span className={styles.ioBoxMeta}>{compressionRatio.toFixed(2)}x ratio</span>
              )}
            </div>
            <div className={styles.ioBreakdown}>
              <span>
                bytes: {formatBytes(io.bytes_compressed)} &rarr; {formatBytes(io.bytes_uncompressed)}
              </span>
              {io.rows_scanned > 0 && <span>scanned: {formatInt(io.rows_scanned)}</span>}
              {io.rows_after_prewhere > 0 && (
                <span>after prewhere: {formatInt(io.rows_after_prewhere)}</span>
              )}
              {io.rows_pruned_runtime_filter > 0 && (
                <span>rf pruned: {formatInt(io.rows_pruned_runtime_filter)}</span>
              )}
            </div>
          </div>
        )}

        {cacheTotal > 0 && (
          <div className={styles.ioBox}>
            <div className={styles.ioBoxHeader}>
              <span>Block Cache</span>
              <span className={styles.ioBoxMeta}>
                {cacheHitPct !== null ? `${cacheHitPct.toFixed(1)}% hit` : "—"}
              </span>
            </div>
            <div className={styles.pruneBar}>
              <div
                className={`${styles.pruneBarFill} ${styles.pruneBarGood}`}
                style={{ width: `${cacheHitPct ?? 0}%` }}
              />
            </div>
            <div className={styles.ioBreakdown}>
              <span>hits: {formatInt(io.cache_hits)}</span>
              <span>misses: {formatInt(io.cache_misses)}</span>
            </div>
          </div>
        )}

        {hasRemoteIo(io) && (
          <div className={styles.ioBox}>
            <div className={styles.ioBoxHeader}>
              <span>Remote Storage (S3/R2)</span>
              <span className={styles.ioBoxMeta}>
                {io.remote_cache_hit_pct !== null
                  ? `${io.remote_cache_hit_pct.toFixed(1)}% cache hit`
                  : `${formatInt(io.remote_requests)} reqs`}
              </span>
            </div>
            {io.remote_cache_hit_pct !== null && (
              <div className={styles.pruneBar}>
                <div
                  className={`${styles.pruneBarFill} ${styles.pruneBarGood}`}
                  style={{ width: `${Math.min(100, io.remote_cache_hit_pct)}%` }}
                />
              </div>
            )}
            <div className={styles.ioBreakdown}>
              <span>reqs: {formatInt(io.remote_requests)}</span>
              <span>read: {formatBytes(io.remote_bytes_read)}</span>
              <span>hits: {formatInt(io.remote_cache_hits)}</span>
              <span>misses: {formatInt(io.remote_cache_misses)}</span>
            </div>
          </div>
        )}

        {hasSearchMetrics(io) && (
          <div className={styles.ioBox}>
            <div className={styles.ioBoxHeader}>
              <span>Vector / BM25 Search</span>
              {io.search_strategy && (
                <span className={styles.ioBoxMeta}>{io.search_strategy}</span>
              )}
            </div>
            <div className={styles.ioBreakdown}>
              <span>candidates: {formatInt(io.search_candidates)}</span>
              <span>rescored: {formatInt(io.search_rescored)}</span>
              <span>after filter: {formatInt(io.search_after_filter)}</span>
              <span>rounds: {formatInt(io.search_rounds)}</span>
            </div>
          </div>
        )}
      </div>
    </div>
  );
}

interface LocalNodeTreeProps {
  node: LocalAnalyzeNode;
  path: string;
  collapsedBranches: ReadonlySet<string>;
  expandedDetails: ReadonlySet<string>;
  onToggleBranch: (path: string) => void;
  onToggleDetails: (path: string) => void;
}

/** Recursive interactive operator card for single-node `EXPLAIN ANALYZE`. */
function LocalNodeTree({
  node,
  path,
  collapsedBranches,
  expandedDetails,
  onToggleBranch,
  onToggleDetails,
}: LocalNodeTreeProps) {
  const hasChildren = node.children.length > 0;
  const branchCollapsed = collapsedBranches.has(path);
  const detailsOpen = expandedDetails.has(path);
  const heat = heatLevel(node.self_pct);
  const { table, tags, remainingDetail } = extractOperatorBadges(node.operator, node.detail, node.io);
  const mismatch = estimateMismatchInfo(node.actual_rows, node.estimated_rows, node.misestimate);
  const spillTone = node.spill_bytes >= 64 * 1024 * 1024 || node.spill_runs >= 4
    ? "red"
    : node.spill_bytes > 0
      ? "amber"
      : undefined;
  const showParallel = node.worker_count > 1 || (node.worker_count > 0 && node.cpu_ms > 0);
  const hiddenCount = branchCollapsed ? countDescendants(node) : 0;

  return (
    <div className={styles.treeBranch}>
      <div className={styles.nodeCard} data-heat={heat}>
        <div className={styles.nodeHeader}>
          <div className={styles.nodeIdentity}>
            {hasChildren ? (
              <button
                type="button"
                className={styles.nodeToggle}
                data-expanded={!branchCollapsed}
                aria-label={branchCollapsed ? `Expand ${node.operator} children` : `Collapse ${node.operator} children`}
                onClick={() => onToggleBranch(path)}
              >
                <ChevronRightIcon />
              </button>
            ) : (
              <span className={styles.nodeLeafSpacer} aria-hidden="true" />
            )}

            <span className={styles.operatorName}>{node.operator}</span>

            {node.fast_path && (
              <span className={`${styles.badge} ${styles.badgeFastPath}`}>[fast-path]</span>
            )}

            {table && (
              <span className={`${styles.badge} ${styles.badgeTable}`}>{table}</span>
            )}

            {node.io?.projection_used && (
              <span className={`${styles.badge} ${styles.badgeProjection}`}>
                proj:{node.io.projection_used}
              </span>
            )}

            {tags.map((tag) => (
              <span key={tag} className={`${styles.badge} ${styles.badgeTag}`}>
                {tag}
              </span>
            ))}

            {branchCollapsed && hiddenCount > 0 && (
              <button
                type="button"
                className={`${styles.badge} ${styles.badgeCollapsedCount}`}
                onClick={() => onToggleBranch(path)}
              >
                +{hiddenCount} {hiddenCount === 1 ? "node" : "nodes"}
              </button>
            )}
          </div>

          <div className={styles.timingCluster}>
            <div className={styles.timingNumbers}>
              <span className={styles.selfMs}>{formatMs(node.self_ms)}</span>
              <span className={styles.totalMs}>/ {formatMs(node.total_ms)}</span>
            </div>
            <div
              className={styles.heatWrap}
              title={`Self time: ${node.self_pct.toFixed(1)}% of total execution (${formatMs(node.self_ms)} self, ${formatMs(node.total_ms)} total)`}
            >
              <div className={styles.heatTrack}>
                <div
                  className={styles.heatFill}
                  data-heat={heat}
                  style={{ width: `${Math.min(100, Math.max(0, node.self_pct))}%` }}
                />
              </div>
              <span className={styles.heatPct} data-heat={heat}>
                {node.self_pct.toFixed(1)}%
              </span>
            </div>
          </div>
        </div>

        <div className={styles.nodeMetrics}>
          <span className={styles.metricItem}>
            rows: <span className={styles.metricStrong}>{formatInt(node.actual_rows)}</span>
            {node.estimated_rows !== null && (
              <span>(est {formatInt(node.estimated_rows)})</span>
            )}
            {mismatch.mismatch && (
              <span
                className={styles.misestimateBadge}
                title={`Cardinality estimate mismatch: actual ${formatInt(node.actual_rows)} vs estimated ${formatInt(node.estimated_rows ?? 0)} (${mismatch.label})`}
              >
                ! {mismatch.label}
              </span>
            )}
          </span>

          {node.peak_memory_bytes > 0 && (
            <span className={styles.metricItem}>
              mem: <span className={styles.metricStrong}>{formatBytes(node.peak_memory_bytes)}</span>
            </span>
          )}

          {node.spill_bytes > 0 && (
            <span className={styles.metricItem}>
              spill:{" "}
              <span className={styles.spillInline} data-tone={spillTone}>
                {formatBytes(node.spill_bytes)}
                {node.spill_runs > 0 ? ` (${formatInt(node.spill_runs)} runs)` : ""}
              </span>
            </span>
          )}

          {showParallel && (
            <span className={styles.parallelBadge}>
              Parallel: {node.worker_count} {node.worker_count === 1 ? "worker" : "workers"} (
              {formatMs(node.cpu_ms)} cpu vs {formatMs(node.total_ms)} wall)
            </span>
          )}

          {remainingDetail && !detailsOpen && (
            <span className={styles.detailPreview} title={remainingDetail}>
              {remainingDetail}
            </span>
          )}

          <button
            type="button"
            className={styles.detailToggle}
            data-open={detailsOpen}
            aria-expanded={detailsOpen}
            onClick={() => onToggleDetails(path)}
          >
            <ChevronRightIcon />
            <span>Details</span>
          </button>
        </div>

        {detailsOpen && (
          <div className={styles.detailsDrawer}>
            {node.detail && (
              <div className={styles.detailSection}>
                <div className={styles.detailHeading}>Operator Detail</div>
                <div className={styles.detailCode}>{node.detail}</div>
              </div>
            )}

            <div className={styles.detailSection}>
              <div className={styles.detailHeading}>Execution Metrics</div>
              <div className={styles.kvGrid}>
                <div className={styles.kvCell}>
                  <span className={styles.kvKey}>Self / Total</span>
                  <span className={styles.kvVal}>
                    {formatMs(node.self_ms)} / {formatMs(node.total_ms)}
                  </span>
                </div>
                <div className={styles.kvCell}>
                  <span className={styles.kvKey}>First Block</span>
                  <span className={styles.kvVal}>
                    {node.first_block_ms !== null ? formatMs(node.first_block_ms) : "—"}
                  </span>
                </div>
                <div className={styles.kvCell}>
                  <span className={styles.kvKey}>Blocks / Calls</span>
                  <span className={styles.kvVal}>
                    {formatInt(node.actual_blocks)} / {formatInt(node.calls)}
                  </span>
                </div>
                <div className={styles.kvCell}>
                  <span className={styles.kvKey}>Peak Memory</span>
                  <span className={styles.kvVal}>{formatBytes(node.peak_memory_bytes)}</span>
                </div>
                <div className={styles.kvCell}>
                  <span className={styles.kvKey}>Disk Spill</span>
                  <span className={styles.kvVal}>
                    {formatBytes(node.spill_bytes)}
                    {node.spill_runs > 0 ? ` (${formatInt(node.spill_runs)} runs)` : ""}
                  </span>
                </div>
                {showParallel && (
                  <div className={styles.kvCell}>
                    <span className={styles.kvKey}>Workers / CPU</span>
                    <span className={styles.kvVal}>
                      {node.worker_count} · {formatMs(node.cpu_ms)}
                    </span>
                  </div>
                )}
              </div>
            </div>

            {node.runtime_notes.length > 0 && (
              <div className={styles.detailSection}>
                <div className={styles.detailHeading}>Runtime Notes &amp; Filters</div>
                <div className={styles.notesList}>
                  {node.runtime_notes.map((note, idx) => (
                    <span
                      key={`${note}-${idx}`}
                      className={`${styles.notePill} ${
                        note.includes("RuntimeFilter") ? styles.notePillRf : ""
                      }`}
                    >
                      {note}
                    </span>
                  ))}
                </div>
              </div>
            )}

            {node.io && <ScanIoDetails io={node.io} />}
          </div>
        )}
      </div>

      {hasChildren && !branchCollapsed && (
        <div className={styles.treeChildren}>
          {node.children.map((child, idx) => (
            <div key={`${path}.${idx}-${child.id}`} className={styles.treeChildItem}>
              <LocalNodeTree
                node={child}
                path={`${path}.${idx}`}
                collapsedBranches={collapsedBranches}
                expandedDetails={expandedDetails}
                onToggleBranch={onToggleBranch}
                onToggleDetails={onToggleDetails}
              />
            </div>
          ))}
        </div>
      )}
    </div>
  );
}

interface StaticNodeTreeProps {
  node: StaticExplainNode;
  path: string;
  collapsedBranches: ReadonlySet<string>;
  onToggleBranch: (path: string) => void;
}

/** Recursive operator tree for static `EXPLAIN (FORMAT JSON)` plans. */
function StaticNodeTree({
  node,
  path,
  collapsedBranches,
  onToggleBranch,
}: StaticNodeTreeProps) {
  const hasChildren = node.children.length > 0;
  const branchCollapsed = collapsedBranches.has(path);
  const hiddenCount = branchCollapsed ? countDescendants(node) : 0;

  return (
    <div className={styles.treeBranch}>
      <div className={styles.nodeCard} data-heat="none">
        <div className={styles.nodeHeader}>
          <div className={styles.nodeIdentity}>
            {hasChildren ? (
              <button
                type="button"
                className={styles.nodeToggle}
                data-expanded={!branchCollapsed}
                aria-label={branchCollapsed ? `Expand ${node.operator}` : `Collapse ${node.operator}`}
                onClick={() => onToggleBranch(path)}
              >
                <ChevronRightIcon />
              </button>
            ) : (
              <span className={styles.nodeLeafSpacer} aria-hidden="true" />
            )}
            <span className={styles.operatorName}>{node.operator}</span>
            {node.estimated_rows != null && (
              <span className={`${styles.badge} ${styles.badgeTag}`}>
                est {formatInt(node.estimated_rows)} rows
              </span>
            )}
            {branchCollapsed && hiddenCount > 0 && (
              <button
                type="button"
                className={`${styles.badge} ${styles.badgeCollapsedCount}`}
                onClick={() => onToggleBranch(path)}
              >
                +{hiddenCount} {hiddenCount === 1 ? "node" : "nodes"}
              </button>
            )}
          </div>
        </div>
        {node.detail && (
          <div className={styles.nodeMetrics}>
            <span className={styles.metricStrong}>{node.detail}</span>
          </div>
        )}
      </div>

      {hasChildren && !branchCollapsed && (
        <div className={styles.treeChildren}>
          {node.children.map((child, idx) => (
            <div key={`${path}.${idx}`} className={styles.treeChildItem}>
              <StaticNodeTree
                node={child}
                path={`${path}.${idx}`}
                collapsedBranches={collapsedBranches}
                onToggleBranch={onToggleBranch}
              />
            </div>
          ))}
        </div>
      )}
    </div>
  );
}

/** Group distributed stages by wave number in ascending execution order. */
function groupStagesByWave<T extends { wave: number; stage_id: number }>(
  stages: T[],
): Array<{ wave: number; stages: T[] }> {
  const byWave = new Map<number, T[]>();
  for (const stage of stages) {
    const list = byWave.get(stage.wave);
    if (list) list.push(stage);
    else byWave.set(stage.wave, [stage]);
  }
  return [...byWave.entries()]
    .sort(([a], [b]) => a - b)
    .map(([wave, list]) => ({
      wave,
      stages: [...list].sort((a, b) => a.stage_id - b.stage_id),
    }));
}

interface DistributedAnalyzeViewProps {
  plan: DistributedAnalyzePlan;
  expandedStages: ReadonlySet<number>;
  onToggleStage: (stageId: number) => void;
}

/** Visual wave-by-wave stage explorer for distributed `EXPLAIN ANALYZE`. */
function DistributedAnalyzeView({
  plan,
  expandedStages,
  onToggleStage,
}: DistributedAnalyzeViewProps) {
  const waves = useMemo(() => groupStagesByWave(plan.stages), [plan.stages]);

  return (
    <div className={styles.wavesContainer}>
      {waves.map((group, waveIdx) => (
        <div key={group.wave}>
          <div className={styles.waveGroup}>
            <div className={styles.waveHeader}>
              <span className={styles.waveTitle}>
                Wave {group.wave} · {group.stages.length}{" "}
                {group.stages.length === 1 ? "stage" : "stages"}
              </span>
            </div>

            <div className={styles.waveStagesGrid}>
              {group.stages.map((stage: DistributedAnalyzeStage) => {
                const wallPct =
                  plan.execution_ms > 0
                    ? Math.min(100, (stage.wall_ms / plan.execution_ms) * 100)
                    : 0;
                const heat = heatLevel(wallPct);
                const scaleMax = Math.max(stage.max_ms, 0.001);
                const rawMinPct = Math.min(100, Math.max(0, (stage.min_ms / scaleMax) * 100));
                const rangeWidth = Math.max(4, 100 - rawMinPct);
                const rangeLeft = Math.min(rawMinPct, 100 - rangeWidth);
                const medPct = Math.min(
                  98,
                  Math.max(2, (stage.median_ms / scaleMax) * 100),
                );
                const skewRatio =
                  stage.median_ms > 0 ? stage.max_ms / stage.median_ms : 0;
                const open = expandedStages.has(stage.stage_id);

                return (
                  <div
                    key={stage.stage_id}
                    className={styles.stageCard}
                    data-skew={stage.skew_warning}
                  >
                    <div className={styles.stageHeader}>
                      <div className={styles.stageBadges}>
                        <span className={styles.stageId}>Stage #{stage.stage_id}</span>
                        <span className={`${styles.badge} ${styles.badgeTable}`}>
                          {stage.placement}
                        </span>
                        <span className={`${styles.badge} ${styles.badgeTag}`}>
                          {stage.routing}
                        </span>
                        {stage.skew_warning && (
                          <span
                            className={`${styles.badge} ${styles.badgeWarn}`}
                            title={`Shard timing skew detected (max ${formatMs(stage.max_ms)} vs median ${formatMs(stage.median_ms)})`}
                          >
                            ! Skew {skewRatio > 0 ? `${skewRatio.toFixed(1)}x` : ""}
                          </span>
                        )}
                      </div>
                      <span className={styles.heatPct} data-heat={heat}>
                        {formatMs(stage.wall_ms)}
                      </span>
                    </div>

                    {stage.description && (
                      <div className={styles.stageDesc}>{stage.description}</div>
                    )}

                    <div className={styles.stageStats}>
                      <span>
                        rows: <strong className={styles.metricStrong}>{formatInt(stage.rows)}</strong>
                      </span>
                      <span>
                        exchange:{" "}
                        <strong className={styles.metricStrong}>
                          {formatBytes(stage.exchange_bytes)}
                        </strong>
                      </span>
                      <span>
                        shards: <strong className={styles.metricStrong}>{stage.shards}</strong>
                      </span>
                    </div>

                    <div className={styles.skewBarWrap}>
                      <div className={styles.skewLabels}>
                        <span>min {formatMs(stage.min_ms)}</span>
                        <span>med {formatMs(stage.median_ms)}</span>
                        <span>max {formatMs(stage.max_ms)}</span>
                      </div>
                      <div className={styles.skewTrack}>
                        <div
                          className={styles.skewRange}
                          data-skew={stage.skew_warning}
                          style={{
                            left: `${rangeLeft}%`,
                            width: `${rangeWidth}%`,
                          }}
                        />
                        <div
                          className={styles.skewMedianDot}
                          style={{ left: `${medPct}%` }}
                          title={`Median shard wall time: ${formatMs(stage.median_ms)}`}
                        />
                      </div>
                    </div>

                    {stage.shard_metrics.length > 0 && (
                      <>
                        <div>
                          <button
                            type="button"
                            className={styles.detailToggle}
                            data-open={open}
                            aria-expanded={open}
                            onClick={() => onToggleStage(stage.stage_id)}
                          >
                            <ChevronRightIcon />
                            <span>
                              Shard breakdown ({stage.shard_metrics.length})
                            </span>
                          </button>
                        </div>

                        {open && (
                          <table className={styles.shardTable}>
                            <thead>
                              <tr>
                                <th>Shard</th>
                                <th>Wall</th>
                                <th>Rows</th>
                                <th>Wire</th>
                              </tr>
                            </thead>
                            <tbody>
                              {stage.shard_metrics.map((shard) => {
                                const straggler =
                                  stage.skew_warning &&
                                  stage.median_ms > 0 &&
                                  shard.wall_ms > 2 * stage.median_ms;
                                return (
                                  <tr key={shard.shard_id}>
                                    <td>{shard.shard_id}</td>
                                    <td className={straggler ? styles.shardStraggler : undefined}>
                                      {formatMs(shard.wall_ms)}
                                    </td>
                                    <td>{formatInt(shard.rows)}</td>
                                    <td>{formatBytes(shard.wire_bytes)}</td>
                                  </tr>
                                );
                              })}
                            </tbody>
                          </table>
                        )}
                      </>
                    )}
                  </div>
                );
              })}
            </div>
          </div>

          {waveIdx < waves.length - 1 && (
            <div className={styles.waveArrow} aria-hidden="true">
              &darr;
            </div>
          )}
        </div>
      ))}
    </div>
  );
}

interface DistributedStaticViewProps {
  plan: DistributedStaticPlan;
  collapsedBranches: ReadonlySet<string>;
  onToggleBranch: (path: string) => void;
}

/** Visual wave-by-wave explorer for static distributed `EXPLAIN (FORMAT JSON)` plans. */
function DistributedStaticView({
  plan,
  collapsedBranches,
  onToggleBranch,
}: DistributedStaticViewProps) {
  const waves = useMemo(() => groupStagesByWave(plan.stages), [plan.stages]);

  return (
    <div className={styles.wavesContainer}>
      {waves.map((group, waveIdx) => (
        <div key={group.wave}>
          <div className={styles.waveGroup}>
            <div className={styles.waveHeader}>
              <span className={styles.waveTitle}>
                Wave {group.wave} · {group.stages.length}{" "}
                {group.stages.length === 1 ? "stage" : "stages"}
              </span>
            </div>

            <div className={styles.waveStagesGrid}>
              {group.stages.map((stage: DistributedStaticStage) => (
                <div key={stage.stage_id} className={styles.stageCard}>
                  <div className={styles.stageHeader}>
                    <div className={styles.stageBadges}>
                      <span className={styles.stageId}>
                        Stage #{stage.stage_id}
                        {stage.stage_id === plan.root_stage ? " (root)" : ""}
                      </span>
                      <span className={`${styles.badge} ${styles.badgeTable}`}>
                        {stage.placement}
                      </span>
                      <span className={`${styles.badge} ${styles.badgeTag}`}>
                        {stage.routing}
                      </span>
                    </div>
                  </div>
                  {stage.description && (
                    <div className={styles.stageDesc}>{stage.description}</div>
                  )}
                  {stage.inputs.length > 0 && (
                    <div className={styles.notesList}>
                      {stage.inputs.map((inp) => (
                        <span key={inp.input_idx} className={styles.notePill}>
                          in #{inp.input_idx} &larr; Stage #{inp.upstream_stage} ({inp.upstream_placement})
                        </span>
                      ))}
                    </div>
                  )}
                  <StaticNodeTree
                    node={stage.plan}
                    path={`stage-${stage.stage_id}`}
                    collapsedBranches={collapsedBranches}
                    onToggleBranch={onToggleBranch}
                  />
                </div>
              ))}
            </div>
          </div>

          {waveIdx < waves.length - 1 && (
            <div className={styles.waveArrow} aria-hidden="true">
              &darr;
            </div>
          )}
        </div>
      ))}
    </div>
  );
}

/** Human-readable label for a distributed execution mode identifier. */
function formatExecutionMode(mode: string): string {
  switch (mode) {
    case "distributed_level1":
      return "Level-1 Pushdown";
    case "distributed_dag":
      return "Distributed DAG";
    case "distributed_coordinator":
      return "Coordinator Fallback";
    default:
      return mode;
  }
}

/** Render the summary KPI strip appropriate to the active explain payload. */
function PlanKpiBar({ payload }: { payload: ExplainPlanPayload }) {
  if (isLocalAnalyzePlan(payload)) {
    const spillTone =
      payload.spill_bytes >= 64 * 1024 * 1024 || payload.spill_runs >= 4
        ? "red"
        : payload.spill_bytes > 0
          ? "amber"
          : undefined;
    const outputRows = payload.plan ? payload.plan.actual_rows : 0;
    const remote = payload.remote_io;

    return (
      <div className={styles.kpiBar}>
        <div className={styles.kpiCard}>
          <span className={styles.kpiLabel}>Planning</span>
          <span className={styles.kpiValue}>{formatMs(payload.planning_ms)}</span>
        </div>
        <div className={styles.kpiCard}>
          <span className={styles.kpiLabel}>Execution</span>
          <span className={styles.kpiValue}>{formatMs(payload.execution_ms)}</span>
        </div>
        <div className={styles.kpiCard}>
          <span className={styles.kpiLabel}>Peak RAM</span>
          <span className={styles.kpiValue}>{formatBytes(payload.peak_memory_bytes)}</span>
        </div>
        <div className={styles.kpiCard} data-tone={spillTone}>
          <span className={styles.kpiLabel}>Disk Spill</span>
          <span className={styles.kpiValue}>{formatBytes(payload.spill_bytes)}</span>
          {payload.spill_runs > 0 && (
            <span className={styles.kpiSub}>
              {formatInt(payload.spill_runs)} {payload.spill_runs === 1 ? "run" : "runs"}
            </span>
          )}
        </div>
        <div className={styles.kpiCard}>
          <span className={styles.kpiLabel}>Output Rows</span>
          <span className={styles.kpiValue}>{formatInt(outputRows)}</span>
        </div>
        {remote && (
          <div className={styles.kpiCard} data-tone="blue">
            <span className={styles.kpiLabel}>Remote I/O</span>
            <span className={styles.kpiValue}>
              {formatInt(remote.requests)} reqs · {formatBytes(remote.bytes_read)}
            </span>
            {remote.cache_hit_pct !== null && (
              <span className={styles.kpiSub}>{remote.cache_hit_pct.toFixed(1)}% cache hit</span>
            )}
          </div>
        )}
      </div>
    );
  }

  if (isDistributedAnalyzePlan(payload)) {
    const skewCount = payload.stages.filter((s) => s.skew_warning).length;
    return (
      <div className={styles.kpiBar}>
        <div className={styles.kpiCard} data-tone="blue">
          <span className={styles.kpiLabel}>Strategy</span>
          <span className={styles.kpiValue}>{formatExecutionMode(payload.execution_mode)}</span>
          {payload.plan_fingerprint && (
            <span className={styles.kpiSub}>fp: {payload.plan_fingerprint}</span>
          )}
        </div>
        <div className={styles.kpiCard}>
          <span className={styles.kpiLabel}>Planning</span>
          <span className={styles.kpiValue}>{formatMs(payload.planning_ms)}</span>
        </div>
        <div className={styles.kpiCard}>
          <span className={styles.kpiLabel}>Execution</span>
          <span className={styles.kpiValue}>{formatMs(payload.execution_ms)}</span>
        </div>
        <div className={styles.kpiCard}>
          <span className={styles.kpiLabel}>Output Rows</span>
          <span className={styles.kpiValue}>{formatInt(payload.output_rows)}</span>
        </div>
        <div className={styles.kpiCard}>
          <span className={styles.kpiLabel}>Exchange</span>
          <span className={styles.kpiValue}>{formatBytes(payload.exchange_bytes)}</span>
        </div>
        <div className={styles.kpiCard} data-tone={skewCount > 0 ? "amber" : undefined}>
          <span className={styles.kpiLabel}>Stages</span>
          <span className={styles.kpiValue}>{payload.stages.length}</span>
          {skewCount > 0 && (
            <span className={styles.kpiSub}>
              {skewCount} skew {skewCount === 1 ? "warning" : "warnings"}
            </span>
          )}
        </div>
      </div>
    );
  }

  if (isDistributedStaticPlan(payload)) {
    return (
      <div className={styles.kpiBar}>
        <div className={styles.kpiCard} data-tone="blue">
          <span className={styles.kpiLabel}>Strategy</span>
          <span className={styles.kpiValue}>{formatExecutionMode(payload.execution_mode)}</span>
          {payload.plan_fingerprint && (
            <span className={styles.kpiSub}>fp: {payload.plan_fingerprint}</span>
          )}
        </div>
        <div className={styles.kpiCard}>
          <span className={styles.kpiLabel}>Waves</span>
          <span className={styles.kpiValue}>{payload.total_waves}</span>
        </div>
        <div className={styles.kpiCard}>
          <span className={styles.kpiLabel}>Stages</span>
          <span className={styles.kpiValue}>{payload.stages.length}</span>
        </div>
        <div className={styles.kpiCard}>
          <span className={styles.kpiLabel}>Root Stage</span>
          <span className={styles.kpiValue}>#{payload.root_stage}</span>
        </div>
      </div>
    );
  }

  return (
    <div className={styles.kpiBar}>
      <div className={styles.kpiCard}>
        <span className={styles.kpiLabel}>Mode</span>
        <span className={styles.kpiValue}>Static Plan</span>
      </div>
      <div className={styles.kpiCard}>
        <span className={styles.kpiLabel}>Output Columns</span>
        <span className={styles.kpiValue}>{payload.output_columns.length}</span>
      </div>
      {payload.subqueries && payload.subqueries.length > 0 && (
        <div className={styles.kpiCard}>
          <span className={styles.kpiLabel}>Subqueries</span>
          <span className={styles.kpiValue}>{payload.subqueries.length}</span>
        </div>
      )}
    </div>
  );
}

/** Header mode badge summarizing the loaded plan kind. */
function PlanModeBadge({ payload }: { payload: ExplainPlanPayload }) {
  if (isLocalAnalyzePlan(payload)) {
    return <span className={`${styles.modeBadge} ${styles.modeLocal}`}>Local</span>;
  }
  if (isDistributedAnalyzePlan(payload)) {
    return <span className={`${styles.modeBadge} ${styles.modeDistributed}`}>Distributed</span>;
  }
  if (isDistributedStaticPlan(payload)) {
    return <span className={`${styles.modeBadge} ${styles.modeDistributed}`}>Distributed · Static</span>;
  }
  return <span className={`${styles.modeBadge} ${styles.modeStatic}`}>Static Plan</span>;
}

/**
 * Interactive Visual Plan Explorer modal for `EXPLAIN (ANALYZE, FORMAT JSON)` and
 * static `EXPLAIN (FORMAT JSON)` queries in the CoordinatorDB Browser Playground.
 */
export function ExplainPlanModal({ open, initialQuery, database, onClose }: ExplainPlanModalProps) {
  const [sql, setSql] = useState(initialQuery);
  const [analyze, setAnalyze] = useState(true);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [payload, setPayload] = useState<ExplainPlanPayload | null>(null);
  const [rawJson, setRawJson] = useState<string>("");
  const [viewTab, setViewTab] = useState<ViewTab>("visual");
  const [copied, setCopied] = useState(false);
  const [collapsedBranches, setCollapsedBranches] = useState<Set<string>>(() => new Set());
  const [expandedDetails, setExpandedDetails] = useState<Set<string>>(() => new Set());
  const [expandedStages, setExpandedStages] = useState<Set<number>>(() => new Set());

  const abortRef = useRef<AbortController | null>(null);
  const copyTimerRef = useRef<number>(0);
  const lastInitialRef = useRef<string>("");
  const textareaRef = useRef<HTMLTextAreaElement>(null);

  const execute = useCallback(
    async (queryText: string, runAnalyze: boolean) => {
      abortRef.current?.abort();
      const controller = new AbortController();
      abortRef.current = controller;
      setLoading(true);
      setError(null);
      try {
        const result = await runExplainQuery(queryText, {
          analyze: runAnalyze,
          database,
          signal: controller.signal,
        });
        if (controller.signal.aborted) return;
        setPayload(result.payload);
        setRawJson(result.rawJson);
        setCollapsedBranches(new Set());
        setExpandedDetails(new Set());
        setExpandedStages(new Set());
      } catch (err) {
        if (controller.signal.aborted) return;
        setError(err instanceof Error ? err.message : String(err));
      } finally {
        if (abortRef.current === controller) {
          abortRef.current = null;
          setLoading(false);
        }
      }
    },
    [database],
  );

  // Sync pre-filled SQL when modal opens with a new terminal query, and focus the editor.
  useEffect(() => {
    if (!open) {
      abortRef.current?.abort();
      abortRef.current = null;
      setLoading(false);
      return;
    }
    const trimmed = initialQuery.trim();
    if (trimmed && trimmed !== lastInitialRef.current) {
      lastInitialRef.current = trimmed;
      setSql(trimmed);
    }
    requestAnimationFrame(() => {
      textareaRef.current?.focus();
    });
  }, [open, initialQuery]);

  // Close on Escape while the modal is open.
  useEffect(() => {
    if (!open) return;
    const onKeyDown = (event: KeyboardEvent) => {
      if (event.key === "Escape") {
        event.preventDefault();
        onClose();
      }
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [open, onClose]);

  useEffect(() => {
    return () => {
      abortRef.current?.abort();
      window.clearTimeout(copyTimerRef.current);
    };
  }, []);

  const toggleBranch = useCallback((path: string) => {
    setCollapsedBranches((prev) => {
      const next = new Set(prev);
      if (next.has(path)) next.delete(path);
      else next.add(path);
      return next;
    });
  }, []);

  const toggleDetails = useCallback((path: string) => {
    setExpandedDetails((prev) => {
      const next = new Set(prev);
      if (next.has(path)) next.delete(path);
      else next.add(path);
      return next;
    });
  }, []);

  const toggleStage = useCallback((stageId: number) => {
    setExpandedStages((prev) => {
      const next = new Set(prev);
      if (next.has(stageId)) next.delete(stageId);
      else next.add(stageId);
      return next;
    });
  }, []);

  const expandAll = useCallback(() => {
    if (!payload) return;
    setCollapsedBranches(new Set());
    if (isLocalAnalyzePlan(payload)) {
      const { detailKeys } = collectLocalNodeKeys(payload.plan);
      setExpandedDetails(new Set(detailKeys));
    } else if (isDistributedAnalyzePlan(payload)) {
      setExpandedStages(new Set(payload.stages.map((s) => s.stage_id)));
    }
  }, [payload]);

  const collapseAll = useCallback(() => {
    if (!payload) return;
    setExpandedDetails(new Set());
    setExpandedStages(new Set());
    if (isLocalAnalyzePlan(payload)) {
      const { branchKeys } = collectLocalNodeKeys(payload.plan);
      setCollapsedBranches(new Set(branchKeys));
    } else if (isStaticExplainPlan(payload)) {
      const roots = [payload.plan, ...(payload.subqueries ?? [])];
      setCollapsedBranches(new Set(collectStaticNodeKeys(roots)));
    } else if (isDistributedStaticPlan(payload)) {
      const keys: string[] = [];
      for (const stage of payload.stages) {
        const walk = (node: StaticExplainNode, path: string) => {
          if (node.children.length > 0) keys.push(path);
          node.children.forEach((c, idx) => walk(c, `${path}.${idx}`));
        };
        walk(stage.plan, `stage-${stage.stage_id}`);
      }
      setCollapsedBranches(new Set(keys));
    }
  }, [payload]);

  const copyJson = useCallback(async () => {
    if (!rawJson) return;
    try {
      await navigator.clipboard.writeText(rawJson);
      setCopied(true);
      window.clearTimeout(copyTimerRef.current);
      copyTimerRef.current = window.setTimeout(() => setCopied(false), 1800);
    } catch {
      setError("Clipboard access was denied by the browser.");
    }
  }, [rawJson]);

  function handleTextareaKeyDown(event: ReactKeyboardEvent<HTMLTextAreaElement>) {
    if (event.key === "Enter" && (event.metaKey || event.ctrlKey)) {
      event.preventDefault();
      if (!loading && sql.trim()) {
        void execute(sql, analyze);
      }
    }
  }

  function handleBackdropClick(event: ReactMouseEvent<HTMLDivElement>) {
    if (event.target === event.currentTarget) {
      onClose();
    }
  }

  if (!open) return null;

  const isDistributed =
    payload !== null && (isDistributedAnalyzePlan(payload) || isDistributedStaticPlan(payload));
  const visualLabel = isDistributed ? "Visual Stages" : "Visual Tree";
  const outputColumnsSummary =
    payload && payload.output_columns.length > 0
      ? `Output: ${payload.output_columns.join(", ")}`
      : null;

  return (
    <div className={styles.backdrop} onClick={handleBackdropClick}>
      <section
        className={styles.modal}
        role="dialog"
        aria-modal="true"
        aria-labelledby="explain-plan-title"
      >
        <div className={styles.header}>
          <div className={styles.headerTitle}>
            <PlanTreeIcon className={styles.titleIcon} />
            <h2 id="explain-plan-title">Explain Plan Explorer</h2>
            {database && <span className={styles.dbPill}>{database}</span>}
            {payload && <PlanModeBadge payload={payload} />}
          </div>
          <button
            type="button"
            className={styles.closeButton}
            aria-label="Close Explain Plan Explorer"
            title="Close (Esc)"
            onClick={onClose}
          >
            <CloseIcon />
          </button>
        </div>

        <div className={styles.querySection}>
          <div className={styles.queryInputRow}>
            <textarea
              ref={textareaRef}
              className={styles.queryInput}
              aria-label="SQL query to analyze"
              placeholder="SELECT number % 5 AS bucket, count(), sum(number) FROM numbers(100000) GROUP BY bucket ORDER BY bucket"
              value={sql}
              onChange={(event) => setSql(event.target.value)}
              onKeyDown={handleTextareaKeyDown}
              spellCheck={false}
            />
            <div className={styles.queryActions}>
              <div className={styles.segmented} role="group" aria-label="Explain mode">
                <button
                  type="button"
                  className={styles.segmentButton}
                  data-active={analyze}
                  onClick={() => setAnalyze(true)}
                >
                  Analyze
                </button>
                <button
                  type="button"
                  className={styles.segmentButton}
                  data-active={!analyze}
                  onClick={() => setAnalyze(false)}
                >
                  Plan Only
                </button>
              </div>
              <div className={styles.runRow}>
                <button
                  type="button"
                  className={styles.primaryButton}
                  disabled={loading || !sql.trim()}
                  onClick={() => void execute(sql, analyze)}
                >
                  {loading ? (
                    <>
                      <span className={styles.spinner} aria-hidden="true" />
                      <span>Running…</span>
                    </>
                  ) : (
                    <>
                      <PlayIcon />
                      <span>{analyze ? "Analyze" : "Explain"}</span>
                      <span className={styles.shortcutHint}>⌘↵</span>
                    </>
                  )}
                </button>
                {loading && (
                  <button
                    type="button"
                    className={`${styles.secondaryButton} ${styles.cancelButton}`}
                    onClick={() => {
                      abortRef.current?.abort();
                      setLoading(false);
                    }}
                  >
                    Cancel
                  </button>
                )}
              </div>
            </div>
          </div>

          {!payload && !loading && (
            <div className={styles.samplesRow}>
              <span>Try a sample:</span>
              {SAMPLE_QUERIES.map((sample) => (
                <button
                  key={sample.label}
                  type="button"
                  className={styles.sampleChip}
                  onClick={() => {
                    setSql(sample.sql);
                    void execute(sample.sql, analyze);
                  }}
                >
                  {sample.label}
                </button>
              ))}
            </div>
          )}

          {error && (
            <div className={styles.errorBanner} role="alert">
              <AlertTriangleIcon />
              <span>{error}</span>
            </div>
          )}
        </div>

        {payload && <PlanKpiBar payload={payload} />}

        {payload && (
          <div className={styles.toolbar}>
            <div className={styles.toolbarGroup}>
              <div className={styles.segmented} role="tablist" aria-label="Plan view">
                <button
                  type="button"
                  role="tab"
                  aria-selected={viewTab === "visual"}
                  className={styles.segmentButton}
                  data-active={viewTab === "visual"}
                  onClick={() => setViewTab("visual")}
                >
                  {visualLabel}
                </button>
                <button
                  type="button"
                  role="tab"
                  aria-selected={viewTab === "json"}
                  className={styles.segmentButton}
                  data-active={viewTab === "json"}
                  onClick={() => setViewTab("json")}
                >
                  Raw JSON
                </button>
              </div>
              {outputColumnsSummary && (
                <span className={styles.outputColumnsNote} title={outputColumnsSummary}>
                  {outputColumnsSummary}
                </span>
              )}
            </div>

            <div className={styles.toolbarGroup}>
              {viewTab === "visual" && (
                <>
                  <button type="button" className={styles.secondaryButton} onClick={expandAll}>
                    Expand all
                  </button>
                  <button type="button" className={styles.secondaryButton} onClick={collapseAll}>
                    Collapse all
                  </button>
                </>
              )}
              <button type="button" className={styles.secondaryButton} onClick={() => void copyJson()}>
                {copied ? <CheckIcon /> : <CopyIcon />}
                <span>{copied ? "Copied" : "Copy JSON"}</span>
              </button>
            </div>
          </div>
        )}

        <div className={styles.body}>
          {loading && !payload && (
            <div className={styles.placeholderState}>
              <span className={`${styles.spinner} ${styles.spinnerLarge}`} aria-hidden="true" />
              <h3>Running {analyze ? "EXPLAIN ANALYZE" : "EXPLAIN"}…</h3>
              <p>Collecting physical operator timings, memory usage, and storage I/O metrics.</p>
            </div>
          )}

          {!loading && !payload && (
            <div className={styles.placeholderState}>
              <PlanTreeIcon className={styles.placeholderIcon} />
              <h3>Inspect Query Execution Plans</h3>
              <p>
                Enter any SQL query above and click <strong>Analyze</strong> to run{" "}
                <code>EXPLAIN (ANALYZE, FORMAT JSON)</code> and inspect operator self-time heat
                bars, cardinality estimates, memory &amp; spill, storage pruning, and distributed
                stage skew.
              </p>
            </div>
          )}

          {payload && viewTab === "json" && (
            <pre className={styles.rawJson}>{rawJson}</pre>
          )}

          {payload && viewTab === "visual" && isLocalAnalyzePlan(payload) && (
            payload.plan ? (
              <div className={styles.treeRoot}>
                <LocalNodeTree
                  node={payload.plan}
                  path="0"
                  collapsedBranches={collapsedBranches}
                  expandedDetails={expandedDetails}
                  onToggleBranch={toggleBranch}
                  onToggleDetails={toggleDetails}
                />
              </div>
            ) : (
              <div className={styles.placeholderState}>
                <h3>No operator tree recorded</h3>
                <p>This statement produced a top-level profile summary without child operators.</p>
              </div>
            )
          )}

          {payload && viewTab === "visual" && isStaticExplainPlan(payload) && (
            <div className={styles.treeRoot}>
              <StaticNodeTree
                node={payload.plan}
                path="s0"
                collapsedBranches={collapsedBranches}
                onToggleBranch={toggleBranch}
              />
              {payload.subqueries && payload.subqueries.length > 0 && (
                <div className={styles.subqueriesSection}>
                  <div className={styles.detailHeading}>
                    Subqueries ({payload.subqueries.length})
                  </div>
                  {payload.subqueries.map((sub, idx) => (
                    <StaticNodeTree
                      key={idx}
                      node={sub}
                      path={`s${idx + 1}`}
                      collapsedBranches={collapsedBranches}
                      onToggleBranch={toggleBranch}
                    />
                  ))}
                </div>
              )}
            </div>
          )}

          {payload && viewTab === "visual" && isDistributedAnalyzePlan(payload) && (
            <DistributedAnalyzeView
              plan={payload}
              expandedStages={expandedStages}
              onToggleStage={toggleStage}
            />
          )}

          {payload && viewTab === "visual" && isDistributedStaticPlan(payload) && (
            <DistributedStaticView
              plan={payload}
              collapsedBranches={collapsedBranches}
              onToggleBranch={toggleBranch}
            />
          )}
        </div>
      </section>
    </div>
  );
}
