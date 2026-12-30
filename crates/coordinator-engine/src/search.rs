/*!
 * Distributed search execution hooks on [`SqlEngine`]: lightweight local BM25 corpus statistics
 * collection, consistent multi-branch Phase-1 candidate scatter with optional snapshot pinning
 * and trailing `_row_locator` attachment, and Phase-2 batch payload materialization by
 * [`RowLocator`].
 */

use std::sync::Arc;
use std::time::Duration;

use coordinator_catalog::{Catalog, SkippingIndexKind};
use coordinator_columns::Block;
use coordinator_exec::Reservation;
use coordinator_plan::attach_row_locator_to_search_plan;
use coordinator_sql::{Setting, Statement, parse};
use coordinator_storage::{
    Bm25GlobalStats, Bm25TermStats, MIN_SEARCH_SNAPSHOT_TTL, RowLocator,
    SearchSnapshotLeaseRegistry, StorageSet, clamp_search_snapshot_ttl,
};
use coordinator_types::{DataType, Error, ErrorCode, QueryParams, QueryResult, Result};

use crate::engine::SqlEngine;
use crate::settings::{statement_own_settings, with_settings};

/** Maximum number of row locators accepted in one Phase-2 `fetch_rows_by_locator` call. */
pub const MAX_TWO_PHASE_FETCH_ROWS: usize = 10_000;
/** Maximum number of projected columns accepted in one Phase-2 `fetch_rows_by_locator` call. */
pub const MAX_TWO_PHASE_FETCH_COLUMNS: usize = 4_096;
/** Maximum number of search branches accepted in one Phase-1 `execute_search_scatter` call. */
pub const MAX_SEARCH_SCATTER_BRANCHES: usize = 16;

/**
 * One candidate-search branch executed against a single consistent shard snapshot during
 * Phase 1 of distributed search.
 */
#[derive(Debug, Clone)]
pub struct SearchScatterBranchInput {
    /** Caller-assigned branch identifier preserved in [`SearchScatterBranchOutput::branch_id`]. */
    pub branch_id: u16,
    /** Rewritten single-table `SELECT` SQL for this search branch. */
    pub sql: String,
    /** Whether to append a trailing `_row_locator: UInt128` column for Phase-2 payload fetch. */
    pub include_row_locator: bool,
}

/**
 * Materialized columnar output of one Phase-1 distributed search branch.
 */
#[derive(Debug, Clone)]
pub struct SearchScatterBranchOutput {
    /** Branch identifier matching [`SearchScatterBranchInput::branch_id`]. */
    pub branch_id: u16,
    /** Output column names (ends with `"_row_locator"` when `has_row_locator` is `true`). */
    pub columns: Vec<String>,
    /** Output column types (ends with `DataType::UInt128` when `has_row_locator` is `true`). */
    pub types: Vec<DataType>,
    /** Whether the trailing `_row_locator` column was attached to every block of this branch. */
    pub has_row_locator: bool,
    /** Columnar result blocks produced by this branch. */
    pub blocks: Vec<Block>,
}

/**
 * Combined result of [`SqlEngine::execute_search_scatter`] for one shard.
 */
#[derive(Debug, Clone)]
pub struct SearchScatterOutput {
    /**
     * Nonzero server-side snapshot lease token when `pin_snapshot` was requested, the table
     * engine supports pinned snapshots, and at least one candidate row was emitted; `0`
     * otherwise.
     */
    pub snapshot_token: u64,
    /** Per-branch columnar results in the exact request order. */
    pub branches: Vec<SearchScatterBranchOutput>,
}

impl SqlEngine {
    /**
     * Collect local BM25 corpus statistics `(total_docs, total_field_tokens, df(term))` for
     * `(column_name, query_text)` probes against `db.table` without scanning postings or
     * payload columns.
     *
     * Missing databases, missing tables, or columns without a `full_text` index produce `None`
     * entries in the returned vector so empty or unpopulated shards participate cleanly in
     * cluster-wide IDF aggregation.
     *
     * # Returns
     *
     * One `Option<Bm25TermStats>` per input probe in the exact request order.
     *
     * # Errors
     *
     * Returns [`ErrorCode::InvalidArgument`] or [`ErrorCode::CannotParseText`] when a full-text
     * query fails analyzer parsing, or propagates deadline/cancellation and storage I/O errors.
     */
    pub(crate) fn collect_bm25_term_stats(
        &mut self,
        db: &str,
        table: &str,
        probes: &[(String, String)],
    ) -> Result<Vec<Option<Bm25TermStats>>> {
        if probes.is_empty() {
            return Ok(Vec::new());
        }
        if probes.len() > MAX_SEARCH_SCATTER_BRANCHES {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!(
                    "bm25 term stats probe count {} exceeds maximum {MAX_SEARCH_SCATTER_BRANCHES}",
                    probes.len()
                ),
            ));
        }

        let had_pin = self.tx.is_active();
        if !had_pin {
            self.session.end_statement();
            self.session.pin_snapshot();
        }
        self.refresh_snapshot();

        let result = (|| -> Result<Vec<Option<Bm25TermStats>>> {
            let Some(db_id) = self.snapshot.db_of_schema(db)? else {
                return Ok(vec![None; probes.len()]);
            };
            let Some(def) = self.snapshot.table_in(db_id, table)? else {
                return Ok(vec![None; probes.len()]);
            };
            let storage_table = self.session.table(&self.snapshot, db_id, def)?;
            let read_ctx = self.session.read();

            let mut out = Vec::with_capacity(probes.len());
            for (column_name, query) in probes {
                self.rt.check_deadline()?;
                let col_idx = def
                    .columns
                    .iter()
                    .position(|col| col.name == *column_name)
                    .or_else(|| {
                        def.columns
                            .iter()
                            .position(|col| col.name.eq_ignore_ascii_case(column_name))
                    });
                let index_id = col_idx.and_then(|idx| {
                    def.skipping_indexes()
                        .iter()
                        .find(|skip| {
                            skip.dependencies == [idx]
                                && matches!(skip.kind, SkippingIndexKind::FullText(_))
                        })
                        .map(|skip| skip.id)
                });
                match index_id {
                    Some(id) => out.push(storage_table.bm25_term_stats(read_ctx, id, query)?),
                    None => out.push(None),
                }
            }
            Ok(out)
        })();

        if !had_pin {
            self.session.end_statement();
            self.session.unpin_snapshot();
        }
        result
    }

    /**
     * Execute one SQL statement with cluster-wide [`Bm25GlobalStats`] injected into the
     * runtime for the duration of the call, always restoring the previous runtime state on
     * exit.
     *
     * # Errors
     *
     * Propagates all parse, planning, authorization, settings, and execution errors of
     * [`SqlEngine::run_program_with_settings`].
     */
    pub(crate) fn query_with_bm25_global_stats(
        &mut self,
        sql: &str,
        settings: &[Setting],
        bm25_global_stats: Arc<Bm25GlobalStats>,
    ) -> Result<QueryResult> {
        let prev = self.rt.set_bm25_global_stats(Some(bm25_global_stats));
        let outcome = crate::Engine::query_with_settings(self, sql, settings);
        self.rt.set_bm25_global_stats(prev);
        outcome
    }

    /**
     * Execute one or more Phase-1 distributed search branches against a single consistent
     * local snapshot of `db.table`, optionally injecting cluster-wide BM25 corpus statistics
     * and pinning a [`PinnedTableSnapshot`](coordinator_storage::PinnedTableSnapshot) lease
     * for subsequent Phase-2 locator fetches.
     *
     * Every branch executes against the exact same cached [`StorageTable`](coordinator_storage::StorageTable)
     * handle opened prior to the first branch so emitted [`RowLocator`]s remain mutually
     * consistent across branches and match the pinned snapshot lease.
     *
     * # Returns
     *
     * [`SearchScatterOutput`] containing all branch results and a nonzero `snapshot_token`
     * when `pin_snapshot` is `true`, the table engine supports pinned snapshots, and at least
     * one candidate row was emitted (`0` otherwise).
     *
     * # Errors
     *
     * * `UNKNOWN_DATABASE` / `UNKNOWN_TABLE` - `db.table` does not exist on this shard.
     * * `INVALID_ARGUMENT` - `branches` exceeds [`MAX_SEARCH_SCATTER_BRANCHES`].
     * * `SYNTAX_ERROR` / `UNSUPPORTED_FEATURE` - a branch SQL is not a single `SELECT`.
     * * Propagates settings validation, authorization, planning, memory-limit, cancellation,
     *   deadline, and storage errors.
     */
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn execute_search_scatter(
        &mut self,
        db: &str,
        table: &str,
        branches: &[SearchScatterBranchInput],
        settings: &[Setting],
        bm25_global_stats: Option<Arc<Bm25GlobalStats>>,
        pin_snapshot: bool,
        snapshot_ttl_ms: u64,
    ) -> Result<SearchScatterOutput> {
        if branches.is_empty() {
            return Ok(SearchScatterOutput {
                snapshot_token: 0,
                branches: Vec::new(),
            });
        }
        if branches.len() > MAX_SEARCH_SCATTER_BRANCHES {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!(
                    "search scatter branch count {} exceeds maximum {MAX_SEARCH_SCATTER_BRANCHES}",
                    branches.len()
                ),
            ));
        }

        let session_settings = self.rt.query_settings().clone();
        let request: Vec<_> = settings
            .iter()
            .filter(|setting| !self.overridden_settings.contains(&setting.name))
            .cloned()
            .collect();
        let (effective_settings, effective_profile) =
            match self.resolve_statement_base_settings(&session_settings, &request) {
                Ok(pair) => pair,
                Err(error) => {
                    self.record_early_quota_error(&error);
                    return Err(error);
                }
            };
        let restore_settings = !request.is_empty() || !effective_profile.is_empty();

        // Enforce per-user concurrency and quota limits when invoked directly (not already
        // governed by a coordinator guard or shard-forwarded ScopedShardIdentity).
        let enforce_quotas = self.should_enforce_quotas();
        let concurrency_guard = if enforce_quotas {
            crate::quota::UserConcurrencyTracker::of(self.session.files())
                .try_acquire(self.rt.user(), effective_settings.max_concurrent_queries)?
        } else {
            None
        };
        let (mut quota_guard, live_budget) = if enforce_quotas {
            let quotas = self
                .access_store
                .matching_quotas(self.rt.user(), &self.active_roles);
            match crate::quota::QuotaTracker::of(self.session.files()).begin_query(
                &quotas,
                self.rt.user(),
                self.rt.client_quota_key(),
                crate::quota::now_utc_ms(),
            ) {
                Ok(Some((guard, budget))) => (Some(guard), budget),
                Ok(None) => (None, None),
                Err(error) => {
                    drop(concurrency_guard);
                    return Err(error);
                }
            }
        } else {
            (None, None)
        };
        let previous_quota_budget = if live_budget.is_some() {
            Some(self.rt.set_quota_budget(live_budget))
        } else {
            None
        };

        let prev_current = self.current;
        let prev_current_name = Arc::clone(&self.current_name);
        let prev_bm25_stats = self.rt.set_bm25_global_stats(bm25_global_stats);
        let had_pin = self.tx.is_active();
        if !had_pin {
            self.session.end_statement();
            self.session.pin_snapshot();
        }
        self.refresh_snapshot();

        if restore_settings {
            self.rt.set_query_settings(effective_settings.clone());
        }
        self.rt.start_statement_memory();

        let outcome = (|| -> Result<SearchScatterOutput> {
            self.sync_system_user_scope();
            if !self.access.is_unrestricted() {
                self.statement_access().check_account_active()?;
            }

            let db_id = self.snapshot.db_of_schema(db)?.ok_or_else(|| {
                Error::new(ErrorCode::UnknownDatabase, format!("Unknown database {db}"))
            })?;
            if self.current != db_id {
                self.current = db_id;
                self.current_name = Arc::from(db);
                self.refresh_snapshot();
            }
            self.rt.set_current_database(db);

            let def = self.snapshot.table_in(db_id, table)?.ok_or_else(|| {
                Error::new(
                    ErrorCode::UnknownTable,
                    format!("Unknown table {db}.{table}"),
                )
            })?;

            // Open the table handle ONCE into `self.session` and pin its snapshot before any
            // branch runs so every branch and any registered lease observe the exact same version.
            let pinned_snapshot = {
                let storage_table = self.session.table(&self.snapshot, db_id, def)?;
                if pin_snapshot {
                    storage_table.pin_search_snapshot(self.session.read())?
                } else {
                    None
                }
            };

            let mut retained = Reservation::batched(self.rt.memory());
            let mut total_rows_emitted: usize = 0;
            let mut branch_outputs = Vec::with_capacity(branches.len());

            for branch in branches {
                self.rt.check_deadline()?;
                let ast = parse(&branch.sql)?;
                if ast.statements.len() != 1 {
                    return Err(Error::new(
                        ErrorCode::SyntaxError,
                        "search scatter branch must contain exactly one SELECT statement",
                    ));
                }
                let statement = &ast.statements[0];
                let Statement::Select(_) = statement else {
                    return Err(Error::new(
                        ErrorCode::UnsupportedFeature,
                        "search scatter branch requires a SELECT statement",
                    ));
                };
                self.tx_check_allowed(statement)?;
                self.authorize_statement(statement)?;

                // Apply any statement-level SETTINGS attached directly to this branch,
                // validating them against the caller's active settings profile.
                let own = statement_own_settings(statement);
                let pre_branch_settings = if !own.is_empty() {
                    let prev = self.rt.query_settings().clone();
                    let next = with_settings(prev.clone(), own)?;
                    crate::settings::validate_settings_against_profile(&effective_profile, own)?;
                    self.rt.set_query_settings(next);
                    Some(prev)
                } else {
                    None
                };

                let branch_res = (|| -> Result<SearchScatterBranchOutput> {
                    let mut plan = self.planner.plan_for_snapshot_with_settings(
                        statement,
                        &self.snapshot,
                        self.statement_input_resources(),
                        self.statement_access(),
                        Some(
                            StorageSet {
                                session: &self.session,
                            }
                            .view(),
                        ),
                        &QueryParams::empty(),
                        self.planner_settings(),
                    )?;
                    let has_row_locator = if branch.include_row_locator && pinned_snapshot.is_some()
                    {
                        attach_row_locator_to_search_plan(&mut plan, &self.snapshot)?
                    } else {
                        false
                    };
                    let columns = plan.result_columns.clone();
                    let types = plan.result_types.clone();

                    let mut cursor = self.executor.execute_blocks(
                        &plan,
                        &self.snapshot,
                        StorageSet {
                            session: &self.session,
                        },
                    )?;
                    let mut blocks = Vec::new();
                    while let Some(block) = cursor.next_block(&mut self.rt)? {
                        self.rt.check_deadline()?;
                        if block.is_empty() {
                            continue;
                        }
                        let next_total = total_rows_emitted.saturating_add(block.rows());
                        self.rt.check_result_rows(next_total as u64)?;
                        retained.grow(block.allocated_bytes())?;
                        total_rows_emitted = next_total;
                        blocks.push(block);
                    }
                    Ok(SearchScatterBranchOutput {
                        branch_id: branch.branch_id,
                        columns,
                        types,
                        has_row_locator,
                        blocks,
                    })
                })();

                if let Some(prev) = pre_branch_settings {
                    self.rt.set_query_settings(prev);
                }
                branch_outputs.push(branch_res?);
            }

            retained.settle();

            let snapshot_token = if pin_snapshot && total_rows_emitted > 0 {
                if let Some(snapshot) = pinned_snapshot {
                    let mut ttl = clamp_search_snapshot_ttl(snapshot_ttl_ms);
                    if effective_settings.max_query_time > 0 {
                        let query_cap = Duration::from_secs(effective_settings.max_query_time)
                            .max(MIN_SEARCH_SNAPSHOT_TTL);
                        ttl = ttl.min(query_cap);
                    }
                    self.session
                        .files()
                        .caches()
                        .get::<SearchSnapshotLeaseRegistry>()
                        .register(snapshot, ttl)
                } else {
                    0
                }
            } else {
                0
            };

            Ok(SearchScatterOutput {
                snapshot_token,
                branches: branch_outputs,
            })
        })();

        let read_rows = self.rt.current_read_rows();
        if let Some(acc) = self.coordinator_read_rows.as_mut() {
            *acc = acc.saturating_add(read_rows);
        }
        if let Some(prev) = previous_quota_budget {
            self.rt.set_quota_budget(prev);
        }
        if let Some(mut qg) = quota_guard.take() {
            let result_rows = match &outcome {
                Ok(out) => out
                    .branches
                    .iter()
                    .flat_map(|b| &b.blocks)
                    .map(|blk| blk.rows() as u64)
                    .sum(),
                Err(_) => 0,
            };
            qg.finish(
                read_rows,
                result_rows,
                outcome.as_ref().err().map(Error::error_code),
            );
        }
        drop(concurrency_guard);

        self.rt.set_bm25_global_stats(prev_bm25_stats);
        if restore_settings {
            self.rt.set_query_settings(session_settings);
        }
        if self.current != prev_current || self.current_name.as_ref() != prev_current_name.as_ref()
        {
            self.current = prev_current;
            self.current_name = prev_current_name;
            self.refresh_snapshot();
        }
        self.rt.set_current_database(&self.current_name);
        if !had_pin {
            self.session.end_statement();
            self.session.unpin_snapshot();
        }
        outcome
    }

    /**
     * Materialize `columns` for `locators` in the exact input order from a previously pinned
     * server-side search snapshot identified by `snapshot_token`.
     *
     * When `release_snapshot` is `true`, the lease is atomically removed from this node's
     * [`SearchSnapshotLeaseRegistry`] so the pinned storage snapshot is dropped immediately
     * after materialization finishes.
     *
     * # Returns
     *
     * A columnar [`Block`] with `columns.len()` columns and `locators.len()` rows.
     *
     * # Errors
     *
     * * `SEARCH_SNAPSHOT_EXPIRED` (`5014`) - `snapshot_token` is `0`, unknown, expired, or
     *   evicted from the bounded lease registry.
     * * `INVALID_ARGUMENT` - `locators.len() > MAX_TWO_PHASE_FETCH_ROWS`,
     *   `columns.len() > MAX_TWO_PHASE_FETCH_COLUMNS`, or a column index is out of range.
     * * `QUERY_MEMORY_LIMIT_EXCEEDED`, `TIMEOUT_EXCEEDED`, `QUERY_WAS_CANCELLED`, or storage
     *   I/O errors from [`PinnedTableSnapshot::fetch_by_locators`](coordinator_storage::PinnedTableSnapshot::fetch_by_locators).
     */
    pub(crate) fn fetch_rows_by_locator(
        &mut self,
        snapshot_token: u64,
        locators: &[RowLocator],
        columns: &[usize],
        release_snapshot: bool,
    ) -> Result<Block> {
        if locators.len() > MAX_TWO_PHASE_FETCH_ROWS {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!(
                    "locator fetch row count {} exceeds maximum {MAX_TWO_PHASE_FETCH_ROWS}",
                    locators.len()
                ),
            ));
        }
        if columns.len() > MAX_TWO_PHASE_FETCH_COLUMNS {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!(
                    "locator fetch column count {} exceeds maximum {MAX_TWO_PHASE_FETCH_COLUMNS}",
                    columns.len()
                ),
            ));
        }

        let registry = self
            .session
            .files()
            .caches()
            .get::<SearchSnapshotLeaseRegistry>();
        let snapshot = registry.fetch_lease(snapshot_token, release_snapshot)?;

        let def = snapshot.table_def();
        for &col_idx in columns {
            if col_idx >= def.columns.len() {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    format!(
                        "column index {col_idx} out of range for table {} ({} columns)",
                        def.name,
                        def.columns.len()
                    ),
                ));
            }
            if !def.stores_column(col_idx) {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    format!(
                        "cannot fetch virtual generated column '{}' of table {} by locator",
                        def.columns[col_idx].name, def.name
                    ),
                ));
            }
        }

        self.rt.start_statement_memory();
        let check = || self.rt.check_deadline();
        snapshot.fetch_by_locators(locators, columns, self.rt.memory(), &check)
    }

    /**
     * Idempotently release a pinned server-side search snapshot lease (sweeping any expired
     * entries in the same O(1) pass).
     *
     * # Returns
     *
     * `true` if an active lease with `snapshot_token` was present and removed, `false` otherwise.
     */
    pub(crate) fn release_search_snapshot(&self, snapshot_token: u64) -> bool {
        self.session
            .files()
            .caches()
            .get::<SearchSnapshotLeaseRegistry>()
            .release(snapshot_token)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_types::Value;

    #[test]
    fn bm25_stats_global_idf_and_two_phase_fetch_end_to_end() {
        let mut db = SqlEngine::open_in_memory().unwrap();
        db.run_program(
            "CREATE TABLE docs (
                id UInt64,
                body String,
                INDEX body_ft body TYPE full_text('simple') GRANULARITY 1
            ) ENGINE = ColumnStore ORDER BY id;
            INSERT INTO docs VALUES
                (1, 'rust columnar database engine'),
                (2, 'rust vector search engine'),
                (3, 'distributed hybrid search');",
        )
        .unwrap();

        let probes = vec![("body".to_owned(), "rust".to_owned())];
        let stats = db
            .collect_bm25_term_stats("default", "docs", &probes)
            .unwrap();
        assert_eq!(stats.len(), 1);
        let term_stats = stats[0].as_ref().expect("full_text stats returned");
        assert_eq!(term_stats.total_docs, 3);
        assert_eq!(term_stats.term_doc_freqs.get("rust"), Some(&2));

        // Missing table returns None entries without failing.
        let missing = db
            .collect_bm25_term_stats("default", "missing_tbl", &probes)
            .unwrap();
        assert_eq!(missing, vec![None]);

        // Phase-1 scatter with global IDF override + snapshot pin + _row_locator.
        let mut global = Bm25GlobalStats::default();
        global.by_column.insert(
            ("body".to_owned(), "rust".to_owned()),
            Arc::new(Bm25TermStats {
                total_docs: 100,
                total_field_tokens: 1_000,
                term_doc_freqs: std::collections::BTreeMap::from([("rust".to_owned(), 5)]),
            }),
        );
        let branches = vec![SearchScatterBranchInput {
            branch_id: 0,
            sql: "SELECT id, bm25(body, 'rust') AS score FROM docs ORDER BY score DESC LIMIT 2"
                .to_owned(),
            include_row_locator: true,
        }];
        let scatter = db
            .execute_search_scatter(
                "default",
                "docs",
                &branches,
                &[],
                Some(Arc::new(global)),
                true,
                10_000,
            )
            .unwrap();
        assert_ne!(scatter.snapshot_token, 0);
        assert_eq!(scatter.branches.len(), 1);
        let out = &scatter.branches[0];
        assert!(out.has_row_locator);
        assert_eq!(out.columns.last().map(String::as_str), Some("_row_locator"));

        let mut locators = Vec::new();
        let mut ids = Vec::new();
        for block in &out.blocks {
            for r in 0..block.rows() {
                let row = block.row(r).unwrap();
                ids.push(row[0].clone());
                let Value::UInt128(words) = row[2] else {
                    panic!("expected UInt128 locator, got {:?}", row[2]);
                };
                let packed = (u128::from(words[1]) << 64) | u128::from(words[0]);
                locators.push(RowLocator::from_u128(packed));
            }
        }
        assert_eq!(locators.len(), 2);

        // Concurrent insert after Phase 1 must not corrupt Phase-2 locator resolution.
        db.run_program("INSERT INTO docs VALUES (4, 'another rust document')")
            .unwrap();

        let fetched = db
            .fetch_rows_by_locator(scatter.snapshot_token, &locators, &[0, 1], true)
            .unwrap();
        assert_eq!(fetched.rows(), 2);
        for (i, expected_id) in ids.iter().enumerate() {
            let row = fetched.row(i).unwrap();
            assert_eq!(&row[0], expected_id);
        }

        // Snapshot was atomically released by `release_snapshot = true`.
        let err = db
            .fetch_rows_by_locator(scatter.snapshot_token, &locators, &[0], true)
            .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::SearchSnapshotExpired);

        // Non-root CTE with BM25 preserves local Limit->Sort on AllShards in distributed DAG.
        let mut stats_map = coordinator_plan::ClusterStats::new();
        stats_map.insert(
            ("default".to_owned(), "docs".to_owned()),
            coordinator_storage::TableStatsSnapshot {
                rows: 100_000,
                bytes: 64 * 1024 * 1024,
            },
        );
        let dag = crate::Engine::plan_distributed_dag(
            &mut db,
            "WITH hits AS (
                SELECT id, bm25(body, 'rust') AS score
                FROM docs
                ORDER BY score DESC
                LIMIT 10
            )
            SELECT id, score FROM hits ORDER BY score DESC LIMIT 5",
            &[],
            &QueryParams::empty(),
            &stats_map,
            coordinator_plan::DagPlanConfig {
                shard_count: 3,
                ..coordinator_plan::DagPlanConfig::default()
            },
        )
        .unwrap();
        let shard_stage = dag
            .stages
            .iter()
            .find(|s| s.placement == coordinator_plan::StagePlacement::AllShards)
            .expect("AllShards stage for BM25 CTE");
        assert!(matches!(
            shard_stage.root,
            coordinator_plan::PlanNode::Limit { .. }
        ));
    }

    #[test]
    fn search_scatter_and_coordinator_governance_enforce_result_rows() {
        let mut db = SqlEngine::open_in_memory().unwrap();
        db.run_program(
            "CREATE TABLE items (id Int64, body String) ENGINE = MemoryStore;
             INSERT INTO items VALUES (1, 'a'), (2, 'b'), (3, 'c');",
        )
        .unwrap();

        let limit_setting = Setting {
            name: "max_result_rows".to_owned(),
            value: coordinator_sql::Literal::Number(coordinator_sql::NumberLiteral {
                text: "2".to_owned(),
                value: coordinator_sql::NumberValue::UInt64(2),
            }),
        };
        let err = db
            .execute_search_scatter(
                "default",
                "items",
                &[SearchScatterBranchInput {
                    branch_id: 0,
                    sql: "SELECT id, body FROM items ORDER BY id".to_owned(),
                    include_row_locator: false,
                }],
                std::slice::from_ref(&limit_setting),
                None,
                false,
                5_000,
            )
            .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::ResultRowsLimitExceeded);

        // CoordinatorGovernance::check_result_rows enforces max_result_rows and quota result_rows.
        let gov = db
            .begin_coordinator_governance(std::slice::from_ref(&limit_setting), None)
            .unwrap();
        assert!(gov.check_result_rows(2).is_ok());
        assert_eq!(
            gov.check_result_rows(3).unwrap_err().error_code(),
            ErrorCode::ResultRowsLimitExceeded
        );
        db.finish_coordinator_governance(gov, 2, None);
    }
}
