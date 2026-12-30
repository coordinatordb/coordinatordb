/*!
 * Per-statement query-log lifecycle tracking ([`PendingQueryLog`]) guaranteeing
 * exactly-once emission into `system.query_log` across ordinary statements, streaming
 * `SELECT`s, multi-chunk streaming `INSERT` batches, prepared statement APIs, and early
 * parse/authorization/cancellation/timeout failures.
 */

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use coordinator_catalog::Catalog;
use coordinator_exec::{Runtime, row_bytes};
use coordinator_plan::{Plan, collect_plan_tables};
use coordinator_sql::{
    DropKind, Keyword, QualifiedName, Setting, Statement, SystemAction, TokenKind,
};
use coordinator_system::{ClientInfo, QueryId, QueryStatus};
use coordinator_types::{Error, ErrorCode, QueryResult};

use crate::engine::SqlEngine;
use crate::metrics::{
    MetricErrorCategory, MetricInterface, MetricQueryKind, MetricQueryStatus, QueryMetrics,
};
use crate::system_logs::{QUERY_LOG_TABLE, QueryLogEntry, QueryLogStatus, SystemLogService};

/** Return the current Unix timestamp in milliseconds for `DateTime64(3)` columns. */
pub(crate) fn now_unix_ms() -> i64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(duration) => i64::try_from(duration.as_millis()).unwrap_or(i64::MAX),
        Err(error) => -(i64::try_from(error.duration().as_millis()).unwrap_or(i64::MAX)),
    }
}

/**
 * Snapshot of active `QueryStatus` counters taken at the start of a statement so
 * multi-statement programs that share one external `QueryStatus` record accurate
 * per-statement deltas instead of cumulative totals.
 */
#[derive(Debug, Clone, Copy, Default)]
struct MetricBaseline {
    read_rows: u64,
    read_bytes: u64,
    written_rows: u64,
    written_bytes: u64,
}

/**
 * Explicit lifecycle state machine for a multi-chunk streaming `INSERT` batch's
 * telemetry and `system.query_log` entry so transport error/abort cleanup never drops
 * or double-counts.
 */
#[derive(Debug, Default)]
pub(crate) enum BatchLogState {
    /** No streaming batch has started yet (or the previous query ended). */
    #[default]
    Idle,
    /** Streaming batch is in flight and waiting for final completion or abort. */
    Active(Box<PendingQueryLog>),
    /** Streaming batch is suppressed (coordinator sub-statement or suppressed table with metrics off). */
    Suppressed,
    /** Final completion or error entry was already emitted by `run_batch_*`. */
    Emitted,
}

impl BatchLogState {
    /** Return a mutable reference to the active [`PendingQueryLog`], if any. */
    pub(crate) fn active_mut(&mut self) -> Option<&mut PendingQueryLog> {
        match self {
            Self::Active(log) => Some(log.as_mut()),
            Self::Idle | Self::Suppressed | Self::Emitted => None,
        }
    }

    /** Transition from `Active` to `Emitted`, returning the pending log for emission. */
    pub(crate) fn take_for_emit(&mut self) -> Option<PendingQueryLog> {
        match std::mem::replace(self, Self::Emitted) {
            Self::Active(log) => Some(*log),
            other => {
                *self = other;
                None
            }
        }
    }

    /** Whether a new streaming batch can initialize tracking from this state. */
    pub(crate) fn needs_start(&self) -> bool {
        matches!(self, Self::Idle | Self::Emitted)
    }

    /** Whether `abort_batch_with_error` should emit a fallback direct error entry. */
    pub(crate) fn is_idle(&self) -> bool {
        matches!(self, Self::Idle)
    }
}

/**
 * Stack-only, zero-allocation telemetry state captured for every tracked statement
 * whenever either Prometheus metrics or `system.query_log` is enabled.
 */
#[derive(Debug, Clone, Copy)]
struct TelemetryTrack {
    started: Instant,
    kind: MetricQueryKind,
    interface: MetricInterface,
    baseline: MetricBaseline,
    status_attached: bool,
    /** Captured per-statement `(rows_read, bytes_read, rows_written, bytes_written)`. */
    captured_io: Option<(u64, u64, u64, u64)>,
}

/**
 * Heap-allocated `system.query_log` metadata allocated **only** when `system.query_log`
 * is enabled and the statement is not suppressed.
 */
#[derive(Debug)]
struct QueryLogPayload {
    started_at_ms: i64,
    query_id: Option<QueryId>,
    client: ClientInfo,
    database_name: String,
    statement_kind: &'static str,
    query_text: String,
    query_fingerprint: u64,
    query_settings: BTreeMap<String, String>,
    used_tables: BTreeSet<String>,
    result_rows: u64,
    result_bytes: u64,
    /** Snapshot captured right before `StatementSettings::finish` / `finish_query` clears `Runtime`. */
    captured: Option<CapturedRuntimeMetrics>,
}

/**
 * Captured state of one in-flight SQL statement waiting to record its Prometheus telemetry
 * and optional `system.query_log` row. Consuming (`take()` + `finish(...)`) guarantees each
 * statement is accounted for at most once.
 */
#[derive(Debug)]
pub(crate) struct PendingQueryLog {
    telemetry: TelemetryTrack,
    log_payload: Option<Box<QueryLogPayload>>,
}

#[derive(Debug, Clone)]
struct CapturedRuntimeMetrics {
    query_id: String,
    initial_query_id: String,
    client: ClientInfo,
    rows_read: u64,
    bytes_read: u64,
    rows_written: u64,
    bytes_written: u64,
    peak_memory_bytes: i64,
    peak_thread_count: u64,
    query_settings: BTreeMap<String, String>,
}

impl PendingQueryLog {
    /**
     * Start tracking a parsed statement when either `system.query_log` or runtime
     * [`QueryMetrics`] is enabled. Allocates zero heap memory when `system.query_log` is
     * disabled or suppressed for this statement.
     */
    pub(crate) fn start_statement(
        engine: &SqlEngine,
        statement: &Statement,
        source: &str,
        request_settings: &[Setting],
    ) -> Option<Self> {
        if engine.suppress_query_log {
            return None;
        }
        let log_enabled = engine
            .system_logs
            .as_ref()
            .is_some_and(|logs| logs.query_log_enabled())
            && !engine.should_suppress_query_log(statement);
        let metrics_enabled = engine.metrics.is_enabled();
        if !log_enabled && !metrics_enabled {
            return None;
        }
        let status = engine.rt.query_status();
        let baseline = status.as_deref().map(baseline_of).unwrap_or_default();
        let telemetry = TelemetryTrack {
            started: Instant::now(),
            kind: MetricQueryKind::from_statement(statement),
            interface: MetricInterface::from_client_interface(engine.rt.client_info().interface),
            baseline,
            status_attached: status.is_some(),
            captured_io: None,
        };
        let log_payload = if log_enabled {
            let query_text = sanitize_parsed_query_text(statement, source);
            let query_fingerprint =
                coordinator_sql::normalized_query_hash(&query_text).unwrap_or(0);
            let mut used_tables = BTreeSet::new();
            collect_statement_tables(statement, &engine.current_name, &mut used_tables);
            let own = statement_own_settings(statement);
            let query_settings = engine.changed_process_settings(request_settings, own);
            Some(Box::new(QueryLogPayload {
                started_at_ms: now_unix_ms(),
                query_id: engine.rt.current_query_id(),
                client: engine.rt.client_info().clone(),
                database_name: engine.current_name.to_string(),
                statement_kind: coordinator_sql::query_kind(statement),
                query_text,
                query_fingerprint,
                query_settings,
                used_tables,
                result_rows: 0,
                result_bytes: 0,
                captured: None,
            }))
        } else {
            None
        };
        Some(Self {
            telemetry,
            log_payload,
        })
    }

    /**
     * Start tracking a non-parsed or API-level statement (such as `Connection::prepare` or
     * `Connection::deallocate_prepared`).
     */
    pub(crate) fn start_raw(
        engine: &SqlEngine,
        sql: &str,
        statement_kind: &'static str,
    ) -> Option<Self> {
        if engine.suppress_query_log {
            return None;
        }
        let log_enabled = engine
            .system_logs
            .as_ref()
            .is_some_and(|logs| logs.query_log_enabled());
        let metrics_enabled = engine.metrics.is_enabled();
        if !log_enabled && !metrics_enabled {
            return None;
        }
        let status = engine.rt.query_status();
        let baseline = status.as_deref().map(baseline_of).unwrap_or_default();
        let telemetry = TelemetryTrack {
            started: Instant::now(),
            kind: MetricQueryKind::from_statement_kind(statement_kind),
            interface: MetricInterface::from_client_interface(engine.rt.client_info().interface),
            baseline,
            status_attached: status.is_some(),
            captured_io: None,
        };
        let log_payload = if log_enabled {
            let query_text = sanitize_raw_query_text(sql);
            let query_fingerprint =
                coordinator_sql::normalized_query_hash(&query_text).unwrap_or(0);
            let query_settings = engine.changed_process_settings(&[], &[]);
            Some(Box::new(QueryLogPayload {
                started_at_ms: now_unix_ms(),
                query_id: engine.rt.current_query_id(),
                client: engine.rt.client_info().clone(),
                database_name: engine.current_name.to_string(),
                statement_kind,
                query_text,
                query_fingerprint,
                query_settings,
                used_tables: BTreeSet::new(),
                result_rows: 0,
                result_bytes: 0,
                captured: None,
            }))
        } else {
            None
        };
        Some(Self {
            telemetry,
            log_payload,
        })
    }

    /** Whether this pending tracker will also emit a `system.query_log` row. */
    #[inline]
    pub(crate) fn has_log_payload(&self) -> bool {
        self.log_payload.is_some()
    }

    /** Replace captured query settings once statement-local `SETTINGS` are applied. */
    pub(crate) fn set_query_settings(&mut self, settings: BTreeMap<String, String>) {
        if let Some(payload) = self.log_payload.as_deref_mut() {
            payload.query_settings = settings;
        }
    }

    /** Merge `used_tables` discovered during planning or statement dispatch. */
    pub(crate) fn extend_used_tables(&mut self, tables: impl IntoIterator<Item = String>) {
        if let Some(payload) = self.log_payload.as_deref_mut() {
            payload.used_tables.extend(tables);
        }
    }

    /** Accumulate non-streaming [`QueryResult`] rows and approximate byte size. */
    pub(crate) fn add_query_result(&mut self, result: &QueryResult) {
        let Some(payload) = self.log_payload.as_deref_mut() else {
            return;
        };
        payload.result_rows = payload.result_rows.saturating_add(result.rows.len() as u64);
        let bytes: u64 = result.rows.iter().map(|row| row_bytes(row)).sum();
        payload.result_bytes = payload.result_bytes.saturating_add(bytes);
    }

    /** Accumulate streaming result block rows and estimated bytes when `query_log` is active. */
    #[inline]
    pub(crate) fn add_result_block(&mut self, block: &coordinator_columns::Block) {
        let Some(payload) = self.log_payload.as_deref_mut() else {
            return;
        };
        payload.result_rows = payload.result_rows.saturating_add(block.rows() as u64);
        payload.result_bytes = payload.result_bytes.saturating_add(block.estimated_bytes());
    }

    /**
     * Snapshot `Runtime` / `QueryStatus` metrics BEFORE `StatementSettings::finish` or
     * `Runtime::finish_query` clears them. Safe to call more than once: live `QueryStatus`
     * refreshes captured counters, while a post-completion call after `QueryStatus` is cleared
     * preserves any previously captured snapshot instead of overwriting it with zeros.
     */
    pub(crate) fn snapshot_runtime(&mut self, rt: &Runtime) {
        if let Some(status) = rt.query_status() {
            let baseline = if self.telemetry.status_attached {
                self.telemetry.baseline
            } else {
                MetricBaseline::default()
            };
            let rows_read = status.read_rows().saturating_sub(baseline.read_rows);
            let bytes_read = status.read_bytes().saturating_sub(baseline.read_bytes);
            let rows_written = status.written_rows().saturating_sub(baseline.written_rows);
            let bytes_written = status
                .written_bytes()
                .saturating_sub(baseline.written_bytes);
            self.telemetry.captured_io = Some((rows_read, bytes_read, rows_written, bytes_written));
            self.telemetry.interface =
                MetricInterface::from_client_interface(status.client().interface);

            if let Some(payload) = self.log_payload.as_deref_mut() {
                let client = status.client().clone();
                let query_id = status.id().to_string();
                let initial_query_id = status.initial_query_id();
                payload.captured = Some(CapturedRuntimeMetrics {
                    query_id,
                    initial_query_id,
                    client,
                    rows_read,
                    bytes_read,
                    rows_written,
                    bytes_written,
                    peak_memory_bytes: status.peak_memory_bytes(),
                    peak_thread_count: status.peak_threads(),
                    query_settings: payload.query_settings.clone(),
                });
            }
        } else {
            if self.telemetry.captured_io.is_none() {
                self.telemetry.captured_io = Some((0, 0, 0, 0));
                self.telemetry.interface =
                    MetricInterface::from_client_interface(rt.client_info().interface);
            }
            if let Some(payload) = self.log_payload.as_deref_mut()
                && payload.captured.is_none()
            {
                let id = payload
                    .query_id
                    .or_else(|| rt.current_query_id())
                    .unwrap_or_else(QueryId::random);
                let query_id = id.to_string();
                let client = rt.client_info().clone();
                let initial_query_id = if client.initial_query_id.is_empty() {
                    query_id.clone()
                } else {
                    client.initial_query_id.clone()
                };
                let peak_memory_bytes = i64::try_from(rt.memory().peak()).unwrap_or(i64::MAX);
                payload.captured = Some(CapturedRuntimeMetrics {
                    query_id,
                    initial_query_id,
                    client,
                    rows_read: 0,
                    bytes_read: 0,
                    rows_written: 0,
                    bytes_written: 0,
                    peak_memory_bytes,
                    peak_thread_count: 0,
                    query_settings: payload.query_settings.clone(),
                });
            }
        }
    }

    /** Record telemetry into `metrics` and optionally emit a `system.query_log` row into `logs`. */
    pub(crate) fn finish(
        mut self,
        logs: Option<&Arc<SystemLogService>>,
        metrics: &QueryMetrics,
        rt: &Runtime,
        outcome: Result<(), &Error>,
    ) {
        if self.telemetry.captured_io.is_none()
            || self
                .log_payload
                .as_ref()
                .is_some_and(|payload| payload.captured.is_none())
        {
            self.snapshot_runtime(rt);
        }
        let metric_status = MetricQueryStatus::from_outcome(outcome);
        let error_category = outcome
            .err()
            .map(|error| MetricErrorCategory::from_category(error.error_code().category()));
        let (status, error_code, error_name, error_message) = match outcome {
            Ok(()) => (QueryLogStatus::Ok, 0u32, "", String::new()),
            Err(error) => (
                QueryLogStatus::from_error(error),
                u32::from(error.code()),
                error.name(),
                if self.log_payload.is_some() {
                    coordinator_sql::redact_sql_secrets(error.message()).into_owned()
                } else {
                    String::new()
                },
            ),
        };
        self.emit(
            logs,
            metrics,
            metric_status,
            error_category,
            status,
            error_code,
            error_name,
            error_message,
        );
    }

    /** Record this query as cancelled (for example, early stream drop or `abort_batch`). */
    pub(crate) fn finish_cancelled(
        mut self,
        logs: Option<&Arc<SystemLogService>>,
        metrics: &QueryMetrics,
        rt: &Runtime,
        message: &str,
    ) {
        if self.telemetry.captured_io.is_none()
            || self
                .log_payload
                .as_ref()
                .is_some_and(|payload| payload.captured.is_none())
        {
            self.snapshot_runtime(rt);
        }
        let error_message = if self.log_payload.is_some() {
            message.to_owned()
        } else {
            String::new()
        };
        self.emit(
            logs,
            metrics,
            MetricQueryStatus::Cancelled,
            Some(MetricErrorCategory::from_category(
                ErrorCode::QueryWasCancelled.category(),
            )),
            QueryLogStatus::Cancelled,
            u32::from(ErrorCode::QueryWasCancelled.number()),
            ErrorCode::QueryWasCancelled.name(),
            error_message,
        );
    }

    #[allow(clippy::too_many_arguments)]
    fn emit(
        self,
        logs: Option<&Arc<SystemLogService>>,
        metrics: &QueryMetrics,
        metric_status: MetricQueryStatus,
        error_category: Option<MetricErrorCategory>,
        status: QueryLogStatus,
        error_code: u32,
        error_name: &'static str,
        error_message: String,
    ) {
        let elapsed = self.telemetry.started.elapsed();
        let duration_ns = elapsed.as_nanos().min(u128::from(u64::MAX)) as u64;
        let (rows_read, bytes_read, rows_written, bytes_written) =
            self.telemetry.captured_io.unwrap_or((0, 0, 0, 0));
        metrics.record_completed(
            self.telemetry.kind,
            self.telemetry.interface,
            metric_status,
            error_category,
            duration_ns,
            rows_read,
            bytes_read,
            rows_written,
            bytes_written,
        );

        let (Some(payload), Some(logs)) = (self.log_payload, logs) else {
            return;
        };
        let finished_at_ms = now_unix_ms();
        let duration_ms = elapsed.as_millis().min(u128::from(u64::MAX)) as u64;
        let captured = payload.captured.unwrap_or_else(|| {
            let id = payload.query_id.unwrap_or_else(QueryId::random).to_string();
            let initial = if payload.client.initial_query_id.is_empty() {
                id.clone()
            } else {
                payload.client.initial_query_id.clone()
            };
            CapturedRuntimeMetrics {
                query_id: id,
                initial_query_id: initial,
                client: payload.client.clone(),
                rows_read: 0,
                bytes_read: 0,
                rows_written: 0,
                bytes_written: 0,
                peak_memory_bytes: 0,
                peak_thread_count: 0,
                query_settings: payload.query_settings.clone(),
            }
        });
        let entry = QueryLogEntry {
            finished_at_ms,
            started_at_ms: payload.started_at_ms,
            duration_ms,
            status,
            error_code,
            error_name,
            error_message,
            query_id: captured.query_id,
            initial_query_id: captured.initial_query_id,
            statement_kind: payload.statement_kind,
            query_fingerprint: payload.query_fingerprint,
            query_text: payload.query_text,
            user_name: captured.client.user,
            database_name: payload.database_name,
            client_interface: captured.client.interface,
            client_application: captured.client.client_name,
            invoking_agent: captured.client.client_agent,
            peer_ip: captured.client.address,
            is_internal_query: captured.client.is_internal,
            rows_read: captured.rows_read,
            bytes_read: captured.bytes_read,
            rows_written: captured.rows_written,
            bytes_written: captured.bytes_written,
            result_rows: payload.result_rows,
            result_bytes: payload.result_bytes,
            peak_memory_bytes: captured.peak_memory_bytes,
            peak_thread_count: captured.peak_thread_count,
            used_tables: payload.used_tables.into_iter().collect(),
            query_settings: captured.query_settings,
        };
        logs.record_query_log(entry);
    }
}

fn baseline_of(status: &QueryStatus) -> MetricBaseline {
    MetricBaseline {
        read_rows: status.read_rows(),
        read_bytes: status.read_bytes(),
        written_rows: status.written_rows(),
        written_bytes: status.written_bytes(),
    }
}

/** Build a sanitized, secret-redacted query text for a parsed statement (without INSERT payload). */
pub(crate) fn sanitize_parsed_query_text(statement: &Statement, source: &str) -> String {
    let stripped = crate::settings::process_query(statement, source);
    coordinator_sql::redact_sql_secrets(&stripped).into_owned()
}

/** Build a sanitized, secret-redacted query text for raw unparsed SQL (stripping inline INSERT payloads). */
pub(crate) fn sanitize_raw_query_text(sql: &str) -> String {
    let stripped = strip_raw_insert_payload(sql);
    coordinator_sql::redact_sql_secrets(stripped).into_owned()
}

/**
 * Strip inline `VALUES (...)` or `FORMAT <fmt> <payload>` bodies from raw SQL that
 * failed lexing or parsing before an AST existed.
 */
fn strip_raw_insert_payload(sql: &str) -> &str {
    let lossy = coordinator_sql::tokenize_lossy(sql);
    let tokens = &lossy.tokens;
    let Some(first) = tokens.first() else {
        return sql;
    };
    if !matches!(first.kind, TokenKind::Keyword(Keyword::Insert)) {
        return sql;
    }
    for (idx, token) in tokens.iter().enumerate() {
        if matches!(token.kind, TokenKind::Keyword(Keyword::Values)) {
            return &sql[..token.end];
        }
        if matches!(token.kind, TokenKind::Ident)
            && sql[token.start..token.end].eq_ignore_ascii_case("format")
        {
            if let Some(format_name) = tokens.get(idx + 1) {
                return &sql[..format_name.end];
            }
            return &sql[..token.end];
        }
    }
    sql
}

/** Extract statement-local `SETTINGS ...` clause slice if present. */
fn statement_own_settings(stmt: &Statement) -> &[Setting] {
    match stmt {
        Statement::Select(select) => &select.settings[..],
        Statement::Insert(insert) => &insert.settings[..],
        Statement::Explain {
            statement: inner, ..
        } => match inner.as_ref() {
            Statement::Select(select) => &select.settings[..],
            Statement::Insert(insert) => &insert.settings[..],
            Statement::Update(update) => &update.settings[..],
            Statement::Delete(delete) => &delete.settings[..],
            Statement::Merge(merge) => &merge.settings[..],
            _ => &[],
        },
        Statement::AlterTable(alter) => &alter.settings[..],
        Statement::Update(update) => &update.settings[..],
        Statement::Delete(delete) => &delete.settings[..],
        Statement::Merge(merge) => &merge.settings[..],
        _ => &[],
    }
}

fn qualify_object(current_db: &str, name: &QualifiedName, temporary: bool) -> String {
    let db = if temporary {
        "_temporary_and_external_tables"
    } else {
        name.schema.as_deref().unwrap_or(current_db)
    };
    format!("{db}.{}", name.name)
}

/** Collect directly named target tables from DDL and non-planned statements. */
pub(crate) fn collect_statement_tables(
    statement: &Statement,
    current_db: &str,
    out: &mut BTreeSet<String>,
) {
    match statement {
        Statement::CreateTable(c) => {
            out.insert(qualify_object(current_db, &c.name, c.temp));
        }
        Statement::CreateView(c) => {
            out.insert(qualify_object(current_db, &c.name, c.temp));
        }
        Statement::CreateMaterializedView(c) => {
            out.insert(qualify_object(current_db, &c.name, false));
            if let Some(to) = &c.to {
                out.insert(qualify_object(current_db, to, false));
            }
        }
        Statement::RefreshMaterializedView(r) => {
            out.insert(qualify_object(current_db, &r.name, false));
        }
        Statement::Drop(d) => match d.kind {
            DropKind::Table | DropKind::View | DropKind::MaterializedView => {
                out.insert(qualify_object(current_db, &d.name, d.temporary));
            }
            DropKind::Trigger => {
                if let Some(table) = &d.table {
                    out.insert(qualify_object(current_db, table, d.temporary));
                }
            }
            _ => {}
        },
        Statement::AlterTable(a) => {
            out.insert(qualify_object(current_db, &a.name, false));
        }
        Statement::Truncate { table, .. } | Statement::Optimize { table, .. } => {
            out.insert(qualify_object(current_db, table, false));
        }
        Statement::RenameTable { from, to } => {
            out.insert(qualify_object(current_db, from, false));
            out.insert(qualify_object(current_db, to, false));
        }
        Statement::CreateIndex(c) => {
            out.insert(qualify_object(current_db, &c.table, false));
        }
        Statement::CreateTrigger(c) => {
            out.insert(qualify_object(current_db, &c.table, false));
        }
        Statement::Describe(name) => {
            out.insert(qualify_object(current_db, name, false));
        }
        Statement::Exists(e) => {
            if matches!(
                e.kind,
                coordinator_sql::ObjectKind::Table
                    | coordinator_sql::ObjectKind::View
                    | coordinator_sql::ObjectKind::MaterializedView
            ) {
                out.insert(qualify_object(current_db, &e.name, e.temporary));
            }
        }
        Statement::ShowCreate(s) => {
            if matches!(
                s.kind,
                coordinator_sql::ObjectKind::Table
                    | coordinator_sql::ObjectKind::View
                    | coordinator_sql::ObjectKind::MaterializedView
            ) {
                out.insert(qualify_object(current_db, &s.name, s.temporary));
            }
        }
        Statement::Insert(ins) => {
            if let Some(table) = ins.target.as_table() {
                out.insert(qualify_object(current_db, table, false));
            }
        }
        Statement::Update(u) => {
            out.insert(qualify_object(current_db, &u.table, false));
        }
        Statement::Delete(d) => {
            out.insert(qualify_object(current_db, &d.table, false));
        }
        Statement::Merge(m) => {
            out.insert(qualify_object(current_db, &m.target, false));
        }
        Statement::Explain {
            statement: inner, ..
        } => {
            collect_statement_tables(inner, current_db, out);
        }
        Statement::System {
            table: Some(table), ..
        } => {
            out.insert(qualify_object(current_db, table, false));
        }
        Statement::Backup(backup) => {
            if let coordinator_sql::BackupTarget::Table { name, .. } = &backup.target {
                out.insert(qualify_object(current_db, name, false));
            }
        }
        Statement::Restore(restore) => {
            if let coordinator_sql::RestoreTarget::Table { name, target, .. } = &restore.target {
                out.insert(qualify_object(
                    current_db,
                    target.as_ref().unwrap_or(name),
                    false,
                ));
            }
        }
        _ => {}
    }
}

/** Record an immediate error entry directly into `logs` (used for pre-engine server/HTTP errors). */
pub(crate) fn record_direct_error(
    logs: &Arc<SystemLogService>,
    id: QueryId,
    client: &ClientInfo,
    database_name: &str,
    sql: &str,
    statement_kind: &'static str,
    error: &Error,
) {
    if !logs.query_log_enabled() {
        return;
    }
    let now_ms = now_unix_ms();
    let query_text = sanitize_raw_query_text(sql);
    let query_fingerprint = coordinator_sql::normalized_query_hash(&query_text).unwrap_or(0);
    let query_id = id.to_string();
    let initial_query_id = if client.initial_query_id.is_empty() {
        query_id.clone()
    } else {
        client.initial_query_id.clone()
    };
    let entry = QueryLogEntry {
        finished_at_ms: now_ms,
        started_at_ms: now_ms,
        duration_ms: 0,
        status: QueryLogStatus::from_error(error),
        error_code: u32::from(error.code()),
        error_name: error.name(),
        error_message: coordinator_sql::redact_sql_secrets(error.message()).into_owned(),
        query_id,
        initial_query_id,
        statement_kind,
        query_fingerprint,
        query_text,
        user_name: client.user.clone(),
        database_name: database_name.to_owned(),
        client_interface: client.interface,
        client_application: client.client_name.clone(),
        invoking_agent: client.client_agent.clone(),
        peer_ip: client.address,
        is_internal_query: client.is_internal,
        rows_read: 0,
        bytes_read: 0,
        rows_written: 0,
        bytes_written: 0,
        result_rows: 0,
        result_bytes: 0,
        peak_memory_bytes: 0,
        peak_thread_count: 0,
        used_tables: Vec::new(),
        query_settings: BTreeMap::new(),
    };
    logs.record_query_log(entry);
}

impl SqlEngine {
    fn targets_query_log(&self, name: &QualifiedName) -> bool {
        let db = name.schema.as_deref().unwrap_or(self.current_name.as_ref());
        db == coordinator_system::DATABASE && name.name.eq_ignore_ascii_case(QUERY_LOG_TABLE)
    }

    /**
     * Return `true` when `statement` writes/flushes/modifies `system.query_log` itself or
     * executes `SYSTEM FLUSH LOGS`, which must never recursively log themselves.
     */
    pub(crate) fn should_suppress_query_log(&self, statement: &Statement) -> bool {
        match statement {
            Statement::System {
                action: SystemAction::FlushLogs,
                ..
            } => true,
            Statement::Drop(drop) if !drop.temporary && drop.kind == DropKind::Table => {
                self.targets_query_log(&drop.name)
            }
            Statement::Truncate { table, .. } => self.targets_query_log(table),
            Statement::CreateTable(create) if !create.temp => self.targets_query_log(&create.name),
            Statement::AlterTable(alter) => self.targets_query_log(&alter.name),
            Statement::Optimize { table, .. } => self.targets_query_log(table),
            Statement::RenameTable { from, to } => {
                self.targets_query_log(from) || self.targets_query_log(to)
            }
            Statement::Insert(insert) => insert
                .target
                .as_table()
                .is_some_and(|table| self.targets_query_log(table)),
            Statement::Update(update) => self.targets_query_log(&update.table),
            Statement::Delete(delete) => self.targets_query_log(&delete.table),
            Statement::Merge(merge) => self.targets_query_log(&merge.target),
            Statement::Explain {
                options,
                statement: inner,
            } if options.analyze => self.should_suppress_query_log(inner),
            Statement::Execute { name, .. } => self
                .prepared
                .get(name)
                .is_some_and(|prep| self.should_suppress_query_log(&prep.statement)),
            _ => false,
        }
    }

    /** Record all tables referenced by a compiled `plan` into the active statement's log state. */
    pub(crate) fn note_plan_tables(&mut self, plan: &Plan) {
        let needs_tables = self
            .active_query_log
            .as_ref()
            .is_some_and(PendingQueryLog::has_log_payload)
            || self
                .batch_log
                .active_mut()
                .is_some_and(|log| log.has_log_payload());
        if !needs_tables {
            return;
        }
        let tables = collect_plan_tables(plan, &self.snapshot);
        if let Some(log) = self.active_query_log.as_mut() {
            log.extend_used_tables(tables);
        } else if let Some(log) = self.batch_log.active_mut() {
            log.extend_used_tables(tables);
        }
    }

    /** Record a pre-execution error (e.g., parse or read-only rejection) into telemetry and `system.query_log`. */
    pub(crate) fn record_immediate_query_log_error(
        &self,
        sql: &str,
        statement_kind: &'static str,
        error: &Error,
    ) {
        if self.suppress_query_log {
            return;
        }
        let client = self.rt.client_info();
        if self.metrics.is_enabled() {
            self.metrics.record_completed(
                MetricQueryKind::from_statement_kind(statement_kind),
                MetricInterface::from_client_interface(client.interface),
                MetricQueryStatus::from_error(error),
                Some(MetricErrorCategory::from_category(
                    error.error_code().category(),
                )),
                0,
                0,
                0,
                0,
                0,
            );
        }
        let Some(logs) = self.system_logs.as_ref() else {
            return;
        };
        let id = self.rt.current_query_id().unwrap_or_else(QueryId::random);
        record_direct_error(
            logs,
            id,
            client,
            &self.current_name,
            sql,
            statement_kind,
            error,
        );
    }

    /**
     * Record a coordinator-level query completion (such as Raft metastore DDL, remote
     * streaming INSERT, or multi-shard coordinator execution where local sub-statements were
     * suppressed) into runtime telemetry and `system.query_log`.
     */
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn record_external_query_log(
        &self,
        started_at_ms: i64,
        duration: std::time::Duration,
        sql: &str,
        statement_kind: &'static str,
        settings: &[Setting],
        result_rows: u64,
        result_bytes: u64,
        extra_bytes_written: u64,
        outcome: Result<(), &Error>,
    ) {
        let duration_ms = duration.as_millis().min(u128::from(u64::MAX)) as u64;
        let duration_ns = duration.as_nanos().min(u128::from(u64::MAX)) as u64;
        if self.metrics.is_enabled() {
            let (interface, rows_read, bytes_read, rows_written, bytes_written) =
                if let Some(status) = self.rt.query_status() {
                    (
                        MetricInterface::from_client_interface(status.client().interface),
                        status.read_rows(),
                        status.read_bytes(),
                        status.written_rows(),
                        status.written_bytes().max(extra_bytes_written),
                    )
                } else {
                    (
                        MetricInterface::from_client_interface(self.rt.client_info().interface),
                        0,
                        0,
                        0,
                        extra_bytes_written,
                    )
                };
            self.metrics.record_completed(
                MetricQueryKind::from_statement_kind(statement_kind),
                interface,
                MetricQueryStatus::from_outcome(outcome),
                outcome
                    .err()
                    .map(|error| MetricErrorCategory::from_category(error.error_code().category())),
                duration_ns,
                rows_read,
                bytes_read,
                rows_written,
                bytes_written,
            );
        }
        let Some(logs) = self.system_logs.as_ref() else {
            return;
        };
        if !logs.query_log_enabled() {
            return;
        }
        let mut used_tables = BTreeSet::new();
        let (query_text, resolved_kind, own_settings) = match coordinator_sql::parse(sql) {
            Ok(ast) if ast.statements.len() == 1 => {
                let stmt = &ast.statements[0];
                if self.should_suppress_query_log(stmt) {
                    return;
                }
                let src = &ast.statement_sources[0];
                collect_statement_tables(stmt, &self.current_name, &mut used_tables);
                (
                    sanitize_parsed_query_text(stmt, src),
                    coordinator_sql::query_kind(stmt),
                    statement_own_settings(stmt).to_vec(),
                )
            }
            Ok(ast) if !ast.statements.is_empty() => {
                for stmt in &ast.statements {
                    collect_statement_tables(stmt, &self.current_name, &mut used_tables);
                }
                (sanitize_raw_query_text(sql), statement_kind, Vec::new())
            }
            _ => (sanitize_raw_query_text(sql), statement_kind, Vec::new()),
        };
        let query_fingerprint = coordinator_sql::normalized_query_hash(&query_text).unwrap_or(0);
        let query_settings = self.changed_process_settings(settings, &own_settings);
        let (
            query_id,
            initial_query_id,
            client,
            rows_read,
            bytes_read,
            rows_written,
            bytes_written,
            peak_memory_bytes,
            peak_thread_count,
        ) = if let Some(status) = self.rt.query_status() {
            (
                status.id().to_string(),
                status.initial_query_id(),
                status.client().clone(),
                status.read_rows(),
                status.read_bytes(),
                status.written_rows(),
                status.written_bytes().max(extra_bytes_written),
                status.peak_memory_bytes(),
                status.peak_threads(),
            )
        } else {
            let id = self
                .rt
                .current_query_id()
                .unwrap_or_else(QueryId::random)
                .to_string();
            let client = self.rt.client_info().clone();
            let initial = if client.initial_query_id.is_empty() {
                id.clone()
            } else {
                client.initial_query_id.clone()
            };
            let peak = i64::try_from(self.rt.memory().peak()).unwrap_or(i64::MAX);
            (id, initial, client, 0, 0, 0, extra_bytes_written, peak, 0)
        };
        let (status, error_code, error_name, error_message) = match outcome {
            Ok(()) => (QueryLogStatus::Ok, 0u32, "", String::new()),
            Err(error) => (
                QueryLogStatus::from_error(error),
                u32::from(error.code()),
                error.name(),
                coordinator_sql::redact_sql_secrets(error.message()).into_owned(),
            ),
        };
        let entry = QueryLogEntry {
            finished_at_ms: now_unix_ms(),
            started_at_ms,
            duration_ms,
            status,
            error_code,
            error_name,
            error_message,
            query_id,
            initial_query_id,
            statement_kind: resolved_kind,
            query_fingerprint,
            query_text,
            user_name: client.user,
            database_name: self.current_name.to_string(),
            client_interface: client.interface,
            client_application: client.client_name,
            invoking_agent: client.client_agent,
            peer_ip: client.address,
            is_internal_query: client.is_internal,
            rows_read,
            bytes_read,
            rows_written,
            bytes_written,
            result_rows,
            result_bytes,
            peak_memory_bytes,
            peak_thread_count,
            used_tables: used_tables.into_iter().collect(),
            query_settings,
        };
        logs.record_query_log(entry);
    }

    /** Check whether a statement should skip read-time auto-flush of system log tables. */
    pub(crate) fn should_skip_read_flush(&self, statement: &Statement) -> bool {
        match statement {
            Statement::Drop(_)
            | Statement::Truncate { .. }
            | Statement::System {
                action: SystemAction::FlushLogs,
                ..
            } => true,
            Statement::CreateTable(create) if !create.temp => self.targets_query_log(&create.name),
            Statement::Explain {
                options,
                statement: inner,
            } if options.analyze => self.should_suppress_query_log(inner),
            Statement::Execute { name, .. } => self
                .prepared
                .get(name)
                .is_some_and(|prep| self.should_skip_read_flush(&prep.statement)),
            _ => false,
        }
    }

    /** Resolve all tables referenced by `plan` against the current snapshot. */
    pub(crate) fn plan_tables_for_log(&self, plan: &Plan) -> Vec<String> {
        let catalog: &dyn Catalog = &self.snapshot;
        collect_plan_tables(plan, catalog)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Engine;

    #[test]
    fn query_log_suppression_matches_table_name_case_insensitively() {
        let engine = SqlEngine::open_in_memory().unwrap();
        for sql in [
            "TRUNCATE TABLE system.QUERY_LOG",
            "DROP TABLE system.Query_Log",
            "INSERT INTO system.QUERY_LOG (query_id) VALUES ('1')",
            "OPTIMIZE TABLE system.QUERY_LOG",
        ] {
            let stmt = coordinator_sql::parse(sql).unwrap().statements.remove(0);
            assert!(
                engine.should_suppress_query_log(&stmt),
                "expected query log suppression for `{sql}`"
            );
        }
        let create = coordinator_sql::parse("CREATE TABLE system.QUERY_LOG (x Int64)")
            .unwrap()
            .statements
            .remove(0);
        assert!(engine.should_skip_read_flush(&create));
    }

    #[test]
    fn system_flush_logs_accepts_case_variant_log_table_names() {
        let mut engine = SqlEngine::open_in_memory().unwrap();
        engine
            .execute("SYSTEM FLUSH LOGS system.QUERY_LOG")
            .unwrap();
        engine
            .execute("SYSTEM FLUSH LOGS system.CLIENT_HISTORY")
            .unwrap();
    }
}
