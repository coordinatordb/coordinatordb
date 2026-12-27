/*!
 * Query settings through SQL: `SET name = value[, ...]` for
 * the rest of the connection's session, and `SELECT`, `ALTER TABLE` or `DELETE FROM` with
 * `SETTINGS name = value[, ...]` for one statement over them (see [`QuerySettings`] for each
 * setting).
 *
 * A `SET` that names an unknown setting, or gives one a value it does not take, changes
 * nothing, as a statement that fails leaves the session as it was.
 */

use coordinator_exec::{
    MAX_DISTRIBUTED_SEARCH_OVERSAMPLE, QuerySettings, Runtime, VectorFilterStrategy,
};
use coordinator_fileformat::options::{
    ArrowCompression, ChartColor, ChartKind, ChartRender, FormatOptions, MessagePackUuidFormat,
    ParquetCompression, RegexpValueFormat,
};
use coordinator_sql::{Literal, NumberLiteral, NumberValue, Setting, Statement};
use coordinator_types::{Error, ErrorCode, Result};
use std::sync::Arc;

use crate::engine::SqlEngine;

/** Return statement-level `SETTINGS (...)` clauses attached directly to `stmt`. */
pub(crate) fn statement_own_settings(stmt: &Statement) -> &[Setting] {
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

/** The literal domain accepted by one query setting. */
#[derive(Clone, Copy)]
pub enum QuerySettingKind {
    Integer { minimum: u64 },
    Float { minimum: f64, maximum: f64 },
    Boolean,
    String,
    Enum(&'static [&'static str]),
}

/** One supported command-line/SQL query setting and its typed value domain. */
pub struct QuerySettingDescriptor {
    pub name: &'static str,
    pub kind: QuerySettingKind,
}

const INTEGER: QuerySettingKind = QuerySettingKind::Integer { minimum: 0 };
const POSITIVE: QuerySettingKind = QuerySettingKind::Integer { minimum: 1 };

/** The single setting-name list shared by command-line parsing and SQL `SET`. */
pub const QUERY_SETTINGS: &[QuerySettingDescriptor] = &[
    QuerySettingDescriptor {
        name: "max_workers",
        kind: INTEGER,
    },
    QuerySettingDescriptor {
        name: "max_query_memory",
        kind: INTEGER,
    },
    QuerySettingDescriptor {
        name: "max_query_time",
        kind: INTEGER,
    },
    QuerySettingDescriptor {
        name: "max_sort_memory",
        kind: INTEGER,
    },
    QuerySettingDescriptor {
        name: "max_group_by_memory",
        kind: INTEGER,
    },
    QuerySettingDescriptor {
        name: "merge_min_rows_per_task",
        kind: POSITIVE,
    },
    QuerySettingDescriptor {
        name: "wait_for_mutations",
        kind: INTEGER,
    },
    QuerySettingDescriptor {
        name: "wait_for_deletes",
        kind: INTEGER,
    },
    QuerySettingDescriptor {
        name: "wait_for_alter",
        kind: INTEGER,
    },
    QuerySettingDescriptor {
        name: "regexp_pattern",
        kind: QuerySettingKind::String,
    },
    QuerySettingDescriptor {
        name: "regexp_value_format",
        kind: QuerySettingKind::Enum(RegexpValueFormat::NAMES),
    },
    QuerySettingDescriptor {
        name: "regexp_skip_unmatched_lines",
        kind: QuerySettingKind::Boolean,
    },
    QuerySettingDescriptor {
        name: "protobuf_schema",
        kind: QuerySettingKind::String,
    },
    QuerySettingDescriptor {
        name: "protobuf_schema_directory",
        kind: QuerySettingKind::String,
    },
    QuerySettingDescriptor {
        name: "protobuf_generate_schema",
        kind: QuerySettingKind::Boolean,
    },
    QuerySettingDescriptor {
        name: "messagepack_columns_per_row",
        kind: INTEGER,
    },
    QuerySettingDescriptor {
        name: "messagepack_uuid_format",
        kind: QuerySettingKind::Enum(MessagePackUuidFormat::NAMES),
    },
    QuerySettingDescriptor {
        name: "arrow_compression",
        kind: QuerySettingKind::Enum(ArrowCompression::NAMES),
    },
    QuerySettingDescriptor {
        name: "parquet_compression",
        kind: QuerySettingKind::Enum(ParquetCompression::NAMES),
    },
    QuerySettingDescriptor {
        name: "parquet_rows_per_group",
        kind: POSITIVE,
    },
    QuerySettingDescriptor {
        name: "parquet_bytes_per_group",
        kind: POSITIVE,
    },
    QuerySettingDescriptor {
        name: "max_input_temp_file_bytes",
        kind: INTEGER,
    },
    QuerySettingDescriptor {
        name: "xlsx_sheet",
        kind: QuerySettingKind::String,
    },
    QuerySettingDescriptor {
        name: "xlsx_range",
        kind: QuerySettingKind::String,
    },
    QuerySettingDescriptor {
        name: "xlsx_header",
        kind: QuerySettingKind::Boolean,
    },
    QuerySettingDescriptor {
        name: "xlsx_skip_empty_rows",
        kind: QuerySettingKind::Boolean,
    },
    QuerySettingDescriptor {
        name: "chart_kind",
        kind: QuerySettingKind::Enum(ChartKind::NAMES),
    },
    QuerySettingDescriptor {
        name: "chart_render",
        kind: QuerySettingKind::Enum(ChartRender::NAMES),
    },
    QuerySettingDescriptor {
        name: "chart_x_column",
        kind: QuerySettingKind::String,
    },
    QuerySettingDescriptor {
        name: "chart_y_columns",
        kind: QuerySettingKind::String,
    },
    QuerySettingDescriptor {
        name: "chart_series_column",
        kind: QuerySettingKind::String,
    },
    QuerySettingDescriptor {
        name: "chart_value_columns",
        kind: QuerySettingKind::String,
    },
    QuerySettingDescriptor {
        name: "chart_heading",
        kind: QuerySettingKind::String,
    },
    QuerySettingDescriptor {
        name: "chart_text_cols",
        kind: INTEGER,
    },
    QuerySettingDescriptor {
        name: "chart_text_rows",
        kind: INTEGER,
    },
    QuerySettingDescriptor {
        name: "chart_svg_width",
        kind: INTEGER,
    },
    QuerySettingDescriptor {
        name: "chart_svg_height",
        kind: INTEGER,
    },
    QuerySettingDescriptor {
        name: "chart_bins",
        kind: INTEGER,
    },
    QuerySettingDescriptor {
        name: "max_chart_rows",
        kind: INTEGER,
    },
    QuerySettingDescriptor {
        name: "chart_color",
        kind: QuerySettingKind::Enum(ChartColor::NAMES),
    },
    QuerySettingDescriptor {
        name: "hnsw_candidate_list_size_for_search",
        kind: POSITIVE,
    },
    QuerySettingDescriptor {
        name: "vector_search_index_fetch_multiplier",
        kind: QuerySettingKind::Float {
            minimum: 1.0,
            maximum: 1000.0,
        },
    },
    QuerySettingDescriptor {
        name: "max_limit_for_vector_search_queries",
        kind: POSITIVE,
    },
    QuerySettingDescriptor {
        name: "vector_search_filter_strategy",
        kind: QuerySettingKind::Enum(&["auto", "prefilter", "postfilter"]),
    },
    QuerySettingDescriptor {
        name: "distributed_search_oversample",
        kind: POSITIVE,
    },
    QuerySettingDescriptor {
        name: "bm25_global_idf",
        kind: QuerySettingKind::Boolean,
    },
    QuerySettingDescriptor {
        name: "distributed_search_two_phase",
        kind: QuerySettingKind::Boolean,
    },
    QuerySettingDescriptor {
        name: "system_events_show_zero_values",
        kind: QuerySettingKind::Boolean,
    },
    QuerySettingDescriptor {
        name: "allow_unfiltered_mutations",
        kind: QuerySettingKind::Boolean,
    },
    QuerySettingDescriptor {
        name: "distributed_execution_mode",
        kind: QuerySettingKind::Enum(&["auto", "dag", "coordinator"]),
    },
    QuerySettingDescriptor {
        name: "distributed_join_mode",
        kind: QuerySettingKind::Enum(&["auto", "shuffle", "broadcast", "coordinator"]),
    },
    QuerySettingDescriptor {
        name: "distributed_group_by_mode",
        kind: QuerySettingKind::Enum(&["auto", "shuffle", "scatter", "coordinator"]),
    },
    QuerySettingDescriptor {
        name: "cluster_compression",
        kind: QuerySettingKind::Enum(&["lz4", "zstd", "none"]),
    },
    QuerySettingDescriptor {
        name: "shuffle_broadcast_threshold_bytes",
        kind: INTEGER,
    },
    QuerySettingDescriptor {
        name: "enable_cbo",
        kind: QuerySettingKind::Boolean,
    },
    QuerySettingDescriptor {
        name: "enable_join_reordering",
        kind: QuerySettingKind::Boolean,
    },
    QuerySettingDescriptor {
        name: "enable_runtime_bloom_filters",
        kind: QuerySettingKind::Boolean,
    },
    QuerySettingDescriptor {
        name: "runtime_filter_max_bytes",
        kind: INTEGER,
    },
    QuerySettingDescriptor {
        name: "async_insert",
        kind: QuerySettingKind::Boolean,
    },
    QuerySettingDescriptor {
        name: "wait_for_async_insert",
        kind: QuerySettingKind::Boolean,
    },
    QuerySettingDescriptor {
        name: "wait_for_async_insert_timeout",
        kind: INTEGER,
    },
    QuerySettingDescriptor {
        name: "async_insert_max_data_size",
        kind: POSITIVE,
    },
    QuerySettingDescriptor {
        name: "async_insert_busy_timeout_ms",
        kind: INTEGER,
    },
    QuerySettingDescriptor {
        name: "async_insert_stale_timeout_ms",
        kind: INTEGER,
    },
];

/** Whether the setting is supported by this engine. */
pub fn is_query_setting(name: &str) -> bool {
    QUERY_SETTINGS.iter().any(|setting| setting.name == name)
}

/** Parse and validate a command-line setting without generating SQL text. */
pub fn parse_query_setting(name: &str, text: &str) -> Result<Setting> {
    let Some(descriptor) = QUERY_SETTINGS.iter().find(|setting| setting.name == name) else {
        return Err(Error::new(
            ErrorCode::UnknownSetting,
            format!("unknown setting {name}"),
        ));
    };
    let setting = match descriptor.kind {
        QuerySettingKind::Integer { minimum } => {
            let value = text
                .parse::<u64>()
                .ok()
                .filter(|value| *value >= minimum)
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::InvalidSettingValue,
                        format!("setting {name} takes an integer from {minimum}, not {text}"),
                    )
                })?;
            Setting {
                name: name.to_owned(),
                value: Literal::Number(NumberLiteral {
                    text: text.to_owned(),
                    value: NumberValue::UInt64(value),
                }),
            }
        }
        QuerySettingKind::Float { minimum, maximum } => {
            let value = text
                .parse::<f64>()
                .ok()
                .filter(|value| value.is_finite() && *value >= minimum && *value <= maximum);
            let Some(value) = value else {
                return Err(invalid_setting(
                    name,
                    "a finite number in the configured range",
                    text,
                ));
            };
            Setting {
                name: name.to_owned(),
                value: Literal::Number(NumberLiteral {
                    text: value.to_string(),
                    value: NumberValue::Float64(value),
                }),
            }
        }
        QuerySettingKind::Boolean => Setting {
            name: name.to_owned(),
            value: match text {
                "0" => Literal::False,
                "1" => Literal::True,
                _ => return Err(invalid_setting(name, "0 or 1", text)),
            },
        },
        QuerySettingKind::String | QuerySettingKind::Enum(_) => Setting {
            name: name.to_owned(),
            value: Literal::Text(text.to_owned()),
        },
    };
    if matches!(descriptor.kind, QuerySettingKind::Enum(_))
        || name == "distributed_search_oversample"
    {
        with_settings(QuerySettings::default(), std::slice::from_ref(&setting))?;
    }
    Ok(setting)
}

/**
 * Parse and validate a query setting supplied as an HTTP URL query parameter.
 *
 * Unlike [`parse_query_setting`] (which strictly accepts `"0"` or `"1"` for booleans on
 * the CLI), HTTP boolean parameters accept `"0"`, `"1"`, `"true"`, and `"false"`
 * (case-insensitive).
 */
pub fn parse_query_setting_http(name: &str, text: &str) -> Result<Setting> {
    let Some(descriptor) = QUERY_SETTINGS.iter().find(|setting| setting.name == name) else {
        return Err(Error::new(
            ErrorCode::UnknownSetting,
            format!("unknown setting {name}"),
        ));
    };
    if matches!(descriptor.kind, QuerySettingKind::Boolean) {
        let value = if text == "0" || text.eq_ignore_ascii_case("false") {
            Literal::False
        } else if text == "1" || text.eq_ignore_ascii_case("true") {
            Literal::True
        } else {
            return Err(invalid_setting(name, "0, 1, true, or false", text));
        };
        return Ok(Setting {
            name: name.to_owned(),
            value,
        });
    }
    parse_query_setting(name, text)
}

fn invalid_setting(name: &str, domain: &str, value: &str) -> Error {
    Error::new(
        ErrorCode::InvalidSettingValue,
        format!("setting {name} takes {domain}, not {value}"),
    )
}

impl SqlEngine {
    /**
     * Run `SET settings`: the connection's query settings take the values, in order (a
     * name given twice keeps its last value).
     *
     * # Errors
     *
     * The errors of [`with_settings`]; the connection's settings are unchanged then.
     *
     * # Examples
     *
     * ```text
     * SET max_workers = 4, max_query_memory = 10000000000
     * SET max_threadz = 4      -- UNKNOWN_SETTING: unknown setting max_threadz
     * ```
     */
    pub(crate) fn exec_set(&mut self, settings: &[Setting]) -> Result<()> {
        let next = with_settings(self.rt.query_settings().clone(), settings)?;
        self.rt.set_query_settings(next);
        Ok(())
    }

    /**
     * Run statement `stmt` by `run` with its query settings: its own `SETTINGS` over the
     * connection's while it runs (the connection's again after), and a memory
     * budget of its own, started before it runs.
     *
     * # Errors
     *
     * The errors of [`with_settings`] for the statement's `SETTINGS`, before anything
     * runs, and those of `run`.
     */
    pub(crate) fn run_with_statement_settings<T>(
        &mut self,
        stmt: &Statement,
        source: &str,
        request: &[Setting],
        run: impl FnOnce(&mut SqlEngine) -> Result<T>,
    ) -> Result<T> {
        let context = self.begin_statement_settings(stmt, source, request)?;
        if self.bypass_replication_guards
            && let Some(io) = coordinator_files::QueryIo::current()
        {
            io.set_suppress_replication(true);
        }
        let mut ran = run(self);
        let deferred = self.rt.query_completion_deferred();
        if let Some(status) = self.rt.query_status() {
            let group = status.recovery_group();
            let journal = self
                .session
                .files()
                .caches()
                .get::<coordinator_files::RecoveryJournal>();
            let complete = ran.is_err() || !deferred;
            if complete {
                if status.recovery_dirty() {
                    if ran.is_ok() {
                        if let Err(error) =
                            journal.commit(self.session.files(), group, status.recovery_sync())
                        {
                            ran = Err(error);
                        }
                    } else {
                        journal.abort(group);
                    }
                }
                status.set_recovery_group(0);
            }
        }
        let wait_lsn = if ran.is_ok()
            && !deferred
            && !coordinator_files::QueryIo::current().is_some_and(|io| io.suppress_replication())
        {
            let mut lsn = coordinator_files::QueryIo::current().map_or(0, |io| io.replicated_lsn());
            if lsn == 0
                && statement_may_write_async(stmt)
                && let Some(sink) =
                    coordinator_replication::ReplicationHookSlot::of(self.session.files()).sink()
            {
                lsn = sink.head_lsn().1;
            }
            lsn
        } else {
            0
        };
        if let Some(log) = self.active_query_log.as_mut() {
            log.snapshot_runtime(&self.rt);
        }
        if let Some(log) = self.batch_log.active_mut() {
            log.snapshot_runtime(&self.rt);
        }
        context.finish(&mut self.rt, &mut self.statement_input);
        if wait_lsn > 0
            && let Some(admin) = self.replication_admin.as_ref().and_then(|a| a.upgrade())
        {
            admin.wait_semi_sync(wait_lsn)?;
        }
        ran
    }

    /** Start process, memory, settings, and input state for one statement. */
    pub(crate) fn begin_statement_settings(
        &mut self,
        stmt: &Statement,
        source: &str,
        request: &[Setting],
    ) -> Result<StatementSettings> {
        let own = statement_own_settings(stmt);
        let session = self.rt.query_settings().clone();
        if !own.is_empty() {
            self.rt
                .set_query_settings(with_settings(session.clone(), own)?);
        }
        self.rt.start_statement_memory();
        let query = process_query(stmt, source);
        let normalized = coordinator_sql::normalized_query_hash(&query)?;
        let settings = self.changed_process_settings(request, own);
        if let Some(log) = self.active_query_log.as_mut() {
            if log.has_log_payload() {
                log.set_query_settings(settings.clone());
            }
        } else if let Some(log) = self.batch_log.active_mut()
            && log.has_log_payload()
        {
            log.set_query_settings(settings.clone());
        }
        if let Err(error) = self.rt.begin_query(
            query,
            normalized,
            coordinator_sql::query_kind(stmt),
            settings,
        ) {
            self.rt.set_query_settings(session);
            return Err(error);
        }
        let thread_guard = self.rt.query_status().map(|status| status.enter_thread());
        if self
            .rt
            .query_status()
            .is_some_and(|status| status.recovery_group() == 0)
        {
            let group = self
                .session
                .files()
                .caches()
                .get::<coordinator_files::RecoveryJournal>()
                .begin();
            if let Some(status) = self.rt.query_status() {
                status.set_recovery_group(group);
            }
        }
        let resources = Arc::new(coordinator_functions::TableFunctionBindResources {
            format_options: self.statement_format_options(),
            spool_root: self.rt.temporary_root(),
            url: coordinator_functions::UrlConfig {
                block_private_networks: self.block_private_url_networks,
                ..Default::default()
            },
            memory: self.rt.memory().clone(),
            check: Some(self.rt.statement_check()),
            object_storage: Some(Arc::clone(&self.object_storage)
                as Arc<dyn coordinator_functions::ObjectStorageProvider>),
            ..Default::default()
        });
        let previous_runtime_input = self
            .rt
            .set_table_function_resources(Some(resources.clone()));
        let previous_input = self.statement_input.replace(resources);
        Ok(StatementSettings {
            session: Some(session),
            restore_session: !own.is_empty(),
            previous_input: Some(previous_input),
            previous_runtime_input: Some(previous_runtime_input),
            _thread: thread_guard,
        })
    }

    pub(crate) fn changed_process_settings(
        &self,
        request: &[Setting],
        own: &[Setting],
    ) -> std::collections::BTreeMap<String, String> {
        let current = self.rt.query_settings();
        let defaults = QuerySettings::default();
        let forced = |name: &str| {
            self.overridden_settings.contains(name)
                || request.iter().any(|s| s.name == name)
                || own.iter().any(|s| s.name == name)
        };
        let mut out = std::collections::BTreeMap::new();
        macro_rules! changed {
            ($name:ident) => {
                if forced(stringify!($name)) || current.$name != defaults.$name {
                    out.insert(stringify!($name).to_owned(), current.$name.to_string());
                }
            };
        }
        changed!(max_workers);
        changed!(max_query_memory);
        changed!(max_query_time);
        changed!(max_sort_memory);
        changed!(max_group_by_memory);
        changed!(merge_min_rows_per_task);
        changed!(wait_for_mutations);
        changed!(wait_for_deletes);
        changed!(wait_for_alter);
        changed!(hnsw_candidate_list_size_for_search);
        changed!(vector_search_index_fetch_multiplier);
        changed!(max_limit_for_vector_search_queries);
        if forced("vector_search_filter_strategy")
            || current.vector_search_filter_strategy != defaults.vector_search_filter_strategy
        {
            out.insert(
                "vector_search_filter_strategy".to_owned(),
                current.vector_search_filter_strategy.name().to_owned(),
            );
        }
        changed!(distributed_search_oversample);
        changed!(bm25_global_idf);
        changed!(distributed_search_two_phase);
        changed!(system_events_show_zero_values);
        changed!(allow_unfiltered_mutations);
        changed!(enable_cbo);
        changed!(enable_join_reordering);
        changed!(enable_runtime_bloom_filters);
        changed!(runtime_filter_max_bytes);
        changed!(async_insert);
        changed!(wait_for_async_insert);
        changed!(wait_for_async_insert_timeout);
        changed!(async_insert_max_data_size);
        changed!(async_insert_busy_timeout_ms);
        changed!(async_insert_stale_timeout_ms);
        macro_rules! changed_format {
            ($name:ident) => {
                if forced(stringify!($name))
                    || current.format_options.$name != defaults.format_options.$name
                {
                    out.insert(
                        stringify!($name).to_owned(),
                        current.format_options.$name.to_string(),
                    );
                }
            };
        }
        changed_format!(regexp_pattern);
        changed_format!(regexp_value_format);
        changed_format!(regexp_skip_unmatched_lines);
        changed_format!(protobuf_schema);
        changed_format!(protobuf_schema_directory);
        changed_format!(protobuf_generate_schema);
        changed_format!(messagepack_columns_per_row);
        changed_format!(messagepack_uuid_format);
        changed_format!(arrow_compression);
        changed_format!(parquet_compression);
        changed_format!(parquet_rows_per_group);
        changed_format!(parquet_bytes_per_group);
        changed_format!(max_input_temp_file_bytes);
        changed_format!(xlsx_sheet);
        changed_format!(xlsx_range);
        changed_format!(xlsx_header);
        changed_format!(xlsx_skip_empty_rows);
        changed_format!(chart_kind);
        changed_format!(chart_render);
        changed_format!(chart_x_column);
        changed_format!(chart_y_columns);
        changed_format!(chart_series_column);
        changed_format!(chart_value_columns);
        changed_format!(chart_heading);
        changed_format!(chart_text_cols);
        changed_format!(chart_text_rows);
        changed_format!(chart_svg_width);
        changed_format!(chart_svg_height);
        changed_format!(chart_bins);
        changed_format!(max_chart_rows);
        changed_format!(chart_color);
        if let Some(ref mode) = current.distributed_execution_mode
            && (forced("distributed_execution_mode")
                || current.distributed_execution_mode != defaults.distributed_execution_mode)
        {
            out.insert("distributed_execution_mode".to_owned(), mode.clone());
        }
        if let Some(ref mode) = current.distributed_join_mode
            && (forced("distributed_join_mode")
                || current.distributed_join_mode != defaults.distributed_join_mode)
        {
            out.insert("distributed_join_mode".to_owned(), mode.clone());
        }
        if let Some(ref mode) = current.distributed_group_by_mode
            && (forced("distributed_group_by_mode")
                || current.distributed_group_by_mode != defaults.distributed_group_by_mode)
        {
            out.insert("distributed_group_by_mode".to_owned(), mode.clone());
        }
        if let Some(ref codec) = current.cluster_compression
            && (forced("cluster_compression")
                || current.cluster_compression != defaults.cluster_compression)
        {
            out.insert("cluster_compression".to_owned(), codec.clone());
        }
        if let Some(bytes) = current.shuffle_broadcast_threshold_bytes
            && (forced("shuffle_broadcast_threshold_bytes")
                || current.shuffle_broadcast_threshold_bytes
                    != defaults.shuffle_broadcast_threshold_bytes)
        {
            out.insert(
                "shuffle_broadcast_threshold_bytes".to_owned(),
                bytes.to_string(),
            );
        }
        out
    }
}

fn statement_may_write_async(stmt: &Statement) -> bool {
    if let Statement::Explain {
        options,
        statement: inner,
    } = stmt
    {
        return options.analyze && statement_may_write_async(inner);
    }
    matches!(
        stmt,
        Statement::Insert(_)
            | Statement::Update(_)
            | Statement::Delete(_)
            | Statement::Merge(_)
            | Statement::Truncate { .. }
            | Statement::AlterTable(_)
            | Statement::CreateDatabase(_)
            | Statement::DropDatabase(_)
            | Statement::CreateTable(_)
            | Statement::CreateView(_)
            | Statement::CreateMaterializedView(_)
            | Statement::RefreshMaterializedView(_)
            | Statement::CreateDictionary(_)
            | Statement::CreateFunction(_)
            | Statement::CreateSequence(_)
            | Statement::AlterSequence(_)
            | Statement::CreateIndex(_)
            | Statement::Drop(_)
            | Statement::RenameTable { .. }
            | Statement::Commit
    )
}

/** Runtime state owned by one active statement, including a streamed statement. */
pub(crate) struct StatementSettings {
    session: Option<QuerySettings>,
    restore_session: bool,
    previous_input: Option<Option<Arc<coordinator_functions::TableFunctionBindResources>>>,
    previous_runtime_input: Option<Option<Arc<coordinator_functions::TableFunctionBindResources>>>,
    _thread: Option<coordinator_system::QueryThreadGuard>,
}

impl StatementSettings {
    /** Close automatic process registration and restore the state borrowed during execution. */
    pub(crate) fn finish(
        mut self,
        rt: &mut Runtime,
        statement_input: &mut Option<Arc<coordinator_functions::TableFunctionBindResources>>,
    ) {
        rt.finish_automatic_query();
        *statement_input = self
            .previous_input
            .take()
            .expect("statement settings finish once");
        rt.set_table_function_resources(
            self.previous_runtime_input
                .take()
                .expect("statement settings finish once"),
        );
        if self.restore_session {
            rt.set_query_settings(
                self.session
                    .take()
                    .expect("statement session settings finish once"),
            );
        }
    }
}

/** The statement text shown in the process list, without an inline VALUES payload. */
pub(crate) fn process_query(stmt: &Statement, source: &str) -> String {
    if matches!(
        stmt,
        Statement::Insert(insert)
            if matches!(insert.source, coordinator_sql::InsertSource::Values(_))
    ) && let Ok(tokens) = coordinator_sql::tokenize(source)
        && let Some(values) = tokens.iter().find(|token| {
            matches!(
                token.kind,
                coordinator_sql::TokenKind::Keyword(coordinator_sql::Keyword::Values)
            )
        })
    {
        return source[..values.end].to_owned();
    }
    source.to_owned()
}

/**
 * `base` with `settings` applied in order.
 *
 * # Errors
 *
 * * `UNKNOWN_SETTING` `unknown setting <name>` - no query setting has the name (names
 *   are case-sensitive, as the engine's are).
 * * `INVALID_SETTING_VALUE` `setting <name> takes <what>, not <value>` - the value is not
 *   one the setting takes: `max_workers` and `max_query_memory` take an integer from 0,
 *   `merge_min_rows_per_task` an integer from 1.
 *
 * # Examples
 *
 * ```ignore
 * let base = QuerySettings::default();
 * let set = with_settings(base, &parse_settings("max_workers = 2"))?;
 * assert_eq!(set.max_workers, 2);
 * ```
 */
pub(crate) fn with_settings(base: QuerySettings, settings: &[Setting]) -> Result<QuerySettings> {
    let mut out = base;
    for setting in settings {
        if !is_query_setting(&setting.name) {
            return Err(Error::new(
                ErrorCode::UnknownSetting,
                format!("unknown setting {}", setting.name),
            ));
        }
        if apply_format_setting(&mut out.format_options, setting)? {
            continue;
        }
        if setting.name == "system_events_show_zero_values" {
            out.system_events_show_zero_values = boolean(setting)?;
            continue;
        }
        if setting.name == "allow_unfiltered_mutations" {
            out.allow_unfiltered_mutations = boolean(setting)?;
            continue;
        }
        if setting.name == "enable_cbo" {
            out.enable_cbo = boolean(setting)?;
            continue;
        }
        if setting.name == "enable_join_reordering" {
            out.enable_join_reordering = boolean(setting)?;
            continue;
        }
        if setting.name == "enable_runtime_bloom_filters" {
            out.enable_runtime_bloom_filters = boolean(setting)?;
            continue;
        }
        if setting.name == "async_insert" {
            out.async_insert = boolean(setting)?;
            continue;
        }
        if setting.name == "wait_for_async_insert" {
            out.wait_for_async_insert = boolean(setting)?;
            continue;
        }
        if setting.name == "bm25_global_idf" {
            out.bm25_global_idf = boolean(setting)?;
            continue;
        }
        if setting.name == "distributed_search_two_phase" {
            out.distributed_search_two_phase = boolean(setting)?;
            continue;
        }
        if setting.name == "vector_search_index_fetch_multiplier" {
            out.vector_search_index_fetch_multiplier = finite_float(setting, 1.0, 1000.0)?;
            continue;
        }
        if setting.name == "vector_search_filter_strategy" {
            out.vector_search_filter_strategy = VectorFilterStrategy::from_name(text(setting)?)
                .ok_or_else(|| enum_error(setting, &["auto", "prefilter", "postfilter"]))?;
            continue;
        }
        if setting.name == "distributed_execution_mode" {
            let val = text(setting)?;
            if !["auto", "dag", "coordinator"].contains(&val) {
                return Err(enum_error(setting, &["auto", "dag", "coordinator"]));
            }
            out.distributed_execution_mode = Some(val.to_owned());
            continue;
        }
        if setting.name == "distributed_join_mode" {
            let val = text(setting)?;
            if !["auto", "shuffle", "broadcast", "coordinator"].contains(&val) {
                return Err(enum_error(
                    setting,
                    &["auto", "shuffle", "broadcast", "coordinator"],
                ));
            }
            out.distributed_join_mode = Some(val.to_owned());
            continue;
        }
        if setting.name == "distributed_group_by_mode" {
            let val = text(setting)?;
            if !["auto", "shuffle", "scatter", "coordinator"].contains(&val) {
                return Err(enum_error(
                    setting,
                    &["auto", "shuffle", "scatter", "coordinator"],
                ));
            }
            out.distributed_group_by_mode = Some(val.to_owned());
            continue;
        }
        if setting.name == "cluster_compression" {
            let val = text(setting)?;
            if !["lz4", "zstd", "none"].contains(&val) {
                return Err(enum_error(setting, &["lz4", "zstd", "none"]));
            }
            out.cluster_compression = Some(val.to_owned());
            continue;
        }
        let QuerySettingKind::Integer { minimum } = query_setting(&setting.name).kind else {
            unreachable!("non-format settings are integers")
        };
        let value = integer(setting, minimum)?;
        match setting.name.as_str() {
            "max_workers" => out.max_workers = value,
            "max_query_memory" => out.max_query_memory = value,
            "max_query_time" => out.max_query_time = value,
            "max_sort_memory" => out.max_sort_memory = value,
            "max_group_by_memory" => out.max_group_by_memory = value,
            "merge_min_rows_per_task" => out.merge_min_rows_per_task = value,
            "wait_for_mutations" => out.wait_for_mutations = value,
            "wait_for_deletes" => out.wait_for_deletes = value,
            "wait_for_alter" => out.wait_for_alter = value,
            "hnsw_candidate_list_size_for_search" => {
                out.hnsw_candidate_list_size_for_search = value
            }
            "shuffle_broadcast_threshold_bytes" => {
                out.shuffle_broadcast_threshold_bytes = Some(value)
            }
            "max_limit_for_vector_search_queries" => {
                out.max_limit_for_vector_search_queries = value
            }
            "distributed_search_oversample" => {
                if value > MAX_DISTRIBUTED_SEARCH_OVERSAMPLE {
                    return Err(Error::new(
                        ErrorCode::InvalidSettingValue,
                        format!(
                            "setting distributed_search_oversample takes an integer from 1 to {MAX_DISTRIBUTED_SEARCH_OVERSAMPLE}, not {}",
                            setting.value.sql()
                        ),
                    ));
                }
                out.distributed_search_oversample = value;
            }
            "runtime_filter_max_bytes" => out.runtime_filter_max_bytes = value,
            "wait_for_async_insert_timeout" => out.wait_for_async_insert_timeout = value,
            "async_insert_max_data_size" => out.async_insert_max_data_size = value,
            "async_insert_busy_timeout_ms" => out.async_insert_busy_timeout_ms = value,
            "async_insert_stale_timeout_ms" => out.async_insert_stale_timeout_ms = value,
            _ => unreachable!("descriptor and QuerySettings field lists diverged"),
        }
    }
    Ok(out)
}

fn query_setting(name: &str) -> &'static QuerySettingDescriptor {
    QUERY_SETTINGS
        .iter()
        .find(|setting| setting.name == name)
        .expect("setting availability was checked")
}

/** Apply recognized format settings over `base`; other query settings are left alone. */
pub fn format_options_with_settings(
    base: &FormatOptions,
    settings: &[Setting],
) -> Result<FormatOptions> {
    let mut out = base.clone();
    for setting in settings {
        apply_format_setting(&mut out, setting)?;
    }
    Ok(out)
}

fn apply_format_setting(options: &mut FormatOptions, setting: &Setting) -> Result<bool> {
    match setting.name.as_str() {
        "regexp_pattern" => options.regexp_pattern = text(setting)?.to_owned(),
        "regexp_value_format" => {
            options.regexp_value_format = RegexpValueFormat::from_name(text(setting)?)
                .ok_or_else(|| enum_error(setting, RegexpValueFormat::NAMES))?;
        }
        "regexp_skip_unmatched_lines" => options.regexp_skip_unmatched_lines = boolean(setting)?,
        "protobuf_schema" => options.protobuf_schema = text(setting)?.to_owned(),
        "protobuf_schema_directory" => {
            options.protobuf_schema_directory = text(setting)?.to_owned()
        }
        "protobuf_generate_schema" => options.protobuf_generate_schema = boolean(setting)?,
        "messagepack_columns_per_row" => options.messagepack_columns_per_row = integer(setting, 0)?,
        "messagepack_uuid_format" => {
            options.messagepack_uuid_format = MessagePackUuidFormat::from_name(text(setting)?)
                .ok_or_else(|| enum_error(setting, MessagePackUuidFormat::NAMES))?;
        }
        "arrow_compression" => {
            options.arrow_compression = ArrowCompression::from_name(text(setting)?)
                .ok_or_else(|| enum_error(setting, ArrowCompression::NAMES))?;
        }
        "parquet_compression" => {
            options.parquet_compression = ParquetCompression::from_name(text(setting)?)
                .ok_or_else(|| enum_error(setting, ParquetCompression::NAMES))?;
        }
        "parquet_rows_per_group" => options.parquet_rows_per_group = integer(setting, 1)?,
        "parquet_bytes_per_group" => options.parquet_bytes_per_group = integer(setting, 1)?,
        "max_input_temp_file_bytes" => options.max_input_temp_file_bytes = integer(setting, 0)?,
        "xlsx_sheet" => options.xlsx_sheet = text(setting)?.to_owned(),
        "xlsx_range" => options.xlsx_range = text(setting)?.to_owned(),
        "xlsx_header" => options.xlsx_header = boolean(setting)?,
        "xlsx_skip_empty_rows" => options.xlsx_skip_empty_rows = boolean(setting)?,
        "chart_kind" => {
            options.chart_kind = ChartKind::from_name(text(setting)?)
                .ok_or_else(|| enum_error(setting, ChartKind::NAMES))?;
        }
        "chart_render" => {
            options.chart_render = ChartRender::from_name(text(setting)?)
                .ok_or_else(|| enum_error(setting, ChartRender::NAMES))?;
        }
        "chart_x_column" => options.chart_x_column = text(setting)?.to_owned(),
        "chart_y_columns" => options.chart_y_columns = text(setting)?.to_owned(),
        "chart_series_column" => options.chart_series_column = text(setting)?.to_owned(),
        "chart_value_columns" => options.chart_value_columns = text(setting)?.to_owned(),
        "chart_heading" => options.chart_heading = text(setting)?.to_owned(),
        "chart_text_cols" => options.chart_text_cols = integer(setting, 0)?,
        "chart_text_rows" => options.chart_text_rows = integer(setting, 0)?,
        "chart_svg_width" => options.chart_svg_width = integer(setting, 0)?,
        "chart_svg_height" => options.chart_svg_height = integer(setting, 0)?,
        "chart_bins" => options.chart_bins = integer(setting, 0)?,
        "max_chart_rows" => options.max_chart_rows = integer(setting, 0)?,
        "chart_color" => {
            options.chart_color = ChartColor::from_name(text(setting)?)
                .ok_or_else(|| enum_error(setting, ChartColor::NAMES))?;
        }
        _ => return Ok(false),
    }
    Ok(true)
}

fn boolean(setting: &Setting) -> Result<bool> {
    match &setting.value {
        Literal::True => Ok(true),
        Literal::False => Ok(false),
        Literal::Number(number) if number.value == NumberValue::UInt64(0) => Ok(false),
        Literal::Number(number) if number.value == NumberValue::UInt64(1) => Ok(true),
        _ => Err(Error::new(
            ErrorCode::InvalidSettingValue,
            format!(
                "setting {} takes 0 or 1, not {}",
                setting.name,
                setting.value.sql()
            ),
        )),
    }
}

fn text(setting: &Setting) -> Result<&str> {
    if let Literal::Text(text) = &setting.value {
        return Ok(text);
    }
    Err(Error::new(
        ErrorCode::InvalidSettingValue,
        format!(
            "setting {} takes a string, not {}",
            setting.name,
            setting.value.sql()
        ),
    ))
}

fn enum_error(setting: &Setting, names: &[&str]) -> Error {
    Error::new(
        ErrorCode::InvalidSettingValue,
        format!(
            "setting {} takes one of {}, not {}",
            setting.name,
            names.join(", "),
            setting.value.sql()
        ),
    )
}

fn finite_float(setting: &Setting, minimum: f64, maximum: f64) -> Result<f64> {
    let value = match &setting.value {
        Literal::Number(number) => match number.value {
            NumberValue::UInt64(value) => value as f64,
            NumberValue::Int64(value) => value as f64,
            NumberValue::Float64(value) => value,
        },
        _ => f64::NAN,
    };
    if value.is_finite() && value >= minimum && value <= maximum {
        return Ok(value);
    }
    Err(Error::new(
        ErrorCode::InvalidSettingValue,
        format!(
            "setting {} takes a finite number from {minimum} to {maximum}, not {}",
            setting.name,
            setting.value.sql()
        ),
    ))
}

/** The value of `setting`, an integer from `min`, or `INVALID_SETTING_VALUE`. */
fn integer(setting: &Setting, min: u64) -> Result<u64> {
    if let Literal::Number(n) = &setting.value
        && let NumberValue::UInt64(v) = n.value
        && v >= min
    {
        return Ok(v);
    }
    Err(Error::new(
        ErrorCode::InvalidSettingValue,
        format!(
            "setting {} takes an integer from {min}, not {}",
            setting.name,
            setting.value.sql()
        ),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_exec::DEFAULT_MERGE_MIN_ROWS_PER_TASK;

    /** The settings of `SET <list>` over `base`. */
    fn set(base: QuerySettings, list: &str) -> Result<QuerySettings> {
        let ast = coordinator_sql::parse(&format!("SET {list}")).expect("parses");
        let Statement::Set(settings) = &ast.statements[0] else {
            panic!("{list}")
        };
        with_settings(base, settings)
    }

    #[test]
    fn settings_apply_in_order_over_the_base() {
        let base = QuerySettings {
            max_workers: 3,
            ..QuerySettings::default()
        };
        let out = set(
            base.clone(),
            "max_query_memory = 1000, max_workers = 2, max_workers = 5",
        )
        .unwrap();
        assert_eq!(
            out.max_workers, 5,
            "a name given twice keeps its last value"
        );
        assert_eq!(out.max_query_memory, 1000);
        assert_eq!(out.merge_min_rows_per_task, DEFAULT_MERGE_MIN_ROWS_PER_TASK);
        let out = set(
            base,
            "max_workers = 0, max_query_memory = 0, merge_min_rows_per_task = 1",
        )
        .unwrap();
        assert_eq!(
            (
                out.max_workers,
                out.max_query_memory,
                out.merge_min_rows_per_task
            ),
            (0, 0, 1)
        );
    }

    #[test]
    fn request_settings_do_not_leak_into_a_set_statement() {
        let mut db = SqlEngine::open_in_memory().unwrap();
        let request = parse_query_setting("max_workers", "1").unwrap();
        db.run_program_with_settings("SET max_query_memory = 100", &[request])
            .unwrap();
        let settings = db.rt.query_settings();
        assert_eq!(settings.max_workers, 0);
        assert_eq!(settings.max_query_memory, 100);
        let request = parse_query_setting("max_workers", "2").unwrap();
        db.run_program_with_settings("SET max_workers = 4; SELECT 1", &[request])
            .unwrap();
        assert_eq!(db.rt.query_settings().max_workers, 4);
    }

    #[test]
    fn an_unknown_name_or_a_bad_value_is_refused() {
        let base = QuerySettings::default();
        for (list, code, message) in [
            (
                "max_threadz = 1",
                ErrorCode::UnknownSetting,
                "unknown setting max_threadz",
            ),
            (
                "Max_Workers = 1",
                ErrorCode::UnknownSetting,
                "unknown setting Max_Workers",
            ),
            (
                "max_workers = -1",
                ErrorCode::InvalidSettingValue,
                "setting max_workers takes an integer from 0, not -1",
            ),
            (
                "max_workers = 1.5",
                ErrorCode::InvalidSettingValue,
                "setting max_workers takes an integer from 0, not 1.5",
            ),
            (
                "max_query_memory = 'x'",
                ErrorCode::InvalidSettingValue,
                "setting max_query_memory takes an integer from 0, not 'x'",
            ),
            (
                "max_query_memory = NULL",
                ErrorCode::InvalidSettingValue,
                "setting max_query_memory takes an integer from 0, not NULL",
            ),
            (
                "merge_min_rows_per_task = 0",
                ErrorCode::InvalidSettingValue,
                "setting merge_min_rows_per_task takes an integer from 1, not 0",
            ),
            // The first wrong setting is the one reported, whatever came before it.
            (
                "max_workers = 2, nope = 1, max_workers = -1",
                ErrorCode::UnknownSetting,
                "unknown setting nope",
            ),
        ] {
            let err = set(base.clone(), list).unwrap_err();
            assert_eq!((err.error_code(), err.message()), (code, message), "{list}");
        }
    }

    #[test]
    fn old_query_setting_names_are_rejected() {
        for old in [
            "regexp_escaping",
            "regexp_skip_unmatched",
            "format_schema",
            "format_schema_path",
            "protobuf_auto_schema",
            "msgpack_columns",
            "msgpack_uuid",
            "parquet_row_group_rows",
            "parquet_row_group_bytes",
            "max_input_spool_bytes",
            "max_threads",
            "max_memory_usage",
            "max_execution_time",
            "max_bytes_before_external_sort",
            "max_bytes_before_external_group_by",
            "merge_tree_min_rows_for_concurrent_read",
            "mutations_sync",
            "lightweight_deletes_sync",
            "alter_sync",
        ] {
            let list = format!("{old} = 1");
            let error = set(QuerySettings::default(), &list).unwrap_err();
            assert_eq!(error.error_code(), ErrorCode::UnknownSetting);
            assert!(error.message().contains(old), "{error}");
            assert_eq!(
                parse_query_setting(old, "1").unwrap_err().error_code(),
                ErrorCode::UnknownSetting
            );
        }
    }

    #[test]
    fn wait_settings_keep_their_defaults_and_integer_domain() {
        let defaults = QuerySettings::default();
        assert_eq!(defaults.wait_for_mutations, 0);
        assert_eq!(defaults.wait_for_deletes, 2);
        assert_eq!(defaults.wait_for_alter, 1);
        let changed = set(
            defaults,
            "wait_for_mutations = 2, wait_for_deletes = 3, wait_for_alter = 7",
        )
        .unwrap();
        assert_eq!(changed.wait_for_mutations, 2);
        assert_eq!(changed.wait_for_deletes, 3);
        assert_eq!(changed.wait_for_alter, 7);
    }

    #[test]
    fn zero_event_values_are_a_boolean_query_setting() {
        assert!(!QuerySettings::default().system_events_show_zero_values);
        let changed = set(
            QuerySettings::default(),
            "system_events_show_zero_values = true",
        )
        .unwrap();
        assert!(changed.system_events_show_zero_values);
        let changed = set(changed, "system_events_show_zero_values = 0").unwrap();
        assert!(!changed.system_events_show_zero_values);
        assert!(parse_query_setting("system_events_show_zero_values", "1").is_ok());
        for invalid in ["2", "NULL", "'true'"] {
            assert_eq!(
                set(
                    QuerySettings::default(),
                    &format!("system_events_show_zero_values = {invalid}"),
                )
                .unwrap_err()
                .error_code(),
                ErrorCode::InvalidSettingValue
            );
        }
    }

    #[test]
    fn format_settings_are_typed_and_override_only_their_own_values() {
        let base = set(
            QuerySettings::default(),
            "regexp_pattern = 'old', messagepack_columns_per_row = 2, max_workers = 3",
        )
        .unwrap();
        let changed = set(
            base,
            "regexp_pattern = 'new', regexp_value_format = 'Escaped', \
             regexp_skip_unmatched_lines = true, protobuf_schema = 'event:Event', \
             protobuf_schema_directory = 'schemas', protobuf_generate_schema = false, \
             messagepack_uuid_format = 'STRING', arrow_compression = 'none', \
             parquet_compression = 'gzip', parquet_rows_per_group = 10, \
             parquet_bytes_per_group = 20, max_input_temp_file_bytes = 30",
        )
        .unwrap();
        let options = changed.format_options;
        assert_eq!(options.regexp_pattern, "new");
        assert_eq!(options.regexp_value_format, RegexpValueFormat::Escaped);
        assert!(options.regexp_skip_unmatched_lines);
        assert_eq!(options.protobuf_schema, "event:Event");
        assert_eq!(options.protobuf_schema_directory, "schemas");
        assert!(!options.protobuf_generate_schema);
        assert_eq!(options.messagepack_columns_per_row, 2);
        assert_eq!(
            options.messagepack_uuid_format,
            MessagePackUuidFormat::String
        );
        assert_eq!(options.arrow_compression, ArrowCompression::None);
        assert_eq!(options.parquet_compression, ParquetCompression::Gzip);
        assert_eq!(options.parquet_rows_per_group, 10);
        assert_eq!(options.parquet_bytes_per_group, 20);
        assert_eq!(options.max_input_temp_file_bytes, 30);
        assert_eq!(changed.max_workers, 3);
    }

    #[test]
    fn format_setting_errors_name_their_typed_domain() {
        for (list, domain) in [
            ("regexp_skip_unmatched_lines = 2", "0 or 1"),
            ("regexp_pattern = 1", "a string"),
            ("regexp_value_format = 'bad'", "one of"),
            ("messagepack_uuid_format = 'bad'", "one of"),
            ("arrow_compression = 'gzip'", "one of"),
            ("parquet_compression = 'snappy'", "one of"),
            ("parquet_rows_per_group = 0", "an integer from 1"),
            ("parquet_bytes_per_group = 0", "an integer from 1"),
            ("max_input_temp_file_bytes = -1", "an integer from 0"),
        ] {
            let error = set(QuerySettings::default(), list).unwrap_err();
            assert_eq!(error.error_code(), ErrorCode::InvalidSettingValue, "{list}");
            assert!(error.message().contains(domain), "{list}: {error}");
        }
    }

    #[test]
    fn command_line_format_settings_share_sql_validation() {
        for (name, value) in [
            ("regexp_pattern", "id: (.*)"),
            ("regexp_value_format", "Raw"),
            ("regexp_skip_unmatched_lines", "1"),
            ("messagepack_uuid_format", "EXT"),
            ("arrow_compression", "lz4_frame"),
            ("parquet_compression", "zstd"),
            ("max_input_temp_file_bytes", "1024"),
        ] {
            let setting = parse_query_setting(name, value).unwrap();
            let mut options = FormatOptions::default();
            assert!(
                apply_format_setting(&mut options, &setting).unwrap(),
                "{name}"
            );
        }
        for (name, value) in [
            ("regexp_skip_unmatched_lines", "true"),
            ("regexp_value_format", "bad"),
            ("parquet_rows_per_group", "0"),
        ] {
            assert_eq!(
                parse_query_setting(name, value).unwrap_err().error_code(),
                ErrorCode::InvalidSettingValue
            );
        }
    }

    #[test]
    fn async_insert_settings_validate_defaults_and_bounds() {
        let defaults = QuerySettings::default();
        assert!(!defaults.async_insert);
        assert!(defaults.wait_for_async_insert);
        assert_eq!(defaults.wait_for_async_insert_timeout, 120);
        assert_eq!(defaults.async_insert_max_data_size, 10 * 1024 * 1024);
        assert_eq!(defaults.async_insert_busy_timeout_ms, 200);
        assert_eq!(defaults.async_insert_stale_timeout_ms, 0);

        let changed = set(
            defaults,
            "async_insert = 1, wait_for_async_insert = false, wait_for_async_insert_timeout = 30, \
             async_insert_max_data_size = 65536, async_insert_busy_timeout_ms = 500, \
             async_insert_stale_timeout_ms = 50",
        )
        .unwrap();
        assert!(changed.async_insert);
        assert!(!changed.wait_for_async_insert);
        assert_eq!(changed.wait_for_async_insert_timeout, 30);
        assert_eq!(changed.async_insert_max_data_size, 65_536);
        assert_eq!(changed.async_insert_busy_timeout_ms, 500);
        assert_eq!(changed.async_insert_stale_timeout_ms, 50);

        for invalid in [
            "async_insert = 2",
            "wait_for_async_insert = 'yes'",
            "wait_for_async_insert_timeout = -1",
            "async_insert_max_data_size = 0",
            "async_insert_busy_timeout_ms = -5",
            "async_insert_stale_timeout_ms = 'fast'",
        ] {
            assert_eq!(
                set(QuerySettings::default(), invalid)
                    .unwrap_err()
                    .error_code(),
                ErrorCode::InvalidSettingValue,
                "{invalid}"
            );
        }

        // Strict CLI parser accepts 0/1 for booleans and enforces bounds for all 6 settings.
        for (name, value) in [
            ("async_insert", "1"),
            ("wait_for_async_insert", "0"),
            ("wait_for_async_insert_timeout", "45"),
            ("async_insert_max_data_size", "4096"),
            ("async_insert_busy_timeout_ms", "100"),
            ("async_insert_stale_timeout_ms", "25"),
        ] {
            assert!(is_query_setting(name), "{name}");
            let parsed = parse_query_setting(name, value).unwrap();
            assert_eq!(parsed.name, name);
        }
        for (name, bad) in [
            ("async_insert", "true"),
            ("wait_for_async_insert", "false"),
            ("wait_for_async_insert_timeout", "-1"),
            ("async_insert_max_data_size", "0"),
            ("async_insert_busy_timeout_ms", "-5"),
            ("async_insert_stale_timeout_ms", "fast"),
        ] {
            assert_eq!(
                parse_query_setting(name, bad).unwrap_err().error_code(),
                ErrorCode::InvalidSettingValue,
                "{name}={bad}"
            );
        }

        // HTTP parser accepts both 0/1 and true/false for boolean settings.
        let s1 = parse_query_setting_http("async_insert", "true").unwrap();
        let s2 = parse_query_setting_http("wait_for_async_insert", "FALSE").unwrap();
        let s3 = parse_query_setting_http("async_insert_busy_timeout_ms", "75").unwrap();
        let applied = with_settings(QuerySettings::default(), &[s1, s2, s3]).unwrap();
        assert!(applied.async_insert);
        assert!(!applied.wait_for_async_insert);
        assert_eq!(applied.async_insert_busy_timeout_ms, 75);
        assert_eq!(
            parse_query_setting_http("async_insert", "2")
                .unwrap_err()
                .error_code(),
            ErrorCode::InvalidSettingValue
        );
    }

    #[test]
    fn async_insert_settings_tracked_in_changed_process_settings_and_scoped_per_insert() {
        let mut db = SqlEngine::open_in_memory().unwrap();
        // Default session reports no changed async_insert settings.
        let initial = db.changed_process_settings(&[], &[]);
        for name in [
            "async_insert",
            "wait_for_async_insert",
            "wait_for_async_insert_timeout",
            "async_insert_max_data_size",
            "async_insert_busy_timeout_ms",
            "async_insert_stale_timeout_ms",
        ] {
            assert!(!initial.contains_key(name), "unexpected default key {name}");
        }

        // Session SET tracks all 6 modified settings in changed_process_settings.
        db.run_program(
            "SET async_insert = 1, wait_for_async_insert = 0, wait_for_async_insert_timeout = 15, \
             async_insert_max_data_size = 8192, async_insert_busy_timeout_ms = 50, \
             async_insert_stale_timeout_ms = 10",
        )
        .unwrap();
        let changed = db.changed_process_settings(&[], &[]);
        assert_eq!(
            changed.get("async_insert").map(String::as_str),
            Some("true")
        );
        assert_eq!(
            changed.get("wait_for_async_insert").map(String::as_str),
            Some("false")
        );
        assert_eq!(
            changed
                .get("wait_for_async_insert_timeout")
                .map(String::as_str),
            Some("15")
        );
        assert_eq!(
            changed
                .get("async_insert_max_data_size")
                .map(String::as_str),
            Some("8192")
        );
        assert_eq!(
            changed
                .get("async_insert_busy_timeout_ms")
                .map(String::as_str),
            Some("50")
        );
        assert_eq!(
            changed
                .get("async_insert_stale_timeout_ms")
                .map(String::as_str),
            Some("10")
        );

        // Statement-level INSERT ... SETTINGS overrides only for that statement and restores session.
        db.run_program("SET async_insert = 0, wait_for_async_insert = 1")
            .unwrap();
        db.run_program("CREATE TABLE sc (id UInt64) ENGINE = MemoryStore")
            .unwrap();
        db.run_program(
            "INSERT INTO sc SETTINGS async_insert = 1, wait_for_async_insert = 1, async_insert_busy_timeout_ms = 20 VALUES (1)",
        )
        .unwrap();
        assert!(!db.rt.query_settings().async_insert);
        assert!(db.rt.query_settings().wait_for_async_insert);
        assert_eq!(db.rt.query_settings().async_insert_busy_timeout_ms, 50);
    }

    #[test]
    fn chart_format_settings_validate_defaults_values_cli_and_errors() {
        let changed = set(
            QuerySettings::default(),
            "chart_kind = 'Line', chart_render = 'SVG', chart_x_column = 'ts', \
             chart_y_columns = 'p50,p99', chart_series_column = 'region', \
             chart_value_columns = 'hits', chart_heading = 'Latency', \
             chart_text_cols = 120, chart_text_rows = 30, chart_svg_width = 1024, \
             chart_svg_height = 512, chart_bins = 24, max_chart_rows = 0, \
             chart_color = 'Off'",
        )
        .unwrap();
        let options = &changed.format_options;
        assert_eq!(options.chart_kind, ChartKind::Line);
        assert_eq!(options.chart_render, ChartRender::Svg);
        assert_eq!(options.chart_x_column, "ts");
        assert_eq!(options.chart_y_columns, "p50,p99");
        assert_eq!(options.chart_series_column, "region");
        assert_eq!(options.chart_value_columns, "hits");
        assert_eq!(options.chart_heading, "Latency");
        assert_eq!(options.chart_text_cols, 120);
        assert_eq!(options.chart_text_rows, 30);
        assert_eq!(options.chart_svg_width, 1024);
        assert_eq!(options.chart_svg_height, 512);
        assert_eq!(options.chart_bins, 24);
        assert_eq!(options.max_chart_rows, 0);
        assert_eq!(options.chart_color, ChartColor::Off);

        for (kind_name, expected_kind) in [
            ("area", ChartKind::Area),
            ("stacked_bar", ChartKind::StackedBar),
            ("stacked_area", ChartKind::StackedArea),
            ("step", ChartKind::Step),
            ("histogram", ChartKind::Histogram),
            ("boxplot", ChartKind::Boxplot),
            ("candlestick", ChartKind::Candlestick),
            ("bubble", ChartKind::Bubble),
            ("pie", ChartKind::Pie),
            ("donut", ChartKind::Donut),
            ("sparkline", ChartKind::Sparkline),
        ] {
            let updated = set(
                QuerySettings::default(),
                &format!("chart_kind = '{kind_name}'"),
            )
            .unwrap();
            assert_eq!(updated.format_options.chart_kind, expected_kind);
        }

        for (list, domain) in [
            ("chart_kind = 'radar'", "one of"),
            ("chart_render = 'png'", "one of"),
            ("chart_color = 'always'", "one of"),
            ("chart_x_column = 1", "a string"),
            ("chart_y_columns = 1", "a string"),
            ("chart_series_column = 1", "a string"),
            ("chart_value_columns = 1", "a string"),
            ("chart_heading = 1", "a string"),
            ("chart_text_cols = -1", "an integer from 0"),
            ("chart_text_rows = -1", "an integer from 0"),
            ("chart_svg_width = -1", "an integer from 0"),
            ("chart_svg_height = -1", "an integer from 0"),
            ("chart_bins = -1", "an integer from 0"),
            ("max_chart_rows = -1", "an integer from 0"),
        ] {
            let error = set(QuerySettings::default(), list).unwrap_err();
            assert_eq!(error.error_code(), ErrorCode::InvalidSettingValue, "{list}");
            assert!(error.message().contains(domain), "{list}: {error}");
        }

        for (name, value) in [
            ("chart_kind", "heatmap"),
            ("chart_kind", "candlestick"),
            ("chart_kind", "stacked_bar"),
            ("chart_kind", "sparkline"),
            ("chart_render", "text"),
            ("chart_x_column", "day"),
            ("chart_y_columns", "total"),
            ("chart_series_column", "group"),
            ("chart_value_columns", "val"),
            ("chart_heading", "Daily Totals"),
            ("chart_text_cols", "80"),
            ("chart_text_rows", "24"),
            ("chart_svg_width", "800"),
            ("chart_svg_height", "400"),
            ("chart_bins", "16"),
            ("max_chart_rows", "50000"),
            ("chart_color", "on"),
        ] {
            assert!(is_query_setting(name), "{name}");
            let setting = parse_query_setting(name, value).unwrap();
            let mut options = FormatOptions::default();
            assert!(
                apply_format_setting(&mut options, &setting).unwrap(),
                "{name}"
            );
        }

        for (name, bad) in [
            ("chart_kind", "radar"),
            ("chart_render", "canvas"),
            ("chart_color", "yes"),
            ("chart_text_cols", "-1"),
            ("chart_text_rows", "abc"),
            ("chart_svg_width", "-10"),
            ("chart_svg_height", "1.5"),
            ("chart_bins", "-2"),
            ("max_chart_rows", "-1"),
        ] {
            assert_eq!(
                parse_query_setting(name, bad).unwrap_err().error_code(),
                ErrorCode::InvalidSettingValue,
                "{name}={bad}"
            );
        }
    }

    #[test]
    fn distributed_search_settings_validate_defaults_bounds_and_cluster_forwarding() {
        let defaults = QuerySettings::default();
        assert_eq!(defaults.distributed_search_oversample, 2);
        assert!(!defaults.bm25_global_idf);
        assert!(defaults.distributed_search_two_phase);

        let changed = set(
            defaults,
            "distributed_search_oversample = 8, bm25_global_idf = 1, distributed_search_two_phase = false",
        )
        .unwrap();
        assert_eq!(changed.distributed_search_oversample, 8);
        assert!(changed.bm25_global_idf);
        assert!(!changed.distributed_search_two_phase);

        for invalid in [
            "distributed_search_oversample = 0",
            "distributed_search_oversample = 65",
            "distributed_search_oversample = -1",
            "bm25_global_idf = 2",
            "distributed_search_two_phase = 'yes'",
        ] {
            assert_eq!(
                set(QuerySettings::default(), invalid)
                    .unwrap_err()
                    .error_code(),
                ErrorCode::InvalidSettingValue,
                "{invalid}"
            );
        }

        for (name, value) in [
            ("distributed_search_oversample", "4"),
            ("bm25_global_idf", "1"),
            ("distributed_search_two_phase", "0"),
        ] {
            assert!(is_query_setting(name), "{name}");
            assert_eq!(parse_query_setting(name, value).unwrap().name, name);
        }
        assert_eq!(
            parse_query_setting("distributed_search_oversample", "65")
                .unwrap_err()
                .error_code(),
            ErrorCode::InvalidSettingValue
        );
        assert_eq!(
            parse_query_setting_http("bm25_global_idf", "true")
                .unwrap()
                .name,
            "bm25_global_idf"
        );
        assert_eq!(
            parse_query_setting_http("distributed_search_two_phase", "FALSE")
                .unwrap()
                .name,
            "distributed_search_two_phase"
        );

        let mut db = SqlEngine::open_in_memory().unwrap();
        db.run_program(
            "SET distributed_search_oversample = 6, bm25_global_idf = 1, \
             distributed_search_two_phase = 0, hnsw_candidate_list_size_for_search = 512, \
             vector_search_index_fetch_multiplier = 2.5, max_limit_for_vector_search_queries = 250, \
             vector_search_filter_strategy = 'postfilter'",
        )
        .unwrap();
        let changed_map = db.changed_process_settings(&[], &[]);
        assert_eq!(
            changed_map
                .get("distributed_search_oversample")
                .map(String::as_str),
            Some("6")
        );
        assert_eq!(
            changed_map.get("bm25_global_idf").map(String::as_str),
            Some("true")
        );
        assert_eq!(
            changed_map
                .get("distributed_search_two_phase")
                .map(String::as_str),
            Some("false")
        );

        let forwarded = crate::Engine::session_cluster_settings(&db);
        let names: std::collections::BTreeSet<&str> =
            forwarded.iter().map(|s| s.name.as_str()).collect();
        for expected in [
            "distributed_search_oversample",
            "bm25_global_idf",
            "distributed_search_two_phase",
            "hnsw_candidate_list_size_for_search",
            "vector_search_index_fetch_multiplier",
            "max_limit_for_vector_search_queries",
            "vector_search_filter_strategy",
        ] {
            assert!(
                names.contains(expected),
                "missing forwarded setting {expected}"
            );
        }
    }
}
