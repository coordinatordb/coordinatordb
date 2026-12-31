/*! Optional structured security audit, one JSON object per completed statement or authentication event. */

use crate::CliResult;
use crate::config::SecurityConfig;
use crate::log::{Destination, QueryId, resolve_path, write_json_str};
use coordinator::ErrorCode;
use std::fmt::Write as _;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/** Log source name used when reporting audit file I/O or rotation errors to stderr. */
const AUDIT_SOURCE: &str = "AuditLog";

/** Lock-free fast-path indicator so disabled audit logging incurs zero lock overhead. */
static AUDIT_ENABLED: AtomicBool = AtomicBool::new(false);

/** Live rotating audit writer swapped atomically by [`init`] and [`apply`]. */
static AUDIT: RwLock<Option<Arc<AuditWriter>>> = RwLock::new(None);

/** Staged, validated security audit destination ready for atomic activation via [`apply`]. */
pub(crate) struct StagedAudit {
    writer: Option<Arc<AuditWriter>>,
}

/**
 * Rotating JSON Lines writer backing `<security><audit_log>`.
 *
 * Uses [`Destination`] so audit files rotate cleanly before exceeding
 * `<audit_log_size>` without splitting a JSON record across files, keep at most
 * `<audit_log_count>` numbered archives (`.1` newest), and rate-limit stderr error
 * diagnostics when the disk is full.
 */
struct AuditWriter {
    destination: Mutex<Destination>,
}

impl AuditWriter {
    /**
     * Resolve `path`, prune archives numbered above `count`, and open the audit
     * destination for appending with size-based rotation.
     *
     * # Errors
     *
     * * `CONFIGURATION_ERROR` when `path` does not name a file.
     * * `IO_ERROR` when parent directories cannot be created, stale archives cannot
     *   be removed, or the file cannot be opened.
     */
    fn open(path: &Path, limit: u64, count: usize) -> CliResult<Self> {
        let resolved = resolve_path(path, "audit log")?;
        let destination =
            Destination::open_with_label(resolved, limit, count, AUDIT_SOURCE, "audit log")?;
        Ok(Self {
            destination: Mutex::new(destination),
        })
    }

    /** Write one pre-formatted JSON Lines audit record, rotating beforehand if needed. */
    fn write_line(&self, line: &str) {
        self.destination
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .write(line.as_bytes());
    }

    /** Format and append one completed-query audit record without SQL text or credentials. */
    #[allow(clippy::too_many_arguments)]
    fn write_query(
        &self,
        interface: &str,
        user: &str,
        peer: &str,
        id: QueryId,
        statement: &str,
        success: bool,
        error: Option<ErrorCode>,
        elapsed: Duration,
    ) {
        let line = format_query_record(
            interface, user, peer, id, statement, success, error, elapsed,
        );
        self.write_line(&line);
    }

    /** Format and append one authentication audit record without retaining passwords. */
    fn write_authentication(
        &self,
        interface: &str,
        user: &str,
        peer: &str,
        success: bool,
        error: Option<ErrorCode>,
    ) {
        let line = format_authentication_record(interface, user, peer, success, error);
        self.write_line(&line);
    }

    /** Format and append one configuration or TLS reload audit record. */
    fn write_reload(
        &self,
        trigger: &str,
        target: &str,
        success: bool,
        error: Option<ErrorCode>,
        restart_required: &[&str],
    ) {
        let line = format_reload_record(trigger, target, success, error, restart_required);
        self.write_line(&line);
    }
}

/**
 * Validate and open the configured rotating security audit destination into a
 * [`StagedAudit`] without changing the currently active audit writer.
 *
 * # Errors
 *
 * * `CONFIGURATION_ERROR` when the configured path does not name a file.
 * * `IO_ERROR` when the audit directory or file cannot be prepared.
 */
pub(crate) fn prepare(config: &SecurityConfig) -> CliResult<StagedAudit> {
    let writer = match config.audit_log.as_deref() {
        Some(path) => Some(Arc::new(AuditWriter::open(
            path,
            config.audit_log_size,
            config.audit_log_count,
        )?)),
        None => None,
    };
    Ok(StagedAudit { writer })
}

/** Atomically install a previously staged [`StagedAudit`] writer. */
pub(crate) fn apply(staged: StagedAudit) {
    let enabled = staged.writer.is_some();
    *AUDIT.write().unwrap_or_else(PoisonError::into_inner) = staged.writer;
    AUDIT_ENABLED.store(enabled, Ordering::Release);
}

fn current_writer() -> Option<Arc<AuditWriter>> {
    if !AUDIT_ENABLED.load(Ordering::Acquire) {
        return None;
    }
    AUDIT.read().unwrap_or_else(PoisonError::into_inner).clone()
}

/**
 * Open and immediately activate the configured rotating security audit destination.
 *
 * # Errors
 *
 * * `CONFIGURATION_ERROR` when the configured path does not name a file.
 * * `IO_ERROR` when the audit directory or file cannot be prepared.
 */
pub(crate) fn init(config: &SecurityConfig) -> CliResult<()> {
    let staged = prepare(config)?;
    apply(staged);
    Ok(())
}

/** Record a completed statement outcome without retaining query text or credentials. */
#[allow(clippy::too_many_arguments)]
pub(crate) fn query(
    interface: &str,
    user: &str,
    peer: &str,
    id: QueryId,
    statement: &str,
    success: bool,
    error: Option<ErrorCode>,
    elapsed: Duration,
) {
    let Some(audit) = current_writer() else {
        return;
    };
    audit.write_query(
        interface, user, peer, id, statement, success, error, elapsed,
    );
}

/** Record a successful or refused authentication without retaining the password. */
pub(crate) fn authentication(
    interface: &str,
    user: &str,
    peer: &str,
    success: bool,
    error: Option<ErrorCode>,
) {
    let Some(audit) = current_writer() else {
        return;
    };
    audit.write_authentication(interface, user, peer, success, error);
}

/** Record a configuration or TLS hot-reload attempt in the structured audit log. */
pub(crate) fn reload(
    trigger: &str,
    target: &str,
    success: bool,
    error: Option<ErrorCode>,
    restart_required: &[&str],
) {
    let Some(audit) = current_writer() else {
        return;
    };
    audit.write_reload(trigger, target, success, error, restart_required);
}

/** Format one completed-query audit event as a single newline-terminated JSON object. */
#[allow(clippy::too_many_arguments)]
fn format_query_record(
    interface: &str,
    user: &str,
    peer: &str,
    id: QueryId,
    statement: &str,
    success: bool,
    error: Option<ErrorCode>,
    elapsed: Duration,
) -> String {
    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let mut line = String::with_capacity(256);
    // Writing to a `String` cannot fail.
    let _ = write!(
        line,
        "{{\"timestamp_ns\":{timestamp},\"query_id\":\"{id}\",\"interface\":"
    );
    write_json_str(&mut line, interface);
    line.push_str(",\"user\":");
    write_json_str(&mut line, user);
    line.push_str(",\"peer\":");
    write_json_str(&mut line, peer);
    line.push_str(",\"statement\":");
    write_json_str(&mut line, statement);
    let _ = write!(
        line,
        ",\"success\":{success},\"elapsed_ms\":{:.3}",
        elapsed.as_secs_f64() * 1000.0
    );
    if let Some(error) = error {
        line.push_str(",\"error_code\":");
        write_json_str(&mut line, error.name());
    }
    line.push_str("}\n");
    line
}

/** Format one authentication audit event as a single newline-terminated JSON object. */
fn format_authentication_record(
    interface: &str,
    user: &str,
    peer: &str,
    success: bool,
    error: Option<ErrorCode>,
) -> String {
    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let mut line = String::with_capacity(192);
    // Writing to a `String` cannot fail.
    let _ = write!(
        line,
        "{{\"timestamp_ns\":{timestamp},\"event\":\"authentication\",\"interface\":"
    );
    write_json_str(&mut line, interface);
    line.push_str(",\"user\":");
    write_json_str(&mut line, user);
    line.push_str(",\"peer\":");
    write_json_str(&mut line, peer);
    let _ = write!(line, ",\"success\":{success}");
    if let Some(error) = error {
        line.push_str(",\"error_code\":");
        write_json_str(&mut line, error.name());
    }
    line.push_str("}\n");
    line
}

/** Format one configuration or TLS reload audit event as a single newline-terminated JSON object. */
fn format_reload_record(
    trigger: &str,
    target: &str,
    success: bool,
    error: Option<ErrorCode>,
    restart_required: &[&str],
) -> String {
    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let mut line = String::with_capacity(224);
    // Writing to a `String` cannot fail.
    let _ = write!(
        line,
        "{{\"timestamp_ns\":{timestamp},\"event\":\"reload\",\"trigger\":"
    );
    write_json_str(&mut line, trigger);
    line.push_str(",\"target\":");
    write_json_str(&mut line, target);
    let _ = write!(line, ",\"success\":{success}");
    if let Some(error) = error {
        line.push_str(",\"error_code\":");
        write_json_str(&mut line, error.name());
    }
    if !restart_required.is_empty() {
        line.push_str(",\"restart_required\":[");
        for (idx, field) in restart_required.iter().enumerate() {
            if idx > 0 {
                line.push(',');
            }
            write_json_str(&mut line, field);
        }
        line.push(']');
    }
    line.push_str("}\n");
    line
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::path::PathBuf;

    fn temp_dir() -> tempfile::TempDir {
        tempfile::tempdir().expect("create temp dir for audit rotation test")
    }

    fn parse_json_lines(path: &Path) -> Vec<serde_json::Value> {
        let content = fs::read_to_string(path).expect("read audit file");
        assert!(
            !content.is_empty(),
            "expected non-empty audit file {}",
            path.display()
        );
        content
            .lines()
            .map(|line| {
                serde_json::from_str(line).unwrap_or_else(|err| {
                    panic!("invalid JSON line in {}: {err}: {line}", path.display())
                })
            })
            .collect()
    }

    fn archive_path(base: &Path, number: usize) -> PathBuf {
        let mut path = base.as_os_str().to_os_string();
        path.push(format!(".{number}"));
        path.into()
    }

    #[test]
    fn rotates_audit_jsonl_by_size_and_caps_archive_count() {
        let dir = temp_dir();
        let path = dir.path().join("audit.jsonl");

        // Size limit smaller than two records so every record rotates cleanly
        // without ever splitting a JSON line.
        let writer = AuditWriter::open(&path, 180, 2).expect("open rotating audit writer");
        for i in 0..5u128 {
            writer.write_query(
                "native",
                &format!("user_{i}"),
                "127.0.0.1:12345",
                QueryId::from_bits(i + 1),
                "Select",
                true,
                None,
                Duration::from_millis(2),
            );
        }

        // Active file holds user_4; .1 holds user_3; .2 holds user_2; .3 must not exist.
        let current = parse_json_lines(&path);
        let first = parse_json_lines(&archive_path(&path, 1));
        let second = parse_json_lines(&archive_path(&path, 2));
        assert_eq!(current.len(), 1);
        assert_eq!(first.len(), 1);
        assert_eq!(second.len(), 1);
        assert_eq!(current[0]["user"], "user_4");
        assert_eq!(first[0]["user"], "user_3");
        assert_eq!(second[0]["user"], "user_2");
        assert!(!archive_path(&path, 3).exists());
    }

    #[test]
    fn zero_archive_count_truncates_audit_log_in_place() {
        let dir = temp_dir();
        let path = dir.path().join("audit.jsonl");

        let writer = AuditWriter::open(&path, 160, 0).expect("open zero-count audit writer");
        writer.write_authentication("http", "alice", "127.0.0.1:5000", true, None);
        writer.write_authentication(
            "http",
            "bob",
            "127.0.0.1:5001",
            false,
            Some(ErrorCode::AuthenticationFailed),
        );

        let current = parse_json_lines(&path);
        assert_eq!(current.len(), 1);
        assert_eq!(current[0]["user"], "bob");
        assert_eq!(current[0]["error_code"], "AUTHENTICATION_FAILED");
        assert!(!archive_path(&path, 1).exists());
    }

    #[test]
    fn reopen_prunes_excess_archives_and_continues_size_tracking() {
        let dir = temp_dir();
        let path = dir.path().join("audit.jsonl");

        let sample = format_authentication_record("native", "existing", "127.0.0.1:1", true, None);
        fs::write(&path, &sample).expect("seed active audit file");
        fs::write(archive_path(&path, 1), &sample).expect("seed .1");
        fs::write(archive_path(&path, 2), &sample).expect("seed .2");
        fs::write(archive_path(&path, 3), &sample).expect("seed .3");

        // Reopen with count = 1: .2 and .3 are pruned immediately on startup,
        // and the existing file's byte length counts toward the size limit.
        let writer = AuditWriter::open(&path, sample.len() as u64 + 10, 1)
            .expect("reopen rotating audit writer");
        assert!(archive_path(&path, 1).exists());
        assert!(!archive_path(&path, 2).exists());
        assert!(!archive_path(&path, 3).exists());

        writer.write_authentication("native", "fresh", "127.0.0.1:2", true, None);

        let current = parse_json_lines(&path);
        let archived = parse_json_lines(&archive_path(&path, 1));
        assert_eq!(current[0]["user"], "fresh");
        assert_eq!(archived[0]["user"], "existing");
        assert!(!archive_path(&path, 2).exists());
    }

    #[test]
    fn reload_audit_record_emits_valid_json_with_restart_required_and_errors() {
        let ok_line = format_reload_record("sighup", "config", true, None, &["native.port"]);
        let ok_json: serde_json::Value = serde_json::from_str(&ok_line).unwrap();
        assert_eq!(ok_json["event"], "reload");
        assert_eq!(ok_json["trigger"], "sighup");
        assert_eq!(ok_json["target"], "config");
        assert_eq!(ok_json["success"], true);
        assert!(ok_json.get("error_code").is_none());
        assert_eq!(
            ok_json["restart_required"],
            serde_json::json!(["native.port"])
        );

        let err_line = format_reload_record(
            "sql",
            "tls",
            false,
            Some(ErrorCode::ConfigurationError),
            &[],
        );
        let err_json: serde_json::Value = serde_json::from_str(&err_line).unwrap();
        assert_eq!(err_json["event"], "reload");
        assert_eq!(err_json["trigger"], "sql");
        assert_eq!(err_json["target"], "tls");
        assert_eq!(err_json["success"], false);
        assert_eq!(err_json["error_code"], "CONFIGURATION_ERROR");
        assert!(err_json.get("restart_required").is_none());
    }
}
