/*! Optional structured security audit, one JSON object per completed statement. */

use crate::CliResult;
use crate::log::QueryId;
use coordinator::ErrorCode;
use std::fmt::Write as _;
use std::fs::File;
use std::io::Write as _;
use std::path::Path;
use std::sync::{Mutex, OnceLock, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

static AUDIT: OnceLock<Option<Audit>> = OnceLock::new();

struct Audit {
    file: Mutex<File>,
}

/** Open the configured append-only audit destination. */
pub(crate) fn init(path: Option<&Path>) -> CliResult<()> {
    let audit = match path {
        Some(path) => {
            if let Some(parent) = path.parent()
                && !parent.as_os_str().is_empty()
            {
                std::fs::create_dir_all(parent)?;
            }
            let file = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(path)?;
            Some(Audit {
                file: Mutex::new(file),
            })
        }
        None => None,
    };
    let _ = AUDIT.set(audit);
    Ok(())
}

/** Record an outcome without retaining query text or credentials. */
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
    let Some(Some(audit)) = AUDIT.get() else {
        return;
    };
    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let mut line = String::with_capacity(256);
    write!(
        line,
        "{{\"timestamp_ns\":{timestamp},\"query_id\":\"{id}\",\"interface\":"
    )
    .expect("writing JSON to a string");
    quoted(&mut line, interface);
    line.push_str(",\"user\":");
    quoted(&mut line, user);
    line.push_str(",\"peer\":");
    quoted(&mut line, peer);
    line.push_str(",\"statement\":");
    quoted(&mut line, statement);
    write!(
        line,
        ",\"success\":{success},\"elapsed_ms\":{:.3}",
        elapsed.as_secs_f64() * 1000.0
    )
    .expect("writing JSON to a string");
    if let Some(error) = error {
        line.push_str(",\"error_code\":");
        quoted(&mut line, error.name());
    }
    line.push_str("}\n");
    let result = audit
        .file
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .write_all(line.as_bytes());
    if let Err(error) = result {
        eprintln!("CoordinatorDB audit write failed: {error}");
    }
}

/** Append one JSON string, escaping every control character and preserving UTF-8. */
fn quoted(out: &mut String, value: &str) {
    out.push('"');
    for character in value.chars() {
        match character {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            character if character <= '\u{1f}' => {
                write!(out, "\\u{:04x}", character as u32).expect("writing JSON to a string");
            }
            character => out.push(character),
        }
    }
    out.push('"');
}

/** Record a successful or refused authentication without retaining the password. */
pub(crate) fn authentication(
    interface: &str,
    user: &str,
    peer: &str,
    success: bool,
    error: Option<ErrorCode>,
) {
    let Some(Some(audit)) = AUDIT.get() else {
        return;
    };
    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let mut line = String::with_capacity(192);
    write!(
        line,
        "{{\"timestamp_ns\":{timestamp},\"event\":\"authentication\",\"interface\":"
    )
    .expect("writing JSON to a string");
    quoted(&mut line, interface);
    line.push_str(",\"user\":");
    quoted(&mut line, user);
    line.push_str(",\"peer\":");
    quoted(&mut line, peer);
    write!(line, ",\"success\":{success}").expect("writing JSON to a string");
    if let Some(error) = error {
        line.push_str(",\"error_code\":");
        quoted(&mut line, error.name());
    }
    line.push_str("}\n");
    let result = audit
        .file
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .write_all(line.as_bytes());
    if let Err(error) = result {
        eprintln!("CoordinatorDB audit write failed: {error}");
    }
}
