use coordinator_exec::MemoryTracker;
use coordinator_types::{Error, ErrorCode, Result};
use std::sync::OnceLock;

static SERVER_MEMORY: OnceLock<MemoryTracker> = OnceLock::new();

/** Configure the process-wide memory budget; repeated identical values are valid. */
pub(crate) fn configure(limit: u64) -> Result<()> {
    if SERVER_MEMORY.get().is_none() {
        let _ = SERVER_MEMORY.set(MemoryTracker::new_server(limit));
    }
    let current = SERVER_MEMORY
        .get()
        .expect("server memory is initialized above")
        .limit();
    if current != limit {
        return Err(Error::new(
            ErrorCode::ConfigurationError,
            format!(
                "server memory is already configured with a limit of {current} bytes, not {limit}"
            ),
        ));
    }
    Ok(())
}

/** The process-wide tracker shared by every statement, cache, and maintenance task. */
pub(crate) fn server_memory() -> MemoryTracker {
    SERVER_MEMORY
        .get_or_init(|| MemoryTracker::new_server(0))
        .clone()
}

/** Update the process-wide server memory limit at runtime (`0` = unlimited). */
pub(crate) fn update_limit(limit: u64) {
    server_memory().set_limit(limit);
}
