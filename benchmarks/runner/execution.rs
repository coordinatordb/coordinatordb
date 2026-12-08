/*! Timed query execution and live tracked-memory observation. */

use crate::http::{HttpClient, parse_json_lines};
use crate::model::{Execution, io};
use coordinator_types::Result;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

pub fn execute(client: &HttpClient, sql: &str, memory_query: Option<String>) -> Result<Execution> {
    let running = Arc::new(AtomicBool::new(true));
    let peak = Arc::new(AtomicU64::new(0));
    let observed = Arc::new(AtomicBool::new(false));
    let thread_peak = Arc::new(AtomicU64::new(0));
    let threads_observed = Arc::new(AtomicBool::new(false));
    let monitor = memory_query.map(|query| {
        let client = client.clone();
        let running = Arc::clone(&running);
        let peak = Arc::clone(&peak);
        let observed = Arc::clone(&observed);
        let thread_peak = Arc::clone(&thread_peak);
        let threads_observed = Arc::clone(&threads_observed);
        thread::spawn(move || {
            while running.load(Ordering::Acquire) {
                if let Ok(rows) = client.json(&query) {
                    for row in rows {
                        if let Some(object) = row.as_object() {
                            let memory = object.get("peak_memory_bytes").or_else(|| {
                                (object.len() == 1)
                                    .then(|| object.values().next())
                                    .flatten()
                            });
                            if let Some(bytes) = memory.and_then(serde_json::Value::as_u64) {
                                observed.store(true, Ordering::Release);
                                peak.fetch_max(bytes, Ordering::Relaxed);
                            }
                            if let Some(threads) = object
                                .get("peak_thread_count")
                                .and_then(serde_json::Value::as_u64)
                            {
                                threads_observed.store(true, Ordering::Release);
                                thread_peak.fetch_max(threads, Ordering::Relaxed);
                            }
                        }
                    }
                }
                thread::sleep(Duration::from_millis(1));
            }
        })
    });
    let started = Instant::now();
    let response = client.sql(sql);
    let elapsed_ms = started.elapsed().as_secs_f64() * 1_000.0;
    running.store(false, Ordering::Release);
    if let Some(monitor) = monitor {
        let _ = monitor.join();
    }
    let rows = parse_json_lines(&response?)?;
    Ok(Execution {
        rows,
        elapsed_ms,
        memory_bytes: observed
            .load(Ordering::Acquire)
            .then(|| peak.load(Ordering::Relaxed)),
        peak_thread_count: threads_observed
            .load(Ordering::Acquire)
            .then(|| thread_peak.load(Ordering::Relaxed)),
    })
}

pub fn wait_ready(client: &HttpClient, database: &str) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(60);
    while Instant::now() < deadline {
        if client.health().unwrap_or(false) {
            return Ok(());
        }
        thread::sleep(Duration::from_millis(100));
    }
    Err(io(format!(
        "{database} did not become ready within 60 seconds"
    )))
}

pub fn sql_literal(text: &str) -> String {
    text.replace('\'', "''")
}
