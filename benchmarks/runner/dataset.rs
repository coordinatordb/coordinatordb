/*! Deterministic canonical CSV data streamed in fixed-size chunks to every database adapter. */

use crate::http::HttpClient;
use crate::json::JsonValue;
use crate::model::{Scenario, protocol};
use coordinator_types::Result;

/** Row count used by the `--100m` large-scale benchmark preset. */
pub const LARGE_SCALE_ROWS: u64 = 100_000_000;

/**
 * Rows per `events` CSV HTTP batch (~50 MiB uncompressed).
 *
 * Keeps runner memory bounded and stays below `max_insert_batch_rows` and `part_limit`
 * even at 100,000,000 rows (100 batches).
 */
pub const EVENTS_CHUNK_ROWS: u64 = 1_000_000;

/**
 * Rows per `wide_events` CSV HTTP batch (~41 MiB uncompressed for 20 columns).
 *
 * Bounds runner RAM and HTTP body size at 100,000,000 rows (400 batches, well below `part_limit`).
 */
pub const WIDE_EVENTS_CHUNK_ROWS: u64 = 250_000;

pub const USERS: u64 = 10_000;
const EVENT_TYPES: u64 = 32;
const REGIONS: u64 = 16;
const DAYS: u64 = 30;
const DAY_SECONDS: u64 = 86_400;
const BASE_TIMESTAMP: u64 = 1_704_067_200;

pub const WIDE_EVENT_COLUMNS: &str = "id UInt64, v01 Float64, v02 Float64, v03 Float64, \
     v04 Float64, v05 Float64, v06 Float64, v07 Float64, v08 Float64, v09 Float64, \
     v10 Float64, v11 Float64, v12 Float64, v13 Float64, v14 Float64, v15 Float64, \
     v16 Float64, v17 Float64, v18 Float64, v19 Float64";

/**
 * Deterministic benchmark dataset specification.
 *
 * Instead of materializing multi-gigabyte CSV files on disk and buffering them whole in RAM,
 * [`Dataset::load_into`] generates and posts canonical CSV chunks directly from reusable buffers.
 */
pub struct Dataset {
    pub rows: u64,
    pub load_events: bool,
    pub load_wide_events: bool,
}

impl Dataset {
    /**
     * Build a dataset specification that only populates the large tables referenced by `scenarios`.
     *
     * Always populates `users` (10,000 rows). Skips populating `wide_events` (~16.5 GiB CSV at
     * 100M rows) or `events` (~5 GiB CSV at 100M rows) when no selected scenario queries them.
     */
    pub fn for_scenarios(rows: u64, scenarios: &[Scenario]) -> Self {
        if scenarios.is_empty() {
            return Self {
                rows,
                load_events: true,
                load_wide_events: true,
            };
        }
        let load_events = scenarios.iter().any(|scenario| {
            references_identifier(&scenario.sql, "events")
                || references_identifier(&scenario.sql, "events_view")
        });
        let load_wide_events = scenarios
            .iter()
            .any(|scenario| references_identifier(&scenario.sql, "wide_events"));
        Self {
            rows,
            load_events,
            load_wide_events,
        }
    }

    /**
     * Stream deterministic CSV chunks into `users`, and into `events` / `wide_events` when
     * required by the selected scenarios, then verify exact row counts for every populated table.
     *
     * # Errors
     *
     * Returns an error if any HTTP insert fails or if a loaded table's row count does not match.
     */
    pub fn load_into(&self, client: &HttpClient, database_label: &str) -> Result<()> {
        load_users(client)?;
        verify_row_count(client, database_label, "users", USERS)?;
        if self.load_events {
            load_events(client, database_label, self.rows)?;
            verify_row_count(client, database_label, "events", self.rows)?;
        }
        if self.load_wide_events {
            load_wide_events(client, database_label, self.rows)?;
            verify_row_count(client, database_label, "wide_events", self.rows)?;
        }
        Ok(())
    }

    /**
     * Stream raw headerless CSV chunks for every table required by this dataset, invoking
     * `emit(table_name, csv_bytes, loaded_rows, total_rows)` for each chunk.
     *
     * Reuses one heap buffer per table so non-HTTP adapters (such as DuckDB `COPY`) ingest
     * the exact same byte-for-byte canonical rows without writing multi-gigabyte CSV files.
     *
     * # Errors
     *
     * Propagates any error returned by `emit`.
     */
    pub fn for_each_csv_chunk(
        &self,
        mut emit: impl FnMut(&str, &[u8], u64, u64) -> Result<()>,
    ) -> Result<()> {
        let mut users = Vec::with_capacity(USERS as usize * 32);
        append_users_rows(&mut users);
        emit("users", &users, USERS, USERS)?;
        drop(users);

        if self.load_events {
            let dates = precompute_dates();
            let chunk_rows = self.rows.min(EVENTS_CHUNK_ROWS);
            let mut buffer = Vec::with_capacity(chunk_rows as usize * 56);
            let mut start = 0u64;
            while start < self.rows {
                let end = (start + EVENTS_CHUNK_ROWS).min(self.rows);
                buffer.clear();
                append_events_rows(&mut buffer, start, end, &dates);
                emit("events", &buffer, end, self.rows)?;
                start = end;
            }
        }
        if self.load_wide_events {
            let chunk_rows = self.rows.min(WIDE_EVENTS_CHUNK_ROWS);
            let mut buffer = Vec::with_capacity(chunk_rows as usize * 176);
            let mut start = 0u64;
            while start < self.rows {
                let end = (start + WIDE_EVENTS_CHUNK_ROWS).min(self.rows);
                buffer.clear();
                append_wide_events_rows(&mut buffer, start, end);
                emit("wide_events", &buffer, end, self.rows)?;
                start = end;
            }
        }
        Ok(())
    }
}

fn load_users(client: &HttpClient) -> Result<()> {
    let prefix = b"INSERT INTO users FORMAT CSV\n";
    let mut buffer = Vec::with_capacity(prefix.len() + USERS as usize * 32);
    buffer.extend_from_slice(prefix);
    append_users_rows(&mut buffer);
    client.insert_csv_statement(&buffer)
}

fn load_events(client: &HttpClient, database_label: &str, rows: u64) -> Result<()> {
    let dates = precompute_dates();
    let prefix = b"INSERT INTO events FORMAT CSV\n";
    let chunk_rows = rows.min(EVENTS_CHUNK_ROWS);
    let mut buffer = Vec::with_capacity(prefix.len() + chunk_rows as usize * 56);
    buffer.extend_from_slice(prefix);
    let total_chunks = rows.div_ceil(EVENTS_CHUNK_ROWS);
    let mut chunk_index = 0u64;
    let mut start = 0u64;
    while start < rows {
        let end = (start + EVENTS_CHUNK_ROWS).min(rows);
        buffer.truncate(prefix.len());
        append_events_rows(&mut buffer, start, end, &dates);
        client.insert_csv_statement(&buffer)?;
        chunk_index += 1;
        if total_chunks > 1 && (chunk_index.is_multiple_of(10) || end == rows) {
            println!("  Loaded {end}/{rows} events rows into {database_label}...");
        }
        start = end;
    }
    Ok(())
}

fn load_wide_events(client: &HttpClient, database_label: &str, rows: u64) -> Result<()> {
    let prefix = b"INSERT INTO wide_events FORMAT CSV\n";
    let chunk_rows = rows.min(WIDE_EVENTS_CHUNK_ROWS);
    let mut buffer = Vec::with_capacity(prefix.len() + chunk_rows as usize * 176);
    buffer.extend_from_slice(prefix);
    let total_chunks = rows.div_ceil(WIDE_EVENTS_CHUNK_ROWS);
    let mut chunk_index = 0u64;
    let mut start = 0u64;
    while start < rows {
        let end = (start + WIDE_EVENTS_CHUNK_ROWS).min(rows);
        buffer.truncate(prefix.len());
        append_wide_events_rows(&mut buffer, start, end);
        client.insert_csv_statement(&buffer)?;
        chunk_index += 1;
        if total_chunks > 1 && (chunk_index.is_multiple_of(40) || end == rows) {
            println!("  Loaded {end}/{rows} wide_events rows into {database_label}...");
        }
        start = end;
    }
    Ok(())
}

fn verify_row_count(
    client: &HttpClient,
    database_label: &str,
    table: &str,
    expected: u64,
) -> Result<()> {
    let rows = client.json(&format!("SELECT count() AS row_count FROM {table}"))?;
    let loaded = rows
        .first()
        .and_then(|row| row.get("row_count"))
        .and_then(JsonValue::as_u64)
        .ok_or_else(|| protocol(format!("{database_label} returned no loaded row count")))?;
    if loaded != expected {
        return Err(protocol(format!(
            "{database_label} loaded {loaded} rows into {table}, expected {expected}"
        )));
    }
    Ok(())
}

fn references_identifier(sql: &str, target: &str) -> bool {
    sql.split(|character: char| !character.is_ascii_alphanumeric() && character != '_')
        .any(|token| token.eq_ignore_ascii_case(target))
}

fn precompute_dates() -> Vec<String> {
    let base_day = BASE_TIMESTAMP / DAY_SECONDS;
    (0..DAYS).map(|day| civil_date(base_day + day)).collect()
}

fn append_users_rows(output: &mut Vec<u8>) {
    for id in 1..=USERS {
        push_u64(output, id);
        output.extend_from_slice(b",user_");
        push_u64(output, id);
        output.extend_from_slice(b",region_");
        push_2d(output, id % REGIONS);
        output.push(b'\n');
    }
}

fn append_events_rows(output: &mut Vec<u8>, start: u64, end: u64, dates: &[String]) {
    // BASE_TIMESTAMP is an exact multiple of DAY_SECONDS, so day and time-of-day derive
    // directly from the bounded 30-day offset without per-row date allocations.
    debug_assert_eq!(BASE_TIMESTAMP % DAY_SECONDS, 0);
    for index in start..end {
        let id = index + 1;
        let user_id = index.wrapping_mul(4_831).wrapping_add(17) % USERS + 1;
        let event_type = index.wrapping_mul(31).wrapping_add(7) % EVENT_TYPES;
        let offset = index.wrapping_mul(997) % (DAYS * DAY_SECONDS);
        let day_index = (offset / DAY_SECONDS) as usize;
        let day_seconds = offset % DAY_SECONDS;
        let seconds = day_seconds % 60;
        let minutes = day_seconds / 60 % 60;
        let hours = day_seconds / 3_600;
        let value = index.wrapping_mul(7_919).wrapping_add(13) % 1_000_000;

        push_u64(output, id);
        output.push(b',');
        output.extend_from_slice(dates[day_index].as_bytes());
        output.push(b' ');
        push_2d(output, hours);
        output.push(b':');
        push_2d(output, minutes);
        output.push(b':');
        push_2d(output, seconds);
        output.push(b',');
        push_u64(output, user_id);
        output.extend_from_slice(b",event_");
        push_2d(output, event_type);
        output.push(b',');
        push_u64(output, value / 1_000);
        output.push(b'.');
        push_3d(output, value % 1_000);
        output.push(b'\n');
    }
}

fn append_wide_events_rows(output: &mut Vec<u8>, start: u64, end: u64) {
    for index in start..end {
        push_u64(output, index + 1);
        for column in 0..19u64 {
            let value = index
                .wrapping_mul(7_919)
                .wrapping_add(column.wrapping_mul(104_729))
                .wrapping_add(13)
                % 1_000_000;
            output.push(b',');
            push_u64(output, value / 1_000);
            output.push(b'.');
            push_3d(output, value % 1_000);
        }
        output.push(b'\n');
    }
}

fn push_u64(output: &mut Vec<u8>, mut value: u64) {
    let mut digits = [0u8; 20];
    let mut length = 0;
    loop {
        digits[length] = b'0' + (value % 10) as u8;
        length += 1;
        value /= 10;
        if value == 0 {
            break;
        }
    }
    while length > 0 {
        length -= 1;
        output.push(digits[length]);
    }
}

fn push_2d(output: &mut Vec<u8>, value: u64) {
    output.push(b'0' + (value / 10) as u8);
    output.push(b'0' + (value % 10) as u8);
}

fn push_3d(output: &mut Vec<u8>, value: u64) {
    output.push(b'0' + (value / 100) as u8);
    output.push(b'0' + (value / 10 % 10) as u8);
    output.push(b'0' + (value % 10) as u8);
}

/** Convert days since 1970-01-01 using Howard Hinnant's civil-from-days algorithm. */
fn civil_date(days: u64) -> String {
    let z = days as i64 + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let day_of_era = z - era * 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let mut year = year_of_era + era * 400;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_prime = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_prime + 2) / 5 + 1;
    let month = month_prime + if month_prime < 10 { 3 } else { -9 };
    year += if month <= 2 { 1 } else { 0 };
    format!("{year:04}-{month:02}-{day:02}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fast_events_csv_matches_reference_formatting() {
        let dates = precompute_dates();
        let mut actual = Vec::new();
        append_events_rows(&mut actual, 0, 128, &dates);

        let mut expected = String::new();
        for index in 0..128u64 {
            let id = index + 1;
            let user_id = index.wrapping_mul(4_831).wrapping_add(17) % USERS + 1;
            let event_type = index.wrapping_mul(31).wrapping_add(7) % EVENT_TYPES;
            let timestamp = BASE_TIMESTAMP + index.wrapping_mul(997) % (DAYS * DAY_SECONDS);
            let value = index.wrapping_mul(7_919).wrapping_add(13) % 1_000_000;
            let seconds = timestamp % 60;
            let minutes = timestamp / 60 % 60;
            let hours = timestamp / 3_600 % 24;
            let date = civil_date(timestamp / DAY_SECONDS);
            expected.push_str(&format!(
                "{id},{date} {hours:02}:{minutes:02}:{seconds:02},{user_id},event_{event_type:02},{}.{:03}\n",
                value / 1_000,
                value % 1_000
            ));
        }
        assert_eq!(String::from_utf8(actual).unwrap(), expected);
    }

    #[test]
    fn fast_wide_events_csv_matches_reference_formatting() {
        let mut actual = Vec::new();
        append_wide_events_rows(&mut actual, 0, 64);

        let mut expected = String::new();
        for index in 0..64u64 {
            expected.push_str(&format!("{}", index + 1));
            for column in 0..19u64 {
                let value = index
                    .wrapping_mul(7_919)
                    .wrapping_add(column.wrapping_mul(104_729))
                    .wrapping_add(13)
                    % 1_000_000;
                expected.push_str(&format!(",{}.{:03}", value / 1_000, value % 1_000));
            }
            expected.push('\n');
        }
        assert_eq!(String::from_utf8(actual).unwrap(), expected);
    }

    #[test]
    fn for_scenarios_only_marks_referenced_large_tables() {
        let events_only = [Scenario {
            name: "group_by".into(),
            sql: "SELECT event_type, count() FROM events GROUP BY event_type".into(),
            reference_sql: String::new(),
            ordered: true,
        }];
        let dataset = Dataset::for_scenarios(LARGE_SCALE_ROWS, &events_only);
        assert!(dataset.load_events);
        assert!(!dataset.load_wide_events);

        let wide_only = [Scenario {
            name: "wide_projection".into(),
            sql: "SELECT id, v01 FROM wide_events LIMIT 10".into(),
            reference_sql: String::new(),
            ordered: true,
        }];
        let dataset = Dataset::for_scenarios(LARGE_SCALE_ROWS, &wide_only);
        assert!(!dataset.load_events);
        assert!(dataset.load_wide_events);

        let view_only = [Scenario {
            name: "view_filter".into(),
            sql: "SELECT count() FROM events_view".into(),
            reference_sql: String::new(),
            ordered: false,
        }];
        let dataset = Dataset::for_scenarios(LARGE_SCALE_ROWS, &view_only);
        assert!(dataset.load_events);
        assert!(!dataset.load_wide_events);
    }
}
