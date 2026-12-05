/*! Deterministic canonical CSV data loaded unchanged by every database adapter. */

use coordinator_types::{Error, Result};
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};

const USERS: u64 = 10_000;
const EVENT_TYPES: u64 = 32;
const REGIONS: u64 = 16;
const DAY_SECONDS: u64 = 86_400;
const BASE_TIMESTAMP: u64 = 1_704_067_200;

pub const WIDE_EVENT_COLUMNS: &str = "id UInt64, v01 Float64, v02 Float64, v03 Float64, \
     v04 Float64, v05 Float64, v06 Float64, v07 Float64, v08 Float64, v09 Float64, \
     v10 Float64, v11 Float64, v12 Float64, v13 Float64, v14 Float64, v15 Float64, \
     v16 Float64, v17 Float64, v18 Float64, v19 Float64";

pub struct Dataset {
    pub rows: u64,
    pub events: PathBuf,
    pub users: PathBuf,
    pub wide_events: PathBuf,
}

impl Dataset {
    pub fn generate(directory: &Path, rows: u64) -> Result<Self> {
        let events = directory.join(format!("events-{rows}.csv"));
        let users = directory.join("users.csv");
        let wide_events = directory.join(format!("wide-events-{rows}.csv"));
        generate_events(&events, rows)?;
        generate_wide_events(&wide_events, rows)?;
        if !users.exists() {
            generate_users(&users)?;
        }
        Ok(Self {
            rows,
            events,
            users,
            wide_events,
        })
    }
}

fn generate_events(path: &Path, rows: u64) -> Result<()> {
    let mut output = BufWriter::new(File::create(path)?);
    for index in 0..rows {
        let id = index + 1;
        let user_id = index.wrapping_mul(4_831).wrapping_add(17) % USERS + 1;
        let event_type = index.wrapping_mul(31).wrapping_add(7) % EVENT_TYPES;
        let timestamp = BASE_TIMESTAMP + index.wrapping_mul(997) % (30 * DAY_SECONDS);
        let value = index.wrapping_mul(7_919).wrapping_add(13) % 1_000_000;
        let seconds = timestamp % 60;
        let minutes = timestamp / 60 % 60;
        let hours = timestamp / 3_600 % 24;
        let day = timestamp / DAY_SECONDS;
        let date = civil_date(day);
        writeln!(
            output,
            "{id},{date} {hours:02}:{minutes:02}:{seconds:02},{user_id},event_{event_type:02},{}.{:03}",
            value / 1_000,
            value % 1_000
        )?;
    }
    output.flush().map_err(Error::from)
}

fn generate_wide_events(path: &Path, rows: u64) -> Result<()> {
    let mut output = BufWriter::new(File::create(path)?);
    for index in 0..rows {
        write!(output, "{}", index + 1)?;
        for column in 0..19u64 {
            let value = index
                .wrapping_mul(7_919)
                .wrapping_add(column.wrapping_mul(104_729))
                .wrapping_add(13)
                % 1_000_000;
            write!(output, ",{}.{:03}", value / 1_000, value % 1_000)?;
        }
        writeln!(output)?;
    }
    output.flush().map_err(Error::from)
}

fn generate_users(path: &Path) -> Result<()> {
    let mut output = BufWriter::new(File::create(path)?);
    for id in 1..=USERS {
        writeln!(output, "{id},user_{id},region_{:02}", id % REGIONS)?;
    }
    output.flush().map_err(Error::from)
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
