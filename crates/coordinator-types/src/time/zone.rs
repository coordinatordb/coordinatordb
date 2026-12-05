/*!
 * Named time zones: the handle [`TimeZone`] that `DateTime('Europe/Moscow')` carries,
 * and the process-wide registry that loads each zone once.
 *
 * UTC and the fixed `Etc/GMT±N` zones are built in. Every other name is read from the
 * IANA database on disk: the directory in the `TZDIR` environment variable when it is
 * set, otherwise the first of the usual system locations that exists. Names are
 * case-sensitive: `Europe/Moscow` loads, `europe/moscow` does not,
 * even on a case-insensitive file system.
 */

use std::collections::HashMap;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex};

use super::tzif::{ZoneRules, parse_tzif};
use crate::{Error, ErrorCode, Result};

/** System directories searched for the IANA database when `TZDIR` is not set. */
const SYSTEM_ZONEINFO: &[&str] = &[
    "/usr/share/zoneinfo",
    "/usr/lib/zoneinfo",
    "/usr/share/lib/zoneinfo",
    "/etc/zoneinfo",
];

/** Names that mean UTC itself. */
const UTC_NAMES: &[&str] = &[
    "UTC",
    "UCT",
    "Universal",
    "Zulu",
    "GMT",
    "GMT0",
    "GMT+0",
    "GMT-0",
    "Greenwich",
    "Etc/UTC",
    "Etc/UCT",
    "Etc/Universal",
    "Etc/Zulu",
    "Etc/GMT",
    "Etc/GMT0",
    "Etc/GMT+0",
    "Etc/GMT-0",
    "Etc/Greenwich",
];

/**
 * A loaded time zone: its IANA name and its offset rules. Cloning is a reference-count
 * increment; two handles are equal when they name the same zone.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::time::TimeZone;
 *
 * let utc = TimeZone::utc();
 * assert_eq!(utc.name(), "UTC");
 * assert_eq!(utc.offset_at(1_700_000_000), 0);
 *
 * let plus5 = TimeZone::get("Etc/GMT-5").unwrap();
 * assert_eq!(plus5.offset_at(0), 5 * 3600);
 * assert!(TimeZone::get("Nowhere/Zone").is_err());
 * ```
 */
#[derive(Clone)]
pub struct TimeZone(Arc<Zone>);

struct Zone {
    name: Box<str>,
    rules: ZoneRules,
}

/** Every zone loaded so far, by name. Zones are small and few, so they are never evicted. */
static REGISTRY: LazyLock<Mutex<HashMap<Box<str>, TimeZone>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

static UTC: LazyLock<TimeZone> = LazyLock::new(|| {
    TimeZone(Arc::new(Zone {
        name: "UTC".into(),
        rules: ZoneRules::fixed(0),
    }))
});

impl TimeZone {
    /** The UTC zone, the session time zone and the zone of a `DateTime` declared without one. */
    pub fn utc() -> TimeZone {
        UTC.clone()
    }

    /**
     * The zone named `name`, loading it on first use.
     *
     * # Errors
     *
     * `UNKNOWN_TIMEZONE` when the name is malformed, no zone of that exact name exists
     * in the database, or its file is not valid TZif data.
     *
     * # Examples
     *
     * ```
     * use coordinator_types::{time::TimeZone, ErrorCode};
     *
     * let err = TimeZone::get("utc").unwrap_err();
     * assert_eq!(err.error_code(), ErrorCode::UnknownTimezone);
     * ```
     */
    pub fn get(name: &str) -> Result<TimeZone> {
        if name == "UTC" {
            return Ok(TimeZone::utc());
        }
        let mut registry = REGISTRY.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(zone) = registry.get(name) {
            return Ok(zone.clone());
        }
        let rules = load_rules(name).ok_or_else(|| {
            Error::new(
                ErrorCode::UnknownTimezone,
                format!("unknown time zone: {name}"),
            )
        })?;
        let zone = TimeZone(Arc::new(Zone {
            name: name.into(),
            rules,
        }));
        registry.insert(name.into(), zone.clone());
        Ok(zone)
    }

    /**
     * The zone a `DateTime` or `DateTime64` type works in: its declared zone `tz`, or
     * the session zone (UTC) when the type has none.
     *
     * # Examples
     *
     * ```
     * use coordinator_types::time::TimeZone;
     *
     * assert_eq!(TimeZone::or_session(None).name(), "UTC");
     * ```
     */
    pub fn or_session(tz: Option<&TimeZone>) -> &TimeZone {
        tz.unwrap_or(&UTC)
    }

    /** The IANA name the zone was requested by (`Etc/UTC` stays `Etc/UTC`). */
    pub fn name(&self) -> &str {
        &self.0.name
    }

    /** The zone's offset rules. */
    pub fn rules(&self) -> &ZoneRules {
        &self.0.rules
    }

    /** The offset (seconds east of UTC) at the UTC instant `utc`; see [`ZoneRules::offset_at`]. */
    pub fn offset_at(&self, utc: i64) -> i32 {
        self.0.rules.offset_at(utc)
    }

    /** The UTC instant of a wall-clock time; see [`ZoneRules::local_to_utc`]. */
    pub fn local_to_utc(&self, local: i64) -> i64 {
        self.0.rules.local_to_utc(local)
    }

    /** True for a zone whose offset is always zero (UTC and its aliases). */
    pub fn is_utc(&self) -> bool {
        self.0.rules == ZoneRules::fixed(0)
    }
}

impl PartialEq for TimeZone {
    fn eq(&self, other: &TimeZone) -> bool {
        Arc::ptr_eq(&self.0, &other.0) || self.0.name == other.0.name
    }
}

impl Eq for TimeZone {}

impl Hash for TimeZone {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.0.name.hash(state);
    }
}

impl fmt::Debug for TimeZone {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "timezone({})", self.0.name)
    }
}

/**
 * The rules of zone `name`: built in for UTC and `Etc/GMT±N`, otherwise read from
 * the zone database. `None` when no such zone exists.
 */
fn load_rules(name: &str) -> Option<ZoneRules> {
    if UTC_NAMES.contains(&name) {
        return Some(ZoneRules::fixed(0));
    }
    if let Some(offset) = etc_gmt_offset(name) {
        return Some(ZoneRules::fixed(offset));
    }
    if !is_valid_zone_name(name) {
        return None;
    }
    let path = find_zone_file(name)?;
    let bytes = std::fs::read(path).ok()?;
    parse_tzif(&bytes).ok()
}

/**
 * The offset of `Etc/GMT+N` (N = 1..=12) or `Etc/GMT-N` (N = 1..=14). The sign is
 * POSIX-style: `Etc/GMT+5` is five hours *behind* UTC.
 */
fn etc_gmt_offset(name: &str) -> Option<i32> {
    let rest = name.strip_prefix("Etc/GMT")?;
    let (sign, digits) = match rest.as_bytes().first()? {
        b'+' => (-1, &rest[1..]),
        b'-' => (1, &rest[1..]),
        _ => return None,
    };
    if digits.is_empty() || digits.starts_with('0') || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let hours: i32 = digits.parse().ok()?;
    let max = if sign < 0 { 12 } else { 14 };
    (1..=max).contains(&hours).then_some(sign * hours * 3600)
}

/**
 * True for a name that can only resolve inside the zone directory: `/`-separated
 * components of letters, digits, `_`, `+`, `-`, and inner `.`, none empty or starting
 * with `.`. This rejects absolute paths and `..` before the file system is touched.
 */
fn is_valid_zone_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 255
        && name.split('/').all(|part| {
            !part.is_empty()
                && !part.starts_with('.')
                && part
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'+' | b'-' | b'.'))
        })
}

/** The zone database directory: `TZDIR` when set, else the first system location that exists. */
fn zone_directory() -> Option<PathBuf> {
    if let Some(dir) = std::env::var_os("TZDIR").filter(|d| !d.is_empty()) {
        return Some(PathBuf::from(dir));
    }
    SYSTEM_ZONEINFO
        .iter()
        .map(PathBuf::from)
        .find(|p| p.is_dir())
}

/**
 * The file of zone `name`, matching every path component by exact name so that a
 * case-insensitive file system does not accept `europe/moscow`.
 */
fn find_zone_file(name: &str) -> Option<PathBuf> {
    let mut path = zone_directory()?;
    for part in name.split('/') {
        if !has_exact_entry(&path, part) {
            return None;
        }
        path.push(part);
    }
    path.is_file().then_some(path)
}

fn has_exact_entry(dir: &Path, name: &str) -> bool {
    match std::fs::read_dir(dir) {
        Ok(entries) => entries.flatten().any(|e| e.file_name() == name),
        Err(_) => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn built_in_zones_need_no_files() {
        assert!(TimeZone::get("Etc/UTC").unwrap().is_utc());
        assert_eq!(TimeZone::get("Etc/UTC").unwrap().name(), "Etc/UTC");
        assert_eq!(TimeZone::get("Etc/GMT+5").unwrap().offset_at(0), -5 * 3600);
        assert_eq!(TimeZone::get("Etc/GMT-14").unwrap().offset_at(0), 14 * 3600);
        for bad in [
            "Etc/GMT+13",
            "Etc/GMT-15",
            "Etc/GMT+05",
            "Etc/GMT+",
            "utc",
            "",
            "/etc/passwd",
            "../x",
            "a//b",
            "Z",
            "+03:00",
        ] {
            assert!(TimeZone::get(bad).is_err(), "{bad:?}");
        }
        assert_ne!(TimeZone::utc(), TimeZone::get("Etc/UTC").unwrap());
    }
}
