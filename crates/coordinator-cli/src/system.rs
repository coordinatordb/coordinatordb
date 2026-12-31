/*!
 * Host facts used by the server log and client handshake: the operating system's name,
 * physical memory, current thread, local time, user, hostname, and invoking agent.
 *
 * They come from the C library (`uname`, `sysconf`, `localtime_r`, the thread id
 * and hostname calls), so the module is Unix only, like the engine's positional file I/O.
 * The thread id and hostname are read on macOS and Linux; other targets use fallbacks.
 */

use std::time::{SystemTime, UNIX_EPOCH};

/** A wall-clock time broken down in the host's time zone, to the microsecond. */
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LocalTime {
    pub year: i64,
    /** 1-12. */
    pub month: u8,
    /** 1-31. */
    pub day: u8,
    /** 0-23. */
    pub hour: u8,
    /** 0-59. */
    pub minute: u8,
    /** 0-60; 60 only for a leap second the C library reports. */
    pub second: u8,
    /** 0-999999. */
    pub microsecond: u32,
}

/**
 * Break `time` down in the host's time zone.
 *
 * The zone is the C library's (`TZ`, else `/etc/localtime`). When the C library
 * cannot convert the time, the result is UTC. A time before 1970 (a host clock
 * set wrong) is shown as the epoch.
 *
 * # Examples
 *
 * ```text
 * let now = local_time(SystemTime::now());
 * // LocalTime { year: 2026, month: 10, day: 22, hour: 18, minute: 44, second: 22, microsecond: 729326 }
 * ```
 */
pub fn local_time(time: SystemTime) -> LocalTime {
    let since_epoch = time.duration_since(UNIX_EPOCH).unwrap_or_default();
    let seconds = since_epoch.as_secs();
    let mut local = zoned(seconds).unwrap_or_else(|| utc(seconds));
    local.microsecond = since_epoch.subsec_micros();
    local
}

/**
 * Break `time` down in UTC alongside its Unix timestamp in nanoseconds.
 *
 * Uses pure calendar arithmetic without `localtime_r`, avoiding C-library
 * time-zone locks on high-throughput JSON logging paths. A time before 1970 is
 * clamped to the Unix epoch.
 *
 * # Examples
 *
 * ```text
 * let (utc, ns) = utc_time(SystemTime::now());
 * ```
 */
pub fn utc_time(time: SystemTime) -> (LocalTime, u128) {
    let since_epoch = time.duration_since(UNIX_EPOCH).unwrap_or_default();
    let mut calendar = utc(since_epoch.as_secs());
    calendar.microsecond = since_epoch.subsec_micros();
    (calendar, since_epoch.as_nanos())
}

/**
 * `seconds` since the epoch in the C library's local time zone, or `None` when
 * `localtime_r` fails (a time outside `time_t` or the C library's year range).
 * The microseconds are left at 0.
 */
fn zoned(seconds: u64) -> Option<LocalTime> {
    let seconds = libc::time_t::try_from(seconds).ok()?;
    // SAFETY: `tm` is plain data, for which all zero bytes are a valid value.
    let mut tm: libc::tm = unsafe { std::mem::zeroed() };
    // SAFETY: both pointers come from live locals; `localtime_r` reads the first
    // and writes only the second (unlike `localtime`, it shares no static buffer
    // between threads).
    if unsafe { libc::localtime_r(&seconds, &mut tm) }.is_null() {
        return None;
    }
    // The C library keeps every field in its documented range, so the narrowing
    // conversions below do not fail; if one did, the caller would fall back to UTC.
    Some(LocalTime {
        year: i64::from(tm.tm_year) + 1900,
        month: u8::try_from(tm.tm_mon + 1).ok()?,
        day: u8::try_from(tm.tm_mday).ok()?,
        hour: u8::try_from(tm.tm_hour).ok()?,
        minute: u8::try_from(tm.tm_min).ok()?,
        second: u8::try_from(tm.tm_sec).ok()?,
        microsecond: 0,
    })
}

/**
 * `seconds` since the epoch as a UTC calendar time, with the microseconds left at
 * 0.
 *
 * The date is Howard Hinnant's `civil_from_days`: count days from 0000-03-01, so
 * that the leap day ends the year, and split them into 400-year eras of 146097
 * days, years, and five-month cycles of 153 days.
 *
 * # Examples
 *
 * ```text
 * utc(951_782_400) // 2000-02-29 00:00:00
 * ```
 */
fn utc(seconds: u64) -> LocalTime {
    let (days, time_of_day) = (seconds / 86_400, seconds % 86_400);
    // The day 0000-03-01 is 719468 days before the epoch.
    let shifted = days + 719_468;
    let era = shifted / 146_097;
    let day_of_era = shifted % 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    // Months counted from March: 0 is March, 11 is February.
    let month_from_march = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_from_march + 2) / 5 + 1;
    let month = if month_from_march < 10 {
        month_from_march + 3
    } else {
        month_from_march - 9
    };
    // January and February belong to the next calendar year.
    let year = era * 400 + year_of_era + u64::from(month <= 2);
    // Every value below fits its field: `seconds` is at most `u64::MAX`, so
    // `year` is at most about 5.8 * 10^11, and the other fields are in range.
    LocalTime {
        year: year as i64,
        month: month as u8,
        day: day as u8,
        hour: (time_of_day / 3_600) as u8,
        minute: (time_of_day / 60 % 60) as u8,
        second: (time_of_day % 60) as u8,
        microsecond: 0,
    }
}

/** The operating-system user running the client, when the environment exposes it. */
pub fn os_user() -> String {
    std::env::var("USER")
        .or_else(|_| std::env::var("LOGNAME"))
        .unwrap_or_default()
}

/** The client machine's hostname, or an empty string when it cannot be read. */
pub fn hostname() -> String {
    coordinator::hostname().to_owned()
}

/** The AI agent that invoked the client, detected from its environment when present. */
pub fn client_agent() -> String {
    if let Ok(agent) = std::env::var("COORDINATOR_CLIENT_AGENT") {
        return agent;
    }
    for (variable, agent) in [
        ("CLAUDECODE", "claude-code"),
        ("CURSOR", "cursor"),
        ("KIMI_CODE", "kimi-code"),
        ("CODEX", "codex"),
    ] {
        if std::env::var_os(variable).is_some_and(|value| !value.is_empty()) {
            return agent.to_owned();
        }
    }
    String::new()
}

/**
 * The id the kernel gives the calling thread, unique across the system: the
 * `tid` that `lldb` shows on macOS, the thread's entry in `/proc/<pid>/task` (and
 * the PID column of `top -H`) on Linux. It is looked up once per thread.
 *
 * On other Unix systems the id is a process-wide counter: 1 for the first thread
 * that asks, 2 for the next, and so on.
 *
 * # Examples
 *
 * ```text
 * thread_id() // 37071306
 * ```
 */
pub fn thread_id() -> u64 {
    coordinator::thread_id()
}

/**
 * The name of the operating system kernel, as `uname -s` prints it: `Darwin` on
 * macOS, `Linux` on Linux.
 *
 * When `uname` fails, the result is Rust's name for the target operating system
 * (`macos`, `linux`, ...).
 */
pub fn os_name() -> String {
    uname_sysname().unwrap_or_else(|| std::env::consts::OS.to_owned())
}

/** `uname().sysname`, or `None` when the call fails or the name is empty. */
fn uname_sysname() -> Option<String> {
    // SAFETY: `utsname` is plain data, for which all zero bytes are a valid value.
    let mut name: libc::utsname = unsafe { std::mem::zeroed() };
    // SAFETY: `name` is a live local; `uname` only writes it.
    if unsafe { libc::uname(&mut name) } != 0 {
        return None;
    }
    // `c_char` is `i8` or `u8` by platform (`u8` on ARM Linux); the byte round trip
    // keeps the bits either way, where `as u8` would be a needless cast on ARM.
    let bytes: Vec<u8> = name
        .sysname
        .iter()
        .map(|byte| u8::from_ne_bytes(byte.to_ne_bytes()))
        .take_while(|&byte| byte != 0)
        .collect();
    (!bytes.is_empty()).then(|| String::from_utf8_lossy(&bytes).into_owned())
}

/**
 * The memory available to this process, in bytes: the physical memory of the
 * host, and on Linux no more than the memory limit of the cgroup mounted at
 * `/sys/fs/cgroup`. Inside a container with its own cgroup namespace (the default
 * of Docker on cgroup v2) that cgroup is the container's, so the result is the
 * container's limit.
 *
 * # Returns
 *
 * `None` when the system does not report its memory (`sysconf` fails, or the
 * system is not macOS or Linux).
 *
 * # Examples
 *
 * ```text
 * physical_memory() // Some(17179869184) on a 16 GiB Mac
 * ```
 */
#[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
pub fn physical_memory() -> Option<u64> {
    // SAFETY: `sysconf` only reads its argument; it returns -1 for an unknown one.
    let (pages, page_size) = unsafe {
        (
            libc::sysconf(libc::_SC_PHYS_PAGES),
            libc::sysconf(libc::_SC_PAGESIZE),
        )
    };
    let total = u64::try_from(pages)
        .ok()?
        .checked_mul(u64::try_from(page_size).ok()?)?;
    #[cfg(any(target_os = "linux", target_os = "android"))]
    let total = cgroup_memory_limit().map_or(total, |limit| total.min(limit));
    Some(total)
}

/** The system does not report its memory here (see the other `physical_memory`). */
#[cfg(not(any(target_vendor = "apple", target_os = "linux", target_os = "android")))]
pub fn physical_memory() -> Option<u64> {
    None
}

/**
 * Logical CPU cores available to this process, respecting OS affinity and container quotas
 * when supported by the Rust standard library.
 */
pub fn cpu_cores() -> usize {
    std::thread::available_parallelism()
        .map(std::num::NonZeroUsize::get)
        .unwrap_or(1)
}

/**
 * Soft open-file descriptor limit (`RLIMIT_NOFILE`) for this process, or `None` when
 * the limit is unlimited (`RLIM_INFINITY`) or cannot be read.
 */
#[cfg(unix)]
pub fn open_file_limit() -> Option<usize> {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: `limit` is a live local; `getrlimit` only writes it.
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } != 0 {
        return None;
    }
    if limit.rlim_cur == libc::RLIM_INFINITY {
        return None;
    }
    usize::try_from(limit.rlim_cur).ok()
}

/** Open-file limits are reported on Unix hosts only. */
#[cfg(not(unix))]
pub fn open_file_limit() -> Option<usize> {
    None
}

/**
 * The memory limit of the cgroup mounted at `/sys/fs/cgroup`, in bytes: the
 * smaller of the cgroup v2 file `memory.max` and the cgroup v1 file
 * `memory/memory.limit_in_bytes`, whichever exist.
 *
 * `None` when neither file holds a number. An unlimited cgroup writes `max` (v2,
 * not a number) or a value near `i64::MAX` (v1, larger than any physical memory),
 * so it never lowers the result of [`physical_memory`].
 */
#[cfg(any(target_os = "linux", target_os = "android"))]
fn cgroup_memory_limit() -> Option<u64> {
    [
        "/sys/fs/cgroup/memory.max",
        "/sys/fs/cgroup/memory/memory.limit_in_bytes",
    ]
    .into_iter()
    .filter_map(|path| {
        std::fs::read_to_string(path)
            .ok()?
            .trim()
            .parse::<u64>()
            .ok()
    })
    .min()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn utc_breaks_down_calendar_dates() {
        let date = |seconds| {
            let time = utc(seconds);
            (
                time.year,
                time.month,
                time.day,
                time.hour,
                time.minute,
                time.second,
            )
        };
        assert_eq!(date(0), (1970, 1, 1, 0, 0, 0));
        // A leap day, and the last second of a leap year.
        assert_eq!(date(951_782_400), (2000, 2, 29, 0, 0, 0));
        assert_eq!(date(978_307_199), (2000, 12, 31, 23, 59, 59));
        // The first second past the 32-bit `time_t` range.
        assert_eq!(date(2_147_483_648), (2038, 1, 19, 3, 14, 8));
        // 2100 is not a leap year: February 28 is followed by March 1.
        assert_eq!(date(4_107_456_000), (2100, 2, 28, 0, 0, 0));
        assert_eq!(date(4_107_542_400), (2100, 3, 1, 0, 0, 0));
    }

    #[test]
    fn local_time_keeps_the_microseconds() {
        let time = local_time(UNIX_EPOCH + Duration::from_micros(1_500_123));
        assert_eq!(time.microsecond, 500_123);
        // Before the epoch: shown as the epoch.
        assert_eq!(
            local_time(UNIX_EPOCH - Duration::from_micros(1)),
            local_time(UNIX_EPOCH)
        );
    }

    #[test]
    fn utc_time_returns_calendar_and_nanoseconds() {
        let (calendar, ns) = utc_time(UNIX_EPOCH + Duration::new(951_782_400, 123_456_789));
        assert_eq!(
            calendar,
            LocalTime {
                year: 2000,
                month: 2,
                day: 29,
                hour: 0,
                minute: 0,
                second: 0,
                microsecond: 123_456,
            }
        );
        assert_eq!(ns, 951_782_400_123_456_789);
        assert_eq!(
            utc_time(UNIX_EPOCH - Duration::from_micros(1)),
            utc_time(UNIX_EPOCH)
        );
    }

    #[test]
    fn thread_ids_are_stable_per_thread_and_distinct_across_threads() {
        let main = thread_id();
        assert_ne!(main, 0);
        assert_eq!(thread_id(), main);
        let other = std::thread::spawn(thread_id).join().unwrap();
        assert_ne!(other, main);
    }

    #[test]
    fn os_name_is_what_uname_prints() {
        let output = std::process::Command::new("uname")
            .arg("-s")
            .output()
            .unwrap();
        assert_eq!(
            os_name(),
            String::from_utf8(output.stdout).unwrap().trim_end()
        );
    }

    #[test]
    #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
    fn physical_memory_is_reported() {
        assert!(physical_memory().is_some_and(|bytes| bytes > 0));
    }

    #[test]
    fn cpu_cores_is_positive() {
        assert!(cpu_cores() >= 1);
    }
}
