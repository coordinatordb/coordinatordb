/*! Operating-system services shared by query introspection and the server log. */

/** The kernel thread id, looked up once per thread. */
pub fn thread_id() -> u64 {
    thread_local! {
        static ID: u64 = os_thread_id();
    }
    ID.with(|id| *id)
}

#[cfg(target_vendor = "apple")]
fn os_thread_id() -> u64 {
    let mut id = 0;
    // SAFETY: the calling thread and `id` are alive for the call; only `id` is written.
    unsafe { libc::pthread_threadid_np(libc::pthread_self(), &mut id) };
    id
}

#[cfg(any(target_os = "linux", target_os = "android"))]
fn os_thread_id() -> u64 {
    // SAFETY: `gettid` takes no arguments, touches no memory, and cannot fail.
    unsafe { libc::syscall(libc::SYS_gettid) as u64 }
}

#[cfg(not(any(target_vendor = "apple", target_os = "linux", target_os = "android")))]
fn os_thread_id() -> u64 {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

/** Random bytes from the operating system, or `None` when none are available. */
#[cfg(target_vendor = "apple")]
pub fn random_bytes() -> Option<[u8; 32]> {
    let mut bytes = [0; 32];
    // SAFETY: `bytes` is a live 32-byte buffer and the request is below the API limit.
    (unsafe { libc::getentropy(bytes.as_mut_ptr().cast(), bytes.len()) } == 0).then_some(bytes)
}

#[cfg(any(target_os = "linux", target_os = "android"))]
pub fn random_bytes() -> Option<[u8; 32]> {
    let mut bytes = [0; 32];
    // SAFETY: `bytes` is a live 32-byte buffer; flags and length are valid.
    let read = unsafe { libc::syscall(libc::SYS_getrandom, bytes.as_mut_ptr(), bytes.len(), 0) };
    (usize::try_from(read).ok() == Some(bytes.len())).then_some(bytes)
}

#[cfg(not(any(target_vendor = "apple", target_os = "linux", target_os = "android")))]
pub fn random_bytes() -> Option<[u8; 32]> {
    None
}

/**
 * The operating-system hostname of the local machine, looked up once per process.
 *
 * # Returns
 *
 * A cached UTF-8 hostname string slice, or an empty string if the OS call fails.
 *
 * # Examples
 *
 * ```
 * let _name: &str = coordinator_system::hostname();
 * ```
 */
pub fn hostname() -> &'static str {
    use std::sync::OnceLock;
    static HOSTNAME: OnceLock<String> = OnceLock::new();
    HOSTNAME.get_or_init(os_hostname).as_str()
}

#[cfg(unix)]
fn os_hostname() -> String {
    let mut bytes = [0u8; 256];
    // SAFETY: `bytes` is a live buffer of the passed size; the result is NUL-terminated.
    if unsafe { libc::gethostname(bytes.as_mut_ptr().cast(), bytes.len()) } != 0 {
        return String::new();
    }
    let len = bytes
        .iter()
        .position(|byte| *byte == 0)
        .unwrap_or(bytes.len());
    String::from_utf8_lossy(&bytes[..len]).into_owned()
}

#[cfg(not(unix))]
fn os_hostname() -> String {
    std::env::var("COMPUTERNAME").unwrap_or_default()
}

/**
 * Point-in-time operating system resource snapshot for the current process.
 *
 * Each field is `Option<_>` so targets where an OS query is unavailable or unsupported
 * gracefully omit that metric instead of returning synthetic zeros.
 */
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct ProcessMetrics {
    /** Current resident set size (RSS) in bytes. */
    pub resident_memory_bytes: Option<u64>,
    /** Cumulative user-mode CPU time in seconds. */
    pub cpu_user_seconds: Option<f64>,
    /** Cumulative kernel-mode CPU time in seconds. */
    pub cpu_system_seconds: Option<f64>,
    /** Currently open file descriptors held by this process. */
    pub open_fds: Option<u64>,
    /** Soft file descriptor limit (`RLIMIT_NOFILE`). */
    pub max_fds: Option<u64>,
}

impl ProcessMetrics {
    /**
     * Combined user and kernel CPU time in seconds, when both components are available.
     *
     * # Returns
     *
     * `Some(user + system)` or `None` if either CPU time component is unavailable.
     */
    pub fn cpu_total_seconds(&self) -> Option<f64> {
        Some(self.cpu_user_seconds? + self.cpu_system_seconds?)
    }
}

/**
 * Soft open-file descriptor limit (`RLIMIT_NOFILE`) for this process, or `None` when
 * the limit is unlimited (`RLIM_INFINITY`) or cannot be read.
 *
 * # Returns
 *
 * Soft file descriptor limit as `u64`, or `None` when unbounded or unsupported.
 */
#[cfg(unix)]
pub fn open_file_limit() -> Option<u64> {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: `limit` is a live local; `getrlimit` writes only into `limit`.
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } != 0 {
        return None;
    }
    if limit.rlim_cur == libc::RLIM_INFINITY {
        return None;
    }
    // `rlim_t` is `u64` on 64-bit Unix and `u32` on 32-bit Unix; keep the fallible conversion portable.
    #[allow(clippy::useless_conversion)]
    u64::try_from(limit.rlim_cur).ok()
}

/** Open-file descriptor limits are queried on Unix targets only. */
#[cfg(not(unix))]
pub fn open_file_limit() -> Option<u64> {
    None
}

/**
 * Capture a point-in-time operating system resource snapshot for this process:
 * resident memory (RSS), user/system CPU seconds, open file descriptors, and soft FD limit.
 *
 * # Returns
 *
 * [`ProcessMetrics`] with every supported OS metric populated and unsupported fields set to `None`.
 *
 * # Examples
 *
 * ```
 * let metrics = coordinator_system::process_metrics();
 * assert!(metrics.cpu_user_seconds.is_none_or(|v| v >= 0.0));
 * ```
 */
pub fn process_metrics() -> ProcessMetrics {
    let (cpu_user_seconds, cpu_system_seconds) = os_cpu_times();
    ProcessMetrics {
        resident_memory_bytes: os_resident_memory_bytes(),
        cpu_user_seconds,
        cpu_system_seconds,
        open_fds: os_open_fds(),
        max_fds: open_file_limit(),
    }
}

#[cfg(unix)]
fn os_cpu_times() -> (Option<f64>, Option<f64>) {
    // SAFETY: `libc::rusage` is a plain C struct; all-zero bytes are a valid initial state.
    let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
    // SAFETY: `usage` is a live local; `getrusage(RUSAGE_SELF, ...)` writes only into `usage`.
    if unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut usage) } != 0 {
        return (None, None);
    }
    let to_secs = |tv: libc::timeval| -> Option<f64> {
        if tv.tv_sec < 0 || tv.tv_usec < 0 {
            return None;
        }
        Some(tv.tv_sec as f64 + (tv.tv_usec as f64) / 1_000_000.0)
    };
    (to_secs(usage.ru_utime), to_secs(usage.ru_stime))
}

#[cfg(not(unix))]
fn os_cpu_times() -> (Option<f64>, Option<f64>) {
    (None, None)
}

#[cfg(any(target_os = "linux", target_os = "android"))]
fn os_resident_memory_bytes() -> Option<u64> {
    let statm = std::fs::read_to_string("/proc/self/statm").ok()?;
    let resident_pages: u64 = statm.split_whitespace().nth(1)?.parse().ok()?;
    // SAFETY: `sysconf(_SC_PAGESIZE)` takes a constant key and touches no caller memory.
    let raw_page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    let page_size = u64::try_from(raw_page_size).ok()?;
    resident_pages.checked_mul(page_size)
}

#[cfg(target_vendor = "apple")]
fn os_resident_memory_bytes() -> Option<u64> {
    // SAFETY: `libc::proc_taskinfo` is a plain C struct; all-zero bytes are valid.
    let mut info: libc::proc_taskinfo = unsafe { std::mem::zeroed() };
    let expected = std::mem::size_of::<libc::proc_taskinfo>() as libc::c_int;
    // SAFETY: `info` is a live local of exact byte length `expected`; `proc_pidinfo` writes at
    // most `expected` bytes into `info` and we verify the returned byte count >= `expected`
    // before reading `info.pti_resident_size`.
    let written = unsafe {
        libc::proc_pidinfo(
            libc::getpid(),
            libc::PROC_PIDTASKINFO,
            0,
            (&mut info as *mut libc::proc_taskinfo).cast::<libc::c_void>(),
            expected,
        )
    };
    if written < expected {
        return None;
    }
    Some(info.pti_resident_size)
}

#[cfg(not(any(target_vendor = "apple", target_os = "linux", target_os = "android")))]
fn os_resident_memory_bytes() -> Option<u64> {
    None
}

#[cfg(any(target_os = "linux", target_os = "android"))]
fn os_open_fds() -> Option<u64> {
    let count = std::fs::read_dir("/proc/self/fd").ok()?.count() as u64;
    Some(count.saturating_sub(1))
}

#[cfg(target_vendor = "apple")]
fn os_open_fds() -> Option<u64> {
    let count = std::fs::read_dir("/dev/fd").ok()?.count() as u64;
    Some(count.saturating_sub(1))
}

#[cfg(not(any(target_vendor = "apple", target_os = "linux", target_os = "android")))]
fn os_open_fds() -> Option<u64> {
    None
}
