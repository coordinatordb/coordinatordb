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
