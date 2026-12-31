/*!
 * Browser sessions backed by the real `coordinatordb client` on a pseudo-terminal.
 *
 * The browser owns only terminal rendering. This manager owns the child process, its
 * native SQL session, bounded output replay, authentication cookie, and idle cleanup.
 */

use crate::log::QueryId;
use coordinator::{DataType, Error, ErrorCode};
use coordinator_fileformat::format::InputFormat;
use portable_pty::{Child, ChildKiller, CommandBuilder, MasterPty, PtySize, native_pty_system};
use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, PoisonError, RwLock, Weak};
use std::thread;
use std::time::{Duration, Instant};
use subtle::ConstantTimeEq;
use tokio::sync::broadcast;
use url::Url;

/** The browser reconnects to the same console for this long after its last activity. */
pub(crate) const IDLE_TIMEOUT: Duration = Duration::from_secs(30 * 60);
/** Raw terminal bytes retained for a reconnecting browser. */
const REPLAY_BYTES: usize = 4 * 1024 * 1024;
/** Output chunks buffered for each browser before it is considered too slow. */
const OUTPUT_CHUNKS: usize = 256;
/** Maximum simultaneous Playground console child processes across all users. */
const MAX_PLAYGROUND_SESSIONS_TOTAL: usize = 64;
/** Maximum simultaneous Playground console child processes per authenticated user. */
const MAX_PLAYGROUND_SESSIONS_PER_USER: usize = 16;
/** The HttpOnly cookie that authenticates a WebSocket reconnect. */
pub(crate) const SESSION_COOKIE: &str = "coordinatordb_playground";

/** Credentials captured from the authenticated session-creation request. */
#[derive(Clone)]
pub(crate) struct ConsoleCredentials {
    pub username: String,
    pub password: String,
}

/** The identifier and one-time cookie value of a new browser console. */
pub(crate) struct ConsoleTicket {
    pub id: String,
    pub token: String,
}

/** A temporary upload that has not yet been published under its final name. */
pub(crate) struct UploadTarget {
    pub id: String,
    pub user: String,
    pub temporary: PathBuf,
    pub max_file_size: u64,
}

/** A published file waiting for its CTAS in the same native console session. */
#[derive(Clone)]
pub(crate) struct ImportTarget {
    pub relative_path: String,
    pub table_base: String,
    pub format: InputFormat,
}

struct PendingImport {
    user: String,
    file: PathBuf,
    target: ImportTarget,
    created: Instant,
}

/** Metadata returned after a completed upload. */
pub(crate) struct UploadedFile {
    pub id: String,
    pub file_name: String,
    pub table_base: String,
}

pub(crate) struct FileMetadata {
    pub file_name: String,
    pub size: u64,
}

pub(crate) struct ConsoleSession {
    user: String,
    token: String,
    child: Mutex<Box<dyn Child>>,
    killer: Mutex<Box<dyn ChildKiller + Send + Sync>>,
    master: Mutex<Box<dyn MasterPty>>,
    writer: Mutex<Box<dyn Write + Send>>,
    output: broadcast::Sender<Vec<u8>>,
    replay: Mutex<Vec<u8>>,
    password_prompt: (Mutex<bool>, Condvar),
    last_activity: Mutex<Instant>,
    alive: AtomicBool,
}

impl ConsoleSession {
    fn start(
        executable: &Path,
        native: SocketAddr,
        root: &Path,
        credentials: ConsoleCredentials,
        ask_password: bool,
        tls_ca: Option<&Path>,
    ) -> Result<Arc<Self>, Error> {
        let home = root
            .join("homes")
            .join(user_directory(&credentials.username));
        std::fs::create_dir_all(&home)?;
        let pair = native_pty_system()
            .openpty(PtySize {
                rows: 40,
                cols: 120,
                pixel_width: 0,
                pixel_height: 0,
            })
            .map_err(|error| Error::new(ErrorCode::IoError, error.to_string()))?;
        let mut address = native;
        if address.ip().is_unspecified() {
            address.set_ip(match address {
                SocketAddr::V4(_) => IpAddr::V4(Ipv4Addr::LOCALHOST),
                SocketAddr::V6(_) => IpAddr::V6(Ipv6Addr::LOCALHOST),
            });
        }
        let mut connection = Url::parse(&format!("coordinatordb://{address}/default"))
            .expect("a socket address is a valid connection authority");
        connection
            .set_username(&credentials.username)
            .map_err(|_| {
                Error::new(ErrorCode::ConfigurationError, "invalid Playground username")
            })?;
        if let Some(certificate) = tls_ca {
            connection
                .query_pairs_mut()
                .append_pair("tls", "true")
                .append_pair("tls_ca", &certificate.to_string_lossy());
        }
        let mut command = CommandBuilder::new(executable);
        command.args(["client", "--tcp", connection.as_str()]);
        if ask_password {
            command.arg("--ask-password");
        }
        command.env("HOME", &home);
        command.env("USERPROFILE", &home);
        command.env("TERM", "xterm-256color");
        command.env("COORDINATORDB_PLAYGROUND", "1");
        command.cwd(&home);
        let child = pair
            .slave
            .spawn_command(command)
            .map_err(|error| Error::new(ErrorCode::IoError, error.to_string()))?;
        let killer = child.clone_killer();
        let mut reader = pair
            .master
            .try_clone_reader()
            .map_err(|error| Error::new(ErrorCode::IoError, error.to_string()))?;
        let writer = pair
            .master
            .take_writer()
            .map_err(|error| Error::new(ErrorCode::IoError, error.to_string()))?;
        let (output, _) = broadcast::channel(OUTPUT_CHUNKS);
        let session = Arc::new(Self {
            user: credentials.username,
            token: random_token(),
            child: Mutex::new(child),
            killer: Mutex::new(killer),
            master: Mutex::new(pair.master),
            writer: Mutex::new(writer),
            output,
            replay: Mutex::new(Vec::new()),
            password_prompt: (Mutex::new(false), Condvar::new()),
            last_activity: Mutex::new(Instant::now()),
            alive: AtomicBool::new(true),
        });
        let weak = Arc::downgrade(&session);
        thread::Builder::new()
            .name("playground-output".to_owned())
            .spawn(move || {
                let mut buffer = [0; 16 * 1024];
                loop {
                    match reader.read(&mut buffer) {
                        Ok(0) => break,
                        Ok(read) => {
                            let Some(session) = weak.upgrade() else { break };
                            session.publish(&buffer[..read]);
                        }
                        Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                        Err(_) => break,
                    }
                }
                if let Some(session) = weak.upgrade() {
                    session.alive.store(false, Ordering::Release);
                    // Wake any startup password wait immediately instead of waiting for timeout.
                    let _guard = session
                        .password_prompt
                        .0
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner);
                    session.password_prompt.1.notify_all();
                }
            })?;
        if ask_password {
            let prompted = session
                .password_prompt
                .0
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let prompted = session
                .password_prompt
                .1
                .wait_timeout_while(prompted, Duration::from_secs(5), |prompted| {
                    !*prompted && session.alive.load(Ordering::Acquire)
                })
                .map_err(|error| Error::new(ErrorCode::TimeoutExceeded, error.to_string()))?;
            if !*prompted.0 {
                return Err(Error::new(
                    ErrorCode::TimeoutExceeded,
                    "CoordinatorDB client did not request its password",
                ));
            }
            let mut writer = session
                .writer
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            writer.write_all(credentials.password.as_bytes())?;
            writer.write_all(b"\n")?;
            writer.flush()?;
        }
        Ok(session)
    }

    fn publish(&self, bytes: &[u8]) {
        *self
            .last_activity
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Instant::now();
        let mut replay = self.replay.lock().unwrap_or_else(PoisonError::into_inner);
        replay.extend_from_slice(bytes);
        let mut prompted = self
            .password_prompt
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if !*prompted
            && replay
                .windows(b"Password:".len())
                .any(|window| window == b"Password:")
        {
            *prompted = true;
            self.password_prompt.1.notify_all();
        }
        if replay.len() > REPLAY_BYTES {
            let excess = replay.len() - REPLAY_BYTES;
            replay.drain(..excess);
        }
        let _ = self.output.send(bytes.to_vec());
    }

    fn subscribe(&self) -> (Vec<u8>, broadcast::Receiver<Vec<u8>>) {
        let replay = self.replay.lock().unwrap_or_else(PoisonError::into_inner);
        let receiver = self.output.subscribe();
        (replay.clone(), receiver)
    }

    fn input(&self, bytes: &[u8]) -> std::io::Result<()> {
        *self
            .last_activity
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Instant::now();
        let mut writer = self.writer.lock().unwrap_or_else(PoisonError::into_inner);
        writer.write_all(bytes)?;
        writer.flush()
    }

    fn resize(&self, columns: u16, rows: u16) -> Result<(), Error> {
        self.master
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .resize(PtySize {
                rows,
                cols: columns,
                pixel_width: 0,
                pixel_height: 0,
            })
            .map_err(|error| Error::new(ErrorCode::IoError, error.to_string()))
    }

    fn expired(&self) -> bool {
        !self.alive.load(Ordering::Acquire)
            || self
                .last_activity
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .elapsed()
                >= IDLE_TIMEOUT
    }
}

impl Drop for ConsoleSession {
    fn drop(&mut self) {
        if let Ok(killer) = self.killer.get_mut() {
            let _ = killer.kill();
        }
        if let Ok(child) = self.child.get_mut() {
            let _ = child.wait();
        }
    }
}

/** Owns every browser console and closes dead or idle children without a new limit. */
pub(crate) struct PlaygroundManager {
    executable: PathBuf,
    native: SocketAddr,
    root: PathBuf,
    files_root: PathBuf,
    access: Arc<coordinator::AccessStore>,
    tls_ca: RwLock<Option<PathBuf>>,
    max_file_size: AtomicU64,
    sessions: Mutex<HashMap<String, Arc<ConsoleSession>>>,
    uploads: Mutex<HashMap<String, PendingImport>>,
    reaper: Mutex<Option<coordinator::ScheduledHandle>>,
}

impl PlaygroundManager {
    /** Start session cleanup. Console processes themselves start on browser demand. */
    pub(crate) fn start(
        native: SocketAddr,
        database: &Path,
        access: Arc<coordinator::AccessStore>,
        tls_ca: Option<PathBuf>,
        max_file_size: u64,
    ) -> Result<Arc<Self>, Error> {
        let root = coordinator_types::database_temp_dir(database, "playground");
        let files_root =
            coordinator_types::database_temp_dir(database, "playground-files").join(".playground");
        let manager = Arc::new(Self {
            executable: std::env::current_exe()?,
            native,
            root,
            files_root,
            access,
            tls_ca: RwLock::new(tls_ca),
            max_file_size: AtomicU64::new(max_file_size),
            sessions: Mutex::new(HashMap::new()),
            uploads: Mutex::new(HashMap::new()),
            reaper: Mutex::new(None),
        });
        let weak: Weak<Self> = Arc::downgrade(&manager);
        let reaper = coordinator::schedule_periodic(
            "playground-reaper",
            Duration::from_secs(1),
            move || {
                if let Some(manager) = weak.upgrade() {
                    manager.reap();
                }
            },
        );
        *manager
            .reaper
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(reaper);
        Ok(manager)
    }

    /** Start a child and return its opaque browser credentials. */
    pub(crate) fn create(
        self: &Arc<Self>,
        credentials: ConsoleCredentials,
    ) -> Result<ConsoleTicket, Error> {
        self.reap();
        {
            let sessions = self.sessions.lock().unwrap_or_else(PoisonError::into_inner);
            if sessions.len() >= MAX_PLAYGROUND_SESSIONS_TOTAL {
                return Err(Error::new(
                    ErrorCode::TooManyConnections,
                    format!(
                        "Too many simultaneous Playground sessions. Maximum: {MAX_PLAYGROUND_SESSIONS_TOTAL}"
                    ),
                ));
            }
            let user_count = sessions
                .values()
                .filter(|s| s.user == credentials.username)
                .count();
            if user_count >= MAX_PLAYGROUND_SESSIONS_PER_USER {
                return Err(Error::new(
                    ErrorCode::TooManyConnections,
                    format!(
                        "Too many simultaneous Playground sessions for user '{}'. Maximum: {MAX_PLAYGROUND_SESSIONS_PER_USER}",
                        credentials.username
                    ),
                ));
            }
        }
        let username = credentials.username.clone();
        let ask_password = !self.access.is_anonymous_mode();
        let tls_ca = self
            .tls_ca
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let session = ConsoleSession::start(
            &self.executable,
            self.native,
            &self.root,
            credentials,
            ask_password,
            tls_ca.as_deref(),
        )?;
        let id = format!("{:032x}", QueryId::random().bits());
        let token = session.token.clone();
        let mut sessions = self.sessions.lock().unwrap_or_else(PoisonError::into_inner);
        let user_count = sessions.values().filter(|s| s.user == username).count();
        if sessions.len() >= MAX_PLAYGROUND_SESSIONS_TOTAL
            || user_count >= MAX_PLAYGROUND_SESSIONS_PER_USER
        {
            drop(sessions);
            drop(session);
            return Err(Error::new(
                ErrorCode::TooManyConnections,
                "Too many simultaneous Playground sessions",
            ));
        }
        sessions.insert(id.clone(), session);
        Ok(ConsoleTicket { id, token })
    }

    /** Whether `user` is still allowed to hold a live Playground session under current RBAC state. */
    fn user_still_active(&self, user: &str) -> bool {
        self.access.is_anonymous_mode() || self.access.check_account_active(user).is_ok()
    }

    /** Update the trusted CA path used by newly spawned Playground console processes. */
    pub(crate) fn update_tls_ca(&self, tls_ca: Option<PathBuf>) {
        *self.tls_ca.write().unwrap_or_else(PoisonError::into_inner) = tls_ca;
    }

    /** Update the maximum Playground file upload size in bytes for subsequent uploads. */
    pub(crate) fn update_max_file_size(&self, max_file_size: u64) {
        self.max_file_size.store(max_file_size, Ordering::Release);
    }

    /** Reissue a tab cookie after reload only to the authenticated session owner. */
    pub(crate) fn attach(&self, id: &str, user: &str) -> Option<ConsoleTicket> {
        if !self.user_still_active(user) {
            return None;
        }
        let sessions = self.sessions.lock().unwrap_or_else(PoisonError::into_inner);
        sessions.get(id).and_then(|session| {
            (session.alive.load(Ordering::Acquire) && session.user == user).then(|| ConsoleTicket {
                id: id.to_owned(),
                token: session.token.clone(),
            })
        })
    }

    /** Resolve a WebSocket cookie to its user-bound live console. */
    pub(crate) fn authorize(&self, id: &str, token: &str) -> Option<Arc<ConsoleSession>> {
        let sessions = self.sessions.lock().unwrap_or_else(PoisonError::into_inner);
        sessions
            .get(id)
            .filter(|session| {
                session.alive.load(Ordering::Acquire)
                    && self.user_still_active(&session.user)
                    && bool::from(session.token.as_bytes().ct_eq(token.as_bytes()))
            })
            .cloned()
    }

    /** Close a console after authenticating its owner through the normal HTTP policy. */
    pub(crate) fn close(&self, id: &str, user: &str) -> bool {
        let removed = {
            let mut sessions = self.sessions.lock().unwrap_or_else(PoisonError::into_inner);
            if sessions.get(id).is_some_and(|session| session.user == user) {
                sessions.remove(id)
            } else {
                None
            }
        };
        // Drop outside `self.sessions` so `child.wait()` in `ConsoleSession::drop` never blocks other users.
        removed.is_some()
    }

    /** Create a unique temporary destination; the request body never chooses a host path. */
    pub(crate) fn begin_upload(&self, user: &str, name: &str) -> Result<UploadTarget, Error> {
        validate_file_name(name)?;
        let format = coordinator_fileformat::format::InputFormat::for_path(name)?;
        if !matches!(
            format.name(),
            "arrow_file"
                | "arrow_stream"
                | "csv"
                | "tsv"
                | "json_lines"
                | "message_pack"
                | "numpy"
                | "parquet"
        ) {
            return Err(Error::new(
                ErrorCode::UnsupportedFeature,
                "Playground import requires a format with automatic schema inference",
            ));
        }
        let id = random_token();
        let root = self.user_files(user);
        std::fs::create_dir_all(&root)?;
        Ok(UploadTarget {
            temporary: root.join(format!(".upload-{id}")),
            id,
            user: user.to_owned(),
            max_file_size: self.max_file_size.load(Ordering::Acquire),
        })
    }

    /** Atomically publish a fully streamed upload without replacing an existing file. */
    pub(crate) fn finish_upload(
        &self,
        target: UploadTarget,
        requested_name: &str,
    ) -> Result<UploadedFile, Error> {
        validate_file_name(requested_name)?;
        let root = self.user_files(&target.user);
        let (parent, leaf) = requested_name
            .rsplit_once('/')
            .map_or(("", requested_name), |(parent, leaf)| (parent, leaf));
        let mut directory = root.clone();
        if !parent.is_empty() {
            directory.push(parent);
            std::fs::create_dir_all(&directory)?;
        }
        ensure_inside(&root, &directory)?;
        let stem = table_stem(leaf);
        let format = InputFormat::for_path(requested_name)?;
        for suffix in 0u64.. {
            let name = if suffix == 0 {
                leaf.to_owned()
            } else {
                format!("{stem}-{suffix}{}", file_suffix(leaf))
            };
            let file = directory.join(&name);
            match std::fs::hard_link(&target.temporary, &file) {
                Ok(()) => {
                    std::fs::remove_file(&target.temporary)?;
                    let relative = if parent.is_empty() {
                        name.clone()
                    } else {
                        format!("{parent}/{name}")
                    };
                    let relative_path =
                        format!(".playground/{}/{relative}", user_directory(&target.user));
                    let table_base = if suffix == 0 {
                        stem
                    } else {
                        format!("{stem}_{suffix}")
                    };
                    let format = import_format(&file, format);
                    self.uploads
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .insert(
                            target.id.clone(),
                            PendingImport {
                                user: target.user.clone(),
                                file,
                                target: ImportTarget {
                                    relative_path,
                                    table_base: table_base.clone(),
                                    format,
                                },
                                created: Instant::now(),
                            },
                        );
                    return Ok(UploadedFile {
                        id: target.id,
                        file_name: relative,
                        table_base,
                    });
                }
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(error.into()),
            }
        }
        unreachable!("u64 file suffix space is finite")
    }

    /** Return an import only to the user who uploaded it. */
    pub(crate) fn import_target(&self, id: &str, user: &str) -> Result<ImportTarget, Error> {
        self.uploads
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(id)
            .filter(|pending| pending.user == user)
            .map(|pending| pending.target.clone())
            .ok_or_else(|| Error::new(ErrorCode::InvalidArgument, "Playground upload not found"))
    }

    /** Commit the file on success or remove the new file after any failed import. */
    pub(crate) fn finish_import(&self, id: &str, user: &str, succeeded: bool) {
        let pending = {
            let mut uploads = self.uploads.lock().unwrap_or_else(PoisonError::into_inner);
            if uploads.get(id).is_some_and(|pending| pending.user == user) {
                uploads.remove(id)
            } else {
                None
            }
        };
        if let Some(pending) = pending
            && !succeeded
        {
            let _ = std::fs::remove_file(pending.file);
        }
    }

    /** List only regular files below the authenticated user's private root. */
    pub(crate) fn files(&self, user: &str) -> Result<Vec<FileMetadata>, Error> {
        let root = self.user_files(user);
        if !root.exists() {
            return Ok(Vec::new());
        }
        let mut files = Vec::new();
        collect_files(&root, &root, &mut files)?;
        files.sort_by(|a, b| a.file_name.cmp(&b.file_name));
        Ok(files)
    }

    /** Resolve a regular, non-symlink file for a streaming download. */
    pub(crate) fn file(&self, user: &str, name: &str) -> Result<PathBuf, Error> {
        let path = self.resolve_file(user, name)?;
        let metadata = std::fs::symlink_metadata(&path)?;
        if !metadata.is_file() || metadata.file_type().is_symlink() {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                "Playground file not found",
            ));
        }
        Ok(path)
    }

    /** Delete one file without touching a table created from it. */
    pub(crate) fn delete_file(&self, user: &str, name: &str) -> Result<(), Error> {
        let path = self.file(user, name)?;
        std::fs::remove_file(&path)?;
        // Drop any pending import pointing at this path so the idle reaper cannot later
        // delete a newly uploaded file that reused the same name.
        self.uploads
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|_, pending| !(pending.user == user && pending.file == path));
        Ok(())
    }

    /** Delete all of one user's files without touching their tables. */
    pub(crate) fn delete_files(&self, user: &str) -> Result<(), Error> {
        let root = self.user_files(user);
        if root.exists() {
            for file in self.files(user)? {
                self.delete_file(user, &file.file_name)?;
            }
        }
        self.uploads
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|_, pending| pending.user != user);
        Ok(())
    }

    fn resolve_file(&self, user: &str, name: &str) -> Result<PathBuf, Error> {
        validate_file_name(name)?;
        let root = self.user_files(user);
        let path = root.join(name);
        ensure_inside(&root, &path)?;
        Ok(path)
    }

    fn user_files(&self, user: &str) -> PathBuf {
        self.files_root.join(user_directory(user))
    }

    fn reap(&self) {
        // Collect expired sessions under the lock and drop them outside so `child.wait()`
        // never stalls concurrent session lookups or creation.
        let expired: Vec<Arc<ConsoleSession>> = {
            let mut sessions = self.sessions.lock().unwrap_or_else(PoisonError::into_inner);
            let ids: Vec<String> = sessions
                .iter()
                .filter(|(_, session)| session.expired() || !self.user_still_active(&session.user))
                .map(|(id, _)| id.clone())
                .collect();
            ids.into_iter()
                .filter_map(|id| sessions.remove(&id))
                .collect()
        };
        drop(expired);
        let expired_uploads: Vec<PendingImport> = {
            let mut uploads = self.uploads.lock().unwrap_or_else(PoisonError::into_inner);
            let expired: Vec<String> = uploads
                .iter()
                .filter(|(_, pending)| pending.created.elapsed() >= IDLE_TIMEOUT)
                .map(|(id, _)| id.clone())
                .collect();
            expired
                .into_iter()
                .filter_map(|id| uploads.remove(&id))
                .collect()
        };
        for pending in expired_uploads {
            let _ = std::fs::remove_file(pending.file);
        }
    }
}

impl Drop for PlaygroundManager {
    fn drop(&mut self) {
        let reaper = self
            .reaper
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(reaper) = reaper {
            reaper.stop();
        }
        let drained: Vec<Arc<ConsoleSession>> = self
            .sessions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .drain()
            .map(|(_, session)| session)
            .collect();
        drop(drained);
    }
}

/** Extract the session cookie without accepting credentials from the URL. */
pub(crate) fn session_token(headers: &axum::http::HeaderMap) -> Option<&str> {
    let cookies = headers.get(axum::http::header::COOKIE)?.to_str().ok()?;
    cookies.split(';').find_map(|cookie| {
        let (name, value) = cookie.trim().split_once('=')?;
        (name == SESSION_COOKIE).then_some(value)
    })
}

/** A stable, path-safe directory name that does not reveal the username. */
pub(crate) fn user_directory(user: &str) -> String {
    coordinator_types::playground_user_directory(user)
}

/** Generate 256 bits of opaque session material without putting it in a URL. */
fn random_token() -> String {
    format!(
        "{:032x}{:032x}",
        QueryId::random().bits(),
        QueryId::random().bits()
    )
}

fn validate_file_name(name: &str) -> Result<(), Error> {
    let valid = !name.is_empty()
        && name.len() <= 4096
        && !name.ends_with('/')
        && !name.contains("//")
        && !name.contains(['\\', '\0'])
        && !name.chars().any(char::is_control)
        && Path::new(name).components().all(|component| {
            matches!(component, std::path::Component::Normal(part) if part != "." && part != "..")
        });
    if valid {
        Ok(())
    } else {
        Err(Error::new(
            ErrorCode::InvalidArgument,
            "Playground file name must be a safe relative path",
        ))
    }
}

/** Ensure canonicalization cannot escape the user's root through a symlink. */
fn ensure_inside(root: &Path, path: &Path) -> Result<(), Error> {
    let root = std::fs::canonicalize(root)?;
    let path = std::fs::canonicalize(path)?;
    if path.starts_with(root) {
        Ok(())
    } else {
        Err(Error::new(
            ErrorCode::AccessDenied,
            "Playground file path is outside its user root",
        ))
    }
}

fn collect_files(
    root: &Path,
    directory: &Path,
    files: &mut Vec<FileMetadata>,
) -> Result<(), Error> {
    for entry in std::fs::read_dir(directory)? {
        let entry = entry?;
        let metadata = std::fs::symlink_metadata(entry.path())?;
        if metadata.file_type().is_symlink() {
            continue;
        }
        if metadata.is_dir() {
            collect_files(root, &entry.path(), files)?;
        } else if metadata.is_file() {
            let file_name = entry
                .path()
                .strip_prefix(root)
                .expect("recursive file remains below its root")
                .to_string_lossy()
                .replace('\\', "/");
            if !file_name.starts_with(".upload-") {
                files.push(FileMetadata {
                    file_name,
                    size: metadata.len(),
                });
            }
        }
    }
    Ok(())
}

/** Select named CSV/TSV columns when treating the first record as a header improves the inferred schema. */
fn import_format(path: &Path, format: InputFormat) -> InputFormat {
    let header_name = match format.name() {
        "csv" => "csv_with_column_names",
        "tsv" => "tsv_with_column_names",
        _ => return format,
    };
    let with_header = InputFormat::resolve(header_name).expect("named delimited formats exist");
    let Ok(plain) = infer_upload_schema(path, format) else {
        return format;
    };
    let Ok(named) = infer_upload_schema(path, with_header) else {
        return format;
    };
    let useful_names = !named.is_empty()
        && named.iter().enumerate().all(|(index, column)| {
            let mut characters = column.name.chars();
            characters
                .next()
                .is_some_and(|character| character.is_alphabetic() || character == '_')
                && characters.all(|character| character.is_alphanumeric() || character == '_')
                && named[..index]
                    .iter()
                    .all(|earlier| earlier.name != column.name)
        });
    let typed_rows = named.iter().any(|column| match &column.data_type {
        DataType::Nothing => false,
        DataType::Nullable(inner) if **inner == DataType::Nothing => false,
        _ => true,
    });
    let better_types = plain.len() == named.len()
        && plain
            .iter()
            .zip(&named)
            .any(|(plain, named)| plain.data_type != named.data_type);
    if useful_names && typed_rows && better_types {
        with_header
    } else {
        format
    }
}

/** Infer an upload preview through the same decoder and compression detection as `file()`. */
fn infer_upload_schema(
    path: &Path,
    format: InputFormat,
) -> coordinator::Result<coordinator_fileformat::input::InputSchema> {
    let file = std::fs::File::open(path)?;
    let reader = std::io::BufReader::new(file);
    let mut reader = coordinator_fileformat::compression::Compression::Auto
        .reader(Box::new(reader), &path.to_string_lossy())?;
    format.infer_schema(
        &mut reader,
        coordinator_fileformat::input::InputConfig::default(),
        &coordinator_fileformat::options::FormatOptions::default(),
    )
}

fn table_stem(file_name: &str) -> String {
    let mut stem = file_name;
    for compression in [".gz", ".zst"] {
        stem = stem.strip_suffix(compression).unwrap_or(stem);
    }
    stem = Path::new(stem)
        .file_stem()
        .and_then(|stem| stem.to_str())
        .unwrap_or(stem);
    let mut name: String = stem
        .chars()
        .map(|character| {
            if character.is_alphanumeric() || character == '_' {
                character
            } else {
                '_'
            }
        })
        .collect();
    if name.is_empty() {
        name = "imported_data".to_owned();
    }
    if name
        .chars()
        .next()
        .is_some_and(|character| character.is_numeric())
    {
        name.insert(0, '_');
    }
    name
}

fn file_suffix(file_name: &str) -> String {
    let (without_compression, compression) = [".gz", ".zst"]
        .iter()
        .find_map(|suffix| file_name.strip_suffix(suffix).map(|name| (name, *suffix)))
        .unwrap_or((file_name, ""));
    match without_compression.rsplit_once('.') {
        Some((_, extension)) => format!(".{extension}{compression}"),
        None => compression.to_owned(),
    }
}

/** Public terminal operations exposed by an authenticated session. */
#[derive(Clone)]
pub(crate) struct ConsoleConnection {
    session: Arc<ConsoleSession>,
}

impl ConsoleConnection {
    pub(crate) fn new(session: Arc<ConsoleSession>) -> Self {
        Self { session }
    }

    pub(crate) fn subscribe(&self) -> (Vec<u8>, broadcast::Receiver<Vec<u8>>) {
        self.session.subscribe()
    }

    pub(crate) fn input(&self, bytes: &[u8]) -> std::io::Result<()> {
        self.session.input(bytes)
    }

    pub(crate) fn resize(&self, columns: u16, rows: u16) -> Result<(), Error> {
        self.session.resize(columns, rows)
    }

    pub(crate) fn is_alive(&self) -> bool {
        self.session.alive.load(Ordering::Acquire)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_manager(base: &Path) -> Arc<PlaygroundManager> {
        PlaygroundManager::start(
            SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
            base,
            coordinator::AccessStore::new_in_memory(),
            None,
            1024 * 1024,
        )
        .unwrap()
    }

    #[test]
    fn validate_file_name_rejects_trailing_and_empty_segments() {
        assert!(validate_file_name("sales.csv").is_ok());
        assert!(validate_file_name("dir/sales.csv").is_ok());
        assert!(validate_file_name("dir/").is_err());
        assert!(validate_file_name("dir//sales.csv").is_err());
        assert!(validate_file_name("../sales.csv").is_err());
    }

    #[test]
    fn duplicate_upload_keeps_matching_table_base_and_owner_isolation() {
        let dir = std::env::temp_dir().join(format!("coordinatordb_pg_{}", random_token()));
        std::fs::create_dir_all(&dir).unwrap();
        let manager = test_manager(&dir);

        let first = manager.begin_upload("alice", "sales.csv").unwrap();
        std::fs::write(&first.temporary, b"a,b\n1,2\n").unwrap();
        let first_done = manager.finish_upload(first, "sales.csv").unwrap();
        assert_eq!(first_done.table_base, "sales");
        assert_eq!(
            manager
                .import_target(&first_done.id, "alice")
                .unwrap()
                .table_base,
            "sales"
        );

        let second = manager.begin_upload("alice", "sales.csv").unwrap();
        std::fs::write(&second.temporary, b"a,b\n3,4\n").unwrap();
        let second_done = manager.finish_upload(second, "sales.csv").unwrap();
        assert_eq!(second_done.table_base, "sales_1");
        assert_eq!(
            manager
                .import_target(&second_done.id, "alice")
                .unwrap()
                .table_base,
            "sales_1"
        );

        // Another user must not be able to remove alice's pending import.
        manager.finish_import(&second_done.id, "bob", false);
        assert_eq!(
            manager
                .import_target(&second_done.id, "alice")
                .unwrap()
                .table_base,
            "sales_1"
        );

        manager.finish_import(&first_done.id, "alice", true);
        manager.finish_import(&second_done.id, "alice", true);
        drop(manager);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn user_still_active_revokes_anonymous_disabled_and_dropped_accounts() {
        let dir = std::env::temp_dir().join(format!("coordinatordb_pg_{}", random_token()));
        std::fs::create_dir_all(&dir).unwrap();
        let access = coordinator::AccessStore::new_in_memory();
        let manager = PlaygroundManager::start(
            SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
            &dir,
            Arc::clone(&access),
            None,
            1024 * 1024,
        )
        .unwrap();

        // Anonymous mode allows default sessions.
        assert!(manager.user_still_active("default"));

        // Creating the first SQL user transitions to enforced mode, immediately revoking
        // anonymous `default` sessions while keeping active SQL users allowed.
        let hash = coordinator::hash_password("pw").unwrap();
        access
            .apply_mutation(&coordinator::AccessMutation::CreateUser {
                name: "admin".to_owned(),
                if_not_exists: false,
                password_hash: Some(hash.clone()),
                is_admin: true,
                is_enabled: true,
                valid_until_ms: None,
            })
            .unwrap();
        access
            .apply_mutation(&coordinator::AccessMutation::CreateUser {
                name: "alice".to_owned(),
                if_not_exists: false,
                password_hash: Some(hash),
                is_admin: false,
                is_enabled: true,
                valid_until_ms: None,
            })
            .unwrap();
        assert!(!manager.user_still_active("default"));
        assert!(manager.user_still_active("alice"));

        // Disabling alice immediately revokes her Playground session eligibility.
        access
            .apply_mutation(&coordinator::AccessMutation::AlterUser {
                name: "alice".to_owned(),
                rename_to: None,
                password_hash: None,
                is_admin: None,
                is_enabled: Some(false),
                valid_until: None,
                acting_user: Some("admin".to_owned()),
            })
            .unwrap();
        assert!(!manager.user_still_active("alice"));

        drop(manager);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
