/*!
 * Process-shared, crash-safe [`AccessStore`] backed by atomic CRC32C-checked
 * `access/access.bin` persistence on [`coordinator_files::FileStore`].
 *
 * # Ownership & Cycle Safety
 *
 * `AccessStore::open` caches a `Weak<AccessStore>` inside `FileStore::caches()` so every
 * connection to the same database shares one live `AccessStore` without introducing an
 * `Arc` reference cycle back to `FileStore`.
 */

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, PoisonError, RwLock, Weak};

use coordinator_files::FileStore;
use coordinator_types::time::{TimeZone, parse_date_time64, write_date_time64};
use coordinator_types::{
    ActiveRoleSet, Error, ErrorCode, GrantObjectKind, Privilege, Result, RowPolicyDecision,
    RowPolicyOp, RowPolicyPhase,
};

use crate::access::eval::{AccessSnapshot, apply_mutation_to_state, now_utc_ms};
use crate::access::model::{AccessMutation, AuthMode, QuotaRecord, SqlAccessState};
use crate::access::wave2::EffectiveProfile;

const ACCESS_DIR: &str = "access";
const ACCESS_FILE: &str = "access/access.bin";
const ACCESS_TMP: &str = "access/access.bin.tmp";
const ACCESS_MAGIC: &[u8; 10] = b"CDBACCESS1";
const ACCESS_FORMAT_VERSION: u32 = 1;
const HEADER_LEN: usize = 10 + 4 + 4;

/** Weak-reference slot stored inside `FileStore::caches()` to share one store without cycles. */
#[derive(Default)]
struct AccessStoreSlot {
    weak: Mutex<Weak<AccessStore>>,
}

/**
 * Thread-safe, durable RBAC store for one database directory (or in-memory database).
 *
 * - Read path ([`Self::snapshot`], [`Self::authenticate`], `SelectAccess`): clones an
 *   immutable `Arc<AccessSnapshot>` under a brief `RwLock::read` with zero disk I/O.
 * - Write path ([`Self::apply_mutation`], [`Self::replace_sql_state`]): serialized under an
 *   exclusive mutex, atomically persisted with CRC32C and `fsync` before publishing the new
 *   snapshot.
 */
pub struct AccessStore {
    files: Option<Arc<dyn FileStore>>,
    write_lock: Mutex<SqlAccessState>,
    published: RwLock<Arc<AccessSnapshot>>,
}

impl AccessStore {
    /**
     * Open (or return the already-open shared) [`AccessStore`] backed by `files`.
     *
     * Loads and verifies `access/access.bin` when present, or starts with an empty
     * [`SqlAccessState`] (`AuthMode::Anonymous`) when absent.
     *
     * # Errors
     *
     * - `FORMAT_ERROR` (`2000`) - invalid magic, unsupported format version, or corrupt JSON.
     * - `CHECKSUM_DOESNT_MATCH` (`2001`) - CRC32C verification failed.
     * - `IO_ERROR` (`3000`) - file read failure.
     */
    pub fn open(files: Arc<dyn FileStore>) -> Result<Arc<Self>> {
        let slot = files.caches().get::<AccessStoreSlot>();
        let mut guard = slot.weak.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(existing) = guard.upgrade() {
            return Ok(existing);
        }
        let sql_state = read_access_file(files.as_ref())?;
        let snapshot = Arc::new(AccessSnapshot::from_state(&sql_state));
        let store = Arc::new(Self {
            files: Some(files),
            write_lock: Mutex::new(sql_state),
            published: RwLock::new(snapshot),
        });
        *guard = Arc::downgrade(&store);
        Ok(store)
    }

    /** Create an isolated in-memory [`AccessStore`] without a backing [`FileStore`]. */
    pub fn new_in_memory() -> Arc<Self> {
        let sql_state = SqlAccessState::default();
        let snapshot = Arc::new(AccessSnapshot::from_state(&sql_state));
        Arc::new(Self {
            files: None,
            write_lock: Mutex::new(sql_state),
            published: RwLock::new(snapshot),
        })
    }

    /** Clone the current immutable [`AccessSnapshot`]. */
    pub fn snapshot(&self) -> Arc<AccessSnapshot> {
        Arc::clone(
            &self
                .published
                .read()
                .unwrap_or_else(PoisonError::into_inner),
        )
    }

    /** Clone the current durable [`SqlAccessState`]. */
    pub fn sql_state(&self) -> SqlAccessState {
        self.write_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /** Current monotonic SQL RBAC version (`0` before any SQL RBAC mutation). */
    pub fn sql_version(&self) -> u64 {
        self.snapshot().sql_version
    }

    /** Current explicit authentication mode (`Anonymous` vs `Enforced`). */
    pub fn auth_mode(&self) -> AuthMode {
        self.snapshot().auth_mode()
    }

    /** Whether zero users exist in the SQL store. */
    pub fn is_anonymous_mode(&self) -> bool {
        self.snapshot().is_anonymous_mode()
    }

    /** Authenticate `(username, password)` against the live snapshot at current UTC time. */
    pub fn authenticate(&self, username: &str, password: &str) -> Result<()> {
        self.authenticate_at(username, password, now_utc_ms())
    }

    /** Authenticate `(username, password)` at an explicit UTC timestamp (useful in tests). */
    pub fn authenticate_at(&self, username: &str, password: &str, now_ms: i64) -> Result<()> {
        self.snapshot().authenticate(username, password, now_ms)
    }

    /** Verify an already-authenticated session user is still present, enabled, and unexpired. */
    pub fn check_account_active(&self, username: &str) -> Result<()> {
        self.snapshot().check_account_active(username, now_utc_ms())
    }

    /** Return whether `username` is an active explicit `ADMIN` account. */
    pub fn is_admin(&self, username: &str) -> bool {
        self.snapshot().is_admin(username, now_utc_ms())
    }

    /** Return whether `username` is an active `ADMIN` or holds `Privilege::System`. */
    pub fn has_admin_or_system(&self, username: &str) -> bool {
        self.snapshot().has_admin_or_system(username, now_utc_ms())
    }

    /** Resolve the sorted active role names for `username` under `active`. */
    pub fn active_roles_for(&self, username: &str, active: &ActiveRoleSet) -> Vec<String> {
        self.snapshot().expand_active_roles(username, active)
    }

    /** Evaluate active `ROW POLICY` rules on `(database, table)` for `(username, active, op, phase)`. */
    pub fn row_policy_decision(
        &self,
        username: &str,
        active: &ActiveRoleSet,
        database: &str,
        table: &str,
        op: RowPolicyOp,
        phase: RowPolicyPhase,
    ) -> RowPolicyDecision {
        self.snapshot().row_policy_decision(
            username,
            active,
            database,
            table,
            op,
            phase,
            now_utc_ms(),
        )
    }

    /** Return whether RLS is active on `(database, table)` for `username`. */
    pub fn has_row_policies(
        &self,
        username: &str,
        active: &ActiveRoleSet,
        database: &str,
        table: &str,
    ) -> bool {
        self.snapshot()
            .has_row_policies(username, active, database, table, now_utc_ms())
    }

    /** Resolve the effective [`EffectiveProfile`] for `(username, active)`. */
    pub fn effective_profile(&self, username: &str, active: &ActiveRoleSet) -> EffectiveProfile {
        self.snapshot()
            .effective_profile(username, active, now_utc_ms())
    }

    /** Clone all [`QuotaRecord`]s applicable to `(username, active)` in deterministic name order. */
    pub fn matching_quotas(&self, username: &str, active: &ActiveRoleSet) -> Vec<QuotaRecord> {
        self.snapshot()
            .matching_quotas(username, active, now_utc_ms())
            .into_iter()
            .cloned()
            .collect()
    }

    /**
     * Validate `SET ROLE r1, r2, ...` for `username`.
     *
     * # Errors
     *
     * - `UNKNOWN_ROLE` (`1139`) - a named role does not exist.
     * - `ACCESS_DENIED` (`1106`) - a named role exists but is not granted to `username`.
     */
    pub fn validate_set_role(&self, username: &str, roles: &[String]) -> Result<()> {
        let snap = self.snapshot();
        let granted: BTreeSet<String> = snap.all_granted_roles(username);
        for role in roles {
            if !snap.roles.contains_key(role) {
                return Err(Error::new(
                    ErrorCode::UnknownRole,
                    format!("Unknown role '{role}'"),
                ));
            }
            if !snap.is_anonymous_mode() && !granted.contains(role) {
                return Err(Error::new(
                    ErrorCode::AccessDenied,
                    format!("Role '{role}' is not granted to user '{username}'"),
                ));
            }
        }
        Ok(())
    }

    /**
     * Authorize `actor` (under `active_roles`) to perform `mutation`.
     *
     * - In [`AuthMode::Anonymous`], mutations are permitted (anti-lockout still requires the
     *   first user to be an active `ADMIN`).
     * - Self-password-change (`ALTER USER <self> WITH PASSWORD ...` with no other attributes)
     *   is allowed for any active account without `Privilege::Access`.
     * - `GRANT`/`REVOKE` privileges require `Privilege::Access` or covering `WITH GRANT OPTION`.
     * - `GRANT`/`REVOKE` roles require `Privilege::Access` or `WITH ADMIN OPTION` on each role.
     * - All other user/role DDL requires global `Privilege::Access`.
     *
     * # Errors
     *
     * - `ACCESS_DENIED` (`1106`) - `actor` lacks the required privilege or grant/admin option.
     * - `ACCOUNT_DISABLED` (`5013`) / `AUTHENTICATION_FAILED` (`5008`) - `actor` is inactive.
     */
    pub fn authorize_mutation(
        &self,
        actor: &str,
        active_roles: &ActiveRoleSet,
        mutation: &AccessMutation,
    ) -> Result<()> {
        let snap = self.snapshot();
        if snap.is_anonymous_mode() {
            return Ok(());
        }
        let now_ms = now_utc_ms();
        snap.check_account_active(actor, now_ms)?;

        let require_access = || -> Result<()> {
            if snap.allows(
                actor,
                active_roles,
                Privilege::Access,
                GrantObjectKind::Table,
                "*",
                "*",
                now_ms,
            ) {
                Ok(())
            } else {
                Err(Error::new(
                    ErrorCode::AccessDenied,
                    format!("User {actor} has no ACCESS right on object *.*"),
                ))
            }
        };

        match mutation {
            AccessMutation::CreateUser { .. }
            | AccessMutation::DropUser { .. }
            | AccessMutation::CreateRole { .. }
            | AccessMutation::AlterRole { .. }
            | AccessMutation::DropRole { .. }
            | AccessMutation::CreateRowPolicy { .. }
            | AccessMutation::AlterRowPolicy { .. }
            | AccessMutation::DropRowPolicy { .. }
            | AccessMutation::CreateSettingsProfile { .. }
            | AccessMutation::AlterSettingsProfile { .. }
            | AccessMutation::DropSettingsProfile { .. }
            | AccessMutation::CreateQuota { .. }
            | AccessMutation::AlterQuota { .. }
            | AccessMutation::DropQuota { .. } => require_access(),

            AccessMutation::AlterUser {
                name,
                password_hash,
                valid_until,
                is_enabled,
                is_admin,
                rename_to,
                ..
            } => {
                let is_self_password_only = name == actor
                    && password_hash.is_some()
                    && valid_until.is_none()
                    && is_enabled.is_none()
                    && is_admin.is_none()
                    && rename_to.is_none();
                if is_self_password_only {
                    Ok(())
                } else {
                    require_access()
                }
            }

            AccessMutation::GrantPrivileges {
                privileges, target, ..
            }
            | AccessMutation::RevokePrivileges {
                privileges, target, ..
            } => {
                for &priv_ in privileges {
                    if !snap.has_grant_option(actor, active_roles, priv_, target, now_ms) {
                        return Err(Error::new(
                            ErrorCode::AccessDenied,
                            format!(
                                "User {actor} lacks GRANT OPTION for {} on {} {}.{}",
                                priv_.as_str(),
                                target.object_kind.as_str(),
                                target.database_str(),
                                target.object_str()
                            ),
                        ));
                    }
                }
                Ok(())
            }

            AccessMutation::GrantRoles { roles, .. }
            | AccessMutation::RevokeRoles { roles, .. } => {
                for role in roles {
                    if !snap.has_admin_option(actor, active_roles, role, now_ms) {
                        return Err(Error::new(
                            ErrorCode::AccessDenied,
                            format!("User {actor} lacks ADMIN OPTION for role '{role}'"),
                        ));
                    }
                }
                Ok(())
            }
        }
    }

    /**
     * Dry-run validate `mutation` against current state without persisting or publishing.
     *
     * Used by `prepare_access_mutation` before proposing a command to the cluster Raft
     * metastore so invalid operations fail fast on the coordinator.
     */
    pub fn validate_mutation(&self, mutation: &AccessMutation) -> Result<()> {
        let state = self
            .write_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let _ = apply_mutation_to_state(&state, mutation, now_utc_ms())?;
        Ok(())
    }

    /**
     * Atomically validate, persist to `access/access.bin` (with CRC32C + `fsync`), and
     * publish `mutation`.
     *
     * # Returns
     *
     * The resulting [`SqlAccessState::version`].
     */
    pub fn apply_mutation(&self, mutation: &AccessMutation) -> Result<u64> {
        self.apply_mutation_at(mutation, now_utc_ms())
    }

    /** Apply `mutation` at an explicit UTC timestamp (used by unit tests). */
    pub fn apply_mutation_at(&self, mutation: &AccessMutation, now_ms: i64) -> Result<u64> {
        let mut state = self
            .write_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let (next_sql, changed) = apply_mutation_to_state(&state, mutation, now_ms)?;
        if !changed {
            return Ok(state.version);
        }
        if let Some(files) = &self.files {
            write_access_file(files.as_ref(), &next_sql)?;
        }
        let version = next_sql.version;
        *state = next_sql;
        let next_snapshot = Arc::new(AccessSnapshot::from_state(&state));
        *self
            .published
            .write()
            .unwrap_or_else(PoisonError::into_inner) = next_snapshot;
        Ok(version)
    }

    /**
     * Atomically replace the SQL-managed RBAC state (used when synchronizing from the
     * cluster Raft metastore or restoring a snapshot) and persist to `access/access.bin`.
     */
    pub fn replace_sql_state(&self, new_state: SqlAccessState) -> Result<()> {
        let mut state = self
            .write_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if *state == new_state {
            return Ok(());
        }
        if let Some(files) = &self.files {
            write_access_file(files.as_ref(), &new_state)?;
        }
        *state = new_state;
        let next_snapshot = Arc::new(AccessSnapshot::from_state(&state));
        *self
            .published
            .write()
            .unwrap_or_else(PoisonError::into_inner) = next_snapshot;
        Ok(())
    }
}

/**
 * Parse a SQL `VALID UNTIL '<timestamp>'` string into UTC milliseconds since Unix epoch.
 *
 * # Errors
 *
 * - `INVALID_ACCESS_OPERATION` (`1142`) - `text` is empty or not a valid timestamp.
 */
pub fn parse_valid_until(text: &str) -> Result<i64> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Err(Error::new(
            ErrorCode::InvalidAccessOperation,
            "VALID UNTIL timestamp cannot be empty",
        ));
    }
    parse_date_time64(trimmed.as_bytes(), 3, &TimeZone::utc()).map_err(|_| {
        Error::new(
            ErrorCode::InvalidAccessOperation,
            format!("Invalid VALID UNTIL timestamp '{text}'"),
        )
    })
}

/** Format a UTC millisecond timestamp into canonical `YYYY-MM-DD hh:mm:ss.fff` text. */
pub fn format_valid_until(ms: i64) -> String {
    let mut out = Vec::with_capacity(24);
    write_date_time64(ms, 3, &TimeZone::utc(), &mut out);
    String::from_utf8(out).unwrap_or_default()
}

fn encode_access_file(state: &SqlAccessState) -> Result<Vec<u8>> {
    let payload = serde_json::to_vec(state).map_err(|err| {
        Error::new(
            ErrorCode::FormatError,
            format!("Cannot serialize SQL access state: {err}"),
        )
    })?;
    let crc = crc32c::crc32c(&payload);
    let mut buf = Vec::with_capacity(HEADER_LEN + payload.len());
    buf.extend_from_slice(ACCESS_MAGIC);
    buf.extend_from_slice(&ACCESS_FORMAT_VERSION.to_le_bytes());
    buf.extend_from_slice(&crc.to_le_bytes());
    buf.extend_from_slice(&payload);
    Ok(buf)
}

fn decode_access_file(buf: &[u8]) -> Result<SqlAccessState> {
    if buf.len() < HEADER_LEN || &buf[0..10] != ACCESS_MAGIC {
        return Err(Error::new(
            ErrorCode::FormatError,
            "Corrupt access/access.bin header",
        ));
    }
    let version = u32::from_le_bytes(buf[10..14].try_into().expect("4 bytes"));
    if version != ACCESS_FORMAT_VERSION {
        return Err(Error::new(
            ErrorCode::FormatError,
            format!("Unsupported access/access.bin format version {version}"),
        ));
    }
    let expected_crc = u32::from_le_bytes(buf[14..18].try_into().expect("4 bytes"));
    let payload = &buf[HEADER_LEN..];
    let actual_crc = crc32c::crc32c(payload);
    if expected_crc != actual_crc {
        return Err(Error::new(
            ErrorCode::ChecksumDoesntMatch,
            "access/access.bin CRC32C checksum mismatch",
        ));
    }
    serde_json::from_slice(payload).map_err(|err| {
        Error::new(
            ErrorCode::FormatError,
            format!("Corrupt access/access.bin payload: {err}"),
        )
    })
}

fn read_access_file(files: &dyn FileStore) -> Result<SqlAccessState> {
    if !files.exists(ACCESS_FILE)? {
        return Ok(SqlAccessState::default());
    }
    let file = files.open(ACCESS_FILE)?;
    let len = usize::try_from(file.len()?).map_err(|_| {
        Error::new(
            ErrorCode::FormatError,
            "access/access.bin exceeds addressable memory",
        )
    })?;
    let mut buf = vec![0u8; len];
    file.read_exact_at(&mut buf, 0)?;
    decode_access_file(&buf)
}

fn write_access_file(files: &dyn FileStore, state: &SqlAccessState) -> Result<()> {
    let encoded = encode_access_file(state)?;
    files.create_dir(ACCESS_DIR)?;
    let file = files.create(ACCESS_TMP)?;
    if let Err(err) = file.write_all_at(&encoded, 0).and_then(|()| file.sync()) {
        drop(file);
        let _ = files.remove_file(ACCESS_TMP);
        return Err(err);
    }
    drop(file);
    files.rename(ACCESS_TMP, ACCESS_FILE)?;
    files.sync_dir(ACCESS_DIR)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::access::model::{GrantTarget, GranteeKind};
    use crate::access::password::hash_password;
    use coordinator_files::MemFiles;

    #[test]
    fn argon2id_auth_expiration_and_disabled() {
        let store = AccessStore::new_in_memory();
        assert_eq!(store.auth_mode(), AuthMode::Anonymous);
        assert!(store.authenticate("default", "").is_ok());
        assert_eq!(
            store
                .authenticate("default", "wrong")
                .unwrap_err()
                .error_code(),
            ErrorCode::AuthenticationFailed
        );
        assert_eq!(
            store.authenticate("", "").unwrap_err().error_code(),
            ErrorCode::AuthenticationRequired
        );

        let admin_hash = hash_password("admin-pass").unwrap();
        let alice_hash = hash_password("alice-pass").unwrap();
        store
            .apply_mutation(&AccessMutation::CreateUser {
                name: "admin".into(),
                if_not_exists: false,
                password_hash: Some(admin_hash),
                is_admin: true,
                is_enabled: true,
                valid_until_ms: None,
            })
            .unwrap();
        assert_eq!(store.auth_mode(), AuthMode::Enforced);
        assert!(store.authenticate("admin", "admin-pass").is_ok());
        assert_eq!(
            store
                .authenticate("admin", "wrong")
                .unwrap_err()
                .error_code(),
            ErrorCode::AuthenticationFailed
        );
        assert_eq!(
            store
                .authenticate("nobody", "pass")
                .unwrap_err()
                .error_code(),
            ErrorCode::AuthenticationFailed
        );

        // Disabled user: wrong password must still return AUTHENTICATION_FAILED (no oracle),
        // right password returns ACCOUNT_DISABLED.
        store
            .apply_mutation_at(
                &AccessMutation::CreateUser {
                    name: "alice".into(),
                    if_not_exists: false,
                    password_hash: Some(alice_hash),
                    is_admin: false,
                    is_enabled: false,
                    valid_until_ms: Some(1_000_000),
                },
                500_000,
            )
            .unwrap();
        assert_eq!(
            store
                .authenticate_at("alice", "wrong", 500_000)
                .unwrap_err()
                .error_code(),
            ErrorCode::AuthenticationFailed
        );
        assert_eq!(
            store
                .authenticate_at("alice", "alice-pass", 500_000)
                .unwrap_err()
                .error_code(),
            ErrorCode::AccountDisabled
        );

        // Enable alice: valid before 1_000_000, expired at >= 1_000_000.
        store
            .apply_mutation_at(
                &AccessMutation::AlterUser {
                    name: "alice".into(),
                    password_hash: None,
                    valid_until: None,
                    is_enabled: Some(true),
                    is_admin: None,
                    rename_to: None,
                    acting_user: Some("admin".into()),
                },
                500_000,
            )
            .unwrap();
        assert!(
            store
                .authenticate_at("alice", "alice-pass", 999_999)
                .is_ok()
        );
        assert_eq!(
            store
                .authenticate_at("alice", "alice-pass", 1_000_000)
                .unwrap_err()
                .error_code(),
            ErrorCode::AccountDisabled
        );
    }

    #[test]
    fn role_cycle_detection_and_anti_lockout() {
        let store = AccessStore::new_in_memory();
        let hash = hash_password("pw1234").unwrap();

        // First user without ADMIN violates anti-lockout.
        assert_eq!(
            store
                .apply_mutation(&AccessMutation::CreateUser {
                    name: "bob".into(),
                    if_not_exists: false,
                    password_hash: Some(hash.clone()),
                    is_admin: false,
                    is_enabled: true,
                    valid_until_ms: None,
                })
                .unwrap_err()
                .error_code(),
            ErrorCode::InvalidAccessOperation
        );

        // First ADMIN without a password cannot log in and would permanently lock out the server.
        assert_eq!(
            store
                .apply_mutation(&AccessMutation::CreateUser {
                    name: "lockout_admin".into(),
                    if_not_exists: false,
                    password_hash: None,
                    is_admin: true,
                    is_enabled: true,
                    valid_until_ms: None,
                })
                .unwrap_err()
                .error_code(),
            ErrorCode::InvalidAccessOperation
        );

        store
            .apply_mutation(&AccessMutation::CreateUser {
                name: "admin".into(),
                if_not_exists: false,
                password_hash: Some(hash),
                is_admin: true,
                is_enabled: true,
                valid_until_ms: None,
            })
            .unwrap();

        // A secondary passwordless ADMIN does not satisfy anti-lockout if the only
        // password-authenticated admin is disabled or dropped.
        store
            .apply_mutation(&AccessMutation::CreateUser {
                name: "unauth_admin".into(),
                if_not_exists: false,
                password_hash: None,
                is_admin: true,
                is_enabled: true,
                valid_until_ms: None,
            })
            .unwrap();

        // Disabling last password-authenticated admin is blocked.
        assert_eq!(
            store
                .apply_mutation(&AccessMutation::AlterUser {
                    name: "admin".into(),
                    password_hash: None,
                    valid_until: None,
                    is_enabled: Some(false),
                    is_admin: None,
                    rename_to: None,
                    acting_user: Some("other".into()),
                })
                .unwrap_err()
                .error_code(),
            ErrorCode::InvalidAccessOperation
        );

        for r in ["r1", "r2", "r3"] {
            store
                .apply_mutation(&AccessMutation::CreateRole {
                    name: r.into(),
                    if_not_exists: false,
                })
                .unwrap();
        }
        // Self-cycle blocked.
        assert_eq!(
            store
                .apply_mutation(&AccessMutation::GrantRoles {
                    roles: vec!["r1".into()],
                    grantees: vec!["r1".into()],
                    with_admin_option: false,
                })
                .unwrap_err()
                .error_code(),
            ErrorCode::RoleCycle
        );
        // r1 -> r2 -> r3 allowed; r3 -> r1 forms a 3-cycle and is blocked.
        store
            .apply_mutation(&AccessMutation::GrantRoles {
                roles: vec!["r1".into()],
                grantees: vec!["r2".into()],
                with_admin_option: false,
            })
            .unwrap();
        store
            .apply_mutation(&AccessMutation::GrantRoles {
                roles: vec!["r2".into()],
                grantees: vec!["r3".into()],
                with_admin_option: false,
            })
            .unwrap();
        assert_eq!(
            store
                .apply_mutation(&AccessMutation::GrantRoles {
                    roles: vec!["r3".into()],
                    grantees: vec!["r1".into()],
                    with_admin_option: false,
                })
                .unwrap_err()
                .error_code(),
            ErrorCode::RoleCycle
        );
    }

    #[test]
    fn persistence_round_trip_and_crc32c_corruption_detection() {
        let files = Arc::new(MemFiles::new());
        let hash = hash_password("persist-pw").unwrap();
        {
            let store = AccessStore::open(Arc::clone(&files) as Arc<dyn FileStore>).unwrap();
            store
                .apply_mutation(&AccessMutation::CreateUser {
                    name: "root".into(),
                    if_not_exists: false,
                    password_hash: Some(hash),
                    is_admin: true,
                    is_enabled: true,
                    valid_until_ms: None,
                })
                .unwrap();
            store
                .apply_mutation(&AccessMutation::CreateRole {
                    name: "reader".into(),
                    if_not_exists: false,
                })
                .unwrap();
            store
                .apply_mutation(&AccessMutation::GrantPrivileges {
                    privileges: vec![Privilege::Select],
                    target: GrantTarget {
                        object_kind: GrantObjectKind::Table,
                        database: Some("default".into()),
                        object: None,
                    },
                    grantees: vec!["reader".into()],
                    with_grant_option: false,
                })
                .unwrap();
            assert_eq!(store.sql_version(), 3);
        }
        // After dropping the only Arc<AccessStore>, reopening loads from access/access.bin.
        let reopened = AccessStore::open(Arc::clone(&files) as Arc<dyn FileStore>).unwrap();
        assert_eq!(reopened.sql_version(), 3);
        assert!(reopened.authenticate("root", "persist-pw").is_ok());
        assert!(reopened.snapshot().roles.contains_key("reader"));
        assert!(
            reopened
                .snapshot()
                .grants
                .contains_key(&crate::access::GrantKey {
                    grantee_kind: GranteeKind::Role,
                    grantee_name: "reader".into(),
                    privilege: Privilege::Select,
                    target: GrantTarget {
                        object_kind: GrantObjectKind::Table,
                        database: Some("default".into()),
                        object: None,
                    },
                })
        );
        drop(reopened);

        // Corrupt a payload byte and confirm CRC32C fails cleanly.
        let f = files.open(ACCESS_FILE).unwrap();
        let len = f.len().unwrap() as usize;
        let mut raw = vec![0u8; len];
        f.read_exact_at(&mut raw, 0).unwrap();
        drop(f);
        raw[HEADER_LEN] ^= 0xFF;
        let wf = files.create(ACCESS_FILE).unwrap();
        wf.write_all_at(&raw, 0).unwrap();
        drop(wf);

        let err = AccessStore::open(files as Arc<dyn FileStore>)
            .err()
            .expect("corrupt access.bin must fail");
        assert_eq!(err.error_code(), ErrorCode::ChecksumDoesntMatch);
    }

    #[test]
    fn debug_and_serialized_file_never_leak_secrets_and_rename_rekeys_grants() {
        use crate::access::model::{PasswordCredential, RoleGrantKey};
        use crate::access::password::validate_argon2id_hash;

        let plaintext = "ultra-secret-password-42";
        let hash = hash_password(plaintext).unwrap();
        assert!(validate_argon2id_hash(&hash).is_ok());

        // Non-Argon2id or malformed hashes are rejected.
        for bad in [
            "",
            "not-a-phc",
            "$2b$10$abcdefghijklmnopqrstuuABCDEFGHIJKLMNOPQRSTUVWXYZ01234",
            "$argon2i$v=19$m=19456,t=2,p=1$c2FsdA$aGFzaA",
            "$argon2id$v=19$m=19456,t=2,p=1$onlysalt",
        ] {
            let err = validate_argon2id_hash(bad).unwrap_err();
            assert_eq!(err.error_code(), ErrorCode::InvalidAccessOperation, "{bad}");
        }

        // Custom Debug on PasswordCredential and AccessMutation redacts credential material.
        let cred_dbg = format!("{:?}", PasswordCredential::Argon2id(hash.clone()));
        assert!(!cred_dbg.contains(&hash), "{cred_dbg}");
        assert!(cred_dbg.contains("***"), "{cred_dbg}");

        let mut_create = AccessMutation::CreateUser {
            name: "admin".into(),
            if_not_exists: false,
            password_hash: Some(hash.clone()),
            is_admin: true,
            is_enabled: true,
            valid_until_ms: None,
        };
        let mut_dbg = format!("{mut_create:?}");
        assert!(!mut_dbg.contains(&hash), "{mut_dbg}");
        assert!(!mut_dbg.contains(plaintext), "{mut_dbg}");

        // Atomic RENAME TO re-keys grants and role_grants for both users and roles,
        // and serialized access.bin never contains plaintext passwords.
        let files = Arc::new(MemFiles::new());
        let store = AccessStore::open(Arc::clone(&files) as Arc<dyn FileStore>).unwrap();
        store.apply_mutation(&mut_create).unwrap();
        store
            .apply_mutation(&AccessMutation::CreateUser {
                name: "alice".into(),
                if_not_exists: false,
                password_hash: Some(hash_password("alice-raw-pw").unwrap()),
                is_admin: false,
                is_enabled: true,
                valid_until_ms: None,
            })
            .unwrap();
        store
            .apply_mutation(&AccessMutation::CreateRole {
                name: "old_role".into(),
                if_not_exists: false,
            })
            .unwrap();
        let target = GrantTarget {
            object_kind: GrantObjectKind::Table,
            database: Some("analytics".into()),
            object: Some("events".into()),
        };
        store
            .apply_mutation(&AccessMutation::GrantPrivileges {
                privileges: vec![Privilege::Select],
                target: target.clone(),
                grantees: vec!["old_role".into(), "alice".into()],
                with_grant_option: true,
            })
            .unwrap();
        store
            .apply_mutation(&AccessMutation::GrantRoles {
                roles: vec!["old_role".into()],
                grantees: vec!["alice".into()],
                with_admin_option: true,
            })
            .unwrap();

        // Rename role then user; verify grants and role_grants migrated atomically.
        store
            .apply_mutation(&AccessMutation::AlterRole {
                name: "old_role".into(),
                rename_to: "new_role".into(),
            })
            .unwrap();
        store
            .apply_mutation(&AccessMutation::AlterUser {
                name: "alice".into(),
                password_hash: None,
                valid_until: None,
                is_enabled: None,
                is_admin: None,
                rename_to: Some("alice_renamed".into()),
                acting_user: Some("admin".into()),
            })
            .unwrap();

        let snap = store.snapshot();
        assert!(!snap.roles.contains_key("old_role"));
        assert!(snap.roles.contains_key("new_role"));
        assert!(!snap.users.contains_key("alice"));
        assert!(snap.users.contains_key("alice_renamed"));
        assert!(snap.grants.contains_key(&crate::access::GrantKey {
            grantee_kind: GranteeKind::Role,
            grantee_name: "new_role".into(),
            privilege: Privilege::Select,
            target: target.clone(),
        }));
        assert!(snap.grants.contains_key(&crate::access::GrantKey {
            grantee_kind: GranteeKind::User,
            grantee_name: "alice_renamed".into(),
            privilege: Privilege::Select,
            target,
        }));
        assert!(snap.role_grants.contains_key(&RoleGrantKey {
            grantee_kind: GranteeKind::User,
            grantee_name: "alice_renamed".into(),
            role_name: "new_role".into(),
        }));

        // Verify raw access/access.bin file never contains plaintext passwords.
        let f = files.open(ACCESS_FILE).unwrap();
        let len = f.len().unwrap() as usize;
        let mut raw = vec![0u8; len];
        f.read_exact_at(&mut raw, 0).unwrap();
        let raw_text = String::from_utf8_lossy(&raw);
        assert!(
            !raw_text.contains(plaintext),
            "plaintext leaked into access.bin"
        );
        assert!(
            !raw_text.contains("alice-raw-pw"),
            "alice plaintext leaked into access.bin"
        );
        assert!(
            raw_text.contains("$argon2id$"),
            "expected argon2id PHC hash in access.bin"
        );
    }
}
