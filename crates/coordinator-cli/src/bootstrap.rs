/*!
 * Initial SQL RBAC administrator bootstrap from environment variables.
 *
 * When a server starts with zero SQL users (`access/access.bin` absent or empty), operators
 * can seed the first `ADMIN` account declaratively using standard environment variables:
 *
 * - `COORDINATORDB_ADMIN_USER` — optional administrator username (defaults to `"admin"`
 *   when a password variable is set).
 * - `COORDINATORDB_ADMIN_PASSWORD` — plaintext initial password.
 * - `COORDINATORDB_ADMIN_PASSWORD_FILE` — path to a file containing the initial password
 *   (trailing `\r` and `\n` characters are trimmed; mutually exclusive with
 *   `COORDINATORDB_ADMIN_PASSWORD`).
 *
 * Plaintext passwords are never logged, never included in error messages or [`fmt::Debug`]
 * output, and are hashed with salted `Argon2id` before being applied locally or proposed to
 * the cluster Raft metastore. If any SQL users already exist, these variables are ignored
 * safely so container restarts remain idempotent.
 */

use std::fmt;

use crate::CliResult;
use coordinator::{AccessMutation, AccessStore, Error, ErrorCode, RESERVED_NODE_USER};

/** Environment variable specifying the initial SQL administrator username (optional). */
pub(crate) const ENV_ADMIN_USER: &str = "COORDINATORDB_ADMIN_USER";

/** Environment variable specifying the initial SQL administrator plaintext password. */
pub(crate) const ENV_ADMIN_PASSWORD: &str = "COORDINATORDB_ADMIN_PASSWORD";

/** Environment variable pointing to a file containing the initial SQL administrator password. */
pub(crate) const ENV_ADMIN_PASSWORD_FILE: &str = "COORDINATORDB_ADMIN_PASSWORD_FILE";

/** Default administrator username when only a password bootstrap variable is provided. */
pub(crate) const DEFAULT_ADMIN_USER: &str = "admin";

/** Validated initial administrator bootstrap credentials parsed from environment variables. */
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct AdminBootstrap {
    username: String,
    password: String,
}

impl fmt::Debug for AdminBootstrap {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AdminBootstrap")
            .field("username", &self.username)
            .field("password", &"***")
            .finish()
    }
}

/** Result of applying [`AdminBootstrap`] to a standalone [`AccessStore`]. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum BootstrapOutcome {
    /** Created the initial SQL administrator account with the returned username. */
    Bootstrapped(String),
    /** Users already existed, so bootstrap environment variables were ignored safely. */
    IgnoredUsersExist,
}

impl AdminBootstrap {
    /**
     * Read and validate `COORDINATORDB_ADMIN_*` environment variables from the current process.
     *
     * # Returns
     *
     * - `Ok(None)` when none of the three bootstrap variables are set.
     * - `Ok(Some(config))` when valid credentials were provided.
     *
     * # Errors
     *
     * Returns `CONFIGURATION_ERROR` (`5002`) when:
     * - both `COORDINATORDB_ADMIN_PASSWORD` and `COORDINATORDB_ADMIN_PASSWORD_FILE` are set;
     * - `COORDINATORDB_ADMIN_USER` is set without either password variable;
     * - `COORDINATORDB_ADMIN_PASSWORD_FILE` is empty, unreadable, or empty after trimming
     *   trailing `\r`/`\n`;
     * - the resolved password is empty; or
     * - the username is empty or reserved (`"__node__"`).
     */
    pub(crate) fn from_env() -> CliResult<Option<Self>> {
        Self::from_lookup(|name| std::env::var(name).ok())
    }

    /** Parse and validate bootstrap variables using a caller-supplied lookup function. */
    pub(crate) fn from_lookup<F>(mut lookup: F) -> CliResult<Option<Self>>
    where
        F: FnMut(&str) -> Option<String>,
    {
        let raw_user = lookup(ENV_ADMIN_USER);
        let raw_password = lookup(ENV_ADMIN_PASSWORD);
        let raw_password_file = lookup(ENV_ADMIN_PASSWORD_FILE);

        if raw_user.is_none() && raw_password.is_none() && raw_password_file.is_none() {
            return Ok(None);
        }

        if raw_password.is_some() && raw_password_file.is_some() {
            return Err(Error::new(
                ErrorCode::ConfigurationError,
                format!(
                    "{ENV_ADMIN_PASSWORD} and {ENV_ADMIN_PASSWORD_FILE} are mutually exclusive"
                ),
            ));
        }

        if raw_password.is_none() && raw_password_file.is_none() {
            return Err(Error::new(
                ErrorCode::ConfigurationError,
                format!(
                    "{ENV_ADMIN_USER} requires {ENV_ADMIN_PASSWORD} or {ENV_ADMIN_PASSWORD_FILE}"
                ),
            ));
        }

        let username = match raw_user {
            Some(user) => {
                if user.is_empty() {
                    return Err(Error::new(
                        ErrorCode::ConfigurationError,
                        format!("{ENV_ADMIN_USER} cannot be empty"),
                    ));
                }
                if user == RESERVED_NODE_USER {
                    return Err(Error::new(
                        ErrorCode::ConfigurationError,
                        format!(
                            "{ENV_ADMIN_USER} cannot use reserved internal username '{RESERVED_NODE_USER}'"
                        ),
                    ));
                }
                user
            }
            None => DEFAULT_ADMIN_USER.to_owned(),
        };

        let password = match (raw_password, raw_password_file) {
            (Some(pw), None) => {
                if pw.is_empty() {
                    return Err(Error::new(
                        ErrorCode::ConfigurationError,
                        format!("{ENV_ADMIN_PASSWORD} cannot be empty"),
                    ));
                }
                pw
            }
            (None, Some(path)) => {
                if path.is_empty() {
                    return Err(Error::new(
                        ErrorCode::ConfigurationError,
                        format!("{ENV_ADMIN_PASSWORD_FILE} cannot be empty"),
                    ));
                }
                let raw = std::fs::read_to_string(&path).map_err(|err| {
                    Error::new(
                        ErrorCode::ConfigurationError,
                        format!("cannot read {ENV_ADMIN_PASSWORD_FILE} '{path}': {err}"),
                    )
                })?;
                let trimmed = raw.trim_end_matches(['\r', '\n']).to_owned();
                if trimmed.is_empty() {
                    return Err(Error::new(
                        ErrorCode::ConfigurationError,
                        format!("{ENV_ADMIN_PASSWORD_FILE} '{path}' is empty"),
                    ));
                }
                trimmed
            }
            _ => unreachable!("mutual exclusion and presence checked above"),
        };

        Ok(Some(Self { username, password }))
    }

    /**
     * Consume the plaintext credentials, hash the password with salted `Argon2id`, and build
     * an idempotent pre-hashed `CreateUser` [`AccessMutation`] (`if_not_exists: true`,
     * `is_admin: true`, `is_enabled: true`).
     *
     * # Errors
     *
     * Returns `INVALID_ACCESS_OPERATION` if password hashing fails unexpectedly.
     */
    pub(crate) fn into_create_admin_mutation(self) -> CliResult<(String, AccessMutation)> {
        let password_hash = coordinator::hash_password(&self.password)?;
        let username = self.username;
        let mutation = AccessMutation::CreateUser {
            name: username.clone(),
            if_not_exists: true,
            password_hash: Some(password_hash),
            is_admin: true,
            is_enabled: true,
            valid_until_ms: None,
        };
        Ok((username, mutation))
    }

    /**
     * Apply the initial admin bootstrap directly to a standalone [`AccessStore`].
     *
     * When users already exist, returns [`BootstrapOutcome::IgnoredUsersExist`] without
     * modifying the store or hashing the password.
     *
     * # Errors
     *
     * Propagates any persistence or RBAC validation error from [`AccessStore::apply_mutation`].
     */
    pub(crate) fn apply_standalone(self, access: &AccessStore) -> CliResult<BootstrapOutcome> {
        if !access.is_anonymous_mode() {
            return Ok(BootstrapOutcome::IgnoredUsersExist);
        }
        let (username, mutation) = self.into_create_admin_mutation()?;
        let before = access.sql_version();
        let after = access.apply_mutation(&mutation)?;
        if after > before {
            Ok(BootstrapOutcome::Bootstrapped(username))
        } else {
            Ok(BootstrapOutcome::IgnoredUsersExist)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    fn lookup_from(pairs: &[(&str, &str)]) -> impl FnMut(&str) -> Option<String> {
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        move |key| map.get(key).cloned()
    }

    fn temp_file(label: &str, contents: &str) -> PathBuf {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "coordinator-bootstrap-test-{}-{}-{id}.secret",
            std::process::id(),
            label
        ));
        std::fs::write(&path, contents).unwrap();
        path
    }

    #[test]
    fn returns_none_when_no_env_vars_set() {
        let cfg = AdminBootstrap::from_lookup(lookup_from(&[])).unwrap();
        assert!(cfg.is_none());
    }

    #[test]
    fn defaults_username_to_admin_when_only_password_is_set() {
        let cfg = AdminBootstrap::from_lookup(lookup_from(&[(ENV_ADMIN_PASSWORD, "s3cr3t-pass")]))
            .unwrap()
            .expect("bootstrap config");
        assert_eq!(cfg.username, DEFAULT_ADMIN_USER);
        assert_eq!(cfg.password, "s3cr3t-pass");
    }

    #[test]
    fn reads_password_file_and_trims_trailing_crlf_only() {
        let path = temp_file("crlf", "  secret-with-spaces \r\n\n");
        let path_str = path.to_str().unwrap().to_owned();
        let cfg = AdminBootstrap::from_lookup(lookup_from(&[
            (ENV_ADMIN_USER, "root_admin"),
            (ENV_ADMIN_PASSWORD_FILE, &path_str),
        ]))
        .unwrap()
        .expect("bootstrap config");
        let _ = std::fs::remove_file(&path);

        assert_eq!(cfg.username, "root_admin");
        assert_eq!(cfg.password, "  secret-with-spaces ");
    }

    #[test]
    fn rejects_invalid_and_mutually_exclusive_env_combinations() {
        let path = temp_file("valid", "pw\n");
        let path_str = path.to_str().unwrap().to_owned();

        // Both password and password file set.
        let err = AdminBootstrap::from_lookup(lookup_from(&[
            (ENV_ADMIN_PASSWORD, "pw1"),
            (ENV_ADMIN_PASSWORD_FILE, &path_str),
        ]))
        .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::ConfigurationError);
        assert!(!err.message().contains("pw1"));

        // User set without any password variable.
        let err =
            AdminBootstrap::from_lookup(lookup_from(&[(ENV_ADMIN_USER, "alice")])).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::ConfigurationError);

        // Empty password.
        let err =
            AdminBootstrap::from_lookup(lookup_from(&[(ENV_ADMIN_PASSWORD, "")])).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::ConfigurationError);

        // Empty username.
        let err = AdminBootstrap::from_lookup(lookup_from(&[
            (ENV_ADMIN_USER, ""),
            (ENV_ADMIN_PASSWORD, "secret-pw"),
        ]))
        .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::ConfigurationError);
        assert!(!err.message().contains("secret-pw"));

        // Reserved internal username `__node__`.
        let err = AdminBootstrap::from_lookup(lookup_from(&[
            (ENV_ADMIN_USER, RESERVED_NODE_USER),
            (ENV_ADMIN_PASSWORD, "secret-pw"),
        ]))
        .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::ConfigurationError);
        assert!(!err.message().contains("secret-pw"));

        // Missing password file.
        let err = AdminBootstrap::from_lookup(lookup_from(&[(
            ENV_ADMIN_PASSWORD_FILE,
            "/nonexistent/coordinatordb/admin.password",
        )]))
        .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::ConfigurationError);

        // Empty password file path.
        let err =
            AdminBootstrap::from_lookup(lookup_from(&[(ENV_ADMIN_PASSWORD_FILE, "")])).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::ConfigurationError);

        // Whitespace/CRLF-only empty password file.
        let empty_file = temp_file("only-newlines", "\r\n\n");
        let empty_str = empty_file.to_str().unwrap().to_owned();
        let err =
            AdminBootstrap::from_lookup(lookup_from(&[(ENV_ADMIN_PASSWORD_FILE, &empty_str)]))
                .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::ConfigurationError);

        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(&empty_file);
    }

    #[test]
    fn debug_and_errors_never_leak_password() {
        let secret = "ultra-secret-bootstrap-password-98765";
        let cfg = AdminBootstrap::from_lookup(lookup_from(&[
            (ENV_ADMIN_USER, "ops_admin"),
            (ENV_ADMIN_PASSWORD, secret),
        ]))
        .unwrap()
        .unwrap();
        let rendered = format!("{cfg:?}");
        assert!(rendered.contains("ops_admin"), "{rendered}");
        assert!(rendered.contains("***"), "{rendered}");
        assert!(
            !rendered.contains(secret),
            "Debug output leaked password: {rendered}"
        );
    }

    #[test]
    fn standalone_bootstrap_creates_admin_once_and_ignores_when_users_exist() {
        let store = AccessStore::new_in_memory();
        assert!(store.is_anonymous_mode());

        let first = AdminBootstrap::from_lookup(lookup_from(&[
            (ENV_ADMIN_USER, "bootstrap_admin"),
            (ENV_ADMIN_PASSWORD, "initial-pw"),
        ]))
        .unwrap()
        .unwrap();
        assert_eq!(
            first.apply_standalone(&store).unwrap(),
            BootstrapOutcome::Bootstrapped("bootstrap_admin".to_owned())
        );
        assert!(!store.is_anonymous_mode());
        assert!(store.is_admin("bootstrap_admin"));
        assert!(store.authenticate("bootstrap_admin", "initial-pw").is_ok());

        // Subsequent startup with different env vars must be ignored safely without
        // overwriting the existing admin or adding a second user.
        let second = AdminBootstrap::from_lookup(lookup_from(&[
            (ENV_ADMIN_USER, "other_admin"),
            (ENV_ADMIN_PASSWORD, "other-pw"),
        ]))
        .unwrap()
        .unwrap();
        assert_eq!(
            second.apply_standalone(&store).unwrap(),
            BootstrapOutcome::IgnoredUsersExist
        );
        assert_eq!(store.snapshot().users.len(), 1);
        assert!(store.authenticate("bootstrap_admin", "initial-pw").is_ok());
        assert!(store.authenticate("other_admin", "other-pw").is_err());
    }
}
