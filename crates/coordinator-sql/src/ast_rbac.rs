/*!
 * AST types for Wave 1 SQL RBAC statements:
 * `CREATE/ALTER/DROP USER`, `CREATE/ALTER/DROP ROLE`, `GRANT`, `REVOKE`, `SET ROLE`,
 * and `SHOW USERS / ROLES / GRANTS`.
 */

use std::fmt;

use coordinator_types::{GrantObjectKind, Privilege};

/**
 * Password specification in `CREATE USER` and `ALTER USER`.
 *
 * The [`fmt::Debug`] implementation intentionally masks both plaintext and hashed
 * credentials as `"***"` so secret material cannot leak into diagnostic logs or panics.
 *
 * # Examples
 *
 * ```
 * use coordinator_sql::PasswordSpec;
 *
 * let spec = PasswordSpec::Plaintext("hunter2".to_string());
 * assert!(!format!("{spec:?}").contains("hunter2"));
 * ```
 */
#[derive(Clone, PartialEq, Eq)]
pub enum PasswordSpec {
    /** Plaintext password supplied by the client (`WITH PASSWORD '...'`); hashed before storage. */
    Plaintext(String),
    /** Pre-hashed Argon2id PHC string (`WITH PASSWORD HASH '$argon2id$...'`). */
    Hash(String),
}

impl fmt::Debug for PasswordSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Plaintext(_) => f.debug_tuple("Plaintext").field(&"***").finish(),
            Self::Hash(_) => f.debug_tuple("Hash").field(&"***").finish(),
        }
    }
}

/** Target user in `ALTER USER` and `SHOW GRANTS FOR`. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UserTarget {
    /** An explicit user (or role, in `SHOW GRANTS FOR`) name. */
    Named(String),
    /** The authenticated user of the current session (`CURRENT_USER`). */
    CurrentUser,
}

/** Expiration update clause in `ALTER USER`. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ValidUntilAction {
    /** Set or replace the account expiration timestamp (`VALID UNTIL '<ts>'`). */
    Set(String),
    /** Remove the account expiration limit (`VALID UNTIL NONE`). */
    Clear,
}

/** `CREATE USER [IF NOT EXISTS] <name> [WITH PASSWORD ...] [VALID UNTIL ...] [ENABLE | DISABLE] [ADMIN]`. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateUserStmt {
    /** Suppress `USER_ALREADY_EXISTS` when the user already exists. */
    pub if_not_exists: bool,
    /** New user account name. */
    pub name: String,
    /** Optional initial authentication credential; `None` creates a login-disabled `auth_type = 'none'` account. */
    pub password: Option<PasswordSpec>,
    /** Optional ISO-8601 / SQL timestamp string for `VALID UNTIL`. */
    pub valid_until: Option<String>,
    /** Whether the account is enabled (`ENABLE`, default `true`) or disabled (`DISABLE`). */
    pub is_enabled: bool,
    /** Whether the account has unrestricted `ADMIN` status. */
    pub is_admin: bool,
}

/** `ALTER USER <name | CURRENT_USER> <actions...>`. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlterUserStmt {
    /** Account to modify (`<name>` or `CURRENT_USER`). */
    pub target: UserTarget,
    /** Replace password or hash (`WITH PASSWORD ...`). */
    pub password: Option<PasswordSpec>,
    /** Set or clear expiration timestamp (`VALID UNTIL ...`). */
    pub valid_until: Option<ValidUntilAction>,
    /** Enable (`Some(true)`) or disable (`Some(false)`) the account. */
    pub is_enabled: Option<bool>,
    /** Grant (`Some(true)`) or remove (`Some(false)`) `ADMIN` flag (`ADMIN` / `NOADMIN`). */
    pub is_admin: Option<bool>,
    /** Rename the user account (`RENAME TO <new_name>`). */
    pub rename_to: Option<String>,
}

/** `DROP USER [IF EXISTS] <name>`. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DropUserStmt {
    /** Suppress `UNKNOWN_USER` when the user does not exist. */
    pub if_exists: bool,
    /** User account name to remove. */
    pub name: String,
}

/** `CREATE ROLE [IF NOT EXISTS] <name>`. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateRoleStmt {
    /** Suppress `ROLE_ALREADY_EXISTS` when the role already exists. */
    pub if_not_exists: bool,
    /** New role name. */
    pub name: String,
}

/** `ALTER ROLE <name> RENAME TO <new_name>`. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlterRoleStmt {
    /** Existing role name. */
    pub name: String,
    /** Replacement role name. */
    pub rename_to: String,
}

/** `DROP ROLE [IF EXISTS] <name>`. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DropRoleStmt {
    /** Suppress `UNKNOWN_ROLE` when the role does not exist. */
    pub if_exists: bool,
    /** Role name to remove. */
    pub name: String,
}

/** Privilege set specified in `GRANT` or `REVOKE`. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GrantPrivilegeSpec {
    /** `ALL` or `ALL PRIVILEGES`. */
    All,
    /** Explicit non-empty list of privileges. */
    List(Vec<Privilege>),
}

/** Target scope specified after `ON` in `GRANT` or `REVOKE`. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GrantTargetSpec {
    /** Object namespace (`TABLE`, `DICTIONARY`, or `PROCEDURE`). */
    pub object_kind: GrantObjectKind,
    /** Target database name, or `None` for global `*.*`. */
    pub database: Option<String>,
    /** Target object name within `database`, or `None` for `<db>.*` / `*.*`. */
    pub object: Option<String>,
}

/** `GRANT <privileges> ON <target> TO <grantees> [WITH GRANT OPTION]` or `GRANT <roles> TO <grantees> [WITH ADMIN OPTION]`. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GrantStmt {
    /** Grant object or global privileges to one or more users/roles. */
    Privileges {
        privileges: GrantPrivilegeSpec,
        target: GrantTargetSpec,
        grantees: Vec<String>,
        with_grant_option: bool,
    },
    /** Grant one or more roles to one or more users/roles. */
    Roles {
        roles: Vec<String>,
        grantees: Vec<String>,
        with_admin_option: bool,
    },
}

/** `REVOKE [GRANT OPTION FOR] <privileges> ON <target> FROM <grantees>` or `REVOKE [ADMIN OPTION FOR] <roles> FROM <grantees>`. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RevokeStmt {
    /** Revoke object/global privileges or their `GRANT OPTION` from one or more users/roles. */
    Privileges {
        grant_option_only: bool,
        privileges: GrantPrivilegeSpec,
        target: GrantTargetSpec,
        grantees: Vec<String>,
    },
    /** Revoke role memberships or their `ADMIN OPTION` from one or more users/roles. */
    Roles {
        admin_option_only: bool,
        roles: Vec<String>,
        grantees: Vec<String>,
    },
}

/** `SET ROLE { ALL | DEFAULT | NONE | <role1>, ... }`. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SetRoleStmt {
    /** Activate all roles granted to the current user (`SET ROLE ALL`). */
    All,
    /** Restore the default active role set (`SET ROLE DEFAULT`, equivalent to `ALL` in Wave 1). */
    Default,
    /** Deactivate all roles for the current session (`SET ROLE NONE`). */
    None,
    /** Activate only the listed roles and their transitive descendants. */
    Roles(Vec<String>),
}
