/*!
 * Canonical Wave 1 SQL RBAC data model and serializable pre-hashed mutations.
 *
 * Plaintext passwords never appear in any type here: [`PasswordCredential`] stores only
 * salted `Argon2id` PHC hashes or static `SHA-256` digests, and [`AccessMutation`] carries
 * only pre-hashed credentials so both local persistence and Raft metastore replication are
 * deterministic and secret-safe.
 */

use std::collections::BTreeMap;
use std::fmt;

use coordinator_types::{GrantObjectKind, Privilege};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

/** Reserved internal inter-node authentication username that cannot be created via SQL. */
pub const RESERVED_NODE_USER: &str = "__node__";

/** Origin of a user, role, or grant entry. */
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum AccessSourceKind {
    /** Mutated dynamically via SQL and persisted in `access/access.bin` / Raft metastore. */
    Sql,
    /** Loaded once at startup from `users.xml`; immutable from SQL. */
    Config,
}

impl AccessSourceKind {
    /** Canonical lowercase label exposed in `system.{users, roles, role_grants, grants}`. */
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Sql => "sql",
            Self::Config => "config",
        }
    }
}

/** Whether a grantee name resolves to a user or a role. */
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum GranteeKind {
    User,
    Role,
}

impl GranteeKind {
    /** Canonical lowercase label exposed in `system.{role_grants, grants}`. */
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::User => "user",
            Self::Role => "role",
        }
    }
}

/**
 * Stored password verifier for a user account.
 *
 * The [`fmt::Debug`] implementation intentionally redacts all hash/digest material so
 * credentials cannot leak into logs, traces, or panic output.
 */
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PasswordCredential {
    /** Salted Argon2id PHC string (`$argon2id$...`) for SQL-managed users. */
    Argon2id(String),
    /** 32-byte SHA-256 digest for static `users.xml` overlay users. */
    Sha256([u8; 32]),
    /** Account created without credentials; cannot authenticate until a password is set. */
    None,
}

impl PasswordCredential {
    /** Canonical lowercase verifier kind exposed in `system.users.auth_type`. */
    pub const fn auth_type(&self) -> &'static str {
        match self {
            Self::Argon2id(_) => "argon2id",
            Self::Sha256(_) => "sha256",
            Self::None => "none",
        }
    }
}

impl fmt::Debug for PasswordCredential {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Argon2id(_) => f.debug_tuple("Argon2id").field(&"***").finish(),
            Self::Sha256(_) => f.debug_tuple("Sha256").field(&"***").finish(),
            Self::None => f.write_str("None"),
        }
    }
}

/** Explicit account lifecycle state evaluated at a given UTC millisecond timestamp. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AccountStatus {
    /** Enabled and within its validity window. */
    Active,
    /** Explicitly disabled (`DISABLE`). */
    Disabled,
    /** Validity window has elapsed (`now_ms >= valid_until_ms`). */
    Expired { valid_until_ms: i64 },
}

/** Explicit server authentication mode derived from the merged user table. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthMode {
    /** Zero users exist in both `users.xml` and SQL store: anonymous `default` with empty password. */
    Anonymous,
    /** At least one user exists: fail-closed authentication and RBAC enforcement. */
    Enforced,
}

/** One user account record stored in [`SqlAccessState`] or [`StaticAccessLayer`]. */
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UserRecord {
    pub name: String,
    pub credential: PasswordCredential,
    pub is_admin: bool,
    pub is_enabled: bool,
    pub valid_until_ms: Option<i64>,
    pub source: AccessSourceKind,
}

impl UserRecord {
    /** Evaluate the explicit lifecycle status of this account at `now_ms` (UTC ms since epoch). */
    pub const fn status_at(&self, now_ms: i64) -> AccountStatus {
        if !self.is_enabled {
            return AccountStatus::Disabled;
        }
        if let Some(valid_until_ms) = self.valid_until_ms
            && now_ms >= valid_until_ms
        {
            return AccountStatus::Expired { valid_until_ms };
        }
        AccountStatus::Active
    }
}

/** One role record stored in [`SqlAccessState`] or [`StaticAccessLayer`]. */
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoleRecord {
    pub name: String,
    pub source: AccessSourceKind,
}

/** Object scope targeted by a privilege grant (`*.*`, `db.*`, or `db.object`). */
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct GrantTarget {
    #[serde(with = "serde_grant_object_kind")]
    pub object_kind: GrantObjectKind,
    /** Target database name, or `None` for global `*.*`. */
    pub database: Option<String>,
    /** Target object name within `database`, or `None` for `<db>.*` / `*.*`. */
    pub object: Option<String>,
}

impl GrantTarget {
    /** Global wildcard target (`*.*` on `TABLE` scope). */
    pub const fn global() -> Self {
        Self {
            object_kind: GrantObjectKind::Table,
            database: None,
            object: None,
        }
    }

    /** Whether this target is the global wildcard `[TABLE] *.*`. */
    pub const fn is_global_wildcard(&self) -> bool {
        matches!(self.object_kind, GrantObjectKind::Table)
            && self.database.is_none()
            && self.object.is_none()
    }

    /** Whether both database and object are wildcards for this object kind (`*.*`). */
    pub const fn is_kind_wildcard(&self) -> bool {
        self.database.is_none() && self.object.is_none()
    }

    /** Database name or `"*"` when wildcarded. */
    pub fn database_str(&self) -> &str {
        self.database.as_deref().unwrap_or("*")
    }

    /** Object name or `"*"` when wildcarded. */
    pub fn object_str(&self) -> &str {
        self.object.as_deref().unwrap_or("*")
    }

    /**
     * Whether this granted target authorizes `(privilege, kind, database, object)`.
     *
     * Global `[TABLE] *.*` grants cover `TABLE` targets as well as `DICTIONARY`
     * (`SELECT`/`CREATE`/`DROP`) and `PROCEDURE` (`EXECUTE`/`CREATE`/`DROP`) targets so
     * `GRANT ALL PRIVILEGES ON *.*` and `GRANT SELECT ON *.*` apply across all database
     * objects naturally, while scoped `DICTIONARY` and `PROCEDURE` grants stay confined to
     * their own object kind.
     */
    pub fn matches_for_privilege(
        &self,
        privilege: Privilege,
        kind: GrantObjectKind,
        database: &str,
        object: &str,
    ) -> bool {
        if self.is_global_wildcard() {
            return match kind {
                GrantObjectKind::Table => true,
                GrantObjectKind::Dictionary => {
                    matches!(
                        privilege,
                        Privilege::Select | Privilege::Create | Privilege::Drop
                    )
                }
                GrantObjectKind::Procedure => {
                    matches!(
                        privilege,
                        Privilege::Execute | Privilege::Create | Privilege::Drop
                    )
                }
            };
        }
        if self.object_kind != kind {
            return false;
        }
        let db_ok = self.database.as_deref().is_none_or(|d| d == database);
        let obj_ok = self.object.as_deref().is_none_or(|o| o == object);
        db_ok && obj_ok
    }

    /**
     * Whether a grant held on `self` (with `WITH GRANT OPTION`) covers granting or revoking
     * `privilege` on `requested` without privilege escalation.
     */
    pub fn covers(&self, privilege: Privilege, requested: &Self) -> bool {
        if self.is_global_wildcard() {
            return match requested.object_kind {
                GrantObjectKind::Table => true,
                GrantObjectKind::Dictionary => {
                    matches!(
                        privilege,
                        Privilege::Select | Privilege::Create | Privilege::Drop
                    )
                }
                GrantObjectKind::Procedure => {
                    matches!(
                        privilege,
                        Privilege::Execute | Privilege::Create | Privilege::Drop
                    )
                }
            };
        }
        if self.object_kind != requested.object_kind {
            return false;
        }
        let db_covers = self.database.is_none() || self.database == requested.database;
        let obj_covers = self.object.is_none() || self.object == requested.object;
        db_covers && obj_covers
    }
}

/** Map key uniquely identifying one privilege grant. */
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct GrantKey {
    pub grantee_kind: GranteeKind,
    pub grantee_name: String,
    #[serde(with = "serde_privilege")]
    pub privilege: Privilege,
    pub target: GrantTarget,
}

/** Map key uniquely identifying one role assignment (`GRANT role_name TO grantee_name`). */
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct RoleGrantKey {
    pub grantee_kind: GranteeKind,
    pub grantee_name: String,
    pub role_name: String,
}

/**
 * Canonical durable SQL-managed RBAC state persisted in `access/access.bin` and replicated
 * inside Raft metastore snapshots.
 */
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SqlAccessState {
    /** Monotonic version incremented on every state-changing SQL RBAC mutation. */
    pub version: u64,
    pub users: BTreeMap<String, UserRecord>,
    pub roles: BTreeMap<String, RoleRecord>,
    /** Value is `with_grant_option`. */
    #[serde(with = "serde_btree_pairs")]
    pub grants: BTreeMap<GrantKey, bool>,
    /** Value is `with_admin_option`. */
    #[serde(with = "serde_btree_pairs")]
    pub role_grants: BTreeMap<RoleGrantKey, bool>,
}

/**
 * Read-only startup overlay populated from `users.xml`.
 *
 * Entities in this layer carry [`AccessSourceKind::Config`] and cannot be modified,
 * renamed, dropped, or granted/revoked directly via SQL (`ErrorCode::ReadOnlyAccessEntity`).
 * Static admin accounts can administer SQL-managed users/roles, and static roles can be
 * granted to SQL-managed users/roles.
 */
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StaticAccessLayer {
    pub users: BTreeMap<String, UserRecord>,
    pub roles: BTreeMap<String, RoleRecord>,
    /** Value is `with_grant_option`. */
    pub grants: BTreeMap<GrantKey, bool>,
    /** Value is `with_admin_option`. */
    pub role_grants: BTreeMap<RoleGrantKey, bool>,
}

impl StaticAccessLayer {
    /** Whether this static overlay defines zero users and zero roles. */
    pub fn is_empty(&self) -> bool {
        self.users.is_empty()
            && self.roles.is_empty()
            && self.grants.is_empty()
            && self.role_grants.is_empty()
    }

    /** Insert a config-sourced SHA-256 user account. */
    pub fn insert_sha256_user(
        &mut self,
        name: impl Into<String>,
        sha256: [u8; 32],
        is_admin: bool,
    ) {
        let name = name.into();
        self.users.insert(
            name.clone(),
            UserRecord {
                name,
                credential: PasswordCredential::Sha256(sha256),
                is_admin,
                is_enabled: true,
                valid_until_ms: None,
                source: AccessSourceKind::Config,
            },
        );
    }

    /** Insert a config-sourced role. */
    pub fn insert_role(&mut self, name: impl Into<String>) {
        let name = name.into();
        self.roles.insert(
            name.clone(),
            RoleRecord {
                name,
                source: AccessSourceKind::Config,
            },
        );
    }

    /** Insert a config-sourced privilege grant. */
    pub fn insert_grant(
        &mut self,
        grantee_kind: GranteeKind,
        grantee_name: impl Into<String>,
        privilege: Privilege,
        target: GrantTarget,
        with_grant_option: bool,
    ) {
        let key = GrantKey {
            grantee_kind,
            grantee_name: grantee_name.into(),
            privilege,
            target,
        };
        let slot = self.grants.entry(key).or_insert(false);
        *slot = *slot || with_grant_option;
    }

    /** Insert a config-sourced role assignment. */
    pub fn insert_role_grant(
        &mut self,
        grantee_kind: GranteeKind,
        grantee_name: impl Into<String>,
        role_name: impl Into<String>,
        with_admin_option: bool,
    ) {
        let key = RoleGrantKey {
            grantee_kind,
            grantee_name: grantee_name.into(),
            role_name: role_name.into(),
        };
        let slot = self.role_grants.entry(key).or_insert(false);
        *slot = *slot || with_admin_option;
    }
}

/**
 * Deterministic, pre-hashed SQL RBAC mutation applied identically by local [`crate::access::AccessStore`]
 * and by the cluster Raft metastore state machine.
 *
 * Plaintext passwords are never stored in this enum: `password_hash` must already be a
 * validated `$argon2id$...` PHC string. Its [`fmt::Debug`] implementation masks hashes as `"***"`.
 */
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum AccessMutation {
    CreateUser {
        name: String,
        if_not_exists: bool,
        password_hash: Option<String>,
        is_admin: bool,
        is_enabled: bool,
        valid_until_ms: Option<i64>,
    },
    AlterUser {
        name: String,
        password_hash: Option<String>,
        /** `None` leaves `valid_until` unchanged; `Some(None)` clears it; `Some(Some(ms))` sets it. */
        valid_until: Option<Option<i64>>,
        is_enabled: Option<bool>,
        is_admin: Option<bool>,
        rename_to: Option<String>,
        acting_user: Option<String>,
    },
    DropUser {
        name: String,
        if_exists: bool,
        acting_user: Option<String>,
    },
    CreateRole {
        name: String,
        if_not_exists: bool,
    },
    AlterRole {
        name: String,
        rename_to: String,
    },
    DropRole {
        name: String,
        if_exists: bool,
    },
    GrantPrivileges {
        #[serde(with = "serde_privilege_vec")]
        privileges: Vec<Privilege>,
        target: GrantTarget,
        grantees: Vec<String>,
        with_grant_option: bool,
    },
    RevokePrivileges {
        #[serde(with = "serde_privilege_vec")]
        privileges: Vec<Privilege>,
        target: GrantTarget,
        grantees: Vec<String>,
        grant_option_only: bool,
    },
    GrantRoles {
        roles: Vec<String>,
        grantees: Vec<String>,
        with_admin_option: bool,
    },
    RevokeRoles {
        roles: Vec<String>,
        grantees: Vec<String>,
        admin_option_only: bool,
    },
}

impl AccessMutation {
    /** Short non-secret summary suitable for logs and Raft command display. */
    pub fn summary(&self) -> String {
        match self {
            Self::CreateUser { name, .. } => format!("CreateUser({name})"),
            Self::AlterUser { name, .. } => format!("AlterUser({name})"),
            Self::DropUser { name, .. } => format!("DropUser({name})"),
            Self::CreateRole { name, .. } => format!("CreateRole({name})"),
            Self::AlterRole { name, rename_to } => format!("AlterRole({name}->{rename_to})"),
            Self::DropRole { name, .. } => format!("DropRole({name})"),
            Self::GrantPrivileges { grantees, .. } => {
                format!("GrantPrivileges(grantees={})", grantees.len())
            }
            Self::RevokePrivileges { grantees, .. } => {
                format!("RevokePrivileges(grantees={})", grantees.len())
            }
            Self::GrantRoles {
                roles, grantees, ..
            } => format!(
                "GrantRoles(roles={}, grantees={})",
                roles.len(),
                grantees.len()
            ),
            Self::RevokeRoles {
                roles, grantees, ..
            } => format!(
                "RevokeRoles(roles={}, grantees={})",
                roles.len(),
                grantees.len()
            ),
        }
    }
}

impl fmt::Debug for AccessMutation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::CreateUser {
                name,
                if_not_exists,
                password_hash,
                is_admin,
                is_enabled,
                valid_until_ms,
            } => f
                .debug_struct("CreateUser")
                .field("name", name)
                .field("if_not_exists", if_not_exists)
                .field("password_hash", &password_hash.as_ref().map(|_| "***"))
                .field("is_admin", is_admin)
                .field("is_enabled", is_enabled)
                .field("valid_until_ms", valid_until_ms)
                .finish(),
            Self::AlterUser {
                name,
                password_hash,
                valid_until,
                is_enabled,
                is_admin,
                rename_to,
                acting_user,
            } => f
                .debug_struct("AlterUser")
                .field("name", name)
                .field("password_hash", &password_hash.as_ref().map(|_| "***"))
                .field("valid_until", valid_until)
                .field("is_enabled", is_enabled)
                .field("is_admin", is_admin)
                .field("rename_to", rename_to)
                .field("acting_user", acting_user)
                .finish(),
            Self::DropUser {
                name,
                if_exists,
                acting_user,
            } => f
                .debug_struct("DropUser")
                .field("name", name)
                .field("if_exists", if_exists)
                .field("acting_user", acting_user)
                .finish(),
            Self::CreateRole {
                name,
                if_not_exists,
            } => f
                .debug_struct("CreateRole")
                .field("name", name)
                .field("if_not_exists", if_not_exists)
                .finish(),
            Self::AlterRole { name, rename_to } => f
                .debug_struct("AlterRole")
                .field("name", name)
                .field("rename_to", rename_to)
                .finish(),
            Self::DropRole { name, if_exists } => f
                .debug_struct("DropRole")
                .field("name", name)
                .field("if_exists", if_exists)
                .finish(),
            Self::GrantPrivileges {
                privileges,
                target,
                grantees,
                with_grant_option,
            } => f
                .debug_struct("GrantPrivileges")
                .field("privileges", privileges)
                .field("target", target)
                .field("grantees", grantees)
                .field("with_grant_option", with_grant_option)
                .finish(),
            Self::RevokePrivileges {
                privileges,
                target,
                grantees,
                grant_option_only,
            } => f
                .debug_struct("RevokePrivileges")
                .field("privileges", privileges)
                .field("target", target)
                .field("grantees", grantees)
                .field("grant_option_only", grant_option_only)
                .finish(),
            Self::GrantRoles {
                roles,
                grantees,
                with_admin_option,
            } => f
                .debug_struct("GrantRoles")
                .field("roles", roles)
                .field("grantees", grantees)
                .field("with_admin_option", with_admin_option)
                .finish(),
            Self::RevokeRoles {
                roles,
                grantees,
                admin_option_only,
            } => f
                .debug_struct("RevokeRoles")
                .field("roles", roles)
                .field("grantees", grantees)
                .field("admin_option_only", admin_option_only)
                .finish(),
        }
    }
}

mod serde_privilege {
    use super::*;

    pub(super) fn serialize<S: Serializer>(
        value: &Privilege,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_str(value.as_str())
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Privilege, D::Error> {
        let s = String::deserialize(deserializer)?;
        Privilege::from_name(&s)
            .ok_or_else(|| serde::de::Error::custom(format!("unknown privilege {s}")))
    }
}

mod serde_privilege_vec {
    use super::*;

    pub(super) fn serialize<S: Serializer>(
        values: &[Privilege],
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        let names: Vec<&str> = values.iter().map(|p| p.as_str()).collect();
        names.serialize(serializer)
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Vec<Privilege>, D::Error> {
        let names = Vec::<String>::deserialize(deserializer)?;
        names
            .into_iter()
            .map(|s| {
                Privilege::from_name(&s)
                    .ok_or_else(|| serde::de::Error::custom(format!("unknown privilege {s}")))
            })
            .collect()
    }
}

mod serde_grant_object_kind {
    use super::*;

    pub(super) fn serialize<S: Serializer>(
        value: &GrantObjectKind,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_str(value.as_str())
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<GrantObjectKind, D::Error> {
        let s = String::deserialize(deserializer)?;
        GrantObjectKind::from_name(&s)
            .ok_or_else(|| serde::de::Error::custom(format!("unknown grant object kind {s}")))
    }
}

mod serde_btree_pairs {
    use super::*;

    pub(super) fn serialize<K, V, S>(
        map: &BTreeMap<K, V>,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error>
    where
        K: Serialize,
        V: Serialize,
        S: Serializer,
    {
        let pairs: Vec<(&K, &V)> = map.iter().collect();
        pairs.serialize(serializer)
    }

    pub(super) fn deserialize<'de, K, V, D>(
        deserializer: D,
    ) -> std::result::Result<BTreeMap<K, V>, D::Error>
    where
        K: Ord + Deserialize<'de>,
        V: Deserialize<'de>,
        D: Deserializer<'de>,
    {
        let pairs = Vec::<(K, V)>::deserialize(deserializer)?;
        Ok(pairs.into_iter().collect())
    }
}
