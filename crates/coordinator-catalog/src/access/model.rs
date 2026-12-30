/*!
 * Canonical SQL RBAC data model and serializable pre-hashed mutations.
 *
 * Plaintext passwords never appear in any type here: [`PasswordCredential`] stores only
 * salted `Argon2id` PHC hashes, and [`AccessMutation`] carries only pre-hashed credentials
 * so both local persistence and Raft metastore replication are deterministic and secret-safe.
 */

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use coordinator_types::{GrantObjectKind, Privilege, RowPolicyOp};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

/** Reserved internal inter-node authentication username that cannot be created via SQL. */
pub const RESERVED_NODE_USER: &str = "__node__";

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
    /** Account created without credentials; cannot authenticate until a password is set. */
    None,
}

impl PasswordCredential {
    /** Canonical lowercase verifier kind exposed in `system.users.auth_type`. */
    pub const fn auth_type(&self) -> &'static str {
        match self {
            Self::Argon2id(_) => "argon2id",
            Self::None => "none",
        }
    }
}

impl fmt::Debug for PasswordCredential {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Argon2id(_) => f.debug_tuple("Argon2id").field(&"***").finish(),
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

/** Explicit server authentication mode derived from the user table. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthMode {
    /** Zero users exist in the SQL store: anonymous `default` with empty password. */
    Anonymous,
    /** At least one user exists: fail-closed authentication and RBAC enforcement. */
    Enforced,
}

/** One user account record stored in [`SqlAccessState`]. */
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UserRecord {
    pub name: String,
    pub credential: PasswordCredential,
    pub is_admin: bool,
    pub is_enabled: bool,
    pub valid_until_ms: Option<i64>,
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

/** One role record stored in [`SqlAccessState`]. */
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoleRecord {
    pub name: String,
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

// --- Wave 2: Row Policies, Settings Profiles, and Resource Quotas -------------

/**
 * Subject selector (`TO {ALL | <grantee>, ...} [EXCEPT <grantee>, ...]`) shared by
 * [`RowPolicyRecord`], [`SettingsProfileRecord`], and [`QuotaRecord`].
 *
 * Exclusions (`except`) always take precedence over inclusions (`apply_to_all` or
 * `roles_and_users`).
 */
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubjectFilter {
    /** Applies to every non-admin user (`TO ALL`). */
    pub apply_to_all: bool,
    /** Explicit included usernames and/or role names. */
    pub roles_and_users: BTreeSet<String>,
    /** Explicit excluded usernames and/or role names. */
    pub except: BTreeSet<String>,
}

impl SubjectFilter {
    /** Subject selector matching every non-admin user (`TO ALL`). */
    pub fn all() -> Self {
        Self {
            apply_to_all: true,
            roles_and_users: BTreeSet::new(),
            except: BTreeSet::new(),
        }
    }

    /** Whether this selector targets no users or roles (`TO NONE`). */
    pub fn is_empty(&self) -> bool {
        !self.apply_to_all && self.roles_and_users.is_empty()
    }

    /**
     * Evaluate whether `(username, effective_roles)` is matched by this subject filter.
     *
     * Any match in `except` (either `username` or any role in `effective_roles`) overrides
     * `apply_to_all` and `roles_and_users`.
     */
    pub fn matches(&self, username: &str, effective_roles: &[String]) -> bool {
        if self.except.contains(username) || effective_roles.iter().any(|r| self.except.contains(r))
        {
            return false;
        }
        if self.apply_to_all || self.roles_and_users.contains(username) {
            return true;
        }
        effective_roles
            .iter()
            .any(|r| self.roles_and_users.contains(r))
    }

    /** Replace `old_name` with `new_name` in both `roles_and_users` and `except`. */
    pub fn rename_subject(&mut self, old_name: &str, new_name: &str) {
        if self.roles_and_users.remove(old_name) {
            self.roles_and_users.insert(new_name.to_owned());
        }
        if self.except.remove(old_name) {
            self.except.insert(new_name.to_owned());
        }
    }

    /**
     * Remove `name` from both `roles_and_users` and `except`.
     *
     * Clears `except` if removing `name` leaves no targeted subjects so the filter
     * preserves the invariant that `EXCEPT` is never paired with an empty target set.
     */
    pub fn remove_subject(&mut self, name: &str) {
        self.roles_and_users.remove(name);
        self.except.remove(name);
        if self.is_empty() {
            self.except.clear();
        }
    }

    /** Convert into a deterministic SQL AST [`coordinator_sql::SubjectListSpec`]. */
    pub fn to_ast(&self) -> coordinator_sql::SubjectListSpec {
        coordinator_sql::SubjectListSpec {
            apply_to_all: self.apply_to_all,
            roles_and_users: self.roles_and_users.iter().cloned().collect(),
            except: self.except.iter().cloned().collect(),
        }
    }
}

/** Combination mode of a persisted `ROW POLICY` (`PERMISSIVE` vs `RESTRICTIVE`). */
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum RowPolicyMode {
    Permissive,
    Restrictive,
}

impl RowPolicyMode {
    /** Canonical uppercase SQL label. */
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Permissive => "PERMISSIVE",
            Self::Restrictive => "RESTRICTIVE",
        }
    }
}

/** Statement command scope of a persisted `ROW POLICY`. */
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum RowPolicyCommand {
    All,
    Select,
    Insert,
    Update,
    Delete,
}

impl RowPolicyCommand {
    /** Canonical uppercase SQL label. */
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::All => "ALL",
            Self::Select => "SELECT",
            Self::Insert => "INSERT",
            Self::Update => "UPDATE",
            Self::Delete => "DELETE",
        }
    }

    /** Whether this command scope applies to `op`. */
    pub const fn matches(self, op: RowPolicyOp) -> bool {
        match self {
            Self::All => true,
            Self::Select => matches!(op, RowPolicyOp::Select),
            Self::Insert => matches!(op, RowPolicyOp::Insert),
            Self::Update => matches!(op, RowPolicyOp::Update),
            Self::Delete => matches!(op, RowPolicyOp::Delete),
        }
    }
}

/** Composite map key uniquely identifying one `ROW POLICY` on `(database, table, name)`. */
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct RowPolicyKey {
    pub database: String,
    pub table: String,
    pub name: String,
}

/** Persisted row-level security policy definition. */
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RowPolicyRecord {
    pub name: String,
    pub database: String,
    pub table: String,
    pub mode: RowPolicyMode,
    pub command: RowPolicyCommand,
    /** Canonical SQL text of the `USING` predicate expression, if present. */
    pub using_expr: Option<String>,
    /** Canonical SQL text of the `WITH CHECK` predicate expression, if present. */
    pub with_check_expr: Option<String>,
    pub subjects: SubjectFilter,
}

/** Mutability constraint of one setting entry in a [`SettingsProfileRecord`]. */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SettingWritability {
    Writable,
    Readonly,
}

impl SettingWritability {
    /** Canonical uppercase SQL label. */
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Writable => "WRITABLE",
            Self::Readonly => "READONLY",
        }
    }
}

/**
 * Typed setting value stored inside a [`SettingsProfileRecord`].
 *
 * [`PartialEq`] and [`Eq`] compare `Float64` values via [`f64::to_bits`] so state equality,
 * snapshots, and Raft replication remain strictly deterministic.
 */
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ProfileSettingValue {
    UInt64(u64),
    Float64(f64),
    Bool(bool),
    String(String),
}

impl PartialEq for ProfileSettingValue {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::UInt64(a), Self::UInt64(b)) => a == b,
            (Self::Float64(a), Self::Float64(b)) => a.to_bits() == b.to_bits(),
            (Self::Bool(a), Self::Bool(b)) => a == b,
            (Self::String(a), Self::String(b)) => a == b,
            _ => false,
        }
    }
}

impl Eq for ProfileSettingValue {}

impl ProfileSettingValue {
    /** Whether this value is a finite numeric value (`UInt64` or finite `Float64`). */
    pub fn is_finite_numeric(&self) -> bool {
        match self {
            Self::UInt64(_) => true,
            Self::Float64(v) => v.is_finite(),
            Self::Bool(_) | Self::String(_) => false,
        }
    }

    /** Whether this value is numerically zero (`0` or `0.0`). */
    pub fn is_zero_numeric(&self) -> bool {
        match self {
            Self::UInt64(v) => *v == 0,
            Self::Float64(v) => *v == 0.0,
            Self::Bool(_) | Self::String(_) => false,
        }
    }

    /** Whether this value is strictly greater than zero. */
    pub fn is_positive_numeric(&self) -> bool {
        match self {
            Self::UInt64(v) => *v > 0,
            Self::Float64(v) => v.is_finite() && *v > 0.0,
            Self::Bool(_) | Self::String(_) => false,
        }
    }

    /**
     * Compare two numeric setting values cleanly.
     *
     * Uses exact integer comparison for `(UInt64, UInt64)` to avoid `f64` rounding above
     * `2^53`. Returns `None` if either operand is non-numeric or `NaN`.
     */
    pub fn compare_numeric(&self, other: &Self) -> Option<Ordering> {
        match (self, other) {
            (Self::UInt64(a), Self::UInt64(b)) => Some(a.cmp(b)),
            (Self::Float64(a), Self::Float64(b)) => a.partial_cmp(b),
            (Self::UInt64(a), Self::Float64(b)) => (*a as f64).partial_cmp(b),
            (Self::Float64(a), Self::UInt64(b)) => a.partial_cmp(&(*b as f64)),
            _ => None,
        }
    }

    /** Convert into a SQL [`coordinator_sql::Literal`] for canonical `SHOW CREATE` rendering. */
    pub fn to_literal(&self) -> coordinator_sql::Literal {
        match self {
            Self::UInt64(v) => coordinator_sql::Literal::Number(coordinator_sql::NumberLiteral {
                text: v.to_string(),
                value: coordinator_sql::NumberValue::UInt64(*v),
            }),
            Self::Float64(v) => coordinator_sql::Literal::Number(coordinator_sql::NumberLiteral {
                text: v.to_string(),
                value: coordinator_sql::NumberValue::Float64(*v),
            }),
            Self::Bool(true) => coordinator_sql::Literal::True,
            Self::Bool(false) => coordinator_sql::Literal::False,
            Self::String(s) => coordinator_sql::Literal::Text(s.clone()),
        }
    }
}

/** One setting default and/or constraint inside a [`SettingsProfileRecord`]. */
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProfileSettingEntry {
    pub name: String,
    pub value: Option<ProfileSettingValue>,
    pub min: Option<ProfileSettingValue>,
    pub max: Option<ProfileSettingValue>,
    pub writability: Option<SettingWritability>,
}

/** Persisted named settings profile with optional inheritance and subject assignments. */
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SettingsProfileRecord {
    pub name: String,
    pub settings: Vec<ProfileSettingEntry>,
    pub inherit: Vec<String>,
    pub subjects: SubjectFilter,
}

/** Accounting bucket key strategy for a persisted [`QuotaRecord`]. */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum QuotaKeyType {
    #[default]
    None,
    UserName,
    ClientKey,
}

impl QuotaKeyType {
    /** Canonical uppercase SQL label. */
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "NONE",
            Self::UserName => "USER_NAME",
            Self::ClientKey => "CLIENT_KEY",
        }
    }
}

/** Per-interval hard resource limits inside a [`QuotaInterval`]. */
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuotaLimits {
    pub max_queries: Option<u64>,
    pub max_errors: Option<u64>,
    pub max_result_rows: Option<u64>,
    pub max_read_rows: Option<u64>,
    pub max_execution_time_ms: Option<u64>,
}

impl QuotaLimits {
    /** Whether all five resource limit fields are `None`. */
    pub const fn is_empty(&self) -> bool {
        self.max_queries.is_none()
            && self.max_errors.is_none()
            && self.max_result_rows.is_none()
            && self.max_read_rows.is_none()
            && self.max_execution_time_ms.is_none()
    }
}

/** Enforcement mode of a persisted [`QuotaInterval`]. */
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum QuotaIntervalMode {
    Limited(QuotaLimits),
    NoLimits,
    TrackingOnly,
}

/** One persisted time window of a [`QuotaRecord`]. */
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuotaInterval {
    pub duration_secs: u64,
    pub randomized: bool,
    pub mode: QuotaIntervalMode,
}

/** Persisted resource quota definition. */
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuotaRecord {
    pub name: String,
    pub key_type: QuotaKeyType,
    pub intervals: Vec<QuotaInterval>,
    pub subjects: SubjectFilter,
    /**
     * Monotonic revision bumped on creation and whenever `name`, `key_type`, or `intervals`
     * change so replicated nodes never reuse stale in-memory quota buckets.
     */
    #[serde(default)]
    pub generation: u64,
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
    /** Row-level security policies keyed by `(database, table, name)`. */
    #[serde(default, with = "serde_btree_pairs")]
    pub row_policies: BTreeMap<RowPolicyKey, RowPolicyRecord>,
    /** Named settings profiles keyed by profile name. */
    #[serde(default)]
    pub settings_profiles: BTreeMap<String, SettingsProfileRecord>,
    /** Resource quotas keyed by quota name. */
    #[serde(default)]
    pub quotas: BTreeMap<String, QuotaRecord>,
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
    CreateRowPolicy {
        record: RowPolicyRecord,
        if_not_exists: bool,
    },
    AlterRowPolicy {
        key: RowPolicyKey,
        if_exists: bool,
        rename_to: Option<String>,
        mode: Option<RowPolicyMode>,
        command: Option<RowPolicyCommand>,
        /** `None` leaves `using_expr` unchanged; `Some(None)` clears it; `Some(Some(sql))` sets it. */
        using_expr: Option<Option<String>>,
        /** `None` leaves `with_check_expr` unchanged; `Some(None)` clears it; `Some(Some(sql))` sets it. */
        with_check_expr: Option<Option<String>>,
        subjects: Option<SubjectFilter>,
    },
    DropRowPolicy {
        key: RowPolicyKey,
        if_exists: bool,
    },
    CreateSettingsProfile {
        record: SettingsProfileRecord,
        if_not_exists: bool,
    },
    AlterSettingsProfile {
        name: String,
        if_exists: bool,
        rename_to: Option<String>,
        settings: Option<Vec<ProfileSettingEntry>>,
        inherit: Option<Vec<String>>,
        subjects: Option<SubjectFilter>,
    },
    DropSettingsProfile {
        name: String,
        if_exists: bool,
    },
    CreateQuota {
        record: QuotaRecord,
        if_not_exists: bool,
    },
    AlterQuota {
        name: String,
        if_exists: bool,
        rename_to: Option<String>,
        key_type: Option<QuotaKeyType>,
        intervals: Option<Vec<QuotaInterval>>,
        subjects: Option<SubjectFilter>,
    },
    DropQuota {
        name: String,
        if_exists: bool,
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
            Self::CreateRowPolicy { record, .. } => {
                format!(
                    "CreateRowPolicy({} ON {}.{})",
                    record.name, record.database, record.table
                )
            }
            Self::AlterRowPolicy { key, .. } => {
                format!(
                    "AlterRowPolicy({} ON {}.{})",
                    key.name, key.database, key.table
                )
            }
            Self::DropRowPolicy { key, .. } => {
                format!(
                    "DropRowPolicy({} ON {}.{})",
                    key.name, key.database, key.table
                )
            }
            Self::CreateSettingsProfile { record, .. } => {
                format!("CreateSettingsProfile({})", record.name)
            }
            Self::AlterSettingsProfile { name, .. } => format!("AlterSettingsProfile({name})"),
            Self::DropSettingsProfile { name, .. } => format!("DropSettingsProfile({name})"),
            Self::CreateQuota { record, .. } => format!("CreateQuota({})", record.name),
            Self::AlterQuota { name, .. } => format!("AlterQuota({name})"),
            Self::DropQuota { name, .. } => format!("DropQuota({name})"),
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
            Self::CreateRowPolicy {
                record,
                if_not_exists,
            } => f
                .debug_struct("CreateRowPolicy")
                .field("record", record)
                .field("if_not_exists", if_not_exists)
                .finish(),
            Self::AlterRowPolicy {
                key,
                if_exists,
                rename_to,
                mode,
                command,
                using_expr,
                with_check_expr,
                subjects,
            } => f
                .debug_struct("AlterRowPolicy")
                .field("key", key)
                .field("if_exists", if_exists)
                .field("rename_to", rename_to)
                .field("mode", mode)
                .field("command", command)
                .field("using_expr", using_expr)
                .field("with_check_expr", with_check_expr)
                .field("subjects", subjects)
                .finish(),
            Self::DropRowPolicy { key, if_exists } => f
                .debug_struct("DropRowPolicy")
                .field("key", key)
                .field("if_exists", if_exists)
                .finish(),
            Self::CreateSettingsProfile {
                record,
                if_not_exists,
            } => f
                .debug_struct("CreateSettingsProfile")
                .field("record", record)
                .field("if_not_exists", if_not_exists)
                .finish(),
            Self::AlterSettingsProfile {
                name,
                if_exists,
                rename_to,
                settings,
                inherit,
                subjects,
            } => f
                .debug_struct("AlterSettingsProfile")
                .field("name", name)
                .field("if_exists", if_exists)
                .field("rename_to", rename_to)
                .field("settings", settings)
                .field("inherit", inherit)
                .field("subjects", subjects)
                .finish(),
            Self::DropSettingsProfile { name, if_exists } => f
                .debug_struct("DropSettingsProfile")
                .field("name", name)
                .field("if_exists", if_exists)
                .finish(),
            Self::CreateQuota {
                record,
                if_not_exists,
            } => f
                .debug_struct("CreateQuota")
                .field("record", record)
                .field("if_not_exists", if_not_exists)
                .finish(),
            Self::AlterQuota {
                name,
                if_exists,
                rename_to,
                key_type,
                intervals,
                subjects,
            } => f
                .debug_struct("AlterQuota")
                .field("name", name)
                .field("if_exists", if_exists)
                .field("rename_to", rename_to)
                .field("key_type", key_type)
                .field("intervals", intervals)
                .field("subjects", subjects)
                .finish(),
            Self::DropQuota { name, if_exists } => f
                .debug_struct("DropQuota")
                .field("name", name)
                .field("if_exists", if_exists)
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
