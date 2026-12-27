/*!
 * AST types for SQL RBAC statements:
 * - Wave 1: `CREATE/ALTER/DROP USER`, `CREATE/ALTER/DROP ROLE`, `GRANT`, `REVOKE`, `SET ROLE`,
 *   and `SHOW USERS / ROLES / GRANTS`.
 * - Wave 2: `CREATE/ALTER/DROP ROW POLICY`, `CREATE/ALTER/DROP SETTINGS PROFILE`,
 *   `CREATE/ALTER/DROP QUOTA`, and their `SHOW` / `SHOW CREATE` introspection commands.
 */

use std::fmt;

use coordinator_types::{GrantObjectKind, Privilege};

use crate::ast_expr::{Expr, Literal, NumberLiteral};
use crate::ast_stmt::QualifiedName;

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

// --- Wave 2: Row Policies, Settings Profiles, and Quotas ----------------------

/**
 * Target subject selector (`TO {ALL | <grantee>, ...} [EXCEPT <grantee>, ...]`) shared by
 * `ROW POLICY`, `SETTINGS PROFILE`, and `QUOTA` definitions.
 */
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SubjectListSpec {
    /** Applies to every non-admin user (`TO ALL`). */
    pub apply_to_all: bool,
    /** Explicit user and/or role names included (`TO u1, r1`). */
    pub roles_and_users: Vec<String>,
    /** Explicit user and/or role names excluded (`EXCEPT u2, r2`). */
    pub except: Vec<String>,
}

impl SubjectListSpec {
    /** Subject selector matching all non-admin users (`TO ALL`). */
    pub fn all() -> Self {
        Self {
            apply_to_all: true,
            roles_and_users: Vec::new(),
            except: Vec::new(),
        }
    }

    /** Whether this selector targets no users or roles (`TO NONE`). */
    pub fn is_empty(&self) -> bool {
        !self.apply_to_all && self.roles_and_users.is_empty()
    }
}

/** Subject assignment update in `ALTER ROW POLICY`, `ALTER SETTINGS PROFILE`, and `ALTER QUOTA`. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SubjectUpdateSpec {
    /** Replace target subjects (`TO ... [EXCEPT ...]`). */
    Set(SubjectListSpec),
    /** Clear all target subjects (`TO NONE`). */
    Clear,
}

/** Combination mode of a `ROW POLICY` (`AS PERMISSIVE` vs `AS RESTRICTIVE`). */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RowPolicyModeSpec {
    /** Combined with other permissive policies using logical `OR` (default). */
    #[default]
    Permissive,
    /** Combined with permissive policies and other restrictive policies using logical `AND`. */
    Restrictive,
}

impl RowPolicyModeSpec {
    /** Canonical uppercase SQL spelling (`"PERMISSIVE"` or `"RESTRICTIVE"`). */
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Permissive => "PERMISSIVE",
            Self::Restrictive => "RESTRICTIVE",
        }
    }
}

/** Statement command scope of a `ROW POLICY` (`FOR {ALL | SELECT | INSERT | UPDATE | DELETE}`). */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RowPolicyCommandSpec {
    /** Applies to `SELECT`, `INSERT`, `UPDATE`, and `DELETE` (default). */
    #[default]
    All,
    /** Applies only to `SELECT` (and reads inside views, CTEs, subqueries, and joins). */
    Select,
    /** Applies only to `INSERT` (and `MERGE ... INSERT`). */
    Insert,
    /** Applies only to `UPDATE` (and `ON CONFLICT DO UPDATE` / `MERGE ... UPDATE`). */
    Update,
    /** Applies only to `DELETE` (and `MERGE ... DELETE`). */
    Delete,
}

impl RowPolicyCommandSpec {
    /** Canonical uppercase SQL spelling. */
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::All => "ALL",
            Self::Select => "SELECT",
            Self::Insert => "INSERT",
            Self::Update => "UPDATE",
            Self::Delete => "DELETE",
        }
    }
}

/** Update to `USING` or `WITH CHECK` in `ALTER ROW POLICY`. */
#[derive(Debug, Clone, PartialEq)]
pub enum RowPolicyExprUpdate {
    /** Set or replace the predicate expression. */
    Set(Box<Expr>),
    /** Clear the predicate expression (`USING NONE` / `WITH CHECK NONE`). */
    Clear,
}

/** `CREATE ROW POLICY [IF NOT EXISTS] <name> ON [db.]<table> ...`. */
#[derive(Debug, Clone, PartialEq)]
pub struct CreateRowPolicyStmt {
    /** Suppress `ROW_POLICY_ALREADY_EXISTS` when a policy with the same name exists on `table`. */
    pub if_not_exists: bool,
    /** Unqualified policy name within `(db, table)`. */
    pub name: String,
    /** Target table (`[db.]<table>`). */
    pub table: QualifiedName,
    /** Combination mode (`PERMISSIVE` by default). */
    pub mode: RowPolicyModeSpec,
    /** Target command (`ALL` by default). */
    pub command: RowPolicyCommandSpec,
    /** Optional `USING (<expr>)` filter predicate. */
    pub using_expr: Option<Expr>,
    /** Optional `WITH CHECK (<expr>)` write-validation predicate. */
    pub with_check_expr: Option<Expr>,
    /** Subject selector (defaults to `TO ALL` when omitted). */
    pub subjects: SubjectListSpec,
}

/** `ALTER ROW POLICY [IF EXISTS] <name> ON [db.]<table> ...`. */
#[derive(Debug, Clone, PartialEq)]
pub struct AlterRowPolicyStmt {
    /** Suppress `UNKNOWN_ROW_POLICY` when the policy does not exist. */
    pub if_exists: bool,
    /** Existing policy name. */
    pub name: String,
    /** Target table (`[db.]<table>`). */
    pub table: QualifiedName,
    /** Optional new policy name (`RENAME TO <new_name>`). */
    pub rename_to: Option<String>,
    /** Optional updated combination mode (`AS PERMISSIVE | RESTRICTIVE`). */
    pub mode: Option<RowPolicyModeSpec>,
    /** Optional updated command scope (`FOR ...`). */
    pub command: Option<RowPolicyCommandSpec>,
    /** Optional update to `USING`. */
    pub using_expr: Option<RowPolicyExprUpdate>,
    /** Optional update to `WITH CHECK`. */
    pub with_check_expr: Option<RowPolicyExprUpdate>,
    /** Optional update to `TO ...`. */
    pub subjects: Option<SubjectUpdateSpec>,
}

/** `DROP ROW POLICY [IF EXISTS] <name> ON [db.]<table>`. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DropRowPolicyStmt {
    /** Suppress `UNKNOWN_ROW_POLICY` when the policy does not exist. */
    pub if_exists: bool,
    /** Policy name to remove. */
    pub name: String,
    /** Target table (`[db.]<table>`). */
    pub table: QualifiedName,
}

/** Mutability constraint on one setting inside a `SETTINGS PROFILE`. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SettingWritabilitySpec {
    /** Setting may be changed by the user within any `MIN`/`MAX` bounds (`WRITABLE`). */
    Writable,
    /** Setting cannot be changed by `SET`, request settings, or statement `SETTINGS` (`READONLY`). */
    Readonly,
}

impl SettingWritabilitySpec {
    /** Canonical uppercase SQL spelling (`"WRITABLE"` or `"READONLY"`). */
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Writable => "WRITABLE",
            Self::Readonly => "READONLY",
        }
    }
}

/** One setting entry inside `CREATE/ALTER SETTINGS PROFILE`: `<name> [= <lit>] [MIN <lit>] [MAX <lit>] [READONLY | WRITABLE]`. */
#[derive(Debug, Clone, PartialEq)]
pub struct ProfileSettingSpec {
    /** Query setting name (e.g. `max_workers`, `max_read_rows`). */
    pub name: String,
    /** Optional default value (`= <literal>`). */
    pub value: Option<Literal>,
    /** Optional lower bound (`MIN <literal>`). */
    pub min: Option<Literal>,
    /** Optional upper bound (`MAX <literal>`). */
    pub max: Option<Literal>,
    /** Optional mutability flag (`READONLY` or `WRITABLE`). */
    pub writability: Option<SettingWritabilitySpec>,
}

/** `CREATE SETTINGS PROFILE [IF NOT EXISTS] <name> [SETTINGS ...] [INHERIT ...] [TO ...]`. */
#[derive(Debug, Clone, PartialEq)]
pub struct CreateSettingsProfileStmt {
    /** Suppress `SETTINGS_PROFILE_ALREADY_EXISTS` when the profile already exists. */
    pub if_not_exists: bool,
    /** Unqualified settings profile name. */
    pub name: String,
    /** Setting defaults and constraints defined directly on this profile. */
    pub settings: Vec<ProfileSettingSpec>,
    /** Parent profile names inherited by this profile. */
    pub inherit: Vec<String>,
    /** Subject selector (defaults to empty / unassigned when omitted). */
    pub subjects: SubjectListSpec,
}

/** `ALTER SETTINGS PROFILE [IF EXISTS] <name> ...`. */
#[derive(Debug, Clone, PartialEq)]
pub struct AlterSettingsProfileStmt {
    /** Suppress `UNKNOWN_SETTINGS_PROFILE` when the profile does not exist. */
    pub if_exists: bool,
    /** Existing settings profile name. */
    pub name: String,
    /** Optional new profile name (`RENAME TO <new_name>`). */
    pub rename_to: Option<String>,
    /** Replace setting rules (`Some(vec)`), clear them (`Some(vec![])` for `SETTINGS NONE`), or leave unchanged (`None`). */
    pub settings: Option<Vec<ProfileSettingSpec>>,
    /** Replace inherited parent profiles (`Some(vec)`), clear them (`Some(vec![])` for `INHERIT NONE`), or leave unchanged (`None`). */
    pub inherit: Option<Vec<String>>,
    /** Optional update to target subjects (`TO ...` or `TO NONE`). */
    pub subjects: Option<SubjectUpdateSpec>,
}

/** `DROP SETTINGS PROFILE [IF EXISTS] <name>`. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DropSettingsProfileStmt {
    /** Suppress `UNKNOWN_SETTINGS_PROFILE` when the profile does not exist. */
    pub if_exists: bool,
    /** Profile name to remove. */
    pub name: String,
}

/** Quota accounting bucket key (`KEYED BY {NONE | USER_NAME | CLIENT_KEY}`). */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum QuotaKeyTypeSpec {
    /** One shared bucket across all subjects matched by the quota (`NONE`, default). */
    #[default]
    None,
    /** One independent bucket per authenticated username (`USER_NAME`). */
    UserName,
    /** One independent bucket per client-supplied `quota_key`, falling back to username (`CLIENT_KEY`). */
    ClientKey,
}

impl QuotaKeyTypeSpec {
    /** Canonical uppercase SQL spelling. */
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "NONE",
            Self::UserName => "USER_NAME",
            Self::ClientKey => "CLIENT_KEY",
        }
    }
}

/** Duration unit for a `QUOTA` interval (`SECOND`, `MINUTE`, `HOUR`, `DAY`). */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuotaIntervalUnitSpec {
    Second,
    Minute,
    Hour,
    Day,
}

impl QuotaIntervalUnitSpec {
    /** Convert `count` units into whole seconds, returning `None` on overflow. */
    pub const fn to_seconds(self, count: u64) -> Option<u64> {
        let factor = match self {
            Self::Second => 1,
            Self::Minute => 60,
            Self::Hour => 3_600,
            Self::Day => 86_400,
        };
        count.checked_mul(factor)
    }

    /** Canonical uppercase SQL unit spelling (singular for `count == 1`, plural otherwise). */
    pub const fn as_str(self, count: u64) -> &'static str {
        match (self, count == 1) {
            (Self::Second, true) => "SECOND",
            (Self::Second, false) => "SECONDS",
            (Self::Minute, true) => "MINUTE",
            (Self::Minute, false) => "MINUTES",
            (Self::Hour, true) => "HOUR",
            (Self::Hour, false) => "HOURS",
            (Self::Day, true) => "DAY",
            (Self::Day, false) => "DAYS",
        }
    }
}

/** Resource metric tracked and limited inside one `QUOTA` interval. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuotaLimitMetricSpec {
    /** Total started queries (`queries`). */
    Queries,
    /** Total failed queries (`errors`). */
    Errors,
    /** Total produced result rows (`result_rows`). */
    ResultRows,
    /** Total physical rows read from storage (`read_rows`). */
    ReadRows,
    /** Total cumulative query execution time in seconds (`execution_time`). */
    ExecutionTime,
}

impl QuotaLimitMetricSpec {
    /** Canonical lowercase SQL metric name. */
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Queries => "queries",
            Self::Errors => "errors",
            Self::ResultRows => "result_rows",
            Self::ReadRows => "read_rows",
            Self::ExecutionTime => "execution_time",
        }
    }
}

/** One `<metric> = <number>` limit item inside a `QUOTA` interval's `MAX` clause. */
#[derive(Debug, Clone, PartialEq)]
pub struct QuotaLimitSpec {
    /** Metric being capped. */
    pub metric: QuotaLimitMetricSpec,
    /** Non-negative limit value (integer for counts, integer or fractional seconds for `execution_time`). */
    pub value: NumberLiteral,
}

/** Enforcement mode of a single `QUOTA` interval. */
#[derive(Debug, Clone, PartialEq)]
pub enum QuotaIntervalModeSpec {
    /** Hard limits enforced on one or more resource metrics (`MAX ...`). */
    Max(Vec<QuotaLimitSpec>),
    /** Interval imposes no limits (`NO LIMITS`). */
    NoLimits,
    /** Usage counters are tracked and visible without rejecting queries (`TRACKING ONLY`). */
    TrackingOnly,
}

/** One time window inside `CREATE QUOTA` or `ALTER QUOTA`. */
#[derive(Debug, Clone, PartialEq)]
pub struct QuotaIntervalSpec {
    /** Positive count of `unit`. */
    pub duration: u64,
    /** Interval duration unit. */
    pub unit: QuotaIntervalUnitSpec,
    /** Whether the window phase is randomized per bucket (`RANDOMIZED INTERVAL`). */
    pub randomized: bool,
    /** Enforcement mode (`MAX ...`, `NO LIMITS`, or `TRACKING ONLY`). */
    pub mode: QuotaIntervalModeSpec,
}

/** `CREATE QUOTA [IF NOT EXISTS] <name> [KEYED BY ...] [FOR ...] [TO ...]`. */
#[derive(Debug, Clone, PartialEq)]
pub struct CreateQuotaStmt {
    /** Suppress `QUOTA_ALREADY_EXISTS` when the quota already exists. */
    pub if_not_exists: bool,
    /** Unqualified quota name. */
    pub name: String,
    /** Bucket key strategy (`NONE` by default). */
    pub key_type: QuotaKeyTypeSpec,
    /** Time-window intervals configured on this quota. */
    pub intervals: Vec<QuotaIntervalSpec>,
    /** Subject selector (defaults to empty / unassigned when omitted). */
    pub subjects: SubjectListSpec,
}

/** `ALTER QUOTA [IF EXISTS] <name> ...`. */
#[derive(Debug, Clone, PartialEq)]
pub struct AlterQuotaStmt {
    /** Suppress `UNKNOWN_QUOTA` when the quota does not exist. */
    pub if_exists: bool,
    /** Existing quota name. */
    pub name: String,
    /** Optional new quota name (`RENAME TO <new_name>`). */
    pub rename_to: Option<String>,
    /** Optional updated bucket key strategy (`KEYED BY ...`). */
    pub key_type: Option<QuotaKeyTypeSpec>,
    /** Optional replacement interval definitions (`FOR ...`). */
    pub intervals: Option<Vec<QuotaIntervalSpec>>,
    /** Optional update to target subjects (`TO ...` or `TO NONE`). */
    pub subjects: Option<SubjectUpdateSpec>,
}

/** `DROP QUOTA [IF EXISTS] <name>`. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DropQuotaStmt {
    /** Suppress `UNKNOWN_QUOTA` when the quota does not exist. */
    pub if_exists: bool,
    /** Quota name to remove. */
    pub name: String,
}
