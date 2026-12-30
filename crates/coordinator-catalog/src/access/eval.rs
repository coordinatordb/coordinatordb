/*!
 * Immutable RBAC snapshot, role-graph evaluation, cycle detection, anti-lockout
 * enforcement, deterministic mutation application, and canonical `SHOW CREATE` / `SHOW GRANTS`
 * rendering.
 */

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::time::{SystemTime, UNIX_EPOCH};

use coordinator_sql::{
    CreateRoleStmt, CreateUserStmt, GrantPrivilegeSpec, GrantStmt, GrantTargetSpec, Layout,
    format_create_role, format_create_user, format_grant,
};
use coordinator_types::{ActiveRoleSet, Error, ErrorCode, GrantObjectKind, Privilege, Result};

use crate::access::model::{
    AccessMutation, AccountStatus, AuthMode, GrantKey, GrantTarget, GranteeKind,
    PasswordCredential, QuotaRecord, RESERVED_NODE_USER, RoleGrantKey, RoleRecord, RowPolicyKey,
    RowPolicyRecord, SettingsProfileRecord, SqlAccessState, UserRecord,
};
use crate::access::password::{dummy_verify, validate_argon2id_hash, verify_password};
use crate::access::store::format_valid_until;
use crate::access::wave2::{
    apply_wave2_mutation, remove_subject_from_wave2_objects, rename_subject_in_wave2_objects,
};

/** Return current wall-clock UTC time in milliseconds since the Unix epoch. */
pub fn now_utc_ms() -> i64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(d) => i64::try_from(d.as_millis()).unwrap_or(i64::MAX),
        Err(e) => -(i64::try_from(e.duration().as_millis()).unwrap_or(i64::MAX)),
    }
}

/**
 * Immutable point-in-time RBAC snapshot built directly from [`SqlAccessState`].
 *
 * Shared via `Arc<AccessSnapshot>` so hot-path authorization and authentication perform
 * zero write locking and never block on disk persistence.
 */
#[derive(Debug, Clone, Default)]
pub struct AccessSnapshot {
    /** Monotonic version of the underlying [`SqlAccessState`]. */
    pub sql_version: u64,
    /** Users keyed by username. */
    pub users: BTreeMap<String, UserRecord>,
    /** Roles keyed by role name. */
    pub roles: BTreeMap<String, RoleRecord>,
    /** Privilege grants keyed by [`GrantKey`], storing `with_grant_option`. */
    pub grants: BTreeMap<GrantKey, bool>,
    /** Role memberships keyed by [`RoleGrantKey`], storing `with_admin_option`. */
    pub role_grants: BTreeMap<RoleGrantKey, bool>,
    /** Row-level security policies keyed by `(database, table, name)`. */
    pub row_policies: BTreeMap<RowPolicyKey, RowPolicyRecord>,
    /** Named settings profiles keyed by profile name. */
    pub settings_profiles: BTreeMap<String, SettingsProfileRecord>,
    /** Resource quotas keyed by quota name. */
    pub quotas: BTreeMap<String, QuotaRecord>,
}

impl AccessSnapshot {
    /** Build an immutable snapshot directly from `sql_state`. */
    pub fn from_state(sql_state: &SqlAccessState) -> Self {
        Self {
            sql_version: sql_state.version,
            users: sql_state.users.clone(),
            roles: sql_state.roles.clone(),
            grants: sql_state.grants.clone(),
            role_grants: sql_state.role_grants.clone(),
            row_policies: sql_state.row_policies.clone(),
            settings_profiles: sql_state.settings_profiles.clone(),
            quotas: sql_state.quotas.clone(),
        }
    }

    /** Current authentication mode derived from the user count. */
    pub fn auth_mode(&self) -> AuthMode {
        if self.users.is_empty() {
            AuthMode::Anonymous
        } else {
            AuthMode::Enforced
        }
    }

    /** Whether zero users exist and anonymous `default` access is permitted. */
    pub fn is_anonymous_mode(&self) -> bool {
        self.auth_mode() == AuthMode::Anonymous
    }

    /**
     * Authenticate `(username, password)` at `now_ms` without user-enumeration timing leaks.
     *
     * Checks password validity **before** checking account disabled/expired status so an
     * attacker without valid credentials cannot probe whether an account is disabled.
     *
     * # Errors
     *
     * - `AUTHENTICATION_REQUIRED` (`5007`) - `username` is empty.
     * - `AUTHENTICATION_FAILED` (`5008`) - unknown user, wrong password, or `auth_type = 'none'`.
     * - `ACCOUNT_DISABLED` (`5013`) - password matched, but the account is disabled or expired.
     */
    pub fn authenticate(&self, username: &str, password: &str, now_ms: i64) -> Result<()> {
        if username.is_empty() {
            return Err(Error::new(
                ErrorCode::AuthenticationRequired,
                "Access requires credentials",
            ));
        }
        if self.is_anonymous_mode() {
            if username == "default" && password.is_empty() {
                return Ok(());
            }
            return Err(Error::new(
                ErrorCode::AuthenticationFailed,
                "Authentication failed",
            ));
        }
        let Some(user) = self.users.get(username) else {
            dummy_verify(password);
            return Err(Error::new(
                ErrorCode::AuthenticationFailed,
                "Authentication failed",
            ));
        };
        if !verify_password(&user.credential, password) {
            return Err(Error::new(
                ErrorCode::AuthenticationFailed,
                "Authentication failed",
            ));
        }
        match user.status_at(now_ms) {
            AccountStatus::Active => Ok(()),
            AccountStatus::Disabled => Err(Error::new(
                ErrorCode::AccountDisabled,
                format!("User account '{username}' is disabled"),
            )),
            AccountStatus::Expired { .. } => Err(Error::new(
                ErrorCode::AccountDisabled,
                format!("User account '{username}' has expired"),
            )),
        }
    }

    /**
     * Verify that an already-authenticated session's `username` still exists, is enabled,
     * and has not expired at `now_ms`.
     *
     * # Errors
     *
     * - `AUTHENTICATION_FAILED` (`5008`) - user was dropped while the session was open.
     * - `ACCOUNT_DISABLED` (`5013`) - user was disabled or expired.
     */
    pub fn check_account_active(&self, username: &str, now_ms: i64) -> Result<()> {
        if self.is_anonymous_mode() {
            return Ok(());
        }
        let Some(user) = self.users.get(username) else {
            return Err(Error::new(
                ErrorCode::AuthenticationFailed,
                format!("Authenticated user '{username}' no longer exists"),
            ));
        };
        match user.status_at(now_ms) {
            AccountStatus::Active => Ok(()),
            AccountStatus::Disabled => Err(Error::new(
                ErrorCode::AccountDisabled,
                format!("User account '{username}' is disabled"),
            )),
            AccountStatus::Expired { .. } => Err(Error::new(
                ErrorCode::AccountDisabled,
                format!("User account '{username}' has expired"),
            )),
        }
    }

    /** Return whether `username` is an active explicit `ADMIN` account at `now_ms`. */
    pub fn is_admin(&self, username: &str, now_ms: i64) -> bool {
        self.users
            .get(username)
            .is_some_and(|u| u.is_admin && u.status_at(now_ms) == AccountStatus::Active)
    }

    /** Return whether `username` holds `ADMIN` or `SYSTEM` privilege at `now_ms`. */
    pub fn has_admin_or_system(&self, username: &str, now_ms: i64) -> bool {
        self.allows(
            username,
            &ActiveRoleSet::All,
            Privilege::System,
            GrantObjectKind::Table,
            "system",
            "*",
            now_ms,
        )
    }

    /** Return all roles granted directly or transitively to `username`, sorted. */
    pub fn all_granted_roles(&self, username: &str) -> BTreeSet<String> {
        let mut visited = BTreeSet::new();
        let mut queue = VecDeque::new();
        for key in self.role_grants.keys() {
            if key.grantee_kind == GranteeKind::User
                && key.grantee_name == username
                && self.roles.contains_key(&key.role_name)
                && visited.insert(key.role_name.clone())
            {
                queue.push_back(key.role_name.clone());
            }
        }
        self.expand_role_queue(&mut visited, &mut queue);
        visited
    }

    /**
     * Resolve the sorted list of currently active roles for `username` under `active`.
     *
     * For [`ActiveRoleSet::Named`], any role that was revoked since `SET ROLE` ran is
     * silently dropped rather than granting stale rights.
     */
    pub fn expand_active_roles(&self, username: &str, active: &ActiveRoleSet) -> Vec<String> {
        if self.is_anonymous_mode() {
            return Vec::new();
        }
        match active {
            ActiveRoleSet::None => Vec::new(),
            ActiveRoleSet::All => self.all_granted_roles(username).into_iter().collect(),
            ActiveRoleSet::Named(selected) => {
                let granted = self.all_granted_roles(username);
                let mut visited = BTreeSet::new();
                let mut queue = VecDeque::new();
                for name in selected {
                    if granted.contains(name) && visited.insert(name.clone()) {
                        queue.push_back(name.clone());
                    }
                }
                self.expand_role_queue(&mut visited, &mut queue);
                visited.into_iter().collect()
            }
        }
    }

    fn expand_role_queue(&self, visited: &mut BTreeSet<String>, queue: &mut VecDeque<String>) {
        while let Some(role) = queue.pop_front() {
            for key in self.role_grants.keys() {
                if key.grantee_kind == GranteeKind::Role
                    && key.grantee_name == role
                    && self.roles.contains_key(&key.role_name)
                    && visited.insert(key.role_name.clone())
                {
                    queue.push_back(key.role_name.clone());
                }
            }
        }
    }

    /** Evaluate whether `username` (under `active`) holds `privilege` on `(kind, database, object)`. */
    #[allow(clippy::too_many_arguments)]
    pub fn allows(
        &self,
        username: &str,
        active: &ActiveRoleSet,
        privilege: Privilege,
        kind: GrantObjectKind,
        database: &str,
        object: &str,
        now_ms: i64,
    ) -> bool {
        if self.is_anonymous_mode() {
            return true;
        }
        let Some(user) = self.users.get(username) else {
            return false;
        };
        if user.status_at(now_ms) != AccountStatus::Active {
            return false;
        }
        if user.is_admin {
            return true;
        }
        let active_roles = self.expand_active_roles(username, active);
        for key in self.grants.keys() {
            if key.privilege != privilege {
                continue;
            }
            let grantee_matches = match key.grantee_kind {
                GranteeKind::User => key.grantee_name == username,
                GranteeKind::Role => active_roles.binary_search(&key.grantee_name).is_ok(),
            };
            if grantee_matches
                && key
                    .target
                    .matches_for_privilege(privilege, kind, database, object)
            {
                return true;
            }
        }
        false
    }

    /**
     * Evaluate `SELECT` permission on `database.object` (table, view, or system table).
     *
     * Private cross-user system log tables (`system.client_history`, `system.query_log`)
     * require `Privilege::System` or explicit `Privilege::Select`; all other `system.*`
     * tables allow `SELECT` (with per-user row scoping applied inside `StorageSystem`).
     */
    pub fn allows_table_select(
        &self,
        username: &str,
        active: &ActiveRoleSet,
        database: &str,
        object: &str,
        now_ms: i64,
    ) -> bool {
        if self.is_anonymous_mode() {
            return true;
        }
        let Some(user) = self.users.get(username) else {
            return false;
        };
        if user.status_at(now_ms) != AccountStatus::Active {
            return false;
        }
        if user.is_admin {
            return true;
        }
        if database == "system" {
            if matches!(object, "client_history" | "query_log") {
                return self.allows(
                    username,
                    active,
                    Privilege::System,
                    GrantObjectKind::Table,
                    database,
                    object,
                    now_ms,
                ) || self.allows(
                    username,
                    active,
                    Privilege::Select,
                    GrantObjectKind::Table,
                    database,
                    object,
                    now_ms,
                );
            }
            return true;
        }
        self.allows(
            username,
            active,
            Privilege::Select,
            GrantObjectKind::Table,
            database,
            object,
            now_ms,
        )
    }

    /**
     * Whether `username` (under `active`) may `GRANT` or `REVOKE` `privilege` on `target`
     * either via `ADMIN` / global `ACCESS` privilege or via a covering grant with
     * `WITH GRANT OPTION`.
     */
    pub fn has_grant_option(
        &self,
        username: &str,
        active: &ActiveRoleSet,
        privilege: Privilege,
        target: &GrantTarget,
        now_ms: i64,
    ) -> bool {
        if self.is_anonymous_mode() {
            return true;
        }
        let Some(user) = self.users.get(username) else {
            return false;
        };
        if user.status_at(now_ms) != AccountStatus::Active {
            return false;
        }
        if user.is_admin {
            return true;
        }
        if self.allows(
            username,
            active,
            Privilege::Access,
            GrantObjectKind::Table,
            "*",
            "*",
            now_ms,
        ) {
            return true;
        }
        let active_roles = self.expand_active_roles(username, active);
        for (key, &with_grant_option) in &self.grants {
            if !with_grant_option || key.privilege != privilege {
                continue;
            }
            let grantee_matches = match key.grantee_kind {
                GranteeKind::User => key.grantee_name == username,
                GranteeKind::Role => active_roles.binary_search(&key.grantee_name).is_ok(),
            };
            if grantee_matches && key.target.covers(privilege, target) {
                return true;
            }
        }
        false
    }

    /**
     * Whether `username` (under `active`) may `GRANT` or `REVOKE` `role_name` either via
     * `ADMIN` / global `ACCESS` privilege or via a role grant carrying `WITH ADMIN OPTION`.
     */
    pub fn has_admin_option(
        &self,
        username: &str,
        active: &ActiveRoleSet,
        role_name: &str,
        now_ms: i64,
    ) -> bool {
        if self.is_anonymous_mode() {
            return true;
        }
        let Some(user) = self.users.get(username) else {
            return false;
        };
        if user.status_at(now_ms) != AccountStatus::Active {
            return false;
        }
        if user.is_admin {
            return true;
        }
        if self.allows(
            username,
            active,
            Privilege::Access,
            GrantObjectKind::Table,
            "*",
            "*",
            now_ms,
        ) {
            return true;
        }
        let active_roles = self.expand_active_roles(username, active);
        for (key, &with_admin_option) in &self.role_grants {
            if !with_admin_option || key.role_name != role_name {
                continue;
            }
            let grantee_matches = match key.grantee_kind {
                GranteeKind::User => key.grantee_name == username,
                GranteeKind::Role => active_roles.binary_search(&key.grantee_name).is_ok(),
            };
            if grantee_matches {
                return true;
            }
        }
        false
    }

    /**
     * Return whether at least one user account in the snapshot is active at `now_ms`,
     * holds a verifiable credential, and can administer access control (`is_admin == true`
     * or holds global `ACCESS`).
     *
     * Used by the anti-lockout guard on every mutating RBAC statement.
     */
    pub fn has_active_access_admin(&self, now_ms: i64) -> bool {
        for user in self.users.values() {
            if user.status_at(now_ms) != AccountStatus::Active
                || !matches!(user.credential, PasswordCredential::Argon2id(_))
            {
                continue;
            }
            if user.is_admin
                || self.allows(
                    &user.name,
                    &ActiveRoleSet::All,
                    Privilege::Access,
                    GrantObjectKind::Table,
                    "*",
                    "*",
                    now_ms,
                )
            {
                return true;
            }
        }
        false
    }

    /**
     * Return whether adding the edge `GRANT role_name TO grantee_role` would introduce a
     * self-loop or cycle in the role-inheritance graph.
     */
    pub fn would_create_role_cycle(&self, role_name: &str, grantee_role: &str) -> bool {
        if role_name == grantee_role {
            return true;
        }
        let mut visited = BTreeSet::new();
        let mut queue = VecDeque::new();
        visited.insert(role_name.to_owned());
        queue.push_back(role_name.to_owned());
        while let Some(curr) = queue.pop_front() {
            for key in self.role_grants.keys() {
                if key.grantee_kind == GranteeKind::Role && key.grantee_name == curr {
                    if key.role_name == grantee_role {
                        return true;
                    }
                    if visited.insert(key.role_name.clone()) {
                        queue.push_back(key.role_name.clone());
                    }
                }
            }
        }
        false
    }

    /**
     * Render canonical `SHOW CREATE USER <name>` SQL without any password or hash material.
     *
     * # Errors
     *
     * - `UNKNOWN_USER` (`1137`) - no user named `name` exists.
     */
    pub fn format_show_create_user(&self, name: &str) -> Result<String> {
        let user = self
            .users
            .get(name)
            .ok_or_else(|| Error::new(ErrorCode::UnknownUser, format!("Unknown user '{name}'")))?;
        let stmt = CreateUserStmt {
            if_not_exists: false,
            name: user.name.clone(),
            password: None,
            valid_until: user.valid_until_ms.map(format_valid_until),
            is_enabled: user.is_enabled,
            is_admin: user.is_admin,
        };
        Ok(format_create_user(&stmt, Layout::OneLine))
    }

    /**
     * Render canonical `SHOW CREATE ROLE <name>` SQL.
     *
     * # Errors
     *
     * - `UNKNOWN_ROLE` (`1139`) - no role named `name` exists.
     */
    pub fn format_show_create_role(&self, name: &str) -> Result<String> {
        let role = self
            .roles
            .get(name)
            .ok_or_else(|| Error::new(ErrorCode::UnknownRole, format!("Unknown role '{name}'")))?;
        let stmt = CreateRoleStmt {
            if_not_exists: false,
            name: role.name.clone(),
        };
        Ok(format_create_role(&stmt, Layout::OneLine))
    }

    /**
     * Render deterministic canonical `GRANT ...` statements for a user or role (`SHOW GRANTS`).
     *
     * # Errors
     *
     * - `UNKNOWN_USER` (`1137`) - `grantee` matches neither a user nor a role.
     */
    pub fn format_show_grants(&self, grantee: &str) -> Result<Vec<String>> {
        let kind = if let Some(user) = self.users.get(grantee) {
            let mut out = Vec::new();
            if user.is_admin {
                let stmt = GrantStmt::Privileges {
                    privileges: GrantPrivilegeSpec::All,
                    target: GrantTargetSpec {
                        object_kind: GrantObjectKind::Table,
                        database: None,
                        object: None,
                    },
                    grantees: vec![user.name.clone()],
                    with_grant_option: true,
                };
                out.push(format_grant(&stmt, Layout::OneLine));
            }
            self.append_explicit_grants(GranteeKind::User, grantee, &mut out);
            return Ok(out);
        } else if self.roles.contains_key(grantee) {
            GranteeKind::Role
        } else {
            return Err(Error::new(
                ErrorCode::UnknownUser,
                format!("Unknown user or role '{grantee}'"),
            ));
        };
        let mut out = Vec::new();
        self.append_explicit_grants(kind, grantee, &mut out);
        Ok(out)
    }

    fn append_explicit_grants(&self, kind: GranteeKind, grantee: &str, out: &mut Vec<String>) {
        for (key, &with_admin_option) in &self.role_grants {
            if key.grantee_kind == kind && key.grantee_name == grantee {
                let stmt = GrantStmt::Roles {
                    roles: vec![key.role_name.clone()],
                    grantees: vec![grantee.to_owned()],
                    with_admin_option,
                };
                out.push(format_grant(&stmt, Layout::OneLine));
            }
        }
        for (key, &with_grant_option) in &self.grants {
            if key.grantee_kind == kind && key.grantee_name == grantee {
                let stmt = GrantStmt::Privileges {
                    privileges: GrantPrivilegeSpec::List(vec![key.privilege]),
                    target: GrantTargetSpec {
                        object_kind: key.target.object_kind,
                        database: key.target.database.clone(),
                        object: key.target.object.clone(),
                    },
                    grantees: vec![grantee.to_owned()],
                    with_grant_option,
                };
                out.push(format_grant(&stmt, Layout::OneLine));
            }
        }
    }
}

fn validate_entity_name(name: &str, label: &str) -> Result<()> {
    if name.is_empty() {
        return Err(Error::new(
            ErrorCode::InvalidAccessOperation,
            format!("{label} name cannot be empty"),
        ));
    }
    if name == RESERVED_NODE_USER {
        return Err(Error::new(
            ErrorCode::InvalidAccessOperation,
            format!("Name '{RESERVED_NODE_USER}' is reserved for internal cluster authentication"),
        ));
    }
    Ok(())
}

fn check_anti_lockout(next_sql: &SqlAccessState, now_ms: i64) -> Result<()> {
    let next_snapshot = AccessSnapshot::from_state(next_sql);
    if !next_snapshot.users.is_empty() && !next_snapshot.has_active_access_admin(now_ms) {
        return Err(Error::new(
            ErrorCode::InvalidAccessOperation,
            "Operation would leave the server with zero active administrator accounts",
        ));
    }
    Ok(())
}

fn resolve_grantee(sql_state: &SqlAccessState, name: &str) -> Result<GranteeKind> {
    if sql_state.users.contains_key(name) {
        Ok(GranteeKind::User)
    } else if sql_state.roles.contains_key(name) {
        Ok(GranteeKind::Role)
    } else {
        Err(Error::new(
            ErrorCode::UnknownUser,
            format!("Unknown user or role '{name}'"),
        ))
    }
}

/**
 * Validate and deterministically apply `mutation` to a clone of `sql_state` at `now_ms`.
 *
 * # Returns
 *
 * `Ok((next_state, changed))`, where `changed == false` for idempotent no-ops such as
 * `CREATE USER IF NOT EXISTS` on an existing user or `DROP ROLE IF EXISTS` on an absent role.
 * When `changed == true`, `next_state.version` is incremented by 1.
 *
 * # Errors
 *
 * - `USER_ALREADY_EXISTS` (`1136`) / `UNKNOWN_USER` (`1137`)
 * - `ROLE_ALREADY_EXISTS` (`1138`) / `UNKNOWN_ROLE` (`1139`)
 * - `ROLE_CYCLE` (`1140`)
 * - `INVALID_ACCESS_OPERATION` (`1142`)
 */
pub fn apply_mutation_to_state(
    sql_state: &SqlAccessState,
    mutation: &AccessMutation,
    now_ms: i64,
) -> Result<(SqlAccessState, bool)> {
    let mut next = sql_state.clone();

    match mutation {
        AccessMutation::CreateUser {
            name,
            if_not_exists,
            password_hash,
            is_admin,
            is_enabled,
            valid_until_ms,
        } => {
            validate_entity_name(name, "User")?;
            if let Some(hash) = password_hash {
                validate_argon2id_hash(hash)?;
            }
            if next.users.contains_key(name) {
                if *if_not_exists {
                    return Ok((next, false));
                }
                return Err(Error::new(
                    ErrorCode::UserAlreadyExists,
                    format!("User '{name}' already exists"),
                ));
            }
            if next.roles.contains_key(name) {
                return Err(Error::new(
                    ErrorCode::InvalidAccessOperation,
                    format!(
                        "Cannot create user '{name}': a role with the same name already exists"
                    ),
                ));
            }
            let credential = match password_hash {
                Some(hash) => PasswordCredential::Argon2id(hash.clone()),
                None => PasswordCredential::None,
            };
            next.users.insert(
                name.clone(),
                UserRecord {
                    name: name.clone(),
                    credential,
                    is_admin: *is_admin,
                    is_enabled: *is_enabled,
                    valid_until_ms: *valid_until_ms,
                },
            );
            check_anti_lockout(&next, now_ms)?;
        }

        AccessMutation::AlterUser {
            name,
            password_hash,
            valid_until,
            is_enabled,
            is_admin,
            rename_to,
            acting_user,
        } => {
            if !next.users.contains_key(name) {
                return Err(Error::new(
                    ErrorCode::UnknownUser,
                    format!("Unknown user '{name}'"),
                ));
            }
            if let Some(hash) = password_hash {
                validate_argon2id_hash(hash)?;
            }
            if let Some(new_name) = rename_to {
                validate_entity_name(new_name, "User")?;
                if acting_user.as_deref() == Some(name.as_str()) {
                    return Err(Error::new(
                        ErrorCode::InvalidAccessOperation,
                        format!("Cannot rename the currently authenticated user '{name}'"),
                    ));
                }
                if new_name != name {
                    if next.users.contains_key(new_name) {
                        return Err(Error::new(
                            ErrorCode::UserAlreadyExists,
                            format!("User '{new_name}' already exists"),
                        ));
                    }
                    if next.roles.contains_key(new_name) {
                        return Err(Error::new(
                            ErrorCode::InvalidAccessOperation,
                            format!(
                                "Cannot rename user '{name}' to '{new_name}': a role with that name already exists"
                            ),
                        ));
                    }
                }
            }
            let mut record = next.users.remove(name).expect("checked present above");
            if let Some(hash) = password_hash {
                record.credential = PasswordCredential::Argon2id(hash.clone());
            }
            if let Some(vu) = valid_until {
                record.valid_until_ms = *vu;
            }
            if let Some(enabled) = is_enabled {
                record.is_enabled = *enabled;
            }
            if let Some(admin) = is_admin {
                record.is_admin = *admin;
            }
            let final_name = match rename_to {
                Some(new_name) if new_name != name => {
                    record.name = new_name.clone();
                    next.grants = std::mem::take(&mut next.grants)
                        .into_iter()
                        .map(|(mut k, v)| {
                            if k.grantee_kind == GranteeKind::User && k.grantee_name == *name {
                                k.grantee_name = new_name.clone();
                            }
                            (k, v)
                        })
                        .collect();
                    next.role_grants = std::mem::take(&mut next.role_grants)
                        .into_iter()
                        .map(|(mut k, v)| {
                            if k.grantee_kind == GranteeKind::User && k.grantee_name == *name {
                                k.grantee_name = new_name.clone();
                            }
                            (k, v)
                        })
                        .collect();
                    rename_subject_in_wave2_objects(&mut next, name, new_name);
                    new_name.clone()
                }
                _ => name.clone(),
            };
            next.users.insert(final_name, record);
            check_anti_lockout(&next, now_ms)?;
        }

        AccessMutation::DropUser {
            name,
            if_exists,
            acting_user,
        } => {
            if !next.users.contains_key(name) {
                if *if_exists {
                    return Ok((next, false));
                }
                return Err(Error::new(
                    ErrorCode::UnknownUser,
                    format!("Unknown user '{name}'"),
                ));
            }
            if acting_user.as_deref() == Some(name.as_str()) {
                return Err(Error::new(
                    ErrorCode::InvalidAccessOperation,
                    format!("Cannot drop the currently authenticated user '{name}'"),
                ));
            }
            next.users.remove(name);
            next.grants
                .retain(|k, _| !(k.grantee_kind == GranteeKind::User && k.grantee_name == *name));
            next.role_grants
                .retain(|k, _| !(k.grantee_kind == GranteeKind::User && k.grantee_name == *name));
            remove_subject_from_wave2_objects(&mut next, name);
            check_anti_lockout(&next, now_ms)?;
        }

        AccessMutation::CreateRole {
            name,
            if_not_exists,
        } => {
            validate_entity_name(name, "Role")?;
            if next.roles.contains_key(name) {
                if *if_not_exists {
                    return Ok((next, false));
                }
                return Err(Error::new(
                    ErrorCode::RoleAlreadyExists,
                    format!("Role '{name}' already exists"),
                ));
            }
            if next.users.contains_key(name) {
                return Err(Error::new(
                    ErrorCode::InvalidAccessOperation,
                    format!(
                        "Cannot create role '{name}': a user with the same name already exists"
                    ),
                ));
            }
            next.roles
                .insert(name.clone(), RoleRecord { name: name.clone() });
        }

        AccessMutation::AlterRole { name, rename_to } => {
            if !next.roles.contains_key(name) {
                return Err(Error::new(
                    ErrorCode::UnknownRole,
                    format!("Unknown role '{name}'"),
                ));
            }
            validate_entity_name(rename_to, "Role")?;
            if rename_to != name {
                if next.roles.contains_key(rename_to) {
                    return Err(Error::new(
                        ErrorCode::RoleAlreadyExists,
                        format!("Role '{rename_to}' already exists"),
                    ));
                }
                if next.users.contains_key(rename_to) {
                    return Err(Error::new(
                        ErrorCode::InvalidAccessOperation,
                        format!(
                            "Cannot rename role '{name}' to '{rename_to}': a user with that name already exists"
                        ),
                    ));
                }
                let mut record = next.roles.remove(name).expect("checked present above");
                record.name = rename_to.clone();
                next.roles.insert(rename_to.clone(), record);
                next.grants = std::mem::take(&mut next.grants)
                    .into_iter()
                    .map(|(mut k, v)| {
                        if k.grantee_kind == GranteeKind::Role && k.grantee_name == *name {
                            k.grantee_name = rename_to.clone();
                        }
                        (k, v)
                    })
                    .collect();
                next.role_grants = std::mem::take(&mut next.role_grants)
                    .into_iter()
                    .map(|(mut k, v)| {
                        if k.grantee_kind == GranteeKind::Role && k.grantee_name == *name {
                            k.grantee_name = rename_to.clone();
                        }
                        if k.role_name == *name {
                            k.role_name = rename_to.clone();
                        }
                        (k, v)
                    })
                    .collect();
                rename_subject_in_wave2_objects(&mut next, name, rename_to);
            }
        }

        AccessMutation::DropRole { name, if_exists } => {
            if !next.roles.contains_key(name) {
                if *if_exists {
                    return Ok((next, false));
                }
                return Err(Error::new(
                    ErrorCode::UnknownRole,
                    format!("Unknown role '{name}'"),
                ));
            }
            next.roles.remove(name);
            next.grants
                .retain(|k, _| !(k.grantee_kind == GranteeKind::Role && k.grantee_name == *name));
            next.role_grants.retain(|k, _| {
                !(k.grantee_kind == GranteeKind::Role && k.grantee_name == *name)
                    && k.role_name != *name
            });
            remove_subject_from_wave2_objects(&mut next, name);
            check_anti_lockout(&next, now_ms)?;
        }

        AccessMutation::GrantPrivileges {
            privileges,
            target,
            grantees,
            with_grant_option,
        } => {
            for &priv_ in privileges {
                if !priv_.is_valid_for_target(target.object_kind, target.is_global_wildcard()) {
                    return Err(Error::new(
                        ErrorCode::InvalidAccessOperation,
                        format!(
                            "Privilege {} is not valid on {} {}.{}",
                            priv_.as_str(),
                            target.object_kind.as_str(),
                            target.database_str(),
                            target.object_str()
                        ),
                    ));
                }
            }
            let mut resolved_grantees = Vec::with_capacity(grantees.len());
            for grantee in grantees {
                let kind = resolve_grantee(&next, grantee)?;
                resolved_grantees.push((kind, grantee.as_str()));
            }
            for (kind, grantee) in resolved_grantees {
                for &privilege in privileges {
                    let key = GrantKey {
                        grantee_kind: kind,
                        grantee_name: grantee.to_owned(),
                        privilege,
                        target: target.clone(),
                    };
                    let slot = next.grants.entry(key).or_insert(false);
                    *slot = *slot || *with_grant_option;
                }
            }
        }

        AccessMutation::RevokePrivileges {
            privileges,
            target,
            grantees,
            grant_option_only,
        } => {
            for &priv_ in privileges {
                if !priv_.is_valid_for_target(target.object_kind, target.is_global_wildcard()) {
                    return Err(Error::new(
                        ErrorCode::InvalidAccessOperation,
                        format!(
                            "Privilege {} is not valid on {} {}.{}",
                            priv_.as_str(),
                            target.object_kind.as_str(),
                            target.database_str(),
                            target.object_str()
                        ),
                    ));
                }
            }
            let mut resolved_grantees = Vec::with_capacity(grantees.len());
            for grantee in grantees {
                let kind = resolve_grantee(&next, grantee)?;
                resolved_grantees.push((kind, grantee.as_str()));
            }
            for (kind, grantee) in resolved_grantees {
                for &privilege in privileges {
                    let key = GrantKey {
                        grantee_kind: kind,
                        grantee_name: grantee.to_owned(),
                        privilege,
                        target: target.clone(),
                    };
                    if *grant_option_only {
                        if let Some(slot) = next.grants.get_mut(&key) {
                            *slot = false;
                        }
                    } else {
                        next.grants.remove(&key);
                    }
                }
            }
            check_anti_lockout(&next, now_ms)?;
        }

        AccessMutation::GrantRoles {
            roles,
            grantees,
            with_admin_option,
        } => {
            for role in roles {
                if !next.roles.contains_key(role) {
                    return Err(Error::new(
                        ErrorCode::UnknownRole,
                        format!("Unknown role '{role}'"),
                    ));
                }
            }
            let mut resolved_grantees = Vec::with_capacity(grantees.len());
            for grantee in grantees {
                let kind = resolve_grantee(&next, grantee)?;
                resolved_grantees.push((kind, grantee.clone()));
            }
            for (kind, grantee) in resolved_grantees {
                for role in roles {
                    if kind == GranteeKind::Role {
                        let current_snapshot = AccessSnapshot::from_state(&next);
                        if current_snapshot.would_create_role_cycle(role, &grantee) {
                            return Err(Error::new(
                                ErrorCode::RoleCycle,
                                format!(
                                    "Granting role '{role}' to role '{grantee}' would create a cycle"
                                ),
                            ));
                        }
                    }
                    let key = RoleGrantKey {
                        grantee_kind: kind,
                        grantee_name: grantee.clone(),
                        role_name: role.clone(),
                    };
                    let slot = next.role_grants.entry(key).or_insert(false);
                    *slot = *slot || *with_admin_option;
                }
            }
        }

        AccessMutation::RevokeRoles {
            roles,
            grantees,
            admin_option_only,
        } => {
            for role in roles {
                if !next.roles.contains_key(role) {
                    return Err(Error::new(
                        ErrorCode::UnknownRole,
                        format!("Unknown role '{role}'"),
                    ));
                }
            }
            let mut resolved_grantees = Vec::with_capacity(grantees.len());
            for grantee in grantees {
                let kind = resolve_grantee(&next, grantee)?;
                resolved_grantees.push((kind, grantee.as_str()));
            }
            for (kind, grantee) in resolved_grantees {
                for role in roles {
                    let key = RoleGrantKey {
                        grantee_kind: kind,
                        grantee_name: grantee.to_owned(),
                        role_name: role.clone(),
                    };
                    if *admin_option_only {
                        if let Some(slot) = next.role_grants.get_mut(&key) {
                            *slot = false;
                        }
                    } else {
                        next.role_grants.remove(&key);
                    }
                }
            }
            check_anti_lockout(&next, now_ms)?;
        }

        AccessMutation::CreateRowPolicy { .. }
        | AccessMutation::AlterRowPolicy { .. }
        | AccessMutation::DropRowPolicy { .. }
        | AccessMutation::CreateSettingsProfile { .. }
        | AccessMutation::AlterSettingsProfile { .. }
        | AccessMutation::DropSettingsProfile { .. }
        | AccessMutation::CreateQuota { .. }
        | AccessMutation::AlterQuota { .. }
        | AccessMutation::DropQuota { .. } => {
            if !apply_wave2_mutation(&mut next, mutation)? {
                return Ok((next, false));
            }
        }
    }

    next.version = next.version.saturating_add(1);
    Ok((next, true))
}

impl SqlAccessState {
    /**
     * Deterministically apply a pre-hashed [`AccessMutation`] inside the Raft metastore
     * state machine.
     *
     * # Errors
     *
     * Returns the exact RBAC [`ErrorCode`] without modifying `self` if validation fails.
     */
    pub fn apply_mutation_cluster(&mut self, mutation: &AccessMutation) -> Result<bool> {
        self.apply_mutation_cluster_at(mutation, now_utc_ms())
    }

    /**
     * Deterministically apply a pre-hashed [`AccessMutation`] inside the Raft metastore
     * state machine at an explicit proposer timestamp `now_ms`.
     *
     * # Errors
     *
     * Returns the exact RBAC [`ErrorCode`] without modifying `self` if validation fails.
     */
    pub fn apply_mutation_cluster_at(
        &mut self,
        mutation: &AccessMutation,
        now_ms: i64,
    ) -> Result<bool> {
        let (next, changed) = apply_mutation_to_state(self, mutation, now_ms)?;
        if changed {
            *self = next;
        }
        Ok(changed)
    }
}
