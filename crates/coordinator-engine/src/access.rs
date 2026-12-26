/*!
 * SQL RBAC statement execution (`CREATE/ALTER/DROP USER`, `CREATE/ALTER/DROP ROLE`,
 * `GRANT`, `REVOKE`, `SET ROLE`, `SHOW USERS / ROLES / GRANTS`, `SHOW CREATE USER / ROLE`),
 * pre-hashed mutation preparation for cluster Raft replication, canonical replication SQL
 * rendering, and the [`coordinator_system::AccessSource`] adapter over [`AccessStore`].
 */

use std::collections::BTreeSet;
use std::sync::Arc;

use coordinator_catalog::access::{
    AccessMutation, AccessStore, GrantTarget, GranteeKind, format_valid_until, hash_password,
    parse_valid_until, validate_argon2id_hash,
};
use coordinator_sql::{
    AlterRoleStmt, AlterUserStmt, CreateRoleStmt, CreateUserStmt, DropRoleStmt, DropUserStmt,
    GrantPrivilegeSpec, GrantStmt, GrantTargetSpec, Layout, PasswordSpec, RevokeStmt, SetRoleStmt,
    Statement, UserTarget, ValidUntilAction, format_alter_role, format_alter_user,
    format_create_role, format_create_user, format_drop_role, format_drop_user, format_grant,
    format_revoke,
};
use coordinator_system::{AccessSource, SystemGrant, SystemRole, SystemRoleGrant, SystemUser};
use coordinator_types::{
    ActiveRoleSet, DataType, Error, ErrorCode, Privilege, QueryResult, Result, Value,
};

use crate::engine::SqlEngine;

/**
 * Adapter exposing a database's shared [`AccessStore`] through the `coordinator-system`
 * [`AccessSource`] trait for `system.{users, roles, role_grants, grants}`.
 */
pub(crate) struct AccessStoreSystemSource {
    store: Arc<AccessStore>,
}

impl AccessStoreSystemSource {
    /** Wrap `store` as a [`coordinator_system::AccessSource`]. */
    pub(crate) fn from_store(store: Arc<AccessStore>) -> Arc<dyn AccessSource> {
        Arc::new(Self { store })
    }
}

impl AccessSource for AccessStoreSystemSource {
    fn users(&self, scoped_user: Option<&str>) -> Vec<SystemUser> {
        let snap = self.store.snapshot();
        match scoped_user {
            Some(user) => snap
                .users
                .get(user)
                .map(|u| {
                    vec![SystemUser {
                        user_name: u.name.clone(),
                        source: u.source.as_str().to_owned(),
                        is_admin: u.is_admin,
                        is_enabled: u.is_enabled,
                        valid_until_ms: u.valid_until_ms,
                        auth_type: u.credential.auth_type().to_owned(),
                    }]
                })
                .unwrap_or_default(),
            None => snap
                .users
                .values()
                .map(|u| SystemUser {
                    user_name: u.name.clone(),
                    source: u.source.as_str().to_owned(),
                    is_admin: u.is_admin,
                    is_enabled: u.is_enabled,
                    valid_until_ms: u.valid_until_ms,
                    auth_type: u.credential.auth_type().to_owned(),
                })
                .collect(),
        }
    }

    fn roles(&self, scoped_user: Option<&str>) -> Vec<SystemRole> {
        let snap = self.store.snapshot();
        match scoped_user {
            Some(user) => {
                let visible = snap.all_granted_roles(user);
                snap.roles
                    .values()
                    .filter(|r| visible.contains(&r.name))
                    .map(|r| SystemRole {
                        role_name: r.name.clone(),
                        source: r.source.as_str().to_owned(),
                    })
                    .collect()
            }
            None => snap
                .roles
                .values()
                .map(|r| SystemRole {
                    role_name: r.name.clone(),
                    source: r.source.as_str().to_owned(),
                })
                .collect(),
        }
    }

    fn role_grants(&self, scoped_user: Option<&str>) -> Vec<SystemRoleGrant> {
        let snap = self.store.snapshot();
        let visible_roles = scoped_user.map(|u| snap.all_granted_roles(u));
        snap.role_grants
            .iter()
            .filter(|(k, _)| match (scoped_user, &visible_roles) {
                (Some(user), Some(roles)) => {
                    (k.grantee_kind == GranteeKind::User && k.grantee_name == user)
                        || (k.grantee_kind == GranteeKind::Role && roles.contains(&k.grantee_name))
                }
                _ => true,
            })
            .map(|(k, &(with_admin_option, source))| SystemRoleGrant {
                grantee_name: k.grantee_name.clone(),
                grantee_kind: k.grantee_kind.as_str().to_owned(),
                role_name: k.role_name.clone(),
                with_admin_option,
                source: source.as_str().to_owned(),
            })
            .collect()
    }

    fn grants(&self, scoped_user: Option<&str>) -> Vec<SystemGrant> {
        let snap = self.store.snapshot();
        let visible_roles = scoped_user.map(|u| snap.all_granted_roles(u));
        snap.grants
            .iter()
            .filter(|(k, _)| match (scoped_user, &visible_roles) {
                (Some(user), Some(roles)) => {
                    (k.grantee_kind == GranteeKind::User && k.grantee_name == user)
                        || (k.grantee_kind == GranteeKind::Role && roles.contains(&k.grantee_name))
                }
                _ => true,
            })
            .map(|(k, &(with_grant_option, source))| SystemGrant {
                grantee_name: k.grantee_name.clone(),
                grantee_kind: k.grantee_kind.as_str().to_owned(),
                privilege: k.privilege.as_str().to_owned(),
                object_kind: k.target.object_kind.as_str().to_owned(),
                database_name: k.target.database_str().to_owned(),
                object_name: k.target.object_str().to_owned(),
                with_grant_option,
                source: source.as_str().to_owned(),
            })
            .collect()
    }
}

/**
 * Format a pre-hashed [`AccessMutation`] into canonical one-line SQL suitable for
 * non-metastore shard replication (`ReplicationLog`).
 *
 * Plaintext passwords never appear: any credential is formatted with `WITH PASSWORD HASH`.
 */
pub(crate) fn format_replicated_access_sql(mutation: &AccessMutation) -> String {
    match mutation {
        AccessMutation::CreateUser {
            name,
            if_not_exists,
            password_hash,
            is_admin,
            is_enabled,
            valid_until_ms,
        } => format_create_user(
            &CreateUserStmt {
                if_not_exists: *if_not_exists,
                name: name.clone(),
                password: password_hash.clone().map(PasswordSpec::Hash),
                valid_until: valid_until_ms.map(format_valid_until),
                is_enabled: *is_enabled,
                is_admin: *is_admin,
            },
            Layout::OneLine,
        ),
        AccessMutation::AlterUser {
            name,
            password_hash,
            valid_until,
            is_enabled,
            is_admin,
            rename_to,
            ..
        } => format_alter_user(
            &AlterUserStmt {
                target: UserTarget::Named(name.clone()),
                password: password_hash.clone().map(PasswordSpec::Hash),
                valid_until: valid_until.map(|opt| match opt {
                    Some(ms) => ValidUntilAction::Set(format_valid_until(ms)),
                    None => ValidUntilAction::Clear,
                }),
                is_enabled: *is_enabled,
                is_admin: *is_admin,
                rename_to: rename_to.clone(),
            },
            Layout::OneLine,
        ),
        AccessMutation::DropUser {
            name, if_exists, ..
        } => format_drop_user(
            &DropUserStmt {
                if_exists: *if_exists,
                name: name.clone(),
            },
            Layout::OneLine,
        ),
        AccessMutation::CreateRole {
            name,
            if_not_exists,
        } => format_create_role(
            &CreateRoleStmt {
                if_not_exists: *if_not_exists,
                name: name.clone(),
            },
            Layout::OneLine,
        ),
        AccessMutation::AlterRole { name, rename_to } => format_alter_role(
            &AlterRoleStmt {
                name: name.clone(),
                rename_to: rename_to.clone(),
            },
            Layout::OneLine,
        ),
        AccessMutation::DropRole { name, if_exists } => format_drop_role(
            &DropRoleStmt {
                if_exists: *if_exists,
                name: name.clone(),
            },
            Layout::OneLine,
        ),
        AccessMutation::GrantPrivileges {
            privileges,
            target,
            grantees,
            with_grant_option,
        } => format_grant(
            &GrantStmt::Privileges {
                privileges: GrantPrivilegeSpec::List(privileges.clone()),
                target: GrantTargetSpec {
                    object_kind: target.object_kind,
                    database: target.database.clone(),
                    object: target.object.clone(),
                },
                grantees: grantees.clone(),
                with_grant_option: *with_grant_option,
            },
            Layout::OneLine,
        ),
        AccessMutation::RevokePrivileges {
            privileges,
            target,
            grantees,
            grant_option_only,
        } => format_revoke(
            &RevokeStmt::Privileges {
                grant_option_only: *grant_option_only,
                privileges: GrantPrivilegeSpec::List(privileges.clone()),
                target: GrantTargetSpec {
                    object_kind: target.object_kind,
                    database: target.database.clone(),
                    object: target.object.clone(),
                },
                grantees: grantees.clone(),
            },
            Layout::OneLine,
        ),
        AccessMutation::GrantRoles {
            roles,
            grantees,
            with_admin_option,
        } => format_grant(
            &GrantStmt::Roles {
                roles: roles.clone(),
                grantees: grantees.clone(),
                with_admin_option: *with_admin_option,
            },
            Layout::OneLine,
        ),
        AccessMutation::RevokeRoles {
            roles,
            grantees,
            admin_option_only,
        } => format_revoke(
            &RevokeStmt::Roles {
                admin_option_only: *admin_option_only,
                roles: roles.clone(),
                grantees: grantees.clone(),
            },
            Layout::OneLine,
        ),
    }
}

fn prepare_password(spec: Option<&PasswordSpec>) -> Result<Option<String>> {
    match spec {
        None => Ok(None),
        Some(PasswordSpec::Plaintext(pw)) => Ok(Some(hash_password(pw)?)),
        Some(PasswordSpec::Hash(phc)) => {
            validate_argon2id_hash(phc)?;
            Ok(Some(phc.clone()))
        }
    }
}

fn expand_privileges(spec: &GrantPrivilegeSpec, target: &GrantTarget) -> Vec<Privilege> {
    let raw: &[Privilege] = match spec {
        GrantPrivilegeSpec::All => target
            .object_kind
            .all_privileges(target.is_global_wildcard()),
        GrantPrivilegeSpec::List(list) => list.as_slice(),
    };
    let mut seen = BTreeSet::new();
    let mut out = Vec::with_capacity(raw.len());
    for &p in raw {
        if seen.insert(p) {
            out.push(p);
        }
    }
    out
}

fn dedup_names(names: &[String]) -> Vec<String> {
    let mut seen = BTreeSet::new();
    let mut out = Vec::with_capacity(names.len());
    for name in names {
        if seen.insert(name.as_str()) {
            out.push(name.clone());
        }
    }
    out
}

fn to_grant_target(spec: &GrantTargetSpec) -> GrantTarget {
    GrantTarget {
        object_kind: spec.object_kind,
        database: spec.database.clone(),
        object: spec.object.clone(),
    }
}

impl SqlEngine {
    /** Whether the session user has unrestricted visibility over RBAC entities (`ACCESS` or `SYSTEM`). */
    pub(crate) fn can_view_all_access(&self) -> bool {
        let user = self.rt.user();
        self.access.is_unrestricted()
            || self.access.access_allowed(user, &self.active_roles)
            || self.access.statement_allowed_with_roles(
                user,
                &self.active_roles,
                Privilege::System,
                coordinator_system::DATABASE,
                "*",
            )
    }

    /**
     * Authorize `mutation` against the session's active [`SelectAccess`] policy and
     * [`ActiveRoleSet`].
     *
     * # Errors
     *
     * - `ACCESS_DENIED` (`1106`) - actor lacks `ACCESS`, `WITH GRANT OPTION`, or `WITH ADMIN OPTION`.
     * - `ACCOUNT_DISABLED` (`5013`) / `AUTHENTICATION_FAILED` (`5008`) - actor account is inactive.
     */
    pub(crate) fn authorize_access_mutation(&self, mutation: &AccessMutation) -> Result<()> {
        if self.access.is_unrestricted() {
            return Ok(());
        }
        self.statement_access().check_account_active()?;
        let actor = self.rt.user();
        match mutation {
            AccessMutation::CreateUser { .. }
            | AccessMutation::DropUser { .. }
            | AccessMutation::CreateRole { .. }
            | AccessMutation::AlterRole { .. }
            | AccessMutation::DropRole { .. } => self.statement_access().check_access(),

            AccessMutation::AlterUser {
                name,
                password_hash,
                valid_until,
                is_enabled,
                is_admin,
                rename_to,
                ..
            } => {
                let self_password_only = name == actor
                    && password_hash.is_some()
                    && valid_until.is_none()
                    && is_enabled.is_none()
                    && is_admin.is_none()
                    && rename_to.is_none();
                if self_password_only {
                    Ok(())
                } else {
                    self.statement_access().check_access()
                }
            }

            AccessMutation::GrantPrivileges {
                privileges, target, ..
            }
            | AccessMutation::RevokePrivileges {
                privileges, target, ..
            } => {
                for &priv_ in privileges {
                    if !self.access.grant_option_allowed(
                        actor,
                        &self.active_roles,
                        priv_,
                        target.object_kind,
                        target.database.as_deref(),
                        target.object.as_deref(),
                    ) {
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
                    if !self
                        .access
                        .role_admin_option_allowed(actor, &self.active_roles, role)
                    {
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
     * Authorize, validate, and pre-hash a mutating Wave 1 RBAC [`Statement`] into a
     * deterministic [`AccessMutation`] containing zero plaintext passwords.
     *
     * Used by both local execution ([`Self::exec_access_mutation`]) and distributed cluster
     * coordination (`coordinator-cluster` -> Raft metastore).
     *
     * # Errors
     *
     * Returns `INVALID_TRANSACTION_STATE`, `READ_ONLY`, `ACCESS_DENIED`, `ACCOUNT_DISABLED`,
     * or the exact RBAC validation error (`1136..=1142`) without mutating local state.
     */
    pub(crate) fn prepare_access_mutation(&self, stmt: &Statement) -> Result<AccessMutation> {
        self.tx_check_allowed(stmt)?;
        self.check_replication_writable(stmt)?;
        let actor = self.rt.user().to_owned();

        // Authorize BEFORE expensive Argon2id hashing when possible so unauthorized callers
        // cannot force CPU work on password hashing.
        let pre_auth_mutation = match stmt {
            Statement::CreateUser(c) => AccessMutation::CreateUser {
                name: c.name.clone(),
                if_not_exists: c.if_not_exists,
                password_hash: None,
                is_admin: c.is_admin,
                is_enabled: c.is_enabled,
                valid_until_ms: None,
            },
            Statement::AlterUser(a) => {
                let target_name = match &a.target {
                    UserTarget::Named(n) => n.clone(),
                    UserTarget::CurrentUser => actor.clone(),
                };
                AccessMutation::AlterUser {
                    name: target_name,
                    password_hash: a.password.as_ref().map(|_| String::new()),
                    valid_until: a.valid_until.as_ref().map(|_| None),
                    is_enabled: a.is_enabled,
                    is_admin: a.is_admin,
                    rename_to: a.rename_to.clone(),
                    acting_user: Some(actor.clone()),
                }
            }
            Statement::DropUser(d) => AccessMutation::DropUser {
                name: d.name.clone(),
                if_exists: d.if_exists,
                acting_user: Some(actor.clone()),
            },
            Statement::CreateRole(c) => AccessMutation::CreateRole {
                name: c.name.clone(),
                if_not_exists: c.if_not_exists,
            },
            Statement::AlterRole(a) => AccessMutation::AlterRole {
                name: a.name.clone(),
                rename_to: a.rename_to.clone(),
            },
            Statement::DropRole(d) => AccessMutation::DropRole {
                name: d.name.clone(),
                if_exists: d.if_exists,
            },
            Statement::Grant(grant) => match grant.as_ref() {
                GrantStmt::Privileges {
                    privileges,
                    target,
                    grantees,
                    with_grant_option,
                } => {
                    let target = to_grant_target(target);
                    AccessMutation::GrantPrivileges {
                        privileges: expand_privileges(privileges, &target),
                        target,
                        grantees: dedup_names(grantees),
                        with_grant_option: *with_grant_option,
                    }
                }
                GrantStmt::Roles {
                    roles,
                    grantees,
                    with_admin_option,
                } => AccessMutation::GrantRoles {
                    roles: dedup_names(roles),
                    grantees: dedup_names(grantees),
                    with_admin_option: *with_admin_option,
                },
            },
            Statement::Revoke(revoke) => match revoke.as_ref() {
                RevokeStmt::Privileges {
                    grant_option_only,
                    privileges,
                    target,
                    grantees,
                } => {
                    let target = to_grant_target(target);
                    AccessMutation::RevokePrivileges {
                        privileges: expand_privileges(privileges, &target),
                        target,
                        grantees: dedup_names(grantees),
                        grant_option_only: *grant_option_only,
                    }
                }
                RevokeStmt::Roles {
                    admin_option_only,
                    roles,
                    grantees,
                } => AccessMutation::RevokeRoles {
                    roles: dedup_names(roles),
                    grantees: dedup_names(grantees),
                    admin_option_only: *admin_option_only,
                },
            },
            _ => {
                return Err(Error::new(
                    ErrorCode::InvalidAccessOperation,
                    "Statement is not a mutating SQL RBAC operation",
                ));
            }
        };

        self.authorize_access_mutation(&pre_auth_mutation)?;

        let mutation = match stmt {
            Statement::CreateUser(c) => {
                let valid_until_ms = c
                    .valid_until
                    .as_deref()
                    .map(parse_valid_until)
                    .transpose()?;
                let password_hash = prepare_password(c.password.as_ref())?;
                AccessMutation::CreateUser {
                    name: c.name.clone(),
                    if_not_exists: c.if_not_exists,
                    password_hash,
                    is_admin: c.is_admin,
                    is_enabled: c.is_enabled,
                    valid_until_ms,
                }
            }
            Statement::AlterUser(a) => {
                let target_name = match &a.target {
                    UserTarget::Named(n) => n.clone(),
                    UserTarget::CurrentUser => actor.clone(),
                };
                let valid_until = match &a.valid_until {
                    None => None,
                    Some(ValidUntilAction::Clear) => Some(None),
                    Some(ValidUntilAction::Set(ts)) => Some(Some(parse_valid_until(ts)?)),
                };
                let password_hash = prepare_password(a.password.as_ref())?;
                AccessMutation::AlterUser {
                    name: target_name,
                    password_hash,
                    valid_until,
                    is_enabled: a.is_enabled,
                    is_admin: a.is_admin,
                    rename_to: a.rename_to.clone(),
                    acting_user: Some(actor),
                }
            }
            _ => pre_auth_mutation,
        };

        self.access_store.validate_mutation(&mutation)?;
        Ok(mutation)
    }

    /** Execute a mutating Wave 1 RBAC statement locally and emit pre-hashed replication DDL. */
    pub(crate) fn exec_access_mutation(&mut self, stmt: &Statement) -> Result<Option<QueryResult>> {
        let mutation = self.prepare_access_mutation(stmt)?;
        self.access_store.apply_mutation(&mutation)?;
        let canonical_sql = format_replicated_access_sql(&mutation);
        self.emit_or_stage_ddl("system", &canonical_sql)?;
        for entry in self.prepared.values_mut() {
            entry.cached_plan = None;
        }
        self.sync_system_user_scope();
        Ok(None)
    }

    /** Execute `SET ROLE { ALL | DEFAULT | NONE | r1, r2, ... }` on the current session. */
    pub(crate) fn exec_set_role(&mut self, stmt: &SetRoleStmt) -> Result<Option<QueryResult>> {
        match stmt {
            SetRoleStmt::All | SetRoleStmt::Default => {
                self.active_roles = ActiveRoleSet::All;
            }
            SetRoleStmt::None => {
                self.active_roles = ActiveRoleSet::None;
            }
            SetRoleStmt::Roles(roles) => {
                let deduped = dedup_names(roles);
                self.access_store
                    .validate_set_role(self.rt.user(), &deduped)?;
                self.active_roles = ActiveRoleSet::Named(deduped);
            }
        }
        for entry in self.prepared.values_mut() {
            entry.cached_plan = None;
        }
        self.sync_system_user_scope();
        Ok(None)
    }

    /** Execute `SHOW USERS` (requires `ACCESS` or `SYSTEM`). */
    pub(crate) fn exec_show_users(&self) -> Result<Option<QueryResult>> {
        let snap = self.access_store.snapshot();
        let rows = snap
            .users
            .values()
            .map(|u| {
                vec![
                    Value::string(&u.name),
                    Value::string(u.source.as_str()),
                    Value::UInt64(u64::from(u.is_admin)),
                    Value::UInt64(u64::from(u.is_enabled)),
                    match u.valid_until_ms {
                        Some(ms) => Value::Int64(ms),
                        None => Value::Null,
                    },
                    Value::string(u.credential.auth_type()),
                ]
            })
            .collect();
        Ok(Some(QueryResult {
            columns: vec![
                "user_name".to_owned(),
                "source".to_owned(),
                "is_admin".to_owned(),
                "is_enabled".to_owned(),
                "valid_until".to_owned(),
                "auth_type".to_owned(),
            ],
            types: vec![
                DataType::String,
                DataType::String,
                DataType::Bool,
                DataType::Bool,
                DataType::DateTime64(3, None).make_nullable(),
                DataType::String,
            ],
            rows,
        }))
    }

    /** Execute `SHOW ROLES` (requires `ACCESS` or `SYSTEM`). */
    pub(crate) fn exec_show_roles(&self) -> Result<Option<QueryResult>> {
        let snap = self.access_store.snapshot();
        let rows = snap
            .roles
            .values()
            .map(|r| vec![Value::string(&r.name), Value::string(r.source.as_str())])
            .collect();
        Ok(Some(QueryResult {
            columns: vec!["role_name".to_owned(), "source".to_owned()],
            types: vec![DataType::String, DataType::String],
            rows,
        }))
    }

    /** Execute `SHOW GRANTS [FOR <name | CURRENT_USER>]`. */
    pub(crate) fn exec_show_grants(
        &self,
        target: Option<&UserTarget>,
    ) -> Result<Option<QueryResult>> {
        let snap = self.access_store.snapshot();
        let target_name = match target {
            None | Some(UserTarget::CurrentUser) => self.rt.user(),
            Some(UserTarget::Named(name)) => name.as_str(),
        };
        let grants = if (target.is_none() || matches!(target, Some(UserTarget::CurrentUser)))
            && snap.is_anonymous_mode()
            && !snap.users.contains_key(target_name)
        {
            vec![format_grant(
                &GrantStmt::Privileges {
                    privileges: GrantPrivilegeSpec::All,
                    target: GrantTargetSpec {
                        object_kind: coordinator_types::GrantObjectKind::Table,
                        database: None,
                        object: None,
                    },
                    grantees: vec![target_name.to_owned()],
                    with_grant_option: true,
                },
                Layout::OneLine,
            )]
        } else {
            snap.format_show_grants(target_name)?
        };
        let rows = grants
            .into_iter()
            .map(|g| vec![Value::string(&g)])
            .collect();
        Ok(Some(QueryResult {
            columns: vec!["grant".to_owned()],
            types: vec![DataType::String],
            rows,
        }))
    }

    /** Execute `SHOW CREATE USER <name>` without leaking any credential material. */
    pub(crate) fn exec_show_create_user(&self, name: &str) -> Result<Option<QueryResult>> {
        let text = self.access_store.snapshot().format_show_create_user(name)?;
        Ok(Some(QueryResult {
            columns: vec!["statement".to_owned()],
            types: vec![DataType::String],
            rows: vec![vec![Value::string(&text)]],
        }))
    }

    /** Execute `SHOW CREATE ROLE <name>`. */
    pub(crate) fn exec_show_create_role(&self, name: &str) -> Result<Option<QueryResult>> {
        let text = self.access_store.snapshot().format_show_create_role(name)?;
        Ok(Some(QueryResult {
            columns: vec!["statement".to_owned()],
            types: vec![DataType::String],
            rows: vec![vec![Value::string(&text)]],
        }))
    }
}
