/*!
 * SQL RBAC statement execution (Wave 1 users/roles/grants and Wave 2 row policies,
 * settings profiles, and resource quotas), pre-hashed mutation preparation for cluster
 * Raft replication, canonical replication SQL rendering, and the
 * [`coordinator_system::AccessSource`] adapter over [`AccessStore`] + [`QuotaTracker`].
 */

use std::collections::BTreeSet;
use std::sync::Arc;

use coordinator_catalog::Catalog;
use coordinator_catalog::access::{
    AccessMutation, AccessStore, GrantTarget, GranteeKind, ProfileSettingEntry, QuotaInterval,
    QuotaIntervalMode, QuotaKeyType, QuotaLimits, QuotaRecord, RowPolicyCommand, RowPolicyKey,
    RowPolicyMode, RowPolicyRecord, SettingWritability, SettingsProfileRecord, SubjectFilter,
    format_profile_settings_summary, format_quota_intervals_summary, format_valid_until,
    format_wave2_mutation_sql, hash_password, parse_valid_until, validate_argon2id_hash,
};
use coordinator_sql::{
    AlterRoleStmt, AlterUserStmt, CreateRoleStmt, CreateUserStmt, DropRoleStmt, DropUserStmt,
    GrantPrivilegeSpec, GrantStmt, GrantTargetSpec, Layout, NumberValue, PasswordSpec,
    ProfileSettingSpec, QualifiedName, QuotaIntervalModeSpec, QuotaIntervalSpec, QuotaKeyTypeSpec,
    QuotaLimitMetricSpec, RevokeStmt, RowPolicyCommandSpec, RowPolicyExprUpdate, RowPolicyModeSpec,
    SetRoleStmt, SettingWritabilitySpec, Statement, SubjectListSpec, SubjectUpdateSpec, UserTarget,
    ValidUntilAction, format_alter_role, format_alter_user, format_create_role, format_create_user,
    format_drop_role, format_drop_user, format_expr, format_grant, format_revoke,
};
use coordinator_system::{
    AccessSource, SystemGrant, SystemQuota, SystemQuotaUsage, SystemRole, SystemRoleGrant,
    SystemRowPolicy, SystemSettingsProfile, SystemUser,
};
use coordinator_types::{
    ActiveRoleSet, DataType, Error, ErrorCode, Privilege, QueryResult, Result, Value,
};

use crate::engine::SqlEngine;
use crate::quota::{QuotaTracker, now_utc_ms};
use crate::settings::{
    is_numeric_query_setting, is_query_setting, literal_to_profile_setting_value,
};

/**
 * Adapter exposing a database's shared [`AccessStore`] and [`QuotaTracker`] through the
 * `coordinator-system` [`AccessSource`] trait for all 8 RBAC system tables.
 */
pub(crate) struct AccessStoreSystemSource {
    store: Arc<AccessStore>,
    quotas: Arc<QuotaTracker>,
}

impl AccessStoreSystemSource {
    /** Wrap `store` and `quotas` as a [`coordinator_system::AccessSource`]. */
    pub(crate) fn from_store(
        store: Arc<AccessStore>,
        quotas: Arc<QuotaTracker>,
    ) -> Arc<dyn AccessSource> {
        Arc::new(Self { store, quotas })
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
                    })
                    .collect()
            }
            None => snap
                .roles
                .values()
                .map(|r| SystemRole {
                    role_name: r.name.clone(),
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
            .map(|(k, &with_admin_option)| SystemRoleGrant {
                grantee_name: k.grantee_name.clone(),
                grantee_kind: k.grantee_kind.as_str().to_owned(),
                role_name: k.role_name.clone(),
                with_admin_option,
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
            .map(|(k, &with_grant_option)| SystemGrant {
                grantee_name: k.grantee_name.clone(),
                grantee_kind: k.grantee_kind.as_str().to_owned(),
                privilege: k.privilege.as_str().to_owned(),
                object_kind: k.target.object_kind.as_str().to_owned(),
                database_name: k.target.database_str().to_owned(),
                object_name: k.target.object_str().to_owned(),
                with_grant_option,
            })
            .collect()
    }

    fn row_policies(&self, scoped_user: Option<&str>) -> Vec<SystemRowPolicy> {
        let snap = self.store.snapshot();
        let granted_roles: Option<Vec<String>> =
            scoped_user.map(|u| snap.all_granted_roles(u).into_iter().collect());
        snap.row_policies
            .values()
            .filter(|p| match (scoped_user, &granted_roles) {
                (Some(user), Some(roles)) => p.subjects.matches(user, roles),
                _ => true,
            })
            .map(|p| SystemRowPolicy {
                name: p.name.clone(),
                database: p.database.clone(),
                table: p.table.clone(),
                mode: p.mode.as_str().to_owned(),
                command: p.command.as_str().to_owned(),
                using_expression: p.using_expr.clone(),
                with_check_expression: p.with_check_expr.clone(),
                apply_to_all: p.subjects.apply_to_all,
                apply_to_list: p.subjects.roles_and_users.iter().cloned().collect(),
                apply_to_except: p.subjects.except.iter().cloned().collect(),
            })
            .collect()
    }

    fn settings_profiles(&self, scoped_user: Option<&str>) -> Vec<SystemSettingsProfile> {
        let snap = self.store.snapshot();
        let visible_names = scoped_user.map(|u| {
            let roles = snap.all_granted_roles(u);
            snap.all_applicable_profile_names(u, &roles)
        });
        snap.settings_profiles
            .values()
            .filter(|p| {
                visible_names
                    .as_ref()
                    .is_none_or(|names| names.contains(&p.name))
            })
            .map(|p| SystemSettingsProfile {
                name: p.name.clone(),
                settings: format_profile_settings_summary(&p.settings),
                inherit: p.inherit.clone(),
                apply_to_all: p.subjects.apply_to_all,
                apply_to_list: p.subjects.roles_and_users.iter().cloned().collect(),
                apply_to_except: p.subjects.except.iter().cloned().collect(),
            })
            .collect()
    }

    fn quotas(&self, scoped_user: Option<&str>) -> Vec<SystemQuota> {
        let snap = self.store.snapshot();
        let granted_roles: Option<Vec<String>> =
            scoped_user.map(|u| snap.all_granted_roles(u).into_iter().collect());
        snap.quotas
            .values()
            .filter(|q| match (scoped_user, &granted_roles) {
                (Some(user), Some(roles)) => q.subjects.matches(user, roles),
                _ => true,
            })
            .map(|q| SystemQuota {
                name: q.name.clone(),
                key_type: q.key_type.as_str().to_owned(),
                intervals: format_quota_intervals_summary(&q.intervals),
                apply_to_all: q.subjects.apply_to_all,
                apply_to_list: q.subjects.roles_and_users.iter().cloned().collect(),
                apply_to_except: q.subjects.except.iter().cloned().collect(),
            })
            .collect()
    }

    fn quota_usage(
        &self,
        scoped_user: Option<&str>,
        client_quota_key: &str,
    ) -> Vec<SystemQuotaUsage> {
        let snap = self.store.snapshot();
        self.quotas
            .snapshot_usage(&snap, scoped_user, client_quota_key, now_utc_ms())
    }
}

/**
 * Format a pre-hashed [`AccessMutation`] into canonical one-line SQL suitable for
 * non-metastore shard replication (`ReplicationLog`).
 *
 * Plaintext passwords never appear: any credential is formatted with `WITH PASSWORD HASH`.
 */
pub(crate) fn format_replicated_access_sql(mutation: &AccessMutation) -> String {
    if let Some(sql) = format_wave2_mutation_sql(mutation) {
        return sql;
    }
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
        AccessMutation::CreateRowPolicy { .. }
        | AccessMutation::AlterRowPolicy { .. }
        | AccessMutation::DropRowPolicy { .. }
        | AccessMutation::CreateSettingsProfile { .. }
        | AccessMutation::AlterSettingsProfile { .. }
        | AccessMutation::DropSettingsProfile { .. }
        | AccessMutation::CreateQuota { .. }
        | AccessMutation::AlterQuota { .. }
        | AccessMutation::DropQuota { .. } => {
            unreachable!("Wave 2 mutations handled by format_wave2_mutation_sql above")
        }
    }
}

fn subject_filter_from_ast(spec: &SubjectListSpec) -> SubjectFilter {
    SubjectFilter {
        apply_to_all: spec.apply_to_all,
        roles_and_users: spec.roles_and_users.iter().cloned().collect(),
        except: spec.except.iter().cloned().collect(),
    }
}

fn subject_update_from_ast(spec: &SubjectUpdateSpec) -> SubjectFilter {
    match spec {
        SubjectUpdateSpec::Set(list) => subject_filter_from_ast(list),
        SubjectUpdateSpec::Clear => SubjectFilter::default(),
    }
}

fn row_policy_mode_from_ast(mode: RowPolicyModeSpec) -> RowPolicyMode {
    match mode {
        RowPolicyModeSpec::Permissive => RowPolicyMode::Permissive,
        RowPolicyModeSpec::Restrictive => RowPolicyMode::Restrictive,
    }
}

fn row_policy_command_from_ast(cmd: RowPolicyCommandSpec) -> RowPolicyCommand {
    match cmd {
        RowPolicyCommandSpec::All => RowPolicyCommand::All,
        RowPolicyCommandSpec::Select => RowPolicyCommand::Select,
        RowPolicyCommandSpec::Insert => RowPolicyCommand::Insert,
        RowPolicyCommandSpec::Update => RowPolicyCommand::Update,
        RowPolicyCommandSpec::Delete => RowPolicyCommand::Delete,
    }
}

fn quota_key_type_from_ast(kt: QuotaKeyTypeSpec) -> QuotaKeyType {
    match kt {
        QuotaKeyTypeSpec::None => QuotaKeyType::None,
        QuotaKeyTypeSpec::UserName => QuotaKeyType::UserName,
        QuotaKeyTypeSpec::ClientKey => QuotaKeyType::ClientKey,
    }
}

fn convert_profile_settings(specs: &[ProfileSettingSpec]) -> Result<Vec<ProfileSettingEntry>> {
    let mut entries = Vec::with_capacity(specs.len());
    for spec in specs {
        if !is_query_setting(&spec.name) {
            return Err(Error::new(
                ErrorCode::UnknownSetting,
                format!("unknown setting {}", spec.name),
            ));
        }
        if (spec.min.is_some() || spec.max.is_some()) && !is_numeric_query_setting(&spec.name) {
            return Err(Error::new(
                ErrorCode::SettingConstraintViolation,
                format!(
                    "MIN/MAX bounds in settings profile are only valid for numeric settings, not '{}'",
                    spec.name
                ),
            ));
        }
        let value = spec
            .value
            .as_ref()
            .map(|lit| literal_to_profile_setting_value(&spec.name, lit))
            .transpose()?;
        let min = spec
            .min
            .as_ref()
            .map(|lit| literal_to_profile_setting_value(&spec.name, lit))
            .transpose()?;
        let max = spec
            .max
            .as_ref()
            .map(|lit| literal_to_profile_setting_value(&spec.name, lit))
            .transpose()?;
        let writability = spec.writability.map(|w| match w {
            SettingWritabilitySpec::Writable => SettingWritability::Writable,
            SettingWritabilitySpec::Readonly => SettingWritability::Readonly,
        });
        entries.push(ProfileSettingEntry {
            name: spec.name.clone(),
            value,
            min,
            max,
            writability,
        });
    }
    Ok(entries)
}

fn convert_quota_intervals(specs: &[QuotaIntervalSpec]) -> Result<Vec<QuotaInterval>> {
    let mut out = Vec::with_capacity(specs.len());
    for spec in specs {
        let duration_secs = spec.unit.to_seconds(spec.duration).ok_or_else(|| {
            Error::new(
                ErrorCode::InvalidAccessOperation,
                "Quota interval duration overflow",
            )
        })?;
        let mode = match &spec.mode {
            QuotaIntervalModeSpec::NoLimits => QuotaIntervalMode::NoLimits,
            QuotaIntervalModeSpec::TrackingOnly => QuotaIntervalMode::TrackingOnly,
            QuotaIntervalModeSpec::Max(items) => {
                let mut limits = QuotaLimits::default();
                for item in items {
                    match item.metric {
                        QuotaLimitMetricSpec::Queries => {
                            if limits.max_queries.is_some() {
                                return Err(Error::new(
                                    ErrorCode::InvalidAccessOperation,
                                    "Duplicate 'queries' limit in quota interval",
                                ));
                            }
                            let NumberValue::UInt64(v) = item.value.value else {
                                return Err(Error::new(
                                    ErrorCode::InvalidAccessOperation,
                                    format!(
                                        "Quota 'queries' limit must be a non-negative integer, not {}",
                                        item.value.text
                                    ),
                                ));
                            };
                            limits.max_queries = Some(v);
                        }
                        QuotaLimitMetricSpec::Errors => {
                            if limits.max_errors.is_some() {
                                return Err(Error::new(
                                    ErrorCode::InvalidAccessOperation,
                                    "Duplicate 'errors' limit in quota interval",
                                ));
                            }
                            let NumberValue::UInt64(v) = item.value.value else {
                                return Err(Error::new(
                                    ErrorCode::InvalidAccessOperation,
                                    format!(
                                        "Quota 'errors' limit must be a non-negative integer, not {}",
                                        item.value.text
                                    ),
                                ));
                            };
                            limits.max_errors = Some(v);
                        }
                        QuotaLimitMetricSpec::ResultRows => {
                            if limits.max_result_rows.is_some() {
                                return Err(Error::new(
                                    ErrorCode::InvalidAccessOperation,
                                    "Duplicate 'result_rows' limit in quota interval",
                                ));
                            }
                            let NumberValue::UInt64(v) = item.value.value else {
                                return Err(Error::new(
                                    ErrorCode::InvalidAccessOperation,
                                    format!(
                                        "Quota 'result_rows' limit must be a non-negative integer, not {}",
                                        item.value.text
                                    ),
                                ));
                            };
                            limits.max_result_rows = Some(v);
                        }
                        QuotaLimitMetricSpec::ReadRows => {
                            if limits.max_read_rows.is_some() {
                                return Err(Error::new(
                                    ErrorCode::InvalidAccessOperation,
                                    "Duplicate 'read_rows' limit in quota interval",
                                ));
                            }
                            let NumberValue::UInt64(v) = item.value.value else {
                                return Err(Error::new(
                                    ErrorCode::InvalidAccessOperation,
                                    format!(
                                        "Quota 'read_rows' limit must be a non-negative integer, not {}",
                                        item.value.text
                                    ),
                                ));
                            };
                            limits.max_read_rows = Some(v);
                        }
                        QuotaLimitMetricSpec::ExecutionTime => {
                            if limits.max_execution_time_ms.is_some() {
                                return Err(Error::new(
                                    ErrorCode::InvalidAccessOperation,
                                    "Duplicate 'execution_time' limit in quota interval",
                                ));
                            }
                            let ms = match item.value.value {
                                NumberValue::UInt64(secs) => {
                                    secs.checked_mul(1000).ok_or_else(|| {
                                        Error::new(
                                            ErrorCode::InvalidAccessOperation,
                                            "Quota 'execution_time' limit overflow",
                                        )
                                    })?
                                }
                                NumberValue::Float64(secs) if secs.is_finite() && secs >= 0.0 => {
                                    let scaled = (secs * 1000.0).round();
                                    // `u64::MAX as f64` rounds up to 2^64, so `>=` rejects
                                    // values that would otherwise saturate on cast.
                                    if !scaled.is_finite() || scaled >= u64::MAX as f64 {
                                        return Err(Error::new(
                                            ErrorCode::InvalidAccessOperation,
                                            "Quota 'execution_time' limit overflow",
                                        ));
                                    }
                                    scaled as u64
                                }
                                _ => {
                                    return Err(Error::new(
                                        ErrorCode::InvalidAccessOperation,
                                        format!(
                                            "Quota 'execution_time' limit must be a non-negative number of seconds, not {}",
                                            item.value.text
                                        ),
                                    ));
                                }
                            };
                            limits.max_execution_time_ms = Some(ms);
                        }
                    }
                }
                QuotaIntervalMode::Limited(limits)
            }
        };
        out.push(QuotaInterval {
            duration_secs,
            randomized: spec.randomized,
            mode,
        });
    }
    Ok(out)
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
            | AccessMutation::DropRole { .. }
            | AccessMutation::CreateRowPolicy { .. }
            | AccessMutation::AlterRowPolicy { .. }
            | AccessMutation::DropRowPolicy { .. }
            | AccessMutation::CreateSettingsProfile { .. }
            | AccessMutation::AlterSettingsProfile { .. }
            | AccessMutation::DropSettingsProfile { .. }
            | AccessMutation::CreateQuota { .. }
            | AccessMutation::AlterQuota { .. }
            | AccessMutation::DropQuota { .. } => self.statement_access().check_access(),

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
            Statement::CreateRowPolicy(c) => AccessMutation::CreateRowPolicy {
                record: RowPolicyRecord {
                    name: c.name.clone(),
                    database: self.resolve_policy_db(&c.table),
                    table: c.table.name.clone(),
                    mode: row_policy_mode_from_ast(c.mode),
                    command: row_policy_command_from_ast(c.command),
                    using_expr: None,
                    with_check_expr: None,
                    subjects: subject_filter_from_ast(&c.subjects),
                },
                if_not_exists: c.if_not_exists,
            },
            Statement::AlterRowPolicy(a) => AccessMutation::AlterRowPolicy {
                key: RowPolicyKey {
                    database: self.resolve_policy_db(&a.table),
                    table: a.table.name.clone(),
                    name: a.name.clone(),
                },
                if_exists: a.if_exists,
                rename_to: a.rename_to.clone(),
                mode: a.mode.map(row_policy_mode_from_ast),
                command: a.command.map(row_policy_command_from_ast),
                using_expr: None,
                with_check_expr: None,
                subjects: a.subjects.as_ref().map(subject_update_from_ast),
            },
            Statement::DropRowPolicy(d) => AccessMutation::DropRowPolicy {
                key: RowPolicyKey {
                    database: self.resolve_policy_db(&d.table),
                    table: d.table.name.clone(),
                    name: d.name.clone(),
                },
                if_exists: d.if_exists,
            },
            Statement::CreateSettingsProfile(c) => AccessMutation::CreateSettingsProfile {
                record: SettingsProfileRecord {
                    name: c.name.clone(),
                    settings: Vec::new(),
                    inherit: c.inherit.clone(),
                    subjects: subject_filter_from_ast(&c.subjects),
                },
                if_not_exists: c.if_not_exists,
            },
            Statement::AlterSettingsProfile(a) => AccessMutation::AlterSettingsProfile {
                name: a.name.clone(),
                if_exists: a.if_exists,
                rename_to: a.rename_to.clone(),
                settings: None,
                inherit: a.inherit.clone(),
                subjects: a.subjects.as_ref().map(subject_update_from_ast),
            },
            Statement::DropSettingsProfile(d) => AccessMutation::DropSettingsProfile {
                name: d.name.clone(),
                if_exists: d.if_exists,
            },
            Statement::CreateQuota(c) => AccessMutation::CreateQuota {
                record: QuotaRecord {
                    name: c.name.clone(),
                    key_type: quota_key_type_from_ast(c.key_type),
                    intervals: Vec::new(),
                    subjects: subject_filter_from_ast(&c.subjects),
                    generation: 0,
                },
                if_not_exists: c.if_not_exists,
            },
            Statement::AlterQuota(a) => AccessMutation::AlterQuota {
                name: a.name.clone(),
                if_exists: a.if_exists,
                rename_to: a.rename_to.clone(),
                key_type: a.key_type.map(quota_key_type_from_ast),
                intervals: None,
                subjects: a.subjects.as_ref().map(subject_update_from_ast),
            },
            Statement::DropQuota(d) => AccessMutation::DropQuota {
                name: d.name.clone(),
                if_exists: d.if_exists,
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
            Statement::CreateRowPolicy(c) => {
                let db_name = self.resolve_policy_db(&c.table);
                let target_table = self.validate_row_policy_target(&db_name, &c.table.name)?;
                let using_expr = match &c.using_expr {
                    Some(expr) => {
                        self.planner.validate_row_policy_expr(
                            &self.snapshot,
                            expr,
                            target_table,
                        )?;
                        Some(format_expr(expr))
                    }
                    None => None,
                };
                let with_check_expr = match &c.with_check_expr {
                    Some(expr) => {
                        self.planner.validate_row_policy_expr(
                            &self.snapshot,
                            expr,
                            target_table,
                        )?;
                        Some(format_expr(expr))
                    }
                    None => None,
                };
                AccessMutation::CreateRowPolicy {
                    record: RowPolicyRecord {
                        name: c.name.clone(),
                        database: db_name,
                        table: c.table.name.clone(),
                        mode: row_policy_mode_from_ast(c.mode),
                        command: row_policy_command_from_ast(c.command),
                        using_expr,
                        with_check_expr,
                        subjects: subject_filter_from_ast(&c.subjects),
                    },
                    if_not_exists: c.if_not_exists,
                }
            }
            Statement::AlterRowPolicy(a) => {
                let db_name = self.resolve_policy_db(&a.table);
                let target_table = self.validate_row_policy_target(&db_name, &a.table.name)?;
                let using_expr = match &a.using_expr {
                    None => None,
                    Some(RowPolicyExprUpdate::Clear) => Some(None),
                    Some(RowPolicyExprUpdate::Set(expr)) => {
                        self.planner.validate_row_policy_expr(
                            &self.snapshot,
                            expr,
                            target_table,
                        )?;
                        Some(Some(format_expr(expr)))
                    }
                };
                let with_check_expr = match &a.with_check_expr {
                    None => None,
                    Some(RowPolicyExprUpdate::Clear) => Some(None),
                    Some(RowPolicyExprUpdate::Set(expr)) => {
                        self.planner.validate_row_policy_expr(
                            &self.snapshot,
                            expr,
                            target_table,
                        )?;
                        Some(Some(format_expr(expr)))
                    }
                };
                AccessMutation::AlterRowPolicy {
                    key: RowPolicyKey {
                        database: db_name,
                        table: a.table.name.clone(),
                        name: a.name.clone(),
                    },
                    if_exists: a.if_exists,
                    rename_to: a.rename_to.clone(),
                    mode: a.mode.map(row_policy_mode_from_ast),
                    command: a.command.map(row_policy_command_from_ast),
                    using_expr,
                    with_check_expr,
                    subjects: a.subjects.as_ref().map(subject_update_from_ast),
                }
            }
            Statement::DropRowPolicy(d) => {
                let db_name = self.resolve_policy_db(&d.table);
                if db_name.eq_ignore_ascii_case(coordinator_system::DATABASE) {
                    return Err(Error::new(
                        ErrorCode::ReadOnly,
                        "Row policies are not supported on the system database",
                    ));
                }
                pre_auth_mutation
            }
            Statement::CreateSettingsProfile(c) => AccessMutation::CreateSettingsProfile {
                record: SettingsProfileRecord {
                    name: c.name.clone(),
                    settings: convert_profile_settings(&c.settings)?,
                    inherit: c.inherit.clone(),
                    subjects: subject_filter_from_ast(&c.subjects),
                },
                if_not_exists: c.if_not_exists,
            },
            Statement::AlterSettingsProfile(a) => AccessMutation::AlterSettingsProfile {
                name: a.name.clone(),
                if_exists: a.if_exists,
                rename_to: a.rename_to.clone(),
                settings: a
                    .settings
                    .as_deref()
                    .map(convert_profile_settings)
                    .transpose()?,
                inherit: a.inherit.clone(),
                subjects: a.subjects.as_ref().map(subject_update_from_ast),
            },
            Statement::CreateQuota(c) => AccessMutation::CreateQuota {
                record: QuotaRecord {
                    name: c.name.clone(),
                    key_type: quota_key_type_from_ast(c.key_type),
                    intervals: convert_quota_intervals(&c.intervals)?,
                    subjects: subject_filter_from_ast(&c.subjects),
                    generation: 0,
                },
                if_not_exists: c.if_not_exists,
            },
            Statement::AlterQuota(a) => AccessMutation::AlterQuota {
                name: a.name.clone(),
                if_exists: a.if_exists,
                rename_to: a.rename_to.clone(),
                key_type: a.key_type.map(quota_key_type_from_ast),
                intervals: a
                    .intervals
                    .as_deref()
                    .map(convert_quota_intervals)
                    .transpose()?,
                subjects: a.subjects.as_ref().map(subject_update_from_ast),
            },
            _ => pre_auth_mutation,
        };

        self.access_store.validate_mutation(&mutation)?;
        Ok(mutation)
    }

    fn resolve_policy_db(&self, target: &QualifiedName) -> String {
        target
            .schema
            .clone()
            .unwrap_or_else(|| self.current_name.to_string())
    }

    /**
     * Validate the target object of a `CREATE`/`ALTER ROW POLICY` statement.
     *
     * Rejects `system.*` (`ReadOnly`) and views/materialized views (`InvalidAccessOperation`),
     * returning `Ok(Some((db_id, &TableDef)))` when the base table currently exists in the
     * catalog snapshot so policy expressions can be trial-bound against its columns.
     */
    fn validate_row_policy_target(
        &self,
        db_name: &str,
        table_name: &str,
    ) -> Result<
        Option<(
            coordinator_types::DatabaseId,
            &coordinator_catalog::TableDef,
        )>,
    > {
        if db_name.eq_ignore_ascii_case(coordinator_system::DATABASE) {
            return Err(Error::new(
                ErrorCode::ReadOnly,
                "Row policies cannot be defined on system tables",
            ));
        }
        if let Some(db_id) = self.snapshot.db_of_schema(db_name)? {
            if self.snapshot.view_in(db_id, table_name)?.is_some()
                || self
                    .snapshot
                    .materialized_view_in(db_id, table_name)?
                    .is_some()
            {
                return Err(Error::new(
                    ErrorCode::InvalidAccessOperation,
                    format!(
                        "Row policies cannot be created on views ({db_name}.{table_name}); define the policy on the underlying base table"
                    ),
                ));
            }
            if let Some(td) = self.snapshot.table_in(db_id, table_name)? {
                return Ok(Some((db_id, td)));
            }
        }
        Ok(None)
    }

    /** Execute a mutating SQL RBAC statement locally and emit pre-hashed replication DDL. */
    pub(crate) fn exec_access_mutation(&mut self, stmt: &Statement) -> Result<Option<QueryResult>> {
        let mutation = self.prepare_access_mutation(stmt)?;
        self.access_store.apply_mutation(&mutation)?;
        match &mutation {
            AccessMutation::DropQuota { name, .. } => {
                QuotaTracker::of(self.session.files()).invalidate_quota(name);
            }
            AccessMutation::AlterQuota {
                name,
                rename_to,
                key_type,
                intervals,
                ..
            } if rename_to.is_some() || key_type.is_some() || intervals.is_some() => {
                let tracker = QuotaTracker::of(self.session.files());
                tracker.invalidate_quota(name);
                if let Some(new_name) = rename_to {
                    tracker.invalidate_quota(new_name);
                }
            }
            _ => {}
        }
        let canonical_sql = format_replicated_access_sql(&mutation);
        // Emit under `"default"` rather than `"system"` because `ReplicationHookSlot::emit_ddl`
        // skips `"system"` DDL; RBAC objects are server-wide and row policies are db-qualified.
        self.emit_or_stage_ddl("default", &canonical_sql)?;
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
                "is_admin".to_owned(),
                "is_enabled".to_owned(),
                "valid_until".to_owned(),
                "auth_type".to_owned(),
            ],
            types: vec![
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
            .map(|r| vec![Value::string(&r.name)])
            .collect();
        Ok(Some(QueryResult {
            columns: vec!["role_name".to_owned()],
            types: vec![DataType::String],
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

    /** Execute `SHOW ROW POLICIES [ON [db.]<table>]`. */
    pub(crate) fn exec_show_row_policies(
        &self,
        target: Option<&QualifiedName>,
    ) -> Result<Option<QueryResult>> {
        let snap = self.access_store.snapshot();
        let scoped = (!self.can_view_all_access()).then(|| self.rt.user().to_owned());
        let granted_roles: Option<Vec<String>> = scoped
            .as_deref()
            .map(|u| snap.all_granted_roles(u).into_iter().collect());
        let filter_table = target.map(|q| (self.resolve_policy_db(q), q.name.as_str()));

        let rows = snap
            .row_policies
            .values()
            .filter(|p| {
                if let Some((ref db, tbl)) = filter_table
                    && (p.database != *db || p.table != tbl)
                {
                    return false;
                }
                match (scoped.as_deref(), &granted_roles) {
                    (Some(u), Some(roles)) => p.subjects.matches(u, roles),
                    _ => true,
                }
            })
            .map(|p| {
                vec![
                    Value::string(&p.name),
                    Value::string(&p.database),
                    Value::string(&p.table),
                    Value::string(p.mode.as_str()),
                    Value::string(p.command.as_str()),
                    p.using_expr.as_deref().map_or(Value::Null, Value::string),
                    p.with_check_expr
                        .as_deref()
                        .map_or(Value::Null, Value::string),
                    Value::UInt64(u64::from(p.subjects.apply_to_all)),
                    Value::Array(
                        p.subjects
                            .roles_and_users
                            .iter()
                            .map(Value::string)
                            .collect(),
                    ),
                    Value::Array(p.subjects.except.iter().map(Value::string).collect()),
                ]
            })
            .collect();
        Ok(Some(QueryResult {
            columns: vec![
                "name".to_owned(),
                "database".to_owned(),
                "table".to_owned(),
                "mode".to_owned(),
                "command".to_owned(),
                "using_expression".to_owned(),
                "with_check_expression".to_owned(),
                "apply_to_all".to_owned(),
                "apply_to_list".to_owned(),
                "apply_to_except".to_owned(),
            ],
            types: vec![
                DataType::String,
                DataType::String,
                DataType::String,
                DataType::String,
                DataType::String,
                DataType::String.make_nullable(),
                DataType::String.make_nullable(),
                DataType::Bool,
                DataType::Array(Arc::new(DataType::String)),
                DataType::Array(Arc::new(DataType::String)),
            ],
            rows,
        }))
    }

    /** Execute `SHOW CREATE ROW POLICY <name> ON [db.]<table>`. */
    pub(crate) fn exec_show_create_row_policy(
        &self,
        name: &str,
        target: &QualifiedName,
    ) -> Result<Option<QueryResult>> {
        let db = self.resolve_policy_db(target);
        let text =
            self.access_store
                .snapshot()
                .format_show_create_row_policy(&db, &target.name, name)?;
        Ok(Some(QueryResult {
            columns: vec!["statement".to_owned()],
            types: vec![DataType::String],
            rows: vec![vec![Value::string(&text)]],
        }))
    }

    /** Execute `SHOW SETTINGS PROFILES`. */
    pub(crate) fn exec_show_settings_profiles(&self) -> Result<Option<QueryResult>> {
        let snap = self.access_store.snapshot();
        let visible_names = (!self.can_view_all_access()).then(|| {
            let u = self.rt.user();
            let roles = snap.all_granted_roles(u);
            snap.all_applicable_profile_names(u, &roles)
        });
        let rows = snap
            .settings_profiles
            .values()
            .filter(|p| {
                visible_names
                    .as_ref()
                    .is_none_or(|names| names.contains(&p.name))
            })
            .map(|p| {
                vec![
                    Value::string(&p.name),
                    Value::string(format_profile_settings_summary(&p.settings)),
                    Value::Array(p.inherit.iter().map(Value::string).collect()),
                    Value::UInt64(u64::from(p.subjects.apply_to_all)),
                    Value::Array(
                        p.subjects
                            .roles_and_users
                            .iter()
                            .map(Value::string)
                            .collect(),
                    ),
                    Value::Array(p.subjects.except.iter().map(Value::string).collect()),
                ]
            })
            .collect();
        Ok(Some(QueryResult {
            columns: vec![
                "name".to_owned(),
                "settings".to_owned(),
                "inherit".to_owned(),
                "apply_to_all".to_owned(),
                "apply_to_list".to_owned(),
                "apply_to_except".to_owned(),
            ],
            types: vec![
                DataType::String,
                DataType::String,
                DataType::Array(Arc::new(DataType::String)),
                DataType::Bool,
                DataType::Array(Arc::new(DataType::String)),
                DataType::Array(Arc::new(DataType::String)),
            ],
            rows,
        }))
    }

    /** Execute `SHOW CREATE SETTINGS PROFILE <name>`. */
    pub(crate) fn exec_show_create_settings_profile(
        &self,
        name: &str,
    ) -> Result<Option<QueryResult>> {
        let text = self
            .access_store
            .snapshot()
            .format_show_create_settings_profile(name)?;
        Ok(Some(QueryResult {
            columns: vec!["statement".to_owned()],
            types: vec![DataType::String],
            rows: vec![vec![Value::string(&text)]],
        }))
    }

    /** Execute `SHOW QUOTAS`. */
    pub(crate) fn exec_show_quotas(&self) -> Result<Option<QueryResult>> {
        let snap = self.access_store.snapshot();
        let scoped = (!self.can_view_all_access()).then(|| self.rt.user().to_owned());
        let granted_roles: Option<Vec<String>> = scoped
            .as_deref()
            .map(|u| snap.all_granted_roles(u).into_iter().collect());
        let rows = snap
            .quotas
            .values()
            .filter(|q| match (scoped.as_deref(), &granted_roles) {
                (Some(u), Some(roles)) => q.subjects.matches(u, roles),
                _ => true,
            })
            .map(|q| {
                vec![
                    Value::string(&q.name),
                    Value::string(q.key_type.as_str()),
                    Value::string(format_quota_intervals_summary(&q.intervals)),
                    Value::UInt64(u64::from(q.subjects.apply_to_all)),
                    Value::Array(
                        q.subjects
                            .roles_and_users
                            .iter()
                            .map(Value::string)
                            .collect(),
                    ),
                    Value::Array(q.subjects.except.iter().map(Value::string).collect()),
                ]
            })
            .collect();
        Ok(Some(QueryResult {
            columns: vec![
                "name".to_owned(),
                "key_type".to_owned(),
                "intervals".to_owned(),
                "apply_to_all".to_owned(),
                "apply_to_list".to_owned(),
                "apply_to_except".to_owned(),
            ],
            types: vec![
                DataType::String,
                DataType::String,
                DataType::String,
                DataType::Bool,
                DataType::Array(Arc::new(DataType::String)),
                DataType::Array(Arc::new(DataType::String)),
            ],
            rows,
        }))
    }

    /** Execute `SHOW CREATE QUOTA <name>`. */
    pub(crate) fn exec_show_create_quota(&self, name: &str) -> Result<Option<QueryResult>> {
        let text = self
            .access_store
            .snapshot()
            .format_show_create_quota(name)?;
        Ok(Some(QueryResult {
            columns: vec!["statement".to_owned()],
            types: vec![DataType::String],
            rows: vec![vec![Value::string(&text)]],
        }))
    }

    /** Execute `SHOW QUOTA [CURRENT]` returning the active interval usage of the current user. */
    pub(crate) fn exec_show_quota_current(&self) -> Result<Option<QueryResult>> {
        let quotas = self
            .access_store
            .matching_quotas(self.rt.user(), &self.active_roles);
        let usage = QuotaTracker::of(self.session.files()).snapshot_current_user_usage(
            &quotas,
            self.rt.user(),
            self.rt.client_quota_key(),
            now_utc_ms(),
        );
        let opt_u64 = |v: Option<u64>| v.map_or(Value::Null, Value::UInt64);
        let rows = usage
            .into_iter()
            .map(|u| {
                vec![
                    Value::string(&u.quota_name),
                    Value::string(&u.quota_key),
                    Value::Int64(u.start_time_ms),
                    Value::Int64(u.end_time_ms),
                    Value::UInt64(u.duration_seconds),
                    Value::UInt64(u.queries),
                    opt_u64(u.max_queries),
                    Value::UInt64(u.errors),
                    opt_u64(u.max_errors),
                    Value::UInt64(u.result_rows),
                    opt_u64(u.max_result_rows),
                    Value::UInt64(u.read_rows),
                    opt_u64(u.max_read_rows),
                    Value::UInt64(u.execution_time_ms),
                    opt_u64(u.max_execution_time_ms),
                ]
            })
            .collect();
        Ok(Some(QueryResult {
            columns: vec![
                "quota_name".to_owned(),
                "quota_key".to_owned(),
                "start_time".to_owned(),
                "end_time".to_owned(),
                "duration_seconds".to_owned(),
                "queries".to_owned(),
                "max_queries".to_owned(),
                "errors".to_owned(),
                "max_errors".to_owned(),
                "result_rows".to_owned(),
                "max_result_rows".to_owned(),
                "read_rows".to_owned(),
                "max_read_rows".to_owned(),
                "execution_time_ms".to_owned(),
                "max_execution_time_ms".to_owned(),
            ],
            types: vec![
                DataType::String,
                DataType::String,
                DataType::DateTime64(3, None),
                DataType::DateTime64(3, None),
                DataType::UInt64,
                DataType::UInt64,
                DataType::UInt64.make_nullable(),
                DataType::UInt64,
                DataType::UInt64.make_nullable(),
                DataType::UInt64,
                DataType::UInt64.make_nullable(),
                DataType::UInt64,
                DataType::UInt64.make_nullable(),
                DataType::UInt64,
                DataType::UInt64.make_nullable(),
            ],
            rows,
        }))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use coordinator_replication::{ReplicationEntry, ReplicationHookSlot, ReplicationSink};
    use coordinator_sql::{NumberLiteral, NumberValue, QuotaIntervalUnitSpec, QuotaLimitSpec};
    use coordinator_types::{ErrorCode, Result};

    use super::*;

    struct RecordingSink {
        entries: Mutex<Vec<ReplicationEntry>>,
    }

    impl ReplicationSink for RecordingSink {
        fn append_entry(&self, entry: ReplicationEntry) -> Result<(u64, u64)> {
            let mut entries = self.entries.lock().unwrap();
            entries.push(entry);
            Ok((1, entries.len() as u64))
        }

        fn head_lsn(&self) -> (u64, u64) {
            (1, self.entries.lock().unwrap().len() as u64)
        }

        fn resolve_table_database(&self, _table_id: u128) -> Option<String> {
            None
        }
    }

    #[test]
    fn rbac_ddl_is_emitted_to_replication_log() {
        let mut engine = SqlEngine::open_in_memory().expect("open memory engine");
        let sink = Arc::new(RecordingSink {
            entries: Mutex::new(Vec::new()),
        });
        ReplicationHookSlot::of(engine.session.files()).set_sink(Some(sink.clone()));

        engine
            .run_program("CREATE USER admin WITH PASSWORD 'admin-secret' ADMIN;")
            .expect("create admin");
        engine.set_user("admin");
        engine
            .run_program(
                "CREATE ROLE analyst; CREATE USER alice WITH PASSWORD 'secret'; GRANT analyst TO alice;",
            )
            .expect("RBAC statements succeed");

        let entries = sink.entries.lock().unwrap();
        assert_eq!(entries.len(), 4);
        for entry in entries.iter() {
            match entry {
                ReplicationEntry::Ddl { db, sql } => {
                    assert_eq!(db, "default");
                    assert!(
                        !sql.contains("secret"),
                        "plaintext password must not replicate"
                    );
                }
                other => panic!("expected ReplicationEntry::Ddl, got {other:?}"),
            }
        }
    }

    #[test]
    fn float_execution_time_rejects_two_pow_64_ms() {
        let specs = vec![QuotaIntervalSpec {
            duration: 1,
            unit: QuotaIntervalUnitSpec::Hour,
            randomized: false,
            mode: QuotaIntervalModeSpec::Max(vec![QuotaLimitSpec {
                metric: QuotaLimitMetricSpec::ExecutionTime,
                value: NumberLiteral {
                    text: "18446744073709552.0".to_owned(),
                    value: NumberValue::Float64(18_446_744_073_709_552.0),
                },
            }]),
        }];
        let err = convert_quota_intervals(&specs).expect_err("2^64 ms must overflow");
        assert_eq!(err.error_code(), ErrorCode::InvalidAccessOperation);
    }
}
