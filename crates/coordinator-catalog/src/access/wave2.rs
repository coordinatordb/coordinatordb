/*!
 * Wave 2 SQL RBAC evaluation, validation, mutation application, and canonical
 * `SHOW CREATE` rendering for `ROW POLICY`, `SETTINGS PROFILE`, and `QUOTA`.
 */

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, VecDeque};

use coordinator_sql::{
    AlterQuotaStmt, AlterRowPolicyStmt, AlterSettingsProfileStmt, CreateQuotaStmt,
    CreateRowPolicyStmt, CreateSettingsProfileStmt, DropQuotaStmt, DropRowPolicyStmt,
    DropSettingsProfileStmt, Layout, NumberLiteral, NumberValue, ProfileSettingSpec, QualifiedName,
    QuotaIntervalModeSpec, QuotaIntervalSpec, QuotaIntervalUnitSpec, QuotaKeyTypeSpec,
    QuotaLimitMetricSpec, QuotaLimitSpec, RowPolicyCommandSpec, RowPolicyExprUpdate,
    RowPolicyModeSpec, SettingWritabilitySpec, SubjectUpdateSpec, format_alter_quota,
    format_alter_row_policy, format_alter_settings_profile, format_create_quota,
    format_create_row_policy, format_create_settings_profile, format_drop_quota,
    format_drop_row_policy, format_drop_settings_profile, format_number, parse_expr,
    quote_identifier,
};
use coordinator_types::{
    ActiveRoleSet, Error, ErrorCode, Result, RowPolicyDecision, RowPolicyOp, RowPolicyPhase,
};

use crate::access::eval::AccessSnapshot;
use crate::access::model::{
    AccessMutation, ProfileSettingEntry, ProfileSettingValue, QuotaInterval, QuotaIntervalMode,
    QuotaKeyType, QuotaRecord, RowPolicyCommand, RowPolicyKey, RowPolicyMode, RowPolicyRecord,
    SettingWritability, SqlAccessState, SubjectFilter,
};

/**
 * Effective default and constraint bounds for a single query setting after resolving
 * all applicable `SETTINGS PROFILE` records and their inheritance graphs.
 */
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EffectiveSettingRule {
    /** Effective default value applied when the user does not override the setting. */
    pub default_value: Option<ProfileSettingValue>,
    /** Tightest lower bound (`max` across all inherited and assigned profiles). */
    pub min: Option<ProfileSettingValue>,
    /** Tightest upper bound (`min` across all inherited and assigned profiles). */
    pub max: Option<ProfileSettingValue>,
    /** Whether changing this setting via `SET`, request settings, or `SETTINGS` is forbidden. */
    pub readonly: bool,
}

impl EffectiveSettingRule {
    /** Whether merged `min` and `max` bounds are contradictory (`min > max`). */
    pub fn is_contradictory(&self) -> bool {
        match (&self.min, &self.max) {
            (Some(lo), Some(hi)) => lo.compare_numeric(hi) == Some(Ordering::Greater),
            _ => false,
        }
    }

    /**
     * Validate an incoming user-supplied setting value against this effective rule.
     *
     * # Errors
     *
     * - `SETTING_CONSTRAINT_VIOLATION` (`1094`) - setting is `READONLY`, `min > max`,
     *   `value < min`, `value > max`, or `value == 0` (unlimited) on a `max_*` setting
     *   when `max > 0`.
     */
    pub fn validate_change(&self, setting_name: &str, value: &ProfileSettingValue) -> Result<()> {
        if self.readonly {
            return Err(Error::new(
                ErrorCode::SettingConstraintViolation,
                format!("Setting '{setting_name}' is READONLY in the active settings profile"),
            ));
        }
        self.check_bounds(setting_name, value)
    }

    /**
     * Check `value` against `min` and `max` bounds without checking `readonly`.
     *
     * # Errors
     *
     * - `SETTING_CONSTRAINT_VIOLATION` (`1094`) - bounds are contradictory or violated.
     */
    pub fn check_bounds(&self, setting_name: &str, value: &ProfileSettingValue) -> Result<()> {
        if self.is_contradictory() {
            return Err(Error::new(
                ErrorCode::SettingConstraintViolation,
                format!(
                    "Setting '{setting_name}' has contradictory MIN/MAX constraints in the active settings profiles"
                ),
            ));
        }
        if let Some(lo) = &self.min {
            match value.compare_numeric(lo) {
                Some(Ordering::Less) => {
                    return Err(Error::new(
                        ErrorCode::SettingConstraintViolation,
                        format!(
                            "Setting '{setting_name}' value is below the active profile MIN bound"
                        ),
                    ));
                }
                None => {
                    return Err(Error::new(
                        ErrorCode::SettingConstraintViolation,
                        format!(
                            "Setting '{setting_name}' value is not comparable with the active profile MIN bound"
                        ),
                    ));
                }
                _ => {}
            }
        }
        if let Some(hi) = &self.max {
            if setting_name.starts_with("max_")
                && hi.is_positive_numeric()
                && value.is_zero_numeric()
            {
                return Err(Error::new(
                    ErrorCode::SettingConstraintViolation,
                    format!(
                        "Setting '{setting_name}' cannot be set to 0 (unlimited) when the active profile sets a positive MAX bound"
                    ),
                ));
            }
            match value.compare_numeric(hi) {
                Some(Ordering::Greater) => {
                    return Err(Error::new(
                        ErrorCode::SettingConstraintViolation,
                        format!(
                            "Setting '{setting_name}' value exceeds the active profile MAX bound"
                        ),
                    ));
                }
                None => {
                    return Err(Error::new(
                        ErrorCode::SettingConstraintViolation,
                        format!(
                            "Setting '{setting_name}' value is not comparable with the active profile MAX bound"
                        ),
                    ));
                }
                _ => {}
            }
        }
        Ok(())
    }
}

/** Resolved settings defaults and constraints for one user and active role set. */
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EffectiveProfile {
    /** Effective rules keyed by setting name. */
    pub rules: BTreeMap<String, EffectiveSettingRule>,
}

impl EffectiveProfile {
    /** Whether no setting rules apply (e.g. for `ADMIN` or users without profiles). */
    pub fn is_empty(&self) -> bool {
        self.rules.is_empty()
    }
}

impl AccessSnapshot {
    /**
     * Return whether row-level security is active on `(database, table)` for `username` at
     * `now_ms`.
     *
     * Returns `false` in [`AuthMode::Anonymous`](crate::access::AuthMode::Anonymous) mode,
     * for active `ADMIN` users, or when zero policies exist on `(database, table)`.
     */
    pub fn has_row_policies(
        &self,
        username: &str,
        _active: &ActiveRoleSet,
        database: &str,
        table: &str,
        now_ms: i64,
    ) -> bool {
        if self.is_anonymous_mode() || self.is_admin(username, now_ms) {
            return false;
        }
        self.table_row_policies(database, table).next().is_some()
    }

    /**
     * Evaluate active `ROW POLICY` definitions on `(database, table)` for `(username, active, op, phase)`.
     *
     * - Returns [`RowPolicyDecision::Bypass`] in anonymous mode, for active `ADMIN` users,
     *   or when the table has zero policies.
     * - Returns [`RowPolicyDecision::DenyAll`] when the table has at least one policy but
     *   no `PERMISSIVE` policy matches `(username, active_roles, op, phase)` (fail-closed).
     * - Returns [`RowPolicyDecision::Filter`] with deterministic name-ordered `permissive`
     *   and `restrictive` SQL predicate strings otherwise.
     */
    #[allow(clippy::too_many_arguments)]
    pub fn row_policy_decision(
        &self,
        username: &str,
        active: &ActiveRoleSet,
        database: &str,
        table: &str,
        op: RowPolicyOp,
        phase: RowPolicyPhase,
        now_ms: i64,
    ) -> RowPolicyDecision {
        if self.is_anonymous_mode() || self.is_admin(username, now_ms) {
            return RowPolicyDecision::Bypass;
        }
        let table_policies: Vec<&RowPolicyRecord> =
            self.table_row_policies(database, table).collect();
        if table_policies.is_empty() {
            return RowPolicyDecision::Bypass;
        }
        let effective_roles = self.expand_active_roles(username, active);
        let mut permissive = Vec::new();
        let mut restrictive = Vec::new();

        for policy in table_policies {
            if !policy.command.matches(op) {
                continue;
            }
            if !policy.subjects.matches(username, &effective_roles) {
                continue;
            }
            let expr = match phase {
                RowPolicyPhase::Using => policy.using_expr.as_deref(),
                RowPolicyPhase::WithCheck => policy
                    .with_check_expr
                    .as_deref()
                    .or(policy.using_expr.as_deref()),
            };
            let Some(expr) = expr else {
                continue;
            };
            match policy.mode {
                RowPolicyMode::Permissive => permissive.push(expr.to_owned()),
                RowPolicyMode::Restrictive => restrictive.push(expr.to_owned()),
            }
        }

        if permissive.is_empty() {
            RowPolicyDecision::DenyAll
        } else {
            RowPolicyDecision::Filter {
                permissive,
                restrictive,
            }
        }
    }

    /** Iterate over all row policies on `(database, table)` in deterministic policy-name order. */
    pub fn table_row_policies<'a>(
        &'a self,
        database: &'a str,
        table: &'a str,
    ) -> impl Iterator<Item = &'a RowPolicyRecord> + 'a {
        let start = RowPolicyKey {
            database: database.to_owned(),
            table: table.to_owned(),
            name: String::new(),
        };
        self.row_policies
            .range(start..)
            .take_while(move |(k, _)| k.database == database && k.table == table)
            .map(|(_, v)| v)
    }

    /**
     * Return whether setting `profile_name`'s parent list to `new_parents` would introduce a
     * self-reference or inheritance cycle in `self.settings_profiles`.
     */
    pub fn would_create_profile_cycle(&self, profile_name: &str, new_parents: &[String]) -> bool {
        let mut visited = BTreeSet::new();
        let mut queue = VecDeque::new();
        for parent in new_parents {
            if parent == profile_name {
                return true;
            }
            if visited.insert(parent.clone()) {
                queue.push_back(parent.clone());
            }
        }
        while let Some(curr) = queue.pop_front() {
            if let Some(rec) = self.settings_profiles.get(&curr) {
                for parent in &rec.inherit {
                    if parent == profile_name {
                        return true;
                    }
                    if visited.insert(parent.clone()) {
                        queue.push_back(parent.clone());
                    }
                }
            }
        }
        false
    }

    /**
     * Resolve the effective [`EffectiveProfile`] for `(username, active)` at `now_ms`.
     *
     * - Returns an empty profile in anonymous mode or for active `ADMIN` users.
     * - Within each assigned profile's `INHERIT` DAG (post-order: parents before children),
     *   a child's default overrides its parent's default, while constraints tighten
     *   (`min = max`, `max = min`, `readonly = readonly || incoming`).
     * - Across multiple root profiles assigned to the user (in deterministic name order),
     *   constraints tighten (`min = max`, `max = min`, `readonly = OR`) and defaults pick the
     *   most restrictive value for `max_*` settings (minimum positive value; any positive
     *   value beats `0` unlimited) or the last profile by name otherwise.
     */
    pub fn effective_profile(
        &self,
        username: &str,
        active: &ActiveRoleSet,
        now_ms: i64,
    ) -> EffectiveProfile {
        if self.is_anonymous_mode() || self.is_admin(username, now_ms) {
            return EffectiveProfile::default();
        }
        let effective_roles = self.expand_active_roles(username, active);
        let mut combined = EffectiveProfile::default();

        for profile in self.settings_profiles.values() {
            if !profile.subjects.matches(username, &effective_roles) {
                continue;
            }
            let mut single = EffectiveProfile::default();
            let mut visited = BTreeSet::new();
            self.collect_profile_hierarchy(&profile.name, &mut visited, &mut single);
            merge_root_profile(&mut combined, single);
        }
        combined
    }

    /**
     * Collect all settings profile names applicable to `(username, roles)` together with all
     * transitively inherited parent profiles (used for `system.settings_profiles` row scoping).
     */
    pub fn all_applicable_profile_names(
        &self,
        username: &str,
        roles: &BTreeSet<String>,
    ) -> BTreeSet<String> {
        let role_vec: Vec<String> = roles.iter().cloned().collect();
        let mut out = BTreeSet::new();
        let mut queue = VecDeque::new();
        for profile in self.settings_profiles.values() {
            if profile.subjects.matches(username, &role_vec) && out.insert(profile.name.clone()) {
                queue.push_back(profile.name.clone());
            }
        }
        while let Some(name) = queue.pop_front() {
            if let Some(rec) = self.settings_profiles.get(&name) {
                for parent in &rec.inherit {
                    if out.insert(parent.clone()) {
                        queue.push_back(parent.clone());
                    }
                }
            }
        }
        out
    }

    fn collect_profile_hierarchy(
        &self,
        name: &str,
        visited: &mut BTreeSet<String>,
        out: &mut EffectiveProfile,
    ) {
        if !visited.insert(name.to_owned()) {
            return;
        }
        let Some(rec) = self.settings_profiles.get(name) else {
            return;
        };
        for parent in &rec.inherit {
            self.collect_profile_hierarchy(parent, visited, out);
        }
        for entry in &rec.settings {
            let rule = out.rules.entry(entry.name.clone()).or_default();
            if let Some(val) = &entry.value {
                rule.default_value = Some(val.clone());
            }
            if let Some(lo) = &entry.min {
                tighten_min(&mut rule.min, lo);
            }
            if let Some(hi) = &entry.max {
                tighten_max(&entry.name, &mut rule.max, hi);
            }
            if entry.writability == Some(SettingWritability::Readonly) {
                rule.readonly = true;
            }
        }
    }

    /**
     * Return all [`QuotaRecord`] definitions matching `(username, active)` at `now_ms` in
     * deterministic quota-name order.
     *
     * Returns an empty vector in anonymous mode or for active `ADMIN` users.
     */
    pub fn matching_quotas(
        &self,
        username: &str,
        active: &ActiveRoleSet,
        now_ms: i64,
    ) -> Vec<&QuotaRecord> {
        if self.is_anonymous_mode() || self.is_admin(username, now_ms) {
            return Vec::new();
        }
        let effective_roles = self.expand_active_roles(username, active);
        self.quotas
            .values()
            .filter(|q| q.subjects.matches(username, &effective_roles))
            .collect()
    }

    /**
     * Render canonical `SHOW CREATE ROW POLICY <name> ON <database>.<table>` SQL.
     *
     * # Errors
     *
     * - `UNKNOWN_ROW_POLICY` (`1144`) - policy does not exist.
     */
    pub fn format_show_create_row_policy(
        &self,
        database: &str,
        table: &str,
        name: &str,
    ) -> Result<String> {
        let key = RowPolicyKey {
            database: database.to_owned(),
            table: table.to_owned(),
            name: name.to_owned(),
        };
        let policy = self.row_policies.get(&key).ok_or_else(|| {
            Error::new(
                ErrorCode::UnknownRowPolicy,
                format!("Unknown row policy '{name}' on {database}.{table}"),
            )
        })?;
        let using_expr = match &policy.using_expr {
            Some(sql) => Some(parse_expr(sql)?),
            None => None,
        };
        let with_check_expr = match &policy.with_check_expr {
            Some(sql) => Some(parse_expr(sql)?),
            None => None,
        };
        let stmt = CreateRowPolicyStmt {
            if_not_exists: false,
            name: policy.name.clone(),
            table: QualifiedName {
                schema: Some(policy.database.clone()),
                name: policy.table.clone(),
            },
            mode: match policy.mode {
                RowPolicyMode::Permissive => RowPolicyModeSpec::Permissive,
                RowPolicyMode::Restrictive => RowPolicyModeSpec::Restrictive,
            },
            command: match policy.command {
                RowPolicyCommand::All => RowPolicyCommandSpec::All,
                RowPolicyCommand::Select => RowPolicyCommandSpec::Select,
                RowPolicyCommand::Insert => RowPolicyCommandSpec::Insert,
                RowPolicyCommand::Update => RowPolicyCommandSpec::Update,
                RowPolicyCommand::Delete => RowPolicyCommandSpec::Delete,
            },
            using_expr,
            with_check_expr,
            subjects: policy.subjects.to_ast(),
        };
        Ok(format_create_row_policy(&stmt, Layout::OneLine))
    }

    /**
     * Render canonical `SHOW CREATE SETTINGS PROFILE <name>` SQL.
     *
     * # Errors
     *
     * - `UNKNOWN_SETTINGS_PROFILE` (`1146`) - profile does not exist.
     */
    pub fn format_show_create_settings_profile(&self, name: &str) -> Result<String> {
        let profile = self.settings_profiles.get(name).ok_or_else(|| {
            Error::new(
                ErrorCode::UnknownSettingsProfile,
                format!("Unknown settings profile '{name}'"),
            )
        })?;
        let stmt = CreateSettingsProfileStmt {
            if_not_exists: false,
            name: profile.name.clone(),
            settings: profile.settings.iter().map(entry_to_ast).collect(),
            inherit: profile.inherit.clone(),
            subjects: profile.subjects.to_ast(),
        };
        Ok(format_create_settings_profile(&stmt, Layout::OneLine))
    }

    /**
     * Render canonical `SHOW CREATE QUOTA <name>` SQL.
     *
     * # Errors
     *
     * - `UNKNOWN_QUOTA` (`1149`) - quota does not exist.
     */
    pub fn format_show_create_quota(&self, name: &str) -> Result<String> {
        let quota = self.quotas.get(name).ok_or_else(|| {
            Error::new(ErrorCode::UnknownQuota, format!("Unknown quota '{name}'"))
        })?;
        let stmt = CreateQuotaStmt {
            if_not_exists: false,
            name: quota.name.clone(),
            key_type: match quota.key_type {
                QuotaKeyType::None => QuotaKeyTypeSpec::None,
                QuotaKeyType::UserName => QuotaKeyTypeSpec::UserName,
                QuotaKeyType::ClientKey => QuotaKeyTypeSpec::ClientKey,
            },
            intervals: quota.intervals.iter().map(interval_to_ast).collect(),
            subjects: quota.subjects.to_ast(),
        };
        Ok(format_create_quota(&stmt, Layout::OneLine))
    }
}

/**
 * Render a Wave 2 [`AccessMutation`] (`ROW POLICY`, `SETTINGS PROFILE`, or `QUOTA`) as
 * canonical one-line SQL suitable for replication logs and non-metastore cluster broadcast.
 *
 * Returns `None` for Wave 1 mutations.
 */
pub fn format_wave2_mutation_sql(mutation: &AccessMutation) -> Option<String> {
    let mode_to_ast = |m: RowPolicyMode| match m {
        RowPolicyMode::Permissive => RowPolicyModeSpec::Permissive,
        RowPolicyMode::Restrictive => RowPolicyModeSpec::Restrictive,
    };
    let cmd_to_ast = |c: RowPolicyCommand| match c {
        RowPolicyCommand::All => RowPolicyCommandSpec::All,
        RowPolicyCommand::Select => RowPolicyCommandSpec::Select,
        RowPolicyCommand::Insert => RowPolicyCommandSpec::Insert,
        RowPolicyCommand::Update => RowPolicyCommandSpec::Update,
        RowPolicyCommand::Delete => RowPolicyCommandSpec::Delete,
    };
    let key_type_to_ast = |k: QuotaKeyType| match k {
        QuotaKeyType::None => QuotaKeyTypeSpec::None,
        QuotaKeyType::UserName => QuotaKeyTypeSpec::UserName,
        QuotaKeyType::ClientKey => QuotaKeyTypeSpec::ClientKey,
    };
    let subjects_update = |s: &SubjectFilter| {
        if s.is_empty() {
            SubjectUpdateSpec::Clear
        } else {
            SubjectUpdateSpec::Set(s.to_ast())
        }
    };
    let parse_opt_expr = |sql: &Option<String>| sql.as_deref().and_then(|s| parse_expr(s).ok());

    match mutation {
        AccessMutation::CreateRowPolicy {
            record,
            if_not_exists,
        } => Some(format_create_row_policy(
            &CreateRowPolicyStmt {
                if_not_exists: *if_not_exists,
                name: record.name.clone(),
                table: QualifiedName {
                    schema: Some(record.database.clone()),
                    name: record.table.clone(),
                },
                mode: mode_to_ast(record.mode),
                command: cmd_to_ast(record.command),
                using_expr: parse_opt_expr(&record.using_expr),
                with_check_expr: parse_opt_expr(&record.with_check_expr),
                subjects: record.subjects.to_ast(),
            },
            Layout::OneLine,
        )),
        AccessMutation::AlterRowPolicy {
            key,
            if_exists,
            rename_to,
            mode,
            command,
            using_expr,
            with_check_expr,
            subjects,
        } => Some(format_alter_row_policy(
            &AlterRowPolicyStmt {
                if_exists: *if_exists,
                name: key.name.clone(),
                table: QualifiedName {
                    schema: Some(key.database.clone()),
                    name: key.table.clone(),
                },
                rename_to: rename_to.clone(),
                mode: mode.map(mode_to_ast),
                command: command.map(cmd_to_ast),
                using_expr: using_expr.as_ref().map(|u| match u {
                    None => RowPolicyExprUpdate::Clear,
                    Some(sql) => parse_expr(sql)
                        .map(|e| RowPolicyExprUpdate::Set(Box::new(e)))
                        .unwrap_or(RowPolicyExprUpdate::Clear),
                }),
                with_check_expr: with_check_expr.as_ref().map(|u| match u {
                    None => RowPolicyExprUpdate::Clear,
                    Some(sql) => parse_expr(sql)
                        .map(|e| RowPolicyExprUpdate::Set(Box::new(e)))
                        .unwrap_or(RowPolicyExprUpdate::Clear),
                }),
                subjects: subjects.as_ref().map(subjects_update),
            },
            Layout::OneLine,
        )),
        AccessMutation::DropRowPolicy { key, if_exists } => Some(format_drop_row_policy(
            &DropRowPolicyStmt {
                if_exists: *if_exists,
                name: key.name.clone(),
                table: QualifiedName {
                    schema: Some(key.database.clone()),
                    name: key.table.clone(),
                },
            },
            Layout::OneLine,
        )),
        AccessMutation::CreateSettingsProfile {
            record,
            if_not_exists,
        } => Some(format_create_settings_profile(
            &CreateSettingsProfileStmt {
                if_not_exists: *if_not_exists,
                name: record.name.clone(),
                settings: record.settings.iter().map(entry_to_ast).collect(),
                inherit: record.inherit.clone(),
                subjects: record.subjects.to_ast(),
            },
            Layout::OneLine,
        )),
        AccessMutation::AlterSettingsProfile {
            name,
            if_exists,
            rename_to,
            settings,
            inherit,
            subjects,
        } => Some(format_alter_settings_profile(
            &AlterSettingsProfileStmt {
                if_exists: *if_exists,
                name: name.clone(),
                rename_to: rename_to.clone(),
                settings: settings
                    .as_ref()
                    .map(|list| list.iter().map(entry_to_ast).collect()),
                inherit: inherit.clone(),
                subjects: subjects.as_ref().map(subjects_update),
            },
            Layout::OneLine,
        )),
        AccessMutation::DropSettingsProfile { name, if_exists } => {
            Some(format_drop_settings_profile(
                &DropSettingsProfileStmt {
                    if_exists: *if_exists,
                    name: name.clone(),
                },
                Layout::OneLine,
            ))
        }
        AccessMutation::CreateQuota {
            record,
            if_not_exists,
        } => Some(format_create_quota(
            &CreateQuotaStmt {
                if_not_exists: *if_not_exists,
                name: record.name.clone(),
                key_type: key_type_to_ast(record.key_type),
                intervals: record.intervals.iter().map(interval_to_ast).collect(),
                subjects: record.subjects.to_ast(),
            },
            Layout::OneLine,
        )),
        AccessMutation::AlterQuota {
            name,
            if_exists,
            rename_to,
            key_type,
            intervals,
            subjects,
        } => Some(format_alter_quota(
            &AlterQuotaStmt {
                if_exists: *if_exists,
                name: name.clone(),
                rename_to: rename_to.clone(),
                key_type: key_type.map(key_type_to_ast),
                intervals: intervals
                    .as_ref()
                    .map(|list| list.iter().map(interval_to_ast).collect()),
                subjects: subjects.as_ref().map(subjects_update),
            },
            Layout::OneLine,
        )),
        AccessMutation::DropQuota { name, if_exists } => Some(format_drop_quota(
            &DropQuotaStmt {
                if_exists: *if_exists,
                name: name.clone(),
            },
            Layout::OneLine,
        )),
        _ => None,
    }
}

/** Format a profile's settings entries into a compact canonical string (for `system.settings_profiles`). */
pub fn format_profile_settings_summary(entries: &[ProfileSettingEntry]) -> String {
    let mut out = String::new();
    for (i, entry) in entries.iter().enumerate() {
        if i > 0 {
            out.push_str(", ");
        }
        out.push_str(&quote_identifier(&entry.name));
        if let Some(val) = &entry.value {
            out.push_str(" = ");
            out.push_str(&val.to_literal().sql());
        }
        if let Some(min) = &entry.min {
            out.push_str(" MIN ");
            out.push_str(&min.to_literal().sql());
        }
        if let Some(max) = &entry.max {
            out.push_str(" MAX ");
            out.push_str(&max.to_literal().sql());
        }
        if let Some(w) = entry.writability {
            out.push(' ');
            out.push_str(w.as_str());
        }
    }
    out
}

/** Format a quota's intervals into a compact canonical string (for `system.quotas`). */
pub fn format_quota_intervals_summary(intervals: &[QuotaInterval]) -> String {
    let mut out = String::new();
    for (i, interval) in intervals.iter().enumerate() {
        if i > 0 {
            out.push_str(", ");
        }
        let spec = interval_to_ast(interval);
        out.push_str("FOR ");
        if spec.randomized {
            out.push_str("RANDOMIZED ");
        }
        out.push_str("INTERVAL ");
        out.push_str(&spec.duration.to_string());
        out.push(' ');
        out.push_str(spec.unit.as_str(spec.duration));
        match &spec.mode {
            QuotaIntervalModeSpec::Max(limits) => {
                out.push_str(" MAX ");
                for (j, lim) in limits.iter().enumerate() {
                    if j > 0 {
                        out.push_str(", ");
                    }
                    out.push_str(lim.metric.as_str());
                    out.push_str(" = ");
                    out.push_str(&format_number(&lim.value));
                }
            }
            QuotaIntervalModeSpec::NoLimits => out.push_str(" NO LIMITS"),
            QuotaIntervalModeSpec::TrackingOnly => out.push_str(" TRACKING ONLY"),
        }
    }
    out
}

fn entry_to_ast(entry: &ProfileSettingEntry) -> ProfileSettingSpec {
    ProfileSettingSpec {
        name: entry.name.clone(),
        value: entry.value.as_ref().map(ProfileSettingValue::to_literal),
        min: entry.min.as_ref().map(ProfileSettingValue::to_literal),
        max: entry.max.as_ref().map(ProfileSettingValue::to_literal),
        writability: entry.writability.map(|w| match w {
            SettingWritability::Writable => SettingWritabilitySpec::Writable,
            SettingWritability::Readonly => SettingWritabilitySpec::Readonly,
        }),
    }
}

fn interval_to_ast(interval: &QuotaInterval) -> QuotaIntervalSpec {
    let (duration, unit) = decompose_interval_secs(interval.duration_secs);
    let mode = match &interval.mode {
        QuotaIntervalMode::NoLimits => QuotaIntervalModeSpec::NoLimits,
        QuotaIntervalMode::TrackingOnly => QuotaIntervalModeSpec::TrackingOnly,
        QuotaIntervalMode::Limited(limits) => {
            let mut items = Vec::new();
            if let Some(v) = limits.max_queries {
                items.push(QuotaLimitSpec {
                    metric: QuotaLimitMetricSpec::Queries,
                    value: u64_number_literal(v),
                });
            }
            if let Some(v) = limits.max_errors {
                items.push(QuotaLimitSpec {
                    metric: QuotaLimitMetricSpec::Errors,
                    value: u64_number_literal(v),
                });
            }
            if let Some(v) = limits.max_result_rows {
                items.push(QuotaLimitSpec {
                    metric: QuotaLimitMetricSpec::ResultRows,
                    value: u64_number_literal(v),
                });
            }
            if let Some(v) = limits.max_read_rows {
                items.push(QuotaLimitSpec {
                    metric: QuotaLimitMetricSpec::ReadRows,
                    value: u64_number_literal(v),
                });
            }
            if let Some(ms) = limits.max_execution_time_ms {
                let value = if ms.is_multiple_of(1000) {
                    u64_number_literal(ms / 1000)
                } else {
                    let secs = (ms as f64) / 1000.0;
                    NumberLiteral {
                        text: format!("{secs}"),
                        value: NumberValue::Float64(secs),
                    }
                };
                items.push(QuotaLimitSpec {
                    metric: QuotaLimitMetricSpec::ExecutionTime,
                    value,
                });
            }
            QuotaIntervalModeSpec::Max(items)
        }
    };
    QuotaIntervalSpec {
        duration,
        unit,
        randomized: interval.randomized,
        mode,
    }
}

fn u64_number_literal(v: u64) -> NumberLiteral {
    NumberLiteral {
        text: v.to_string(),
        value: NumberValue::UInt64(v),
    }
}

fn decompose_interval_secs(secs: u64) -> (u64, QuotaIntervalUnitSpec) {
    if secs > 0 && secs.is_multiple_of(86_400) {
        (secs / 86_400, QuotaIntervalUnitSpec::Day)
    } else if secs > 0 && secs.is_multiple_of(3_600) {
        (secs / 3_600, QuotaIntervalUnitSpec::Hour)
    } else if secs > 0 && secs.is_multiple_of(60) {
        (secs / 60, QuotaIntervalUnitSpec::Minute)
    } else {
        (secs, QuotaIntervalUnitSpec::Second)
    }
}

fn tighten_min(slot: &mut Option<ProfileSettingValue>, incoming: &ProfileSettingValue) {
    match slot {
        None => *slot = Some(incoming.clone()),
        Some(existing) => {
            if incoming.compare_numeric(existing) == Some(Ordering::Greater) {
                *existing = incoming.clone();
            }
        }
    }
}

/**
 * Tighten an effective `MAX` constraint without allowing `0` (unlimited) on a `max_*`
 * setting to weaken an existing positive `MAX` bound.
 */
fn tighten_max(
    setting_name: &str,
    slot: &mut Option<ProfileSettingValue>,
    incoming: &ProfileSettingValue,
) {
    match slot {
        None => *slot = Some(incoming.clone()),
        Some(existing) => {
            if setting_name.starts_with("max_") {
                *existing = pick_more_restrictive_max(existing, incoming);
            } else if incoming.compare_numeric(existing) == Some(Ordering::Less) {
                *existing = incoming.clone();
            }
        }
    }
}

fn merge_root_profile(target: &mut EffectiveProfile, incoming: EffectiveProfile) {
    for (name, inc) in incoming.rules {
        let rule = target.rules.entry(name.clone()).or_default();
        if let Some(inc_default) = inc.default_value {
            match &rule.default_value {
                None => rule.default_value = Some(inc_default),
                Some(existing) => {
                    if name.starts_with("max_") {
                        rule.default_value =
                            Some(pick_more_restrictive_max(existing, &inc_default));
                    } else {
                        rule.default_value = Some(inc_default);
                    }
                }
            }
        }
        if let Some(lo) = &inc.min {
            tighten_min(&mut rule.min, lo);
        }
        if let Some(hi) = &inc.max {
            tighten_max(&name, &mut rule.max, hi);
        }
        rule.readonly = rule.readonly || inc.readonly;
    }
}

/**
 * Pick the more restrictive default between two values of a `max_*` setting.
 *
 * `0` means "unlimited", so any positive value is strictly more restrictive than `0`.
 */
fn pick_more_restrictive_max(
    existing: &ProfileSettingValue,
    incoming: &ProfileSettingValue,
) -> ProfileSettingValue {
    if existing.is_zero_numeric() && incoming.is_positive_numeric() {
        return incoming.clone();
    }
    if existing.is_positive_numeric() && incoming.is_zero_numeric() {
        return existing.clone();
    }
    if incoming.compare_numeric(existing) == Some(Ordering::Less) {
        incoming.clone()
    } else {
        existing.clone()
    }
}

// --- Cascade & Mutation Application -------------------------------------------

/** Rename a user or role reference inside all Wave 2 subject filters. */
pub(crate) fn rename_subject_in_wave2_objects(
    state: &mut SqlAccessState,
    old_name: &str,
    new_name: &str,
) {
    for policy in state.row_policies.values_mut() {
        policy.subjects.rename_subject(old_name, new_name);
    }
    for profile in state.settings_profiles.values_mut() {
        profile.subjects.rename_subject(old_name, new_name);
    }
    for quota in state.quotas.values_mut() {
        quota.subjects.rename_subject(old_name, new_name);
    }
}

/** Remove a dropped user or role reference from all Wave 2 subject filters. */
pub(crate) fn remove_subject_from_wave2_objects(state: &mut SqlAccessState, name: &str) {
    for policy in state.row_policies.values_mut() {
        policy.subjects.remove_subject(name);
    }
    for profile in state.settings_profiles.values_mut() {
        profile.subjects.remove_subject(name);
    }
    for quota in state.quotas.values_mut() {
        quota.subjects.remove_subject(name);
    }
}

fn validate_non_empty_name(name: &str, label: &str) -> Result<()> {
    if name.is_empty() {
        return Err(Error::new(
            ErrorCode::InvalidAccessOperation,
            format!("{label} name cannot be empty"),
        ));
    }
    Ok(())
}

fn validate_subject_filter(state: &SqlAccessState, subjects: &SubjectFilter) -> Result<()> {
    if subjects.is_empty() && !subjects.except.is_empty() {
        return Err(Error::new(
            ErrorCode::InvalidAccessOperation,
            "EXCEPT cannot be specified when no subjects are targeted",
        ));
    }
    for name in subjects
        .roles_and_users
        .iter()
        .chain(subjects.except.iter())
    {
        if !state.users.contains_key(name) && !state.roles.contains_key(name) {
            return Err(Error::new(
                ErrorCode::UnknownUser,
                format!("Unknown user or role '{name}'"),
            ));
        }
    }
    Ok(())
}

fn validate_row_policy_clauses(
    command: RowPolicyCommand,
    using_expr: Option<&str>,
    with_check_expr: Option<&str>,
) -> Result<()> {
    if using_expr.is_none() && with_check_expr.is_none() {
        return Err(Error::new(
            ErrorCode::InvalidAccessOperation,
            "Row policy must define at least one USING or WITH CHECK expression",
        ));
    }
    if matches!(command, RowPolicyCommand::Select | RowPolicyCommand::Delete)
        && with_check_expr.is_some()
    {
        return Err(Error::new(
            ErrorCode::InvalidAccessOperation,
            format!(
                "WITH CHECK is not valid for FOR {} row policies",
                command.as_str()
            ),
        ));
    }
    if command == RowPolicyCommand::Insert && using_expr.is_some() {
        return Err(Error::new(
            ErrorCode::InvalidAccessOperation,
            "USING is not valid for FOR INSERT row policies",
        ));
    }
    Ok(())
}

fn validate_profile_settings(entries: &[ProfileSettingEntry]) -> Result<()> {
    let mut seen = BTreeSet::new();
    for entry in entries {
        validate_non_empty_name(&entry.name, "Setting")?;
        if !seen.insert(entry.name.as_str()) {
            return Err(Error::new(
                ErrorCode::InvalidAccessOperation,
                format!("Duplicate setting '{}' in settings profile", entry.name),
            ));
        }
        if entry.value.is_none()
            && entry.min.is_none()
            && entry.max.is_none()
            && entry.writability.is_none()
        {
            return Err(Error::new(
                ErrorCode::InvalidAccessOperation,
                format!(
                    "Settings profile entry '{}' must specify a value, MIN, MAX, READONLY, or WRITABLE",
                    entry.name
                ),
            ));
        }
        if let Some(ProfileSettingValue::Float64(v)) = &entry.value
            && !v.is_finite()
        {
            return Err(Error::new(
                ErrorCode::SettingConstraintViolation,
                format!("Setting '{}' default value must be finite", entry.name),
            ));
        }
        if let Some(lo) = &entry.min
            && !lo.is_finite_numeric()
        {
            return Err(Error::new(
                ErrorCode::SettingConstraintViolation,
                format!("Setting '{}' MIN bound must be a finite number", entry.name),
            ));
        }
        if let Some(hi) = &entry.max
            && !hi.is_finite_numeric()
        {
            return Err(Error::new(
                ErrorCode::SettingConstraintViolation,
                format!("Setting '{}' MAX bound must be a finite number", entry.name),
            ));
        }
        let rule = EffectiveSettingRule {
            default_value: entry.value.clone(),
            min: entry.min.clone(),
            max: entry.max.clone(),
            readonly: entry.writability == Some(SettingWritability::Readonly),
        };
        if rule.is_contradictory() {
            return Err(Error::new(
                ErrorCode::SettingConstraintViolation,
                format!("Setting '{}' has MIN greater than MAX", entry.name),
            ));
        }
        if let Some(val) = &entry.value {
            rule.check_bounds(&entry.name, val)?;
        }
    }
    Ok(())
}

fn validate_quota_intervals(intervals: &[QuotaInterval]) -> Result<()> {
    let mut seen_durations = BTreeSet::new();
    for interval in intervals {
        if interval.duration_secs == 0 {
            return Err(Error::new(
                ErrorCode::InvalidAccessOperation,
                "Quota interval duration must be greater than zero",
            ));
        }
        if !seen_durations.insert(interval.duration_secs) {
            return Err(Error::new(
                ErrorCode::InvalidAccessOperation,
                format!(
                    "Duplicate quota interval duration ({} seconds)",
                    interval.duration_secs
                ),
            ));
        }
        if let QuotaIntervalMode::Limited(limits) = &interval.mode
            && limits.is_empty()
        {
            return Err(Error::new(
                ErrorCode::InvalidAccessOperation,
                "Quota MAX interval must specify at least one resource limit",
            ));
        }
    }
    Ok(())
}

/**
 * Validate and apply one Wave 2 [`AccessMutation`] onto `next` (cloned state).
 *
 * Returns `Ok(true)` when state changed and `Ok(false)` for idempotent `IF [NOT] EXISTS` no-ops.
 */
pub(crate) fn apply_wave2_mutation(
    next: &mut SqlAccessState,
    mutation: &AccessMutation,
) -> Result<bool> {
    match mutation {
        AccessMutation::CreateRowPolicy {
            record,
            if_not_exists,
        } => {
            validate_non_empty_name(&record.name, "Row policy")?;
            validate_non_empty_name(&record.database, "Database")?;
            validate_non_empty_name(&record.table, "Table")?;
            validate_row_policy_clauses(
                record.command,
                record.using_expr.as_deref(),
                record.with_check_expr.as_deref(),
            )?;
            validate_subject_filter(next, &record.subjects)?;
            let key = RowPolicyKey {
                database: record.database.clone(),
                table: record.table.clone(),
                name: record.name.clone(),
            };
            if next.row_policies.contains_key(&key) {
                if *if_not_exists {
                    return Ok(false);
                }
                return Err(Error::new(
                    ErrorCode::RowPolicyAlreadyExists,
                    format!(
                        "Row policy '{}' on {}.{} already exists",
                        record.name, record.database, record.table
                    ),
                ));
            }
            next.row_policies.insert(key, record.clone());
            Ok(true)
        }

        AccessMutation::AlterRowPolicy {
            key,
            if_exists,
            rename_to,
            mode,
            command,
            using_expr,
            with_check_expr,
            subjects,
        } => {
            if !next.row_policies.contains_key(key) {
                if *if_exists {
                    return Ok(false);
                }
                return Err(Error::new(
                    ErrorCode::UnknownRowPolicy,
                    format!(
                        "Unknown row policy '{}' on {}.{}",
                        key.name, key.database, key.table
                    ),
                ));
            }
            if let Some(new_name) = rename_to {
                validate_non_empty_name(new_name, "Row policy")?;
                if new_name != &key.name {
                    let target_key = RowPolicyKey {
                        database: key.database.clone(),
                        table: key.table.clone(),
                        name: new_name.clone(),
                    };
                    if next.row_policies.contains_key(&target_key) {
                        return Err(Error::new(
                            ErrorCode::RowPolicyAlreadyExists,
                            format!(
                                "Row policy '{new_name}' on {}.{} already exists",
                                key.database, key.table
                            ),
                        ));
                    }
                }
            }
            if let Some(s) = subjects {
                validate_subject_filter(next, s)?;
            }
            let mut record = next
                .row_policies
                .get(key)
                .expect("checked present above")
                .clone();
            if let Some(m) = mode {
                record.mode = *m;
            }
            if let Some(cmd) = command {
                record.command = *cmd;
            }
            if let Some(u) = using_expr {
                record.using_expr = u.clone();
            }
            if let Some(wc) = with_check_expr {
                record.with_check_expr = wc.clone();
            }
            if let Some(s) = subjects {
                record.subjects = s.clone();
            }
            validate_row_policy_clauses(
                record.command,
                record.using_expr.as_deref(),
                record.with_check_expr.as_deref(),
            )?;
            next.row_policies.remove(key);
            if let Some(new_name) = rename_to {
                record.name = new_name.clone();
            }
            let final_key = RowPolicyKey {
                database: record.database.clone(),
                table: record.table.clone(),
                name: record.name.clone(),
            };
            next.row_policies.insert(final_key, record);
            Ok(true)
        }

        AccessMutation::DropRowPolicy { key, if_exists } => {
            if !next.row_policies.contains_key(key) {
                if *if_exists {
                    return Ok(false);
                }
                return Err(Error::new(
                    ErrorCode::UnknownRowPolicy,
                    format!(
                        "Unknown row policy '{}' on {}.{}",
                        key.name, key.database, key.table
                    ),
                ));
            }
            next.row_policies.remove(key);
            Ok(true)
        }

        AccessMutation::CreateSettingsProfile {
            record,
            if_not_exists,
        } => {
            validate_non_empty_name(&record.name, "Settings profile")?;
            if next.settings_profiles.contains_key(&record.name) {
                if *if_not_exists {
                    return Ok(false);
                }
                return Err(Error::new(
                    ErrorCode::SettingsProfileAlreadyExists,
                    format!("Settings profile '{}' already exists", record.name),
                ));
            }
            validate_profile_settings(&record.settings)?;
            validate_subject_filter(next, &record.subjects)?;
            let mut seen_parents = BTreeSet::new();
            for parent in &record.inherit {
                if parent == &record.name {
                    return Err(Error::new(
                        ErrorCode::SettingsProfileCycle,
                        format!("Settings profile '{}' cannot inherit itself", record.name),
                    ));
                }
                if !next.settings_profiles.contains_key(parent) {
                    return Err(Error::new(
                        ErrorCode::UnknownSettingsProfile,
                        format!("Unknown settings profile '{parent}'"),
                    ));
                }
                if !seen_parents.insert(parent.as_str()) {
                    return Err(Error::new(
                        ErrorCode::InvalidAccessOperation,
                        format!(
                            "Duplicate inherited profile '{parent}' in settings profile '{}'",
                            record.name
                        ),
                    ));
                }
            }
            next.settings_profiles
                .insert(record.name.clone(), record.clone());
            Ok(true)
        }

        AccessMutation::AlterSettingsProfile {
            name,
            if_exists,
            rename_to,
            settings,
            inherit,
            subjects,
        } => {
            if !next.settings_profiles.contains_key(name) {
                if *if_exists {
                    return Ok(false);
                }
                return Err(Error::new(
                    ErrorCode::UnknownSettingsProfile,
                    format!("Unknown settings profile '{name}'"),
                ));
            }
            if let Some(new_name) = rename_to {
                validate_non_empty_name(new_name, "Settings profile")?;
                if new_name != name && next.settings_profiles.contains_key(new_name) {
                    return Err(Error::new(
                        ErrorCode::SettingsProfileAlreadyExists,
                        format!("Settings profile '{new_name}' already exists"),
                    ));
                }
            }
            if let Some(entries) = settings {
                validate_profile_settings(entries)?;
            }
            if let Some(s) = subjects {
                validate_subject_filter(next, s)?;
            }
            if let Some(parents) = inherit {
                let mut seen_parents = BTreeSet::new();
                for parent in parents {
                    if parent == name || rename_to.as_deref() == Some(parent.as_str()) {
                        return Err(Error::new(
                            ErrorCode::SettingsProfileCycle,
                            format!("Settings profile '{name}' cannot inherit itself"),
                        ));
                    }
                    if !next.settings_profiles.contains_key(parent) {
                        return Err(Error::new(
                            ErrorCode::UnknownSettingsProfile,
                            format!("Unknown settings profile '{parent}'"),
                        ));
                    }
                    if !seen_parents.insert(parent.as_str()) {
                        return Err(Error::new(
                            ErrorCode::InvalidAccessOperation,
                            format!(
                                "Duplicate inherited profile '{parent}' in settings profile '{name}'"
                            ),
                        ));
                    }
                }
                let snap = AccessSnapshot::from_state(next);
                if snap.would_create_profile_cycle(name, parents) {
                    return Err(Error::new(
                        ErrorCode::SettingsProfileCycle,
                        format!(
                            "Updating INHERIT on settings profile '{name}' would create a cycle"
                        ),
                    ));
                }
            }
            let mut record = next
                .settings_profiles
                .remove(name)
                .expect("checked present above");
            if let Some(entries) = settings {
                record.settings = entries.clone();
            }
            if let Some(parents) = inherit {
                record.inherit = parents.clone();
            }
            if let Some(s) = subjects {
                record.subjects = s.clone();
            }
            let final_name = match rename_to {
                Some(new_name) if new_name != name => {
                    record.name = new_name.clone();
                    for other in next.settings_profiles.values_mut() {
                        for parent in &mut other.inherit {
                            if parent == name {
                                *parent = new_name.clone();
                            }
                        }
                    }
                    new_name.clone()
                }
                _ => name.clone(),
            };
            next.settings_profiles.insert(final_name, record);
            Ok(true)
        }

        AccessMutation::DropSettingsProfile { name, if_exists } => {
            if !next.settings_profiles.contains_key(name) {
                if *if_exists {
                    return Ok(false);
                }
                return Err(Error::new(
                    ErrorCode::UnknownSettingsProfile,
                    format!("Unknown settings profile '{name}'"),
                ));
            }
            for other in next.settings_profiles.values() {
                if other.inherit.iter().any(|p| p == name) {
                    return Err(Error::new(
                        ErrorCode::DependentObjectsExist,
                        format!(
                            "Cannot drop settings profile '{name}': inherited by profile '{}'",
                            other.name
                        ),
                    ));
                }
            }
            next.settings_profiles.remove(name);
            Ok(true)
        }

        AccessMutation::CreateQuota {
            record,
            if_not_exists,
        } => {
            validate_non_empty_name(&record.name, "Quota")?;
            if next.quotas.contains_key(&record.name) {
                if *if_not_exists {
                    return Ok(false);
                }
                return Err(Error::new(
                    ErrorCode::QuotaAlreadyExists,
                    format!("Quota '{}' already exists", record.name),
                ));
            }
            validate_quota_intervals(&record.intervals)?;
            validate_subject_filter(next, &record.subjects)?;
            let mut rec = record.clone();
            rec.generation = next.version.saturating_add(1);
            next.quotas.insert(rec.name.clone(), rec);
            Ok(true)
        }

        AccessMutation::AlterQuota {
            name,
            if_exists,
            rename_to,
            key_type,
            intervals,
            subjects,
        } => {
            if !next.quotas.contains_key(name) {
                if *if_exists {
                    return Ok(false);
                }
                return Err(Error::new(
                    ErrorCode::UnknownQuota,
                    format!("Unknown quota '{name}'"),
                ));
            }
            if let Some(new_name) = rename_to {
                validate_non_empty_name(new_name, "Quota")?;
                if new_name != name && next.quotas.contains_key(new_name) {
                    return Err(Error::new(
                        ErrorCode::QuotaAlreadyExists,
                        format!("Quota '{new_name}' already exists"),
                    ));
                }
            }
            if let Some(ints) = intervals {
                validate_quota_intervals(ints)?;
            }
            if let Some(s) = subjects {
                validate_subject_filter(next, s)?;
            }
            let mut record = next.quotas.remove(name).expect("checked present above");
            let mut invalidate_buckets = false;
            if let Some(kt) = key_type {
                record.key_type = *kt;
                invalidate_buckets = true;
            }
            if let Some(ints) = intervals {
                record.intervals = ints.clone();
                invalidate_buckets = true;
            }
            if let Some(s) = subjects {
                record.subjects = s.clone();
            }
            let final_name = match rename_to {
                Some(new_name) if new_name != name => {
                    record.name = new_name.clone();
                    invalidate_buckets = true;
                    new_name.clone()
                }
                _ => name.clone(),
            };
            if invalidate_buckets {
                record.generation = next.version.saturating_add(1);
            }
            next.quotas.insert(final_name, record);
            Ok(true)
        }

        AccessMutation::DropQuota { name, if_exists } => {
            if !next.quotas.contains_key(name) {
                if *if_exists {
                    return Ok(false);
                }
                return Err(Error::new(
                    ErrorCode::UnknownQuota,
                    format!("Unknown quota '{name}'"),
                ));
            }
            next.quotas.remove(name);
            Ok(true)
        }

        _ => unreachable!("apply_wave2_mutation only handles Wave 2 mutations"),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::sync::Arc;

    use coordinator_files::{FileStore, MemFiles};
    use coordinator_sql::parse;
    use coordinator_types::{
        ActiveRoleSet, ErrorCode, RowPolicyDecision, RowPolicyOp, RowPolicyPhase,
    };

    use super::*;
    use crate::access::{AccessStore, QuotaLimits, SettingsProfileRecord, hash_password};

    fn setup_store_with_users() -> Arc<AccessStore> {
        let store = AccessStore::new_in_memory();
        let hash = hash_password("pass1234").unwrap();
        store
            .apply_mutation(&AccessMutation::CreateUser {
                name: "admin".into(),
                if_not_exists: false,
                password_hash: Some(hash.clone()),
                is_admin: true,
                is_enabled: true,
                valid_until_ms: None,
            })
            .unwrap();
        for user in ["alice", "bob", "carol"] {
            store
                .apply_mutation(&AccessMutation::CreateUser {
                    name: user.into(),
                    if_not_exists: false,
                    password_hash: Some(hash.clone()),
                    is_admin: false,
                    is_enabled: true,
                    valid_until_ms: None,
                })
                .unwrap();
        }
        for role in ["analyst", "viewer", "ops"] {
            store
                .apply_mutation(&AccessMutation::CreateRole {
                    name: role.into(),
                    if_not_exists: false,
                })
                .unwrap();
        }
        store
            .apply_mutation(&AccessMutation::GrantRoles {
                roles: vec!["analyst".into()],
                grantees: vec!["alice".into()],
                with_admin_option: false,
            })
            .unwrap();
        store
            .apply_mutation(&AccessMutation::GrantRoles {
                roles: vec!["viewer".into()],
                grantees: vec!["bob".into()],
                with_admin_option: false,
            })
            .unwrap();
        store
    }

    #[test]
    fn row_policy_crud_validation_and_rls_evaluation() {
        let store = setup_store_with_users();

        // No policies -> Bypass for everyone.
        assert!(!store.has_row_policies("alice", &ActiveRoleSet::All, "default", "t"));
        assert_eq!(
            store.row_policy_decision(
                "alice",
                &ActiveRoleSet::All,
                "default",
                "t",
                RowPolicyOp::Select,
                RowPolicyPhase::Using,
            ),
            RowPolicyDecision::Bypass
        );

        // Invalid clause combinations rejected.
        assert_eq!(
            store
                .apply_mutation(&AccessMutation::CreateRowPolicy {
                    record: RowPolicyRecord {
                        name: "bad_empty".into(),
                        database: "default".into(),
                        table: "t".into(),
                        mode: RowPolicyMode::Permissive,
                        command: RowPolicyCommand::All,
                        using_expr: None,
                        with_check_expr: None,
                        subjects: SubjectFilter::all(),
                    },
                    if_not_exists: false,
                })
                .unwrap_err()
                .error_code(),
            ErrorCode::InvalidAccessOperation
        );
        assert_eq!(
            store
                .apply_mutation(&AccessMutation::CreateRowPolicy {
                    record: RowPolicyRecord {
                        name: "bad_select_wc".into(),
                        database: "default".into(),
                        table: "t".into(),
                        mode: RowPolicyMode::Permissive,
                        command: RowPolicyCommand::Select,
                        using_expr: Some("a = 1".into()),
                        with_check_expr: Some("a = 1".into()),
                        subjects: SubjectFilter::all(),
                    },
                    if_not_exists: false,
                })
                .unwrap_err()
                .error_code(),
            ErrorCode::InvalidAccessOperation
        );
        assert_eq!(
            store
                .apply_mutation(&AccessMutation::CreateRowPolicy {
                    record: RowPolicyRecord {
                        name: "bad_insert_using".into(),
                        database: "default".into(),
                        table: "t".into(),
                        mode: RowPolicyMode::Permissive,
                        command: RowPolicyCommand::Insert,
                        using_expr: Some("a = 1".into()),
                        with_check_expr: Some("a = 1".into()),
                        subjects: SubjectFilter::all(),
                    },
                    if_not_exists: false,
                })
                .unwrap_err()
                .error_code(),
            ErrorCode::InvalidAccessOperation
        );

        // Permissive policy for `analyst`, plus restrictive policy for `ALL EXCEPT bob`.
        let p1 = RowPolicyRecord {
            name: "p_tenant".into(),
            database: "default".into(),
            table: "t".into(),
            mode: RowPolicyMode::Permissive,
            command: RowPolicyCommand::All,
            using_expr: Some("tenant_id = 1".into()),
            with_check_expr: None,
            subjects: SubjectFilter {
                apply_to_all: false,
                roles_and_users: BTreeSet::from(["analyst".to_owned()]),
                except: BTreeSet::new(),
            },
        };
        store
            .apply_mutation(&AccessMutation::CreateRowPolicy {
                record: p1.clone(),
                if_not_exists: false,
            })
            .unwrap();
        // Duplicate without IF NOT EXISTS fails; with IF NOT EXISTS is a no-op.
        assert_eq!(
            store
                .apply_mutation(&AccessMutation::CreateRowPolicy {
                    record: p1.clone(),
                    if_not_exists: false,
                })
                .unwrap_err()
                .error_code(),
            ErrorCode::RowPolicyAlreadyExists
        );
        let ver_before = store.sql_version();
        assert_eq!(
            store
                .apply_mutation(&AccessMutation::CreateRowPolicy {
                    record: p1,
                    if_not_exists: true,
                })
                .unwrap(),
            ver_before
        );

        store
            .apply_mutation(&AccessMutation::CreateRowPolicy {
                record: RowPolicyRecord {
                    name: "r_active".into(),
                    database: "default".into(),
                    table: "t".into(),
                    mode: RowPolicyMode::Restrictive,
                    command: RowPolicyCommand::All,
                    using_expr: Some("deleted = 0".into()),
                    with_check_expr: Some("deleted = 0 AND valid = 1".into()),
                    subjects: SubjectFilter {
                        apply_to_all: true,
                        roles_and_users: BTreeSet::new(),
                        except: BTreeSet::from(["bob".to_owned()]),
                    },
                },
                if_not_exists: false,
            })
            .unwrap();

        // Admin always bypasses RLS.
        assert!(!store.has_row_policies("admin", &ActiveRoleSet::All, "default", "t"));
        assert_eq!(
            store.row_policy_decision(
                "admin",
                &ActiveRoleSet::All,
                "default",
                "t",
                RowPolicyOp::Select,
                RowPolicyPhase::Using,
            ),
            RowPolicyDecision::Bypass
        );

        // Alice (has `analyst`) gets both permissive and restrictive predicates.
        assert!(store.has_row_policies("alice", &ActiveRoleSet::All, "default", "t"));
        assert_eq!(
            store.row_policy_decision(
                "alice",
                &ActiveRoleSet::All,
                "default",
                "t",
                RowPolicyOp::Select,
                RowPolicyPhase::Using,
            ),
            RowPolicyDecision::Filter {
                permissive: vec!["tenant_id = 1".into()],
                restrictive: vec!["deleted = 0".into()],
            }
        );

        // WITH CHECK falls back to USING for p_tenant and uses explicit WITH CHECK for r_active.
        assert_eq!(
            store.row_policy_decision(
                "alice",
                &ActiveRoleSet::All,
                "default",
                "t",
                RowPolicyOp::Insert,
                RowPolicyPhase::WithCheck,
            ),
            RowPolicyDecision::Filter {
                permissive: vec!["tenant_id = 1".into()],
                restrictive: vec!["deleted = 0 AND valid = 1".into()],
            }
        );

        // With SET ROLE NONE, alice loses `analyst`, so no permissive policy applies -> DenyAll.
        assert_eq!(
            store.row_policy_decision(
                "alice",
                &ActiveRoleSet::None,
                "default",
                "t",
                RowPolicyOp::Select,
                RowPolicyPhase::Using,
            ),
            RowPolicyDecision::DenyAll
        );

        // Carol matches restrictive policy only -> fail-closed DenyAll.
        assert_eq!(
            store.row_policy_decision(
                "carol",
                &ActiveRoleSet::All,
                "default",
                "t",
                RowPolicyOp::Select,
                RowPolicyPhase::Using,
            ),
            RowPolicyDecision::DenyAll
        );

        // SHOW CREATE round-trips through SQL parser.
        let ddl = store
            .snapshot()
            .format_show_create_row_policy("default", "t", "r_active")
            .unwrap();
        assert!(parse(&ddl).is_ok(), "ddl={ddl}");

        // Alter & rename & drop.
        store
            .apply_mutation(&AccessMutation::AlterRowPolicy {
                key: RowPolicyKey {
                    database: "default".into(),
                    table: "t".into(),
                    name: "p_tenant".into(),
                },
                if_exists: false,
                rename_to: Some("p_tenant_v2".into()),
                mode: None,
                command: None,
                using_expr: Some(Some("tenant_id = 2".into())),
                with_check_expr: None,
                subjects: None,
            })
            .unwrap();
        assert_eq!(
            store
                .snapshot()
                .format_show_create_row_policy("default", "t", "p_tenant")
                .unwrap_err()
                .error_code(),
            ErrorCode::UnknownRowPolicy
        );
        store
            .apply_mutation(&AccessMutation::DropRowPolicy {
                key: RowPolicyKey {
                    database: "default".into(),
                    table: "t".into(),
                    name: "p_tenant_v2".into(),
                },
                if_exists: false,
            })
            .unwrap();
        assert_eq!(
            store
                .apply_mutation(&AccessMutation::DropRowPolicy {
                    key: RowPolicyKey {
                        database: "default".into(),
                        table: "t".into(),
                        name: "missing".into(),
                    },
                    if_exists: false,
                })
                .unwrap_err()
                .error_code(),
            ErrorCode::UnknownRowPolicy
        );
    }

    #[test]
    fn settings_profile_inheritance_cycles_bounds_and_effective_merge() {
        let store = setup_store_with_users();

        // Contradictory min > max rejected.
        assert_eq!(
            store
                .apply_mutation(&AccessMutation::CreateSettingsProfile {
                    record: SettingsProfileRecord {
                        name: "bad".into(),
                        settings: vec![ProfileSettingEntry {
                            name: "max_workers".into(),
                            value: None,
                            min: Some(ProfileSettingValue::UInt64(8)),
                            max: Some(ProfileSettingValue::UInt64(4)),
                            writability: None,
                        }],
                        inherit: Vec::new(),
                        subjects: SubjectFilter::default(),
                    },
                    if_not_exists: false,
                })
                .unwrap_err()
                .error_code(),
            ErrorCode::SettingConstraintViolation
        );

        // Zero (unlimited) on max_* when MAX > 0 is rejected.
        assert_eq!(
            store
                .apply_mutation(&AccessMutation::CreateSettingsProfile {
                    record: SettingsProfileRecord {
                        name: "bad_zero".into(),
                        settings: vec![ProfileSettingEntry {
                            name: "max_read_rows".into(),
                            value: Some(ProfileSettingValue::UInt64(0)),
                            min: None,
                            max: Some(ProfileSettingValue::UInt64(10_000)),
                            writability: None,
                        }],
                        inherit: Vec::new(),
                        subjects: SubjectFilter::default(),
                    },
                    if_not_exists: false,
                })
                .unwrap_err()
                .error_code(),
            ErrorCode::SettingConstraintViolation
        );

        // Create parent -> child hierarchy.
        store
            .apply_mutation(&AccessMutation::CreateSettingsProfile {
                record: SettingsProfileRecord {
                    name: "base".into(),
                    settings: vec![
                        ProfileSettingEntry {
                            name: "max_workers".into(),
                            value: Some(ProfileSettingValue::UInt64(4)),
                            min: Some(ProfileSettingValue::UInt64(1)),
                            max: Some(ProfileSettingValue::UInt64(8)),
                            writability: None,
                        },
                        ProfileSettingEntry {
                            name: "max_query_time".into(),
                            value: Some(ProfileSettingValue::UInt64(60)),
                            min: None,
                            max: Some(ProfileSettingValue::UInt64(120)),
                            writability: Some(SettingWritability::Readonly),
                        },
                    ],
                    inherit: Vec::new(),
                    subjects: SubjectFilter::default(),
                },
                if_not_exists: false,
            })
            .unwrap();

        store
            .apply_mutation(&AccessMutation::CreateSettingsProfile {
                record: SettingsProfileRecord {
                    name: "analyst_prof".into(),
                    settings: vec![
                        ProfileSettingEntry {
                            name: "max_workers".into(),
                            value: Some(ProfileSettingValue::UInt64(2)),
                            min: None,
                            max: Some(ProfileSettingValue::UInt64(4)),
                            writability: None,
                        },
                        ProfileSettingEntry {
                            name: "max_query_time".into(),
                            value: None,
                            min: None,
                            max: None,
                            // Attempting to mark WRITABLE does not weaken parent's READONLY.
                            writability: Some(SettingWritability::Writable),
                        },
                    ],
                    inherit: vec!["base".into()],
                    subjects: SubjectFilter {
                        apply_to_all: false,
                        roles_and_users: BTreeSet::from(["analyst".to_owned()]),
                        except: BTreeSet::new(),
                    },
                },
                if_not_exists: false,
            })
            .unwrap();

        // Cycle check: base INHERIT analyst_prof must fail with SettingsProfileCycle.
        assert_eq!(
            store
                .apply_mutation(&AccessMutation::AlterSettingsProfile {
                    name: "base".into(),
                    if_exists: false,
                    rename_to: None,
                    settings: None,
                    inherit: Some(vec!["analyst_prof".into()]),
                    subjects: None,
                })
                .unwrap_err()
                .error_code(),
            ErrorCode::SettingsProfileCycle
        );

        // Dropping `base` while `analyst_prof` inherits it fails with DependentObjectsExist.
        assert_eq!(
            store
                .apply_mutation(&AccessMutation::DropSettingsProfile {
                    name: "base".into(),
                    if_exists: false,
                })
                .unwrap_err()
                .error_code(),
            ErrorCode::DependentObjectsExist
        );

        // Effective profile for alice (has analyst): child overrides default, tightens max, preserves readonly.
        let eff = store.effective_profile("alice", &ActiveRoleSet::All);
        let mw = eff.rules.get("max_workers").unwrap();
        assert_eq!(mw.default_value, Some(ProfileSettingValue::UInt64(2)));
        assert_eq!(mw.min, Some(ProfileSettingValue::UInt64(1)));
        assert_eq!(mw.max, Some(ProfileSettingValue::UInt64(4)));
        assert!(!mw.readonly);
        assert!(
            mw.validate_change("max_workers", &ProfileSettingValue::UInt64(4))
                .is_ok()
        );
        assert_eq!(
            mw.validate_change("max_workers", &ProfileSettingValue::UInt64(5))
                .unwrap_err()
                .error_code(),
            ErrorCode::SettingConstraintViolation
        );
        assert_eq!(
            mw.validate_change("max_workers", &ProfileSettingValue::UInt64(0))
                .unwrap_err()
                .error_code(),
            ErrorCode::SettingConstraintViolation
        );

        let qt = eff.rules.get("max_query_time").unwrap();
        assert!(qt.readonly);
        assert_eq!(
            qt.validate_change("max_query_time", &ProfileSettingValue::UInt64(30))
                .unwrap_err()
                .error_code(),
            ErrorCode::SettingConstraintViolation
        );

        // Admin gets empty effective profile.
        assert!(
            store
                .effective_profile("admin", &ActiveRoleSet::All)
                .is_empty()
        );

        // Renaming parent updates child's inherit list.
        store
            .apply_mutation(&AccessMutation::AlterSettingsProfile {
                name: "base".into(),
                if_exists: false,
                rename_to: Some("base_v2".into()),
                settings: None,
                inherit: None,
                subjects: None,
            })
            .unwrap();
        assert_eq!(
            store
                .snapshot()
                .settings_profiles
                .get("analyst_prof")
                .unwrap()
                .inherit,
            vec!["base_v2".to_owned()]
        );

        let ddl = store
            .snapshot()
            .format_show_create_settings_profile("analyst_prof")
            .unwrap();
        assert!(parse(&ddl).is_ok(), "ddl={ddl}");
    }

    #[test]
    fn quota_crud_cascades_authorization_and_persistence() {
        let files = Arc::new(MemFiles::new());
        let hash = hash_password("pw-persist").unwrap();

        {
            let store = AccessStore::open(Arc::clone(&files) as Arc<dyn FileStore>).unwrap();
            store
                .apply_mutation(&AccessMutation::CreateUser {
                    name: "admin".into(),
                    if_not_exists: false,
                    password_hash: Some(hash.clone()),
                    is_admin: true,
                    is_enabled: true,
                    valid_until_ms: None,
                })
                .unwrap();
            store
                .apply_mutation(&AccessMutation::CreateUser {
                    name: "alice".into(),
                    if_not_exists: false,
                    password_hash: Some(hash),
                    is_admin: false,
                    is_enabled: true,
                    valid_until_ms: None,
                })
                .unwrap();
            store
                .apply_mutation(&AccessMutation::CreateRole {
                    name: "api".into(),
                    if_not_exists: false,
                })
                .unwrap();
            store
                .apply_mutation(&AccessMutation::GrantRoles {
                    roles: vec!["api".into()],
                    grantees: vec!["alice".into()],
                    with_admin_option: false,
                })
                .unwrap();

            // Duplicate interval durations are rejected.
            assert_eq!(
                store
                    .apply_mutation(&AccessMutation::CreateQuota {
                        record: QuotaRecord {
                            name: "dup_q".into(),
                            key_type: QuotaKeyType::UserName,
                            intervals: vec![
                                QuotaInterval {
                                    duration_secs: 3600,
                                    randomized: false,
                                    mode: QuotaIntervalMode::TrackingOnly,
                                },
                                QuotaInterval {
                                    duration_secs: 3600,
                                    randomized: true,
                                    mode: QuotaIntervalMode::NoLimits,
                                },
                            ],
                            subjects: SubjectFilter::default(),
                            generation: 0,
                        },
                        if_not_exists: false,
                    })
                    .unwrap_err()
                    .error_code(),
                ErrorCode::InvalidAccessOperation
            );

            let quota_mut = AccessMutation::CreateQuota {
                record: QuotaRecord {
                    name: "api_q".into(),
                    key_type: QuotaKeyType::UserName,
                    intervals: vec![QuotaInterval {
                        duration_secs: 3600,
                        randomized: false,
                        mode: QuotaIntervalMode::Limited(QuotaLimits {
                            max_queries: Some(100),
                            max_errors: Some(10),
                            max_result_rows: Some(50_000),
                            max_read_rows: Some(1_000_000),
                            max_execution_time_ms: Some(15_500),
                        }),
                    }],
                    subjects: SubjectFilter {
                        apply_to_all: false,
                        roles_and_users: BTreeSet::from(["api".to_owned(), "alice".to_owned()]),
                        except: BTreeSet::new(),
                    },
                    generation: 0,
                },
                if_not_exists: false,
            };

            // Non-admin without ACCESS cannot create quotas.
            assert_eq!(
                store
                    .authorize_mutation("alice", &ActiveRoleSet::All, &quota_mut)
                    .unwrap_err()
                    .error_code(),
                ErrorCode::AccessDenied
            );
            assert!(
                store
                    .authorize_mutation("admin", &ActiveRoleSet::All, &quota_mut)
                    .is_ok()
            );

            store.apply_mutation(&quota_mut).unwrap();
            assert_eq!(store.matching_quotas("alice", &ActiveRoleSet::All).len(), 1);
            assert!(
                store
                    .matching_quotas("admin", &ActiveRoleSet::All)
                    .is_empty()
            );

            // Renaming role `api` -> `api_v2` cascades into quota subjects.
            store
                .apply_mutation(&AccessMutation::AlterRole {
                    name: "api".into(),
                    rename_to: "api_v2".into(),
                })
                .unwrap();
            assert!(
                store
                    .snapshot()
                    .quotas
                    .get("api_q")
                    .unwrap()
                    .subjects
                    .roles_and_users
                    .contains("api_v2")
            );

            // Dropping user `alice` removes `alice` from quota subjects.
            store
                .apply_mutation(&AccessMutation::DropUser {
                    name: "alice".into(),
                    if_exists: false,
                    acting_user: Some("admin".into()),
                })
                .unwrap();
            assert!(
                !store
                    .snapshot()
                    .quotas
                    .get("api_q")
                    .unwrap()
                    .subjects
                    .roles_and_users
                    .contains("alice")
            );

            let ddl = store.snapshot().format_show_create_quota("api_q").unwrap();
            assert!(parse(&ddl).is_ok(), "ddl={ddl}");
        }

        // Reopen from MemFiles and confirm Wave 2 records persisted cleanly.
        let reopened = AccessStore::open(files as Arc<dyn FileStore>).unwrap();
        let q = reopened.snapshot().quotas.get("api_q").unwrap().clone();
        assert_eq!(q.key_type, QuotaKeyType::UserName);
        assert_eq!(q.intervals.len(), 1);
        assert!(q.subjects.roles_and_users.contains("api_v2"));
    }

    #[test]
    fn wave1_json_without_wave2_fields_deserializes_with_defaults() {
        let wave1_json = r#"{"version":4,"users":{},"roles":{},"grants":[],"role_grants":[]}"#;
        let state: SqlAccessState = serde_json::from_str(wave1_json).unwrap();
        assert_eq!(state.version, 4);
        assert!(state.row_policies.is_empty());
        assert!(state.settings_profiles.is_empty());
        assert!(state.quotas.is_empty());
    }

    #[test]
    fn dropping_sole_subject_clears_dangling_except_entries() {
        let store = setup_store_with_users();
        let targeted = SubjectFilter {
            apply_to_all: false,
            roles_and_users: BTreeSet::from(["analyst".to_owned()]),
            except: BTreeSet::from(["bob".to_owned()]),
        };

        store
            .apply_mutation(&AccessMutation::CreateRowPolicy {
                record: RowPolicyRecord {
                    name: "p_ex".into(),
                    database: "default".into(),
                    table: "t".into(),
                    mode: RowPolicyMode::Permissive,
                    command: RowPolicyCommand::Select,
                    using_expr: Some("id > 0".into()),
                    with_check_expr: None,
                    subjects: targeted.clone(),
                },
                if_not_exists: false,
            })
            .unwrap();
        store
            .apply_mutation(&AccessMutation::CreateSettingsProfile {
                record: SettingsProfileRecord {
                    name: "sp_ex".into(),
                    settings: vec![ProfileSettingEntry {
                        name: "max_workers".into(),
                        value: Some(ProfileSettingValue::UInt64(2)),
                        min: None,
                        max: None,
                        writability: None,
                    }],
                    inherit: Vec::new(),
                    subjects: targeted.clone(),
                },
                if_not_exists: false,
            })
            .unwrap();
        store
            .apply_mutation(&AccessMutation::CreateQuota {
                record: QuotaRecord {
                    name: "q_ex".into(),
                    key_type: QuotaKeyType::UserName,
                    intervals: vec![QuotaInterval {
                        duration_secs: 60,
                        randomized: false,
                        mode: QuotaIntervalMode::TrackingOnly,
                    }],
                    subjects: targeted,
                    generation: 0,
                },
                if_not_exists: false,
            })
            .unwrap();

        // Dropping the only included role must not leave an empty target set with a stale EXCEPT.
        store
            .apply_mutation(&AccessMutation::DropRole {
                name: "analyst".into(),
                if_exists: false,
            })
            .unwrap();

        let snap = store.snapshot();
        let p_key = RowPolicyKey {
            database: "default".into(),
            table: "t".into(),
            name: "p_ex".into(),
        };
        assert_eq!(
            snap.row_policies.get(&p_key).unwrap().subjects,
            SubjectFilter::default()
        );
        assert_eq!(
            snap.settings_profiles.get("sp_ex").unwrap().subjects,
            SubjectFilter::default()
        );
        assert_eq!(
            snap.quotas.get("q_ex").unwrap().subjects,
            SubjectFilter::default()
        );
    }
}
