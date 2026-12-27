/*! Canonical SQL formatting for Wave 1 and Wave 2 RBAC statements. */

use coordinator_types::GrantObjectKind;

use crate::ast_rbac::{
    AlterQuotaStmt, AlterRoleStmt, AlterRowPolicyStmt, AlterSettingsProfileStmt, AlterUserStmt,
    CreateQuotaStmt, CreateRoleStmt, CreateRowPolicyStmt, CreateSettingsProfileStmt,
    CreateUserStmt, DropQuotaStmt, DropRoleStmt, DropRowPolicyStmt, DropSettingsProfileStmt,
    DropUserStmt, GrantPrivilegeSpec, GrantStmt, GrantTargetSpec, PasswordSpec, ProfileSettingSpec,
    QuotaIntervalModeSpec, QuotaIntervalSpec, RevokeStmt, RowPolicyExprUpdate, SetRoleStmt,
    SubjectListSpec, SubjectUpdateSpec, UserTarget, ValidUntilAction,
};
use crate::ast_stmt::QualifiedName;
use crate::format::{Layout, Writer, format_number, quote_identifier, quote_string};

/** Format a [`CreateUserStmt`] into canonical SQL text. */
pub fn format_create_user(stmt: &CreateUserStmt, layout: Layout) -> String {
    let mut w = Writer::new(layout);
    w.create_user_stmt(stmt);
    w.finish()
}

/** Format an [`AlterUserStmt`] into canonical SQL text. */
pub fn format_alter_user(stmt: &AlterUserStmt, layout: Layout) -> String {
    let mut w = Writer::new(layout);
    w.alter_user_stmt(stmt);
    w.finish()
}

/** Format a [`DropUserStmt`] into canonical SQL text. */
pub fn format_drop_user(stmt: &DropUserStmt, layout: Layout) -> String {
    let mut w = Writer::new(layout);
    w.drop_user_stmt(stmt);
    w.finish()
}

/** Format a [`CreateRoleStmt`] into canonical SQL text. */
pub fn format_create_role(stmt: &CreateRoleStmt, layout: Layout) -> String {
    let mut w = Writer::new(layout);
    w.create_role_stmt(stmt);
    w.finish()
}

/** Format an [`AlterRoleStmt`] into canonical SQL text. */
pub fn format_alter_role(stmt: &AlterRoleStmt, layout: Layout) -> String {
    let mut w = Writer::new(layout);
    w.alter_role_stmt(stmt);
    w.finish()
}

/** Format a [`DropRoleStmt`] into canonical SQL text. */
pub fn format_drop_role(stmt: &DropRoleStmt, layout: Layout) -> String {
    let mut w = Writer::new(layout);
    w.drop_role_stmt(stmt);
    w.finish()
}

/** Format a [`GrantStmt`] into canonical SQL text. */
pub fn format_grant(stmt: &GrantStmt, layout: Layout) -> String {
    let mut w = Writer::new(layout);
    w.grant_stmt(stmt);
    w.finish()
}

/** Format a [`RevokeStmt`] into canonical SQL text. */
pub fn format_revoke(stmt: &RevokeStmt, layout: Layout) -> String {
    let mut w = Writer::new(layout);
    w.revoke_stmt(stmt);
    w.finish()
}

/** Format a [`SetRoleStmt`] into canonical SQL text. */
pub fn format_set_role(stmt: &SetRoleStmt, layout: Layout) -> String {
    let mut w = Writer::new(layout);
    w.set_role_stmt(stmt);
    w.finish()
}

/** Format a [`CreateRowPolicyStmt`] into canonical SQL text. */
pub fn format_create_row_policy(stmt: &CreateRowPolicyStmt, layout: Layout) -> String {
    let mut w = Writer::new(layout);
    w.create_row_policy_stmt(stmt);
    w.finish()
}

/** Format an [`AlterRowPolicyStmt`] into canonical SQL text. */
pub fn format_alter_row_policy(stmt: &AlterRowPolicyStmt, layout: Layout) -> String {
    let mut w = Writer::new(layout);
    w.alter_row_policy_stmt(stmt);
    w.finish()
}

/** Format a [`DropRowPolicyStmt`] into canonical SQL text. */
pub fn format_drop_row_policy(stmt: &DropRowPolicyStmt, layout: Layout) -> String {
    let mut w = Writer::new(layout);
    w.drop_row_policy_stmt(stmt);
    w.finish()
}

/** Format a [`CreateSettingsProfileStmt`] into canonical SQL text. */
pub fn format_create_settings_profile(stmt: &CreateSettingsProfileStmt, layout: Layout) -> String {
    let mut w = Writer::new(layout);
    w.create_settings_profile_stmt(stmt);
    w.finish()
}

/** Format an [`AlterSettingsProfileStmt`] into canonical SQL text. */
pub fn format_alter_settings_profile(stmt: &AlterSettingsProfileStmt, layout: Layout) -> String {
    let mut w = Writer::new(layout);
    w.alter_settings_profile_stmt(stmt);
    w.finish()
}

/** Format a [`DropSettingsProfileStmt`] into canonical SQL text. */
pub fn format_drop_settings_profile(stmt: &DropSettingsProfileStmt, layout: Layout) -> String {
    let mut w = Writer::new(layout);
    w.drop_settings_profile_stmt(stmt);
    w.finish()
}

/** Format a [`CreateQuotaStmt`] into canonical SQL text. */
pub fn format_create_quota(stmt: &CreateQuotaStmt, layout: Layout) -> String {
    let mut w = Writer::new(layout);
    w.create_quota_stmt(stmt);
    w.finish()
}

/** Format an [`AlterQuotaStmt`] into canonical SQL text. */
pub fn format_alter_quota(stmt: &AlterQuotaStmt, layout: Layout) -> String {
    let mut w = Writer::new(layout);
    w.alter_quota_stmt(stmt);
    w.finish()
}

/** Format a [`DropQuotaStmt`] into canonical SQL text. */
pub fn format_drop_quota(stmt: &DropQuotaStmt, layout: Layout) -> String {
    let mut w = Writer::new(layout);
    w.drop_quota_stmt(stmt);
    w.finish()
}

impl Writer {
    fn password_spec(&mut self, spec: &PasswordSpec) {
        match spec {
            PasswordSpec::Plaintext(pw) => {
                self.push(" WITH PASSWORD ");
                self.push(&quote_string(pw.as_bytes()));
            }
            PasswordSpec::Hash(hash) => {
                self.push(" WITH PASSWORD HASH ");
                self.push(&quote_string(hash.as_bytes()));
            }
        }
    }

    fn user_target(&mut self, target: &UserTarget) {
        match target {
            UserTarget::Named(name) => self.push(&quote_identifier(name)),
            UserTarget::CurrentUser => self.push("CURRENT_USER"),
        }
    }

    fn grant_privileges(&mut self, spec: &GrantPrivilegeSpec) {
        match spec {
            GrantPrivilegeSpec::All => self.push("ALL PRIVILEGES"),
            GrantPrivilegeSpec::List(list) => {
                for (i, priv_) in list.iter().enumerate() {
                    if i > 0 {
                        self.push(", ");
                    }
                    self.push(priv_.as_str());
                }
            }
        }
    }

    fn grant_target(&mut self, target: &GrantTargetSpec) {
        match target.object_kind {
            GrantObjectKind::Table => {}
            GrantObjectKind::Dictionary => self.push("DICTIONARY "),
            GrantObjectKind::Procedure => self.push("PROCEDURE "),
        }
        match (&target.database, &target.object) {
            (None, _) => self.push("*.*"),
            (Some(db), None) => {
                self.push(&quote_identifier(db));
                self.push(".*");
            }
            (Some(db), Some(obj)) => {
                self.push(&quote_identifier(db));
                self.push(".");
                self.push(&quote_identifier(obj));
            }
        }
    }

    fn ident_csv(&mut self, names: &[String]) {
        for (i, name) in names.iter().enumerate() {
            if i > 0 {
                self.push(", ");
            }
            self.push(&quote_identifier(name));
        }
    }

    pub(super) fn create_user_stmt(&mut self, stmt: &CreateUserStmt) {
        self.push("CREATE USER ");
        if stmt.if_not_exists {
            self.push("IF NOT EXISTS ");
        }
        self.push(&quote_identifier(&stmt.name));
        if let Some(pw) = &stmt.password {
            self.password_spec(pw);
        }
        if let Some(ts) = &stmt.valid_until {
            self.push(" VALID UNTIL ");
            self.push(&quote_string(ts.as_bytes()));
        }
        if !stmt.is_enabled {
            self.push(" DISABLE");
        }
        if stmt.is_admin {
            self.push(" ADMIN");
        }
    }

    pub(super) fn alter_user_stmt(&mut self, stmt: &AlterUserStmt) {
        self.push("ALTER USER ");
        self.user_target(&stmt.target);
        if let Some(pw) = &stmt.password {
            self.password_spec(pw);
        }
        if let Some(vu) = &stmt.valid_until {
            match vu {
                ValidUntilAction::Set(ts) => {
                    self.push(" VALID UNTIL ");
                    self.push(&quote_string(ts.as_bytes()));
                }
                ValidUntilAction::Clear => self.push(" VALID UNTIL NONE"),
            }
        }
        if let Some(enabled) = stmt.is_enabled {
            self.push(if enabled { " ENABLE" } else { " DISABLE" });
        }
        if let Some(admin) = stmt.is_admin {
            self.push(if admin { " ADMIN" } else { " NOADMIN" });
        }
        if let Some(rename_to) = &stmt.rename_to {
            self.push(" RENAME TO ");
            self.push(&quote_identifier(rename_to));
        }
    }

    pub(super) fn drop_user_stmt(&mut self, stmt: &DropUserStmt) {
        self.push("DROP USER ");
        if stmt.if_exists {
            self.push("IF EXISTS ");
        }
        self.push(&quote_identifier(&stmt.name));
    }

    pub(super) fn create_role_stmt(&mut self, stmt: &CreateRoleStmt) {
        self.push("CREATE ROLE ");
        if stmt.if_not_exists {
            self.push("IF NOT EXISTS ");
        }
        self.push(&quote_identifier(&stmt.name));
    }

    pub(super) fn alter_role_stmt(&mut self, stmt: &AlterRoleStmt) {
        self.push("ALTER ROLE ");
        self.push(&quote_identifier(&stmt.name));
        self.push(" RENAME TO ");
        self.push(&quote_identifier(&stmt.rename_to));
    }

    pub(super) fn drop_role_stmt(&mut self, stmt: &DropRoleStmt) {
        self.push("DROP ROLE ");
        if stmt.if_exists {
            self.push("IF EXISTS ");
        }
        self.push(&quote_identifier(&stmt.name));
    }

    pub(super) fn grant_stmt(&mut self, stmt: &GrantStmt) {
        self.push("GRANT ");
        match stmt {
            GrantStmt::Privileges {
                privileges,
                target,
                grantees,
                with_grant_option,
            } => {
                self.grant_privileges(privileges);
                self.push(" ON ");
                self.grant_target(target);
                self.push(" TO ");
                self.ident_csv(grantees);
                if *with_grant_option {
                    self.push(" WITH GRANT OPTION");
                }
            }
            GrantStmt::Roles {
                roles,
                grantees,
                with_admin_option,
            } => {
                self.ident_csv(roles);
                self.push(" TO ");
                self.ident_csv(grantees);
                if *with_admin_option {
                    self.push(" WITH ADMIN OPTION");
                }
            }
        }
    }

    pub(super) fn revoke_stmt(&mut self, stmt: &RevokeStmt) {
        self.push("REVOKE ");
        match stmt {
            RevokeStmt::Privileges {
                grant_option_only,
                privileges,
                target,
                grantees,
            } => {
                if *grant_option_only {
                    self.push("GRANT OPTION FOR ");
                }
                self.grant_privileges(privileges);
                self.push(" ON ");
                self.grant_target(target);
                self.push(" FROM ");
                self.ident_csv(grantees);
            }
            RevokeStmt::Roles {
                admin_option_only,
                roles,
                grantees,
            } => {
                if *admin_option_only {
                    self.push("ADMIN OPTION FOR ");
                }
                self.ident_csv(roles);
                self.push(" FROM ");
                self.ident_csv(grantees);
            }
        }
    }

    pub(super) fn set_role_stmt(&mut self, stmt: &SetRoleStmt) {
        self.push("SET ROLE ");
        match stmt {
            SetRoleStmt::All => self.push("ALL"),
            SetRoleStmt::Default => self.push("DEFAULT"),
            SetRoleStmt::None => self.push("NONE"),
            SetRoleStmt::Roles(roles) => self.ident_csv(roles),
        }
    }

    pub(super) fn show_grants_stmt(&mut self, target: Option<&UserTarget>) {
        self.push("SHOW GRANTS");
        if let Some(target) = target {
            self.push(" FOR ");
            self.user_target(target);
        }
    }

    fn subject_list(&mut self, subjects: &SubjectListSpec, emit_none_when_empty: bool) {
        if subjects.is_empty() {
            if emit_none_when_empty {
                self.push(" TO NONE");
            }
            return;
        }
        self.push(" TO ");
        if subjects.apply_to_all {
            self.push("ALL");
        } else {
            self.ident_csv(&subjects.roles_and_users);
        }
        if !subjects.except.is_empty() {
            self.push(" EXCEPT ");
            self.ident_csv(&subjects.except);
        }
    }

    fn subject_update(&mut self, update: &SubjectUpdateSpec) {
        match update {
            SubjectUpdateSpec::Set(spec) => self.subject_list(spec, true),
            SubjectUpdateSpec::Clear => self.push(" TO NONE"),
        }
    }

    pub(super) fn create_row_policy_stmt(&mut self, stmt: &CreateRowPolicyStmt) {
        self.push("CREATE ROW POLICY ");
        if stmt.if_not_exists {
            self.push("IF NOT EXISTS ");
        }
        self.push(&quote_identifier(&stmt.name));
        self.push(" ON ");
        self.qualified(stmt.table.schema.as_deref(), &stmt.table.name);
        self.push(" AS ");
        self.push(stmt.mode.as_str());
        self.push(" FOR ");
        self.push(stmt.command.as_str());
        if let Some(expr) = &stmt.using_expr {
            self.push(" USING (");
            self.expr(expr, false);
            self.push(")");
        }
        if let Some(expr) = &stmt.with_check_expr {
            self.push(" WITH CHECK (");
            self.expr(expr, false);
            self.push(")");
        }
        self.subject_list(&stmt.subjects, true);
    }

    pub(super) fn alter_row_policy_stmt(&mut self, stmt: &AlterRowPolicyStmt) {
        self.push("ALTER ROW POLICY ");
        if stmt.if_exists {
            self.push("IF EXISTS ");
        }
        self.push(&quote_identifier(&stmt.name));
        self.push(" ON ");
        self.qualified(stmt.table.schema.as_deref(), &stmt.table.name);
        if let Some(rename_to) = &stmt.rename_to {
            self.push(" RENAME TO ");
            self.push(&quote_identifier(rename_to));
        }
        if let Some(mode) = stmt.mode {
            self.push(" AS ");
            self.push(mode.as_str());
        }
        if let Some(command) = stmt.command {
            self.push(" FOR ");
            self.push(command.as_str());
        }
        if let Some(using_expr) = &stmt.using_expr {
            match using_expr {
                RowPolicyExprUpdate::Set(expr) => {
                    self.push(" USING (");
                    self.expr(expr, false);
                    self.push(")");
                }
                RowPolicyExprUpdate::Clear => self.push(" USING NONE"),
            }
        }
        if let Some(with_check_expr) = &stmt.with_check_expr {
            match with_check_expr {
                RowPolicyExprUpdate::Set(expr) => {
                    self.push(" WITH CHECK (");
                    self.expr(expr, false);
                    self.push(")");
                }
                RowPolicyExprUpdate::Clear => self.push(" WITH CHECK NONE"),
            }
        }
        if let Some(subjects) = &stmt.subjects {
            self.subject_update(subjects);
        }
    }

    pub(super) fn drop_row_policy_stmt(&mut self, stmt: &DropRowPolicyStmt) {
        self.push("DROP ROW POLICY ");
        if stmt.if_exists {
            self.push("IF EXISTS ");
        }
        self.push(&quote_identifier(&stmt.name));
        self.push(" ON ");
        self.qualified(stmt.table.schema.as_deref(), &stmt.table.name);
    }

    pub(super) fn show_row_policies_stmt(&mut self, target: Option<&QualifiedName>) {
        self.push("SHOW ROW POLICIES");
        if let Some(target) = target {
            self.push(" ON ");
            self.qualified(target.schema.as_deref(), &target.name);
        }
    }

    pub(super) fn show_create_row_policy_stmt(&mut self, name: &str, target: &QualifiedName) {
        self.push("SHOW CREATE ROW POLICY ");
        self.push(&quote_identifier(name));
        self.push(" ON ");
        self.qualified(target.schema.as_deref(), &target.name);
    }

    fn profile_setting_items(&mut self, items: &[ProfileSettingSpec]) {
        for (i, item) in items.iter().enumerate() {
            if i > 0 {
                self.push(", ");
            }
            self.push(&quote_identifier(&item.name));
            if let Some(val) = &item.value {
                self.push(" = ");
                self.literal(val);
            }
            if let Some(min) = &item.min {
                self.push(" MIN ");
                self.literal(min);
            }
            if let Some(max) = &item.max {
                self.push(" MAX ");
                self.literal(max);
            }
            if let Some(w) = item.writability {
                self.push(" ");
                self.push(w.as_str());
            }
        }
    }

    pub(super) fn create_settings_profile_stmt(&mut self, stmt: &CreateSettingsProfileStmt) {
        self.push("CREATE SETTINGS PROFILE ");
        if stmt.if_not_exists {
            self.push("IF NOT EXISTS ");
        }
        self.push(&quote_identifier(&stmt.name));
        if !stmt.settings.is_empty() {
            self.push(" SETTINGS ");
            self.profile_setting_items(&stmt.settings);
        }
        if !stmt.inherit.is_empty() {
            self.push(" INHERIT ");
            self.ident_csv(&stmt.inherit);
        }
        self.subject_list(&stmt.subjects, false);
    }

    pub(super) fn alter_settings_profile_stmt(&mut self, stmt: &AlterSettingsProfileStmt) {
        self.push("ALTER SETTINGS PROFILE ");
        if stmt.if_exists {
            self.push("IF EXISTS ");
        }
        self.push(&quote_identifier(&stmt.name));
        if let Some(rename_to) = &stmt.rename_to {
            self.push(" RENAME TO ");
            self.push(&quote_identifier(rename_to));
        }
        if let Some(settings) = &stmt.settings {
            if settings.is_empty() {
                self.push(" SETTINGS NONE");
            } else {
                self.push(" SETTINGS ");
                self.profile_setting_items(settings);
            }
        }
        if let Some(inherit) = &stmt.inherit {
            if inherit.is_empty() {
                self.push(" INHERIT NONE");
            } else {
                self.push(" INHERIT ");
                self.ident_csv(inherit);
            }
        }
        if let Some(subjects) = &stmt.subjects {
            self.subject_update(subjects);
        }
    }

    pub(super) fn drop_settings_profile_stmt(&mut self, stmt: &DropSettingsProfileStmt) {
        self.push("DROP SETTINGS PROFILE ");
        if stmt.if_exists {
            self.push("IF EXISTS ");
        }
        self.push(&quote_identifier(&stmt.name));
    }

    pub(super) fn show_create_settings_profile_stmt(&mut self, name: &str) {
        self.push("SHOW CREATE SETTINGS PROFILE ");
        self.push(&quote_identifier(name));
    }

    fn quota_intervals(&mut self, intervals: &[QuotaIntervalSpec]) {
        for (i, interval) in intervals.iter().enumerate() {
            if i > 0 {
                self.push(", ");
            } else {
                self.push(" ");
            }
            self.push("FOR ");
            if interval.randomized {
                self.push("RANDOMIZED ");
            }
            self.push("INTERVAL ");
            self.push(&interval.duration.to_string());
            self.push(" ");
            self.push(interval.unit.as_str(interval.duration));
            match &interval.mode {
                QuotaIntervalModeSpec::Max(limits) => {
                    self.push(" MAX ");
                    for (j, lim) in limits.iter().enumerate() {
                        if j > 0 {
                            self.push(", ");
                        }
                        self.push(lim.metric.as_str());
                        self.push(" = ");
                        self.push(&format_number(&lim.value));
                    }
                }
                QuotaIntervalModeSpec::NoLimits => self.push(" NO LIMITS"),
                QuotaIntervalModeSpec::TrackingOnly => self.push(" TRACKING ONLY"),
            }
        }
    }

    pub(super) fn create_quota_stmt(&mut self, stmt: &CreateQuotaStmt) {
        self.push("CREATE QUOTA ");
        if stmt.if_not_exists {
            self.push("IF NOT EXISTS ");
        }
        self.push(&quote_identifier(&stmt.name));
        self.push(" KEYED BY ");
        self.push(stmt.key_type.as_str());
        if !stmt.intervals.is_empty() {
            self.quota_intervals(&stmt.intervals);
        }
        self.subject_list(&stmt.subjects, false);
    }

    pub(super) fn alter_quota_stmt(&mut self, stmt: &AlterQuotaStmt) {
        self.push("ALTER QUOTA ");
        if stmt.if_exists {
            self.push("IF EXISTS ");
        }
        self.push(&quote_identifier(&stmt.name));
        if let Some(rename_to) = &stmt.rename_to {
            self.push(" RENAME TO ");
            self.push(&quote_identifier(rename_to));
        }
        if let Some(key_type) = stmt.key_type {
            self.push(" KEYED BY ");
            self.push(key_type.as_str());
        }
        if let Some(intervals) = &stmt.intervals {
            self.quota_intervals(intervals);
        }
        if let Some(subjects) = &stmt.subjects {
            self.subject_update(subjects);
        }
    }

    pub(super) fn drop_quota_stmt(&mut self, stmt: &DropQuotaStmt) {
        self.push("DROP QUOTA ");
        if stmt.if_exists {
            self.push("IF EXISTS ");
        }
        self.push(&quote_identifier(&stmt.name));
    }

    pub(super) fn show_create_quota_stmt(&mut self, name: &str) {
        self.push("SHOW CREATE QUOTA ");
        self.push(&quote_identifier(name));
    }
}
