/*! Canonical SQL formatting for Wave 1 RBAC statements. */

use coordinator_types::GrantObjectKind;

use crate::ast_rbac::{
    AlterRoleStmt, AlterUserStmt, CreateRoleStmt, CreateUserStmt, DropRoleStmt, DropUserStmt,
    GrantPrivilegeSpec, GrantStmt, GrantTargetSpec, PasswordSpec, RevokeStmt, SetRoleStmt,
    UserTarget, ValidUntilAction,
};
use crate::format::{Layout, Writer, quote_identifier, quote_string};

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
}
