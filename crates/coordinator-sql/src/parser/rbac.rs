/*!
 * Parser for Wave 1 SQL RBAC statements:
 * `CREATE/ALTER/DROP USER`, `CREATE/ALTER/DROP ROLE`, `GRANT`, `REVOKE`, and `SET ROLE`.
 *
 * All RBAC words remain context-sensitive (never added to reserved keywords) so existing
 * tables, columns, and aliases named `user`, `role`, `password`, `hash`, `valid`, `until`,
 * `enable`, `disable`, `grant`, `revoke`, `grants`, `option`, `access`, `admin`, `none`,
 * or `current_user` keep parsing cleanly as ordinary identifiers.
 */

use coordinator_types::{Error, ErrorCode, GrantObjectKind, Privilege, Result};

use crate::ast_rbac::{
    AlterRoleStmt, AlterUserStmt, CreateRoleStmt, CreateUserStmt, DropRoleStmt, DropUserStmt,
    GrantPrivilegeSpec, GrantStmt, GrantTargetSpec, PasswordSpec, RevokeStmt, SetRoleStmt,
    UserTarget, ValidUntilAction,
};
use crate::ast_stmt::Statement;
use crate::keyword::Keyword;
use crate::parser::Parser;
use crate::token::TokenKind;

/** One item parsed from a `GRANT`/`REVOKE` leading list before `ON` vs `TO`/`FROM` disambiguation. */
struct GrantListItem {
    text: String,
    pos: usize,
    is_quoted: bool,
    valid_ident: bool,
}

impl Parser<'_> {
    /**
     * Whether token `pos + off` is an unquoted identifier or keyword equal
     * (ASCII case-insensitively) to `word`, without mutating highlight marks.
     */
    fn peek_ident_eq(&self, off: usize, word: &str) -> bool {
        let idx = (self.pos + off).min(self.tokens.len() - 1);
        matches!(
            self.tokens[idx].kind,
            TokenKind::Ident | TokenKind::Keyword(_)
        ) && self.tokens[idx].text(self.src).eq_ignore_ascii_case(word)
    }

    /** Parse an unqualified user or role identifier, rejecting `db.name` qualification. */
    fn parse_unqualified_access_ident(&mut self, entity: &str) -> Result<String> {
        let name = self.parse_ident()?;
        if self.check(&TokenKind::Dot) {
            return self.error(&format!("{entity} names cannot be qualified"));
        }
        Ok(name)
    }

    /** Parse `<name | CURRENT_USER>` in `ALTER USER` and `SHOW GRANTS FOR`. */
    pub(crate) fn parse_user_target(&mut self) -> Result<UserTarget> {
        if self.at_ident_eq("current_user") {
            self.bump();
            return Ok(UserTarget::CurrentUser);
        }
        Ok(UserTarget::Named(
            self.parse_unqualified_access_ident("User")?,
        ))
    }

    /** Parse `WITH PASSWORD '<pw>' | WITH PASSWORD HASH '<phc>'`, cursor on `WITH`. */
    fn parse_with_password(&mut self) -> Result<PasswordSpec> {
        self.expect_kw(Keyword::With)?;
        if !self.at_ident_eq("password") {
            return self.error("expected PASSWORD after WITH");
        }
        self.bump();
        if self.at_ident_eq("hash") {
            self.bump();
            let TokenKind::Str(hash) = self.kind().clone() else {
                return self.error("expected a string literal after PASSWORD HASH");
            };
            self.bump();
            Ok(PasswordSpec::Hash(hash))
        } else {
            let TokenKind::Str(password) = self.kind().clone() else {
                return self.error("expected a string literal after PASSWORD");
            };
            self.bump();
            Ok(PasswordSpec::Plaintext(password))
        }
    }

    /**
     * `CREATE USER [IF NOT EXISTS] <name> [WITH PASSWORD ...] [VALID UNTIL ...] [ENABLE | DISABLE] [ADMIN]`,
     * cursor on `USER`.
     */
    pub(crate) fn parse_create_user(&mut self) -> Result<Statement> {
        self.mark_keyword(self.pos);
        self.bump(); // USER
        let if_not_exists = self.parse_if_not_exists()?;
        let name = self.parse_unqualified_access_ident("User")?;

        let mut password: Option<PasswordSpec> = None;
        let mut valid_until: Option<String> = None;
        let mut is_enabled: Option<bool> = None;
        let mut is_admin: Option<bool> = None;

        loop {
            if self.check_kw(Keyword::With) {
                if password.is_some() {
                    return self.error("duplicate WITH PASSWORD clause in CREATE USER");
                }
                password = Some(self.parse_with_password()?);
            } else if self.at_ident_eq("valid") {
                if valid_until.is_some() {
                    return self.error("duplicate VALID UNTIL clause in CREATE USER");
                }
                self.bump();
                if !self.at_ident_eq("until") {
                    return self.error("expected UNTIL after VALID");
                }
                self.bump();
                let TokenKind::Str(ts) = self.kind().clone() else {
                    return self.error("expected a timestamp string literal after VALID UNTIL");
                };
                self.bump();
                valid_until = Some(ts);
            } else if self.at_ident_eq("enable") {
                if is_enabled.is_some() {
                    return self.error("duplicate ENABLE/DISABLE clause in CREATE USER");
                }
                self.bump();
                is_enabled = Some(true);
            } else if self.at_ident_eq("disable") {
                if is_enabled.is_some() {
                    return self.error("duplicate ENABLE/DISABLE clause in CREATE USER");
                }
                self.bump();
                is_enabled = Some(false);
            } else if self.at_ident_eq("admin") {
                if is_admin.is_some() {
                    return self.error("duplicate ADMIN clause in CREATE USER");
                }
                self.bump();
                is_admin = Some(true);
            } else {
                break;
            }
        }

        Ok(Statement::CreateUser(Box::new(CreateUserStmt {
            if_not_exists,
            name,
            password,
            valid_until,
            is_enabled: is_enabled.unwrap_or(true),
            is_admin: is_admin.unwrap_or(false),
        })))
    }

    /**
     * `ALTER USER <name | CURRENT_USER> [WITH PASSWORD ...] [VALID UNTIL <ts> | NONE] [ENABLE | DISABLE] [ADMIN | NOADMIN] [RENAME TO <new>]`,
     * cursor on `USER`.
     */
    pub(crate) fn parse_alter_user(&mut self) -> Result<Statement> {
        self.mark_keyword(self.pos);
        self.bump(); // USER
        let target = self.parse_user_target()?;

        let mut password: Option<PasswordSpec> = None;
        let mut valid_until: Option<ValidUntilAction> = None;
        let mut is_enabled: Option<bool> = None;
        let mut is_admin: Option<bool> = None;
        let mut rename_to: Option<String> = None;

        loop {
            if self.check_kw(Keyword::With) {
                if password.is_some() {
                    return self.error("duplicate WITH PASSWORD clause in ALTER USER");
                }
                password = Some(self.parse_with_password()?);
            } else if self.at_ident_eq("valid") {
                if valid_until.is_some() {
                    return self.error("duplicate VALID UNTIL clause in ALTER USER");
                }
                self.bump();
                if !self.at_ident_eq("until") {
                    return self.error("expected UNTIL after VALID");
                }
                self.bump();
                if self.at_ident_eq("none") {
                    self.bump();
                    valid_until = Some(ValidUntilAction::Clear);
                } else if let TokenKind::Str(ts) = self.kind().clone() {
                    self.bump();
                    valid_until = Some(ValidUntilAction::Set(ts));
                } else {
                    return self
                        .error("expected a timestamp string literal or NONE after VALID UNTIL");
                }
            } else if self.at_ident_eq("enable") {
                if is_enabled.is_some() {
                    return self.error("duplicate ENABLE/DISABLE clause in ALTER USER");
                }
                self.bump();
                is_enabled = Some(true);
            } else if self.at_ident_eq("disable") {
                if is_enabled.is_some() {
                    return self.error("duplicate ENABLE/DISABLE clause in ALTER USER");
                }
                self.bump();
                is_enabled = Some(false);
            } else if self.at_ident_eq("admin") {
                if is_admin.is_some() {
                    return self.error("duplicate ADMIN/NOADMIN clause in ALTER USER");
                }
                self.bump();
                is_admin = Some(true);
            } else if self.at_ident_eq("noadmin") {
                if is_admin.is_some() {
                    return self.error("duplicate ADMIN/NOADMIN clause in ALTER USER");
                }
                self.bump();
                is_admin = Some(false);
            } else if self.eat_kw(Keyword::Rename) {
                if rename_to.is_some() {
                    return self.error("duplicate RENAME TO clause in ALTER USER");
                }
                self.expect_kw(Keyword::To)?;
                rename_to = Some(self.parse_unqualified_access_ident("User")?);
            } else {
                break;
            }
        }

        if password.is_none()
            && valid_until.is_none()
            && is_enabled.is_none()
            && is_admin.is_none()
            && rename_to.is_none()
        {
            return self.error("ALTER USER requires at least one action");
        }

        Ok(Statement::AlterUser(Box::new(AlterUserStmt {
            target,
            password,
            valid_until,
            is_enabled,
            is_admin,
            rename_to,
        })))
    }

    /** `DROP USER [IF EXISTS] <name>`, cursor on `USER`. */
    pub(crate) fn parse_drop_user(&mut self) -> Result<Statement> {
        self.mark_keyword(self.pos);
        self.bump(); // USER
        let if_exists = self.parse_alter_if_exists()?;
        let name = self.parse_unqualified_access_ident("User")?;
        Ok(Statement::DropUser(DropUserStmt { if_exists, name }))
    }

    /** `CREATE ROLE [IF NOT EXISTS] <name>`, cursor on `ROLE`. */
    pub(crate) fn parse_create_role(&mut self) -> Result<Statement> {
        self.mark_keyword(self.pos);
        self.bump(); // ROLE
        let if_not_exists = self.parse_if_not_exists()?;
        let name = self.parse_unqualified_access_ident("Role")?;
        Ok(Statement::CreateRole(CreateRoleStmt {
            if_not_exists,
            name,
        }))
    }

    /** `ALTER ROLE <name> RENAME TO <new_name>`, cursor on `ROLE`. */
    pub(crate) fn parse_alter_role(&mut self) -> Result<Statement> {
        self.mark_keyword(self.pos);
        self.bump(); // ROLE
        let name = self.parse_unqualified_access_ident("Role")?;
        self.expect_kw(Keyword::Rename)?;
        self.expect_kw(Keyword::To)?;
        let rename_to = self.parse_unqualified_access_ident("Role")?;
        Ok(Statement::AlterRole(AlterRoleStmt { name, rename_to }))
    }

    /** `DROP ROLE [IF EXISTS] <name>`, cursor on `ROLE`. */
    pub(crate) fn parse_drop_role(&mut self) -> Result<Statement> {
        self.mark_keyword(self.pos);
        self.bump(); // ROLE
        let if_exists = self.parse_alter_if_exists()?;
        let name = self.parse_unqualified_access_ident("Role")?;
        Ok(Statement::DropRole(DropRoleStmt { if_exists, name }))
    }

    /**
     * Parse one comma-separated list of privilege or role names, detecting Wave 2
     * column-level privilege syntax (`SELECT (col1, col2)`) and rejecting it with
     * `UNSUPPORTED_FEATURE`.
     */
    fn parse_grant_item_list(&mut self) -> Result<Vec<GrantListItem>> {
        let mut items = Vec::new();
        loop {
            let pos = self.pos;
            let item = match &self.tokens[pos].kind {
                TokenKind::Ident => GrantListItem {
                    text: self.tokens[pos].text(self.src).to_string(),
                    pos,
                    is_quoted: false,
                    valid_ident: true,
                },
                TokenKind::QuotedIdent { value, .. } => GrantListItem {
                    text: value.clone(),
                    pos,
                    is_quoted: true,
                    valid_ident: true,
                },
                TokenKind::Keyword(kw) => GrantListItem {
                    text: self.tokens[pos].text(self.src).to_string(),
                    pos,
                    is_quoted: false,
                    valid_ident: kw.can_be_identifier(),
                },
                _ => return self.error("expected a privilege or role name"),
            };
            self.bump();
            if self.check(&TokenKind::LParen) {
                return Err(Error::new(
                    ErrorCode::UnsupportedFeature,
                    "Column-level privileges are not supported",
                ));
            }
            items.push(item);
            if !self.eat(&TokenKind::Comma) {
                break;
            }
        }
        Ok(items)
    }

    /** Convert a parsed item list into typed [`Privilege`] values. */
    fn items_to_privileges(&self, items: Vec<GrantListItem>) -> Result<Vec<Privilege>> {
        let mut out = Vec::with_capacity(items.len());
        for item in items {
            if item.is_quoted {
                return self.error_at(item.pos, &format!("unknown privilege '{}'", item.text));
            }
            let Some(priv_) = Privilege::from_name(&item.text) else {
                return self.error_at(item.pos, &format!("unknown privilege '{}'", item.text));
            };
            out.push(priv_);
        }
        Ok(out)
    }

    /** Convert a parsed item list into role names, enforcing ordinary identifier rules. */
    fn items_to_role_names(&self, items: Vec<GrantListItem>) -> Result<Vec<String>> {
        let mut out = Vec::with_capacity(items.len());
        for item in items {
            if !item.valid_ident {
                return self.error_at(item.pos, "expected a role name");
            }
            out.push(item.text);
        }
        Ok(out)
    }

    /** Parse `<[TABLE] (*.* | db.* | db.tbl) | DICTIONARY ... | PROCEDURE ...>`. */
    fn parse_grant_target(&mut self) -> Result<GrantTargetSpec> {
        let object_kind =
            if self.at_ident_eq("dictionary") && !matches!(self.kind_at(1), TokenKind::Dot) {
                self.bump();
                GrantObjectKind::Dictionary
            } else if self.at_ident_eq("procedure") && !matches!(self.kind_at(1), TokenKind::Dot) {
                self.bump();
                GrantObjectKind::Procedure
            } else if self.check_kw(Keyword::Table) && !matches!(self.kind_at(1), TokenKind::Dot) {
                self.bump();
                GrantObjectKind::Table
            } else {
                GrantObjectKind::Table
            };

        if self.eat(&TokenKind::Star) {
            self.expect(&TokenKind::Dot, "'.'")?;
            self.expect(&TokenKind::Star, "'*'")?;
            return Ok(GrantTargetSpec {
                object_kind,
                database: None,
                object: None,
            });
        }

        let db = self.parse_ident()?;
        self.expect(&TokenKind::Dot, "'.'")?;
        let object = if self.eat(&TokenKind::Star) {
            None
        } else {
            Some(self.parse_ident()?)
        };
        Ok(GrantTargetSpec {
            object_kind,
            database: Some(db),
            object,
        })
    }

    /** Parse a non-empty comma-separated list of grantee names (users or roles). */
    fn parse_grantee_list(&mut self) -> Result<Vec<String>> {
        let mut grantees = Vec::new();
        loop {
            grantees.push(self.parse_unqualified_access_ident("Grantee")?);
            if !self.eat(&TokenKind::Comma) {
                break;
            }
        }
        Ok(grantees)
    }

    /**
     * `GRANT <priv_list | ALL [PRIVILEGES]> ON <target> TO <grantees> [WITH GRANT OPTION]`
     * or `GRANT <role_list> TO <grantees> [WITH ADMIN OPTION]`, cursor on `GRANT`.
     */
    pub(crate) fn parse_grant(&mut self) -> Result<Statement> {
        self.mark_keyword(self.pos);
        self.bump(); // GRANT

        if self.eat_kw(Keyword::All) {
            if self.at_ident_eq("privileges") {
                self.bump();
            }
            self.expect_kw(Keyword::On)?;
            let target = self.parse_grant_target()?;
            self.expect_kw(Keyword::To)?;
            let grantees = self.parse_grantee_list()?;
            let with_grant_option = self.parse_optional_with_option("grant")?;
            return Ok(Statement::Grant(Box::new(GrantStmt::Privileges {
                privileges: GrantPrivilegeSpec::All,
                target,
                grantees,
                with_grant_option,
            })));
        }

        let items = self.parse_grant_item_list()?;
        if self.eat_kw(Keyword::On) {
            let privileges = self.items_to_privileges(items)?;
            let target = self.parse_grant_target()?;
            self.expect_kw(Keyword::To)?;
            let grantees = self.parse_grantee_list()?;
            let with_grant_option = self.parse_optional_with_option("grant")?;
            Ok(Statement::Grant(Box::new(GrantStmt::Privileges {
                privileges: GrantPrivilegeSpec::List(privileges),
                target,
                grantees,
                with_grant_option,
            })))
        } else if self.eat_kw(Keyword::To) {
            let roles = self.items_to_role_names(items)?;
            let grantees = self.parse_grantee_list()?;
            let with_admin_option = self.parse_optional_with_option("admin")?;
            Ok(Statement::Grant(Box::new(GrantStmt::Roles {
                roles,
                grantees,
                with_admin_option,
            })))
        } else {
            self.error("expected ON or TO in GRANT statement")
        }
    }

    /** Parse optional `WITH <kind> OPTION` (`kind` is `"grant"` or `"admin"`). */
    fn parse_optional_with_option(&mut self, kind: &str) -> Result<bool> {
        if !self.eat_kw(Keyword::With) {
            return Ok(false);
        }
        if !self.at_ident_eq(kind) {
            return self.error(&format!(
                "expected {} after WITH",
                kind.to_ascii_uppercase()
            ));
        }
        self.bump();
        if !self.at_ident_eq("option") {
            return self.error(&format!(
                "expected OPTION after {}",
                kind.to_ascii_uppercase()
            ));
        }
        self.bump();
        Ok(true)
    }

    /**
     * `REVOKE [GRANT OPTION FOR] <priv_list | ALL [PRIVILEGES]> ON <target> FROM <grantees>`
     * or `REVOKE [ADMIN OPTION FOR] <role_list> FROM <grantees>`, cursor on `REVOKE`.
     */
    pub(crate) fn parse_revoke(&mut self) -> Result<Statement> {
        self.mark_keyword(self.pos);
        self.bump(); // REVOKE

        // `REVOKE GRANT OPTION FOR <privileges> ON <target> FROM <grantees>`
        if self.peek_ident_eq(0, "grant")
            && self.peek_ident_eq(1, "option")
            && self.kw_at(2) == Some(Keyword::For)
        {
            self.mark_keyword(self.pos);
            self.bump();
            self.mark_keyword(self.pos);
            self.bump();
            self.expect_kw(Keyword::For)?;
            let privileges = if self.eat_kw(Keyword::All) {
                if self.at_ident_eq("privileges") {
                    self.bump();
                }
                GrantPrivilegeSpec::All
            } else {
                let items = self.parse_grant_item_list()?;
                GrantPrivilegeSpec::List(self.items_to_privileges(items)?)
            };
            self.expect_kw(Keyword::On)?;
            let target = self.parse_grant_target()?;
            self.expect_kw(Keyword::From)?;
            let grantees = self.parse_grantee_list()?;
            return Ok(Statement::Revoke(Box::new(RevokeStmt::Privileges {
                grant_option_only: true,
                privileges,
                target,
                grantees,
            })));
        }

        // `REVOKE ADMIN OPTION FOR <roles> FROM <grantees>`
        if self.peek_ident_eq(0, "admin")
            && self.peek_ident_eq(1, "option")
            && self.kw_at(2) == Some(Keyword::For)
        {
            self.mark_keyword(self.pos);
            self.bump();
            self.mark_keyword(self.pos);
            self.bump();
            self.expect_kw(Keyword::For)?;
            let items = self.parse_grant_item_list()?;
            let roles = self.items_to_role_names(items)?;
            self.expect_kw(Keyword::From)?;
            let grantees = self.parse_grantee_list()?;
            return Ok(Statement::Revoke(Box::new(RevokeStmt::Roles {
                admin_option_only: true,
                roles,
                grantees,
            })));
        }

        if self.eat_kw(Keyword::All) {
            if self.at_ident_eq("privileges") {
                self.bump();
            }
            self.expect_kw(Keyword::On)?;
            let target = self.parse_grant_target()?;
            self.expect_kw(Keyword::From)?;
            let grantees = self.parse_grantee_list()?;
            return Ok(Statement::Revoke(Box::new(RevokeStmt::Privileges {
                grant_option_only: false,
                privileges: GrantPrivilegeSpec::All,
                target,
                grantees,
            })));
        }

        let items = self.parse_grant_item_list()?;
        if self.eat_kw(Keyword::On) {
            let privileges = self.items_to_privileges(items)?;
            let target = self.parse_grant_target()?;
            self.expect_kw(Keyword::From)?;
            let grantees = self.parse_grantee_list()?;
            Ok(Statement::Revoke(Box::new(RevokeStmt::Privileges {
                grant_option_only: false,
                privileges: GrantPrivilegeSpec::List(privileges),
                target,
                grantees,
            })))
        } else if self.eat_kw(Keyword::From) {
            let roles = self.items_to_role_names(items)?;
            let grantees = self.parse_grantee_list()?;
            Ok(Statement::Revoke(Box::new(RevokeStmt::Roles {
                admin_option_only: false,
                roles,
                grantees,
            })))
        } else {
            self.error("expected ON or FROM in REVOKE statement")
        }
    }

    /** `SET ROLE { ALL | DEFAULT | NONE | <role1>, ... }`, cursor on `ROLE`. */
    pub(crate) fn parse_set_role(&mut self) -> Result<Statement> {
        self.mark_keyword(self.pos);
        self.bump(); // ROLE
        if self.eat_kw(Keyword::All) {
            return Ok(Statement::SetRole(SetRoleStmt::All));
        }
        if self.eat_kw(Keyword::Default) {
            return Ok(Statement::SetRole(SetRoleStmt::Default));
        }
        if self.peek_ident_eq(0, "none") && !matches!(self.kind_at(1), TokenKind::Comma) {
            self.mark_keyword(self.pos);
            self.bump();
            return Ok(Statement::SetRole(SetRoleStmt::None));
        }
        let mut roles = Vec::new();
        loop {
            roles.push(self.parse_unqualified_access_ident("Role")?);
            if !self.eat(&TokenKind::Comma) {
                break;
            }
        }
        Ok(Statement::SetRole(SetRoleStmt::Roles(roles)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Layout, ObjectKind, format_statement, parse};

    #[test]
    fn parses_and_formats_user_and_role_ddl() {
        let cases = [
            (
                "CREATE USER IF NOT EXISTS alice WITH PASSWORD 's3cr3t' VALID UNTIL '2030-01-01 00:00:00' DISABLE ADMIN",
                "CREATE USER IF NOT EXISTS alice WITH PASSWORD 's3cr3t' VALID UNTIL '2030-01-01 00:00:00' DISABLE ADMIN",
            ),
            (
                "CREATE USER bob WITH PASSWORD HASH '$argon2id$v=19$m=19456,t=2,p=1$abc$def'",
                "CREATE USER bob WITH PASSWORD HASH '$argon2id$v=19$m=19456,t=2,p=1$abc$def'",
            ),
            (
                "ALTER USER CURRENT_USER WITH PASSWORD 'newpw'",
                "ALTER USER CURRENT_USER WITH PASSWORD 'newpw'",
            ),
            (
                "ALTER USER alice VALID UNTIL NONE ENABLE NOADMIN RENAME TO alice2",
                "ALTER USER alice VALID UNTIL NONE ENABLE NOADMIN RENAME TO alice2",
            ),
            ("DROP USER IF EXISTS alice2", "DROP USER IF EXISTS alice2"),
            (
                "CREATE ROLE IF NOT EXISTS analyst",
                "CREATE ROLE IF NOT EXISTS analyst",
            ),
            (
                "ALTER ROLE analyst RENAME TO senior_analyst",
                "ALTER ROLE analyst RENAME TO senior_analyst",
            ),
            (
                "DROP ROLE IF EXISTS senior_analyst",
                "DROP ROLE IF EXISTS senior_analyst",
            ),
        ];

        for (sql, expected) in cases {
            let ast = parse(sql).unwrap_or_else(|e| panic!("failed to parse `{sql}`: {e}"));
            assert_eq!(ast.statements.len(), 1);
            let formatted = format_statement(&ast.statements[0], Layout::OneLine).unwrap();
            assert_eq!(formatted, expected, "sql={sql}");
            let reparsed = parse(&formatted).unwrap();
            assert_eq!(reparsed.statements[0], ast.statements[0], "roundtrip={sql}");
        }
    }

    #[test]
    fn parses_and_formats_grant_revoke_set_role_and_show() {
        let cases = [
            (
                "GRANT ALL PRIVILEGES ON *.* TO ops WITH GRANT OPTION",
                "GRANT ALL PRIVILEGES ON *.* TO ops WITH GRANT OPTION",
            ),
            (
                "GRANT SELECT, INSERT, ALTER ON analytics.events TO analyst, reporting",
                "GRANT SELECT, INSERT, ALTER ON analytics.events TO analyst, reporting",
            ),
            (
                "GRANT SELECT ON DICTIONARY analytics.* TO analyst",
                "GRANT SELECT ON DICTIONARY analytics.* TO analyst",
            ),
            (
                "GRANT EXECUTE ON PROCEDURE analytics.sp_calc TO analyst WITH GRANT OPTION",
                "GRANT EXECUTE ON PROCEDURE analytics.sp_calc TO analyst WITH GRANT OPTION",
            ),
            (
                "GRANT analyst, viewer TO alice WITH ADMIN OPTION",
                "GRANT analyst, viewer TO alice WITH ADMIN OPTION",
            ),
            (
                "REVOKE GRANT OPTION FOR SELECT ON analytics.events FROM analyst",
                "REVOKE GRANT OPTION FOR SELECT ON analytics.events FROM analyst",
            ),
            (
                "REVOKE ALL ON *.* FROM ops",
                "REVOKE ALL PRIVILEGES ON *.* FROM ops",
            ),
            (
                "REVOKE ADMIN OPTION FOR analyst FROM alice",
                "REVOKE ADMIN OPTION FOR analyst FROM alice",
            ),
            (
                "REVOKE analyst, viewer FROM alice",
                "REVOKE analyst, viewer FROM alice",
            ),
            ("SET ROLE ALL", "SET ROLE ALL"),
            ("SET ROLE DEFAULT", "SET ROLE DEFAULT"),
            ("SET ROLE NONE", "SET ROLE NONE"),
            ("SET ROLE analyst, viewer", "SET ROLE analyst, viewer"),
            ("SHOW USERS", "SHOW USERS"),
            ("SHOW ROLES", "SHOW ROLES"),
            ("SHOW GRANTS", "SHOW GRANTS"),
            (
                "SHOW GRANTS FOR CURRENT_USER",
                "SHOW GRANTS FOR CURRENT_USER",
            ),
            ("SHOW GRANTS FOR alice", "SHOW GRANTS FOR alice"),
        ];

        for (sql, expected) in cases {
            let ast = parse(sql).unwrap_or_else(|e| panic!("failed to parse `{sql}`: {e}"));
            assert_eq!(ast.statements.len(), 1);
            let formatted = format_statement(&ast.statements[0], Layout::OneLine).unwrap();
            assert_eq!(formatted, expected, "sql={sql}");
            let reparsed = parse(&formatted).unwrap();
            assert_eq!(reparsed.statements[0], ast.statements[0], "roundtrip={sql}");
        }

        let show_user = parse("SHOW CREATE USER alice").unwrap();
        assert!(matches!(
            &show_user.statements[0],
            Statement::ShowCreate(obj) if obj.kind == ObjectKind::User && obj.name.name == "alice"
        ));
        let show_role = parse("SHOW CREATE ROLE analyst").unwrap();
        assert!(matches!(
            &show_role.statements[0],
            Statement::ShowCreate(obj) if obj.kind == ObjectKind::Role && obj.name.name == "analyst"
        ));
    }

    #[test]
    fn rejects_column_level_privileges_as_unsupported_feature() {
        let err = parse("GRANT SELECT (id, name) ON db.t TO alice").unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::UnsupportedFeature);
        let err = parse("REVOKE SELECT (id) ON db.t FROM alice").unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::UnsupportedFeature);
    }

    #[test]
    fn new_rbac_words_remain_valid_unquoted_identifiers() {
        let sql = "SELECT user, users, role, roles, password, hash, valid, until, enable, disable, grants, grant, revoke, option, access, admin, noadmin, privileges, none, current_user FROM user";
        let ast = parse(sql).unwrap();
        assert!(matches!(ast.statements[0], Statement::Select(_)));

        let create_tbl = parse(
            "CREATE TABLE role (user String, password String, grant UInt8, revoke UInt8, admin Bool)",
        )
        .unwrap();
        assert!(matches!(
            create_tbl.statements[0],
            Statement::CreateTable(_)
        ));

        // `SET role = 1` continues to parse as a session setting, not SET ROLE.
        let set_setting = parse("SET role = 1").unwrap();
        assert!(matches!(set_setting.statements[0], Statement::Set(_)));

        // Role named `admin` can be revoked without triggering `ADMIN OPTION FOR`.
        let revoke_admin_role = parse("REVOKE admin FROM alice").unwrap();
        assert!(matches!(
            revoke_admin_role.statements[0],
            Statement::Revoke(ref r) if matches!(r.as_ref(), RevokeStmt::Roles { admin_option_only: false, roles, .. } if roles == &["admin"])
        ));

        // Context-sensitive RBAC words work safely as table, column, and alias names in DDL/DML/SELECT.
        let ddl = parse(
            "CREATE TABLE access (user String, role String, password String, grant Int64, option Int64, access Int64) ENGINE = MemoryStore",
        )
        .unwrap();
        assert!(matches!(ddl.statements[0], Statement::CreateTable(_)));

        let query = parse(
            "SELECT user AS role, password AS grant, option AS access FROM access WHERE user = 'u' AND role = 'r' ORDER BY option, grant",
        )
        .unwrap();
        assert!(matches!(query.statements[0], Statement::Select(_)));
    }

    #[test]
    fn parses_all_privileges_targets_and_redacts_password_spec_debug() {
        let all_privs = "GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, DROP, ALTER, OPTIMIZE, EXECUTE, BACKUP, RESTORE, SYSTEM, ACCESS ON *.* TO super_role WITH GRANT OPTION";
        let ast = parse(all_privs).unwrap();
        let formatted = format_statement(&ast.statements[0], Layout::OneLine).unwrap();
        assert_eq!(formatted, all_privs);
        assert_eq!(parse(&formatted).unwrap().statements[0], ast.statements[0]);

        for (sql, expected) in [
            ("GRANT SELECT ON TABLE *.* TO r", "GRANT SELECT ON *.* TO r"),
            (
                "GRANT SELECT ON TABLE analytics.* TO r",
                "GRANT SELECT ON analytics.* TO r",
            ),
            (
                "GRANT SELECT ON TABLE analytics.events TO r",
                "GRANT SELECT ON analytics.events TO r",
            ),
            (
                "GRANT SELECT, CREATE, DROP ON DICTIONARY *.* TO r",
                "GRANT SELECT, CREATE, DROP ON DICTIONARY *.* TO r",
            ),
            (
                "GRANT SELECT ON DICTIONARY analytics.d_users TO r",
                "GRANT SELECT ON DICTIONARY analytics.d_users TO r",
            ),
            (
                "GRANT EXECUTE, CREATE, DROP ON PROCEDURE *.* TO r",
                "GRANT EXECUTE, CREATE, DROP ON PROCEDURE *.* TO r",
            ),
            (
                "GRANT EXECUTE ON PROCEDURE analytics.* TO r",
                "GRANT EXECUTE ON PROCEDURE analytics.* TO r",
            ),
            (
                "REVOKE GRANT OPTION FOR ALL PRIVILEGES ON DICTIONARY analytics.d_users FROM r",
                "REVOKE GRANT OPTION FOR ALL PRIVILEGES ON DICTIONARY analytics.d_users FROM r",
            ),
            (
                "REVOKE EXECUTE ON PROCEDURE analytics.sp_calc FROM r",
                "REVOKE EXECUTE ON PROCEDURE analytics.sp_calc FROM r",
            ),
        ] {
            let parsed = parse(sql).unwrap_or_else(|e| panic!("parse `{sql}`: {e}"));
            let out = format_statement(&parsed.statements[0], Layout::OneLine).unwrap();
            assert_eq!(out, expected, "sql={sql}");
            assert_eq!(parse(&out).unwrap().statements[0], parsed.statements[0]);
        }

        // PasswordSpec Debug must NEVER expose plaintext passwords or hashes.
        let plain_dbg = format!("{:?}", PasswordSpec::Plaintext("top-secret-pw".into()));
        assert!(!plain_dbg.contains("top-secret-pw"), "{plain_dbg}");
        assert!(plain_dbg.contains("***"), "{plain_dbg}");
        let hash_dbg = format!(
            "{:?}",
            PasswordSpec::Hash("$argon2id$v=19$m=19456,t=2,p=1$salt$digest".into())
        );
        assert!(!hash_dbg.contains("digest"), "{hash_dbg}");
        assert!(hash_dbg.contains("***"), "{hash_dbg}");
    }

    #[test]
    fn rejects_invalid_rbac_syntax_and_qualified_entity_names() {
        assert_eq!(
            parse("ALTER USER alice").unwrap_err().error_code(),
            ErrorCode::IncompleteInput
        );
        for bad_sql in [
            "ALTER USER alice;",
            "CREATE USER default.alice WITH PASSWORD 'pw'",
            "CREATE ROLE default.analyst",
            "DROP USER default.alice",
            "GRANT UNKNOWN_PRIV ON *.* TO alice",
            "CREATE USER alice WITH PASSWORD 'a' WITH PASSWORD 'b'",
            "ALTER USER alice ENABLE DISABLE",
            "ALTER USER alice ADMIN NOADMIN",
        ] {
            let err = parse(bad_sql).unwrap_err();
            assert_eq!(
                err.error_code(),
                ErrorCode::SyntaxError,
                "sql={bad_sql}: {err}"
            );
        }
    }
}
