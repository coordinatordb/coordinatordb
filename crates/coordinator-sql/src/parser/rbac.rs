/*!
 * Parser for SQL RBAC statements:
 * - Wave 1: `CREATE/ALTER/DROP USER`, `CREATE/ALTER/DROP ROLE`, `GRANT`, `REVOKE`, and `SET ROLE`.
 * - Wave 2: `CREATE/ALTER/DROP ROW POLICY`, `CREATE/ALTER/DROP SETTINGS PROFILE`,
 *   and `CREATE/ALTER/DROP QUOTA`.
 *
 * All RBAC words remain context-sensitive (never added to reserved keywords) so existing
 * tables, columns, and aliases named `user`, `role`, `password`, `hash`, `valid`, `until`,
 * `enable`, `disable`, `grant`, `revoke`, `grants`, `option`, `access`, `admin`, `none`,
 * `current_user`, `policy`, `policies`, `permissive`, `restrictive`, `settings`, `profile`,
 * `profiles`, `inherit`, `min`, `max`, `readonly`, `writable`, `quota`, `quotas`, `keyed`,
 * `user_name`, `client_key`, `randomized`, `limits`, `tracking`, `queries`, `errors`,
 * `result_rows`, `read_rows`, or `execution_time` keep parsing cleanly as ordinary identifiers.
 */

use coordinator_types::{Error, ErrorCode, GrantObjectKind, Privilege, Result};

use crate::ast_expr::{Literal, NumberValue};
use crate::ast_rbac::{
    AlterQuotaStmt, AlterRoleStmt, AlterRowPolicyStmt, AlterSettingsProfileStmt, AlterUserStmt,
    CreateQuotaStmt, CreateRoleStmt, CreateRowPolicyStmt, CreateSettingsProfileStmt,
    CreateUserStmt, DropQuotaStmt, DropRoleStmt, DropRowPolicyStmt, DropSettingsProfileStmt,
    DropUserStmt, GrantPrivilegeSpec, GrantStmt, GrantTargetSpec, PasswordSpec, ProfileSettingSpec,
    QuotaIntervalModeSpec, QuotaIntervalSpec, QuotaIntervalUnitSpec, QuotaKeyTypeSpec,
    QuotaLimitMetricSpec, QuotaLimitSpec, RevokeStmt, RowPolicyCommandSpec, RowPolicyExprUpdate,
    RowPolicyModeSpec, SetRoleStmt, SettingWritabilitySpec, SubjectListSpec, SubjectUpdateSpec,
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
    /** Parse an unqualified access-control object identifier, rejecting `db.name` qualification. */
    pub(crate) fn parse_unqualified_access_ident(&mut self, entity: &str) -> Result<String> {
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

    // --- Wave 2: Shared Subject & Literal Helpers -----------------------------

    /** Parse `{ALL | NONE | <grantee>, ...} [EXCEPT <grantee>, ...]` after `TO`. */
    fn parse_subject_update(&mut self) -> Result<SubjectUpdateSpec> {
        if self.eat_kw(Keyword::All) {
            let except = if self.eat_kw(Keyword::Except) {
                self.parse_grantee_list()?
            } else {
                Vec::new()
            };
            return Ok(SubjectUpdateSpec::Set(SubjectListSpec {
                apply_to_all: true,
                roles_and_users: Vec::new(),
                except,
            }));
        }
        if self.peek_ident_eq(0, "none") && !matches!(self.kind_at(1), TokenKind::Comma) {
            self.mark_keyword(self.pos);
            self.bump();
            if self.check_kw(Keyword::Except) {
                return self.error("EXCEPT cannot be used with TO NONE");
            }
            return Ok(SubjectUpdateSpec::Clear);
        }
        let roles_and_users = self.parse_grantee_list()?;
        let except = if self.eat_kw(Keyword::Except) {
            self.parse_grantee_list()?
        } else {
            Vec::new()
        };
        Ok(SubjectUpdateSpec::Set(SubjectListSpec {
            apply_to_all: false,
            roles_and_users,
            except,
        }))
    }

    /** Parse one literal value used in `SETTINGS PROFILE` (`= <lit>`, `MIN <lit>`, `MAX <lit>`). */
    fn parse_profile_setting_literal(&mut self) -> Result<Literal> {
        let negative = self.eat(&TokenKind::Minus);
        if !negative {
            self.eat(&TokenKind::Plus);
        }
        if let Some(number) = self.take_number(negative) {
            return Ok(Literal::Number(number));
        }
        if negative {
            return self.error("expected a number after sign in profile setting value");
        }
        let value = match self.kind().clone() {
            TokenKind::Str(s) => Literal::Text(s),
            TokenKind::Keyword(Keyword::Null) => Literal::Null,
            _ if self.at_ident_eq("true") => Literal::True,
            _ if self.at_ident_eq("false") => Literal::False,
            _ => return self.error("expected a literal value in SETTINGS PROFILE"),
        };
        self.bump();
        Ok(value)
    }

    // --- Wave 2: Row Policies -------------------------------------------------

    /** Parse `PERMISSIVE | RESTRICTIVE` after `AS`. */
    fn parse_row_policy_mode(&mut self) -> Result<RowPolicyModeSpec> {
        if self.at_ident_eq("permissive") {
            self.bump();
            Ok(RowPolicyModeSpec::Permissive)
        } else if self.at_ident_eq("restrictive") {
            self.bump();
            Ok(RowPolicyModeSpec::Restrictive)
        } else {
            self.error("expected PERMISSIVE or RESTRICTIVE after AS")
        }
    }

    /** Parse `ALL | SELECT | INSERT | UPDATE | DELETE` after `FOR`. */
    fn parse_row_policy_command(&mut self) -> Result<RowPolicyCommandSpec> {
        if self.eat_kw(Keyword::All) {
            Ok(RowPolicyCommandSpec::All)
        } else if self.eat_kw(Keyword::Select) {
            Ok(RowPolicyCommandSpec::Select)
        } else if self.eat_kw(Keyword::Insert) {
            Ok(RowPolicyCommandSpec::Insert)
        } else if self.eat_kw(Keyword::Update) {
            Ok(RowPolicyCommandSpec::Update)
        } else if self.eat_kw(Keyword::Delete) {
            Ok(RowPolicyCommandSpec::Delete)
        } else {
            self.error("expected ALL, SELECT, INSERT, UPDATE, or DELETE after FOR")
        }
    }

    /** Whether token `pos + off` terminates a `ROW POLICY` clause (`USING NONE` / `WITH CHECK NONE`). */
    fn at_row_policy_clause_boundary(&self, off: usize) -> bool {
        matches!(
            self.kind_at(off),
            TokenKind::Eof
                | TokenKind::Semicolon
                | TokenKind::Keyword(
                    Keyword::As
                        | Keyword::For
                        | Keyword::Using
                        | Keyword::With
                        | Keyword::To
                        | Keyword::Rename
                )
        )
    }

    /** Parse `(<expr>) | <expr> | NONE | (NONE)` after `USING` or `WITH CHECK` in `ALTER ROW POLICY`. */
    fn parse_row_policy_expr_update(&mut self) -> Result<RowPolicyExprUpdate> {
        if self.peek_ident_eq(0, "none") && self.at_row_policy_clause_boundary(1) {
            self.mark_keyword(self.pos);
            self.bump();
            return Ok(RowPolicyExprUpdate::Clear);
        }
        if self.check(&TokenKind::LParen)
            && self.peek_ident_eq(1, "none")
            && self.kind_at(2) == &TokenKind::RParen
            && self.at_row_policy_clause_boundary(3)
        {
            self.bump(); // (
            self.mark_keyword(self.pos);
            self.bump(); // NONE
            self.bump(); // )
            return Ok(RowPolicyExprUpdate::Clear);
        }
        Ok(RowPolicyExprUpdate::Set(Box::new(self.parse_expr()?)))
    }

    /**
     * `CREATE ROW POLICY [IF NOT EXISTS] <name> ON [db.]<table> [AS ...] [FOR ...] [USING ...] [WITH CHECK ...] [TO ...]`,
     * cursor on `ROW`.
     */
    pub(crate) fn parse_create_row_policy(&mut self) -> Result<Statement> {
        self.bump(); // ROW
        self.mark_keyword(self.pos);
        self.bump(); // POLICY
        let if_not_exists = self.parse_if_not_exists()?;
        let name = self.parse_unqualified_access_ident("Row policy")?;
        self.expect_kw(Keyword::On)?;
        let table = self.parse_qualified_name()?;

        let mut mode: Option<RowPolicyModeSpec> = None;
        let mut command: Option<RowPolicyCommandSpec> = None;
        let mut using_expr = None;
        let mut with_check_expr = None;
        let mut subjects: Option<SubjectListSpec> = None;

        loop {
            if self.eat_kw(Keyword::As) {
                if mode.is_some() {
                    return self.error("duplicate AS clause in CREATE ROW POLICY");
                }
                mode = Some(self.parse_row_policy_mode()?);
            } else if self.eat_kw(Keyword::For) {
                if command.is_some() {
                    return self.error("duplicate FOR clause in CREATE ROW POLICY");
                }
                command = Some(self.parse_row_policy_command()?);
            } else if self.eat_kw(Keyword::Using) {
                if using_expr.is_some() {
                    return self.error("duplicate USING clause in CREATE ROW POLICY");
                }
                using_expr = Some(self.parse_expr()?);
            } else if self.eat_kw(Keyword::With) {
                self.expect_kw(Keyword::Check)?;
                if with_check_expr.is_some() {
                    return self.error("duplicate WITH CHECK clause in CREATE ROW POLICY");
                }
                with_check_expr = Some(self.parse_expr()?);
            } else if self.eat_kw(Keyword::To) {
                if subjects.is_some() {
                    return self.error("duplicate TO clause in CREATE ROW POLICY");
                }
                subjects = Some(match self.parse_subject_update()? {
                    SubjectUpdateSpec::Set(spec) => spec,
                    SubjectUpdateSpec::Clear => SubjectListSpec::default(),
                });
            } else {
                break;
            }
        }

        Ok(Statement::CreateRowPolicy(Box::new(CreateRowPolicyStmt {
            if_not_exists,
            name,
            table,
            mode: mode.unwrap_or_default(),
            command: command.unwrap_or_default(),
            using_expr,
            with_check_expr,
            subjects: subjects.unwrap_or_else(SubjectListSpec::all),
        })))
    }

    /**
     * `ALTER ROW POLICY [IF EXISTS] <name> ON [db.]<table> <actions...>`, cursor on `ROW`.
     */
    pub(crate) fn parse_alter_row_policy(&mut self) -> Result<Statement> {
        self.bump(); // ROW
        self.mark_keyword(self.pos);
        self.bump(); // POLICY
        let if_exists = self.parse_alter_if_exists()?;
        let name = self.parse_unqualified_access_ident("Row policy")?;
        self.expect_kw(Keyword::On)?;
        let table = self.parse_qualified_name()?;

        let mut rename_to: Option<String> = None;
        let mut mode: Option<RowPolicyModeSpec> = None;
        let mut command: Option<RowPolicyCommandSpec> = None;
        let mut using_expr: Option<RowPolicyExprUpdate> = None;
        let mut with_check_expr: Option<RowPolicyExprUpdate> = None;
        let mut subjects: Option<SubjectUpdateSpec> = None;

        loop {
            if self.eat_kw(Keyword::Rename) {
                if rename_to.is_some() {
                    return self.error("duplicate RENAME TO clause in ALTER ROW POLICY");
                }
                self.expect_kw(Keyword::To)?;
                rename_to = Some(self.parse_unqualified_access_ident("Row policy")?);
            } else if self.eat_kw(Keyword::As) {
                if mode.is_some() {
                    return self.error("duplicate AS clause in ALTER ROW POLICY");
                }
                mode = Some(self.parse_row_policy_mode()?);
            } else if self.eat_kw(Keyword::For) {
                if command.is_some() {
                    return self.error("duplicate FOR clause in ALTER ROW POLICY");
                }
                command = Some(self.parse_row_policy_command()?);
            } else if self.eat_kw(Keyword::Using) {
                if using_expr.is_some() {
                    return self.error("duplicate USING clause in ALTER ROW POLICY");
                }
                using_expr = Some(self.parse_row_policy_expr_update()?);
            } else if self.eat_kw(Keyword::With) {
                self.expect_kw(Keyword::Check)?;
                if with_check_expr.is_some() {
                    return self.error("duplicate WITH CHECK clause in ALTER ROW POLICY");
                }
                with_check_expr = Some(self.parse_row_policy_expr_update()?);
            } else if self.eat_kw(Keyword::To) {
                if subjects.is_some() {
                    return self.error("duplicate TO clause in ALTER ROW POLICY");
                }
                subjects = Some(self.parse_subject_update()?);
            } else {
                break;
            }
        }

        if rename_to.is_none()
            && mode.is_none()
            && command.is_none()
            && using_expr.is_none()
            && with_check_expr.is_none()
            && subjects.is_none()
        {
            return self.error("ALTER ROW POLICY requires at least one action");
        }

        Ok(Statement::AlterRowPolicy(Box::new(AlterRowPolicyStmt {
            if_exists,
            name,
            table,
            rename_to,
            mode,
            command,
            using_expr,
            with_check_expr,
            subjects,
        })))
    }

    /** `DROP ROW POLICY [IF EXISTS] <name> ON [db.]<table>`, cursor on `ROW`. */
    pub(crate) fn parse_drop_row_policy(&mut self) -> Result<Statement> {
        self.bump(); // ROW
        self.mark_keyword(self.pos);
        self.bump(); // POLICY
        let if_exists = self.parse_alter_if_exists()?;
        let name = self.parse_unqualified_access_ident("Row policy")?;
        self.expect_kw(Keyword::On)?;
        let table = self.parse_qualified_name()?;
        Ok(Statement::DropRowPolicy(DropRowPolicyStmt {
            if_exists,
            name,
            table,
        }))
    }

    // --- Wave 2: Settings Profiles --------------------------------------------

    /** Parse `<name> [= <lit>] [MIN <lit>] [MAX <lit>] [READONLY | WRITABLE]`. */
    fn parse_profile_setting_item(&mut self) -> Result<ProfileSettingSpec> {
        let name = self.parse_unqualified_access_ident("Setting")?;
        let mut value: Option<Literal> = None;
        let mut min: Option<Literal> = None;
        let mut max: Option<Literal> = None;
        let mut writability: Option<SettingWritabilitySpec> = None;

        loop {
            if self.eat(&TokenKind::Eq) {
                if value.is_some() {
                    return self.error("duplicate '=' value for profile setting");
                }
                value = Some(self.parse_profile_setting_literal()?);
            } else if self.peek_ident_eq(0, "min") {
                if min.is_some() {
                    return self.error("duplicate MIN bound for profile setting");
                }
                self.mark_keyword(self.pos);
                self.bump();
                min = Some(self.parse_profile_setting_literal()?);
            } else if self.peek_ident_eq(0, "max") {
                if max.is_some() {
                    return self.error("duplicate MAX bound for profile setting");
                }
                self.mark_keyword(self.pos);
                self.bump();
                max = Some(self.parse_profile_setting_literal()?);
            } else if self.peek_ident_eq(0, "readonly") {
                if writability.is_some() {
                    return self.error("duplicate READONLY/WRITABLE modifier for profile setting");
                }
                self.mark_keyword(self.pos);
                self.bump();
                writability = Some(SettingWritabilitySpec::Readonly);
            } else if self.peek_ident_eq(0, "writable") {
                if writability.is_some() {
                    return self.error("duplicate READONLY/WRITABLE modifier for profile setting");
                }
                self.mark_keyword(self.pos);
                self.bump();
                writability = Some(SettingWritabilitySpec::Writable);
            } else {
                break;
            }
        }

        if value.is_none() && min.is_none() && max.is_none() && writability.is_none() {
            return self
                .error("expected '= <value>', MIN, MAX, READONLY, or WRITABLE after setting name");
        }

        Ok(ProfileSettingSpec {
            name,
            value,
            min,
            max,
            writability,
        })
    }

    /** Parse a comma-separated list of profile setting items. */
    fn parse_profile_setting_list(&mut self) -> Result<Vec<ProfileSettingSpec>> {
        let mut items = Vec::new();
        loop {
            items.push(self.parse_profile_setting_item()?);
            if !self.eat(&TokenKind::Comma) {
                break;
            }
        }
        Ok(items)
    }

    /** Parse a comma-separated list of parent profile names after `INHERIT`. */
    fn parse_profile_name_list(&mut self) -> Result<Vec<String>> {
        let mut profiles = Vec::new();
        loop {
            profiles.push(self.parse_unqualified_access_ident("Settings profile")?);
            if !self.eat(&TokenKind::Comma) {
                break;
            }
        }
        Ok(profiles)
    }

    /**
     * `CREATE SETTINGS PROFILE [IF NOT EXISTS] <name> [SETTINGS ...] [INHERIT ...] [TO ...]`,
     * cursor on `SETTINGS`.
     */
    pub(crate) fn parse_create_settings_profile(&mut self) -> Result<Statement> {
        self.mark_keyword(self.pos);
        self.bump(); // SETTINGS
        self.mark_keyword(self.pos);
        self.bump(); // PROFILE
        let if_not_exists = self.parse_if_not_exists()?;
        let name = self.parse_unqualified_access_ident("Settings profile")?;

        let mut settings: Option<Vec<ProfileSettingSpec>> = None;
        let mut inherit: Option<Vec<String>> = None;
        let mut subjects: Option<SubjectListSpec> = None;

        loop {
            if self.peek_ident_eq(0, "settings") {
                if settings.is_some() {
                    return self.error("duplicate SETTINGS clause in CREATE SETTINGS PROFILE");
                }
                self.mark_keyword(self.pos);
                self.bump();
                settings = Some(self.parse_profile_setting_list()?);
            } else if self.peek_ident_eq(0, "inherit") {
                if inherit.is_some() {
                    return self.error("duplicate INHERIT clause in CREATE SETTINGS PROFILE");
                }
                self.mark_keyword(self.pos);
                self.bump();
                inherit = Some(self.parse_profile_name_list()?);
            } else if self.eat_kw(Keyword::To) {
                if subjects.is_some() {
                    return self.error("duplicate TO clause in CREATE SETTINGS PROFILE");
                }
                subjects = Some(match self.parse_subject_update()? {
                    SubjectUpdateSpec::Set(spec) => spec,
                    SubjectUpdateSpec::Clear => SubjectListSpec::default(),
                });
            } else {
                break;
            }
        }

        Ok(Statement::CreateSettingsProfile(Box::new(
            CreateSettingsProfileStmt {
                if_not_exists,
                name,
                settings: settings.unwrap_or_default(),
                inherit: inherit.unwrap_or_default(),
                subjects: subjects.unwrap_or_default(),
            },
        )))
    }

    /**
     * `ALTER SETTINGS PROFILE [IF EXISTS] <name> [RENAME TO ...] [SETTINGS ... | NONE] [INHERIT ... | NONE] [TO ... | NONE]`,
     * cursor on `SETTINGS`.
     */
    pub(crate) fn parse_alter_settings_profile(&mut self) -> Result<Statement> {
        self.mark_keyword(self.pos);
        self.bump(); // SETTINGS
        self.mark_keyword(self.pos);
        self.bump(); // PROFILE
        let if_exists = self.parse_alter_if_exists()?;
        let name = self.parse_unqualified_access_ident("Settings profile")?;

        let mut rename_to: Option<String> = None;
        let mut settings: Option<Vec<ProfileSettingSpec>> = None;
        let mut inherit: Option<Vec<String>> = None;
        let mut subjects: Option<SubjectUpdateSpec> = None;

        loop {
            if self.eat_kw(Keyword::Rename) {
                if rename_to.is_some() {
                    return self.error("duplicate RENAME TO clause in ALTER SETTINGS PROFILE");
                }
                self.expect_kw(Keyword::To)?;
                rename_to = Some(self.parse_unqualified_access_ident("Settings profile")?);
            } else if self.peek_ident_eq(0, "settings") {
                if settings.is_some() {
                    return self.error("duplicate SETTINGS clause in ALTER SETTINGS PROFILE");
                }
                self.mark_keyword(self.pos);
                self.bump();
                let is_settings_none = self.peek_ident_eq(0, "none")
                    && !matches!(self.kind_at(1), TokenKind::Eq)
                    && !self.peek_ident_eq(1, "min")
                    && !self.peek_ident_eq(1, "max")
                    && !self.peek_ident_eq(1, "readonly")
                    && !self.peek_ident_eq(1, "writable");
                if is_settings_none {
                    self.mark_keyword(self.pos);
                    self.bump();
                    settings = Some(Vec::new());
                } else {
                    settings = Some(self.parse_profile_setting_list()?);
                }
            } else if self.peek_ident_eq(0, "inherit") {
                if inherit.is_some() {
                    return self.error("duplicate INHERIT clause in ALTER SETTINGS PROFILE");
                }
                self.mark_keyword(self.pos);
                self.bump();
                if self.peek_ident_eq(0, "none") && !matches!(self.kind_at(1), TokenKind::Comma) {
                    self.mark_keyword(self.pos);
                    self.bump();
                    inherit = Some(Vec::new());
                } else {
                    inherit = Some(self.parse_profile_name_list()?);
                }
            } else if self.eat_kw(Keyword::To) {
                if subjects.is_some() {
                    return self.error("duplicate TO clause in ALTER SETTINGS PROFILE");
                }
                subjects = Some(self.parse_subject_update()?);
            } else {
                break;
            }
        }

        if rename_to.is_none() && settings.is_none() && inherit.is_none() && subjects.is_none() {
            return self.error("ALTER SETTINGS PROFILE requires at least one action");
        }

        Ok(Statement::AlterSettingsProfile(Box::new(
            AlterSettingsProfileStmt {
                if_exists,
                name,
                rename_to,
                settings,
                inherit,
                subjects,
            },
        )))
    }

    /** `DROP SETTINGS PROFILE [IF EXISTS] <name>`, cursor on `SETTINGS`. */
    pub(crate) fn parse_drop_settings_profile(&mut self) -> Result<Statement> {
        self.mark_keyword(self.pos);
        self.bump(); // SETTINGS
        self.mark_keyword(self.pos);
        self.bump(); // PROFILE
        let if_exists = self.parse_alter_if_exists()?;
        let name = self.parse_unqualified_access_ident("Settings profile")?;
        Ok(Statement::DropSettingsProfile(DropSettingsProfileStmt {
            if_exists,
            name,
        }))
    }

    // --- Wave 2: Resource Quotas ----------------------------------------------

    /** Parse `KEYED BY {NONE | USER_NAME | CLIENT_KEY}`, cursor on `KEYED`. */
    fn parse_quota_key_type(&mut self) -> Result<QuotaKeyTypeSpec> {
        self.mark_keyword(self.pos);
        self.bump(); // KEYED
        self.expect_kw(Keyword::By)?;
        if self.at_ident_eq("none") {
            self.bump();
            Ok(QuotaKeyTypeSpec::None)
        } else if self.at_ident_eq("user_name") {
            self.bump();
            Ok(QuotaKeyTypeSpec::UserName)
        } else if self.at_ident_eq("client_key") {
            self.bump();
            Ok(QuotaKeyTypeSpec::ClientKey)
        } else {
            self.error("expected NONE, USER_NAME, or CLIENT_KEY after KEYED BY")
        }
    }

    /** Parse `{SECOND[S] | MINUTE[S] | HOUR[S] | DAY[S]}`. */
    fn parse_quota_interval_unit(&mut self) -> Result<QuotaIntervalUnitSpec> {
        if self.at_ident_eq("second") || self.at_ident_eq("seconds") {
            self.bump();
            Ok(QuotaIntervalUnitSpec::Second)
        } else if self.at_ident_eq("minute") || self.at_ident_eq("minutes") {
            self.bump();
            Ok(QuotaIntervalUnitSpec::Minute)
        } else if self.at_ident_eq("hour") || self.at_ident_eq("hours") {
            self.bump();
            Ok(QuotaIntervalUnitSpec::Hour)
        } else if self.at_ident_eq("day") || self.at_ident_eq("days") {
            self.bump();
            Ok(QuotaIntervalUnitSpec::Day)
        } else {
            self.error("expected SECOND, MINUTE, HOUR, or DAY in QUOTA INTERVAL")
        }
    }

    /** Parse one `<metric> = <number>` inside a `QUOTA` interval's `MAX` clause. */
    fn parse_quota_limit_item(&mut self) -> Result<QuotaLimitSpec> {
        let metric = if self.at_ident_eq("queries") {
            self.bump();
            QuotaLimitMetricSpec::Queries
        } else if self.at_ident_eq("errors") {
            self.bump();
            QuotaLimitMetricSpec::Errors
        } else if self.at_ident_eq("result_rows") {
            self.bump();
            QuotaLimitMetricSpec::ResultRows
        } else if self.at_ident_eq("read_rows") {
            self.bump();
            QuotaLimitMetricSpec::ReadRows
        } else if self.at_ident_eq("execution_time") {
            self.bump();
            QuotaLimitMetricSpec::ExecutionTime
        } else {
            return self.error(
                "expected queries, errors, result_rows, read_rows, or execution_time after MAX",
            );
        };
        self.expect(&TokenKind::Eq, "'=' after quota metric name")?;
        if self.check(&TokenKind::Minus) {
            return self.error("quota limit must be a non-negative number");
        }
        let _ = self.eat(&TokenKind::Plus);
        let value_pos = self.pos;
        let Some(value) = self.take_number(false) else {
            return self.error("expected a non-negative number for quota limit");
        };
        match (metric, value.value) {
            (
                QuotaLimitMetricSpec::Queries
                | QuotaLimitMetricSpec::Errors
                | QuotaLimitMetricSpec::ResultRows
                | QuotaLimitMetricSpec::ReadRows,
                NumberValue::UInt64(_),
            ) => {}
            (
                QuotaLimitMetricSpec::Queries
                | QuotaLimitMetricSpec::Errors
                | QuotaLimitMetricSpec::ResultRows
                | QuotaLimitMetricSpec::ReadRows,
                _,
            ) => {
                return self.error_at(
                    value_pos,
                    "count quota limit must be a non-negative integer",
                );
            }
            (QuotaLimitMetricSpec::ExecutionTime, NumberValue::UInt64(_)) => {}
            (QuotaLimitMetricSpec::ExecutionTime, NumberValue::Float64(v))
                if v.is_finite() && v >= 0.0 => {}
            (QuotaLimitMetricSpec::ExecutionTime, _) => {
                return self.error_at(
                    value_pos,
                    "execution_time quota limit must be a non-negative number",
                );
            }
        }
        Ok(QuotaLimitSpec { metric, value })
    }

    /** Parse one `[RANDOMIZED] INTERVAL <N> <UNIT> {MAX ... | NO LIMITS | TRACKING ONLY}`. */
    fn parse_quota_interval(&mut self) -> Result<QuotaIntervalSpec> {
        let randomized = if self.peek_ident_eq(0, "randomized") {
            self.mark_keyword(self.pos);
            self.bump();
            true
        } else {
            false
        };
        if !self.at_ident_eq("interval") {
            return self.error("expected INTERVAL in QUOTA definition");
        }
        self.bump();
        let duration_pos = self.pos;
        let Some(num) = self.take_number(false) else {
            return self.error("expected a positive integer duration after INTERVAL");
        };
        let NumberValue::UInt64(duration) = num.value else {
            return self.error_at(duration_pos, "INTERVAL duration must be a positive integer");
        };
        if duration == 0 {
            return self.error_at(duration_pos, "INTERVAL duration must be greater than zero");
        }
        let unit = self.parse_quota_interval_unit()?;
        if unit.to_seconds(duration).is_none() {
            return self.error_at(
                duration_pos,
                "INTERVAL duration overflows maximum supported seconds",
            );
        }

        let mode = if self.eat_kw(Keyword::No) {
            if !self.at_ident_eq("limits") {
                return self.error("expected LIMITS after NO in QUOTA interval");
            }
            self.bump();
            QuotaIntervalModeSpec::NoLimits
        } else if self.peek_ident_eq(0, "tracking") {
            self.mark_keyword(self.pos);
            self.bump();
            self.expect_kw(Keyword::Only)?;
            QuotaIntervalModeSpec::TrackingOnly
        } else if self.peek_ident_eq(0, "max") {
            self.mark_keyword(self.pos);
            self.bump();
            let mut limits = Vec::new();
            loop {
                limits.push(self.parse_quota_limit_item()?);
                if self.check(&TokenKind::Comma)
                    && !(self.kw_at(1) == Some(Keyword::For)
                        || self.peek_ident_eq(1, "randomized")
                        || self.peek_ident_eq(1, "interval"))
                {
                    self.bump();
                } else {
                    break;
                }
            }
            QuotaIntervalModeSpec::Max(limits)
        } else {
            return self.error("expected MAX, NO LIMITS, or TRACKING ONLY in QUOTA interval");
        };

        Ok(QuotaIntervalSpec {
            duration,
            unit,
            randomized,
            mode,
        })
    }

    /** Parse one or more comma-separated intervals starting at `FOR`. */
    fn parse_quota_for_intervals(&mut self, out: &mut Vec<QuotaIntervalSpec>) -> Result<()> {
        self.expect_kw(Keyword::For)?;
        loop {
            out.push(self.parse_quota_interval()?);
            if self.eat(&TokenKind::Comma) {
                let _ = self.eat_kw(Keyword::For);
            } else {
                break;
            }
        }
        Ok(())
    }

    /**
     * `CREATE QUOTA [IF NOT EXISTS] <name> [KEYED BY ...] [FOR [RANDOMIZED] INTERVAL ...] [TO ...]`,
     * cursor on `QUOTA`.
     */
    pub(crate) fn parse_create_quota(&mut self) -> Result<Statement> {
        self.mark_keyword(self.pos);
        self.bump(); // QUOTA
        let if_not_exists = self.parse_if_not_exists()?;
        let name = self.parse_unqualified_access_ident("Quota")?;

        let mut key_type: Option<QuotaKeyTypeSpec> = None;
        let mut intervals: Vec<QuotaIntervalSpec> = Vec::new();
        let mut subjects: Option<SubjectListSpec> = None;

        loop {
            if self.peek_ident_eq(0, "keyed") {
                if key_type.is_some() {
                    return self.error("duplicate KEYED BY clause in CREATE QUOTA");
                }
                key_type = Some(self.parse_quota_key_type()?);
            } else if self.check_kw(Keyword::For) {
                self.parse_quota_for_intervals(&mut intervals)?;
            } else if self.eat_kw(Keyword::To) {
                if subjects.is_some() {
                    return self.error("duplicate TO clause in CREATE QUOTA");
                }
                subjects = Some(match self.parse_subject_update()? {
                    SubjectUpdateSpec::Set(spec) => spec,
                    SubjectUpdateSpec::Clear => SubjectListSpec::default(),
                });
            } else {
                break;
            }
        }

        Ok(Statement::CreateQuota(Box::new(CreateQuotaStmt {
            if_not_exists,
            name,
            key_type: key_type.unwrap_or_default(),
            intervals,
            subjects: subjects.unwrap_or_default(),
        })))
    }

    /**
     * `ALTER QUOTA [IF EXISTS] <name> [RENAME TO ...] [KEYED BY ...] [FOR ...] [TO ... | NONE]`,
     * cursor on `QUOTA`.
     */
    pub(crate) fn parse_alter_quota(&mut self) -> Result<Statement> {
        self.mark_keyword(self.pos);
        self.bump(); // QUOTA
        let if_exists = self.parse_alter_if_exists()?;
        let name = self.parse_unqualified_access_ident("Quota")?;

        let mut rename_to: Option<String> = None;
        let mut key_type: Option<QuotaKeyTypeSpec> = None;
        let mut intervals: Option<Vec<QuotaIntervalSpec>> = None;
        let mut subjects: Option<SubjectUpdateSpec> = None;

        loop {
            if self.eat_kw(Keyword::Rename) {
                if rename_to.is_some() {
                    return self.error("duplicate RENAME TO clause in ALTER QUOTA");
                }
                self.expect_kw(Keyword::To)?;
                rename_to = Some(self.parse_unqualified_access_ident("Quota")?);
            } else if self.peek_ident_eq(0, "keyed") {
                if key_type.is_some() {
                    return self.error("duplicate KEYED BY clause in ALTER QUOTA");
                }
                key_type = Some(self.parse_quota_key_type()?);
            } else if self.check_kw(Keyword::For) {
                let target = intervals.get_or_insert_with(Vec::new);
                self.parse_quota_for_intervals(target)?;
            } else if self.eat_kw(Keyword::To) {
                if subjects.is_some() {
                    return self.error("duplicate TO clause in ALTER QUOTA");
                }
                subjects = Some(self.parse_subject_update()?);
            } else {
                break;
            }
        }

        if rename_to.is_none() && key_type.is_none() && intervals.is_none() && subjects.is_none() {
            return self.error("ALTER QUOTA requires at least one action");
        }

        Ok(Statement::AlterQuota(Box::new(AlterQuotaStmt {
            if_exists,
            name,
            rename_to,
            key_type,
            intervals,
            subjects,
        })))
    }

    /** `DROP QUOTA [IF EXISTS] <name>`, cursor on `QUOTA`. */
    pub(crate) fn parse_drop_quota(&mut self) -> Result<Statement> {
        self.mark_keyword(self.pos);
        self.bump(); // QUOTA
        let if_exists = self.parse_alter_if_exists()?;
        let name = self.parse_unqualified_access_ident("Quota")?;
        Ok(Statement::DropQuota(DropQuotaStmt { if_exists, name }))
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

    #[test]
    fn parses_and_formats_row_policy_ddl_and_show() {
        let cases = [
            (
                "CREATE ROW POLICY tenant_isolation ON analytics.events USING (tenant_id = 1)",
                "CREATE ROW POLICY tenant_isolation ON analytics.events AS PERMISSIVE FOR ALL USING (tenant_id = 1) TO ALL",
            ),
            (
                "CREATE ROW POLICY IF NOT EXISTS deny_archived ON t AS RESTRICTIVE FOR SELECT USING archived = 0 TO analyst, viewer EXCEPT auditor",
                "CREATE ROW POLICY IF NOT EXISTS deny_archived ON t AS RESTRICTIVE FOR SELECT USING (archived = 0) TO analyst, viewer EXCEPT auditor",
            ),
            (
                "CREATE ROW POLICY write_guard ON db.items FOR INSERT WITH CHECK (owner = current_user()) TO ALL EXCEPT service_bot",
                "CREATE ROW POLICY write_guard ON db.items AS PERMISSIVE FOR INSERT WITH CHECK (owner = current_user()) TO ALL EXCEPT service_bot",
            ),
            (
                "CREATE ROW POLICY inactive_p ON db.items USING (1 = 1) TO NONE",
                "CREATE ROW POLICY inactive_p ON db.items AS PERMISSIVE FOR ALL USING (1 = 1) TO NONE",
            ),
            (
                "ALTER ROW POLICY IF EXISTS p ON db.t RENAME TO p2 AS RESTRICTIVE FOR UPDATE USING (a > 0) WITH CHECK (a > 10) TO role1",
                "ALTER ROW POLICY IF EXISTS p ON db.t RENAME TO p2 AS RESTRICTIVE FOR UPDATE USING (a > 0) WITH CHECK (a > 10) TO role1",
            ),
            (
                "ALTER ROW POLICY p ON t USING NONE WITH CHECK (NONE) TO NONE",
                "ALTER ROW POLICY p ON t USING NONE WITH CHECK NONE TO NONE",
            ),
            (
                "DROP ROW POLICY IF EXISTS p ON db.t",
                "DROP ROW POLICY IF EXISTS p ON db.t",
            ),
            ("SHOW ROW POLICIES", "SHOW ROW POLICIES"),
            (
                "SHOW ROW POLICIES ON analytics.events",
                "SHOW ROW POLICIES ON analytics.events",
            ),
            (
                "SHOW CREATE ROW POLICY p ON analytics.events",
                "SHOW CREATE ROW POLICY p ON analytics.events",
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
    fn parses_and_formats_settings_profile_ddl_and_show() {
        let cases = [
            (
                "CREATE SETTINGS PROFILE IF NOT EXISTS limited SETTINGS max_workers = 4 MIN 1 MAX 8 READONLY, max_read_rows = 100000 MAX 500000 WRITABLE INHERIT base_profile, team_profile TO analyst, bob EXCEPT admin_helper",
                "CREATE SETTINGS PROFILE IF NOT EXISTS limited SETTINGS max_workers = 4 MIN 1 MAX 8 READONLY, max_read_rows = 100000 MAX 500000 WRITABLE INHERIT base_profile, team_profile TO analyst, bob EXCEPT admin_helper",
            ),
            (
                "CREATE SETTINGS PROFILE base_only SETTINGS max_query_time = 30",
                "CREATE SETTINGS PROFILE base_only SETTINGS max_query_time = 30",
            ),
            (
                "ALTER SETTINGS PROFILE IF EXISTS limited RENAME TO strict_limited SETTINGS max_result_rows = 1000 READONLY INHERIT base_only TO ALL EXCEPT ops",
                "ALTER SETTINGS PROFILE IF EXISTS limited RENAME TO strict_limited SETTINGS max_result_rows = 1000 READONLY INHERIT base_only TO ALL EXCEPT ops",
            ),
            (
                "ALTER SETTINGS PROFILE limited SETTINGS NONE INHERIT NONE TO NONE",
                "ALTER SETTINGS PROFILE limited SETTINGS NONE INHERIT NONE TO NONE",
            ),
            (
                "DROP SETTINGS PROFILE IF EXISTS limited",
                "DROP SETTINGS PROFILE IF EXISTS limited",
            ),
            ("SHOW SETTINGS PROFILES", "SHOW SETTINGS PROFILES"),
            (
                "SHOW CREATE SETTINGS PROFILE limited",
                "SHOW CREATE SETTINGS PROFILE limited",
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
    fn parses_and_formats_quota_ddl_and_show() {
        let cases = [
            (
                "CREATE QUOTA IF NOT EXISTS api_quota KEYED BY USER_NAME FOR INTERVAL 1 HOUR MAX queries = 100, errors = 10, execution_time = 30.5, FOR RANDOMIZED INTERVAL 1 DAY MAX read_rows = 1000000, result_rows = 50000 TO api_role EXCEPT internal_svc",
                "CREATE QUOTA IF NOT EXISTS api_quota KEYED BY USER_NAME FOR INTERVAL 1 HOUR MAX queries = 100, errors = 10, execution_time = 30.5, FOR RANDOMIZED INTERVAL 1 DAY MAX read_rows = 1000000, result_rows = 50000 TO api_role EXCEPT internal_svc",
            ),
            (
                "CREATE QUOTA tracker FOR INTERVAL 5 MINUTES TRACKING ONLY, INTERVAL 10 SECONDS NO LIMITS",
                "CREATE QUOTA tracker KEYED BY NONE FOR INTERVAL 5 MINUTES TRACKING ONLY, FOR INTERVAL 10 SECONDS NO LIMITS",
            ),
            (
                "ALTER QUOTA IF EXISTS api_quota RENAME TO v2_quota KEYED BY CLIENT_KEY FOR INTERVAL 1 MINUTE MAX queries = 20 TO ALL",
                "ALTER QUOTA IF EXISTS api_quota RENAME TO v2_quota KEYED BY CLIENT_KEY FOR INTERVAL 1 MINUTE MAX queries = 20 TO ALL",
            ),
            (
                "ALTER QUOTA v2_quota TO NONE",
                "ALTER QUOTA v2_quota TO NONE",
            ),
            (
                "DROP QUOTA IF EXISTS v2_quota",
                "DROP QUOTA IF EXISTS v2_quota",
            ),
            ("SHOW QUOTAS", "SHOW QUOTAS"),
            ("SHOW CREATE QUOTA v2_quota", "SHOW CREATE QUOTA v2_quota"),
            ("SHOW QUOTA", "SHOW QUOTA CURRENT"),
            ("SHOW QUOTA CURRENT", "SHOW QUOTA CURRENT"),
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
    fn wave2_rbac_words_remain_valid_unquoted_identifiers() {
        let sql = "SELECT policy, policies, permissive, restrictive, settings, profile, profiles, inherit, min, max, readonly, writable, quota, quotas, keyed, user_name, client_key, randomized, limits, tracking, queries, errors, result_rows, read_rows, execution_time FROM quota";
        let ast = parse(sql).unwrap();
        assert!(matches!(ast.statements[0], Statement::Select(_)));

        let tbl = parse(
            "CREATE TABLE policy (quota UInt64, profile String, limits UInt64, errors UInt64, min Int64, max Int64, readonly Bool)",
        )
        .unwrap();
        assert!(matches!(tbl.statements[0], Statement::CreateTable(_)));

        // `SHOW CREATE quota` (no name after `quota`) still means `SHOW CREATE TABLE quota`.
        let show_tbl = parse("SHOW CREATE quota").unwrap();
        assert!(matches!(
            &show_tbl.statements[0],
            Statement::ShowCreate(obj) if obj.kind == ObjectKind::Table && obj.name.name == "quota"
        ));

        // Standalone `parse_expr` parses row policy predicates cleanly.
        let expr = crate::parse_expr("tenant_id = 42 AND owner = current_user()").unwrap();
        assert_eq!(
            crate::format_expr(&expr),
            "(tenant_id = 42) AND (owner = current_user())"
        );
    }

    #[test]
    fn rejects_invalid_wave2_rbac_syntax() {
        for bad_sql in [
            "CREATE OR REPLACE ROW POLICY p ON t USING (1 = 1)",
            "CREATE TEMPORARY ROW POLICY p ON t USING (1 = 1)",
            "CREATE OR REPLACE SETTINGS PROFILE p SETTINGS max_workers = 1",
            "CREATE TEMPORARY SETTINGS PROFILE p SETTINGS max_workers = 1",
            "CREATE OR REPLACE QUOTA q KEYED BY NONE",
            "CREATE TEMPORARY QUOTA q KEYED BY NONE",
            "ALTER ROW POLICY p ON t;",
            "ALTER SETTINGS PROFILE p;",
            "ALTER QUOTA q;",
            "CREATE ROW POLICY db.p ON t USING (1 = 1)",
            "CREATE SETTINGS PROFILE p SETTINGS max_workers;",
            "CREATE SETTINGS PROFILE p TO NONE EXCEPT alice",
            "CREATE QUOTA q FOR INTERVAL 0 SECONDS MAX queries = 1",
            "CREATE QUOTA q FOR INTERVAL 1 HOUR MAX queries = -5",
            "CREATE QUOTA q FOR INTERVAL 1 HOUR MAX queries = 1.5",
            "CREATE QUOTA q FOR INTERVAL 1 HOUR MAX unknown_metric = 10",
        ] {
            let err = parse(bad_sql).unwrap_err();
            assert_eq!(
                err.error_code(),
                ErrorCode::SyntaxError,
                "sql={bad_sql}: {err}"
            );
        }
        let eof_err = parse("CREATE SETTINGS PROFILE p SETTINGS max_workers").unwrap_err();
        assert_eq!(eof_err.error_code(), ErrorCode::IncompleteInput);
    }
}
