/*!
 * The introspection statements: `SHOW TABLES`,
 * `SHOW DATABASES`, `SHOW CREATE`, `DESCRIBE` / `DESC`, and `EXISTS`.
 *
 * `SHOW`, `DESCRIBE`, `TABLES`, and `DATABASES` are not keywords (a column may be named
 * so); they are matched by spelling, as `OPTIMIZE` and `SYSTEM` are. An object word
 * (`TABLE`, `VIEW`, `DATABASE`) is read as one only when a name follows it, so
 * `DESCRIBE table` describes a table named `table`.
 */

use crate::ast_stmt::{
    LikeFilter, ObjectKind, ObjectRef, QualifiedName, ShowDatabases, ShowTables, Statement,
};
use crate::keyword::Keyword;
use crate::token::TokenKind;
use coordinator_types::Result;

use super::Parser;

impl Parser<'_> {
    /**
     * `SHOW [TEMPORARY] TABLES [{FROM | IN} database] [[NOT] LIKE 'pattern'] [LIMIT n]`,
     * `SHOW DATABASES [[NOT] LIKE 'pattern'] [LIMIT n]`, or `SHOW CREATE ...` (see
     * [`Parser::parse_object_ref`]), the cursor on `SHOW`.
     *
     * # Errors
     *
     * A parse error for any other word after `SHOW`, a `LIKE` without a string literal,
     * and `FROM` or `IN` with `TEMPORARY` (`The FROM and TEMPORARY cannot be used
     * together in SHOW TABLES`).
     *
     * # Examples
     *
     * ```
     * use coordinator_sql::{parse, Statement};
     *
     * let ast = parse("SHOW TABLES FROM aux NOT LIKE 'tmp%' LIMIT 10").unwrap();
     * let Statement::ShowTables(show) = &ast.statements[0] else { unreachable!() };
     * assert_eq!(show.database.as_deref(), Some("aux"));
     * assert!(show.like.as_ref().unwrap().negated);
     * ```
     */
    pub(crate) fn parse_show(&mut self) -> Result<Statement> {
        self.bump();
        if self.eat_kw(Keyword::Create) {
            if self.check_kw(Keyword::Row) && self.peek_ident_eq(1, "policy") {
                self.bump(); // ROW
                self.mark_keyword(self.pos);
                self.bump(); // POLICY
                let name = self.parse_unqualified_access_ident("Row policy")?;
                self.expect_kw(Keyword::On)?;
                let target = self.parse_qualified_name()?;
                return Ok(Statement::ShowCreateRowPolicy { name, target });
            }
            if self.peek_ident_eq(0, "settings") && self.peek_ident_eq(1, "profile") {
                self.mark_keyword(self.pos);
                self.bump(); // SETTINGS
                self.mark_keyword(self.pos);
                self.bump(); // PROFILE
                let name = self.parse_unqualified_access_ident("Settings profile")?;
                return Ok(Statement::ShowCreateSettingsProfile { name });
            }
            if self.peek_ident_eq(0, "quota") && self.name_follows() {
                self.mark_keyword(self.pos);
                self.bump(); // QUOTA
                let name = self.parse_unqualified_access_ident("Quota")?;
                return Ok(Statement::ShowCreateQuota { name });
            }
            return Ok(Statement::ShowCreate(self.parse_object_ref()?));
        }
        let temporary = self.eat_kw(Keyword::Temporary);
        if self.at_ident_eq("tables") {
            self.bump();
            let from = self.pos;
            let database = match self.eat_kw(Keyword::From) || self.eat_kw(Keyword::In) {
                true => Some(self.parse_ident()?),
                false => None,
            };
            if temporary && database.is_some() {
                return self.error_at(
                    from,
                    "The `FROM` and `TEMPORARY` cannot be used together in `SHOW TABLES`",
                );
            }
            let like = self.parse_like_filter()?;
            let limit = self.parse_show_limit()?;
            return Ok(Statement::ShowTables(Box::new(ShowTables {
                temporary,
                database,
                like,
                limit,
            })));
        }
        if !temporary && self.at_ident_eq("databases") {
            self.bump();
            let like = self.parse_like_filter()?;
            let limit = self.parse_show_limit()?;
            return Ok(Statement::ShowDatabases(Box::new(ShowDatabases {
                like,
                limit,
            })));
        }
        if !temporary && self.at_ident_eq("users") {
            self.bump();
            return Ok(Statement::ShowUsers);
        }
        if !temporary && self.at_ident_eq("roles") {
            self.bump();
            return Ok(Statement::ShowRoles);
        }
        if !temporary && self.at_ident_eq("grants") {
            self.bump();
            let target = if self.eat_kw(Keyword::For) {
                Some(self.parse_user_target()?)
            } else {
                None
            };
            return Ok(Statement::ShowGrants { target });
        }
        if !temporary && self.check_kw(Keyword::Row) && self.peek_ident_eq(1, "policies") {
            self.bump(); // ROW
            self.mark_keyword(self.pos);
            self.bump(); // POLICIES
            let target = if self.eat_kw(Keyword::On) {
                Some(self.parse_qualified_name()?)
            } else {
                None
            };
            return Ok(Statement::ShowRowPolicies { target });
        }
        if !temporary && self.peek_ident_eq(0, "settings") && self.peek_ident_eq(1, "profiles") {
            self.mark_keyword(self.pos);
            self.bump(); // SETTINGS
            self.mark_keyword(self.pos);
            self.bump(); // PROFILES
            return Ok(Statement::ShowSettingsProfiles);
        }
        if !temporary && self.peek_ident_eq(0, "quotas") {
            self.mark_keyword(self.pos);
            self.bump(); // QUOTAS
            return Ok(Statement::ShowQuotas);
        }
        if !temporary && self.peek_ident_eq(0, "quota") {
            self.mark_keyword(self.pos);
            self.bump(); // QUOTA
            let _ = self.eat_kw(Keyword::Current);
            return Ok(Statement::ShowQuotaCurrent);
        }
        match temporary {
            true => self.error("expected TABLES after SHOW TEMPORARY"),
            false => self.error(
                "expected TABLES, DATABASES, USERS, ROLES, GRANTS, ROW POLICIES, SETTINGS PROFILES, QUOTAS, QUOTA or CREATE after SHOW",
            ),
        }
    }

    /**
     * `DESCRIBE [TABLE] name` or `DESC [TABLE] name`, the cursor on `DESCRIBE` or `DESC`.
     *
     * # Errors
     *
     * A parse error when the name is missing.
     *
     * # Examples
     *
     * ```
     * use coordinator_sql::{parse, QualifiedName, Statement};
     *
     * let ast = parse("DESC TABLE system.data_parts").unwrap();
     * let Statement::Describe(name) = &ast.statements[0] else { unreachable!() };
     * assert_eq!(name, &QualifiedName { schema: Some("system".into()), name: "data_parts".into() });
     * ```
     */
    pub(crate) fn parse_describe(&mut self) -> Result<Statement> {
        self.bump();
        self.eat_object_word(Keyword::Table);
        Ok(Statement::Describe(self.parse_qualified_name()?))
    }

    /**
     * `EXISTS [TEMPORARY] [TABLE | VIEW | DATABASE] name`, the cursor on `EXISTS`.
     *
     * # Errors
     *
     * A parse error when the name is missing.
     *
     * # Examples
     *
     * ```
     * use coordinator_sql::{parse, ObjectKind, Statement};
     *
     * let ast = parse("EXISTS TEMPORARY VIEW v").unwrap();
     * let Statement::Exists(object) = &ast.statements[0] else { unreachable!() };
     * assert_eq!(object.kind, ObjectKind::View);
     * assert!(object.temporary);
     * ```
     */
    pub(crate) fn parse_exists(&mut self) -> Result<Statement> {
        self.bump();
        Ok(Statement::Exists(self.parse_object_ref()?))
    }

    /**
     * `[TEMPORARY] [TABLE | VIEW] [schema.]name` or `DATABASE name`, the object of
     * `SHOW CREATE` and `EXISTS`. No word means a table, and a temporary
     * object is never a database.
     *
     * # Errors
     *
     * A parse error when the name is missing, or when a database's name is qualified.
     */
    fn parse_object_ref(&mut self) -> Result<ObjectRef> {
        let temporary = self.eat_kw(Keyword::Temporary);
        let kind = if self.eat_object_word(Keyword::Table) {
            ObjectKind::Table
        } else if !temporary
            && self.at_ident_eq("materialized")
            && matches!(self.kind_at(1), TokenKind::Keyword(Keyword::View))
        {
            self.mark_keyword(self.pos);
            self.bump();
            self.expect_kw(Keyword::View)?;
            ObjectKind::MaterializedView
        } else if self.eat_object_word(Keyword::View) {
            ObjectKind::View
        } else if !temporary && self.at_ident_eq("dictionary") && self.name_follows() {
            self.mark_keyword(self.pos);
            self.bump();
            ObjectKind::Dictionary
        } else if self.at_ident_eq("sequence") && self.name_follows() {
            self.mark_keyword(self.pos);
            self.bump();
            ObjectKind::Sequence
        } else if self.at_ident_eq("function") && self.name_follows() {
            self.mark_keyword(self.pos);
            self.bump();
            ObjectKind::Function
        } else if !temporary && self.eat_object_word(Keyword::Trigger) {
            ObjectKind::Trigger
        } else if !temporary && self.at_ident_eq("procedure") && self.name_follows() {
            self.mark_keyword(self.pos);
            self.bump();
            ObjectKind::Procedure
        } else if !temporary && self.at_ident_eq("user") && self.name_follows() {
            self.mark_keyword(self.pos);
            self.bump();
            ObjectKind::User
        } else if !temporary && self.at_ident_eq("role") && self.name_follows() {
            self.mark_keyword(self.pos);
            self.bump();
            ObjectKind::Role
        } else if !temporary && self.eat_object_word(Keyword::Database) {
            ObjectKind::Database
        } else {
            ObjectKind::Table
        };
        let name = match kind {
            ObjectKind::Database | ObjectKind::Function | ObjectKind::User | ObjectKind::Role => {
                let ident = self.parse_ident()?;
                if self.check(&TokenKind::Dot) {
                    return self
                        .error("Database, function, user, or role names cannot be qualified");
                }
                QualifiedName::bare(ident)
            }
            ObjectKind::Table
            | ObjectKind::View
            | ObjectKind::MaterializedView
            | ObjectKind::Dictionary
            | ObjectKind::Sequence
            | ObjectKind::Trigger
            | ObjectKind::Procedure => self.parse_qualified_name()?,
        };
        let table = if kind == ObjectKind::Trigger && self.eat_kw(Keyword::On) {
            Some(self.parse_qualified_name()?)
        } else {
            None
        };
        Ok(ObjectRef {
            kind,
            temporary,
            name,
            table,
        })
    }

    /** Whether the next token after the cursor can start an object name. */
    fn name_follows(&self) -> bool {
        match self.kind_at(1) {
            TokenKind::Ident | TokenKind::QuotedIdent { .. } => true,
            TokenKind::Keyword(next) => next.can_be_identifier(),
            _ => false,
        }
    }

    /**
     * Consume the object word `kw` when a name follows it; whether it did. Before
     * anything else the word is the name itself (`DESCRIBE table`).
     */
    fn eat_object_word(&mut self, kw: Keyword) -> bool {
        self.name_follows() && self.eat_kw(kw)
    }

    /**
     * An optional `[NOT] LIKE 'pattern'`.
     *
     * # Errors
     *
     * A parse error when `LIKE` is not followed by a string literal (the engine takes no
     * expression here).
     */
    fn parse_like_filter(&mut self) -> Result<Option<LikeFilter>> {
        let negated = self.check_kw(Keyword::Not) && self.kw_at(1) == Some(Keyword::Like);
        if negated {
            self.bump();
        }
        if !self.eat_kw(Keyword::Like) {
            return Ok(None);
        }
        let TokenKind::Str(pattern) = self.kind().clone() else {
            return self.error("expected a string literal after LIKE");
        };
        self.bump();
        Ok(Some(LikeFilter { negated, pattern }))
    }

    /**
     * An optional `LIMIT n`, `n` an expression.
     *
     * # Errors
     *
     * The errors of parsing the expression.
     */
    fn parse_show_limit(&mut self) -> Result<Option<crate::ast_expr::Expr>> {
        match self.eat_kw(Keyword::Limit) {
            true => Ok(Some(self.parse_expr()?)),
            false => Ok(None),
        }
    }
}
