/*! Native DDL parsing for tables, indexes, views, databases, and column changes. */

use crate::ast_ddl::{
    ChangeCommand, ChangeTable, CodecSpec, ColumnConstraint, ColumnConstraintKind, ColumnDef,
    ColumnPosition, CreateFunction, CreateIndex, CreateTable, CreateTableBody, CreateView,
    DefaultValue, DropKind, EngineSpec, IndexDeclaration, IndexType, IndexedColumn,
    IndexedColumnTarget, Setting, StorageClause, StorageKey, TableConstraint, TableConstraintKind,
    TtlAction, TtlRule,
};
use crate::ast_expr::{Expr, Literal, UnaryOp};
use crate::ast_select::SortOrder;
use crate::ast_stmt::Statement;
use crate::keyword::Keyword;
use crate::parser::Parser;
use crate::token::TokenKind;
use coordinator_types::{Error, ErrorCode, Result};

impl<'a> Parser<'a> {
    /** Read the explicit UUID preserved in Atomic metadata. */
    fn parse_metadata_uuid(&mut self) -> Result<Option<u128>> {
        if !self.at_ident_eq("uuid") {
            return Ok(None);
        }
        self.bump();
        let TokenKind::Str(text) = self.kind() else {
            return self.error("Expected a UUID string");
        };
        let value = coordinator_types::parse_uuid(text)?;
        self.bump();
        Ok(Some(value))
    }
    // --- CREATE dispatch ------------------------------------------------------

    /**
     * Consume the shared CREATE prefix and dispatch to the table, view, index, or
     * Atomic database parser. TEMPORARY selects the session-local table form.
     *
     * # Errors
     *
     * Returns a parse error for an invalid prefix or object kind,
     * `UNSUPPORTED_FEATURE` for `CREATE VIRTUAL TABLE`, or the object parser's error.
     */
    pub(crate) fn parse_create(&mut self) -> Result<Statement> {
        self.expect_kw(Keyword::Create)?;
        let or_replace = if self.eat_kw(Keyword::Or) {
            self.expect_kw(Keyword::Replace)?;
            true
        } else {
            false
        };
        if self.check_kw(Keyword::Temp) {
            return self.error("expected TEMPORARY");
        }
        let temp = self.eat_kw(Keyword::Temporary);

        if self.at_ident_eq("function") {
            if temp {
                return self.error("A function cannot be temporary");
            }
            self.bump();
            let if_not_exists = self.parse_if_not_exists()?;
            if or_replace && if_not_exists {
                return self.error("OR REPLACE and IF NOT EXISTS cannot be used together");
            }
            let name = self.parse_ident()?;
            if self.check(&TokenKind::Dot) {
                return self.error("Function names cannot be qualified with a database");
            }
            self.expect_kw(Keyword::As)?;
            let expr = self.parse_expr()?;
            let Expr::Lambda { parameters, body } = &expr else {
                return Err(Error::new(
                    ErrorCode::SyntaxError,
                    "CREATE FUNCTION requires a lambda expression: (params) -> expr",
                ));
            };
            return Ok(Statement::CreateFunction(Box::new(CreateFunction {
                or_replace,
                if_not_exists,
                name,
                parameters: parameters.clone(),
                body: body.clone(),
            })));
        }

        if or_replace {
            return self.error("OR REPLACE is only supported for CREATE FUNCTION");
        }

        if self.eat_kw(Keyword::Database) {
            if temp {
                return self.error("A database cannot be temporary");
            }
            let if_not_exists = self.parse_if_not_exists()?;
            let name = self.parse_ident()?;
            let uuid = self.parse_metadata_uuid()?;
            if self.at_ident_eq("engine") {
                self.bump();
                self.eat(&TokenKind::Eq);
                if self.parse_ident()? != "Atomic" {
                    return self.error("Expected Atomic database engine");
                }
            }
            return Ok(Statement::CreateDatabase(crate::CreateDatabase {
                name,
                if_not_exists,
                uuid,
            }));
        }

        if self.at_ident_eq("dictionary") {
            if temp {
                return self.error("A dictionary cannot be temporary");
            }
            self.bump();
            let if_not_exists = self.parse_if_not_exists()?;
            let name = self.parse_qualified_name()?;
            let uuid = self.parse_metadata_uuid()?;
            if !self.at_ident_eq("source") {
                return self.error("expected SOURCE after dictionary name");
            }
            self.bump();
            let source = self.parse_qualified_name()?;
            let source_uuid = self.parse_metadata_uuid()?;
            if !self.check_kw(Keyword::Key) && !self.at_ident_eq("key") {
                return self.error("expected KEY after dictionary source");
            }
            self.bump();
            let key = self.parse_paren_name_list()?;
            return Ok(Statement::CreateDictionary(crate::CreateDictionary {
                uuid,
                if_not_exists,
                name,
                source,
                source_uuid,
                key,
            }));
        }

        if self.check_kw(Keyword::Table) {
            return self.parse_create_table(temp);
        }
        if self.check_kw(Keyword::View) {
            return self.parse_create_view(temp);
        }
        if self.check_kw(Keyword::Trigger) {
            return self.error("CREATE TRIGGER is not supported");
        }
        if self.check_kw(Keyword::Unique) || self.check_kw(Keyword::Index) {
            if temp {
                return self.error("TEMP is not valid with CREATE INDEX");
            }
            return self.parse_create_index();
        }
        if self.check_kw(Keyword::Virtual) {
            return self.unsupported("CREATE VIRTUAL TABLE");
        }
        self.error("expected TABLE, INDEX, VIEW, TRIGGER or VIRTUAL after CREATE")
    }

    /**
     * An optional `IF NOT EXISTS`; returns whether it was present.
     *
     * # Errors
     *
     * Returns a parse error when `IF` is not followed by
     * `NOT EXISTS`.
     */
    fn parse_if_not_exists(&mut self) -> Result<bool> {
        if self.eat_kw(Keyword::If) {
            self.expect_kw(Keyword::Not)?;
            self.expect_kw(Keyword::Exists)?;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    // --- CREATE TABLE ---------------------------------------------------------

    /**
     * `TABLE [IF NOT EXISTS] name ((columns...) options [storage] | [storage] AS select)`,
     * after `CREATE [TEMP]`. The storage clause follows the column list and its options,
     * or precedes `AS` (see [`StorageClause`]).
     *
     * # Errors
     *
     * Returns a parse error when any part of the definition
     * fails to parse.
     */
    fn parse_create_table(&mut self, temp: bool) -> Result<Statement> {
        self.expect_kw(Keyword::Table)?;
        let if_not_exists = self.parse_if_not_exists()?;
        let name = self.parse_qualified_name()?;
        let uuid = self.parse_metadata_uuid()?;
        let (mut body, mut storage) = if self.check(&TokenKind::LParen) {
            let body = self.parse_table_columns_body()?;
            (body, self.parse_storage_clause()?)
        } else {
            let storage = self.parse_storage_clause()?;
            if !self.eat_kw(Keyword::As) {
                let what = if storage.is_some() {
                    "AS after the storage clause"
                } else {
                    "'(' or AS"
                };
                return self.error(&format!("expected {what} in CREATE TABLE"));
            }
            (
                CreateTableBody::AsSelect(Box::new(self.parse_select()?)),
                storage,
            )
        };
        // Inline keys describe the same sparse key as the storage clause, without uniqueness.
        if let CreateTableBody::Columns {
            columns,
            constraints,
            ..
        } = &mut body
        {
            let mut keys = Vec::new();
            for column in columns {
                column.constraints.retain(|constraint| {
                    if matches!(constraint.kind, ColumnConstraintKind::PrimaryKey) {
                        keys.push(Expr::Column {
                            schema: None,
                            table: None,
                            name: column.name.clone(),
                        });
                        false
                    } else {
                        true
                    }
                });
            }
            let table_keys = constraints
                .iter()
                .filter(|c| matches!(c.kind, TableConstraintKind::PrimaryKey { .. }))
                .count();
            let has_clause_key = storage
                .as_ref()
                .is_some_and(|clause| clause.primary_key.is_some());
            let inline_key = table_keys != 0 || !keys.is_empty();
            if table_keys + usize::from(has_clause_key) + usize::from(!keys.is_empty()) > 1 {
                return Err(Error::new(
                    ErrorCode::InvalidDefinition,
                    "Multiple primary keys are not allowed",
                ));
            }
            for constraint in constraints.iter() {
                if let TableConstraintKind::PrimaryKey { columns, .. } = &constraint.kind {
                    for column in columns {
                        keys.push(match &column.target {
                            IndexedColumnTarget::Name(name) => Expr::Column {
                                schema: None,
                                table: None,
                                name: name.clone(),
                            },
                            IndexedColumnTarget::Expr(expr) => expr.clone(),
                        });
                    }
                }
            }
            constraints.retain(|c| !matches!(c.kind, TableConstraintKind::PrimaryKey { .. }));
            if inline_key {
                let key = if keys.len() == 1 {
                    StorageKey {
                        elements: vec![Expr::Function {
                            name: "tuple".into(),
                            params: vec![],
                            distinct: false,
                            args: crate::ast_expr::FunctionArgs::List(keys),
                            filter: None,
                            over: None,
                        }],
                        parenthesized: false,
                    }
                } else {
                    StorageKey {
                        elements: keys,
                        parenthesized: true,
                    }
                };
                storage
                    .get_or_insert_with(StorageClause::default)
                    .primary_key = Some(key);
            }
        }
        Ok(Statement::CreateTable(Box::new(CreateTable {
            uuid,
            temp,
            if_not_exists,
            name,
            body,
            storage,
        })))
    }

    /**
     * The optional storage clause of `CREATE TABLE` (see [`StorageClause`]): `ENGINE`
     * first, then `PRIMARY KEY` and `ORDER BY` in either order, then `SETTINGS`. The
     * parts are read in that order, so one written out of it, or twice, is left unread
     * and fails as the token that does not belong where it stands.
     *
     * `ENGINE`, `ORDER BY`, and `SETTINGS` are not keywords; `PRIMARY KEY` here is the
     * clause, not a constraint, since the column list has ended.
     *
     * # Returns
     *
     * `None` when no part of the clause is present.
     *
     * # Errors
     *
     * Returns a parse error for a malformed part: no engine name after `ENGINE`, no key
     * after `PRIMARY KEY` or `ORDER BY`, a setting without `=` or with a value that is
     * not a literal, or an unclosed argument list.
     */
    fn parse_storage_clause(&mut self) -> Result<Option<StorageClause>> {
        let start = self.pos;
        let mut clause = StorageClause::default();
        if self.at_ident_eq("engine") {
            self.bump();
            self.eat(&TokenKind::Eq);
            let name = self.parse_ident()?;
            let args = self.parse_opt_call_args("engine arguments")?;
            clause.engine = Some(EngineSpec { name, args });
        }
        loop {
            if clause.primary_key.is_none() && self.check_kw(Keyword::Primary) {
                self.bump();
                self.expect_kw(Keyword::Key)?;
                clause.primary_key = Some(self.parse_storage_key()?);
            } else if clause.order_by.is_none() && self.check_kw(Keyword::Order) {
                self.bump();
                self.expect_kw(Keyword::By)?;
                clause.order_by = Some(self.parse_storage_key()?);
            } else {
                break;
            }
        }
        if self.at_ident_eq("ttl") {
            self.bump();
            clause.ttl = self.parse_ttl_rules()?;
        }
        if self.at_ident_eq("settings") {
            self.bump();
            clause.settings = self.parse_setting_list()?;
        }
        if self.pos == start {
            return Ok(None);
        }
        clause.source =
            self.src[self.tokens[start].start..self.tokens[self.pos - 1].end].to_string();
        Ok(Some(clause))
    }

    /** Read the comma-separated rules following table `TTL` or `MODIFY TTL`. */
    fn parse_ttl_rules(&mut self) -> Result<Vec<TtlRule>> {
        let mut rules = Vec::new();
        loop {
            let expr = self.parse_expr()?;
            let action = if self.eat_kw(Keyword::Delete) {
                let predicate = if self.eat_kw(Keyword::Where) {
                    Some(self.parse_expr()?)
                } else {
                    None
                };
                TtlAction::Delete { predicate }
            } else if self.eat_kw(Keyword::To) {
                let volume = if self.at_ident_eq("disk") {
                    false
                } else if self.at_ident_eq("volume") {
                    true
                } else {
                    return self.error("expected DISK or VOLUME after TO in TTL");
                };
                self.bump();
                let TokenKind::Str(destination) = self.kind() else {
                    return self.error("expected a quoted disk or volume name in TTL");
                };
                let destination = destination.clone();
                self.bump();
                if volume {
                    TtlAction::MoveVolume(destination)
                } else {
                    TtlAction::MoveDisk(destination)
                }
            } else if self.at_ident_eq("recompress") {
                self.bump();
                let codec = if self.at_ident_eq("codec") {
                    self.bump();
                    self.expect(&TokenKind::LParen, "'(' after CODEC")?;
                    let codec = self.parse_codec_spec()?;
                    self.expect(&TokenKind::RParen, "')' after TTL codec")?;
                    codec
                } else {
                    self.parse_codec_spec()?
                };
                TtlAction::Recompress(codec)
            } else if self.eat_kw(Keyword::Group) {
                self.expect_kw(Keyword::By)?;
                let mut group_by = vec![self.parse_expr()?];
                while self.eat(&TokenKind::Comma) {
                    group_by.push(self.parse_expr()?);
                }
                self.expect_kw(Keyword::Set)?;
                let mut set = Vec::new();
                loop {
                    let name = self.parse_column_name()?;
                    self.expect(&TokenKind::Eq, "'=' after a column in TTL SET")?;
                    set.push((name, self.parse_expr()?));
                    if self.check(&TokenKind::Comma)
                        && matches!(
                            self.kind_at(1),
                            TokenKind::Ident
                                | TokenKind::QuotedIdent { .. }
                                | TokenKind::Keyword(_)
                        )
                        && self.kind_at(2) == &TokenKind::Eq
                    {
                        self.bump();
                    } else {
                        break;
                    }
                }
                TtlAction::Rollup { group_by, set }
            } else {
                let predicate = if self.eat_kw(Keyword::Where) {
                    Some(self.parse_expr()?)
                } else {
                    None
                };
                TtlAction::Delete { predicate }
            };
            rules.push(TtlRule { expr, action });
            if !self.eat(&TokenKind::Comma) {
                break;
            }
        }
        Ok(rules)
    }

    /** Read `NAME` or `NAME(literal, ...)` after `RECOMPRESS`. */
    fn parse_codec_spec(&mut self) -> Result<CodecSpec> {
        let name = self.parse_ident()?;
        let mut args = Vec::new();
        if self.eat(&TokenKind::LParen) && !self.eat(&TokenKind::RParen) {
            loop {
                let negative = self.eat(&TokenKind::Minus);
                if !negative {
                    self.eat(&TokenKind::Plus);
                }
                if let Some(number) = self.take_number(negative) {
                    args.push(Literal::Number(number));
                } else {
                    if negative {
                        return self.error("expected a numeric codec argument");
                    }
                    let arg = self.parse_expr()?;
                    let Expr::Literal(arg) = &arg else {
                        return self.error("codec arguments must be literals");
                    };
                    args.push(arg.clone());
                }
                if self.eat(&TokenKind::RParen) {
                    break;
                }
                self.expect(&TokenKind::Comma, "',' between codec arguments")?;
            }
        }
        Ok(CodecSpec { name, args })
    }

    /**
     * A key of the storage clause, kept as written ([`StorageKey`]): a parenthesized list
     * of several expressions or none (`(a, b)`, `()`), whose elements are the key, or one
     * expression in parentheses or not (`(a)`, `a`, `cityhash64(a)`, `tuple(a, b)`,
     * `(a,)`). the engine prints a key as written, and the storage resolves the items of
     * any form (`coordinator_storage::resolve_sorting_key`).
     *
     * # Errors
     *
     * Returns a parse error when the expression fails to parse.
     */
    fn parse_storage_key(&mut self) -> Result<StorageKey> {
        let first = self.pos;
        let mut expr = self.parse_expr()?;
        let last = self.pos - 1;
        // `Expr` implements `Drop`, so the list is taken out of it rather than moved.
        if let Expr::Parenthesized(list) = &mut expr
            && list.len() != 1
        {
            return Ok(StorageKey {
                elements: std::mem::take(list),
                parenthesized: true,
            });
        }
        // `(a)` parses as `a` itself: the tokens tell whether it was in parentheses. The
        // parentheses of a one-element tuple `(a,)` or a subquery are their own.
        let parenthesized = !matches!(expr, Expr::Parenthesized(_) | Expr::Subquery(_))
            && self.encloses(first, last);
        Ok(StorageKey {
            elements: vec![expr],
            parenthesized,
        })
    }

    /**
     * `name = literal`, one entry of a `SETTINGS` list. The literal is a number with an
     * optional sign, a string, `true`, `false`, or `NULL`.
     *
     * # Errors
     *
     * Returns a parse error for a missing name or `=`, or a value that is none of those.
     */
    fn parse_setting(&mut self) -> Result<Setting> {
        let name = self.parse_ident()?;
        self.expect(&TokenKind::Eq, "'=' after setting name")?;
        let negative = self.eat(&TokenKind::Minus);
        if !negative {
            self.eat(&TokenKind::Plus);
        }
        if let Some(number) = self.take_number(negative) {
            return Ok(Setting {
                name,
                value: Literal::Number(number),
            });
        }
        if negative {
            return self.error("expected a number after sign in setting value");
        }
        let value = match self.kind().clone() {
            TokenKind::Str(s) => Literal::Text(s),
            TokenKind::Keyword(Keyword::Null) => Literal::Null,
            _ if self.at_ident_eq("true") => Literal::True,
            _ if self.at_ident_eq("false") => Literal::False,
            _ => return self.error("expected a literal setting value"),
        };
        self.bump();
        Ok(Setting { name, value })
    }

    /**
     * `name = literal[, name = literal ...]`: the entries of a `SETTINGS` list, of
     * `MODIFY SETTING`, or of `SET`, at least one.
     *
     * # Errors
     *
     * Returns a parse error for a malformed entry (see [`Parser::parse_setting`]).
     */
    pub(crate) fn parse_setting_list(&mut self) -> Result<Vec<Setting>> {
        let mut settings = vec![self.parse_setting()?];
        while self.eat(&TokenKind::Comma) {
            settings.push(self.parse_setting()?);
        }
        Ok(settings)
    }

    /**
     * An optional parenthesized argument list after a name (`Text()`, `text(a, 2)`):
     * empty when there are no parentheses, or nothing between them.
     *
     * # Errors
     *
     * Returns a parse error for an argument that fails to parse or a missing `)`;
     * `what` names the list in the message.
     */
    fn parse_opt_call_args(&mut self, what: &str) -> Result<Vec<Expr>> {
        let mut args = Vec::new();
        if !self.eat(&TokenKind::LParen) {
            return Ok(args);
        }
        if !self.check(&TokenKind::RParen) {
            loop {
                args.push(self.parse_expr()?);
                if !self.eat(&TokenKind::Comma) {
                    break;
                }
            }
        }
        self.expect(&TokenKind::RParen, &format!("')' after {what}"))?;
        Ok(args)
    }

    /**
     * The parenthesized column-definition / table-constraint list, then the table options.
     * A list entry is a table constraint when it starts with `CONSTRAINT`, `PRIMARY`,
     * `UNIQUE`, `CHECK`, or `FOREIGN`; anything else is a column definition.
     *
     * # Errors
     *
     * Returns a parse error for a missing `(` / `)` or a
     * malformed entry or option.
     */
    fn parse_table_columns_body(&mut self) -> Result<CreateTableBody> {
        self.expect(&TokenKind::LParen, "'(' or AS in CREATE TABLE")?;
        let mut columns = Vec::new();
        let mut constraints = Vec::new();
        loop {
            if self.eat_kw(Keyword::Index) {
                constraints.push(TableConstraint {
                    name: None,
                    kind: TableConstraintKind::Index(self.parse_index_declaration()?),
                });
            } else if self.at_ident_eq("projection") && self.kw_at(3) == Some(Keyword::Select) {
                self.bump();
                constraints.push(TableConstraint {
                    name: None,
                    kind: TableConstraintKind::Projection(self.parse_projection_declaration()?),
                });
            } else if self.at_table_constraint_start() {
                constraints.push(self.parse_table_constraint()?);
            } else {
                columns.push(self.parse_column_def()?);
            }
            if !self.eat(&TokenKind::Comma) {
                break;
            }
        }
        self.expect(&TokenKind::RParen, "')' after CREATE TABLE column list")?;
        self.parse_table_options()?;
        Ok(CreateTableBody::Columns {
            columns,
            constraints,
        })
    }

    /** Parse the simple SELECT that defines a per-part ordering or aggregate. */
    fn parse_projection_declaration(&mut self) -> Result<crate::ProjectionDeclaration> {
        use crate::ProjectionAggregateKind as Agg;
        let name = self.parse_ident()?;
        self.expect(&TokenKind::LParen, "'(' before projection SELECT")?;
        self.expect_kw(Keyword::Select)?;
        let wildcard = self.eat(&TokenKind::Star);
        let mut selected = Vec::new();
        let mut aggregates = Vec::new();
        if !wildcard {
            loop {
                let item = self.parse_ident()?;
                if self.eat(&TokenKind::LParen) {
                    let kind = match item.to_ascii_lowercase().as_str() {
                        "count" => Agg::Count,
                        "sum" => Agg::Sum,
                        "min" => Agg::Min,
                        "max" => Agg::Max,
                        _ => return self.error("unsupported projection aggregate"),
                    };
                    let argument = if kind == Agg::Count
                        && (self.eat(&TokenKind::Star) || self.check(&TokenKind::RParen))
                    {
                        None
                    } else {
                        Some(self.parse_ident()?)
                    };
                    aggregates.push((kind, argument));
                    self.expect(&TokenKind::RParen, "')' after aggregate argument")?;
                } else {
                    selected.push(item);
                }
                if !self.eat(&TokenKind::Comma) {
                    break;
                }
            }
        }
        let grouped = !aggregates.is_empty();
        self.expect_kw(if grouped {
            Keyword::Group
        } else {
            Keyword::Order
        })?;
        self.expect_kw(Keyword::By)?;
        let mut keys = vec![self.parse_ident()?];
        while self.eat(&TokenKind::Comma) {
            keys.push(self.parse_ident()?);
        }
        if !wildcard
            && (selected.len() != keys.len()
                || keys
                    .iter()
                    .any(|key| !selected.iter().any(|item| key.eq_ignore_ascii_case(item))))
        {
            return self.error("projection SELECT must include each key once");
        }
        self.expect(&TokenKind::RParen, "')' after projection keys")?;
        let id = self.parse_metadata_uuid()?;
        Ok(crate::ProjectionDeclaration {
            name,
            keys,
            aggregates,
            id,
        })
    }

    /** Read a table-level FOREIGN KEY and both of its optional referential actions. */
    fn parse_foreign_key(&mut self) -> Result<crate::ForeignKey> {
        self.expect_kw(Keyword::Foreign)?;
        self.expect_kw(Keyword::Key)?;
        let columns = self.parse_paren_name_list()?;
        self.expect_kw(Keyword::References)?;
        let references = self.parse_qualified_name()?;
        let referenced_uuid = self.parse_metadata_uuid()?;
        let referenced_columns = self.parse_paren_name_list()?;
        let mut on_delete = crate::ReferentialAction::NoAction;
        let mut on_update = crate::ReferentialAction::NoAction;
        while self.eat_kw(Keyword::On) {
            let delete = if self.eat_kw(Keyword::Delete) {
                true
            } else {
                self.expect_kw(Keyword::Update)?;
                false
            };
            let action = if self.eat_kw(Keyword::Set) {
                if self.eat_kw(Keyword::Null) {
                    crate::ReferentialAction::SetNull
                } else {
                    self.expect_kw(Keyword::Default)?;
                    crate::ReferentialAction::SetDefault
                }
            } else if self.eat_kw(Keyword::No) {
                self.expect_kw(Keyword::Action)?;
                crate::ReferentialAction::NoAction
            } else if self.eat_kw(Keyword::Cascade) {
                crate::ReferentialAction::Cascade
            } else if self.eat_kw(Keyword::Restrict) {
                crate::ReferentialAction::Restrict
            } else {
                return self.error("expected a referential action");
            };
            if delete {
                on_delete = action;
            } else {
                on_update = action;
            }
        }
        Ok(crate::ForeignKey {
            columns,
            references,
            referenced_uuid,
            referenced_columns,
            on_delete,
            on_update,
        })
    }

    /** Whether the current keyword starts a table constraint in a `CREATE TABLE` list. */
    fn at_table_constraint_start(&self) -> bool {
        matches!(
            self.kw(),
            Some(
                Keyword::Constraint
                    | Keyword::Primary
                    | Keyword::Unique
                    | Keyword::Check
                    | Keyword::Foreign
            )
        )
    }

    /** Reject unsupported table options after the column list. */
    fn parse_table_options(&mut self) -> Result<()> {
        if self.check_kw(Keyword::Without) {
            return self.error("unexpected WITHOUT");
        }
        Ok(())
    }

    /**
     * `name [type-name] [column-constraint...]`. Of the constraints, at most one is a
     * nullability modifier, `NULL` or `NOT NULL`:, the modifier is part
     * of the column's type (`a Int8 NULL` is `Nullable(Int8)`), so a second one is not
     * another constraint but a contradictory or repeated type. a
     * column has a type, or a `DEFAULT` or generation expression to take it from.
     *
     * # Errors
     *
     * Returns a parse error for a missing name, a malformed type or constraint, a
     * second `NULL` / `NOT NULL` modifier, or a column with neither a type, a `DEFAULT`
     * nor `AS (expr)`: `SYNTAX_ERROR` at its name, or `INCOMPLETE_INPUT` when the
     * statement ends after it (`CREATE TABLE t(a`, `CHANGE TABLE t ADD COLUMN c`), so
     * that a client reads on.
     *
     * # Examples
     *
     * ```
     * use coordinator_sql::parse;
     * use coordinator_types::ErrorCode;
     *
     * assert!(parse("CREATE TABLE t(a Int64, b DEFAULT 1, c ALIAS (a + 1))").is_ok());
     * assert_eq!(parse("CREATE TABLE t(a, b Int64)").unwrap_err().error_code(), ErrorCode::SyntaxError);
     * ```
     */
    fn parse_column_def(&mut self) -> Result<ColumnDef> {
        let name_pos = self.pos;
        let name = self.parse_ident()?;
        // `GENERATED` may be a type word, but `GENERATED ALWAYS` starts the generated
        // column of a column without a type.
        let generated = (self.kw() == Some(Keyword::Generated)
            && self.kw_at(1) == Some(Keyword::Always))
            || self.check_kw(Keyword::Realized)
            || self.at_ident_eq("alias");
        let type_name = if self.at_type_word() && !generated && !self.at_column_constraint_start() {
            Some(self.parse_type_name()?)
        } else {
            None
        };
        let mut constraints = Vec::new();
        let mut nullability = false;
        let mut ttl = false;
        while self.at_column_constraint_start() {
            let constraint = self.parse_column_constraint()?;
            if matches!(
                constraint.kind,
                ColumnConstraintKind::Null | ColumnConstraintKind::NotNull
            ) {
                if nullability {
                    return self.error("a column takes one NULL or NOT NULL modifier");
                }
                nullability = true;
            }
            if matches!(constraint.kind, ColumnConstraintKind::Ttl(_)) {
                if ttl {
                    return self.error("a column takes one TTL expression");
                }
                ttl = true;
            }
            constraints.push(constraint);
        }
        let typed = type_name.is_some()
            || constraints.iter().any(|c| {
                matches!(
                    c.kind,
                    ColumnConstraintKind::Default(_) | ColumnConstraintKind::Generated { .. }
                )
            });
        if !typed {
            let pos = if matches!(self.kind(), TokenKind::Eof) {
                self.pos
            } else {
                name_pos
            };
            return self.error_at(
                pos,
                &format!("column {name} needs a type, a DEFAULT or AS (expr)"),
            );
        }
        Ok(ColumnDef {
            name,
            type_name,
            constraints,
        })
    }

    /**
     * Whether the current keyword starts a column constraint (`AS` opens the short
     * `AS (expr)` generated-column form).
     */
    fn at_column_constraint_start(&self) -> bool {
        self.check_kw(Keyword::Realized)
            || self.at_ident_eq("alias")
            || self.at_ident_eq("ttl")
            || self.at_ident_eq("codec")
            || matches!(
                self.kw(),
                Some(
                    Keyword::Constraint
                        | Keyword::Primary
                        | Keyword::Not
                        | Keyword::Null
                        | Keyword::Unique
                        | Keyword::Check
                        | Keyword::Default
                        | Keyword::Collate
                        | Keyword::References
                        | Keyword::Generated
                        | Keyword::As
                )
            )
    }

    /**
     * One column constraint with its optional `CONSTRAINT name` label.
     *
     * # Errors
     *
     * Returns a parse error when the label or the
     * constraint fails to parse.
     */
    fn parse_column_constraint(&mut self) -> Result<ColumnConstraint> {
        let name = if self.eat_kw(Keyword::Constraint) {
            Some(self.parse_ident()?)
        } else {
            None
        };
        let kind = self.parse_column_constraint_kind()?;
        if name.is_some() && matches!(kind, ColumnConstraintKind::PrimaryKey) {
            return self.error("named PRIMARY KEY is not supported");
        }
        Ok(ColumnConstraint { name, kind })
    }

    /**
     * The constraint body after any `CONSTRAINT name` label, chosen by its leading keyword.
     *
     * # Errors
     *
     * Returns a parse error when no column constraint
     * starts here or its body is malformed.
     */
    fn parse_column_constraint_kind(&mut self) -> Result<ColumnConstraintKind> {
        if self.check_kw(Keyword::Realized) || self.at_ident_eq("alias") {
            let stored = self.check_kw(Keyword::Realized);
            self.bump();
            return Ok(ColumnConstraintKind::Generated {
                expr: self.parse_expr()?,
                stored,
            });
        }
        if self.at_ident_eq("ttl") {
            self.bump();
            return Ok(ColumnConstraintKind::Ttl(self.parse_expr()?));
        }
        if self.at_ident_eq("codec") {
            self.bump();
            self.expect(&TokenKind::LParen, "'(' after CODEC")?;
            let mut codecs = Vec::new();
            loop {
                codecs.push(self.parse_codec_spec()?);
                if self.eat(&TokenKind::RParen) {
                    break;
                }
                self.expect(&TokenKind::Comma, "',' between codecs")?;
            }
            return Ok(ColumnConstraintKind::Codec(codecs));
        }
        match self.kw() {
            Some(Keyword::Primary) => {
                self.bump();
                self.expect_kw(Keyword::Key)?;
                if matches!(
                    self.kw(),
                    Some(
                        Keyword::Asc
                            | Keyword::Desc
                            | Keyword::Autoincrement
                            | Keyword::On
                            | Keyword::Collate
                    )
                ) {
                    return self.error("unexpected modifier after PRIMARY KEY");
                }
                Ok(ColumnConstraintKind::PrimaryKey)
            }
            Some(Keyword::Not) => {
                self.bump();
                self.expect_kw(Keyword::Null)?;
                if self.check_kw(Keyword::On) {
                    return self.error("unexpected ON after NOT NULL");
                }
                Ok(ColumnConstraintKind::NotNull)
            }
            Some(Keyword::Null) => {
                self.bump();
                if self.check_kw(Keyword::On) {
                    return self.error("unexpected ON after NULL");
                }
                Ok(ColumnConstraintKind::Null)
            }
            Some(Keyword::Unique) => {
                self.bump();
                Ok(ColumnConstraintKind::Unique)
            }
            Some(Keyword::Check) => self.error("expected a named table CONSTRAINT for CHECK"),
            Some(Keyword::Default) => {
                self.bump();
                Ok(ColumnConstraintKind::Default(self.parse_default_value()?))
            }
            Some(Keyword::Collate) => self.error("Column COLLATE is not supported"),
            Some(Keyword::References) => self.error("unexpected REFERENCES"),
            Some(Keyword::Generated | Keyword::As) => self.error("expected REALIZED or ALIAS"),
            _ => self.error("expected a column constraint"),
        }
    }

    /**
     * The value after `DEFAULT`: any expression, parenthesized or not
     * (`DEFAULT 1 + 2`, `DEFAULT (1 + 2)`, `DEFAULT [1, 2]`, `DEFAULT abs(-1)`). At the
     * outermost level, `NOT NULL` ends the expression for the column's nullability
     * modifier (`a Int8 DEFAULT 1 NOT NULL`). Column COLLATE also ends parsing here
     * and is rejected by the column-constraint parser.
     *
     * A literal, also inside parentheses or after a sign (`DEFAULT -1`, `DEFAULT
     * (5)`), is a [`DefaultValue::Literal`]. Any other expression is a
     * [`DefaultValue::Expr`] with its text as written. A double-quoted name in it names a
     * column of the row, as anywhere else.
     *
     * # Errors
     *
     * Returns a parse error when no expression follows `DEFAULT` or it is malformed.
     *
     * # Examples
     *
     * ```
     * use coordinator_sql::parse;
     *
     * assert!(parse("CREATE TABLE t(a Array(UInt8) DEFAULT [1, 2], b Int8 DEFAULT 1 + 2 NOT NULL)").is_ok());
     * ```
     */
    fn parse_default_value(&mut self) -> Result<DefaultValue> {
        let first = self.pos;
        let outer = self.column_default.replace(self.nesting);
        let parsed = self.parse_expr();
        self.column_default = outer;
        let expr = parsed?;
        let last = self.pos - 1;
        // `(e)` parses as `e` itself, so `DEFAULT (1)` is the literal; a `Parenthesized`
        // here is a tuple, `(1, 'x')` or `(1,)`.
        match &expr {
            Expr::Literal(literal) => return Ok(DefaultValue::Literal(literal.clone())),
            Expr::Unary {
                op: UnaryOp::Positive,
                expr,
            } if matches!(**expr, Expr::Literal(Literal::Number(_))) => {
                let Expr::Literal(literal) = &**expr else {
                    unreachable!("matched a number literal")
                };
                return Ok(DefaultValue::Literal(literal.clone()));
            }
            _ => {}
        }
        // The text without the parentheses around the whole expression: `1 + 2` for
        // `DEFAULT (1 + 2)`. The parentheses of a tuple or a subquery are its own.
        let wrapped = !matches!(expr, Expr::Parenthesized(_) | Expr::Subquery(_))
            && self.encloses(first, last);
        let (first, last) = if wrapped {
            (first + 1, last - 1)
        } else {
            (first, last)
        };
        let sql = self.src[self.tokens[first].start..self.tokens[last].end].to_string();
        Ok(DefaultValue::Expr {
            expr: Box::new(expr),
            sql,
        })
    }

    /**
     * Whether the tokens `first..=last` are one pair of parentheses around the rest: `(`
     * at `first` is closed by `)` at `last`, as in `(1 + 2)` but not `(1) + (2)`.
     *
     * # Returns
     *
     * `true` when the parenthesis at `first` closes at `last`.
     */
    fn encloses(&self, first: usize, last: usize) -> bool {
        if last <= first || self.tokens[first].kind != TokenKind::LParen {
            return false;
        }
        let mut depth = 0usize;
        for (i, token) in self.tokens[first..=last].iter().enumerate() {
            match token.kind {
                TokenKind::LParen => depth += 1,
                TokenKind::RParen => {
                    depth -= 1;
                    if depth == 0 {
                        return first + i == last;
                    }
                }
                _ => {}
            }
        }
        false
    }

    /**
     * One table constraint: `[CONSTRAINT name] {PRIMARY KEY|UNIQUE|CHECK|FOREIGN KEY} ...`.
     *
     * # Errors
     *
     * Returns a parse error when no table constraint starts
     * here or its body is malformed.
     */
    fn parse_table_constraint(&mut self) -> Result<TableConstraint> {
        let name = if self.eat_kw(Keyword::Constraint) {
            Some(self.parse_ident()?)
        } else {
            None
        };
        let kind = match self.kw() {
            Some(Keyword::Primary) => {
                self.bump();
                self.expect_kw(Keyword::Key)?;
                if name.is_some() {
                    return self.error("named PRIMARY KEY is not supported");
                }
                let columns = self.parse_indexed_column_list()?;
                if columns.iter().any(|c| c.order.is_some()) || self.check_kw(Keyword::On) {
                    return self.error("unexpected modifier in PRIMARY KEY");
                }
                TableConstraintKind::PrimaryKey { columns }
            }
            Some(Keyword::Unique) => {
                self.bump();
                let columns = self.parse_indexed_column_list()?;
                if columns.iter().any(|column| column.order.is_some()) {
                    return self.error("UNIQUE columns cannot specify a sort order");
                }
                TableConstraintKind::Unique { columns }
            }
            Some(Keyword::Check) => {
                if name.is_none() {
                    return self.error("expected CONSTRAINT name CHECK");
                }
                self.bump();
                let expr = self.parse_expr()?;
                TableConstraintKind::Check(expr)
            }
            Some(Keyword::Foreign) => TableConstraintKind::ForeignKey(self.parse_foreign_key()?),
            _ => return self.error("expected a table constraint"),
        };
        Ok(TableConstraint { name, kind })
    }

    /**
     * `(indexed-column, ...)` — a non-empty, parenthesized list (index, PK, UNIQUE, and
     * upsert targets).
     *
     * # Errors
     *
     * Returns a parse error for a missing parenthesis or a
     * malformed column.
     */
    pub(crate) fn parse_indexed_column_list(&mut self) -> Result<Vec<IndexedColumn>> {
        self.expect(&TokenKind::LParen, "'(' before indexed column list")?;
        let mut cols = vec![self.parse_indexed_column()?];
        while self.eat(&TokenKind::Comma) {
            cols.push(self.parse_indexed_column()?);
        }
        self.expect(&TokenKind::RParen, "')' after indexed column list")?;
        Ok(cols)
    }

    /**
     * One indexed column: an expression with optional `ASC`/`DESC`. A bare unqualified
     * column becomes [`IndexedColumnTarget::Name`], anything else
     * [`IndexedColumnTarget::Expr`].
     *
     * # Errors
     *
     * Returns a parse error when the expression fails to parse.
     */
    fn parse_indexed_column(&mut self) -> Result<IndexedColumn> {
        // `COLLATE` binds as an expression operator, so `a COLLATE x` lands as an
        // Expr(Collate) target rather than name+collation — semantically the same.
        let expr = self.parse_expr()?;
        if self.check_kw(Keyword::Collate) {
            return self.error("COLLATE is only supported in ORDER BY");
        }
        let order = self.parse_opt_sort_order();
        // `Expr` implements `Drop` (iterative teardown), so its fields can't be
        // moved out by pattern; match by reference and clone the bare column name
        // (cheap, and only for the plain-column case), else move the whole expr.
        let target = if let Expr::Column {
            schema: None,
            table: None,
            name,
            ..
        } = &expr
        {
            IndexedColumnTarget::Name(name.clone())
        } else {
            IndexedColumnTarget::Expr(expr)
        };
        Ok(IndexedColumn { target, order })
    }

    // --- CREATE INDEX ---------------------------------------------------------

    /** Bind all index DDL forms to the same block granularity. */
    fn parse_index_granularity(&mut self) -> Result<usize> {
        if !self.at_ident_eq("granularity") {
            return Ok(1);
        }
        self.bump();
        let size = self.tokens[self.pos]
            .text(self.src)
            .parse::<usize>()
            .ok()
            .filter(|n| *n != 0)
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::InvalidArgument,
                    "Index granularity must be a positive integer",
                )
            })?;
        self.bump();
        Ok(size)
    }

    fn parse_index_kind(&mut self) -> Result<IndexType> {
        if !self.at_ident_eq("type") {
            return self.error("expected TYPE in index declaration");
        }
        self.bump();
        let name = if self.eat_kw(Keyword::Set) {
            "set".to_owned()
        } else {
            self.parse_ident()?
        };
        let args = self.parse_opt_call_args("index type arguments")?;
        Ok(IndexType { name, args })
    }

    fn parse_index_declaration(&mut self) -> Result<IndexDeclaration> {
        let name = self.parse_ident()?;
        let expr = self.parse_expr()?;
        let kind = self.parse_index_kind()?;
        let explicit_granularity = self.at_ident_eq("granularity");
        let mut granularity = self.parse_index_granularity()?;
        if !explicit_granularity && kind.name.eq_ignore_ascii_case("vector_similarity") {
            granularity = 100_000_000;
        }
        let id = self.parse_metadata_uuid()?;
        if self.check_kw(Keyword::Where) {
            return Err(Error::new(
                ErrorCode::InvalidDefinition,
                "A data skipping index covers every row and cannot have a WHERE clause",
            ));
        }
        Ok(IndexDeclaration {
            name,
            expr,
            kind,
            granularity,
            id,
        })
    }

    /**
     * `[UNIQUE] INDEX [IF NOT EXISTS] name ON table (columns) [TYPE name[(args)]] [WHERE
     * expr]`, after `CREATE`.
     *
     * # Errors
     *
     * Returns a parse error when any part fails to parse.
     */
    fn parse_create_index(&mut self) -> Result<Statement> {
        let unique = self.eat_kw(Keyword::Unique);
        if unique {
            return self.unsupported("CREATE UNIQUE INDEX is not supported");
        }
        self.expect_kw(Keyword::Index)?;
        let if_not_exists = self.parse_if_not_exists()?;
        let name = self.parse_qualified_name()?;
        self.expect_kw(Keyword::On)?;
        let table = self.parse_qualified_name()?;
        let columns = self.parse_indexed_column_list()?;
        let kind = Some(self.parse_index_kind()?);
        let explicit_granularity = self.at_ident_eq("granularity");
        let mut granularity = self.parse_index_granularity()?;
        if !explicit_granularity
            && kind
                .as_ref()
                .is_some_and(|kind| kind.name.eq_ignore_ascii_case("vector_similarity"))
        {
            granularity = 100_000_000;
        }
        let where_clause = if self.eat_kw(Keyword::Where) {
            Some(self.parse_expr()?)
        } else {
            None
        };
        Ok(Statement::CreateIndex(Box::new(CreateIndex {
            if_not_exists,
            name,
            table,
            columns,
            kind,
            granularity,
            where_clause,
        })))
    }

    // --- CREATE VIEW ----------------------------------------------------------

    /**
     * `VIEW [IF NOT EXISTS] name [(columns)] AS select`, after `CREATE [TEMP]`.
     *
     * # Errors
     *
     * Returns a parse error when any part fails to parse.
     */
    fn parse_create_view(&mut self, temp: bool) -> Result<Statement> {
        self.expect_kw(Keyword::View)?;
        let if_not_exists = self.parse_if_not_exists()?;
        let name = self.parse_qualified_name()?;
        let uuid = self.parse_metadata_uuid()?;
        let columns = if self.check(&TokenKind::LParen) {
            Some(self.parse_paren_name_list()?)
        } else {
            None
        };
        self.expect_kw(Keyword::As)?;
        let select = self.parse_select()?;
        Ok(Statement::CreateView(Box::new(CreateView {
            uuid,
            temp,
            if_not_exists,
            name,
            columns,
            select: Box::new(select),
        })))
    }

    // --- DROP -----------------------------------------------------------------

    /**
     * Parse DROP DATABASE, DROP [TEMPORARY] TABLE, DROP VIEW, or DROP INDEX ... ON.
     * Table and database forms may carry SYNC to wait for physical removal.
     *
     * # Errors
     *
     * Returns a parse error for an unknown object kind,
     * `IF` without `EXISTS`, or a missing name.
     */
    pub(crate) fn parse_drop(&mut self) -> Result<Statement> {
        self.expect_kw(Keyword::Drop)?;
        if self.eat_kw(Keyword::Database) {
            let if_exists = self.parse_change_if_exists()?;
            let name = self.parse_ident()?;
            let sync = if self.at_ident_eq("sync") {
                self.bump();
                true
            } else {
                false
            };
            return Ok(Statement::DropDatabase(crate::DropDatabase {
                name,
                if_exists,
                sync,
            }));
        }
        let temporary = self.eat_kw(Keyword::Temporary);
        let kind = if self.eat_kw(Keyword::Table) {
            DropKind::Table
        } else if self.at_ident_eq("dictionary") {
            self.bump();
            DropKind::Dictionary
        } else if self.eat_kw(Keyword::Index) {
            DropKind::Index
        } else if self.eat_kw(Keyword::View) {
            DropKind::View
        } else if self.at_ident_eq("function") {
            if temporary {
                return self.error("A function cannot be temporary");
            }
            self.bump();
            DropKind::Function
        } else if self.check_kw(Keyword::Trigger) {
            return self.error("expected TABLE, VIEW, INDEX or FUNCTION after DROP");
        } else {
            return self.error("expected TABLE, INDEX, VIEW, DICTIONARY or FUNCTION after DROP");
        };
        let if_exists = if self.eat_kw(Keyword::If) {
            self.expect_kw(Keyword::Exists)?;
            true
        } else {
            false
        };
        let name = if kind == DropKind::Function {
            let ident = self.parse_ident()?;
            if self.check(&TokenKind::Dot) {
                return self.error("Function names cannot be qualified with a database");
            }
            crate::ast_stmt::QualifiedName::bare(ident)
        } else {
            self.parse_qualified_name()?
        };
        let table = if kind == DropKind::Index {
            self.expect_kw(Keyword::On)?;
            Some(self.parse_qualified_name()?)
        } else {
            None
        };
        let sync = if self.at_ident_eq("sync") {
            self.bump();
            true
        } else {
            false
        };
        Ok(Statement::Drop(crate::ast_ddl::Drop {
            temporary,
            table,
            sync,
            kind,
            if_exists,
            name,
        }))
    }

    // --- CHANGE TABLE ----------------------------------------------------------

    /**
     * `CHANGE TABLE name command [, command ...] [SETTINGS name = value [, ...]]`. `MODIFY`,
     * `SETTING` and `SETTINGS` are words, not keywords, as `SETTINGS` of `CREATE TABLE` is.
     *
     * # Errors
     *
     * Returns a parse error for any other command or a malformed operand. `MODIFY SETTING`
     * reads its list to the end, so a command after it is one as well.
     */
    pub(crate) fn parse_change_table(&mut self) -> Result<Statement> {
        self.expect_kw(Keyword::Change)?;
        self.expect_kw(Keyword::Table)?;
        let name = self.parse_qualified_name()?;
        let mut commands = vec![self.parse_change_command()?];
        while self.eat(&TokenKind::Comma) {
            commands.push(self.parse_change_command()?);
        }
        let settings = self.parse_query_settings()?;
        Ok(Statement::ChangeTable(Box::new(ChangeTable {
            name,
            commands,
            settings,
        })))
    }

    /**
     * One command of `CHANGE TABLE`.
     *
     * # Errors
     *
     * Returns a parse error for an unknown command or a malformed operand.
     */
    fn parse_change_command(&mut self) -> Result<ChangeCommand> {
        if self.eat_kw(Keyword::Rename) {
            if self.eat_kw(Keyword::To) {
                return self.error("Use RENAME TABLE to rename a table");
            }
            let keyword = self.eat_kw(Keyword::Column);
            let if_exists = self.parse_change_if_exists()?;
            let from = self.parse_ident()?;
            self.expect_kw(Keyword::To)?;
            let to = self.parse_ident()?;
            return Ok(ChangeCommand::RenameColumn {
                from,
                to,
                if_exists,
                keyword,
            });
        }
        if self.eat_kw(Keyword::Add) {
            if self.at_ident_eq("projection") {
                self.bump();
                let if_not_exists = self.parse_if_not_exists()?;
                return Ok(ChangeCommand::AddProjection {
                    projection: self.parse_projection_declaration()?,
                    if_not_exists,
                });
            }
            if self.eat_kw(Keyword::Index) {
                let if_not_exists = self.parse_if_not_exists()?;
                return Ok(ChangeCommand::AddIndex {
                    index: self.parse_index_declaration()?,
                    if_not_exists,
                });
            }
            self.expect_kw(Keyword::Column)?;
            let keyword = true;
            let if_not_exists =
                self.kw() == Some(Keyword::If) && self.kw_at(1) == Some(Keyword::Not);
            if if_not_exists {
                self.bump();
                self.bump();
                self.expect_kw(Keyword::Exists)?;
            }
            let def = self.parse_column_def()?;
            if def
                .constraints
                .iter()
                .any(|c| matches!(c.kind, ColumnConstraintKind::PrimaryKey))
            {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    "Cannot specify PRIMARY KEY in CHANGE TABLE ... ADD COLUMN. The primary key can only be defined when the table is created.",
                ));
            }
            let position = self.parse_column_position()?;
            return Ok(ChangeCommand::AddColumn {
                def,
                if_not_exists,
                position,
                keyword,
            });
        }
        if self.eat_kw(Keyword::Drop) {
            if self.at_ident_eq("projection") {
                self.bump();
                let if_exists = self.parse_change_if_exists()?;
                return Ok(ChangeCommand::DropProjection {
                    name: self.parse_ident()?,
                    if_exists,
                });
            }
            if self.eat_kw(Keyword::Index) {
                let if_exists = self.parse_change_if_exists()?;
                return Ok(ChangeCommand::DropIndex {
                    name: self.parse_ident()?,
                    if_exists,
                });
            }
            let keyword = self.eat_kw(Keyword::Column);
            let if_exists = self.parse_change_if_exists()?;
            let name = self.parse_ident()?;
            return Ok(ChangeCommand::DropColumn {
                name,
                if_exists,
                keyword,
            });
        }
        if self.eat_kw(Keyword::Delete) {
            self.expect_kw(Keyword::Where)?;
            return Ok(ChangeCommand::Delete {
                selection: self.parse_expr()?,
            });
        }
        if self.at_ident_eq("clear") {
            self.bump();
            self.expect_kw(Keyword::Index)?;
            let if_exists = self.parse_change_if_exists()?;
            return Ok(ChangeCommand::ClearIndex {
                name: self.parse_ident()?,
                if_exists,
            });
        }
        if self.at_ident_eq("realize") {
            self.bump();
            if self.at_ident_eq("projection") {
                self.bump();
                let if_exists = self.parse_change_if_exists()?;
                return Ok(ChangeCommand::RealizeProjection {
                    name: self.parse_ident()?,
                    if_exists,
                });
            }
            if self.eat_kw(Keyword::Index) {
                let if_exists = self.parse_change_if_exists()?;
                return Ok(ChangeCommand::RealizeIndex {
                    name: self.parse_ident()?,
                    if_exists,
                });
            }
            if !self.at_ident_eq("ttl") {
                return self.error("expected INDEX, PROJECTION or TTL after REALIZE");
            }
            self.bump();
            return Ok(ChangeCommand::RealizeTtl);
        }
        if self.at_ident_eq("remove") {
            self.bump();
            if !self.at_ident_eq("ttl") {
                return self.error("expected TTL after REMOVE");
            }
            self.bump();
            return Ok(ChangeCommand::RemoveTtl);
        }
        let lightweight = self.at_ident_eq("lightweight");
        if lightweight {
            self.bump();
        }
        if self.eat_kw(Keyword::Update) {
            let mut assignments = Vec::new();
            loop {
                let name = self.parse_column_name()?;
                self.expect(&TokenKind::Eq, "'=' after a column in UPDATE")?;
                assignments.push((name, self.parse_expr()?));
                if !self.eat(&TokenKind::Comma) {
                    break;
                }
            }
            self.expect_kw(Keyword::Where)?;
            return Ok(ChangeCommand::Update {
                assignments,
                selection: self.parse_expr()?,
                lightweight,
            });
        }
        if lightweight {
            return self.error("expected UPDATE after LIGHTWEIGHT");
        }
        if self.at_ident_eq("modify") {
            self.bump();
            if self.eat_kw(Keyword::Column) {
                let if_exists = self.parse_change_if_exists()?;
                let removes_ttl = self.at_ident()
                    && self
                        .tokens
                        .get(self.pos + 1)
                        .is_some_and(|token| token.text(self.src).eq_ignore_ascii_case("remove"))
                    && self
                        .tokens
                        .get(self.pos + 2)
                        .is_some_and(|token| token.text(self.src).eq_ignore_ascii_case("ttl"));
                if removes_ttl {
                    let name = self.parse_ident()?;
                    self.mark_keyword(self.pos);
                    self.mark_keyword(self.pos + 1);
                    self.bump();
                    self.bump();
                    return Ok(ChangeCommand::RemoveColumnTtl { name, if_exists });
                }
                let def = self.parse_modify_column_def()?;
                if def
                    .constraints
                    .iter()
                    .any(|c| matches!(c.kind, ColumnConstraintKind::PrimaryKey))
                {
                    return Err(Error::new(
                        ErrorCode::InvalidArgument,
                        "Cannot specify PRIMARY KEY in CHANGE TABLE ... MODIFY COLUMN. The primary key can only be defined when the table is created.",
                    ));
                }
                let position = self.parse_column_position()?;
                return Ok(ChangeCommand::ModifyColumn {
                    def,
                    if_exists,
                    position,
                });
            }
            if self.at_ident_eq("ttl") {
                self.bump();
                return Ok(ChangeCommand::ModifyTtl(self.parse_ttl_rules()?));
            }
            if !self.at_ident_eq("setting") {
                return self.error("expected COLUMN, TTL or SETTING after MODIFY");
            }
            self.bump();
            return Ok(ChangeCommand::ModifySetting(self.parse_setting_list()?));
        }
        self.error(
            "expected ADD, CLEAR, DELETE, DROP, LIGHTWEIGHT UPDATE, MODIFY, REALIZE, REMOVE, RENAME or UPDATE in CHANGE TABLE",
        )
    }

    /** An optional `IF EXISTS` of a command of `CHANGE TABLE`. */
    fn parse_change_if_exists(&mut self) -> Result<bool> {
        if !self.eat_kw(Keyword::If) {
            return Ok(false);
        }
        self.expect_kw(Keyword::Exists)?;
        Ok(true)
    }

    /**
     * A column definition of `MODIFY COLUMN`, which may be a name alone before `SETTINGS`, as
     * The engine reads it: nothing changes then, and the statement's settings still count.
     *
     * # Errors
     *
     * Returns a parse error for a malformed definition; a name alone anywhere else is one.
     */
    fn parse_modify_column_def(&mut self) -> Result<ColumnDef> {
        let settings = self.kind_at(1) == &TokenKind::Ident
            && self.tokens[(self.pos + 1).min(self.tokens.len() - 1)]
                .text(self.src)
                .eq_ignore_ascii_case("settings")
            && matches!(self.kind_at(3), TokenKind::Eq);
        if self.at_ident() && settings {
            let name = self.parse_ident()?;
            return Ok(ColumnDef {
                name,
                type_name: None,
                constraints: Vec::new(),
            });
        }
        self.parse_column_def()
    }

    /**
     * An optional `FIRST` or `AFTER name` of `ADD COLUMN` or `MODIFY COLUMN`.
     *
     * # Errors
     *
     * Returns a parse error for an `AFTER` with no name.
     */
    fn parse_column_position(&mut self) -> Result<Option<ColumnPosition>> {
        if self.eat_kw(Keyword::First) {
            return Ok(Some(ColumnPosition::First));
        }
        if self.eat_kw(Keyword::After) {
            return Ok(Some(ColumnPosition::After(self.parse_ident()?)));
        }
        Ok(None)
    }

    // --- shared constraint helpers (also used by DML) -------------------------

    /** An optional `ASC` / `DESC`. */
    pub(crate) fn parse_opt_sort_order(&mut self) -> Option<SortOrder> {
        if self.eat_kw(Keyword::Asc) {
            Some(SortOrder::Asc)
        } else if self.eat_kw(Keyword::Desc) {
            Some(SortOrder::Desc)
        } else {
            None
        }
    }
}
