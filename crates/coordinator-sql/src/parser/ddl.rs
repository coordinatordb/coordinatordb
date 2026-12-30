/*! Native DDL parsing for tables, indexes, views, databases, and column changes. */

use crate::ast_ddl::{
    AlterCommand, AlterSequence, AlterTable, CodecSpec, ColumnConstraint, ColumnConstraintKind,
    ColumnDef, ColumnPosition, CreateFunction, CreateFunctionBody, CreateIndex,
    CreateMaterializedView, CreateSequence, CreateTable, CreateTableBody, CreateTrigger,
    CreateView, DefaultValue, DropKind, EngineSpec, FunctionParam, IdentityKind, IdentitySpec,
    IndexDeclaration, IndexType, IndexedColumn, IndexedColumnTarget, PartitionMoveTarget,
    PartitionTarget, RefreshInterval, RefreshMaterializedView, RefreshMode, RefreshSchedule,
    RefreshTrigger, SequenceOptions, Setting, StorageClause, StorageKey, TableConstraint,
    TableConstraintKind, TriggerAction, TriggerEvent, TriggerLevel, TriggerTiming, TtlAction,
    TtlRule,
};
use crate::ast_expr::{Expr, Literal, UnaryOp};
use crate::ast_select::SortOrder;
use crate::ast_stmt::{QualifiedName, Statement};
use crate::keyword::Keyword;
use crate::parser::Parser;
use crate::token::TokenKind;
use coordinator_types::{Error, ErrorCode, Result};

impl<'a> Parser<'a> {
    /** Read the explicit UUID preserved in Atomic metadata. */
    pub(crate) fn parse_metadata_uuid(&mut self) -> Result<Option<u128>> {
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
            return self.parse_create_function(or_replace, temp);
        }

        if self.at_ident_eq("materialized") {
            if temp {
                return self.error("A materialized view cannot be temporary");
            }
            return self.parse_create_materialized_view(or_replace);
        }

        if self.check_kw(Keyword::View) {
            return self.parse_create_view(or_replace, temp);
        }

        if self.check_kw(Keyword::Trigger) {
            if temp {
                return self.error(
                    "TEMPORARY is not written on CREATE TRIGGER; triggers on TEMPORARY tables are automatically session-scoped",
                );
            }
            return self.parse_create_trigger(or_replace);
        }

        if self.at_ident_eq("procedure") {
            if temp {
                return self.error("A stored procedure cannot be temporary");
            }
            return self.parse_create_procedure(or_replace);
        }

        if or_replace {
            return self.error(
                "OR REPLACE is only supported for CREATE FUNCTION, VIEW, MATERIALIZED VIEW, TRIGGER, or PROCEDURE",
            );
        }

        if self.at_ident_eq("user") {
            if temp {
                return self.error("A user cannot be temporary");
            }
            return self.parse_create_user();
        }

        if self.at_ident_eq("role") {
            if temp {
                return self.error("A role cannot be temporary");
            }
            return self.parse_create_role();
        }

        if self.check_kw(Keyword::Row) && self.peek_ident_eq(1, "policy") {
            if temp {
                return self.error("A row policy cannot be temporary");
            }
            return self.parse_create_row_policy();
        }

        if self.peek_ident_eq(0, "settings") && self.peek_ident_eq(1, "profile") {
            if temp {
                return self.error("A settings profile cannot be temporary");
            }
            return self.parse_create_settings_profile();
        }

        if self.peek_ident_eq(0, "quota") {
            if temp {
                return self.error("A quota cannot be temporary");
            }
            return self.parse_create_quota();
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

        if self.at_ident_eq("sequence") {
            return self.parse_create_sequence(temp);
        }
        if self.check_kw(Keyword::Table) {
            return self.parse_create_table(temp);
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
    pub(crate) fn parse_if_not_exists(&mut self) -> Result<bool> {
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
                            order_by: Vec::new(),
                            within_group: false,
                            null_treatment: None,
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
            if clause.partition_by.is_none() && self.check_kw(Keyword::Partition) {
                self.bump();
                self.expect_kw(Keyword::By)?;
                clause.partition_by = Some(self.parse_storage_key()?);
            } else if clause.primary_key.is_none() && self.check_kw(Keyword::Primary) {
                self.bump();
                self.expect_kw(Keyword::Key)?;
                clause.primary_key = Some(self.parse_storage_key()?);
            } else if clause.order_by.is_none() && self.check_kw(Keyword::Order) {
                self.bump();
                self.expect_kw(Keyword::By)?;
                clause.order_by = Some(self.parse_storage_key()?);
            } else if clause.sample_by.is_none() && self.check_kw(Keyword::Sample) {
                self.bump();
                self.expect_kw(Keyword::By)?;
                clause.sample_by = Some(self.parse_expr()?);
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
     * statement ends after it (`CREATE TABLE t(a`, `ALTER TABLE t ADD COLUMN c`), so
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
        // `GENERATED` may be a type word, but `GENERATED ALWAYS` / `GENERATED BY` starts
        // a generated/identity column constraint.
        let generated = (self.kw() == Some(Keyword::Generated)
            && matches!(self.kw_at(1), Some(Keyword::Always | Keyword::By)))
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
                    ColumnConstraintKind::Default(_)
                        | ColumnConstraintKind::Generated { .. }
                        | ColumnConstraintKind::Collate(_)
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
            || self.at_ident_eq("auto_increment")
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
                        | Keyword::Autoincrement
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
        if self.at_ident_eq("auto_increment") || self.check_kw(Keyword::Autoincrement) {
            self.mark_keyword(self.pos);
            self.bump();
            let (sequence_name, sequence_uuid) = self.parse_identity_metadata_sequence()?;
            return Ok(ColumnConstraintKind::Identity(IdentitySpec {
                kind: IdentityKind::AutoIncrement,
                options: SequenceOptions::default(),
                sequence_name,
                sequence_uuid,
            }));
        }
        match self.kw() {
            Some(Keyword::Primary) => {
                self.bump();
                self.expect_kw(Keyword::Key)?;
                if matches!(
                    self.kw(),
                    Some(Keyword::Asc | Keyword::Desc | Keyword::On | Keyword::Collate)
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
            Some(Keyword::Collate) => {
                self.bump();
                let locale = self.parse_string_literal()?;
                if let Err(err) = coordinator_collation::check_name(&locale)
                    && self.collation_error.is_none()
                {
                    self.collation_error = Some(err);
                }
                Ok(ColumnConstraintKind::Collate(locale))
            }
            Some(Keyword::References) => self.error("unexpected REFERENCES"),
            Some(Keyword::Generated) => self.parse_generated_identity_constraint(),
            Some(Keyword::As) => self.error("expected REALIZED or ALIAS"),
            _ => self.error("expected a column constraint"),
        }
    }

    /**
     * The value after `DEFAULT`: any expression, parenthesized or not
     * (`DEFAULT 1 + 2`, `DEFAULT (1 + 2)`, `DEFAULT [1, 2]`, `DEFAULT abs(-1)`). At the
     * outermost level, `NOT NULL` ends the expression for the column's nullability
     * modifier (`a Int8 DEFAULT 1 NOT NULL`). Column `COLLATE` also ends parsing here
     * and is parsed as a column constraint.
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

    // --- CREATE FUNCTION ------------------------------------------------------

    /**
     * Parse scalar lambda UDF, SQL UDTF (`RETURNS TABLE (...) AS $$ SELECT ... $$`),
     * or SQL UDAF (`RETURNS R AGGREGATE (INIT = ..., STEP = ..., MERGE = ...[, FINALIZE = ...])`).
     *
     * # Errors
     *
     * Returns a parse error when any clause is missing, duplicated, or malformed.
     */
    fn parse_create_function(&mut self, or_replace: bool, temp: bool) -> Result<Statement> {
        self.mark_keyword(self.pos);
        self.bump(); // function
        let if_not_exists = self.parse_if_not_exists()?;
        if or_replace && if_not_exists {
            return self.error("OR REPLACE and IF NOT EXISTS cannot be used together");
        }
        let name = self.parse_ident()?;
        if self.check(&TokenKind::Dot) {
            return self.error("Function names cannot be qualified with a database");
        }

        // Scalar lambda UDF: `CREATE [OR REPLACE] [TEMPORARY] FUNCTION [IF NOT EXISTS] name AS (params) -> expr`
        if self.eat_kw(Keyword::As) {
            let expr = self.parse_expr()?;
            let Expr::Lambda { parameters, body } = &expr else {
                return Err(Error::new(
                    ErrorCode::SyntaxError,
                    "CREATE FUNCTION ... AS requires a lambda expression: (params) -> expr",
                ));
            };
            return Ok(Statement::CreateFunction(Box::new(CreateFunction {
                or_replace,
                temp,
                if_not_exists,
                name,
                body: CreateFunctionBody::Scalar {
                    parameters: parameters.clone(),
                    body: body.clone(),
                },
            })));
        }

        // Typed UDTF or UDAF: `name(p1 T1, ...) RETURNS ...`
        if !self.check(&TokenKind::LParen) {
            return self.error("expected AS or parameter list (...) after function name");
        }
        let parameters = self.parse_function_param_list(true)?;
        if !self.at_ident_eq("returns") {
            return self.error("expected RETURNS after function parameter list");
        }
        self.mark_keyword(self.pos);
        self.bump(); // returns

        if self.eat_kw(Keyword::Table) {
            // SQL UDTF: `RETURNS TABLE (c1 R1, ...) AS $$ SELECT ... $$`
            let returns = self.parse_function_param_list(false)?;
            self.expect_kw(Keyword::As)?;
            let body = match self.kind().clone() {
                TokenKind::Str(sql_text) => {
                    self.bump();
                    let mut parsed = crate::parse(&sql_text)?;
                    if parsed.statements.len() != 1 {
                        return self.error(
                            "CREATE FUNCTION ... RETURNS TABLE body must contain a single SELECT statement",
                        );
                    }
                    match parsed.statements.remove(0) {
                        Statement::Select(select) => select,
                        _ => {
                            return self.error(
                                "CREATE FUNCTION ... RETURNS TABLE body must be a SELECT statement",
                            );
                        }
                    }
                }
                TokenKind::LParen => {
                    self.bump();
                    let select = self.parse_select()?;
                    self.expect(&TokenKind::RParen, ")")?;
                    Box::new(select)
                }
                _ if self.check_kw(Keyword::Select) || self.check_kw(Keyword::With) => {
                    Box::new(self.parse_select()?)
                }
                _ => {
                    return self
                        .error("CREATE FUNCTION ... RETURNS TABLE requires AS $$ SELECT ... $$");
                }
            };
            return Ok(Statement::CreateFunction(Box::new(CreateFunction {
                or_replace,
                temp,
                if_not_exists,
                name,
                body: CreateFunctionBody::Table {
                    parameters,
                    returns,
                    body,
                },
            })));
        }

        // SQL UDAF: `RETURNS R AGGREGATE (INIT = ..., STEP = ..., MERGE = ...[, FINALIZE = ...])`
        let return_type = self.parse_type_name()?;
        if !self.at_ident_eq("aggregate") {
            return self.error("expected AGGREGATE after RETURNS <type>");
        }
        self.mark_keyword(self.pos);
        self.bump(); // aggregate
        self.expect(&TokenKind::LParen, "(")?;

        let mut init: Option<Box<Expr>> = None;
        let mut step: Option<Box<Expr>> = None;
        let mut merge: Option<Box<Expr>> = None;
        let mut finalize: Option<Box<Expr>> = None;

        while !self.check(&TokenKind::RParen) && !self.at_eof() {
            let clause = if self.at_ident_eq("init") {
                "init"
            } else if self.at_ident_eq("step") {
                "step"
            } else if self.at_ident_eq("merge") {
                "merge"
            } else if self.at_ident_eq("finalize") {
                "finalize"
            } else {
                return self
                    .error("expected INIT, STEP, MERGE, or FINALIZE inside AGGREGATE (...)");
            };
            self.mark_keyword(self.pos);
            self.bump();
            self.expect(&TokenKind::Eq, "=")?;
            let expr = Box::new(self.parse_expr()?);
            match clause {
                "init" => {
                    if init.is_some() {
                        return self.error("Duplicate INIT clause in AGGREGATE function");
                    }
                    init = Some(expr);
                }
                "step" => {
                    if step.is_some() {
                        return self.error("Duplicate STEP clause in AGGREGATE function");
                    }
                    step = Some(expr);
                }
                "merge" => {
                    if merge.is_some() {
                        return self.error("Duplicate MERGE clause in AGGREGATE function");
                    }
                    merge = Some(expr);
                }
                "finalize" => {
                    if finalize.is_some() {
                        return self.error("Duplicate FINALIZE clause in AGGREGATE function");
                    }
                    finalize = Some(expr);
                }
                _ => unreachable!(),
            }
            if !self.eat(&TokenKind::Comma) {
                break;
            }
        }
        self.expect(&TokenKind::RParen, ")")?;

        let init = init.ok_or_else(|| {
            Error::new(
                ErrorCode::SyntaxError,
                "AGGREGATE function requires an INIT clause",
            )
        })?;
        let step = step.ok_or_else(|| {
            Error::new(
                ErrorCode::SyntaxError,
                "AGGREGATE function requires a STEP clause",
            )
        })?;
        let merge = merge.ok_or_else(|| {
            Error::new(
                ErrorCode::SyntaxError,
                "AGGREGATE function requires a MERGE clause",
            )
        })?;

        Ok(Statement::CreateFunction(Box::new(CreateFunction {
            or_replace,
            temp,
            if_not_exists,
            name,
            body: CreateFunctionBody::Aggregate {
                parameters,
                return_type,
                init,
                step,
                merge,
                finalize,
            },
        })))
    }

    /** Parse `([name Type (, name Type)*])` for UDTF/UDAF parameter and return-column lists. */
    fn parse_function_param_list(&mut self, allow_empty: bool) -> Result<Vec<FunctionParam>> {
        self.expect(&TokenKind::LParen, "(")?;
        let mut params = Vec::new();
        while !self.check(&TokenKind::RParen) && !self.at_eof() {
            let name = self.parse_ident()?;
            let data_type = self.parse_type_name()?;
            params.push(FunctionParam { name, data_type });
            if !self.eat(&TokenKind::Comma) {
                break;
            }
        }
        self.expect(&TokenKind::RParen, ")")?;
        if !allow_empty && params.is_empty() {
            return self.error("expected at least one column in RETURNS TABLE (...)");
        }
        Ok(params)
    }

    // --- CREATE VIEW ----------------------------------------------------------

    /**
     * `VIEW [IF NOT EXISTS] name [(columns)] AS select`, after `CREATE [TEMP]`.
     *
     * # Errors
     *
     * Returns a parse error when any part fails to parse.
     */
    fn parse_create_view(&mut self, or_replace: bool, temp: bool) -> Result<Statement> {
        self.expect_kw(Keyword::View)?;
        let if_not_exists = self.parse_if_not_exists()?;
        if or_replace && if_not_exists {
            return self.error("OR REPLACE and IF NOT EXISTS cannot be used together");
        }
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
            or_replace,
            temp,
            if_not_exists,
            name,
            columns,
            select: Box::new(select),
        })))
    }

    /**
     * `MATERIALIZED VIEW [IF NOT EXISTS] name [UUID '...'] [INNER UUID '...'] [(columns)]
     * [TO target] [ENGINE = ... ORDER BY ...] [POPULATE]
     * [REFRESH EVERY|AFTER interval [OFFSET interval] [APPEND|REPLACE]]
     * [WITH [NO] DATA] AS select [WITH [NO] DATA]`.
     *
     * # Errors
     *
     * Returns a parse error when any clause is malformed or duplicated.
     */
    fn parse_create_materialized_view(&mut self, or_replace: bool) -> Result<Statement> {
        self.mark_keyword(self.pos);
        self.bump(); // materialized
        self.expect_kw(Keyword::View)?;
        let if_not_exists = self.parse_if_not_exists()?;
        if or_replace && if_not_exists {
            return self.error("OR REPLACE and IF NOT EXISTS cannot be used together");
        }
        let name = self.parse_qualified_name()?;
        let uuid = self.parse_metadata_uuid()?;
        let inner_uuid = if self.at_ident_eq("inner")
            && matches!(
                self.tokens.get(self.pos + 1),
                Some(t) if t.kind == TokenKind::Ident && t.text(self.src).eq_ignore_ascii_case("uuid")
            ) {
            self.bump(); // inner
            self.parse_metadata_uuid()?
        } else {
            None
        };

        let (columns, column_names) = if self.check(&TokenKind::LParen) {
            // Distinguish `(a, b)` untyped column names from `(a Int64, b String)` typed column definitions.
            let is_untyped_names = matches!(self.kind_at(2), TokenKind::Comma | TokenKind::RParen);
            if is_untyped_names {
                (None, Some(self.parse_paren_name_list()?))
            } else {
                self.expect(&TokenKind::LParen, "(")?;
                let mut defs = Vec::new();
                while !self.check(&TokenKind::RParen) && !self.at_eof() {
                    defs.push(self.parse_column_def()?);
                    if !self.eat(&TokenKind::Comma) {
                        break;
                    }
                }
                self.expect(&TokenKind::RParen, ")")?;
                if defs.is_empty() {
                    return self.error("expected at least one column definition");
                }
                (Some(defs), None)
            }
        } else {
            (None, None)
        };

        let mut to: Option<QualifiedName> = None;
        let mut storage: Option<StorageClause> = None;
        let mut populate = false;
        let mut refresh: Option<RefreshSchedule> = None;
        let mut with_data: Option<bool> = None;

        loop {
            if self.check_kw(Keyword::As) {
                break;
            }
            if to.is_none() && self.eat_kw(Keyword::To) {
                to = Some(self.parse_qualified_name()?);
            } else if !populate && self.at_ident_eq("populate") {
                self.mark_keyword(self.pos);
                self.bump();
                populate = true;
            } else if refresh.is_none() && self.at_ident_eq("refresh") {
                refresh = Some(self.parse_refresh_schedule()?);
            } else if with_data.is_none() && self.check_kw(Keyword::With) {
                with_data = Some(self.parse_with_data_clause()?);
            } else if storage.is_none() {
                if let Some(clause) = self.parse_storage_clause()? {
                    storage = Some(clause);
                } else {
                    break;
                }
            } else {
                break;
            }
        }

        self.expect_kw(Keyword::As)?;
        let select = self.parse_select()?;

        if self.check_kw(Keyword::With) {
            let trailing = self.parse_with_data_clause()?;
            if with_data.is_some() {
                return self.error("Duplicate WITH [NO] DATA clause");
            }
            with_data = Some(trailing);
        }

        Ok(Statement::CreateMaterializedView(Box::new(
            CreateMaterializedView {
                uuid,
                inner_uuid,
                or_replace,
                if_not_exists,
                name,
                to,
                columns,
                column_names,
                storage,
                populate,
                with_data,
                refresh,
                select: Box::new(select),
            },
        )))
    }

    /** Parse `REFRESH {EVERY | AFTER} [INTERVAL] <n> <unit> [OFFSET [INTERVAL] <n> <unit>] [APPEND | REPLACE]`. */
    fn parse_refresh_schedule(&mut self) -> Result<RefreshSchedule> {
        self.mark_keyword(self.pos);
        self.bump(); // refresh
        let trigger = if self.at_ident_eq("every") {
            self.mark_keyword(self.pos);
            self.bump();
            RefreshTrigger::Every
        } else if self.eat_kw(Keyword::After) {
            RefreshTrigger::After
        } else {
            return self.error("expected EVERY or AFTER after REFRESH");
        };
        let interval = self.parse_refresh_interval()?;
        let offset = if self.eat_kw(Keyword::Offset) {
            Some(self.parse_refresh_interval()?)
        } else {
            None
        };
        let mode = if self.at_ident_eq("append") {
            self.mark_keyword(self.pos);
            self.bump();
            RefreshMode::Append
        } else {
            self.eat_kw(Keyword::Replace);
            RefreshMode::Replace
        };
        Ok(RefreshSchedule {
            trigger,
            interval,
            offset,
            mode,
        })
    }

    /** Parse `[INTERVAL] <positive_u64> <unit>` for a refresh schedule. */
    fn parse_refresh_interval(&mut self) -> Result<RefreshInterval> {
        if self.at_ident_eq("interval") {
            self.mark_keyword(self.pos);
            self.bump();
        }
        let value = match self.kind() {
            TokenKind::Number(_) => {
                let text = self.tokens[self.pos].text(self.src);
                let parsed: u64 = match text.parse() {
                    Ok(v) => v,
                    Err(_) => return self.error("expected a positive integer interval"),
                };
                if parsed == 0 {
                    return self.error("refresh interval must be greater than zero");
                }
                self.bump();
                parsed
            }
            _ => return self.error("expected a positive integer interval"),
        };
        let unit = {
            let Some(tok) = self.tokens.get(self.pos) else {
                return self.error("expected an interval unit (e.g. SECOND, MINUTE, HOUR, DAY)");
            };
            if tok.kind != TokenKind::Ident {
                return self.error("expected an interval unit (e.g. SECOND, MINUTE, HOUR, DAY)");
            }
            let Some(kind) = super::expr::interval_unit(tok.text(self.src)) else {
                return self.error("unknown interval unit");
            };
            self.mark_keyword(self.pos);
            self.bump();
            kind
        };
        Ok(RefreshInterval { value, unit })
    }

    /** Parse `WITH [NO] DATA`, returning `true` for `WITH DATA` and `false` for `WITH NO DATA`. */
    fn parse_with_data_clause(&mut self) -> Result<bool> {
        self.expect_kw(Keyword::With)?;
        let no = self.eat_kw(Keyword::No);
        if !self.at_ident_eq("data") {
            return self.error("expected DATA after WITH");
        }
        self.mark_keyword(self.pos);
        self.bump();
        Ok(!no)
    }

    /**
     * Parse `REFRESH MATERIALIZED VIEW [CONCURRENTLY] name [WITH [NO] DATA]`.
     *
     * # Errors
     *
     * Returns a parse error when `MATERIALIZED VIEW` or the view name is missing.
     */
    pub(crate) fn parse_refresh_materialized_view(&mut self) -> Result<Statement> {
        self.mark_keyword(self.pos);
        self.bump(); // refresh
        if !self.at_ident_eq("materialized") {
            return self.error("expected MATERIALIZED after REFRESH");
        }
        self.mark_keyword(self.pos);
        self.bump();
        self.expect_kw(Keyword::View)?;
        let concurrently = if self.at_ident_eq("concurrently") {
            self.mark_keyword(self.pos);
            self.bump();
            true
        } else {
            false
        };
        let name = self.parse_qualified_name()?;
        let with_data = if self.check_kw(Keyword::With) {
            self.parse_with_data_clause()?
        } else {
            true
        };
        Ok(Statement::RefreshMaterializedView(
            RefreshMaterializedView {
                concurrently,
                name,
                with_data,
            },
        ))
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
            let if_exists = self.parse_alter_if_exists()?;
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
        if self.at_ident_eq("user") {
            if temporary {
                return self.error("TEMPORARY is not valid with DROP USER");
            }
            return self.parse_drop_user();
        }
        if self.at_ident_eq("role") {
            if temporary {
                return self.error("TEMPORARY is not valid with DROP ROLE");
            }
            return self.parse_drop_role();
        }
        if self.check_kw(Keyword::Row) && self.peek_ident_eq(1, "policy") {
            if temporary {
                return self.error("TEMPORARY is not valid with DROP ROW POLICY");
            }
            return self.parse_drop_row_policy();
        }
        if self.peek_ident_eq(0, "settings") && self.peek_ident_eq(1, "profile") {
            if temporary {
                return self.error("TEMPORARY is not valid with DROP SETTINGS PROFILE");
            }
            return self.parse_drop_settings_profile();
        }
        if self.peek_ident_eq(0, "quota") {
            if temporary {
                return self.error("TEMPORARY is not valid with DROP QUOTA");
            }
            return self.parse_drop_quota();
        }
        let kind = if self.eat_kw(Keyword::Table) {
            DropKind::Table
        } else if self.at_ident_eq("dictionary") {
            self.bump();
            DropKind::Dictionary
        } else if self.at_ident_eq("sequence") {
            self.mark_keyword(self.pos);
            self.bump();
            DropKind::Sequence
        } else if self.eat_kw(Keyword::Index) {
            DropKind::Index
        } else if self.eat_kw(Keyword::View) {
            DropKind::View
        } else if self.at_ident_eq("materialized") {
            if temporary {
                return self.error("A materialized view cannot be temporary");
            }
            self.mark_keyword(self.pos);
            self.bump();
            self.expect_kw(Keyword::View)?;
            DropKind::MaterializedView
        } else if self.at_ident_eq("function") {
            self.mark_keyword(self.pos);
            self.bump();
            DropKind::Function
        } else if self.eat_kw(Keyword::Trigger) {
            if temporary {
                return self.error("TEMPORARY is not valid with DROP TRIGGER");
            }
            DropKind::Trigger
        } else if self.at_ident_eq("procedure") {
            if temporary {
                return self.error("TEMPORARY is not valid with DROP PROCEDURE");
            }
            self.mark_keyword(self.pos);
            self.bump();
            DropKind::Procedure
        } else {
            return self.error(
                "expected TABLE, INDEX, VIEW, MATERIALIZED VIEW, DICTIONARY, SEQUENCE, FUNCTION, TRIGGER or PROCEDURE after DROP",
            );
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
        let table = if kind == DropKind::Index || kind == DropKind::Trigger {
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

    // --- ALTER TABLE -----------------------------------------------------------

    /**
     * Dispatch `ALTER TABLE ...` or `ALTER SEQUENCE ...`.
     *
     * # Errors
     *
     * Returns a parse error when neither `TABLE` nor `SEQUENCE` follows `ALTER`.
     */
    pub(crate) fn parse_alter(&mut self) -> Result<Statement> {
        self.expect_kw(Keyword::Alter)?;
        if self.check_kw(Keyword::Table) {
            return self.parse_alter_table_after_alter();
        }
        if self.at_ident_eq("sequence") {
            return self.parse_alter_sequence();
        }
        if self.at_ident_eq("user") {
            return self.parse_alter_user();
        }
        if self.at_ident_eq("role") {
            return self.parse_alter_role();
        }
        if self.check_kw(Keyword::Row) && self.peek_ident_eq(1, "policy") {
            return self.parse_alter_row_policy();
        }
        if self.peek_ident_eq(0, "settings") && self.peek_ident_eq(1, "profile") {
            return self.parse_alter_settings_profile();
        }
        if self.peek_ident_eq(0, "quota") {
            return self.parse_alter_quota();
        }
        self.error(
            "expected TABLE, SEQUENCE, USER, ROLE, ROW POLICY, SETTINGS PROFILE or QUOTA after ALTER",
        )
    }

    /**
     * Parse `CREATE [TEMPORARY] SEQUENCE [IF NOT EXISTS] name [UUID '...'] [options...]`.
     */
    fn parse_create_sequence(&mut self, temp: bool) -> Result<Statement> {
        self.mark_keyword(self.pos);
        self.bump(); // SEQUENCE
        let if_not_exists = self.parse_if_not_exists()?;
        let name = self.parse_qualified_name()?;
        let uuid = self.parse_metadata_uuid()?;
        let options = self.parse_sequence_options(false)?;
        let (owned_by_table_uuid, owned_by_column) = self.parse_sequence_owned_by_metadata()?;
        Ok(Statement::CreateSequence(Box::new(CreateSequence {
            uuid,
            temp,
            if_not_exists,
            name,
            options,
            owned_by_table_uuid,
            owned_by_column,
        })))
    }

    /**
     * Parse `ALTER SEQUENCE [IF EXISTS] name <options...>`, after `ALTER`.
     */
    fn parse_alter_sequence(&mut self) -> Result<Statement> {
        self.mark_keyword(self.pos);
        self.bump(); // SEQUENCE
        let if_exists = self.parse_alter_if_exists()?;
        let name = self.parse_qualified_name()?;
        let options = self.parse_sequence_options(true)?;
        if options.is_empty() {
            return self.error("expected at least one sequence option in ALTER SEQUENCE");
        }
        Ok(Statement::AlterSequence(Box::new(AlterSequence {
            if_exists,
            name,
            options,
        })))
    }

    /** Parse `GENERATED {ALWAYS | BY DEFAULT} AS IDENTITY [(sequence_options)]`. */
    fn parse_generated_identity_constraint(&mut self) -> Result<ColumnConstraintKind> {
        let is_always = self.kw_at(1) == Some(Keyword::Always)
            && self.kw_at(2) == Some(Keyword::As)
            && self.ident_eq_at(3, "identity");
        let is_by_default = self.kw_at(1) == Some(Keyword::By)
            && self.kw_at(2) == Some(Keyword::Default)
            && self.kw_at(3) == Some(Keyword::As)
            && self.ident_eq_at(4, "identity");
        if !is_always && !is_by_default {
            return self.error("expected REALIZED or ALIAS");
        }
        self.bump(); // GENERATED
        let kind = if is_always {
            self.bump(); // ALWAYS
            IdentityKind::Always
        } else {
            self.bump(); // BY
            self.bump(); // DEFAULT
            IdentityKind::ByDefault
        };
        self.bump(); // AS
        self.mark_keyword(self.pos);
        self.bump(); // IDENTITY
        let options = if self.eat(&TokenKind::LParen) {
            let opts = self.parse_sequence_options(false)?;
            self.expect(&TokenKind::RParen, "')' after identity sequence options")?;
            opts
        } else {
            SequenceOptions::default()
        };
        let (sequence_name, sequence_uuid) = self.parse_identity_metadata_sequence()?;
        Ok(ColumnConstraintKind::Identity(IdentitySpec {
            kind,
            options,
            sequence_name,
            sequence_uuid,
        }))
    }

    /** Helper to check if the token at `self.pos + offset` is an unquoted identifier matching `word`. */
    fn ident_eq_at(&self, offset: usize, word: &str) -> bool {
        let idx = (self.pos + offset).min(self.tokens.len() - 1);
        matches!(self.tokens[idx].kind, TokenKind::Ident)
            && self.tokens[idx].text(self.src).eq_ignore_ascii_case(word)
    }

    /** Parse optional internal `SEQUENCE '<name>' [UUID '<uuid>']` persisted on identity columns. */
    fn parse_identity_metadata_sequence(&mut self) -> Result<(Option<String>, Option<u128>)> {
        if !self.at_ident_eq("sequence") {
            return Ok((None, None));
        }
        if !matches!(self.kind_at(1), TokenKind::Str(_)) {
            return Ok((None, None));
        }
        self.bump(); // SEQUENCE
        let TokenKind::Str(seq_name) = self.kind().clone() else {
            unreachable!()
        };
        self.bump();
        let seq_uuid = self.parse_metadata_uuid()?;
        Ok((Some(seq_name), seq_uuid))
    }

    /** Parse optional internal `OWNED BY TABLE UUID '<uuid>' COLUMN '<col>'` persisted in sequence metadata. */
    fn parse_sequence_owned_by_metadata(&mut self) -> Result<(Option<u128>, Option<String>)> {
        if !self.at_ident_eq("owned") {
            return Ok((None, None));
        }
        self.bump(); // OWNED
        self.expect_kw(Keyword::By)?;
        if self.at_ident_eq("none") {
            self.bump();
            return Ok((None, None));
        }
        self.expect_kw(Keyword::Table)?;
        let Some(table_uuid) = self.parse_metadata_uuid()? else {
            return self.error("expected UUID after OWNED BY TABLE");
        };
        self.expect_kw(Keyword::Column)?;
        let TokenKind::Str(col_name) = self.kind().clone() else {
            return self.error("expected column name string after OWNED BY TABLE UUID ... COLUMN");
        };
        self.bump();
        Ok((Some(table_uuid), Some(col_name)))
    }

    /**
     * Parse zero or more sequence options in any order, rejecting duplicate options.
     */
    fn parse_sequence_options(&mut self, allow_restart: bool) -> Result<SequenceOptions> {
        let mut opts = SequenceOptions::default();
        loop {
            if self.eat_kw(Keyword::As) {
                if opts.data_type.is_some() {
                    return self.error("duplicate AS option in sequence definition");
                }
                opts.data_type = Some(self.parse_type_name()?);
            } else if self.at_ident_eq("increment") {
                if opts.increment.is_some() {
                    return self.error("duplicate INCREMENT option in sequence definition");
                }
                self.mark_keyword(self.pos);
                self.bump();
                let _ = self.eat_kw(Keyword::By);
                opts.increment = Some(self.parse_sequence_i128("INCREMENT")?);
            } else if self.at_ident_eq("minvalue") {
                if opts.min_value.is_some() {
                    return self.error("duplicate MINVALUE option in sequence definition");
                }
                self.mark_keyword(self.pos);
                self.bump();
                opts.min_value = Some(Some(self.parse_sequence_i128("MINVALUE")?));
            } else if self.at_ident_eq("maxvalue") {
                if opts.max_value.is_some() {
                    return self.error("duplicate MAXVALUE option in sequence definition");
                }
                self.mark_keyword(self.pos);
                self.bump();
                opts.max_value = Some(Some(self.parse_sequence_i128("MAXVALUE")?));
            } else if self.at_ident_eq("start") {
                if opts.start.is_some() {
                    return self.error("duplicate START option in sequence definition");
                }
                self.mark_keyword(self.pos);
                self.bump();
                let _ = self.eat_kw(Keyword::With);
                opts.start = Some(self.parse_sequence_i128("START")?);
            } else if allow_restart && self.at_ident_eq("restart") {
                if opts.restart.is_some() {
                    return self.error("duplicate RESTART option in ALTER SEQUENCE");
                }
                self.mark_keyword(self.pos);
                self.bump();
                if self.eat_kw(Keyword::With) {
                    opts.restart = Some(Some(self.parse_sequence_i128("RESTART WITH")?));
                } else if matches!(
                    self.kind(),
                    TokenKind::Minus | TokenKind::Plus | TokenKind::Number(_)
                ) {
                    opts.restart = Some(Some(self.parse_sequence_i128("RESTART")?));
                } else {
                    opts.restart = Some(None);
                }
            } else if self.at_ident_eq("cache") {
                if opts.cache.is_some() {
                    return self.error("duplicate CACHE option in sequence definition");
                }
                self.mark_keyword(self.pos);
                self.bump();
                let val = self.parse_sequence_i128("CACHE")?;
                let cache = u64::try_from(val).map_err(|_| {
                    Error::new(
                        ErrorCode::InvalidDefinition,
                        format!("CACHE ({val}) must be a positive integer"),
                    )
                })?;
                opts.cache = Some(cache);
            } else if self.at_ident_eq("cycle") {
                if opts.cycle.is_some() {
                    return self.error("duplicate CYCLE option in sequence definition");
                }
                self.mark_keyword(self.pos);
                self.bump();
                opts.cycle = Some(true);
            } else if self.check_kw(Keyword::No) {
                if self.ident_eq_at(1, "minvalue") {
                    if opts.min_value.is_some() {
                        return self.error("duplicate MINVALUE option in sequence definition");
                    }
                    self.bump(); // NO
                    self.mark_keyword(self.pos);
                    self.bump(); // MINVALUE
                    opts.min_value = Some(None);
                } else if self.ident_eq_at(1, "maxvalue") {
                    if opts.max_value.is_some() {
                        return self.error("duplicate MAXVALUE option in sequence definition");
                    }
                    self.bump(); // NO
                    self.mark_keyword(self.pos);
                    self.bump(); // MAXVALUE
                    opts.max_value = Some(None);
                } else if self.ident_eq_at(1, "cycle") {
                    if opts.cycle.is_some() {
                        return self.error("duplicate CYCLE option in sequence definition");
                    }
                    self.bump(); // NO
                    self.mark_keyword(self.pos);
                    self.bump(); // CYCLE
                    opts.cycle = Some(false);
                } else {
                    break;
                }
            } else {
                break;
            }
        }
        Ok(opts)
    }

    /** Parse a signed 128-bit integer literal for a sequence option. */
    fn parse_sequence_i128(&mut self, option_name: &str) -> Result<i128> {
        let negative = self.eat(&TokenKind::Minus);
        if !negative {
            self.eat(&TokenKind::Plus);
        }
        let TokenKind::Number(_) = self.kind() else {
            return self.error(&format!("expected an integer after {option_name}"));
        };
        let text = self.tokens[self.pos].text(self.src);
        let unsigned =
            if let Some(hex) = text.strip_prefix("0x").or_else(|| text.strip_prefix("0X")) {
                u128::from_str_radix(hex, 16)
            } else if let Some(bin) = text.strip_prefix("0b").or_else(|| text.strip_prefix("0B")) {
                u128::from_str_radix(bin, 2)
            } else {
                text.parse::<u128>()
            };
        let Ok(mag) = unsigned else {
            return self.error(&format!("expected an integer after {option_name}"));
        };
        self.bump();
        let value = if negative {
            if mag == (i128::MAX as u128) + 1 {
                i128::MIN
            } else {
                match i128::try_from(mag) {
                    Ok(v) => -v,
                    Err(_) => {
                        return Err(Error::new(
                            ErrorCode::InvalidDefinition,
                            format!("{option_name} value is out of range"),
                        ));
                    }
                }
            }
        } else {
            i128::try_from(mag).map_err(|_| {
                Error::new(
                    ErrorCode::InvalidDefinition,
                    format!("{option_name} value is out of range"),
                )
            })?
        };
        Ok(value)
    }

    /**
     * `ALTER TABLE name command [, command ...] [SETTINGS name = value [, ...]]`. `MODIFY`,
     * `SETTING` and `SETTINGS` are words, not keywords, as `SETTINGS` of `CREATE TABLE` is.
     *
     * # Errors
     *
     * Returns a parse error for any other command or a malformed operand. `MODIFY SETTING`
     * reads its list to the end, so a command after it is one as well.
     */
    fn parse_alter_table_after_alter(&mut self) -> Result<Statement> {
        self.expect_kw(Keyword::Table)?;
        let name = self.parse_qualified_name()?;
        let mut commands = vec![self.parse_alter_command()?];
        while self.eat(&TokenKind::Comma) {
            commands.push(self.parse_alter_command()?);
        }
        let settings = self.parse_query_settings()?;
        Ok(Statement::AlterTable(Box::new(AlterTable {
            name,
            commands,
            settings,
        })))
    }

    /**
     * One command of `ALTER TABLE`.
     *
     * # Errors
     *
     * Returns a parse error for an unknown command or a malformed operand.
     */
    fn parse_alter_command(&mut self) -> Result<AlterCommand> {
        if self.eat_kw(Keyword::Rename) {
            if self.eat_kw(Keyword::To) {
                return self.error("Use RENAME TABLE to rename a table");
            }
            let keyword = self.eat_kw(Keyword::Column);
            let if_exists = self.parse_alter_if_exists()?;
            let from = self.parse_ident()?;
            self.expect_kw(Keyword::To)?;
            let to = self.parse_ident()?;
            return Ok(AlterCommand::RenameColumn {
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
                return Ok(AlterCommand::AddProjection {
                    projection: self.parse_projection_declaration()?,
                    if_not_exists,
                });
            }
            if self.eat_kw(Keyword::Index) {
                let if_not_exists = self.parse_if_not_exists()?;
                return Ok(AlterCommand::AddIndex {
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
                    "Cannot specify PRIMARY KEY in ALTER TABLE ... ADD COLUMN. The primary key can only be defined when the table is created.",
                ));
            }
            let position = self.parse_column_position()?;
            return Ok(AlterCommand::AddColumn {
                def,
                if_not_exists,
                position,
                keyword,
            });
        }
        if self.eat_kw(Keyword::Drop) {
            if self.eat_kw(Keyword::Partition) {
                return Ok(AlterCommand::DropPartition {
                    partition: self.parse_partition_target()?,
                });
            }
            if self.at_ident_eq("projection") {
                self.bump();
                let if_exists = self.parse_alter_if_exists()?;
                return Ok(AlterCommand::DropProjection {
                    name: self.parse_ident()?,
                    if_exists,
                });
            }
            if self.eat_kw(Keyword::Index) {
                let if_exists = self.parse_alter_if_exists()?;
                return Ok(AlterCommand::DropIndex {
                    name: self.parse_ident()?,
                    if_exists,
                });
            }
            let keyword = self.eat_kw(Keyword::Column);
            let if_exists = self.parse_alter_if_exists()?;
            let name = self.parse_ident()?;
            return Ok(AlterCommand::DropColumn {
                name,
                if_exists,
                keyword,
            });
        }
        if self.eat_kw(Keyword::Delete) {
            self.expect_kw(Keyword::Where)?;
            return Ok(AlterCommand::Delete {
                selection: self.parse_expr()?,
            });
        }
        if self.at_ident_eq("clear") {
            self.bump();
            self.expect_kw(Keyword::Index)?;
            let if_exists = self.parse_alter_if_exists()?;
            return Ok(AlterCommand::ClearIndex {
                name: self.parse_ident()?,
                if_exists,
            });
        }
        if self.at_ident_eq("realize") {
            self.bump();
            if self.at_ident_eq("projection") {
                self.bump();
                let if_exists = self.parse_alter_if_exists()?;
                return Ok(AlterCommand::RealizeProjection {
                    name: self.parse_ident()?,
                    if_exists,
                });
            }
            if self.eat_kw(Keyword::Index) {
                let if_exists = self.parse_alter_if_exists()?;
                return Ok(AlterCommand::RealizeIndex {
                    name: self.parse_ident()?,
                    if_exists,
                });
            }
            if !self.at_ident_eq("ttl") {
                return self.error("expected INDEX, PROJECTION or TTL after REALIZE");
            }
            self.bump();
            return Ok(AlterCommand::RealizeTtl);
        }
        if self.at_ident_eq("remove") {
            self.bump();
            if !self.at_ident_eq("ttl") {
                return self.error("expected TTL after REMOVE");
            }
            self.bump();
            return Ok(AlterCommand::RemoveTtl);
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
            return Ok(AlterCommand::Update {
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
                let if_exists = self.parse_alter_if_exists()?;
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
                    return Ok(AlterCommand::RemoveColumnTtl { name, if_exists });
                }
                let def = self.parse_modify_column_def()?;
                if def
                    .constraints
                    .iter()
                    .any(|c| matches!(c.kind, ColumnConstraintKind::PrimaryKey))
                {
                    return Err(Error::new(
                        ErrorCode::InvalidArgument,
                        "Cannot specify PRIMARY KEY in ALTER TABLE ... MODIFY COLUMN. The primary key can only be defined when the table is created.",
                    ));
                }
                let position = self.parse_column_position()?;
                return Ok(AlterCommand::ModifyColumn {
                    def,
                    if_exists,
                    position,
                });
            }
            if self.at_ident_eq("ttl") {
                self.bump();
                return Ok(AlterCommand::ModifyTtl(self.parse_ttl_rules()?));
            }
            if !self.at_ident_eq("setting") {
                return self.error("expected COLUMN, TTL or SETTING after MODIFY");
            }
            self.bump();
            return Ok(AlterCommand::ModifySetting(self.parse_setting_list()?));
        }
        if self.at_ident_eq("enable") {
            self.mark_keyword(self.pos);
            self.bump();
            self.expect_kw(Keyword::Trigger)?;
            let name = if self.eat_kw(Keyword::All) {
                None
            } else {
                Some(self.parse_ident()?)
            };
            return Ok(AlterCommand::EnableTrigger { name });
        }
        if self.at_ident_eq("detach") {
            self.mark_keyword(self.pos);
            self.bump();
            self.expect_kw(Keyword::Partition)?;
            return Ok(AlterCommand::DetachPartition {
                partition: self.parse_partition_target()?,
            });
        }
        if self.at_ident_eq("attach") {
            self.mark_keyword(self.pos);
            self.bump();
            if self.eat_kw(Keyword::Partition) {
                return Ok(AlterCommand::AttachPartition {
                    partition: self.parse_partition_target()?,
                });
            }
            if self.at_ident_eq("part") {
                self.mark_keyword(self.pos);
                self.bump();
                let TokenKind::Str(name) = self.kind() else {
                    return self.error("expected a quoted part name after ATTACH PART");
                };
                let name = name.clone();
                self.bump();
                return Ok(AlterCommand::AttachPart { name });
            }
            return self.error("expected PARTITION or PART after ATTACH");
        }
        if self.at_ident_eq("move") {
            self.mark_keyword(self.pos);
            self.bump();
            self.expect_kw(Keyword::Partition)?;
            let partition = self.parse_partition_target()?;
            self.expect_kw(Keyword::To)?;
            let destination = if self.at_ident_eq("disk") {
                self.mark_keyword(self.pos);
                self.bump();
                let TokenKind::Str(name) = self.kind() else {
                    return self.error("expected a quoted disk name after TO DISK");
                };
                let name = name.clone();
                self.bump();
                PartitionMoveTarget::Disk(name)
            } else if self.at_ident_eq("volume") {
                self.mark_keyword(self.pos);
                self.bump();
                let TokenKind::Str(name) = self.kind() else {
                    return self.error("expected a quoted volume name after TO VOLUME");
                };
                let name = name.clone();
                self.bump();
                PartitionMoveTarget::Volume(name)
            } else {
                return self.error("expected DISK or VOLUME after TO in MOVE PARTITION");
            };
            return Ok(AlterCommand::MovePartition {
                partition,
                destination,
            });
        }
        if self.at_ident_eq("disable") {
            self.mark_keyword(self.pos);
            self.bump();
            self.expect_kw(Keyword::Trigger)?;
            let name = if self.eat_kw(Keyword::All) {
                None
            } else {
                Some(self.parse_ident()?)
            };
            return Ok(AlterCommand::DisableTrigger { name });
        }
        self.error(
            "expected ADD, ATTACH, CLEAR, DELETE, DETACH, DISABLE, DROP, ENABLE, LIGHTWEIGHT UPDATE, MODIFY, MOVE, REALIZE, REMOVE, RENAME or UPDATE in ALTER TABLE",
        )
    }

    /** Parse `ID '<partition_id>'` or a constant `<expr>` following `PARTITION`. */
    pub(super) fn parse_partition_target(&mut self) -> Result<PartitionTarget> {
        if self.at_ident_eq("id") {
            self.mark_keyword(self.pos);
            self.bump();
            let TokenKind::Str(id) = self.kind() else {
                return self.error("expected a quoted partition ID after PARTITION ID");
            };
            let id = id.clone();
            self.bump();
            return Ok(PartitionTarget::Id(id));
        }
        Ok(PartitionTarget::Expr(self.parse_expr()?))
    }

    // --- CREATE TRIGGER -------------------------------------------------------

    /**
     * Parse `CREATE [OR REPLACE] TRIGGER [IF NOT EXISTS] name [UUID '...']
     * {BEFORE | AFTER} {INSERT | UPDATE [OF cols] | DELETE} [OR ...]
     * ON [db.]table [UUID '...'] [FOR EACH {ROW | STATEMENT}] [WHEN (cond)]
     * [ENABLED | DISABLED] [EXECUTE] <body | BEGIN ... END | $$ ... $$>`.
     */
    fn parse_create_trigger(&mut self, or_replace: bool) -> Result<Statement> {
        self.expect_kw(Keyword::Trigger)?;
        let if_not_exists = self.parse_if_not_exists()?;
        if or_replace && if_not_exists {
            return self.error("OR REPLACE and IF NOT EXISTS cannot be used together");
        }
        let name = self.parse_ident()?;
        if self.check(&TokenKind::Dot) {
            return self.error(
                "Trigger name cannot be schema-qualified; qualify the table after ON instead",
            );
        }
        let uuid = self.parse_metadata_uuid()?;

        let timing = if self.eat_kw(Keyword::Before) {
            TriggerTiming::Before
        } else if self.eat_kw(Keyword::After) {
            TriggerTiming::After
        } else {
            return self.error("expected BEFORE or AFTER in CREATE TRIGGER");
        };

        let mut events = Vec::new();
        loop {
            let ev = if self.eat_kw(Keyword::Insert) {
                TriggerEvent::Insert
            } else if self.eat_kw(Keyword::Update) {
                let mut columns = Vec::new();
                if self.eat_kw(Keyword::Of) {
                    columns.push(self.parse_column_name()?);
                    while self.eat(&TokenKind::Comma) {
                        columns.push(self.parse_column_name()?);
                    }
                }
                TriggerEvent::Update { columns }
            } else if self.eat_kw(Keyword::Delete) {
                TriggerEvent::Delete
            } else {
                return self.error("expected INSERT, UPDATE, or DELETE in CREATE TRIGGER");
            };
            events.push(ev);
            if !self.eat_kw(Keyword::Or) {
                break;
            }
        }

        self.expect_kw(Keyword::On)?;
        let table = self.parse_qualified_name()?;
        let table_uuid = self.parse_metadata_uuid()?;

        let level = if self.eat_kw(Keyword::For) {
            self.expect_kw(Keyword::Each)?;
            if self.eat_kw(Keyword::Row) {
                TriggerLevel::Row
            } else if self.at_ident_eq("statement") {
                self.mark_keyword(self.pos);
                self.bump();
                TriggerLevel::Statement
            } else {
                return self.error("expected ROW or STATEMENT after FOR EACH");
            }
        } else {
            TriggerLevel::Row
        };

        let when = if self.eat_kw(Keyword::When) {
            self.expect(&TokenKind::LParen, "'(' after WHEN in CREATE TRIGGER")?;
            let expr = self.parse_expr()?;
            self.expect(
                &TokenKind::RParen,
                "')' after WHEN condition in CREATE TRIGGER",
            )?;
            Some(expr)
        } else {
            None
        };

        let enabled = if self.at_ident_eq("disabled") {
            self.mark_keyword(self.pos);
            self.bump();
            false
        } else if self.at_ident_eq("enabled") {
            self.mark_keyword(self.pos);
            self.bump();
            true
        } else {
            true
        };

        let had_execute = self.eat_kw(Keyword::Execute);
        if had_execute && (self.at_ident_eq("procedure") || self.at_ident_eq("function")) {
            return self.unsupported("EXECUTE PROCEDURE / FUNCTION in triggers");
        }
        let body = if had_execute {
            if let TokenKind::Str(text) = self.kind().clone() {
                self.bump();
                let mut inner = Parser::new(&text)?;
                inner.depth = self.depth;
                let actions = inner.parse_trigger_body_root()?;
                // Optional trailing semicolon inside a quoted/dollar-quoted trigger string
                // (for both `BEGIN ... END;` and single-action bodies like `INSERT ...;`).
                let _ = inner.eat(&TokenKind::Semicolon);
                if inner.kind() != &TokenKind::Eof {
                    return inner.error("unexpected token after trigger body");
                }
                if self.collation_error.is_none() {
                    self.collation_error = inner.collation_error.take();
                }
                actions
            } else {
                self.parse_trigger_body_root()?
            }
        } else if self.check_kw(Keyword::Begin) {
            self.parse_trigger_block()?
        } else {
            return self.error("expected EXECUTE or BEGIN in CREATE TRIGGER");
        };

        if body.is_empty() {
            return self.error("trigger body must contain at least one action");
        }

        Ok(Statement::CreateTrigger(Box::new(CreateTrigger {
            uuid,
            or_replace,
            if_not_exists,
            name,
            timing,
            events,
            table,
            table_uuid,
            level,
            when,
            enabled,
            body,
        })))
    }

    /** Parse either a `BEGIN ... END` compound block or a single trigger action. */
    fn parse_trigger_body_root(&mut self) -> Result<Vec<TriggerAction>> {
        if self.check_kw(Keyword::Begin) {
            self.parse_trigger_block()
        } else {
            let action = self.parse_trigger_action()?;
            Ok(vec![action])
        }
    }

    /** Parse `BEGIN action1; action2; ... END`. */
    fn parse_trigger_block(&mut self) -> Result<Vec<TriggerAction>> {
        self.expect_kw(Keyword::Begin)?;
        let actions = self.parse_trigger_action_list(|p| p.check_kw(Keyword::End))?;
        self.expect_kw(Keyword::End)?;
        Ok(actions)
    }

    /** Parse zero or more `;`-separated trigger actions until `stop(self)` returns true. */
    fn parse_trigger_action_list(
        &mut self,
        stop: impl Fn(&Self) -> bool,
    ) -> Result<Vec<TriggerAction>> {
        let mut actions = Vec::new();
        while !stop(self) {
            if self.eat(&TokenKind::Semicolon) {
                continue;
            }
            if self.kind() == &TokenKind::Eof {
                return self.error("expected END to close trigger block");
            }
            actions.push(self.parse_trigger_action()?);
            if !self.eat(&TokenKind::Semicolon) && !stop(self) {
                return self.error("expected ';' or END after trigger action");
            }
        }
        Ok(actions)
    }

    /** Parse one action inside a trigger body, guarded against deep `IF` nesting. */
    fn parse_trigger_action(&mut self) -> Result<TriggerAction> {
        self.enter()?;
        let result = self.parse_trigger_action_inner();
        self.leave();
        result
    }

    fn parse_trigger_action_inner(&mut self) -> Result<TriggerAction> {
        if self.eat_kw(Keyword::Set) {
            let qualifier = self.parse_ident()?;
            if qualifier.eq_ignore_ascii_case("old") {
                return Err(Error::new(
                    ErrorCode::InvalidDefinition,
                    "Cannot modify OLD row in a trigger; only NEW columns can be assigned",
                ));
            }
            if !qualifier.eq_ignore_ascii_case("new") {
                return self.error("expected NEW.<column> after SET in trigger body");
            }
            self.expect(&TokenKind::Dot, "'.' after NEW in trigger SET")?;
            let column = self.parse_column_name()?;
            self.expect(&TokenKind::Eq, "'=' after NEW.<column> in trigger SET")?;
            let value = self.parse_expr()?;
            return Ok(TriggerAction::SetNew { column, value });
        }

        if self.at_ident_eq("return") {
            self.mark_keyword(self.pos);
            self.bump();
            if self.eat_kw(Keyword::Null) {
                return Ok(TriggerAction::ReturnNull);
            }
            if self.at_ident_eq("new") || self.at_ident_eq("old") {
                self.bump();
            }
            return Ok(TriggerAction::Return);
        }

        if self.at_ident_eq("raise") {
            self.mark_keyword(self.pos);
            self.bump();
            if !self.at_ident_eq("exception") {
                return self.error("expected EXCEPTION after RAISE in trigger body");
            }
            self.mark_keyword(self.pos);
            self.bump();
            let expr = self.parse_expr()?;
            return Ok(TriggerAction::RaiseException(expr));
        }

        if self.eat_kw(Keyword::If) {
            return self.parse_trigger_if();
        }

        let with = if self.check_kw(Keyword::With) {
            Some(self.parse_with()?)
        } else {
            None
        };

        if self.check_kw(Keyword::Insert) || self.check_kw(Keyword::Replace) {
            return Ok(TriggerAction::Insert(Box::new(self.parse_insert(with)?)));
        }
        if self.check_kw(Keyword::Update) {
            return Ok(TriggerAction::Update(Box::new(self.parse_update(with)?)));
        }
        if self.check_kw(Keyword::Delete) {
            return Ok(TriggerAction::Delete(Box::new(self.parse_delete(with)?)));
        }
        if self.check_kw(Keyword::Merge) {
            return Ok(TriggerAction::Merge(Box::new(self.parse_merge(with)?)));
        }

        self.error(
            "expected SET NEW.<col>, RETURN, RAISE EXCEPTION, IF, INSERT, UPDATE, DELETE, or MERGE in trigger body",
        )
    }

    /** Parse `IF cond THEN stmts [ELSIF cond THEN stmts]* [ELSE stmts] END IF` (after `IF`). */
    fn parse_trigger_if(&mut self) -> Result<TriggerAction> {
        let mut branches = Vec::new();
        let cond = self.parse_expr()?;
        self.expect_kw(Keyword::Then)?;
        let body = self.parse_trigger_action_list(|p| {
            p.at_ident_eq("elsif")
                || p.at_ident_eq("elseif")
                || p.check_kw(Keyword::Else)
                || p.check_kw(Keyword::End)
        })?;
        branches.push((cond, body));

        while self.at_ident_eq("elsif") || self.at_ident_eq("elseif") {
            self.mark_keyword(self.pos);
            self.bump();
            let cond = self.parse_expr()?;
            self.expect_kw(Keyword::Then)?;
            let body = self.parse_trigger_action_list(|p| {
                p.at_ident_eq("elsif")
                    || p.at_ident_eq("elseif")
                    || p.check_kw(Keyword::Else)
                    || p.check_kw(Keyword::End)
            })?;
            branches.push((cond, body));
        }

        let else_branch = if self.eat_kw(Keyword::Else) {
            self.parse_trigger_action_list(|p| p.check_kw(Keyword::End))?
        } else {
            Vec::new()
        };

        self.expect_kw(Keyword::End)?;
        self.expect_kw(Keyword::If)?;
        Ok(TriggerAction::If {
            branches,
            else_branch,
        })
    }

    /** An optional `IF EXISTS` of a command of `ALTER TABLE` or `DROP`. */
    pub(crate) fn parse_alter_if_exists(&mut self) -> Result<bool> {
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

#[cfg(test)]
mod tests {
    use crate::parse;
    use coordinator_types::ErrorCode;

    #[test]
    fn trigger_execute_begin_end_preserves_statement_separator_in_scripts() {
        let ast = parse(
            "CREATE TRIGGER tr AFTER INSERT ON t EXECUTE BEGIN INSERT INTO log VALUES (NEW.id); END; SELECT 1;",
        )
        .expect("script with EXECUTE BEGIN ... END; followed by another statement");
        assert_eq!(ast.statements.len(), 2);
        assert!(
            !ast.statement_sources[0].ends_with(';'),
            "trigger source span must not swallow the terminating semicolon"
        );
    }

    #[test]
    fn trigger_dollar_quoted_single_action_accepts_optional_trailing_semicolon() {
        let ast = parse(
            "CREATE TRIGGER tr AFTER INSERT ON t EXECUTE $$ INSERT INTO log VALUES (NEW.id); $$",
        )
        .expect("dollar-quoted single trigger action with trailing semicolon");
        assert_eq!(ast.statements.len(), 1);
    }

    #[test]
    fn trigger_dollar_quoted_body_propagates_collation_validation_errors() {
        let err = parse(
            "CREATE TRIGGER tr AFTER INSERT ON t EXECUTE $$ INSERT INTO log SELECT a FROM src ORDER BY a COLLATE 'not_a_real_locale' $$",
        )
        .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::UnsupportedCollationLocale);
    }
}
